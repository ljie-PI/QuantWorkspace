"""AKShare supplementary & reconciliation DataSource adapter (p1 §2.0–§2.3, ADR-0003)."""

from __future__ import annotations

import errno
import importlib
import json
import logging
import math
import re
import time
from collections.abc import Callable, Hashable, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import FunctionType, ModuleType, SimpleNamespace
from typing import Any, Literal
from urllib.parse import urlsplit

import pandas as pd

from qw._phase1_identity import MODERN_START
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, normalize_instrument_id, to_qlib_symbol
from qw.core.run_log import SHANGHAI_TZ
from qw.data._stock_identity import (
    EVENT_LEGACY_CODE,
    block_identity_coverage,
    modern_scope,
    record_modern_rows,
)
from qw.data.sources._common import (
    DAILY_COLS,
    DIVIDEND_COLS,
    INDEX_DAILY_COLS,
    INDUSTRY_MAP_COLS,
    TRADE_CAL_COLS,
    first_present,
    fmt_date,
    infer_a_share_instrument_id,
    parse_optional_date,
    require_float,
    to_decimal,
    to_optional_float,
    today_shanghai,
)

logger = logging.getLogger(__name__)

_CALENDAR = "calendar_trade_date_hist_sina"
_STOCK_KLINE = "stock_zh_a_hist_em"
_SINA_INDEX = "index_zh_daily_sina"
_EM_INDEX = "index_zh_daily_em"
_EM_INDEX_SYMBOLS = {"XSHG:000300": "sh000300"}
_EM_KLINES = frozenset({_STOCK_KLINE, _EM_INDEX})
_KLINE_HOSTS = {
    _STOCK_KLINE: "push2his.eastmoney.com",
    _SINA_INDEX: "finance.sina.com.cn",
    _EM_INDEX: "push2his.eastmoney.com",
}
_KLINE_TIMEOUT_SEC = 10.0
_MAX_KLINE_BYTES = 8 * 1024 * 1024
_UNAVAILABLE_STATUS = {403, 404, 408, 410, 429, 500, 502, 503, 504}
_OHLC = ("open", "high", "low", "close")
_STOCK_OHLC = (("开盘", "open"), ("最高", "high"), ("最低", "low"), ("收盘", "close"))
_TEN = Decimal("10")
_REPORT_QUARTER_ENDS: tuple[tuple[int, int], ...] = (
    (3, 31),
    (6, 30),
    (9, 30),
    (12, 31),
)
_SCOPED_PUSH2 = {
    "stock_zh_a_spot_em",
    "stock_board_industry_name_em",
    "stock_board_industry_cons_em",
}


def _snapshot_error(reason: str, *, truncated: bool = False) -> QuantError:
    code = "snapshot_truncated" if truncated else "invalid_snapshot"
    return QuantError(DATA_QUALITY_BLOCKER, f"Eastmoney {code}: {reason}", details={"reason": code})


def _one_attempt_push2(fn: Any, kwargs: dict[str, Any]) -> Any:
    paginate = fn.__globals__.get("fetch_paginated_data")
    if not isinstance(paginate, FunctionType) or not isinstance(
        paginate.__globals__.get("_get_page"), FunctionType
    ):
        raise QuantError(CFG_INVALID, "AKShare push2 pagination contract changed")
    http = paginate.__globals__["http"]

    def bind(function: FunctionType, **overrides: Any) -> FunctionType:
        clone = FunctionType(
            function.__code__,
            {**function.__globals__, **overrides},
            function.__name__,
            function.__defaults__,
            function.__closure__,
        )
        clone.__kwdefaults__ = function.__kwdefaults__
        return clone

    def checked_paginate(url: str, base_params: dict[str, Any]) -> pd.DataFrame:
        params = {**base_params, "fid": "f12", "po": "0"}
        total: int | None = None
        page_capacity: int | None = None
        last_code: str | None = None
        seen: set[tuple[str, int]] = set()
        observed: list[dict[str, Any]] = []

        def page(url: str, params: dict[str, Any]) -> Any:
            nonlocal total, last_code, page_capacity
            response = http.request_with_retry(
                "get",
                url,
                params=params,
                fresh_session=True,
                max_retries=1,
                allow_redirects=False,
            )
            if response.status_code == 429:
                raise _Push2Stopped()
            if response.status_code != 200:
                raise _snapshot_error(f"unexpected HTTP {response.status_code}")
            try:
                payload = response.json()
            except ValueError:
                raise _snapshot_error("invalid JSON") from None
            data = payload.get("data") if isinstance(payload, dict) else None
            if (
                not isinstance(data, dict)
                or type(data.get("total")) is not int
                or data["total"] < 0
            ):
                raise _snapshot_error("missing or invalid data/total")
            page_total = data["total"]
            if total is not None and total != page_total:
                raise _snapshot_error("page total changed", truncated=True)
            total = page_total
            rows = data.get("diff")
            if not isinstance(rows, list) and not (total == 0 and rows is None):
                raise _snapshot_error("missing or invalid diff")
            if not rows and total:
                raise _snapshot_error("empty required page", truncated=True)
            if not rows:
                raise _snapshot_error("no snapshot rows", truncated=True)
            if page_capacity is None:
                page_capacity = len(rows)
            expected_rows = min(page_capacity, total - len(observed))
            for row in rows or ():
                code = row.get("f12") if isinstance(row, dict) else None
                market = row.get("f13") if isinstance(row, dict) else None
                if not isinstance(code, str) or not code.strip() or type(market) is not int:
                    raise _snapshot_error("missing or invalid business key")
                if (code, market) in seen:
                    raise _snapshot_error("duplicate code and market")
                if last_code is not None and code < last_code:
                    raise _snapshot_error("rows violate stable code ordering")
                required = (
                    {"f3", "f14"}
                    if fn.__name__ == "stock_board_industry_name_em"
                    else {
                        "f2",
                        "f3",
                        "f5",
                        "f6",
                    }
                )
                if not isinstance(row, dict) or not required.issubset(row):
                    raise _snapshot_error("missing required row fields")
                last_code = code
                seen.add((code, market))
                observed.append(row)
            if len(observed) > total:
                raise _snapshot_error("more raw rows than total")
            if len(rows) != expected_rows:
                raise _snapshot_error("raw page count differs from total", truncated=True)
            return SimpleNamespace(json=lambda: payload)

        result = bind(paginate, _get_page=page)(url, params, unique_field=None)
        if not isinstance(result, pd.DataFrame):
            raise _snapshot_error("expected a paginated data frame")
        if total is None or len(observed) != total:
            raise _snapshot_error("raw row count differs from total", truncated=True)
        if not result.empty:
            # The locked SDK sorts by f3 and retains raw f13 until its final column selection.
            result.attrs["eastmoney_market"] = result["f13"].tolist()
        return result

    return bind(fn, fetch_paginated_data=checked_paginate)(**kwargs)


class _Push2Stopped(RuntimeError):
    pass


def _push2_limited(exc: BaseException) -> bool:
    seen: set[int] = set()
    pending = [exc]
    while pending:
        error = pending.pop()
        if id(error) in seen:
            continue
        seen.add(id(error))
        if (
            type(error).__name__
            in {
                "Push2RateLimitError",
                "RemoteDisconnected",
                "ConnectionResetError",
            }
            or isinstance(error, _Push2Stopped)
            or getattr(getattr(error, "response", None), "status_code", None) == 429
        ):
            return True
        pending.extend(
            e
            for e in (*error.args, error.__cause__, error.__context__)
            if isinstance(e, BaseException)
        )
    return False


class _KlineUnavailable(QuantError):
    def __init__(self, endpoint: str, reason: str, *, stop_eastmoney: bool = False) -> None:
        self.stop_eastmoney = stop_eastmoney and endpoint in _EM_KLINES
        super().__init__(
            code=SOURCE_RATE_LIMITED,
            message=f"akshare {endpoint} unavailable: {reason}",
            details={"provider": "akshare", "endpoint": endpoint, "reason": reason},
        )


def _invalid_response(endpoint: str, reason: str) -> QuantError:
    return QuantError(
        code=CFG_INVALID,
        message=f"invalid akshare {endpoint} response: {reason}",
        details={"provider": "akshare", "endpoint": endpoint},
    )


def _bounded_kline_call(fn: object, endpoint: str, **kwargs: Any) -> Any:
    curl = importlib.import_module("curl_cffi")
    transport = importlib.import_module("curl_cffi.requests")
    ec = curl.CurlECode
    os_errno = curl.CurlInfo.OS_ERRNO
    network_codes = {
        ec.COULDNT_RESOLVE_HOST,
        ec.COULDNT_CONNECT,
        ec.OPERATION_TIMEDOUT,
        ec.SEND_ERROR,
        ec.RECV_ERROR,
        ec.PARTIAL_FILE,
    }
    used = False

    def get(url: str, *, params: dict[str, Any]) -> Any:
        nonlocal used
        parts = urlsplit(url)
        if used or parts.scheme != "https" or parts.netloc != _KLINE_HOSTS[endpoint]:
            raise _invalid_response(endpoint, "SDK changed its single-GET transport contract")
        used = True
        content = bytearray()
        over_limit = False

        def receive(chunk: bytes) -> int:
            nonlocal over_limit
            if len(content) + len(chunk) > _MAX_KLINE_BYTES:
                over_limit = True
                raise _invalid_response(endpoint, "response body exceeds size limit")
            content.extend(chunk)
            return len(chunk)

        try:
            with transport.Session(trust_env=False, curl_infos=[os_errno]) as session:
                response = session.get(
                    url,
                    params=params,
                    timeout=_KLINE_TIMEOUT_SEC,
                    allow_redirects=False,
                    http_version=curl.CurlHttpVersion.V1_1,
                    content_callback=receive,
                )
        except curl.CurlError as exc:
            if over_limit:
                raise _invalid_response(endpoint, "response body exceeds size limit") from None
            response = getattr(exc, "response", None)
            reset = (
                exc.code in (ec.RECV_ERROR, ec.SEND_ERROR)
                and response is not None
                and response.infos.get(os_errno)
                in (errno.ECONNRESET, getattr(errno, "WSAECONNRESET", errno.ECONNRESET))
            )
            if exc.code == ec.GOT_NOTHING or reset:
                raise _KlineUnavailable(
                    endpoint, "upstream disconnected", stop_eastmoney=True
                ) from exc
            if exc.code in network_codes:
                raise _KlineUnavailable(endpoint, f"transport error (curl {exc.code})") from exc
            raise
        if response.status_code in _UNAVAILABLE_STATUS:
            raise _KlineUnavailable(
                endpoint, f"HTTP {response.status_code}", stop_eastmoney=response.status_code == 429
            )
        if response.status_code != 200:
            raise _invalid_response(endpoint, f"unexpected HTTP {response.status_code}")
        response.content = bytes(content)
        if endpoint == _SINA_INDEX:
            return response

        payload = response.json()
        if not isinstance(payload, dict) or "data" not in payload or payload.get("rc", 0) != 0:
            raise _invalid_response(endpoint, "invalid Eastmoney K-line envelope")
        data = payload["data"]
        empty_stock = data is None and endpoint == _STOCK_KLINE
        if not empty_stock and not (
            isinstance(data, dict) and isinstance(data.get("klines"), list)
        ):
            raise _invalid_response(endpoint, "missing or invalid Eastmoney K-lines")
        return SimpleNamespace(json=lambda: payload)

    # Each locked SDK function loads `http.get` from its globals. Rebind only this
    # invocation so redirects, deadlines and retries cannot affect other SDK calls.
    if not isinstance(fn, FunctionType) or "http" not in fn.__code__.co_names:
        raise _invalid_response(endpoint, "SDK no longer exposes the HTTP transport seam")
    bounded = FunctionType(
        fn.__code__,
        dict(fn.__globals__, http=SimpleNamespace(get=get)),
        argdefs=fn.__defaults__,
        closure=fn.__closure__,
    )
    return bounded(**kwargs)


def _require_columns(raw: pd.DataFrame, endpoint: str, fields: Sequence[Sequence[str]]) -> None:
    if len(raw.index) == len(raw.columns) == 0:
        return
    if not raw.columns.is_unique or any(
        not any(col in raw.columns for col in aliases) for aliases in fields
    ):
        raise _invalid_response(endpoint, "missing or ambiguous required columns")


def _industry_boards(boards: pd.DataFrame) -> list[tuple[str, str]]:
    _require_columns(boards, "stock_board_industry_name_em", (("板块名称",), ("板块代码",)))
    result: list[tuple[str, str]] = []
    seen: set[str] = set()
    for name, code in zip(boards["板块名称"], boards["板块代码"], strict=True):
        if (
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(code, str)
            or re.fullmatch(r"BK[0-9]+", code) is None
            or code in seen
        ):
            raise _snapshot_error("invalid industry board name or code")
        seen.add(code)
        result.append((name.strip(), code))
    return result


def _bar_date(value: Any, endpoint: str) -> date:
    try:
        parsed = date.fromisoformat(value) if isinstance(value, str) else parse_optional_date(value)
    except (TypeError, ValueError) as exc:
        raise _invalid_response(endpoint, "invalid K-line date") from exc
    if parsed is None:
        raise _invalid_response(endpoint, "missing K-line date")
    return parsed


def _bar_number(value: Any, *, field: str, endpoint: str) -> float:
    try:
        number = require_float(value, field=field)
    except (QuantError, TypeError, ValueError, OverflowError) as exc:
        raise _invalid_response(endpoint, f"invalid {field}") from exc
    if isinstance(value, bool) or not math.isfinite(number):
        raise _invalid_response(endpoint, f"invalid {field}")
    return number


def _bar_prices(
    rec: dict[Any, Any], aliases: Sequence[Sequence[str]], endpoint: str
) -> dict[str, float]:
    prices = {
        field: _bar_number(first_present(rec, keys), field=field, endpoint=endpoint)
        for field, keys in zip(_OHLC, aliases, strict=True)
    }
    open_, high, low, close = (prices[field] for field in _OHLC)
    if not 0 < low <= min(open_, close) <= max(open_, close) <= high:
        raise _invalid_response(endpoint, "invalid OHLC relationship")
    return prices


def _dividend_report_periods(
    start: date,
    end: date,
    *,
    upper_bound: date | None = None,
) -> list[str]:
    """Generate quarterly/semi-annual report period dates bounded by ``min(end, upper_bound)``."""
    effective_end = min(end, upper_bound) if upper_bound is not None else end
    lower_bound = date(start.year - 1, 3, 31)
    if effective_end < lower_bound:
        return []

    periods: list[str] = []
    for year in range(start.year - 1, effective_end.year + 1):
        for month, day in _REPORT_QUARTER_ENDS:
            period_d = date(year, month, day)
            if lower_bound <= period_d <= effective_end:
                periods.append(fmt_date(period_d))
    return periods


class AKShareSource:
    """AKShare adapter for post-close spot snapshot, raw single-stock verification,
    per-10-share dividend normalization, trade calendar, index daily, and industry map.
    """

    name: str = "akshare"

    def __init__(
        self,
        *,
        client: Any | None = None,
        retry_times: int = 2,
        backoff_base_sec: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        today_fn: Callable[[], date] = today_shanghai,
        probe_sample_date: date | None = None,
        sdk_version: str | None = None,
        stock_identity_root: Path | None = None,
        push2_run_root: Path | None = None,
    ) -> None:
        if retry_times < 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"retry_times must be >= 0, got {retry_times}",
            )
        self.retry_times = retry_times
        self._backoff_base_sec = backoff_base_sec
        self._sleep_fn = sleep_fn
        self._today_fn = today_fn
        self._probe_sample_date = probe_sample_date
        self._sdk_version = sdk_version
        self._client: Any | None = client
        self._stock_identity_root = stock_identity_root
        self._push2_run_root = push2_run_root
        self._push2_stopped = False
        self._uses_sdk = client is None or (
            isinstance(client, ModuleType) and client.__name__ == "akshare"
        )
        self._em_kline_block: str | None = None

    def __repr__(self) -> str:
        return f"AKShareSource(retry_times={self.retry_times})"

    @property
    def sdk_version(self) -> str | None:
        if self._sdk_version is not None:
            return self._sdk_version
        try:
            mod = importlib.import_module("akshare")
            ver = getattr(mod, "__version__", None)
            return str(ver) if ver is not None else None
        except ImportError:
            return None

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            ak = importlib.import_module("akshare")
        except ImportError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message="akshare SDK is not installed; install optional extra 'sources'",
                details={"provider": self.name},
            ) from exc
        ver = getattr(ak, "__version__", None)
        if self._sdk_version is None and ver is not None:
            self._sdk_version = str(ver)
        self._client = ak
        return self._client

    def _call_api(self, endpoint: str, **kwargs: Any) -> pd.DataFrame:
        client = self._get_client()
        fn = getattr(client, endpoint, None)
        if fn is None:
            raise QuantError(
                code=SOURCE_UNSUPPORTED,
                message=f"akshare client does not expose endpoint {endpoint!r}",
                details={"provider": self.name, "endpoint": endpoint},
            )

        scope_root = self._push2_run_root
        if (
            scope_root is None
            and self._stock_identity_root is not None
            and modern_scope(self._stock_identity_root)
        ):
            scope_root = self._stock_identity_root
        scoped_stop = None
        if endpoint in _SCOPED_PUSH2 | _EM_KLINES:
            if scope_root is not None:
                scoped_stop = scope_root / "eastmoney-push2-stop.json"
            if self._push2_stopped or (scoped_stop is not None and scoped_stop.exists()):
                raise QuantError(
                    SOURCE_RATE_LIMITED,
                    "push2 halted in this run",
                    details={"stop_uri": str(scoped_stop) if scoped_stop is not None else None},
                )
            if endpoint in _SCOPED_PUSH2:
                return self._call_scoped_push2(scoped_stop, endpoint, fn, kwargs)
        if endpoint in _KLINE_HOSTS:
            if endpoint in _EM_KLINES and self._em_kline_block is not None:
                raise _KlineUnavailable(
                    endpoint,
                    f"Eastmoney K-lines stopped for this adapter after {self._em_kline_block}",
                )
            try:
                raw = (
                    _bounded_kline_call(fn, endpoint, **kwargs) if self._uses_sdk else fn(**kwargs)
                )
            except _KlineUnavailable as exc:
                if exc.stop_eastmoney:
                    self._em_kline_block = exc.message
                    self._record_push2_stop(scoped_stop, endpoint)
                raise
            except (TimeoutError, ConnectionError) as exc:
                if _push2_limited(exc):
                    self._record_push2_stop(scoped_stop, endpoint)
                raise _KlineUnavailable(endpoint, type(exc).__name__) from exc
            except (IndexError, KeyError, TypeError, ValueError) as exc:
                raise _invalid_response(endpoint, "SDK could not parse K-lines") from exc
            if not isinstance(raw, pd.DataFrame):
                raise _invalid_response(endpoint, "expected a DataFrame")
            return raw

        attempts = self.retry_times + 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                raw = fn(**kwargs)
                if endpoint == _CALENDAR and not isinstance(raw, pd.DataFrame):
                    raise _invalid_response(endpoint, "expected a DataFrame")
                if raw is None:
                    return pd.DataFrame()
                if not isinstance(raw, pd.DataFrame):
                    return pd.DataFrame(raw)
                return raw
            except QuantError:
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < attempts - 1:
                    delay = self._backoff_base_sec * (2**attempt)
                    logger.warning(
                        "akshare %s failed (attempt %d/%d): %s; retrying in %.2fs",
                        endpoint,
                        attempt + 1,
                        attempts,
                        exc,
                        delay,
                    )
                    self._sleep_fn(delay)
                    continue
                reason = (
                    "network_error"
                    if isinstance(exc, (TimeoutError, ConnectionError))
                    else "upstream_error"
                )
                raise QuantError(
                    code=SOURCE_RATE_LIMITED,
                    message=f"akshare request failed on {endpoint}: {exc}",
                    details={
                        "provider": self.name,
                        "endpoint": endpoint,
                        "attempts": attempts,
                        "reason": reason,
                    },
                ) from None

        raise QuantError(
            code=SOURCE_RATE_LIMITED,
            message=f"akshare request failed on {endpoint}: {last_exc}",
            details={"provider": self.name, "endpoint": endpoint, "reason": "upstream_error"},
        )

    def _call_scoped_push2(
        self, stop: Path | None, endpoint: str, fn: Any, kwargs: dict[str, Any]
    ) -> pd.DataFrame:
        try:
            raw = _one_attempt_push2(fn, kwargs) if self._uses_sdk else fn(**kwargs)
        except QuantError:
            raise
        except Exception as exc:
            if _push2_limited(exc):
                self._record_push2_stop(stop, endpoint)
                raise QuantError(SOURCE_RATE_LIMITED, f"push2 halted; evidence={stop}") from None
            if isinstance(exc, (TimeoutError, ConnectionError)):
                raise QuantError(SOURCE_RATE_LIMITED, f"akshare {endpoint} disconnected") from None
            raise _snapshot_error(
                f"SDK rejected {endpoint} payload ({type(exc).__name__})"
            ) from None
        if not isinstance(raw, pd.DataFrame):
            raise _snapshot_error(f"expected a data frame for {endpoint}")
        return raw

    def _record_push2_stop(self, stop: Path | None, endpoint: str) -> None:
        self._push2_stopped = True
        if stop is None:
            return
        try:
            stop.parent.mkdir(parents=True, exist_ok=True)
            with stop.open("x", encoding="utf-8") as handle:
                json.dump(
                    {
                        "endpoint": endpoint,
                        "stopped_at": datetime.now(SHANGHAI_TZ).isoformat(),
                        "reason": "429 or upstream disconnected; no further push2 request",
                    },
                    handle,
                )
        except FileExistsError:
            pass
        except OSError:
            block_identity_coverage(stop.parent, reason="cannot persist push2 stop evidence")

    def _exclude_legacy_event(self, endpoint: str, code: Any, raw: dict[Hashable, Any]) -> bool:
        root = self._stock_identity_root
        if (
            root is None
            or not isinstance(code, str)
            or not code.startswith("T")
            or not modern_scope(root)
        ):
            return False
        if code != EVENT_LEGACY_CODE:
            raise QuantError(CFG_INVALID, f"unapproved historical code returned by {endpoint}")
        event = str(raw.get("除权除息日", raw.get("ex_date", "")))
        if endpoint == "stock_fhps_em" and (
            (day := parse_optional_date(event)) is None or day >= MODERN_START
        ):
            block_identity_coverage(root, reason="unproven AKShare historical dividend")
        record_modern_rows(
            root,
            endpoint,
            [
                {
                    "raw_code": code,
                    "raw_row": {
                        key: None if pd.isna(value) else value for key, value in raw.items()
                    },
                    "disposition": "quarantined",
                    "reason": "exact endpoint alias; never normalized",
                }
            ],
            provider="akshare",
        )
        return True

    def _unsupported(self, dataset: str, reason: str) -> QuantError:
        return QuantError(
            code=SOURCE_UNSUPPORTED,
            message=f"akshare does not support {dataset}: {reason}",
            details={"provider": self.name, "dataset": dataset},
        )

    # --- Unsupported endpoints (explicitly raise SOURCE_UNSUPPORTED) ---

    def fetch_stock_basic(self) -> pd.DataFrame:
        raise self._unsupported("stock_basic", "historical delisted/LDP list requires tushare")

    def fetch_namechange(self) -> pd.DataFrame:
        raise self._unsupported("namechange", "historical ST namechange intervals require tushare")

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported(
            "adj_factor",
            "ADR-0003 forbids cross-source adj_factor; use tushare exclusively",
        )

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("daily_basic", "daily valuation metrics require tushare")

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("stk_limit", "daily price limits require tushare")

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("suspend", "daily suspend list requires tushare")

    # --- Financial PIT protocol methods (explicitly unsupported, ADR-0006) ---

    def resolve_financial_batch_mode(self) -> Literal["vip", "by_symbol"]:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    # --- Supported endpoints ---

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=TRADE_CAL_COLS)
        raw = self._call_api(_CALENDAR)
        _require_columns(raw, _CALENDAR, (("trade_date",),))
        if raw.empty:
            return pd.DataFrame(columns=TRADE_CAL_COLS)

        open_dates: set[date] = set()
        for value in raw["trade_date"].tolist():
            if type(value) is not date:
                raise _invalid_response(_CALENDAR, "expected Python date in trade_date")
            open_dates.add(value)

        # Dates outside the published opening-day span are unknown, not closed.
        start, end = max(start, min(open_dates)), min(end, max(open_dates))
        rows: list[dict[str, Any]] = []
        cursor = start
        while cursor <= end:
            rows.append(
                {
                    "exchange": "XSHG",
                    "trade_date": cursor,
                    "is_open": cursor in open_dates,
                }
            )
            if cursor == end:
                break
            cursor += timedelta(days=1)

        return pd.DataFrame(rows, columns=TRADE_CAL_COLS)

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raw = self._call_api("stock_zh_a_spot_em")
        if raw.empty:
            return pd.DataFrame(columns=DAILY_COLS)

        snap_date = self._today_fn()
        rows: list[dict[str, Any]] = []
        raw_markets = raw.attrs.get("eastmoney_market")
        markets = raw_markets if raw_markets is not None else [None] * len(raw)
        for rec, market in zip(raw.to_dict(orient="records"), markets, strict=True):
            code = rec.get("代码")
            instrument_id = infer_a_share_instrument_id(code)
            if market is not None and instrument_id is not None:
                expected_mic = {1: "XSHG", 0: "XSHE", 2: "XBSE"}.get(market)
                if expected_mic is None or (
                    not instrument_id.startswith(expected_mic + ":")
                    and not (market == 0 and instrument_id.startswith("XBSE:"))
                ):
                    continue
            if instrument_id is None:
                continue

            close_val = to_optional_float(rec.get("最新价"))
            if close_val is None:
                continue

            open_val = to_optional_float(rec.get("今开"))
            high_val = to_optional_float(rec.get("最高"))
            low_val = to_optional_float(rec.get("最低"))
            pre_close_val = to_optional_float(rec.get("昨收"))
            vol_lots = to_optional_float(rec.get("成交量")) or 0.0
            turnover = to_optional_float(rec.get("成交额")) or 0.0

            rec_date = parse_optional_date(first_present(rec, ("trade_date", "日期"))) or snap_date
            rows.append(
                {
                    "trade_date": rec_date,
                    "instrument_id": instrument_id,
                    "open": open_val,
                    "high": high_val,
                    "low": low_val,
                    "close": close_val,
                    "pre_close": pre_close_val,
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": turnover,
                    "source": self.name,
                }
            )

        if not rows:
            return pd.DataFrame(columns=DAILY_COLS)

        df = pd.DataFrame(rows, columns=DAILY_COLS)
        if df.duplicated(subset=["trade_date", "instrument_id"]).any():
            raise _snapshot_error("duplicate canonical snapshot instrument")
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_daily_by_symbol(
        self,
        instrument_id: str,
        start: date,
        end: date,
    ) -> pd.DataFrame:
        """Fetch raw unadjusted daily bars for a single symbol (Layer 3 targeted verification).

        Strictly passes ``adjust=""`` to prohibit supplier forward/backward adjusted prices.
        """
        if start > end:
            return pd.DataFrame(columns=DAILY_COLS)
        canonical = normalize_instrument_id(instrument_id)
        _, code = canonical.split(":")
        date_keys = ("日期", "date")
        volume_keys = ("成交量", "volume")
        amount_keys = ("成交额", "amount")
        raw = self._call_api(
            _STOCK_KLINE,
            symbol=code,
            period="daily",
            start_date=fmt_date(start),
            end_date=fmt_date(end),
            adjust="",  # Hard prohibition: NEVER "qfq" or "hfq"
        )
        _require_columns(raw, _STOCK_KLINE, (date_keys, *_STOCK_OHLC, volume_keys, amount_keys))

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            td = _bar_date(first_present(rec, date_keys), _STOCK_KLINE)
            if not start <= td <= end:
                continue
            vol_lots = _bar_number(
                first_present(rec, volume_keys), field="volume", endpoint=_STOCK_KLINE
            )
            turnover = _bar_number(
                first_present(rec, amount_keys), field="amount", endpoint=_STOCK_KLINE
            )
            if vol_lots < 0 or turnover < 0:
                raise _invalid_response(_STOCK_KLINE, "negative volume or amount")
            rows.append(
                {
                    "trade_date": td,
                    "instrument_id": canonical,
                    **_bar_prices(rec, _STOCK_OHLC, _STOCK_KLINE),
                    "pre_close": None,
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": turnover,
                    "source": self.name,
                }
            )
        if not rows:
            return pd.DataFrame(columns=DAILY_COLS)
        df = pd.DataFrame(rows, columns=DAILY_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_daily_by_date(
        self,
        trade_date: date,
        *,
        symbols: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """Fetch raw daily bars for ``trade_date``.

        - When ``symbols`` is provided, fetches targeted unadjusted bars per symbol.
        - When ``symbols`` is omitted and ``trade_date == today``, uses the single-call
          full-market spot snapshot and drops rows with incomplete OHLC rather than
          fabricating ``open = high = low = close``.
        - For historical dates without ``symbols``, raises ``SOURCE_UNSUPPORTED`` to
          prevent crawling all 5,000 stocks via AKShare (ADR-0003).
        """
        if symbols is not None:
            frames = [self.fetch_daily_by_symbol(sym, trade_date, trade_date) for sym in symbols]
            non_empty = [f for f in frames if not f.empty]
            if not non_empty:
                return pd.DataFrame(columns=DAILY_COLS)
            df = pd.concat(non_empty, ignore_index=True)
            return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
                drop=True
            )

        if trade_date != self._today_fn():
            raise self._unsupported(
                "daily",
                "full-market historical daily crawl by trade_date is disabled on akshare; "
                "pass explicit symbols or use fetch_daily_by_symbol for targeted verification",
            )

        spot = self.fetch_market_spot_snapshot()
        if spot.empty:
            return spot
        filtered = spot.loc[spot["trade_date"] == trade_date].dropna(
            subset=["open", "high", "low", "close"]
        )
        return filtered.reset_index(drop=True)

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        """Fetch implemented dividends and convert AKShare per-10-share values via ``÷ 10``."""
        if start > end:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        rows: list[dict[str, Any]] = []
        periods = _dividend_report_periods(start, end, upper_bound=self._today_fn())
        for period in periods:
            raw = self._call_api("stock_fhps_em", date=period)
            if raw.empty:
                continue
            period_date = parse_optional_date(period)

            for rec in raw.to_dict(orient="records"):
                if self._exclude_legacy_event("stock_fhps_em", rec.get("代码"), rec):
                    continue
                progress = first_present(rec, ("方案进度", "进度"))
                if progress is not None and "实施" not in str(progress):
                    continue

                ex_d = parse_optional_date(first_present(rec, ("除权除息日", "ex_date")))
                if ex_d is None or ex_d < start or ex_d > end:
                    continue

                instrument_id = infer_a_share_instrument_id(rec.get("代码"))
                if instrument_id is None:
                    continue

                cash_per_10 = to_decimal(
                    first_present(rec, ("现金分红-现金分红比例", "派息(每10股)", "派息"))
                )
                cash_per_share = (cash_per_10 / _TEN) if cash_per_10 is not None else Decimal("0")

                total_bonus_per_10 = to_decimal(
                    first_present(rec, ("送转股份-送转总比例", "送转总比例"))
                )
                if total_bonus_per_10 is not None:
                    bonus_per_share = total_bonus_per_10 / _TEN
                else:
                    bo_per_10 = to_decimal(
                        first_present(rec, ("送转股份-送股比例", "送股(每10股)", "送股"))
                    ) or Decimal("0")
                    co_per_10 = to_decimal(
                        first_present(rec, ("送转股份-转股比例", "转增(每10股)", "转增"))
                    ) or Decimal("0")
                    bonus_per_share = (bo_per_10 + co_per_10) / _TEN

                end_d = (
                    parse_optional_date(first_present(rec, ("报告期", "分红年度", "end_date")))
                    or period_date
                )
                rows.append(
                    {
                        "instrument_id": instrument_id,
                        "end_date": end_d,
                        "ann_date": parse_optional_date(
                            first_present(rec, ("预案公告日", "最新公告日期", "ann_date"))
                        ),
                        "record_date": parse_optional_date(
                            first_present(rec, ("股权登记日", "record_date"))
                        ),
                        "ex_date": ex_d,
                        "pay_date": parse_optional_date(first_present(rec, ("派息日", "pay_date"))),
                        "div_listdate": parse_optional_date(
                            first_present(rec, ("红股上市日", "div_listdate"))
                        ),
                        "cash_div_per_share": float(cash_per_share),
                        "bonus_ratio": float(bonus_per_share),
                        "source": self.name,
                    }
                )

        if not rows:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        df = pd.DataFrame(rows, columns=DIVIDEND_COLS)
        df = df.drop_duplicates(subset=["instrument_id", "end_date", "ex_date"], keep="last")
        return df.sort_values(["ex_date", "instrument_id"], kind="mergesort").reset_index(drop=True)

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        return self._fetch_index_daily(index_id, start, end, allow_fallback=True)

    def _fetch_index_daily(
        self, index_id: str, start: date, end: date, *, allow_fallback: bool
    ) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)
        canonical = normalize_instrument_id(index_id)
        _, lower_sym = to_qlib_symbol(canonical)
        endpoint = _SINA_INDEX
        try:
            raw = self._call_api(endpoint, symbol=lower_sym)
        except _KlineUnavailable as exc:
            em_symbol = _EM_INDEX_SYMBOLS.get(canonical) if allow_fallback else None
            if em_symbol is None:
                raise
            if self._em_kline_block is None:
                logger.warning("%s; trying Eastmoney once for %s", exc.message, canonical)
            endpoint = _EM_INDEX
            raw = self._call_api(
                endpoint, symbol=em_symbol, start_date=fmt_date(start), end_date=fmt_date(end)
            )

        aliases = tuple((field,) for field in _OHLC)
        _require_columns(raw, endpoint, (("date",), *aliases))
        bars: dict[date, dict[str, float]] = {}
        for rec in raw.to_dict(orient="records"):
            td = _bar_date(rec["date"], endpoint)
            prices = _bar_prices(rec, aliases, endpoint)
            if bars.setdefault(td, prices) != prices:
                raise _invalid_response(endpoint, f"conflicting K-lines for {td}")
        if self._stock_identity_root is not None:
            path = self._stock_identity_root / "canonical" / "trade_cal.parquet"
            if path.is_file():
                calendar = pd.read_parquet(path, columns=["trade_date", "is_open"])
                expected = {
                    day
                    for row in calendar.to_dict("records")
                    if row["is_open"]
                    and (day := _bar_date(row["trade_date"], endpoint)) >= start
                    and day <= end
                }
                if expected - bars.keys():
                    raise _invalid_response(endpoint, "missing canonical open index sessions")

        rows = [
            {"trade_date": td, "index_id": canonical, **bars[td], "source": self.name}
            for td in sorted(bars)
            if start <= td <= end
        ]
        return pd.DataFrame(rows, columns=INDEX_DAILY_COLS)

    def fetch_industry_map(self) -> pd.DataFrame:
        boards = self._call_api("stock_board_industry_name_em")
        if boards.empty:
            return pd.DataFrame(columns=INDUSTRY_MAP_COLS)

        rows: list[dict[str, Any]] = []
        for board_name, board_code in _industry_boards(boards):
            cons = self._call_api("stock_board_industry_cons_em", symbol=board_code)
            if cons.empty:
                continue
            code_col = "代码" if "代码" in cons.columns else cons.columns[0]
            for record in cons.to_dict(orient="records"):
                raw_code = record[code_col]
                if self._exclude_legacy_event("stock_board_industry_cons_em", raw_code, record):
                    continue
                instrument_id = infer_a_share_instrument_id(raw_code)
                if instrument_id is None:
                    continue
                root = self._stock_identity_root
                if instrument_id == "XSHG:600018" and root is not None and modern_scope(root):
                    block_identity_coverage(
                        root, reason="AKShare snapshot lacks 600018 industry interval"
                    )
                rows.append(
                    {
                        "instrument_id": instrument_id,
                        "industry_l1": board_name,
                        "effective_from": None,
                        "effective_to": None,
                        "pit_quality": "current_snapshot_approx",
                        "source": self.name,
                    }
                )

        if not rows:
            return pd.DataFrame(columns=INDUSTRY_MAP_COLS)

        df = pd.DataFrame(rows, columns=INDUSTRY_MAP_COLS)
        df = df.drop_duplicates(subset=["instrument_id"], keep="first")
        return df.sort_values("instrument_id", kind="mergesort").reset_index(drop=True)

    def _probe_one(
        self,
        fn: Callable[[], pd.DataFrame],
        *,
        require_non_empty: bool = False,
    ) -> EndpointCapability:
        now = datetime.now(SHANGHAI_TZ)
        try:
            df = fn()
            if require_non_empty and df.empty:
                return EndpointCapability(
                    status="unavailable",
                    verified_at=now,
                    note="upstream returned empty dataset",
                )
            return EndpointCapability(
                status="verified",
                verified_at=now,
                note=f"ok (rows={len(df)})",
            )
        except QuantError as exc:
            return EndpointCapability(
                status="unavailable",
                verified_at=now,
                note=exc.message,
            )
        except Exception as exc:
            return EndpointCapability(
                status="unavailable",
                verified_at=now,
                note=str(exc),
            )

    def probe(self) -> dict[str, EndpointCapability]:
        sample_end = self._probe_sample_date or self._today_fn()
        sample_start = sample_end - timedelta(days=14)
        sample_date = sample_end

        results: dict[str, EndpointCapability] = {}

        def _probe_trade_cal() -> pd.DataFrame:
            nonlocal sample_date
            cal = self.fetch_trade_cal(sample_start, sample_end)
            if not cal.empty:
                open_rows = cal.loc[cal["is_open"]]
                if not open_rows.empty:
                    sample_date = open_rows["trade_date"].iloc[-1]
            return cal

        def _probe_industry_minimal() -> pd.DataFrame:
            boards = self._call_api("stock_board_industry_name_em")
            if boards.empty:
                return boards
            _, code = _industry_boards(boards)[0]
            return self._call_api("stock_board_industry_cons_em", symbol=code)

        results["trade_cal"] = self._probe_one(_probe_trade_cal, require_non_empty=True)
        results["daily"] = self._probe_one(
            lambda: self.fetch_daily_by_symbol("XSHG:600000", sample_date, sample_date),
            require_non_empty=True,
        )
        results["dividend"] = self._probe_one(
            lambda: self._call_api("stock_fhps_em", date=f"{sample_date.year - 1}1231")
        )
        results["index_daily"] = self._probe_one(
            lambda: self._fetch_index_daily(
                "XSHG:000300", sample_start, sample_date, allow_fallback=False
            ),
            require_non_empty=True,
        )
        results["industry_map"] = self._probe_one(_probe_industry_minimal)
        results["market_spot"] = self._probe_one(self.fetch_market_spot_snapshot)
        return results


__all__ = ["AKShareSource"]
