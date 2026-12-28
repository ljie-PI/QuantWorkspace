"""Tushare Pro (2,000-point optimized) DataSource adapter (p1 §2.0–§2.3, ADR-0003)."""

from __future__ import annotations

import importlib
import logging
import os
import re
import time
from collections import deque
from collections.abc import Callable
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pandas as pd

from qw.core.config import TushareSourceConfig
from qw.core.errors import (
    CFG_INVALID,
    SOURCE_AUTH_FAILED,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, derive_board, normalize_instrument_id
from qw.core.run_log import SHANGHAI_TZ

logger = logging.getLogger(__name__)

_EXCHANGE_TO_MIC: dict[str, str] = {
    "SSE": "XSHG",
    "SH": "XSHG",
    "XSHG": "XSHG",
    "SZSE": "XSHE",
    "SZ": "XSHE",
    "XSHE": "XSHE",
    "BSE": "XBSE",
    "BJ": "XBSE",
    "XBSE": "XBSE",
}

_MIC_TO_TS_SUFFIX: dict[str, str] = {
    "XSHG": "SH",
    "XSHE": "SZ",
    "XBSE": "BJ",
}

_B_SHARE_PREFIXES: tuple[str, ...] = ("900", "200")

_AUTH_KEYWORDS: tuple[str, ...] = (
    "没有接口访问权限",
    "没有权限",
    "权限",
    "积分",
    "无效",
    "token不对",
    "token无效",
    "token错误",
    "invalid token",
    "unauthorized",
    "permission",
    "forbidden",
    "401",
    "403",
)

_RATE_LIMIT_KEYWORDS: tuple[str, ...] = (
    "每分钟最多访问",
    "频率",
    "限流",
    "频繁",
    "rate limit",
    "too many requests",
    "429",
)

_TOKEN_ASSIGN_RE = re.compile(r"(token\s*[=:]\s*)([^\s,;'\")\]]+)", re.IGNORECASE)

_STOCK_BASIC_FIELDS = (
    "ts_code,symbol,name,market,exchange,curr_type,list_status,list_date,delist_date"
)
_DAILY_BASIC_FIELDS = "ts_code,trade_date,turnover_rate,circ_mv,total_mv,pe_ttm,pb"
_DIVIDEND_FIELDS = (
    "ts_code,end_date,ann_date,div_proc,stk_div,stk_bo_rate,stk_co_rate,"
    "cash_div,cash_div_tax,record_date,ex_date,pay_date,div_listdate"
)

_TRADE_CAL_COLS = ["exchange", "trade_date", "is_open"]
_STOCK_BASIC_COLS = [
    "instrument_id",
    "symbol",
    "exchange",
    "board",
    "list_status",
    "list_date",
    "delist_date",
]
_NAMECHANGE_COLS = ["instrument_id", "name", "start_date", "end_date", "is_st"]
_DAILY_COLS = [
    "trade_date",
    "instrument_id",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "volume_shares",
    "turnover_cny",
    "source",
]
_ADJ_FACTOR_COLS = ["trade_date", "instrument_id", "adj_factor", "source"]
_DAILY_BASIC_COLS = [
    "trade_date",
    "instrument_id",
    "turnover_rate",
    "circ_mv_cny",
    "total_mv_cny",
    "pe_ttm",
    "pb",
    "source",
]
_STK_LIMIT_COLS = ["trade_date", "instrument_id", "up_limit", "down_limit", "source"]
_SUSPEND_COLS = ["trade_date", "instrument_id", "suspend_type", "source"]
_DIVIDEND_COLS = [
    "instrument_id",
    "end_date",
    "ann_date",
    "record_date",
    "ex_date",
    "pay_date",
    "div_listdate",
    "cash_div_per_share",
    "bonus_ratio",
    "source",
]
_INDEX_DAILY_COLS = ["trade_date", "index_id", "open", "high", "low", "close", "source"]
_INDUSTRY_MAP_COLS = [
    "instrument_id",
    "industry_l1",
    "effective_from",
    "effective_to",
    "pit_quality",
    "source",
]


def _redact_token(text: str, token: str | None) -> str:
    redacted = _TOKEN_ASSIGN_RE.sub(r"\1***REDACTED***", text)
    if token:
        redacted = redacted.replace(token, "***REDACTED***")
    return redacted


def _fmt_date(d: date) -> str:
    return d.strftime("%Y%m%d")


def _parse_optional_date(val: Any) -> date | None:
    if val is None or pd.isna(val):
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    text = str(val).strip()
    if not text or text.lower() in ("none", "nan", "nat"):
        return None
    if len(text) == 8 and text.isdigit():
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    return date.fromisoformat(text[:10])


def _parse_required_date(val: Any, *, field: str) -> date:
    parsed = _parse_optional_date(val)
    if parsed is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"missing required date value for field {field!r}",
            details={"field": field},
        )
    return parsed


def _to_optional_float(val: Any) -> float | None:
    if val is None or pd.isna(val):
        return None
    return float(val)


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or pd.isna(val):
        return None
    text = str(val).strip()
    if not text or text.lower() in ("none", "nan"):
        return None
    return Decimal(text)


def _to_tushare_code(instrument_id: str) -> str:
    canonical = normalize_instrument_id(instrument_id)
    exchange, code = canonical.split(":")
    return f"{code}.{_MIC_TO_TS_SUFFIX[exchange]}"


def _is_st_name(name: str) -> bool:
    upper = name.strip().upper()
    return ("ST" in upper) or ("退" in upper)


def _is_auth_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(kw in msg for kw in _AUTH_KEYWORDS)


def _is_rate_limit_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(kw in msg for kw in _RATE_LIMIT_KEYWORDS)


class TushareSource:
    """Tushare Pro adapter strictly fetching raw unadjusted prices by ``trade_date``."""

    name: str = "tushare"

    def __init__(
        self,
        *,
        token: str | None = None,
        client: Any | None = None,
        config: TushareSourceConfig | None = None,
        max_calls_per_min: int | None = None,
        retry_times: int | None = None,
        dividend_page_size: int = 2000,
        backoff_base_sec: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
        probe_sample_date: date | None = None,
        sdk_version: str | None = None,
    ) -> None:
        cfg = config or TushareSourceConfig()
        self.max_calls_per_min: int = (
            max_calls_per_min if max_calls_per_min is not None else cfg.max_calls_per_min
        )
        self.retry_times: int = retry_times if retry_times is not None else cfg.retry_times
        if self.max_calls_per_min <= 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"max_calls_per_min must be > 0, got {self.max_calls_per_min}",
            )
        if self.retry_times < 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"retry_times must be >= 0, got {self.retry_times}",
            )
        if dividend_page_size <= 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"dividend_page_size must be > 0, got {dividend_page_size}",
            )
        self.dividend_page_size: int = dividend_page_size
        self._backoff_base_sec: float = backoff_base_sec
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn
        self._probe_sample_date = probe_sample_date
        self._sdk_version = sdk_version
        self._token: str | None = (
            token.strip() if token is not None else os.environ.get("TUSHARE_TOKEN", "").strip()
        ) or None
        self._client: Any | None = client
        self._call_timestamps: deque[float] = deque()
        self.last_stock_basic_filtered_b_shares: int = 0

    def __repr__(self) -> str:
        return (
            f"TushareSource(max_calls_per_min={self.max_calls_per_min}, "
            f"retry_times={self.retry_times})"
        )

    @property
    def sdk_version(self) -> str | None:
        if self._sdk_version is not None:
            return self._sdk_version
        try:
            mod = importlib.import_module("tushare")
            ver = getattr(mod, "__version__", None)
            return str(ver) if ver is not None else None
        except ImportError:
            return None

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        if not self._token:
            raise QuantError(
                code=SOURCE_AUTH_FAILED,
                message="TUSHARE_TOKEN environment variable is not set",
                details={"provider": self.name},
            )
        try:
            ts = importlib.import_module("tushare")
        except ImportError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message="tushare SDK is not installed; install optional extra 'sources'",
                details={"provider": self.name},
            ) from exc
        ver = getattr(ts, "__version__", None)
        if self._sdk_version is None and ver is not None:
            self._sdk_version = str(ver)
        self._client = ts.pro_api(self._token)
        return self._client

    def _throttle(self) -> None:
        now = self._clock_fn()
        window = 60.0
        while self._call_timestamps and (now - self._call_timestamps[0]) >= window:
            self._call_timestamps.popleft()
        if len(self._call_timestamps) >= self.max_calls_per_min:
            wait = window - (now - self._call_timestamps[0])
            if wait > 0:
                self._sleep_fn(wait)
            after = self._clock_fn()
            if after <= now:
                # Fake clock did not advance during sleep; evict oldest to avoid spin
                self._call_timestamps.popleft()
                now = after
            else:
                now = after
                while self._call_timestamps and (now - self._call_timestamps[0]) >= window:
                    self._call_timestamps.popleft()
        self._call_timestamps.append(now)

    def _call_api(self, endpoint: str, **kwargs: Any) -> pd.DataFrame:
        client = self._get_client()
        fn = getattr(client, endpoint, None)
        if fn is None:
            raise QuantError(
                code=SOURCE_UNSUPPORTED,
                message=f"tushare client does not expose endpoint {endpoint!r}",
                details={"provider": self.name, "endpoint": endpoint},
            )

        attempts = self.retry_times + 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            self._throttle()
            try:
                raw = fn(**kwargs)
                if raw is None:
                    return pd.DataFrame()
                if not isinstance(raw, pd.DataFrame):
                    return pd.DataFrame(raw)
                return raw
            except QuantError:
                raise
            except Exception as exc:
                last_exc = exc
                redacted = _redact_token(str(exc), self._token)
                is_rate_limited = _is_rate_limit_error(exc)
                if not is_rate_limited and _is_auth_error(exc):
                    raise QuantError(
                        code=SOURCE_AUTH_FAILED,
                        message=f"tushare permission/auth error on {endpoint}: {redacted}",
                        details={"provider": self.name, "endpoint": endpoint},
                    ) from None

                retryable = is_rate_limited or isinstance(
                    exc, (TimeoutError, ConnectionError)
                )
                if retryable and attempt < attempts - 1:
                    delay = self._backoff_base_sec * (2**attempt)
                    logger.warning(
                        "tushare %s transient/rate-limit error (attempt %d/%d): %s; "
                        "retrying in %.2fs",
                        endpoint,
                        attempt + 1,
                        attempts,
                        redacted,
                        delay,
                    )
                    self._sleep_fn(delay)
                    continue

                if _is_rate_limit_error(exc):
                    raise QuantError(
                        code=SOURCE_RATE_LIMITED,
                        message=(
                            f"tushare rate limit exhausted on {endpoint} after "
                            f"{attempts} attempts: {redacted}"
                        ),
                        details={
                            "provider": self.name,
                            "endpoint": endpoint,
                            "attempts": attempts,
                        },
                    ) from None

                raise QuantError(
                    code=SOURCE_RATE_LIMITED,
                    message=f"tushare request failed on {endpoint}: {redacted}",
                    details={
                        "provider": self.name,
                        "endpoint": endpoint,
                        "attempts": attempt + 1,
                    },
                ) from None

        # Unreachable because loop always returns or raises
        raise QuantError(
            code=SOURCE_RATE_LIMITED,
            message=f"tushare request failed on {endpoint}: "
            f"{_redact_token(str(last_exc), self._token)}",
            details={"provider": self.name, "endpoint": endpoint},
        )

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        raw = self._call_api(
            "trade_cal",
            exchange="SSE",
            start_date=_fmt_date(start),
            end_date=_fmt_date(end),
            fields="exchange,cal_date,is_open",
        )
        if raw.empty:
            return pd.DataFrame(columns=_TRADE_CAL_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            ex_raw = str(rec.get("exchange", "SSE")).strip().upper()
            exchange = _EXCHANGE_TO_MIC.get(ex_raw, ex_raw)
            trade_d = _parse_required_date(rec.get("cal_date"), field="cal_date")
            is_open_val = rec.get("is_open", 0)
            is_open = bool(int(is_open_val)) if not isinstance(is_open_val, bool) else is_open_val
            rows.append({"exchange": exchange, "trade_date": trade_d, "is_open": is_open})

        df = pd.DataFrame(rows, columns=_TRADE_CAL_COLS)
        df = df.drop_duplicates(subset=["exchange", "trade_date"], keep="last")
        return df.sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    def fetch_stock_basic(self) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        for list_status in ("L", "D", "P"):
            part = self._call_api(
                "stock_basic",
                list_status=list_status,
                fields=_STOCK_BASIC_FIELDS,
            )
            if not part.empty:
                frames.append(part)

        if not frames:
            self.last_stock_basic_filtered_b_shares = 0
            return pd.DataFrame(columns=_STOCK_BASIC_COLS)

        combined = pd.concat(frames, ignore_index=True)
        rows: list[dict[str, Any]] = []
        filtered_b_shares = 0

        for rec in combined.to_dict(orient="records"):
            ts_code = str(rec.get("ts_code", "")).strip()
            raw_symbol = str(rec.get("symbol", "")).strip()
            if not raw_symbol and "." in ts_code:
                raw_symbol = ts_code.split(".")[0]

            curr_raw = rec.get("curr_type")
            curr_type = (
                str(curr_raw).strip().upper()
                if curr_raw is not None and not pd.isna(curr_raw)
                else ""
            )

            # Filter non-CNY and B-share prefixes (900xxx / 200xxx) BEFORE derive_board
            if (curr_type and curr_type != "CNY") or raw_symbol.startswith(_B_SHARE_PREFIXES):
                filtered_b_shares += 1
                continue

            instrument_id = normalize_instrument_id(ts_code)
            exchange, symbol = instrument_id.split(":")
            market_raw = rec.get("market")
            market = (
                str(market_raw).strip()
                if market_raw is not None and not pd.isna(market_raw)
                else None
            )
            board = derive_board(exchange, symbol, tushare_market=market)

            rows.append(
                {
                    "instrument_id": instrument_id,
                    "symbol": symbol,
                    "exchange": exchange,
                    "board": board,
                    "list_status": str(rec.get("list_status", "")).strip().upper(),
                    "list_date": _parse_optional_date(rec.get("list_date")),
                    "delist_date": _parse_optional_date(rec.get("delist_date")),
                }
            )

        self.last_stock_basic_filtered_b_shares = filtered_b_shares
        logger.info(
            "tushare fetch_stock_basic: kept=%d filtered_non_cny_or_b_shares=%d",
            len(rows),
            filtered_b_shares,
        )

        if not rows:
            return pd.DataFrame(columns=_STOCK_BASIC_COLS)

        df = pd.DataFrame(rows, columns=_STOCK_BASIC_COLS)
        df = df.drop_duplicates(subset=["instrument_id"], keep="first")
        return df.sort_values("instrument_id", kind="mergesort").reset_index(drop=True)

    def fetch_namechange(self) -> pd.DataFrame:
        raw = self._call_api(
            "namechange",
            fields="ts_code,name,start_date,end_date",
        )
        if raw.empty:
            return pd.DataFrame(columns=_NAMECHANGE_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            name_text = str(rec.get("name", "")).strip()
            rows.append(
                {
                    "instrument_id": instrument_id,
                    "name": name_text,
                    "start_date": _parse_optional_date(rec.get("start_date")),
                    "end_date": _parse_optional_date(rec.get("end_date")),
                    "is_st": _is_st_name(name_text),
                }
            )
        return pd.DataFrame(rows, columns=_NAMECHANGE_COLS)

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("daily", trade_date=_fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=_DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            td = _parse_required_date(rec.get("trade_date"), field="trade_date")
            vol_lots = float(rec["vol"]) if not pd.isna(rec.get("vol")) else 0.0
            amount_k = float(rec["amount"]) if not pd.isna(rec.get("amount")) else 0.0
            rows.append(
                {
                    "trade_date": td,
                    "instrument_id": instrument_id,
                    "open": float(rec["open"]),
                    "high": float(rec["high"]),
                    "low": float(rec["low"]),
                    "close": float(rec["close"]),
                    "pre_close": _to_optional_float(rec.get("pre_close")),
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": amount_k * 1000.0,
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_DAILY_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("adj_factor", trade_date=_fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=_ADJ_FACTOR_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            rows.append(
                {
                    "trade_date": _parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "adj_factor": float(rec["adj_factor"]),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_ADJ_FACTOR_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api(
            "daily_basic",
            trade_date=_fmt_date(trade_date),
            fields=_DAILY_BASIC_FIELDS,
        )
        if raw.empty:
            return pd.DataFrame(columns=_DAILY_BASIC_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            tr_pct = _to_optional_float(rec.get("turnover_rate"))
            circ_wan = _to_optional_float(rec.get("circ_mv"))
            total_wan = _to_optional_float(rec.get("total_mv"))
            rows.append(
                {
                    "trade_date": _parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "turnover_rate": tr_pct / 100.0 if tr_pct is not None else None,
                    "circ_mv_cny": circ_wan * 10000.0 if circ_wan is not None else None,
                    "total_mv_cny": total_wan * 10000.0 if total_wan is not None else None,
                    "pe_ttm": _to_optional_float(rec.get("pe_ttm")),
                    "pb": _to_optional_float(rec.get("pb")),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_DAILY_BASIC_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("stk_limit", trade_date=_fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=_STK_LIMIT_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            rows.append(
                {
                    "trade_date": _parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "up_limit": float(rec["up_limit"]),
                    "down_limit": float(rec["down_limit"]),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_STK_LIMIT_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("suspend_d", trade_date=_fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=_SUSPEND_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            stype = rec.get("suspend_type")
            suspend_type = (
                str(stype).strip().upper() if stype is not None and not pd.isna(stype) else "S"
            )
            rows.append(
                {
                    "trade_date": _parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "suspend_type": suspend_type or "S",
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_SUSPEND_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=_DIVIDEND_COLS)
        page_size = self.dividend_page_size
        offset = 0
        pages: list[pd.DataFrame] = []
        single_day_kwargs: dict[str, Any] = {"ex_date": _fmt_date(start)} if start == end else {}

        while True:
            page = self._call_api(
                "dividend",
                limit=page_size,
                offset=offset,
                fields=_DIVIDEND_FIELDS,
                **single_day_kwargs,
            )
            if not page.empty:
                pages.append(page)
            if len(page) < page_size:
                break
            offset += page_size

        if not pages:
            return pd.DataFrame(columns=_DIVIDEND_COLS)

        combined = pd.concat(pages, ignore_index=True)
        rows: list[dict[str, Any]] = []
        for rec in combined.to_dict(orient="records"):
            proc_raw = rec.get("div_proc")
            proc = str(proc_raw).strip() if proc_raw is not None and not pd.isna(proc_raw) else ""
            if proc != "实施":
                continue

            ex_d = _parse_optional_date(rec.get("ex_date"))
            if ex_d is None or ex_d < start or ex_d > end:
                continue

            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            cash_tax = _to_decimal(rec.get("cash_div_tax"))
            cash_div_per_share = float(cash_tax) if cash_tax is not None else 0.0

            stk_div = _to_decimal(rec.get("stk_div"))
            if stk_div is not None:
                bonus_dec = stk_div
            else:
                bo = _to_decimal(rec.get("stk_bo_rate")) or Decimal("0")
                co = _to_decimal(rec.get("stk_co_rate")) or Decimal("0")
                bonus_dec = bo + co

            rows.append(
                {
                    "instrument_id": instrument_id,
                    "end_date": _parse_optional_date(rec.get("end_date")),
                    "ann_date": _parse_optional_date(rec.get("ann_date")),
                    "record_date": _parse_optional_date(rec.get("record_date")),
                    "ex_date": ex_d,
                    "pay_date": _parse_optional_date(rec.get("pay_date")),
                    "div_listdate": _parse_optional_date(rec.get("div_listdate")),
                    "cash_div_per_share": cash_div_per_share,
                    "bonus_ratio": float(bonus_dec),
                    "source": self.name,
                }
            )

        if not rows:
            return pd.DataFrame(columns=_DIVIDEND_COLS)

        df = pd.DataFrame(rows, columns=_DIVIDEND_COLS)
        df = df.drop_duplicates(subset=["instrument_id", "end_date", "ex_date"], keep="last")
        return df.sort_values(["ex_date", "instrument_id"], kind="mergesort").reset_index(drop=True)

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        canonical_id = normalize_instrument_id(index_id)
        ts_code = _to_tushare_code(canonical_id)
        raw = self._call_api(
            "index_daily",
            ts_code=ts_code,
            start_date=_fmt_date(start),
            end_date=_fmt_date(end),
        )
        if raw.empty:
            return pd.DataFrame(columns=_INDEX_DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            rows.append(
                {
                    "trade_date": _parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "index_id": canonical_id,
                    "open": float(rec["open"]),
                    "high": float(rec["high"]),
                    "low": float(rec["low"]),
                    "close": float(rec["close"]),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_INDEX_DAILY_COLS)
        return df.sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    def fetch_industry_map(self) -> pd.DataFrame:
        raw = self._call_api("index_member_all", is_new="Y")
        if raw.empty:
            return pd.DataFrame(columns=_INDUSTRY_MAP_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            ind_val = rec.get("l1_name") or rec.get("index_name") or rec.get("industry") or ""
            in_d = _parse_optional_date(rec.get("in_date"))
            out_d = _parse_optional_date(rec.get("out_date"))
            rows.append(
                {
                    "instrument_id": instrument_id,
                    "industry_l1": str(ind_val).strip(),
                    "effective_from": in_d,
                    "effective_to": out_d,
                    "pit_quality": "pit_exact" if in_d is not None else "current_snapshot_approx",
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=_INDUSTRY_MAP_COLS)
        return df.sort_values("instrument_id", kind="mergesort").reset_index(drop=True)

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raise QuantError(
            code=SOURCE_UNSUPPORTED,
            message="tushare does not support single-call full-market spot snapshot",
            details={"provider": self.name, "dataset": "market_spot"},
        )

    def _probe_one(
        self,
        fn: Callable[[], pd.DataFrame],
        *,
        note_fn: Callable[[pd.DataFrame], str] | None = None,
    ) -> EndpointCapability:
        now = datetime.now(SHANGHAI_TZ)
        try:
            df = fn()
            note = note_fn(df) if note_fn is not None else f"ok (rows={len(df)})"
            return EndpointCapability(
                status="verified",
                rate_limit_per_min=self.max_calls_per_min,
                verified_at=now,
                note=_redact_token(note, self._token),
            )
        except QuantError as exc:
            redacted_msg = _redact_token(exc.message, self._token)
            if exc.code == SOURCE_AUTH_FAILED:
                return EndpointCapability(
                    status="denied",
                    verified_at=now,
                    note=redacted_msg,
                )
            return EndpointCapability(
                status="unavailable",
                verified_at=now,
                note=redacted_msg,
            )
        except Exception as exc:
            return EndpointCapability(
                status="unavailable",
                verified_at=now,
                note=_redact_token(str(exc), self._token),
            )

    def probe(self) -> dict[str, EndpointCapability]:
        sample_end = self._probe_sample_date or date.today()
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

        results["trade_cal"] = self._probe_one(_probe_trade_cal)
        results["stock_basic"] = self._probe_one(
            self.fetch_stock_basic,
            note_fn=lambda df: (
                f"ok (rows={len(df)}, filtered_b_shares={self.last_stock_basic_filtered_b_shares})"
            ),
        )
        results["namechange"] = self._probe_one(self.fetch_namechange)
        results["daily"] = self._probe_one(lambda: self.fetch_daily_by_date(sample_date))
        results["adj_factor"] = self._probe_one(lambda: self.fetch_adj_factor_by_date(sample_date))
        results["daily_basic"] = self._probe_one(
            lambda: self.fetch_daily_basic_by_date(sample_date)
        )
        results["stk_limit"] = self._probe_one(lambda: self.fetch_stk_limit_by_date(sample_date))
        results["suspend"] = self._probe_one(lambda: self.fetch_suspend_by_date(sample_date))
        results["dividend"] = self._probe_one(
            lambda: self.fetch_dividends(sample_date, sample_date)
        )
        results["index_daily"] = self._probe_one(
            lambda: self.fetch_index_daily("XSHG:000300", sample_date, sample_date)
        )
        results["industry_map"] = self._probe_one(self.fetch_industry_map)
        return results


__all__ = ["TushareSource"]
