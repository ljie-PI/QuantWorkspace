"""Tushare Pro (2,000-point optimized) DataSource adapter (p1 §2.0–§2.3, ADR-0003)."""

from __future__ import annotations

import importlib
import json
import logging
import math
import os
import re
import ssl
import time
from collections import deque
from collections.abc import Callable, Hashable, Mapping
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import partial, wraps
from http.client import HTTPException, HTTPSConnection
from pathlib import Path
from typing import Any, Concatenate, Literal

import numpy as np
import pandas as pd

from qw._phase1_identity import MODERN_POLICY, MODERN_START
from qw._tushare_token import TushareTokenError, resolve_tushare_token
from qw.core.config import FinancialBatchMode, TushareSourceConfig
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    SOURCE_AUTH_FAILED,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import (
    EndpointCapability,
    classify_stock_symbol,
    derive_board,
    normalize_instrument_id,
)
from qw.core.run_log import SHANGHAI_TZ
from qw.data._stock_identity import (
    CURRENT_ID,
    StockBasicIdentityAudit,
    load_identity_scope,
    modern_scope,
    modern_source_rows,
    validate_source_stock_codes,
)
from qw.data.financial_pit_policy import (
    FINANCIAL_REPORT_TYPE_PRIORITY,
    SUPPORTED_FINANCIAL_REPORT_TYPES,
    prefer_incoming_financial_report_type,
)
from qw.data.sources._common import (
    ADJ_FACTOR_COLS,
    DAILY_BASIC_COLS,
    DAILY_COLS,
    DIVIDEND_COLS,
    FINANCIAL_PIT_COLS,
    INDEX_DAILY_COLS,
    INDUSTRY_MAP_COLS,
    NAMECHANGE_COLS,
    STK_LIMIT_COLS,
    STOCK_BASIC_COLS,
    SUSPEND_COLS,
    TRADE_CAL_COLS,
    first_present,
    fmt_date,
    is_b_share_code,
    normalize_closed_intervals_to_half_open,
    parse_optional_date,
    parse_required_date,
    redact_token,
    require_float,
    to_decimal,
    to_optional_float,
    today_shanghai,
)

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

_AUTH_KEYWORDS: tuple[str, ...] = (
    "40203",
    "没有接口访问权限",
    "没有权限",
    "权限",
    "积分",
    "token不对",
    "token无效",
    "无效token",
    "凭证无效",
    "token错误",
    "invalid token",
    "unauthorized",
    "permission",
    "forbidden",
)

_RATE_LIMIT_KEYWORDS: tuple[str, ...] = (
    "每分钟最多访问",
    "频率",
    "限流",
    "频繁",
    "rate limit",
    "too many requests",
)

_AUTH_STATUS_RE = re.compile(r"\b(?:401|403)\b")
_RATE_LIMIT_STATUS_RE = re.compile(r"\b429\b")

_STOCK_BASIC_FIELDS = (
    "ts_code,symbol,name,market,exchange,curr_type,list_status,list_date,delist_date"
)
_NAMECHANGE_FIELDS = "ts_code,name,start_date,end_date"
_DAILY_BASIC_FIELDS = "ts_code,trade_date,turnover_rate,circ_mv,total_mv,pe_ttm,pb"
_DIVIDEND_FIELDS = (
    "ts_code,end_date,ann_date,div_proc,stk_div,stk_bo_rate,stk_co_rate,"
    "cash_div,cash_div_tax,record_date,ex_date,pay_date,div_listdate"
)

_FINANCIAL_PAGE_SIZE = 100
_STANDARD_QUARTER_ENDS: frozenset[tuple[int, int]] = frozenset(
    {(3, 31), (6, 30), (9, 30), (12, 31)}
)
@dataclass(frozen=True)
class FinancialStatementCapability:
    """Declarative Tushare financial statement input contract."""

    statement: str
    supports_ann_date: bool
    supports_f_ann_date: bool
    supports_period: bool
    report_types: tuple[str, ...]
    f_ann_date_report_types: tuple[str, ...] = ()

    @property
    def supports_report_type(self) -> bool:
        return bool(self.report_types)

    def endpoint(self, *, vip: bool) -> str:
        return f"{self.statement}_vip" if vip else self.statement


FINANCIAL_STATEMENT_CAPABILITIES: tuple[FinancialStatementCapability, ...] = (
    FinancialStatementCapability(
        statement="income",
        supports_ann_date=True,
        supports_f_ann_date=True,
        supports_period=True,
        report_types=SUPPORTED_FINANCIAL_REPORT_TYPES,
        f_ann_date_report_types=("1", "4"),
    ),
    FinancialStatementCapability(
        statement="balancesheet",
        supports_ann_date=True,
        supports_f_ann_date=False,
        supports_period=True,
        report_types=SUPPORTED_FINANCIAL_REPORT_TYPES,
        f_ann_date_report_types=(),
    ),
    FinancialStatementCapability(
        statement="cashflow",
        supports_ann_date=True,
        supports_f_ann_date=True,
        supports_period=True,
        report_types=SUPPORTED_FINANCIAL_REPORT_TYPES,
        f_ann_date_report_types=("1", "4"),
    ),
    FinancialStatementCapability(
        statement="fina_indicator",
        supports_ann_date=True,
        supports_f_ann_date=False,
        supports_period=True,
        report_types=(),
        f_ann_date_report_types=(),
    ),
)

_FINANCIAL_STATEMENTS: tuple[str, ...] = tuple(
    capability.statement for capability in FINANCIAL_STATEMENT_CAPABILITIES
)


@dataclass(frozen=True)
class FinancialFieldMapping:
    """Declarative Tushare source-field -> canonical financial_pit field mapping."""

    statement: str
    source_field: str
    canonical_field: str
    metric_kind: str
    multiplier: float


FINANCIAL_PIT_FIELD_MAPPINGS: tuple[FinancialFieldMapping, ...] = (
    # income / income_vip
    FinancialFieldMapping("income", "revenue", "revenue", "flow_ytd", 1.0),
    FinancialFieldMapping("income", "oper_cost", "oper_cost", "flow_ytd", 1.0),
    FinancialFieldMapping("income", "operate_profit", "oper_profit", "flow_ytd", 1.0),
    FinancialFieldMapping("income", "n_income", "net_profit", "flow_ytd", 1.0),
    FinancialFieldMapping("income", "n_income_attr_p", "net_profit_attr", "flow_ytd", 1.0),
    # balancesheet / balancesheet_vip
    FinancialFieldMapping("balancesheet", "total_assets", "total_assets", "stock_point", 1.0),
    FinancialFieldMapping("balancesheet", "total_liab", "total_liab", "stock_point", 1.0),
    FinancialFieldMapping(
        "balancesheet",
        "total_hldr_eqy_exc_min_int",
        "total_equity",
        "stock_point",
        1.0,
    ),
    FinancialFieldMapping(
        "balancesheet",
        "total_hldr_eqy_inc_min_int",
        "total_equity_incl_min_int",
        "stock_point",
        1.0,
    ),
    FinancialFieldMapping(
        "balancesheet", "total_cur_assets", "total_cur_assets", "stock_point", 1.0
    ),
    FinancialFieldMapping(
        "balancesheet", "total_cur_liab", "total_cur_liab", "stock_point", 1.0
    ),
    FinancialFieldMapping("balancesheet", "money_cap", "money_cap", "stock_point", 1.0),
    # cashflow / cashflow_vip
    FinancialFieldMapping("cashflow", "n_cashflow_act", "ocf", "flow_ytd", 1.0),
    FinancialFieldMapping("cashflow", "n_cashflow_inv_act", "icf", "flow_ytd", 1.0),
    FinancialFieldMapping(
        "cashflow", "c_pay_acq_const_fiolta", "capex", "flow_ytd", 1.0
    ),
    # fina_indicator / fina_indicator_vip
    FinancialFieldMapping("fina_indicator", "roe_waa", "roe_wa", "ratio", 0.01),
    FinancialFieldMapping("fina_indicator", "roa", "roa", "ratio", 0.01),
    FinancialFieldMapping(
        "fina_indicator", "grossprofit_margin", "gross_margin", "ratio", 0.01
    ),
    FinancialFieldMapping(
        "fina_indicator", "netprofit_margin", "net_margin", "ratio", 0.01
    ),
    FinancialFieldMapping(
        "fina_indicator", "debt_to_assets", "debt_to_assets", "ratio", 0.01
    ),
    FinancialFieldMapping(
        "fina_indicator", "profit_dedt", "net_profit_dedt", "flow_ytd", 1.0
    ),
)

_FINANCIAL_MAPPINGS_BY_STATEMENT: dict[str, tuple[FinancialFieldMapping, ...]] = {
    stmt: tuple(row for row in FINANCIAL_PIT_FIELD_MAPPINGS if row.statement == stmt)
    for stmt in _FINANCIAL_STATEMENTS
}


def _to_tushare_code(instrument_id: str) -> str:
    canonical = normalize_instrument_id(instrument_id)
    exchange, code = canonical.split(":")
    return f"{code}.{_MIC_TO_TS_SUFFIX[exchange]}"


def _is_st_name(name: str) -> bool:
    upper = name.strip().upper()
    return ("ST" in upper) or ("退" in upper)


def _is_auth_message(msg: str) -> bool:
    return any(kw in msg for kw in _AUTH_KEYWORDS) or bool(_AUTH_STATUS_RE.search(msg))


def _is_rate_limit_message(msg: str) -> bool:
    return any(kw in msg for kw in _RATE_LIMIT_KEYWORDS) or bool(_RATE_LIMIT_STATUS_RE.search(msg))


class _TushareApiError(RuntimeError):
    def __init__(self, code: int, message: object) -> None:
        # Classify the provider's text without putting it into exceptions or logs.
        msg = message.lower() if isinstance(message, str) else ""
        self.rate_limited = _is_rate_limit_message(msg)
        self.auth_failed = (
            code in (2002, 40203, 40204)
            or (code == 40101 and "token" in msg)
            or _is_auth_message(msg)
        )
        super().__init__(f"Tushare API code {code}")


def _is_auth_error(exc: Exception) -> bool:
    if isinstance(exc, _TushareApiError):
        return exc.auth_failed
    return _is_auth_message(str(exc).lower())


def _is_rate_limit_error(exc: Exception) -> bool:
    if isinstance(exc, _TushareApiError):
        return exc.rate_limited
    return _is_rate_limit_message(str(exc).lower())


class _TushareHttpsClient:
    """Official JSON API (doc 130); the locked SDK has no supported HTTPS setting."""

    def __init__(self, token: str) -> None:
        self._token = token
        self._tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self._tls.minimum_version = ssl.TLSVersion.TLSv1_2
        self._tls.load_default_certs()

    def __getattr__(self, endpoint: str) -> Callable[..., pd.DataFrame]:
        return partial(self.query, endpoint)

    def query(self, endpoint: str, *, fields: str = "", **kwargs: Any) -> pd.DataFrame:
        body = json.dumps(
            {"api_name": endpoint, "token": self._token, "params": kwargs, "fields": fields}
        ).encode("utf-8")
        try:
            # Direct HTTPS only: http.client neither follows redirects nor selects env proxies.
            with closing(HTTPSConnection("api.tushare.pro", timeout=30, context=self._tls)) as conn:
                conn.request("POST", "/", body=body, headers={"Content-Type": "application/json"})
                with conn.getresponse() as response:
                    status = response.status
                    if 300 <= status < 400:
                        raise RuntimeError(f"Tushare HTTPS redirect refused (HTTP {status})")
                    if status != 200:
                        raise RuntimeError(f"Tushare HTTP {status}")
                    payload = json.loads(response.read())
        except ssl.SSLCertVerificationError:
            raise RuntimeError("Tushare HTTPS certificate verification failed") from None
        except ssl.SSLError:
            raise RuntimeError("Tushare HTTPS TLS connection failed") from None
        except (OSError, HTTPException) as exc:
            kind = type(exc).__name__
            raise ConnectionError(f"Tushare HTTPS transport failed ({kind})") from None
        except (json.JSONDecodeError, UnicodeError):
            raise RuntimeError("Tushare returned invalid JSON") from None

        if not isinstance(payload, dict) or type(code := payload.get("code")) is not int:
            raise RuntimeError("Tushare returned an invalid API envelope")
        if code != 0:
            raise _TushareApiError(code, payload.get("msg"))
        data = payload.get("data")
        if not isinstance(data, dict):
            raise RuntimeError("Tushare returned invalid tabular data")
        columns, rows = data.get("fields"), data.get("items")
        if (
            not isinstance(columns, list)
            or not all(isinstance(column, str) for column in columns)
            or not isinstance(rows, list)
            or not all(isinstance(row, list) and len(row) == len(columns) for row in rows)
        ):
            raise RuntimeError("Tushare returned invalid fields or items")
        return pd.DataFrame(rows, columns=columns)


def _is_scalar_na(val: Any) -> bool:
    if val is None or val is pd.NA or val is pd.NaT:
        return True
    if isinstance(val, (float, np.floating)):
        return math.isnan(float(val))
    if isinstance(val, (int, str, bytes, bool, np.bool_, np.integer, date, datetime, Decimal)):
        return False
    try:
        res = pd.isna(val)
        return bool(res) if isinstance(res, (bool, np.bool_)) else False
    except (TypeError, ValueError):
        return False


def _cells_equal(a: Any, b: Any) -> bool:
    a_na = _is_scalar_na(a)
    b_na = _is_scalar_na(b)
    if a_na or b_na:
        return a_na and b_na
    if isinstance(a, (bool, np.bool_)) != isinstance(b, (bool, np.bool_)):
        return False
    try:
        return bool(a == b)
    except (TypeError, ValueError):
        return False


def _series_values_equal(left: pd.Series, right: pd.Series) -> bool:
    if left.dtype == right.dtype and left.dtype != object:
        return bool(left.reset_index(drop=True).equals(right.reset_index(drop=True)))
    return all(_cells_equal(a, b) for a, b in zip(left.tolist(), right.tolist(), strict=True))


def _pages_equal(left: pd.DataFrame, right: pd.DataFrame) -> bool:
    if left.shape != right.shape:
        return False
    left_order = sorted(
        range(len(left.columns)),
        key=lambda i: (type(left.columns[i]).__qualname__, str(left.columns[i])),
    )
    right_order = sorted(
        range(len(right.columns)),
        key=lambda i: (type(right.columns[i]).__qualname__, str(right.columns[i])),
    )
    if [left.columns[i] for i in left_order] != [right.columns[i] for i in right_order]:
        return False
    return all(
        _series_values_equal(left.iloc[:, li], right.iloc[:, ri])
        for li, ri in zip(left_order, right_order, strict=True)
    )


def _parse_financial_date(val: Any) -> date | None:
    try:
        return parse_optional_date(val)
    except (TypeError, ValueError):
        return None


def _parse_report_type(val: Any, default: str | None = None) -> str | None:
    if _is_scalar_na(val):
        return default
    if isinstance(val, (bool, np.bool_)):
        return default
    if isinstance(val, (int, np.integer)):
        return str(int(val))
    if isinstance(val, (float, np.floating)):
        numeric = float(val)
        if math.isnan(numeric):
            return default
        if numeric.is_integer():
            return str(int(numeric))
        return str(numeric).strip()
    text = str(val).strip()
    if not text:
        return default
    if text.endswith(".0") and text[:-2].isdigit():
        return text[:-2]
    return text


def _parse_update_flag(val: Any, default: int = 0) -> int | None:
    """Parse update_flag, returning ``None`` for malformed non-0/1 values."""
    if _is_scalar_na(val):
        return default
    if isinstance(val, (bool, np.bool_)):
        return int(bool(val))
    if isinstance(val, str) and not val.strip():
        return default
    try:
        numeric = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric) or not numeric.is_integer():
        return None
    flag = int(numeric)
    if flag not in (0, 1):
        return None
    return flag


def _extract_finite_float(val: Any) -> tuple[float | None, bool]:
    """Return ``(finite_value_or_none, is_malformed_non_finite)``."""
    if _is_scalar_na(val):
        return None, False
    if isinstance(val, str) and not val.strip():
        return None, False
    try:
        numeric = float(val)
    except (TypeError, ValueError):
        return None, True
    if not math.isfinite(numeric):
        return None, True
    return numeric, False


def _canonicalize_finite_float(val: float) -> float:
    return 0.0 if val == 0.0 else float(val)


def _quarter_period_info(report_period_end: date) -> tuple[int, int] | None:
    month_day = (report_period_end.month, report_period_end.day)
    if month_day not in _STANDARD_QUARTER_ENDS:
        return None
    quarter = {3: 1, 6: 2, 9: 3, 12: 4}[report_period_end.month]
    report_period = report_period_end.year * 100 + quarter
    return report_period, quarter


def _validated_tushare_fields[**P](
    fetch: Callable[Concatenate[TushareSource, P], pd.DataFrame],
) -> Callable[Concatenate[TushareSource, P], pd.DataFrame]:
    @wraps(fetch)
    def checked(source: TushareSource, /, *args: P.args, **kwargs: P.kwargs) -> pd.DataFrame:
        try:
            return fetch(source, *args, **kwargs)
        except QuantError as exc:

            def sanitize(value: Any) -> Any:
                if isinstance(value, str):
                    return redact_token(value, source._resolved_token)
                if isinstance(value, dict):
                    return {sanitize(key): sanitize(item) for key, item in value.items()}
                if isinstance(value, (tuple, list)):
                    return [sanitize(item) for item in value]
                return value

            raise QuantError(
                exc.code, sanitize(exc.message), details=sanitize(exc.details)
            ) from None
        except (ValueError, KeyError, TypeError, OverflowError, InvalidOperation):
            raise QuantError(
                CFG_INVALID,
                f"invalid Tushare row fields in {fetch.__name__}",
                details={
                    "provider": "tushare",
                    "operation": fetch.__name__,
                    "reason": "invalid_fields",
                },
            ) from None

    return checked


class TushareSource:
    """Tushare Pro adapter strictly fetching raw unadjusted prices by ``trade_date``."""

    name: str = "tushare"

    def __init__(
        self,
        *,
        token: str | None = None,
        client: Any | None = None,
        env_file: Path | None = None,
        stock_identity_root: Path | None = None,
        config: TushareSourceConfig | None = None,
        max_calls_per_min: int | None = None,
        retry_times: int | None = None,
        dividend_page_size: int = 2000,
        namechange_page_size: int = 5000,
        industry_page_size: int = 2000,
        max_pages: int = 200,
        backoff_base_sec: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
        today_fn: Callable[[], date] = today_shanghai,
        probe_sample_date: date | None = None,
        sdk_version: str | None = None,
        financial_batch_mode: FinancialBatchMode | None = None,
    ) -> None:
        cfg = config or TushareSourceConfig()
        resolved_batch_mode: FinancialBatchMode = (
            cfg.financial_batch_mode if financial_batch_mode is None else financial_batch_mode
        )
        if resolved_batch_mode not in ("auto", "vip", "by_symbol"):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    "financial_batch_mode must be one of 'auto', 'vip', 'by_symbol', "
                    f"got {resolved_batch_mode!r}"
                ),
                details={"financial_batch_mode": str(resolved_batch_mode)},
            )
        self.financial_batch_mode: FinancialBatchMode = resolved_batch_mode
        self._resolved_financial_mode: Literal["vip", "by_symbol"] | None = None
        self._vip_probe_sample_df: pd.DataFrame | None = None
        self.last_financial_pit_dropped_counts: dict[str, int] = {}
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
        for label, size in (
            ("dividend_page_size", dividend_page_size),
            ("namechange_page_size", namechange_page_size),
            ("industry_page_size", industry_page_size),
        ):
            if size <= 0:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"{label} must be > 0, got {size}",
                )

        if max_pages <= 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"max_pages must be > 0, got {max_pages}",
            )

        self.dividend_page_size: int = dividend_page_size
        self.namechange_page_size: int = namechange_page_size
        self.industry_page_size: int = industry_page_size
        self.max_pages: int = max_pages
        self._backoff_base_sec: float = backoff_base_sec
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn
        self._today_fn = today_fn
        self._probe_sample_date = probe_sample_date
        self._sdk_version = sdk_version
        self._env_file = env_file
        self._stock_identity_root = stock_identity_root
        self._explicit_token: str | None = (
            token.strip() or None if token is not None else None
        )
        self._resolved_token: str | None = self._explicit_token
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
        if self._resolved_token is None:
            try:
                self._resolved_token = resolve_tushare_token(os.environ, env_file=self._env_file)
            except TushareTokenError as exc:
                raise QuantError(
                    code=SOURCE_AUTH_FAILED,
                    message=str(exc),
                    details={"provider": self.name, "reason": "auth_failed"},
                ) from None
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
        try:
            self._client = _TushareHttpsClient(self._resolved_token)
        except Exception as exc:
            redacted = redact_token(str(exc), self._resolved_token)
            raise QuantError(
                code=SOURCE_AUTH_FAILED,
                message=f"failed to initialize tushare client: {redacted}",
                details={"provider": self.name, "reason": "auth_failed"},
            ) from None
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
                self._call_timestamps.popleft()
                now = after
            else:
                now = after
                while self._call_timestamps and (now - self._call_timestamps[0]) >= window:
                    self._call_timestamps.popleft()
        self._call_timestamps.append(now)

    def _filter_source_rows(
        self, endpoint: str, frame: pd.DataFrame, *, page_offset: int | None = None
    ) -> pd.DataFrame:
        if self._stock_identity_root is not None:
            frame = modern_source_rows(
                self._stock_identity_root,
                endpoint,
                frame,
                token=self._resolved_token,
                page_offset=page_offset,
            )
        if endpoint in {"stk_limit", "dividend"} and "ts_code" in frame.columns:
            excluded = frame["ts_code"].map(
                lambda code: isinstance(code, str) and is_b_share_code(code)
            )
            if excluded.any():
                logger.info("tushare %s excluded %d B-share row(s)", endpoint, excluded.sum())
                frame = frame.loc[~excluded]
        if endpoint.removesuffix("_vip") not in {
            "stock_basic",
            "income",
            "balancesheet",
            "cashflow",
            "fina_indicator",
        }:
            validate_source_stock_codes(
                self._stock_identity_root,
                endpoint,
                frame,
                token=self._resolved_token,
                page_offset=page_offset,
            )
        return frame

    def _call_api(self, endpoint: str, *, _filter_rows: bool = True, **kwargs: Any) -> pd.DataFrame:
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
                frame = raw if isinstance(raw, pd.DataFrame) else pd.DataFrame(raw)
                return self._filter_source_rows(endpoint, frame) if _filter_rows else frame
            except QuantError:
                raise
            except Exception as exc:
                last_exc = exc
                redacted = redact_token(str(exc), self._resolved_token)
                is_rate_limited = _is_rate_limit_error(exc)
                if not is_rate_limited and _is_auth_error(exc):
                    raise QuantError(
                        code=SOURCE_AUTH_FAILED,
                        message=f"tushare permission/auth error on {endpoint}: {redacted}",
                        details={
                            "provider": self.name,
                            "endpoint": endpoint,
                            "reason": "auth_failed",
                        },
                    ) from None

                is_network = isinstance(exc, (TimeoutError, ConnectionError))
                retryable = is_rate_limited or is_network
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

                if is_rate_limited:
                    reason = "rate_limit_exhausted"
                    msg = (
                        f"tushare rate limit exhausted on {endpoint} after "
                        f"{attempts} attempts: {redacted}"
                    )
                elif is_network:
                    reason = "network_error"
                    msg = (
                        f"tushare network error on {endpoint} after "
                        f"{attempts} attempts: {redacted}"
                    )
                else:
                    reason = "upstream_error"
                    msg = f"tushare upstream error on {endpoint}: {redacted}"

                raise QuantError(
                    code=SOURCE_RATE_LIMITED,
                    message=msg,
                    details={
                        "provider": self.name,
                        "endpoint": endpoint,
                        "attempts": attempt + 1,
                        "reason": reason,
                    },
                ) from None

        raise QuantError(
            code=SOURCE_RATE_LIMITED,
            message=f"tushare request failed on {endpoint}: "
            f"{redact_token(str(last_exc), self._resolved_token)}",
            details={"provider": self.name, "endpoint": endpoint, "reason": "upstream_error"},
        )

    def _pagination_error_details(
        self,
        *,
        endpoint: str,
        reason: str,
        page_size: int,
        offset: int,
        pages_fetched: int,
    ) -> dict[str, Any]:
        return {
            "provider": self.name,
            "endpoint": endpoint,
            "reason": reason,
            "page_size": page_size,
            "offset": offset,
            "pages_fetched": pages_fetched,
            "max_pages": self.max_pages,
            "hint": "upstream endpoint may ignore limit/offset pagination",
        }

    def _fetch_paginated(
        self,
        endpoint: str,
        *,
        page_size: int,
        **kwargs: Any,
    ) -> pd.DataFrame:
        if page_size <= 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"page_size must be > 0, got {page_size}",
            )
        if self.max_pages <= 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"max_pages must be > 0, got {self.max_pages}",
            )

        offset = 0
        page_num = 0
        prev_page: pd.DataFrame | None = None
        pages: list[pd.DataFrame] = []
        while True:
            page = self._call_api(
                endpoint, _filter_rows=False, limit=page_size, offset=offset, **kwargs
            )
            page_num += 1
            if prev_page is not None and not page.empty and _pages_equal(page, prev_page):
                raise QuantError(
                    code=SOURCE_UNSUPPORTED,
                    message=(
                        f"tushare pagination on {endpoint} returned duplicate adjacent page "
                        f"at offset={offset} (page {page_num})"
                    ),
                    details=self._pagination_error_details(
                        endpoint=endpoint,
                        reason="pagination_duplicate_page",
                        page_size=page_size,
                        offset=offset,
                        pages_fetched=page_num,
                    ),
                )
            if not page.empty:
                filtered = self._filter_source_rows(endpoint, page, page_offset=offset)
                if not filtered.empty:
                    pages.append(filtered)
            prev_page = page
            if len(page) < page_size:
                break
            if page_num >= self.max_pages:
                raise QuantError(
                    code=SOURCE_UNSUPPORTED,
                    message=(
                        f"tushare pagination on {endpoint} exceeded max_pages="
                        f"{self.max_pages} at offset={offset}"
                    ),
                    details=self._pagination_error_details(
                        endpoint=endpoint,
                        reason="pagination_max_pages_exceeded",
                        page_size=page_size,
                        offset=offset,
                        pages_fetched=page_num,
                    ),
                )
            offset += page_size
        if not pages:
            return pd.DataFrame()
        return pd.concat(pages, ignore_index=True)

    @_validated_tushare_fields
    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=TRADE_CAL_COLS)
        raw = self._call_api(
            "trade_cal",
            exchange="SSE",
            start_date=fmt_date(start),
            end_date=fmt_date(end),
            fields="exchange,cal_date,is_open",
        )
        if raw.empty:
            return pd.DataFrame(columns=TRADE_CAL_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            ex_raw = str(rec.get("exchange", "SSE")).strip().upper()
            exchange = _EXCHANGE_TO_MIC.get(ex_raw, ex_raw)
            trade_d = parse_required_date(rec.get("cal_date"), field="cal_date")
            is_open_val = rec.get("is_open", 0)
            is_open = bool(int(is_open_val)) if not isinstance(is_open_val, bool) else is_open_val
            rows.append({"exchange": exchange, "trade_date": trade_d, "is_open": is_open})

        df = pd.DataFrame(rows, columns=TRADE_CAL_COLS)
        df = df.drop_duplicates(subset=["exchange", "trade_date"], keep="last")
        return df.sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    @_validated_tushare_fields
    def fetch_stock_basic(self) -> pd.DataFrame:
        if self._stock_identity_root is not None:
            scope = load_identity_scope(self._stock_identity_root)
            if scope is not None:
                return self._audit_stock_basic(self._stock_identity_root, scope)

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
            return pd.DataFrame(columns=STOCK_BASIC_COLS)

        combined = pd.concat(frames, ignore_index=True)
        validate_source_stock_codes(
            self._stock_identity_root,
            "stock_basic",
            combined.loc[
                ~combined["ts_code"].map(
                    lambda code: isinstance(code, str) and is_b_share_code(code)
                )
            ],
            token=self._resolved_token,
            page_offset=None,
        )
        rows: list[dict[str, Any]] = []
        filtered_b_shares = 0

        for rec in combined.to_dict(orient="records"):
            if (row := self._stock_basic_row(rec)) is None:
                filtered_b_shares += 1
            else:
                rows.append(row)

        self.last_stock_basic_filtered_b_shares = filtered_b_shares
        logger.info(
            "tushare fetch_stock_basic: kept=%d filtered_non_cny_or_b_shares=%d",
            len(rows),
            filtered_b_shares,
        )

        if not rows:
            return pd.DataFrame(columns=STOCK_BASIC_COLS)

        df = pd.DataFrame(rows, columns=STOCK_BASIC_COLS)
        df = df.drop_duplicates(subset=["instrument_id"], keep="first")
        return df.sort_values("instrument_id", kind="mergesort").reset_index(drop=True)

    @staticmethod
    def _stock_basic_row(
        rec: Mapping[Hashable, Any], *, inspect_identity: bool = False
    ) -> dict[str, Any] | None:
        ts_code = str(rec.get("ts_code", "")).strip()
        curr_raw = rec.get("curr_type")
        currency = (
            str(curr_raw).strip().upper() if curr_raw is not None and not pd.isna(curr_raw) else ""
        )
        instrument_id = normalize_instrument_id(ts_code) if inspect_identity else None
        if is_b_share_code(ts_code):
            return None

        instrument_id = instrument_id or normalize_instrument_id(ts_code)
        exchange, symbol = instrument_id.split(":")
        if classify_stock_symbol(symbol, exchange=exchange) is None:
            raise QuantError(CFG_INVALID, "unapproved stock_basic exchange or code range")
        if currency and currency != "CNY":
            return None
        market_raw = rec.get("market")
        market = (
            str(market_raw).strip() if market_raw is not None and not pd.isna(market_raw) else None
        )
        return {
            "instrument_id": instrument_id,
            "symbol": symbol,
            "exchange": exchange,
            "board": derive_board(exchange, symbol, tushare_market=market),
            "list_status": str(rec.get("list_status", "")).strip().upper(),
            "list_date": parse_optional_date(rec.get("list_date")),
            "delist_date": parse_optional_date(rec.get("delist_date")),
        }

    def _audit_stock_basic(self, root: Path, scope: dict[str, str | int]) -> pd.DataFrame:
        audit = StockBasicIdentityAudit(root, scope, _STOCK_BASIC_FIELDS, self._explicit_token)
        batches: dict[str, list[dict[Hashable, Any]]] = {}
        validated: dict[str, dict[str, Any]] = {}
        canonical: list[dict[str, Any]] = []
        try:
            for status, counters in audit.counts.items():
                counters["requested"] = 1
                part = self._call_api("stock_basic", list_status=status, fields=_STOCK_BASIC_FIELDS)
                audit.token = self._resolved_token
                records = part.to_dict(orient="records")
                audit.capture(status, records)
                batches[status] = records

            for status, records in batches.items():
                for rec in records:
                    if audit.approved(status, rec):
                        continue
                    try:
                        if rec.get("list_status") != status:
                            raise QuantError(
                                CFG_INVALID, "stock_basic request/response status mismatch"
                            )
                        row = self._stock_basic_row(rec, inspect_identity=True)
                        if row is None:
                            audit.counts[status]["filtered"] += 1
                            continue
                        key = row["instrument_id"]
                        raw = audit.raw_fields(rec)
                        if key in validated:
                            if validated[key] != raw:
                                raise QuantError(
                                    CFG_INVALID, f"conflicting stock_basic rows for {key}"
                                )
                            audit.counts[status]["duplicate"] += 1
                        else:
                            validated[key] = raw
                            canonical.append(row)
                            audit.counts[status]["passed"] += 1
                    except (ValueError, QuantError):
                        audit.counts[status]["rejected"] += 1
                        raise
        except (ValueError, QuantError) as exc:
            if isinstance(exc, QuantError) and exc.code == DATA_QUALITY_BLOCKER:
                raise
            audit.status = "rejected"
            audit.reason = redact_token(str(exc), self._resolved_token)
            audit.write(finalized=True)
            raise QuantError(
                exc.code if isinstance(exc, QuantError) else CFG_INVALID,
                f"scoped stock_basic rejected: {audit.reason}; evidence={audit.path}",
                details={"report_uri": str(audit.path)},
            ) from None
        if scope["policy"] == MODERN_POLICY:
            if (
                not audit.quarantine
                or not audit.current
                or any(
                    item["raw_row"]["name"] != "上港集团"
                    or item["request_status"] != "L"
                    or item["raw_row"]["exchange"] != "SSE"
                    or item["raw_row"]["list_date"] != MODERN_START.strftime("%Y%m%d")
                    for item in audit.current
                )
                or not any(row["instrument_id"] == CURRENT_ID for row in canonical)
            ):
                audit.reason = "missing exact current L identity and old D isolation evidence"
                audit.write(finalized=True)
                raise audit.blocked()
            audit.status = "ready"
            audit.reason = "current L identity matches listing; old D isolated"
            audit.write(finalized=True)
            return (
                pd.DataFrame(canonical, columns=STOCK_BASIC_COLS)
                .sort_values("instrument_id", kind="mergesort")
                .reset_index(drop=True)
            )
        audit.write(finalized=True)
        raise audit.blocked()

    @_validated_tushare_fields
    def fetch_namechange(self) -> pd.DataFrame:
        fields = _NAMECHANGE_FIELDS
        if self._stock_identity_root is not None and modern_scope(self._stock_identity_root):
            fields += ",ann_date"
        raw = self._fetch_paginated(
            "namechange",
            page_size=self.namechange_page_size,
            fields=fields,
        )
        if raw.empty:
            return pd.DataFrame(columns=NAMECHANGE_COLS)

        deduped_map: dict[tuple[str, date | None, str], dict[str, Any]] = {}
        for rec in raw.to_dict(orient="records"):
            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            name_text = str(rec.get("name", "")).strip()
            start_d = parse_optional_date(rec.get("start_date"))
            end_d = parse_optional_date(rec.get("end_date"))
            deduped_map[(instrument_id, start_d, name_text)] = {
                "instrument_id": instrument_id,
                "name": name_text,
                "start_date": start_d,
                "end_date": end_d,
                "is_st": _is_st_name(name_text),
            }

        normalized_rows = normalize_closed_intervals_to_half_open(
            list(deduped_map.values()),
            id_key="instrument_id",
            start_key="start_date",
            end_key="end_date",
        )
        df = pd.DataFrame(normalized_rows, columns=NAMECHANGE_COLS)
        return df.sort_values(
            ["instrument_id", "start_date"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)

    @_validated_tushare_fields
    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("daily", trade_date=fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            td = parse_required_date(rec.get("trade_date"), field="trade_date")
            vol_lots = to_optional_float(rec.get("vol")) or 0.0
            amount_k = to_optional_float(rec.get("amount")) or 0.0
            rows.append(
                {
                    "trade_date": td,
                    "instrument_id": instrument_id,
                    "open": require_float(rec.get("open"), field="open"),
                    "high": require_float(rec.get("high"), field="high"),
                    "low": require_float(rec.get("low"), field="low"),
                    "close": require_float(rec.get("close"), field="close"),
                    "pre_close": to_optional_float(rec.get("pre_close")),
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": amount_k * 1000.0,
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=DAILY_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    @_validated_tushare_fields
    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("adj_factor", trade_date=fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=ADJ_FACTOR_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            rows.append(
                {
                    "trade_date": parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "adj_factor": float(rec["adj_factor"]),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=ADJ_FACTOR_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    @_validated_tushare_fields
    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api(
            "daily_basic",
            trade_date=fmt_date(trade_date),
            fields=_DAILY_BASIC_FIELDS,
        )
        if raw.empty:
            return pd.DataFrame(columns=DAILY_BASIC_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            tr_pct = to_optional_float(rec.get("turnover_rate"))
            circ_wan = to_optional_float(rec.get("circ_mv"))
            total_wan = to_optional_float(rec.get("total_mv"))
            rows.append(
                {
                    "trade_date": parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "turnover_rate": tr_pct / 100.0 if tr_pct is not None else None,
                    "circ_mv_cny": circ_wan * 10000.0 if circ_wan is not None else None,
                    "total_mv_cny": total_wan * 10000.0 if total_wan is not None else None,
                    "pe_ttm": to_optional_float(rec.get("pe_ttm")),
                    "pb": to_optional_float(rec.get("pb")),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=DAILY_BASIC_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    @_validated_tushare_fields
    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("stk_limit", trade_date=fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=STK_LIMIT_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            rows.append(
                {
                    "trade_date": parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "up_limit": float(rec["up_limit"]),
                    "down_limit": float(rec["down_limit"]),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=STK_LIMIT_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    @_validated_tushare_fields
    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raw = self._call_api("suspend_d", trade_date=fmt_date(trade_date))
        if raw.empty:
            return pd.DataFrame(columns=SUSPEND_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            stype = rec.get("suspend_type")
            suspend_type = (
                str(stype).strip().upper() if stype is not None and not pd.isna(stype) else "S"
            )
            rows.append(
                {
                    "trade_date": parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "instrument_id": normalize_instrument_id(str(rec["ts_code"])),
                    "suspend_type": suspend_type or "S",
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=SUSPEND_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    @_validated_tushare_fields
    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        """Fetch implemented dividends sliced by ``ex_date`` with cross-page/slice dedupe."""
        if start > end:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        pages: list[pd.DataFrame] = []
        cursor = start
        while cursor <= end:
            slice_df = self._fetch_paginated(
                "dividend",
                page_size=self.dividend_page_size,
                ex_date=fmt_date(cursor),
                fields=_DIVIDEND_FIELDS,
            )
            if not slice_df.empty:
                pages.append(slice_df)
            cursor += timedelta(days=1)

        if not pages:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        combined = pd.concat(pages, ignore_index=True)
        rows: list[dict[str, Any]] = []
        for rec in combined.to_dict(orient="records"):
            proc_raw = rec.get("div_proc")
            proc = str(proc_raw).strip() if proc_raw is not None and not pd.isna(proc_raw) else ""
            if proc != "实施":
                continue

            ex_d = parse_optional_date(rec.get("ex_date"))
            if ex_d is None or ex_d < start or ex_d > end:
                continue

            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            cash_tax = to_decimal(rec.get("cash_div_tax"))
            cash_div_per_share = float(cash_tax) if cash_tax is not None else 0.0

            stk_div = to_decimal(rec.get("stk_div"))
            if stk_div is not None:
                bonus_dec = stk_div
            else:
                bo = to_decimal(rec.get("stk_bo_rate")) or Decimal("0")
                co = to_decimal(rec.get("stk_co_rate")) or Decimal("0")
                bonus_dec = bo + co

            rows.append(
                {
                    "instrument_id": instrument_id,
                    "end_date": parse_optional_date(rec.get("end_date")),
                    "ann_date": parse_optional_date(rec.get("ann_date")),
                    "record_date": parse_optional_date(rec.get("record_date")),
                    "ex_date": ex_d,
                    "pay_date": parse_optional_date(rec.get("pay_date")),
                    "div_listdate": parse_optional_date(rec.get("div_listdate")),
                    "cash_div_per_share": cash_div_per_share,
                    "bonus_ratio": float(bonus_dec),
                    "source": self.name,
                }
            )

        if not rows:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        df = pd.DataFrame(rows, columns=DIVIDEND_COLS)
        df = df.drop_duplicates(subset=["instrument_id", "end_date", "ex_date"], keep="last")
        return df.sort_values(["ex_date", "instrument_id"], kind="mergesort").reset_index(drop=True)

    @_validated_tushare_fields
    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)
        canonical_id = normalize_instrument_id(index_id)
        ts_code = _to_tushare_code(canonical_id)
        raw = self._call_api(
            "index_daily",
            ts_code=ts_code,
            start_date=fmt_date(start),
            end_date=fmt_date(end),
        )
        if raw.empty:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            rows.append(
                {
                    "trade_date": parse_required_date(rec.get("trade_date"), field="trade_date"),
                    "index_id": canonical_id,
                    "open": float(rec["open"]),
                    "high": float(rec["high"]),
                    "low": float(rec["low"]),
                    "close": float(rec["close"]),
                    "source": self.name,
                }
            )
        df = pd.DataFrame(rows, columns=INDEX_DAILY_COLS)
        return df.sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    @_validated_tushare_fields
    def fetch_industry_map(self) -> pd.DataFrame:
        """Fetch both historical (``is_new='N'``) and current (``is_new='Y'``) industry rows."""
        hist_part = self._fetch_paginated(
            "index_member_all",
            page_size=self.industry_page_size,
            is_new="N",
        )
        curr_part = self._fetch_paginated(
            "index_member_all",
            page_size=self.industry_page_size,
            is_new="Y",
        )
        frames = [part for part in (hist_part, curr_part) if not part.empty]
        if not frames:
            return pd.DataFrame(columns=INDUSTRY_MAP_COLS)

        combined = pd.concat(frames, ignore_index=True)
        parsed_records = combined.to_dict(orient="records")
        for rec in parsed_records:
            out = rec.get("out_date")
            if not (pd.isna(out) or (isinstance(out, str) and not out.strip())):
                if not isinstance(out, date) and (
                    not isinstance(out, str)
                    or not re.fullmatch(r"[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2}", out.strip())
                ):
                    raise QuantError(CFG_INVALID, "invalid industry out_date")
                try:
                    parse_required_date(out, field="out_date")
                except (ValueError, QuantError):
                    raise QuantError(CFG_INVALID, "invalid industry out_date") from None
        has_historical_exits = any(
            parse_optional_date(rec.get("out_date")) is not None for rec in parsed_records
        )

        deduped_map: dict[tuple[str, str, date | None], dict[str, Any]] = {}
        for rec in parsed_records:
            instrument_id = normalize_instrument_id(str(rec["ts_code"]))
            ind_val = first_present(rec, ("l1_name", "index_name", "industry"))
            industry_l1 = str(ind_val).strip() if ind_val is not None else ""
            in_d = parse_optional_date(rec.get("in_date"))
            out_d = parse_optional_date(rec.get("out_date"))
            pit_quality = (
                "pit_exact"
                if (has_historical_exits and in_d is not None)
                else "current_snapshot_approx"
            )
            dedup_key = (instrument_id, industry_l1, in_d)
            if (
                instrument_id == CURRENT_ID
                and self._stock_identity_root is not None
                and modern_scope(self._stock_identity_root)
                and any(
                    inst == instrument_id and begin == in_d and prior["effective_to"] != out_d
                    for (inst, _, begin), prior in deduped_map.items()
                )
            ):
                raise QuantError(CFG_INVALID, "conflicting modern 600018 industry out_date")
            deduped_map[dedup_key] = {
                "instrument_id": instrument_id,
                "industry_l1": industry_l1,
                "effective_from": in_d,
                "effective_to": out_d,
                "pit_quality": pit_quality,
                "source": self.name,
            }

        normalized_rows = normalize_closed_intervals_to_half_open(
            list(deduped_map.values()),
            id_key="instrument_id",
            start_key="effective_from",
            end_key="effective_to",
        )
        df = pd.DataFrame(normalized_rows, columns=INDUSTRY_MAP_COLS)
        return df.sort_values(
            ["instrument_id", "effective_from", "industry_l1"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raise QuantError(
            code=SOURCE_UNSUPPORTED,
            message="tushare does not support single-call full-market spot snapshot",
            details={"provider": self.name, "dataset": "market_spot"},
        )

    # ------------------------------------------------------------------
    # Financial PIT (Phase 1.5 / T1.5.3, ADR-0006)
    # ------------------------------------------------------------------

    def resolve_financial_batch_mode(self) -> Literal["vip", "by_symbol"]:
        """Resolve effective financial PIT batch mode (VIP batch vs per-symbol)."""
        if self.financial_batch_mode == "vip":
            self._resolved_financial_mode = "vip"
            return "vip"
        if self.financial_batch_mode == "by_symbol":
            self._resolved_financial_mode = "by_symbol"
            return "by_symbol"
        if self._resolved_financial_mode is not None:
            return self._resolved_financial_mode
        try:
            sample = self._call_api("income_vip", limit=1)
        except QuantError as exc:
            if exc.code in (SOURCE_AUTH_FAILED, SOURCE_UNSUPPORTED):
                self._resolved_financial_mode = "by_symbol"
                return "by_symbol"
            raise
        self._vip_probe_sample_df = sample
        self._resolved_financial_mode = "vip"
        return "vip"

    def _validate_financial_query(
        self,
        capability: FinancialStatementCapability,
        *,
        report_type: str | None,
        filters: dict[str, Any],
    ) -> None:
        unexpected_filters = set(filters) - {"ts_code", "ann_date", "f_ann_date", "period"}
        if unexpected_filters:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"unexpected financial_pit filter(s) for {capability.statement!r}: "
                    f"{sorted(unexpected_filters)}"
                ),
                details={
                    "statement": capability.statement,
                    "unexpected_filters": sorted(unexpected_filters),
                },
            )
        if "ann_date" in filters and not capability.supports_ann_date:
            raise QuantError(
                code=CFG_INVALID,
                message=f"financial statement {capability.statement!r} does not support ann_date",
                details={"statement": capability.statement, "filter": "ann_date"},
            )
        if "f_ann_date" in filters and not capability.supports_f_ann_date:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"financial statement {capability.statement!r} does not support "
                    "f_ann_date input"
                ),
                details={"statement": capability.statement, "filter": "f_ann_date"},
            )
        if "f_ann_date" in filters and (
            report_type is None
            or report_type not in capability.f_ann_date_report_types
        ):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"financial statement {capability.statement!r} does not allow "
                    f"f_ann_date input for report_type {report_type!r}"
                ),
                details={
                    "statement": capability.statement,
                    "filter": "f_ann_date",
                    "report_type": report_type,
                    "supported_f_ann_date_report_types": list(
                        capability.f_ann_date_report_types
                    ),
                },
            )
        if "period" in filters and not capability.supports_period:
            raise QuantError(
                code=CFG_INVALID,
                message=f"financial statement {capability.statement!r} does not support period",
                details={"statement": capability.statement, "filter": "period"},
            )
        if report_type is not None:
            if not capability.supports_report_type:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"financial statement {capability.statement!r} does not support "
                        "report_type input"
                    ),
                    details={"statement": capability.statement, "report_type": report_type},
                )
            if report_type not in capability.report_types:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"report_type {report_type!r} is not supported for financial "
                        f"statement {capability.statement!r}"
                    ),
                    details={
                        "statement": capability.statement,
                        "report_type": report_type,
                        "supported_report_types": list(capability.report_types),
                    },
                )

    def _fetch_financial_statement_records(
        self,
        capability: FinancialStatementCapability,
        *,
        vip: bool,
        report_type: str | None,
        filters: dict[str, Any],
    ) -> list[dict[str, Any]]:
        self._validate_financial_query(
            capability, report_type=report_type, filters=filters
        )
        endpoint = capability.endpoint(vip=vip)
        kwargs = dict(filters)
        if report_type is not None:
            kwargs["report_type"] = report_type
        raw = self._fetch_paginated(
            endpoint, page_size=_FINANCIAL_PAGE_SIZE, **kwargs
        )
        if raw.empty:
            return []
        working = raw.drop_duplicates()
        if report_type is not None:
            if "report_type" in working.columns:
                mask = [
                    _parse_report_type(val, default=None) == report_type
                    for val in working["report_type"].tolist()
                ]
                working = working.loc[mask]
            else:
                working = working.copy()
                working["report_type"] = report_type
            if working.empty:
                return []
        return [
            {str(k): v for k, v in rec.items()}
            for rec in working.to_dict(orient="records")
        ]

    def _collect_financial_records(
        self,
        *,
        vip: bool,
        filters: dict[str, Any],
    ) -> list[tuple[str, dict[str, Any], str | None]]:
        records: list[tuple[str, dict[str, Any], str | None]] = []
        for capability in FINANCIAL_STATEMENT_CAPABILITIES:
            query_report_types: tuple[str | None, ...] = (
                capability.report_types if capability.report_types else (None,)
            )
            for report_type in query_report_types:
                recs = self._fetch_financial_statement_records(
                    capability,
                    vip=vip,
                    report_type=report_type,
                    filters=filters,
                )
                records.extend(
                    (capability.statement, rec, report_type) for rec in recs
                )
        return records

    def _collect_financial_records_by_ann_date(
        self,
        *,
        vip: bool,
        target: date,
    ) -> list[tuple[str, dict[str, Any], str | None]]:
        target_text = fmt_date(target)
        records: list[tuple[str, dict[str, Any], str | None]] = []
        for capability in FINANCIAL_STATEMENT_CAPABILITIES:
            query_report_types: tuple[str | None, ...] = (
                capability.report_types if capability.report_types else (None,)
            )
            for report_type in query_report_types:
                ann_recs = self._fetch_financial_statement_records(
                    capability,
                    vip=vip,
                    report_type=report_type,
                    filters={"ann_date": target_text},
                )
                records.extend(
                    (capability.statement, rec, report_type) for rec in ann_recs
                )
                if (
                    report_type is not None
                    and capability.supports_f_ann_date
                    and report_type in capability.f_ann_date_report_types
                ):
                    f_ann_records = self._fetch_financial_statement_records(
                        capability,
                        vip=vip,
                        report_type=report_type,
                        filters={"f_ann_date": target_text},
                    )
                    records.extend(
                        (capability.statement, rec, report_type)
                        for rec in f_ann_records
                    )
        return records

    def _normalize_financial_pit_rows(
        self,
        records: list[tuple[str, dict[str, Any], str | None]],
        *,
        expected_instrument_id: str | None = None,
        period_start: date | None = None,
        period_end: date | None = None,
        target_ann_date: date | None = None,
    ) -> pd.DataFrame:
        counts: dict[str, int] = {
            "non_standard_period": 0,
            "b_share": 0,
            "invalid_instrument": 0,
            "missing_ann_date": 0,
            "ann_date_before_period_end": 0,
            "unknown_report_type": 0,
            "malformed_update_flag": 0,
            "non_finite_value": 0,
        }
        flattened: list[dict[str, Any]] = []
        fina_candidates: list[
            tuple[
                tuple[int, tuple[tuple[str, int, float], ...]],
                dict[str, Any],
                list[tuple[FinancialFieldMapping, float]],
            ]
        ] = []
        seen_values: dict[tuple[str, str, int, date, int, str], set[float]] = {}

        for statement, rec, requested_rt in records:
            ann_raw: date | None = None
            f_ann_raw: date | None = None
            if target_ann_date is not None:
                ann_raw = _parse_financial_date(rec.get("ann_date"))
                f_ann_raw = (
                    None
                    if statement == "fina_indicator"
                    else _parse_financial_date(rec.get("f_ann_date"))
                )
                if ann_raw is None and f_ann_raw is None:
                    counts["missing_ann_date"] += 1
                    continue
                if ann_raw != target_ann_date and f_ann_raw != target_ann_date:
                    continue

            ts_code_raw = rec.get("ts_code")
            if _is_scalar_na(ts_code_raw) or not str(ts_code_raw).strip():
                counts["invalid_instrument"] += 1
                continue
            try:
                instrument_id = normalize_instrument_id(str(ts_code_raw))
            except ValueError:
                counts["invalid_instrument"] += 1
                continue
            if (
                expected_instrument_id is not None
                and instrument_id != expected_instrument_id
            ):
                continue
            if is_b_share_code(_to_tushare_code(instrument_id)):
                counts["b_share"] += 1
                continue
            mic, symbol = instrument_id.split(":")
            if classify_stock_symbol(symbol, exchange=mic) is None:
                validate_source_stock_codes(
                    self._stock_identity_root,
                    statement,
                    pd.DataFrame({"ts_code": [_to_tushare_code(instrument_id)]}),
                    token=self._resolved_token,
                    page_offset=None,
                )

            report_period_end = _parse_financial_date(rec.get("end_date"))
            if report_period_end is None:
                counts["non_standard_period"] += 1
                continue
            if period_start is not None and report_period_end < period_start:
                continue
            if period_end is not None and report_period_end > period_end:
                continue
            period_info = _quarter_period_info(report_period_end)
            if period_info is None:
                counts["non_standard_period"] += 1
                continue
            report_period, _quarter = period_info

            if statement == "fina_indicator":
                ann_date = (
                    ann_raw
                    if target_ann_date is not None
                    else _parse_financial_date(rec.get("ann_date"))
                )
                if ann_date is None:
                    counts["missing_ann_date"] += 1
                    continue
                if ann_date < report_period_end:
                    counts["ann_date_before_period_end"] += 1
                    continue
                if "update_flag" in rec:
                    parsed_flag = _parse_update_flag(rec.get("update_flag"), default=0)
                    if parsed_flag is None:
                        counts["malformed_update_flag"] += 1
                        continue
                    update_flag = parsed_flag
                else:
                    update_flag = 0
                finite_values: list[tuple[FinancialFieldMapping, float]] = []
                rank_parts: list[tuple[str, int, float]] = []
                for mapping in _FINANCIAL_MAPPINGS_BY_STATEMENT[statement]:
                    numeric, bad = _extract_finite_float(rec.get(mapping.source_field))
                    if bad:
                        counts["non_finite_value"] += 1
                    if numeric is not None:
                        normalized_value = _canonicalize_finite_float(
                            numeric * mapping.multiplier
                        )
                        finite_values.append((mapping, normalized_value))
                        conflict_key = (
                            instrument_id,
                            mapping.canonical_field,
                            report_period,
                            ann_date,
                            update_flag,
                            "1",
                        )
                        seen_values.setdefault(conflict_key, set()).add(
                            normalized_value
                        )
                    else:
                        normalized_value = 0.0
                    rank_parts.append(
                        (
                            mapping.source_field,
                            1 if numeric is not None else 0,
                            normalized_value,
                        )
                    )
                rank = (len(finite_values), tuple(sorted(rank_parts)))
                base: dict[str, Any] = {
                    "instrument_id": instrument_id,
                    "report_period_end": report_period_end,
                    "report_period": report_period,
                    "ann_date": ann_date,
                    "update_flag": update_flag,
                    "report_type": "1",
                    "statement": statement,
                    "source": self.name,
                }
                fina_candidates.append((rank, base, finite_values))
                continue

            report_type = _parse_report_type(rec.get("report_type"), requested_rt)
            if report_type is None or report_type not in FINANCIAL_REPORT_TYPE_PRIORITY:
                counts["unknown_report_type"] += 1
                continue
            if requested_rt is not None and report_type != requested_rt:
                continue
            if "update_flag" in rec:
                parsed_flag = _parse_update_flag(rec.get("update_flag"), default=0)
                if parsed_flag is None:
                    counts["malformed_update_flag"] += 1
                    continue
                update_flag = parsed_flag
            else:
                update_flag = 0
            if target_ann_date is None:
                ann_raw = _parse_financial_date(rec.get("ann_date"))
                f_ann_raw = _parse_financial_date(rec.get("f_ann_date"))
            if report_type == "5":
                effective_ann_date = ann_raw if ann_raw is not None else f_ann_raw
            elif ann_raw is not None and f_ann_raw is not None:
                effective_ann_date = max(ann_raw, f_ann_raw)
            elif ann_raw is not None:
                effective_ann_date = ann_raw
            else:
                effective_ann_date = f_ann_raw
            if effective_ann_date is None:
                counts["missing_ann_date"] += 1
                continue
            if effective_ann_date < report_period_end:
                counts["ann_date_before_period_end"] += 1
                continue

            for mapping in _FINANCIAL_MAPPINGS_BY_STATEMENT[statement]:
                numeric, bad = _extract_finite_float(rec.get(mapping.source_field))
                if bad:
                    counts["non_finite_value"] += 1
                if numeric is None:
                    continue
                normalized_value = _canonicalize_finite_float(
                    numeric * mapping.multiplier
                )
                conflict_key = (
                    instrument_id,
                    mapping.canonical_field,
                    report_period,
                    effective_ann_date,
                    update_flag,
                    report_type,
                )
                seen_values.setdefault(conflict_key, set()).add(normalized_value)
                flattened.append(
                    {
                        "instrument_id": instrument_id,
                        "report_period_end": report_period_end,
                        "report_period": report_period,
                        "ann_date": effective_ann_date,
                        "update_flag": update_flag,
                        "report_type": report_type,
                        "statement": statement,
                        "field": mapping.canonical_field,
                        "metric_kind": mapping.metric_kind,
                        "value": normalized_value,
                        "source": self.name,
                    }
                )

        self.last_financial_pit_dropped_counts = dict(counts)
        if any(counts.values()):
            logger.warning(
                "tushare financial_pit dropped dirty rows: non_standard_period=%d, "
                "b_share=%d, invalid_instrument=%d, missing_ann_date=%d, "
                "ann_date_before_period_end=%d, unknown_report_type=%d, "
                "malformed_update_flag=%d, non_finite_value=%d",
                counts["non_standard_period"],
                counts["b_share"],
                counts["invalid_instrument"],
                counts["missing_ann_date"],
                counts["ann_date_before_period_end"],
                counts["unknown_report_type"],
                counts["malformed_update_flag"],
                counts["non_finite_value"],
            )

        conflicts = [
            (conflict_key, sorted(values))
            for conflict_key, values in seen_values.items()
            if len(values) > 1
        ]
        if conflicts:
            first_key, conflicting_values = min(conflicts, key=lambda item: item[0])
            (
                conflict_instrument_id,
                conflict_field,
                conflict_report_period,
                conflict_ann_date,
                conflict_update_flag,
                conflict_report_type,
            ) = first_key
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    "conflicting financial_pit values within the same fetch batch for "
                    f"({conflict_instrument_id}, {conflict_field}, "
                    f"{conflict_report_period}, {conflict_ann_date.isoformat()}, "
                    f"update_flag={conflict_update_flag}, "
                    f"report_type={conflict_report_type}): {conflicting_values}"
                ),
                details={
                    "instrument_id": conflict_instrument_id,
                    "field": conflict_field,
                    "report_period": conflict_report_period,
                    "ann_date": conflict_ann_date.isoformat(),
                    "update_flag": conflict_update_flag,
                    "report_type": conflict_report_type,
                    "conflicting_values": conflicting_values,
                },
            )

        # fina_indicator: collapse only non-conflicting rows sharing the full
        # business key (instrument, report_period_end, ann_date, update_flag),
        # choosing the row with the most finite mapped values.
        fina_best: dict[
            tuple[str, date, date, int],
            tuple[Any, dict[str, Any], list[tuple[FinancialFieldMapping, float]]],
        ] = {}
        for rank, base, finite_values in fina_candidates:
            group_key = (
                str(base["instrument_id"]),
                base["report_period_end"],
                base["ann_date"],
                int(base["update_flag"]),
            )
            existing_best = fina_best.get(group_key)
            if existing_best is None or rank > existing_best[0]:
                fina_best[group_key] = (rank, base, finite_values)
        for _rank, base, finite_values in fina_best.values():
            for mapping, normalized_value in finite_values:
                flattened.append(
                    {
                        **base,
                        "field": mapping.canonical_field,
                        "metric_kind": mapping.metric_kind,
                        "value": normalized_value,
                    }
                )

        # Collision priority when report types collapse onto one canonical PK.
        deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in flattened:
            key = (
                row["instrument_id"],
                row["field"],
                row["report_period"],
                row["ann_date"],
                row["update_flag"],
            )
            existing_row = deduped.get(key)
            if existing_row is None or prefer_incoming_financial_report_type(
                row["report_type"], existing_row["report_type"]
            ):
                deduped[key] = row

        rows = list(deduped.values())
        if not rows:
            return pd.DataFrame(columns=FINANCIAL_PIT_COLS)
        df = pd.DataFrame(rows, columns=FINANCIAL_PIT_COLS)
        df["report_period"] = df["report_period"].astype(int)
        df["update_flag"] = df["update_flag"].astype(int)
        df["value"] = df["value"].astype(float)
        return df.sort_values(
            [
                "report_period_end",
                "instrument_id",
                "field",
                "report_period",
                "ann_date",
                "update_flag",
                "report_type",
            ],
            kind="mergesort",
        ).reset_index(drop=True)

    @_validated_tushare_fields
    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        canonical_id = normalize_instrument_id(instrument_id)
        ts_code = _to_tushare_code(canonical_id)
        records = self._collect_financial_records(
            vip=False, filters={"ts_code": ts_code}
        )
        return self._normalize_financial_pit_rows(
            records,
            expected_instrument_id=canonical_id,
            period_start=start,
            period_end=end,
        )

    def _fetch_financial_pit_vip(
        self,
        *,
        date_field: Literal["period", "ann_date"],
        target: date,
    ) -> pd.DataFrame:
        if date_field == "period":
            records = self._collect_financial_records(
                vip=True, filters={"period": fmt_date(target)}
            )
            filtered = [
                (statement, rec, rt)
                for statement, rec, rt in records
                if _parse_financial_date(rec.get("end_date")) == target
            ]
            return self._normalize_financial_pit_rows(filtered)
        records = self._collect_financial_records_by_ann_date(
            vip=True, target=target
        )
        return self._normalize_financial_pit_rows(records, target_ann_date=target)

    @_validated_tushare_fields
    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        return self._fetch_financial_pit_vip(date_field="period", target=period)

    @_validated_tushare_fields
    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        return self._fetch_financial_pit_vip(date_field="ann_date", target=ann_date)

    def _probe_financial_by_symbol(self) -> pd.DataFrame:
        try:
            return self._call_api(
                "income",
                ts_code="600000.SH",
                report_type="1",
                limit=5,
            )
        except QuantError as exc:
            if exc.code == SOURCE_UNSUPPORTED:
                return self._call_api("fina_indicator", ts_code="600000.SH", limit=5)
            raise

    def _probe_financial_pit(self) -> EndpointCapability:
        now = datetime.now(SHANGHAI_TZ)
        try:
            mode = self.resolve_financial_batch_mode()
        except QuantError as exc:
            redacted_msg = redact_token(exc.message, self._resolved_token)
            return EndpointCapability(
                status="denied" if exc.code == SOURCE_AUTH_FAILED else "unavailable",
                verified_at=now,
                note=redacted_msg,
            )
        try:
            if mode == "vip":
                if self.financial_batch_mode == "auto" and self._vip_probe_sample_df is not None:
                    df = self._vip_probe_sample_df
                else:
                    df = self._call_api("income_vip", limit=1)
                status: Literal["verified", "denied", "unavailable"] = "verified"
                note = f"ok (mode=vip, rows={len(df)})"
            else:
                df = self._probe_financial_by_symbol()
                status = "verified"
                note = f"ok (mode=by_symbol, rows={len(df)})"
        except QuantError as exc:
            redacted_msg = redact_token(exc.message, self._resolved_token)
            status = "denied" if exc.code == SOURCE_AUTH_FAILED else "unavailable"
            note = f"mode={mode}; {redacted_msg}"
        except Exception as exc:
            status = "unavailable"
            note = f"mode={mode}; {redact_token(str(exc), self._resolved_token)}"
        return EndpointCapability(
            status=status,
            rate_limit_per_min=self.max_calls_per_min if status == "verified" else None,
            verified_at=now,
            note=redact_token(note, self._resolved_token),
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
                note=redact_token(note, self._resolved_token),
            )
        except QuantError as exc:
            redacted_msg = redact_token(exc.message, self._resolved_token)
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
                note=redact_token(str(exc), self._resolved_token),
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

        results["trade_cal"] = self._probe_one(_probe_trade_cal)
        results["stock_basic"] = self._probe_one(
            self.fetch_stock_basic,
            note_fn=lambda df: (
                f"ok (rows={len(df)}, filtered_b_shares={self.last_stock_basic_filtered_b_shares})"
            ),
        )
        results["namechange"] = self._probe_one(
            lambda: self._call_api(
                "namechange",
                ts_code="600000.SH",
                limit=5,
                fields=_NAMECHANGE_FIELDS,
            )
        )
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
        results["industry_map"] = self._probe_one(
            lambda: self._call_api("index_member_all", is_new="Y", limit=5)
        )
        results["financial_pit"] = self._probe_financial_pit()
        return results


__all__ = ["TushareSource"]
