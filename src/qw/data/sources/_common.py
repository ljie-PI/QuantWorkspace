"""Shared private constants and normalization helpers for data source adapters."""

from __future__ import annotations

import os
import re
from collections.abc import Hashable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pandas as pd

from qw._tushare_token import TOKEN_ENV
from qw.core.errors import CFG_INVALID, QuantError
from qw.core.models import normalize_instrument_id
from qw.core.run_log import SHANGHAI_TZ

SH_PREFIX3: tuple[str, ...] = ("600", "601", "603", "605", "688", "689")
SZ_PREFIX3: tuple[str, ...] = ("000", "001", "002", "003", "300", "301")
BSE_PREFIX2: tuple[str, ...] = ("43", "83", "87", "88", "92")
B_SHARE_PREFIX3: tuple[str, ...] = ("900", "200")

_SIX_DIGIT_RE = re.compile(r"^[0-9]{6}$")
_TOKEN_ASSIGN_RE = re.compile(
    r"""(token\s*[=:]\s*)(?:(["'])([^"']*)\2|([^\s,;'"\)\]]+))""",
    re.IGNORECASE,
)

TRADE_CAL_COLS: list[str] = ["exchange", "trade_date", "is_open"]
STOCK_BASIC_COLS: list[str] = [
    "instrument_id",
    "symbol",
    "exchange",
    "board",
    "list_status",
    "list_date",
    "delist_date",
]
NAMECHANGE_COLS: list[str] = ["instrument_id", "name", "start_date", "end_date", "is_st"]
DAILY_COLS: list[str] = [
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
ADJ_FACTOR_COLS: list[str] = ["trade_date", "instrument_id", "adj_factor", "source"]
DAILY_BASIC_COLS: list[str] = [
    "trade_date",
    "instrument_id",
    "turnover_rate",
    "circ_mv_cny",
    "total_mv_cny",
    "pe_ttm",
    "pb",
    "source",
]
STK_LIMIT_COLS: list[str] = ["trade_date", "instrument_id", "up_limit", "down_limit", "source"]
SUSPEND_COLS: list[str] = ["trade_date", "instrument_id", "suspend_type", "source"]
DIVIDEND_COLS: list[str] = [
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
INDEX_DAILY_COLS: list[str] = ["trade_date", "index_id", "open", "high", "low", "close", "source"]
INDUSTRY_MAP_COLS: list[str] = [
    "instrument_id",
    "industry_l1",
    "effective_from",
    "effective_to",
    "pit_quality",
    "source",
]
FINANCIAL_PIT_COLS: list[str] = [
    "instrument_id",
    "report_period_end",
    "report_period",
    "ann_date",
    "update_flag",
    "report_type",
    "statement",
    "field",
    "metric_kind",
    "value",
    "source",
]


def today_shanghai() -> date:
    """Return today's date in Asia/Shanghai timezone."""
    return datetime.now(SHANGHAI_TZ).date()


def fmt_date(d: date) -> str:
    """Format a date as ``YYYYMMDD``."""
    return d.strftime("%Y%m%d")


def _replace_token_match(match: re.Match[str]) -> str:
    prefix = match.group(1)
    quote = match.group(2) or ""
    return f"{prefix}{quote}***REDACTED***{quote}"


def redact_token(text: str, token: str | None = None) -> str:
    """Redact quoted/unquoted ``token=...`` patterns and any explicit secret value."""
    if token:
        text = text.replace(token, "***REDACTED***")
    return _TOKEN_ASSIGN_RE.sub(_replace_token_match, text)


def redact_env_token(text: str) -> str:
    return redact_token(text, os.environ.get(TOKEN_ENV, "").strip())


def parse_optional_date(val: Any) -> date | None:
    """Parse ``YYYYMMDD`` / ISO date strings or date/datetime values, returning ``None`` on null."""
    if val is None or pd.isna(val):
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    text = str(val).strip()
    if not text or text.lower() in ("none", "nan", "nat", "-"):
        return None
    if len(text) == 8 and text.isdigit():
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    return date.fromisoformat(text[:10])


def parse_required_date(val: Any, *, field: str) -> date:
    """Parse a required date value, raising ``QuantError(CFG_INVALID)`` if missing."""
    parsed = parse_optional_date(val)
    if parsed is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"missing required date value for field {field!r}",
            details={"field": field},
        )
    return parsed


def to_optional_float(val: Any) -> float | None:
    """Convert value to float, returning ``None`` for null/NaN."""
    if val is None or pd.isna(val):
        return None
    return float(val)


def require_float(val: Any, *, field: str) -> float:
    """Convert a required numeric field to float or raise ``QuantError(CFG_INVALID)``."""
    parsed = to_optional_float(val)
    if parsed is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"missing required numeric value for field {field!r}",
            details={"field": field},
        )
    return parsed


def to_decimal(val: Any) -> Decimal | None:
    """Convert a scalar to ``Decimal`` via string representation, or ``None`` if null/NaN."""
    if val is None or pd.isna(val):
        return None
    text = str(val).strip()
    if not text or text.lower() in ("none", "nan", "-"):
        return None
    return Decimal(text)


def first_present(rec: Mapping[Hashable, Any], keys: Sequence[str]) -> Any:
    """Return the first non-null, non-NaN value among ``keys`` in ``rec``."""
    for key in keys:
        if key in rec:
            val = rec[key]
            if val is not None and not pd.isna(val):
                return val
    return None


def is_b_share_symbol(symbol: str) -> bool:
    """Return True if a 6-digit symbol has a Shanghai/Shenzhen B-share prefix."""
    return symbol.strip().startswith(B_SHARE_PREFIX3)


def infer_a_share_instrument_id(raw_code: Any) -> str | None:
    """Normalize a 6-digit or prefixed A-share code to ``{EXCHANGE}:{CODE}``.

    Returns ``None`` for B-shares (``900xxx``/``200xxx``) or unrecognized symbols.
    """
    if raw_code is None or pd.isna(raw_code):
        return None
    text = str(raw_code).strip().upper()
    if not text:
        return None

    if not _SIX_DIGIT_RE.match(text):
        try:
            canonical = normalize_instrument_id(text)
        except ValueError:
            return None
        _, code = canonical.split(":")
        if is_b_share_symbol(code):
            return None
        return canonical

    if is_b_share_symbol(text):
        return None
    if text[:3] in SH_PREFIX3:
        return f"XSHG:{text}"
    if text[:3] in SZ_PREFIX3:
        return f"XSHE:{text}"
    if text[:2] in BSE_PREFIX2:
        return f"XBSE:{text}"
    return None


def normalize_closed_intervals_to_half_open(
    rows: list[dict[str, Any]],
    *,
    id_key: str,
    start_key: str,
    end_key: str,
) -> list[dict[str, Any]]:
    """Convert inclusive vendor end dates to half-open ``[start, end)`` per instrument.

    For each instrument's intervals sorted by ``start_key`` ascending, a closed ``end`` date is
    shifted by ``+1 day`` unless the immediately following interval already starts on ``end``
    (in which case the boundary is already half-open and kept as-is to avoid 1-day overlap).
    """
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(str(row[id_key]), []).append(row)

    normalized: list[dict[str, Any]] = []
    for inst_id in sorted(grouped):
        inst_rows = sorted(
            grouped[inst_id],
            key=lambda r: (r[start_key] is None, r[start_key] or date.max),
        )
        for idx, rec in enumerate(inst_rows):
            end_val: date | None = rec[end_key]
            if end_val is not None:
                next_start: date | None = (
                    inst_rows[idx + 1][start_key] if idx + 1 < len(inst_rows) else None
                )
                if next_start != end_val:
                    rec[end_key] = end_val + timedelta(days=1)
            normalized.append(rec)
    return normalized
