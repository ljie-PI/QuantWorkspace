"""Shared private constants and normalization helpers for data source adapters."""

from __future__ import annotations

import logging
import os
import re
from collections import Counter
from collections.abc import Hashable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pandas as pd

from qw._tushare_token import TOKEN_ENV
from qw.core.errors import CFG_INVALID, QuantError
from qw.core.models import classify_stock_symbol, normalize_instrument_id
from qw.core.run_log import SHANGHAI_TZ

EXCHANGE_TO_MIC = {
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
_STOCK_SAMPLE_RE = re.compile(r"[A-Z]?[0-9]{5,6}(?:\.(?:SH|SZ|BJ))?")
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
SUSPEND_COLS: list[str] = [
    "trade_date",
    "instrument_id",
    "suspend_type",
    "suspend_timing",
    "source",
]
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


def admit_stock_code(
    raw_code: Any, currency: Any = None, exchange: Any = None
) -> tuple[str | None, str]:
    text = str(raw_code).strip().upper()
    try:
        mic, symbol = normalize_instrument_id(text).split(":")
    except ValueError:
        mic, symbol = "", text
    if re.fullmatch(r"(?:900[0-9]{3}|20[0-9]{4})", symbol):
        return None, "b_share"
    if pd.api.types.is_scalar(currency) and pd.isna(currency):
        currency = ""
    if str(currency).strip().upper() not in ("", "CNY"):
        return None, "non_cny"
    classified = classify_stock_symbol(symbol)
    if classified is None:
        return None, "invalid_instrument"
    inferred_mic, _ = classified
    if pd.api.types.is_scalar(exchange) and pd.isna(exchange):
        exchange = ""
    exchange_text = str(exchange).strip().upper()
    if (mic and mic != inferred_mic) or (
        exchange_text and EXCHANGE_TO_MIC.get(exchange_text) != inferred_mic
    ):
        return None, "mic_mismatch"
    return f"{inferred_mic}:{symbol}", ""


def stock_code_sample(raw_code: Any) -> str:
    text = str(raw_code).strip().upper()
    return re.sub(r"[0-9]", "*", text) if _STOCK_SAMPLE_RE.fullmatch(text) else "<unrecognized>"


def warn_excluded_stock_rows(
    provider: str, dataset: str, counts: Counter[str], total: int, samples: list[str]
) -> None:
    if counts:
        fields = {
            "provider": provider,
            "dataset": dataset,
            "reason": next(iter(counts)) if len(counts) == 1 else "mixed",
            "excluded_count": counts.total(),
            "total_count": total,
            "samples": samples,
            "reason_counts": dict(counts),
        }
        logging.getLogger(__name__).warning("stock rows excluded: %s", fields, extra=fields)


def require_columns(
    raw: pd.DataFrame, provider: str, dataset: str, required_columns: Sequence[str]
) -> None:
    if not len(raw) and not len(raw.columns):
        return
    counts = Counter(raw.columns)
    invalid = [name for name in required_columns if counts[name] != 1]
    if invalid:
        raise QuantError(
            CFG_INVALID, f"{provider} {dataset}: missing or duplicate columns {invalid}"
        )


def require_stock_code(raw: pd.DataFrame, provider: str, dataset: str, code_column: str) -> None:
    require_columns(raw, provider, dataset, (code_column,))


def stock_rows(
    raw: pd.DataFrame,
    provider: str,
    dataset: str,
    code_column: str,
    *,
    counts: Counter[str] | None = None,
    expected_id: str | None = None,
) -> list[tuple[str, dict[Hashable, Any]]]:
    require_stock_code(raw, provider, dataset, code_column)
    counts = counts if counts is not None else Counter()
    rows = []
    samples: list[str] = []
    for rec in raw.to_dict(orient="records"):
        code = rec[code_column]
        instrument_id, reason = admit_stock_code(code, rec.get("curr_type"), rec.get("exchange"))
        if instrument_id is not None and (expected_id is None or instrument_id == expected_id):
            rows.append((instrument_id, rec))
        else:
            counts[reason or "unexpected_instrument"] += 1
            if len(samples) < 5:
                samples.append(stock_code_sample(code))
    warn_excluded_stock_rows(provider, dataset, counts, len(raw), samples)
    return rows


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
