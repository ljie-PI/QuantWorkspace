"""Single-direction Qlib data directory exporter with zero pyqlib dependency (p1 §3.4, ADR-0002)."""

from __future__ import annotations

import logging
import os
import shutil
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Final, NamedTuple

import numpy as np
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import to_qlib_symbol
from qw.core.run_log import SHANGHAI_TZ
from qw.data._pit_helpers import (
    coerce_optional_date,
    is_null,
    is_suspend_type,
    to_finite_float,
    validate_date,
)
from qw.data.adjust import compute_pit_adjusted_bars
from qw.data.qlib_financial_export import (
    FinancialSeriesMetadata,
    QlibFinancialExportResult,
    export_qlib_financial,
)
from qw.data.store import DataStore
from qw.data.universe import UniversePolicy, build_universe

logger = logging.getLogger(__name__)

QLIB_SCHEMA_VERSION: Final[str] = "1.1"
_MAX_FLOAT32_EXACT_INT: Final[int] = 1 << 24
_ALLOWED_QA_STATUSES: Final[frozenset[str]] = frozenset({"pass", "warning"})

QLIB_FIELDS: Final[tuple[str, ...]] = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "factor",
    "vwap",
    "turn",
    "circ_mv",
    "change",
    "up_limit",
    "down_limit",
    "total_mv",
    "pe_ttm",
    "pb",
)
_EXPECTED_BIN_NAMES: Final[frozenset[str]] = frozenset(f"{fld}.day.bin" for fld in QLIB_FIELDS)

QLIB_FIELD_DEFINITIONS: Final[dict[str, dict[str, str]]] = {
    "open": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": "raw_open * adj_factor (PIT <= end_date; NaN on suspended days)",
    },
    "high": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": "raw_high * adj_factor (PIT <= end_date; NaN on suspended days)",
    },
    "low": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": "raw_low * adj_factor (PIT <= end_date; NaN on suspended days)",
    },
    "close": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": "raw_close * adj_factor (PIT <= end_date; NaN on suspended days)",
    },
    "volume": {
        "unit": "adjusted-equivalent shares",
        "adjustment": "divide_adj_factor",
        "formula": (
            "volume_shares / adj_factor "
            "(preserves close*volume and vwap*volume == turnover_cny; NaN on suspended days)"
        ),
    },
    "factor": {
        "unit": "dimensionless multiplier",
        "adjustment": "adj_factor",
        "formula": "adj_factor (satisfies close / factor == raw_close; NaN on suspended days)",
    },
    "vwap": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": (
            "(turnover_cny / volume_shares) * adj_factor "
            "on non-suspended days with volume_shares > 0 else NaN"
        ),
    },
    "turn": {
        "unit": "decimal fraction",
        "adjustment": "unadjusted",
        "formula": "daily_basic.turnover_rate (NaN if absent or suspended)",
    },
    "circ_mv": {
        "unit": "CNY",
        "adjustment": "unadjusted",
        "formula": "daily_basic.circ_mv_cny (NaN if absent or suspended)",
    },
    "change": {
        "unit": "decimal return",
        "adjustment": "adjustment_invariant",
        "formula": (
            "raw_close / raw_pre_close - 1 when raw_pre_close > 0 "
            "else tr_close / prev_valid_tr_close - 1 "
            "(NaN on first valid bar without pre_close or on suspended days)"
        ),
    },
    "up_limit": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": (
            "stk_limit.up_limit * adj_factor "
            "(satisfies up_limit / factor == raw_up_limit; NaN if absent or suspended)"
        ),
    },
    "down_limit": {
        "unit": "CNY (backward-adjusted)",
        "adjustment": "multiply_adj_factor",
        "formula": (
            "stk_limit.down_limit * adj_factor "
            "(satisfies down_limit / factor == raw_down_limit; NaN if absent or suspended)"
        ),
    },
    "total_mv": {
        "unit": "CNY",
        "adjustment": "unadjusted",
        "formula": (
            "daily_basic.total_mv_cny (NEVER scaled by adj_factor; NaN if absent or suspended)"
        ),
    },
    "pe_ttm": {
        "unit": "ratio",
        "adjustment": "unadjusted",
        "formula": "daily_basic.pe_ttm (NEVER scaled by adj_factor; NaN if absent or suspended)",
    },
    "pb": {
        "unit": "ratio",
        "adjustment": "unadjusted",
        "formula": "daily_basic.pb (NEVER scaled by adj_factor; NaN if absent or suspended)",
    },
}

QLIB_BENCHMARK_FIELDS: Final[tuple[str, ...]] = (
    "open",
    "high",
    "low",
    "close",
    "factor",
    "change",
)
_EXPECTED_BENCHMARK_BIN_NAMES: Final[frozenset[str]] = frozenset(
    f"{fld}.day.bin" for fld in QLIB_BENCHMARK_FIELDS
)

QLIB_BENCHMARK_FIELD_DEFINITIONS: Final[dict[str, dict[str, str]]] = {
    "open": {
        "unit": "index points",
        "adjustment": "unadjusted",
        "formula": "index_daily.open",
    },
    "high": {
        "unit": "index points",
        "adjustment": "unadjusted",
        "formula": "index_daily.high",
    },
    "low": {
        "unit": "index points",
        "adjustment": "unadjusted",
        "formula": "index_daily.low",
    },
    "close": {
        "unit": "index points",
        "adjustment": "unadjusted",
        "formula": "index_daily.close",
    },
    "factor": {
        "unit": "dimensionless multiplier",
        "adjustment": "constant_one",
        "formula": "1.0",
    },
    "change": {
        "unit": "decimal return",
        "adjustment": "unadjusted",
        "formula": (
            "close / prev_valid_close - 1 across consecutive valid index bars in export range "
            "(first valid bar is NaN)"
        ),
    },
}


class _DailyBasicMetrics(NamedTuple):
    turnover_rate: float | None
    circ_mv_cny: float | None
    total_mv_cny: float | None
    pe_ttm: float | None
    pb: float | None


class _StkLimitMetrics(NamedTuple):
    up_limit: float | None
    down_limit: float | None


class _LifeBounds(NamedTuple):
    list_date: date | None
    delist_date: date | None


class QlibExportManifest(BaseModel):
    """Metadata written to ``export_manifest.json`` in the exported Qlib directory."""

    model_config = ConfigDict(extra="forbid")

    schema_version: str = QLIB_SCHEMA_VERSION
    exported_at: AwareDatetime
    start_date: date
    end_date: date
    calendar_days: int
    instrument_count_all: int
    instrument_count_tradable: int
    tradable_warmup_skipped_days: int = 0
    fields: dict[str, dict[str, str]]
    benchmarks: list[str] = Field(default_factory=list)
    benchmark_fields: dict[str, dict[str, str]] = Field(
        default_factory=lambda: {k: dict(v) for k, v in QLIB_BENCHMARK_FIELD_DEFINITIONS.items()}
    )
    source_data_dir: str
    universe_policy: dict[str, Any]
    financial_exported: bool = False
    financial_ann_date_shift_sessions: int = 1
    financial_instrument_count: int = 0
    financial_series: dict[str, FinancialSeriesMetadata] = Field(default_factory=dict)


@dataclass(frozen=True)
class QlibExportResult:
    """Summary and artifact paths produced by ``export_qlib``."""

    output_dir: Path
    manifest: QlibExportManifest
    manifest_path: Path
    calendar_path: Path
    all_instruments_path: Path
    tradable_instruments_path: Path
    benchmarks_instruments_path: Path
    feature_files_written: int
    financial_dir: Path | None = None
    financial_result: QlibFinancialExportResult | None = None


def _default_now() -> datetime:
    return datetime.now(SHANGHAI_TZ)


def _resolve_exported_at(now_fn: Callable[[], datetime] | None) -> datetime:
    clock = now_fn or _default_now
    raw_now = clock()
    if raw_now.tzinfo is None or raw_now.utcoffset() is None:
        raise QuantError(
            code=CFG_INVALID,
            message="now_fn must return a timezone-aware datetime",
            details={"exported_at": repr(raw_now)},
        )
    return raw_now.astimezone(SHANGHAI_TZ)


def _atomic_write_bytes(payload: bytes, target: Path) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".tmp-{target.name}-{uuid.uuid4().hex[:8]}")
    try:
        with tmp.open("wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    except BaseException:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise
    return target


def _atomic_write_text(text: str, target: Path) -> Path:
    return _atomic_write_bytes(text.encode("utf-8"), target)


def _resolve_date_bounds(
    store: DataStore,
    *,
    start: date | None,
    end: date | None,
) -> tuple[date, date]:
    if start is not None:
        validate_date(start, label="start")
    if end is not None:
        validate_date(end, label="end")
    if start is not None and end is not None and start > end:
        raise QuantError(
            code=CFG_INVALID,
            message=f"export start date {start.isoformat()} exceeds end date {end.isoformat()}",
            details={"start": start.isoformat(), "end": end.isoformat()},
        )

    if start is not None and end is not None:
        return start, end

    # Resolve missing bounds strictly respecting PIT cutoff when `end` is supplied.
    store.refresh_views(["daily"])
    with store.duckdb_connection() as con:
        if end is not None:
            row = con.execute(
                "SELECT MIN(trade_date), MAX(trade_date) FROM daily WHERE trade_date <= ?",
                [end],
            ).fetchone()
        elif start is not None:
            row = con.execute(
                "SELECT MIN(trade_date), MAX(trade_date) FROM daily WHERE trade_date >= ?",
                [start],
            ).fetchone()
        else:
            row = con.execute("SELECT MIN(trade_date), MAX(trade_date) FROM daily").fetchone()

    min_d = coerce_optional_date(row[0]) if row is not None else None
    max_d = coerce_optional_date(row[1]) if row is not None else None
    resolved_start = start if start is not None else min_d
    resolved_end = end if end is not None else max_d

    if resolved_start is None or resolved_end is None:
        raise QuantError(
            code=CFG_INVALID,
            message="cannot resolve export date range: canonical daily table has no matching rows",
            details={
                "start": start.isoformat() if start is not None else None,
                "end": end.isoformat() if end is not None else None,
            },
        )
    if resolved_start > resolved_end:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"resolved export start date {resolved_start.isoformat()} exceeds "
                f"end date {resolved_end.isoformat()}"
            ),
            details={"start": resolved_start.isoformat(), "end": resolved_end.isoformat()},
        )
    return resolved_start, resolved_end


def _build_contiguous_spans(
    sorted_indices: list[int],
    cal_dates: list[date],
) -> list[tuple[date, date]]:
    """Collapse sorted 0-based open-calendar indices into contiguous ``(start, end)`` spans."""
    if not sorted_indices:
        return []
    spans: list[tuple[date, date]] = []
    span_start = sorted_indices[0]
    prev = sorted_indices[0]
    for idx in sorted_indices[1:]:
        if idx == prev + 1:
            prev = idx
            continue
        spans.append((cal_dates[span_start], cal_dates[prev]))
        span_start = idx
        prev = idx
    spans.append((cal_dates[span_start], cal_dates[prev]))
    return spans


def _write_qlib_bin(target: Path, start_idx: int, values: np.ndarray) -> Path:
    """Write a Qlib little-endian float32 ``*.day.bin`` file atomically."""
    buf = np.empty(values.shape[0] + 1, dtype="<f4")
    buf[0] = np.float32(start_idx)
    buf[1:] = values.astype("<f4", copy=False)
    return _atomic_write_bytes(buf.tobytes(), target)


def _is_bar_suspended(
    inst_id: str,
    td: date,
    bar: dict[str, Any],
    suspended_keys: set[tuple[str, date]],
) -> bool:
    """Return True if ``(inst_id, td)`` is suspended by ``suspend`` table or zero/missing volume."""
    if (inst_id, td) in suspended_keys:
        return True
    vol_shares = to_finite_float(bar.get("volume_shares"))
    return vol_shares is None or vol_shares <= 0.0


def _validate_exported_bars(
    ordered_inst_ids: list[str],
    bars_by_inst: dict[str, list[tuple[int, dict[str, Any]]]],
    cal_dates: list[date],
    suspended_keys: set[tuple[str, date]],
) -> None:
    """Ensure every non-suspended active bar has finite positive adj_factor and raw OHLC."""
    bad_samples: list[str] = []
    bad_count = 0

    for inst_id in ordered_inst_ids:
        for cal_idx, bar in sorted(bars_by_inst[inst_id], key=lambda item: item[0]):
            td = cal_dates[cal_idx]
            if _is_bar_suspended(inst_id, td, bar, suspended_keys):
                continue
            adj_factor = to_finite_float(bar.get("adj_factor"))
            raw_ohlc = (
                to_finite_float(bar.get("raw_open")),
                to_finite_float(bar.get("raw_high")),
                to_finite_float(bar.get("raw_low")),
                to_finite_float(bar.get("raw_close")),
            )
            tr_ohlc = (
                to_finite_float(bar.get("tr_open")),
                to_finite_float(bar.get("tr_high")),
                to_finite_float(bar.get("tr_low")),
                to_finite_float(bar.get("tr_close")),
            )

            reason: str | None = None
            if adj_factor is None or adj_factor <= 0.0:
                reason = "missing_or_non_positive_adj_factor"
            elif any(v is None or v <= 0.0 for v in raw_ohlc) or any(
                v is None or v <= 0.0 for v in tr_ohlc
            ):
                reason = "invalid_raw_ohlc"

            if reason is not None:
                bad_count += 1
                if len(bad_samples) < 10:
                    bad_samples.append(f"{inst_id}@{td.isoformat()}:{reason}")

    if bad_count > 0:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"refusing Qlib export: {bad_count} bar(s) have missing/non-positive adj_factor "
                f"or invalid raw OHLC (samples: {', '.join(bad_samples[:5])})"
            ),
            details={
                "affected_count": bad_count,
                "sample_keys": bad_samples,
            },
        )


def _load_prev_valid_tr_close_before_start(
    store: DataStore,
    *,
    resolved_start: date,
    instrument_ids: list[str],
    life_bounds: dict[str, _LifeBounds],
    suspended_keys: set[tuple[str, date]],
) -> dict[str, float]:
    """Return each instrument's last valid non-suspended ``tr_close`` strictly ``< resolved_start``.

    Strictly respects PIT invariance because ``resolved_start - 1 day < resolved_start``
    and ``resolved_start <= resolved_end``.
    """
    if not instrument_ids or resolved_start <= date.min:
        return {}
    prior_cutoff = resolved_start - timedelta(days=1)
    prior_bars = compute_pit_adjusted_bars(
        store,
        decision_date=prior_cutoff,
        instrument_ids=instrument_ids,
    )
    if prior_bars.empty:
        return {}

    prev_close: dict[str, float] = {}
    for rec in prior_bars.to_dict(orient="records"):
        td = coerce_optional_date(rec.get("trade_date"))
        if td is None or td >= resolved_start:
            continue
        inst_id = str(rec["instrument_id"])
        if inst_id in life_bounds:
            bounds = life_bounds[inst_id]
            if bounds.list_date is not None and td < bounds.list_date:
                continue
            if bounds.delist_date is not None and td >= bounds.delist_date:
                continue
        row_dict = {str(k): v for k, v in rec.items()}
        if _is_bar_suspended(inst_id, td, row_dict, suspended_keys):
            continue
        raw_close = to_finite_float(row_dict.get("raw_close"))
        adj_factor = to_finite_float(row_dict.get("adj_factor"))
        tr_close = to_finite_float(row_dict.get("tr_close"))
        if (
            raw_close is not None
            and raw_close > 0.0
            and adj_factor is not None
            and adj_factor > 0.0
            and tr_close is not None
            and tr_close > 0.0
        ):
            prev_close[inst_id] = tr_close
    return prev_close


def _has_pre_calendar_active_stock(
    life_bounds: dict[str, _LifeBounds],
    td: date,
    cal_first_date: date,
) -> bool:
    for bounds in life_bounds.values():
        if bounds.list_date is None or bounds.list_date > td:
            continue
        if bounds.delist_date is not None and bounds.delist_date <= td:
            continue
        if bounds.list_date < cal_first_date:
            return True
    return False


def _ensure_exact_lowercase_dir(features_root: Path, lower_dir: str) -> Path:
    """Create ``features_root / lower_dir`` and normalize legacy casing on Windows NTFS."""
    features_root.mkdir(parents=True, exist_ok=True)
    target = features_root / lower_dir
    for entry in features_root.iterdir():
        if entry.name.lower() == lower_dir and entry.name != lower_dir:
            if entry.is_dir():
                tmp_dir = features_root / f".tmp-rename-{lower_dir}-{uuid.uuid4().hex[:8]}"
                entry.rename(tmp_dir)
                tmp_dir.rename(target)
            else:
                entry.unlink()
            break
    target.mkdir(parents=True, exist_ok=True)
    return target


def _validate_index_bars(
    ordered_index_ids: list[str],
    index_bars_by_id: dict[str, list[tuple[int, dict[str, Any]]]],
    cal_dates: list[date],
) -> None:
    """Ensure every exported benchmark index bar has finite positive OHLC (fail-loud)."""
    bad_samples: list[str] = []
    bad_count = 0

    for index_id in ordered_index_ids:
        for cal_idx, bar in sorted(index_bars_by_id[index_id], key=lambda item: item[0]):
            td = cal_dates[cal_idx]
            ohlc = (
                to_finite_float(bar.get("open")),
                to_finite_float(bar.get("high")),
                to_finite_float(bar.get("low")),
                to_finite_float(bar.get("close")),
            )
            if any(v is None or v <= 0.0 for v in ohlc):
                bad_count += 1
                if len(bad_samples) < 10:
                    bad_samples.append(f"{index_id}@{td.isoformat()}:invalid_index_ohlc")

    if bad_count > 0:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"refusing Qlib export: {bad_count} benchmark index bar(s) have non-finite or "
                f"non-positive OHLC (samples: {', '.join(bad_samples[:5])})"
            ),
            details={
                "affected_count": bad_count,
                "sample_keys": bad_samples,
            },
        )


def _prune_stale_feature_entries(
    features_root: Path,
    expected_bins_by_dir: dict[str, frozenset[str]],
) -> None:
    """Remove stale symbol/benchmark directories and extraneous files under ``features/``."""
    if not features_root.is_dir():
        return
    for child in list(features_root.iterdir()):
        expected_bins = expected_bins_by_dir.get(child.name) if child.is_dir() else None
        if child.is_dir() and expected_bins is not None:
            for item in list(child.iterdir()):
                if item.is_dir():
                    shutil.rmtree(item)
                elif item.name not in expected_bins:
                    item.unlink()
        elif child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()


def _validate_ann_date_shift_sessions(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                "ann_date_shift_sessions must be a non-negative integer (not bool), "
                f"got {value!r}"
            ),
            details={"ann_date_shift_sessions": repr(value)},
        )
    return value


def _has_exportable_financial_rows(
    financial_df: Any,
    *,
    resolved_end: date,
) -> bool:
    if financial_df.empty:
        return False
    for rec in financial_df.to_dict(orient="records"):
        ann_date = coerce_optional_date(rec.get("ann_date"))
        if ann_date is not None and ann_date <= resolved_end:
            return True
    return False


def _enforce_financial_layer1_quality_gate(
    store: DataStore,
    *,
    resolved_end: date,
    require_qa_passed: bool,
) -> None:
    """Verify financial_pit scope Layer 1 status at (or latest <=) ``resolved_end``."""
    qlog = store.read_quality_log(
        layer="layer1",
        scope="financial_pit",
        latest_only=True,
    )
    candidates: list[tuple[date, str]] = []
    if not qlog.empty:
        for rec in qlog.to_dict(orient="records"):
            td = coerce_optional_date(rec.get("trade_date"))
            if td is None or td > resolved_end:
                continue
            raw_status = rec.get("status")
            status = "" if is_null(raw_status) else str(raw_status).strip().lower()
            candidates.append((td, status))

    exact_end = [item for item in candidates if item[0] == resolved_end]
    if exact_end:
        selected_date, selected_status = exact_end[-1]
    elif candidates:
        selected_date, selected_status = max(candidates, key=lambda item: item[0])
    else:
        details = {
            "scope": "financial_pit",
            "trade_date": resolved_end.isoformat(),
            "status": None,
        }
        if require_qa_passed:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    "refusing Qlib export: missing Layer 1 quality_log record for "
                    f"scope='financial_pit' on or before {resolved_end.isoformat()}; "
                    "run `qw data check --scope financial_pit` or pass --allow-unverified"
                ),
                details=details,
            )
        logger.warning(
            "Exporting Qlib financial directory with require_qa_passed=False "
            "(--allow-unverified): missing Layer 1 quality_log record for "
            "scope='financial_pit' on or before %s",
            resolved_end.isoformat(),
        )
        return

    if selected_status == "blocked":
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                "refusing Qlib export: financial_pit Layer 1 quality status is 'blocked' "
                f"for {selected_date.isoformat()}"
            ),
            details={
                "scope": "financial_pit",
                "trade_date": selected_date.isoformat(),
                "status": "blocked",
            },
        )

    if selected_status not in _ALLOWED_QA_STATUSES:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                "refusing Qlib export: unexpected Layer 1 quality status for "
                f"scope='financial_pit' on {selected_date.isoformat()}: "
                f"{selected_status!r}"
            ),
            details={
                "scope": "financial_pit",
                "trade_date": selected_date.isoformat(),
                "status": selected_status,
            },
        )


def _remove_stale_financial_dir(out_root: Path) -> None:
    financial_root = out_root / "financial"
    if not financial_root.exists():
        return
    if financial_root.is_dir():
        shutil.rmtree(financial_root)
    else:
        financial_root.unlink()


def _enforce_layer1_quality_gate(
    store: DataStore,
    cal_dates: list[date],
    *,
    require_qa_passed: bool,
) -> None:
    """Verify Layer 1 quality status for EVERY open trading session in ``cal_dates``.

    - Any session with latest Layer 1 status ``'blocked'`` is unconditionally rejected even when
      ``require_qa_passed=False``.
    - Missing Layer 1 records (or unexpected statuses) raise ``DATA_QUALITY_BLOCKER`` when
      ``require_qa_passed=True``; when ``require_qa_passed=False``, missing records log a
      warning while unexpected statuses still block.
    """
    qlog = store.read_quality_log(layer="layer1", latest_only=True)
    status_by_date: dict[date, str] = {}
    if not qlog.empty:
        for rec in qlog.to_dict(orient="records"):
            td = coerce_optional_date(rec.get("trade_date"))
            if td is None:
                continue
            raw_status = rec.get("status")
            status_by_date[td] = "" if is_null(raw_status) else str(raw_status).strip().lower()

    blocked_dates: list[date] = []
    unverified_dates: list[date] = []
    invalid_status_dates: list[tuple[date, str]] = []

    for td in cal_dates:
        status = status_by_date.get(td)
        if status is None:
            unverified_dates.append(td)
        elif status == "blocked":
            blocked_dates.append(td)
        elif status not in _ALLOWED_QA_STATUSES:
            invalid_status_dates.append((td, status))

    if blocked_dates:
        sample = [d.isoformat() for d in blocked_dates[:10]]
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"refusing Qlib export: Layer 1 quality status is 'blocked' for "
                f"{len(blocked_dates)} open session(s) (samples: {', '.join(sample[:5])})"
            ),
            details={
                "blocked_count": len(blocked_dates),
                "sample_blocked_dates": sample,
            },
        )

    if invalid_status_dates:
        sample_invalid = [f"{d.isoformat()}:{st}" for d, st in invalid_status_dates[:10]]
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"refusing Qlib export: unexpected Layer 1 quality status for "
                f"{len(invalid_status_dates)} open session(s) "
                f"(samples: {', '.join(sample_invalid[:5])})"
            ),
            details={
                "invalid_count": len(invalid_status_dates),
                "sample_invalid_dates": sample_invalid,
            },
        )

    if unverified_dates:
        sample_missing = [d.isoformat() for d in unverified_dates[:10]]
        if require_qa_passed:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"refusing Qlib export: missing Layer 1 quality_log record for "
                    f"{len(unverified_dates)} open session(s) "
                    f"(samples: {', '.join(sample_missing[:5])}); "
                    f"run Layer 1 quality check or pass --allow-unverified"
                ),
                details={
                    "missing_count": len(unverified_dates),
                    "sample_missing_dates": sample_missing,
                },
            )
        logger.warning(
            "Exporting Qlib directory with require_qa_passed=False (--allow-unverified): "
            "%d open session(s) lack Layer 1 quality_log records (samples: %s)",
            len(unverified_dates),
            ", ".join(sample_missing[:5]),
        )


def export_qlib(
    store: DataStore,
    output_dir: Path | str,
    *,
    start: date | None = None,
    end: date | None = None,
    universe_policy: UniversePolicy | None = None,
    calendar: TradingCalendar | None = None,
    now_fn: Callable[[], datetime] | None = None,
    require_qa_passed: bool = True,
    include_financial: bool = True,
    ann_date_shift_sessions: int = 1,
) -> QlibExportResult:
    """Export canonical PIT-adjusted A-share data to a standalone Qlib provider directory.

    Strictly zero ``pyqlib`` dependency: binary feature files are written directly as
    little-endian float32 (``<f4``) with element ``0`` holding the 0-based calendar start index.
    """
    _validate_ann_date_shift_sessions(ann_date_shift_sessions)
    out_root = Path(output_dir)
    exported_at = _resolve_exported_at(now_fn)
    cal = (
        calendar
        if calendar is not None
        else TradingCalendar.from_parquet(store.canonical_path("trade_cal"))
    )
    resolved_start, resolved_end = _resolve_date_bounds(store, start=start, end=end)
    cal_dates = cal.range(resolved_start, resolved_end)
    if not cal_dates:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"no open trading dates in calendar within "
                f"{resolved_start.isoformat()}..{resolved_end.isoformat()}"
            ),
            details={"start": resolved_start.isoformat(), "end": resolved_end.isoformat()},
        )
    if len(cal_dates) > _MAX_FLOAT32_EXACT_INT:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"calendar length {len(cal_dates)} exceeds exact float32 integer limit "
                f"{_MAX_FLOAT32_EXACT_INT}"
            ),
            details={"calendar_days": len(cal_dates)},
        )

    date_to_idx: dict[date, int] = {d: i for i, d in enumerate(cal_dates)}
    active_policy = universe_policy if universe_policy is not None else UniversePolicy()

    # Enforce Layer 1 quality gate across ALL open sessions in [resolved_start, resolved_end]
    # before reading market tables or mutating output_dir.
    _enforce_layer1_quality_gate(
        store,
        cal_dates,
        require_qa_passed=require_qa_passed,
    )

    # Financial PIT Layer 1 gate: only when financial export is included and canonical
    # financial_pit has at least one exportable (ann_date <= resolved_end) row. Executes
    # before ANY mutation to out_root, mirroring the market-data gate.
    has_exportable_financial = False
    if include_financial:
        financial_df = store.read_canonical("financial_pit", end_date=resolved_end)
        has_exportable_financial = _has_exportable_financial_rows(
            financial_df,
            resolved_end=resolved_end,
        )
        if has_exportable_financial:
            _enforce_financial_layer1_quality_gate(
                store,
                resolved_end=resolved_end,
                require_qa_passed=require_qa_passed,
            )

    # Load PIT-safe data strictly <= resolved_end
    adj_bars = compute_pit_adjusted_bars(
        store,
        decision_date=resolved_end,
        start_date=resolved_start,
    )
    if adj_bars.empty:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"no daily bars available in canonical store for "
                f"{resolved_start.isoformat()}..{resolved_end.isoformat()}"
            ),
            details={"start": resolved_start.isoformat(), "end": resolved_end.isoformat()},
        )

    daily_basic = store.read_canonical(
        "daily_basic",
        start_date=resolved_start,
        end_date=resolved_end,
    )
    basic_lookup: dict[tuple[str, date], _DailyBasicMetrics] = {}
    if not daily_basic.empty:
        for rec in daily_basic.to_dict(orient="records"):
            td_b = coerce_optional_date(rec.get("trade_date"))
            if td_b is None or td_b not in date_to_idx:
                continue
            inst_b = str(rec["instrument_id"])
            basic_lookup[(inst_b, td_b)] = _DailyBasicMetrics(
                turnover_rate=to_finite_float(rec.get("turnover_rate")),
                circ_mv_cny=to_finite_float(rec.get("circ_mv_cny")),
                total_mv_cny=to_finite_float(rec.get("total_mv_cny")),
                pe_ttm=to_finite_float(rec.get("pe_ttm")),
                pb=to_finite_float(rec.get("pb")),
            )

    stk_limit = store.read_canonical(
        "stk_limit",
        start_date=resolved_start,
        end_date=resolved_end,
    )
    limit_lookup: dict[tuple[str, date], _StkLimitMetrics] = {}
    if not stk_limit.empty:
        for rec in stk_limit.to_dict(orient="records"):
            td_l = coerce_optional_date(rec.get("trade_date"))
            if td_l is None or td_l not in date_to_idx:
                continue
            inst_l = str(rec["instrument_id"])
            limit_lookup[(inst_l, td_l)] = _StkLimitMetrics(
                up_limit=to_finite_float(rec.get("up_limit")),
                down_limit=to_finite_float(rec.get("down_limit")),
            )

    # Read suspend records strictly <= resolved_end (also covers pre-start lookback for change)
    suspend_df = store.read_canonical("suspend", end_date=resolved_end)
    suspended_keys: set[tuple[str, date]] = set()
    if not suspend_df.empty:
        for rec in suspend_df.to_dict(orient="records"):
            td_s = coerce_optional_date(rec.get("trade_date"))
            if td_s is None or td_s > resolved_end:
                continue
            if is_suspend_type(rec.get("suspend_type")):
                suspended_keys.add((str(rec["instrument_id"]), td_s))

    # Read stock_basic life spans to enforce [list_date, delist_date) when populated
    stock_basic = store.read_canonical("stock_basic")
    life_bounds: dict[str, _LifeBounds] = {}
    if not stock_basic.empty:
        for rec in stock_basic.to_dict(orient="records"):
            inst_s = str(rec["instrument_id"])
            life_bounds[inst_s] = _LifeBounds(
                list_date=coerce_optional_date(rec.get("list_date")),
                delist_date=coerce_optional_date(rec.get("delist_date")),
            )

    # Group valid in-research bars per instrument
    bars_by_inst: dict[str, list[tuple[int, dict[str, Any]]]] = {}
    for rec in adj_bars.to_dict(orient="records"):
        td = coerce_optional_date(rec.get("trade_date"))
        if td is None or td not in date_to_idx:
            continue
        inst_id = str(rec["instrument_id"])
        if inst_id in life_bounds:
            bounds = life_bounds[inst_id]
            if bounds.list_date is not None and td < bounds.list_date:
                continue
            if bounds.delist_date is not None and td >= bounds.delist_date:
                continue
        row_dict = {str(k): v for k, v in rec.items()}
        bars_by_inst.setdefault(inst_id, []).append((date_to_idx[td], row_dict))

    if not bars_by_inst:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"no in-research bars matched open calendar dates in "
                f"{resolved_start.isoformat()}..{resolved_end.isoformat()}"
            ),
            details={"start": resolved_start.isoformat(), "end": resolved_end.isoformat()},
        )

    symbol_map: dict[str, tuple[str, str]] = {
        inst_id: to_qlib_symbol(inst_id) for inst_id in bars_by_inst
    }
    ordered_inst_ids = sorted(bars_by_inst, key=lambda iid: (symbol_map[iid][0], iid))

    # Load canonical benchmark index bars strictly within [resolved_start, resolved_end]
    index_daily = store.read_canonical(
        "index_daily",
        start_date=resolved_start,
        end_date=resolved_end,
    )
    index_bars_by_id: dict[str, list[tuple[int, dict[str, Any]]]] = {}
    if not index_daily.empty:
        for rec in index_daily.to_dict(orient="records"):
            td_idx = coerce_optional_date(rec.get("trade_date"))
            if td_idx is None or td_idx not in date_to_idx:
                continue
            index_id = str(rec["index_id"])
            row_dict = {str(k): v for k, v in rec.items()}
            index_bars_by_id.setdefault(index_id, []).append((date_to_idx[td_idx], row_dict))

    index_symbol_map: dict[str, tuple[str, str]] = {
        index_id: to_qlib_symbol(index_id) for index_id in index_bars_by_id
    }
    ordered_index_ids = sorted(
        index_bars_by_id, key=lambda iid: (index_symbol_map[iid][0], iid)
    )
    stock_lower_dirs = {symbol_map[iid][1] for iid in ordered_inst_ids}
    for index_id in ordered_index_ids:
        upper_idx, lower_idx = index_symbol_map[index_id]
        if lower_idx in stock_lower_dirs:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"benchmark index {index_id} ({upper_idx}) collides with stock feature "
                    f"directory {lower_idx!r}"
                ),
                details={"index_id": index_id, "qlib_symbol": upper_idx},
            )

    # Validate all non-suspended active stock bars and benchmark index bars upfront before disk I/O
    _validate_exported_bars(ordered_inst_ids, bars_by_inst, cal_dates, suspended_keys)
    _validate_index_bars(ordered_index_ids, index_bars_by_id, cal_dates)

    # For instruments whose first active bar in range lacks a valid positive raw_pre_close,
    # look up their latest valid non-suspended tr_close strictly < resolved_start (PIT-safe).
    need_prev_close_ids: list[str] = []
    for inst_id in ordered_inst_ids:
        for cal_idx, bar in sorted(bars_by_inst[inst_id], key=lambda item: item[0]):
            td = cal_dates[cal_idx]
            if _is_bar_suspended(inst_id, td, bar, suspended_keys):
                continue
            raw_pre = to_finite_float(bar.get("raw_pre_close"))
            if raw_pre is None or raw_pre <= 0.0:
                need_prev_close_ids.append(inst_id)
            break

    prior_tr_close_by_inst = _load_prev_valid_tr_close_before_start(
        store,
        resolved_start=resolved_start,
        instrument_ids=need_prev_close_ids,
        life_bounds=life_bounds,
        suspended_keys=suspended_keys,
    )

    # Pre-compute cn_tradable.txt spans before writing files so any error leaves output untouched
    tradable_indices_by_inst: dict[str, list[int]] = {}
    tradable_warmup_skipped_days = 0
    if not stock_basic.empty:
        full_cal_prefix = cal.range(date.min, cal_dates[-1])
        cal_first_date = full_cal_prefix[0]
        warmup_skipped_dates: list[date] = []

        for cal_idx, td in enumerate(cal_dates):
            observed_sessions = len(cal.range(date.min, td))
            if (
                active_policy.min_listed_sessions > 0
                and observed_sessions < active_policy.min_listed_sessions
                and _has_pre_calendar_active_stock(life_bounds, td, cal_first_date)
            ):
                tradable_warmup_skipped_days += 1
                warmup_skipped_dates.append(td)
                continue

            uni_df = build_universe(store, td, policy=active_policy, calendar=cal)
            if uni_df.empty:
                continue
            tradable_df = uni_df.loc[uni_df["in_tradable"]]
            for inst_id in tradable_df["instrument_id"].tolist():
                inst_str = str(inst_id)
                if inst_str in bars_by_inst:
                    tradable_indices_by_inst.setdefault(inst_str, []).append(cal_idx)

        if warmup_skipped_dates:
            logger.warning(
                "Skipped %d calendar-warmup date(s) (%s..%s) from instruments/cn_tradable.txt "
                "because trade_cal starting at %s has fewer than min_listed_sessions=%d open "
                "sessions to prove veteran listing age without natural-day estimation",
                len(warmup_skipped_dates),
                warmup_skipped_dates[0].isoformat(),
                warmup_skipped_dates[-1].isoformat(),
                cal_first_date.isoformat(),
                active_policy.min_listed_sessions,
            )

    # Financial PIT export runs after ALL daily in-memory validation and gates, but before
    # writing daily pieces (the financial exporter validates all rows before touching disk).
    financial_result: QlibFinancialExportResult | None = None
    if include_financial and has_exportable_financial:
        financial_result = export_qlib_financial(
            store,
            out_root,
            as_of_date=resolved_end,
            ann_date_shift_sessions=ann_date_shift_sessions,
            calendar=cal,
            now_fn=now_fn,
        )
        if financial_result.instrument_count == 0:
            _remove_stale_financial_dir(out_root)

    # 1. Write all feature .day.bin files FIRST
    features_root = out_root / "features"
    all_entries: list[tuple[str, date, date]] = []
    feature_files_written = 0

    for inst_id in ordered_inst_ids:
        upper_sym, lower_dir = symbol_map[inst_id]
        indexed_rows = sorted(bars_by_inst[inst_id], key=lambda item: item[0])
        start_idx = indexed_rows[0][0]
        end_idx = indexed_rows[-1][0]
        span_len = end_idx - start_idx + 1

        field_arrays: dict[str, np.ndarray] = {
            fld: np.full(span_len, np.nan, dtype="<f4") for fld in QLIB_FIELDS
        }

        prev_valid_tr_close: float | None = prior_tr_close_by_inst.get(inst_id)

        for cal_idx, bar in indexed_rows:
            pos = cal_idx - start_idx
            td = cal_dates[cal_idx]

            # Suspended days (suspend table hit OR volume_shares <= 0 / missing):
            # leave ALL 15 exported fields as NaN and do not advance prev_valid_tr_close.
            if _is_bar_suspended(inst_id, td, bar, suspended_keys):
                continue

            raw_close = to_finite_float(bar.get("raw_close"))
            raw_pre_close = to_finite_float(bar.get("raw_pre_close"))
            tr_open = to_finite_float(bar.get("tr_open"))
            tr_high = to_finite_float(bar.get("tr_high"))
            tr_low = to_finite_float(bar.get("tr_low"))
            tr_close = to_finite_float(bar.get("tr_close"))
            adj_factor = to_finite_float(bar.get("adj_factor"))
            vol_shares = to_finite_float(bar.get("volume_shares"))
            turnover_cny = to_finite_float(bar.get("turnover_cny"))

            assert (
                raw_close is not None
                and raw_close > 0.0
                and tr_open is not None
                and tr_high is not None
                and tr_low is not None
                and tr_close is not None
                and tr_close > 0.0
                and adj_factor is not None
                and adj_factor > 0.0
                and vol_shares is not None
                and vol_shares > 0.0
            )
            field_arrays["open"][pos] = np.float32(tr_open)
            field_arrays["high"][pos] = np.float32(tr_high)
            field_arrays["low"][pos] = np.float32(tr_low)
            field_arrays["close"][pos] = np.float32(tr_close)
            field_arrays["factor"][pos] = np.float32(adj_factor)
            field_arrays["volume"][pos] = np.float32(vol_shares / adj_factor)

            if turnover_cny is not None and turnover_cny >= 0.0:
                field_arrays["vwap"][pos] = np.float32((turnover_cny / vol_shares) * adj_factor)

            if raw_pre_close is not None and raw_pre_close > 0.0:
                field_arrays["change"][pos] = np.float32(raw_close / raw_pre_close - 1.0)
            elif prev_valid_tr_close is not None and prev_valid_tr_close > 0.0:
                field_arrays["change"][pos] = np.float32(tr_close / prev_valid_tr_close - 1.0)
            prev_valid_tr_close = tr_close

            limits = limit_lookup.get((inst_id, td))
            if limits is not None:
                if limits.up_limit is not None and limits.up_limit > 0.0:
                    field_arrays["up_limit"][pos] = np.float32(limits.up_limit * adj_factor)
                if limits.down_limit is not None and limits.down_limit > 0.0:
                    field_arrays["down_limit"][pos] = np.float32(limits.down_limit * adj_factor)

            metrics = basic_lookup.get((inst_id, td))
            if metrics is not None:
                if metrics.turnover_rate is not None:
                    field_arrays["turn"][pos] = np.float32(metrics.turnover_rate)
                if metrics.circ_mv_cny is not None:
                    field_arrays["circ_mv"][pos] = np.float32(metrics.circ_mv_cny)
                if metrics.total_mv_cny is not None:
                    field_arrays["total_mv"][pos] = np.float32(metrics.total_mv_cny)
                if metrics.pe_ttm is not None:
                    field_arrays["pe_ttm"][pos] = np.float32(metrics.pe_ttm)
                if metrics.pb is not None:
                    field_arrays["pb"][pos] = np.float32(metrics.pb)

        inst_feat_dir = _ensure_exact_lowercase_dir(features_root, lower_dir)
        for fld in QLIB_FIELDS:
            _write_qlib_bin(inst_feat_dir / f"{fld}.day.bin", start_idx, field_arrays[fld])
            feature_files_written += 1

        all_entries.append((upper_sym, cal_dates[start_idx], cal_dates[end_idx]))

    # 1b. Write benchmark index feature .day.bin files (6 fields: OHLC, factor=1.0, change)
    benchmark_entries: list[tuple[str, date, date]] = []
    for index_id in ordered_index_ids:
        upper_idx, lower_idx = index_symbol_map[index_id]
        indexed_idx_rows = sorted(index_bars_by_id[index_id], key=lambda item: item[0])
        start_idx = indexed_idx_rows[0][0]
        end_idx = indexed_idx_rows[-1][0]
        span_len = end_idx - start_idx + 1

        idx_arrays: dict[str, np.ndarray] = {
            fld: np.full(span_len, np.nan, dtype="<f4") for fld in QLIB_BENCHMARK_FIELDS
        }
        prev_valid_close: float | None = None

        for cal_idx, bar in indexed_idx_rows:
            pos = cal_idx - start_idx
            o_val = to_finite_float(bar.get("open"))
            h_val = to_finite_float(bar.get("high"))
            l_val = to_finite_float(bar.get("low"))
            c_val = to_finite_float(bar.get("close"))
            assert (
                o_val is not None
                and h_val is not None
                and l_val is not None
                and c_val is not None
                and c_val > 0.0
            )
            idx_arrays["open"][pos] = np.float32(o_val)
            idx_arrays["high"][pos] = np.float32(h_val)
            idx_arrays["low"][pos] = np.float32(l_val)
            idx_arrays["close"][pos] = np.float32(c_val)
            idx_arrays["factor"][pos] = np.float32(1.0)
            if prev_valid_close is not None and prev_valid_close > 0.0:
                idx_arrays["change"][pos] = np.float32(c_val / prev_valid_close - 1.0)
            prev_valid_close = c_val

        bench_feat_dir = _ensure_exact_lowercase_dir(features_root, lower_idx)
        for fld in QLIB_BENCHMARK_FIELDS:
            _write_qlib_bin(bench_feat_dir / f"{fld}.day.bin", start_idx, idx_arrays[fld])
            feature_files_written += 1

        benchmark_entries.append((upper_idx, cal_dates[start_idx], cal_dates[end_idx]))

    # 2. Prune stale feature directories & extraneous files after new binaries are in place
    expected_bins_by_dir: dict[str, frozenset[str]] = {
        symbol_map[iid][1]: _EXPECTED_BIN_NAMES for iid in ordered_inst_ids
    }
    for index_id in ordered_index_ids:
        expected_bins_by_dir[index_symbol_map[index_id][1]] = _EXPECTED_BENCHMARK_BIN_NAMES
    _prune_stale_feature_entries(features_root, expected_bins_by_dir)

    # Actively remove any stale financial/ directory once daily writes succeeded whenever
    # financial export was skipped or produced no active instruments.
    if financial_result is None or financial_result.instrument_count == 0:
        _remove_stale_financial_dir(out_root)

    # 3. Atomically finalize calendars, instruments, and export_manifest.json LAST
    calendar_path = _atomic_write_text(
        "\n".join(d.isoformat() for d in cal_dates) + "\n",
        out_root / "calendars" / "day.txt",
    )

    all_lines = [f"{sym}\t{s.isoformat()}\t{e.isoformat()}" for sym, s, e in all_entries]
    all_instruments_path = _atomic_write_text(
        ("\n".join(all_lines) + "\n") if all_lines else "",
        out_root / "instruments" / "all.txt",
    )

    tradable_entries: list[tuple[str, date, date]] = []
    for inst_id in sorted(
        tradable_indices_by_inst, key=lambda iid: (symbol_map[iid][0], iid)
    ):
        upper_sym = symbol_map[inst_id][0]
        for span_start, span_end in _build_contiguous_spans(
            tradable_indices_by_inst[inst_id], cal_dates
        ):
            tradable_entries.append((upper_sym, span_start, span_end))

    tradable_lines = [
        f"{sym}\t{s.isoformat()}\t{e.isoformat()}" for sym, s, e in tradable_entries
    ]
    tradable_instruments_path = _atomic_write_text(
        ("\n".join(tradable_lines) + "\n") if tradable_lines else "",
        out_root / "instruments" / "cn_tradable.txt",
    )

    benchmark_lines = [
        f"{sym}\t{s.isoformat()}\t{e.isoformat()}" for sym, s, e in benchmark_entries
    ]
    benchmarks_instruments_path = _atomic_write_text(
        ("\n".join(benchmark_lines) + "\n") if benchmark_lines else "",
        out_root / "instruments" / "benchmarks.txt",
    )

    financial_exported = bool(
        financial_result is not None and financial_result.instrument_count > 0
    )
    manifest = QlibExportManifest(
        schema_version=QLIB_SCHEMA_VERSION,
        exported_at=exported_at,
        start_date=cal_dates[0],
        end_date=cal_dates[-1],
        calendar_days=len(cal_dates),
        instrument_count_all=len(all_entries),
        instrument_count_tradable=len(tradable_indices_by_inst),
        tradable_warmup_skipped_days=tradable_warmup_skipped_days,
        fields={k: dict(v) for k, v in QLIB_FIELD_DEFINITIONS.items()},
        benchmarks=[sym for sym, _, _ in benchmark_entries],
        benchmark_fields={k: dict(v) for k, v in QLIB_BENCHMARK_FIELD_DEFINITIONS.items()},
        source_data_dir=str(store.root),
        universe_policy=active_policy.model_dump(mode="json"),
        financial_exported=financial_exported,
        financial_ann_date_shift_sessions=ann_date_shift_sessions,
        financial_instrument_count=(
            financial_result.instrument_count if financial_result is not None else 0
        ),
        financial_series=(
            dict(financial_result.series_metadata)
            if financial_result is not None and financial_exported
            else {}
        ),
    )
    manifest_path = _atomic_write_text(
        manifest.model_dump_json(indent=2) + "\n",
        out_root / "export_manifest.json",
    )

    return QlibExportResult(
        output_dir=out_root,
        manifest=manifest,
        manifest_path=manifest_path,
        calendar_path=calendar_path,
        all_instruments_path=all_instruments_path,
        tradable_instruments_path=tradable_instruments_path,
        benchmarks_instruments_path=benchmarks_instruments_path,
        feature_files_written=feature_files_written,
        financial_dir=(
            financial_result.financial_dir
            if financial_result is not None and financial_exported
            else None
        ),
        financial_result=financial_result,
    )


__all__ = [
    "QLIB_BENCHMARK_FIELDS",
    "QLIB_BENCHMARK_FIELD_DEFINITIONS",
    "QLIB_FIELDS",
    "QLIB_FIELD_DEFINITIONS",
    "QLIB_SCHEMA_VERSION",
    "QlibExportManifest",
    "QlibExportResult",
    "export_qlib",
]
