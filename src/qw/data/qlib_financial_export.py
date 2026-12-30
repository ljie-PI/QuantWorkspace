"""Zero-pyqlib Qlib ``financial/`` PIT binary exporter (Phase 1.5 / T1.5.4, ADR-0006).

Directly writes Qlib native 20-byte little-endian PIT revision chains (``<IIdI``) and
4-byte quarterly slot indices (``<I``) using pure stdlib + NumPy, with conservative
trading-calendar disclosure shifting and a strict atomic-batch PIT state machine for
single-quarter (``*_sq_q``) and rolling 4-quarter TTM (``*_ttm_q``) derivations.
"""

from __future__ import annotations

import logging
import math
import os
import re
import shutil
import struct
import uuid
from bisect import bisect_right
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, Literal, NamedTuple, cast, get_args

import numpy as np
from pydantic import BaseModel, ConfigDict

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import FinancialMetricKind, to_qlib_symbol
from qw.core.run_log import SHANGHAI_TZ
from qw.data._canonical_io import store_workflow
from qw.data._pit_helpers import coerce_optional_date, is_null, to_finite_float, validate_date
from qw.data._stock_identity import require_identity_coverage, validate_modern_canonical
from qw.data.financial_pit_policy import validate_financial_update_flag_scalar
from qw.data.readiness import DataReadiness, ExportReadiness
from qw.data.store import DataStore

logger = logging.getLogger(__name__)

QLIB_PIT_DATA_FORMAT: Final[str] = "<IIdI"
QLIB_PIT_RECORD_SIZE: Final[int] = struct.calcsize(QLIB_PIT_DATA_FORMAT)
QLIB_PIT_INDEX_FORMAT: Final[str] = "<I"
QLIB_PIT_NA_INDEX: Final[int] = 0xFFFFFFFF

PER_SHARE_RAW_WARNING: Final[str] = (
    "Unadjusted raw per-share metric: MUST be paired with `$close / $factor` "
    "(NEVER divide directly by backward-adjusted `$close`)."
)

FinancialSeriesDerivation = Literal[
    "ytd",
    "single_quarter",
    "ttm",
    "point",
    "ratio",
    "per_share_raw",
]

_VALID_METRIC_KINDS: Final[frozenset[str]] = frozenset(get_args(FinancialMetricKind))
_SAFE_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_]*$")
_QUARTER_END_MONTH_DAY: Final[dict[int, tuple[int, int]]] = {
    1: (3, 31),
    2: (6, 30),
    3: (9, 30),
    4: (12, 31),
}


class FinancialSeriesMetadata(BaseModel):
    """Metadata describing one exported Qlib financial PIT series (e.g. ``revenue_ttm_q``)."""

    model_config = ConfigDict(extra="forbid")

    output_field: str
    source_field: str
    metric_kind: FinancialMetricKind
    derivation: FinancialSeriesDerivation
    formula: str
    warning: str | None = None


@dataclass(frozen=True)
class QlibFinancialExportResult:
    """Summary and artifact paths produced by ``export_qlib_financial``.

    ``series_count`` counts total ``(instrument_id, output_field)`` series written across
    all instruments (each series writes one ``.data`` and one ``.index`` file, so
    ``len(files_written) == series_count * 2``).
    """

    output_dir: Path
    financial_dir: Path
    as_of_date: date
    exported_at: datetime
    ann_date_shift_sessions: int
    instrument_count: int
    series_count: int
    record_count: int
    series_metadata: dict[str, FinancialSeriesMetadata]
    files_written: list[Path]


@dataclass(frozen=True)
class PreparedFinancialExport:
    """Pure in-memory validated/prepared Qlib financial export ready for disk writing."""

    as_of_date: date
    ann_date_shift_sessions: int
    instrument_count: int
    series_count: int
    record_count: int
    series_metadata: dict[str, FinancialSeriesMetadata]
    _active_inst_ids: tuple[str, ...] = field(repr=False)
    _symbol_map: dict[str, tuple[str, str]] = field(repr=False)
    _serialized_by_inst: dict[str, tuple[tuple[str, bytes, bytes, int], ...]] = field(
        repr=False
    )

    @property
    def has_exportable_records(self) -> bool:
        return self.instrument_count > 0 and self.series_count > 0

    def has_visible_instrument(self, instrument_id: str) -> bool:
        return instrument_id in self._serialized_by_inst


class _DedupCandidate(NamedTuple):
    update_flag: int
    ann_date: date
    value: float


class _PitRecord(NamedTuple):
    date_int: int
    period_int: int
    value: float


def _default_now() -> datetime:
    return datetime.now(SHANGHAI_TZ)


def _resolve_exported_at(now_fn: Callable[[], datetime] | None) -> datetime:
    clock = now_fn or _default_now
    raw_now = clock()
    if (
        not isinstance(raw_now, datetime)
        or raw_now.tzinfo is None
        or raw_now.utcoffset() is None
    ):
        raise QuantError(
            code=CFG_INVALID,
            message="now_fn must return a timezone-aware datetime",
            details={"exported_at": repr(raw_now)},
        )
    return raw_now.astimezone(SHANGHAI_TZ)


def validate_ann_date_shift_sessions(value: object) -> int:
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


def _coerce_strict_int(value: Any) -> int | None:
    if is_null(value):
        return None
    if isinstance(value, (bool, np.bool_)):
        return None
    if isinstance(value, (int, np.integer)):
        return int(value)
    return None


def _date_to_int(d: date) -> int:
    return d.year * 10000 + d.month * 100 + d.day


def _normalize_zero(val: float) -> float:
    return 0.0 if val == 0.0 else val


def _load_open_dates(
    store: DataStore,
    calendar: TradingCalendar | None,
) -> list[date]:
    if calendar is not None:
        open_dates = calendar.range(date.min, date.max)
    else:
        cal_df = store.read_canonical("trade_cal")
        unique_open: set[date] = set()
        if not cal_df.empty:
            for rec in cal_df.to_dict(orient="records"):
                raw_open = rec.get("is_open")
                if is_null(raw_open) or not bool(raw_open):
                    continue
                td = coerce_optional_date(rec.get("trade_date"))
                if td is not None:
                    unique_open.add(td)
        open_dates = sorted(unique_open)

    if not open_dates:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                "cannot apply positive ann_date_shift_sessions without open trading dates "
                "in trade_cal"
            ),
            details={"trade_cal_path": str(store.canonical_path("trade_cal"))},
        )
    return open_dates


def _shift_ann_date(
    ann_date: date,
    *,
    open_dates: list[date],
    shift_sessions: int,
) -> date | None:
    """Map disclosure ``ann_date`` to conservative ``effective_date``.

    Returns ``None`` when the shifted session falls past the end of ``open_dates``.
    """
    if shift_sessions == 0:
        return ann_date
    if ann_date < open_dates[0]:
        return ann_date
    first_after_idx = bisect_right(open_dates, ann_date)
    target_idx = first_after_idx + (shift_sessions - 1)
    if target_idx >= len(open_dates):
        return None
    return open_dates[target_idx]


def _validate_report_period(
    report_period: int | None,
    report_period_end: date | None,
    *,
    instrument_id: str,
    field: str,
) -> int:
    if report_period is None or report_period_end is None:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"financial_pit row for {instrument_id}/{field} has missing "
                f"report_period or report_period_end"
            ),
            details={
                "instrument_id": instrument_id,
                "field": field,
                "report_period": report_period,
                "report_period_end": repr(report_period_end),
            },
        )
    year, quarter = divmod(report_period, 100)
    expected_md = _QUARTER_END_MONTH_DAY.get(quarter)
    if expected_md is None or year < 1900 or year > 9999:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"financial_pit row for {instrument_id}/{field} has invalid "
                f"report_period={report_period!r} (expected YYYY0Q with Q in 1..4)"
            ),
            details={
                "instrument_id": instrument_id,
                "field": field,
                "report_period": report_period,
            },
        )
    expected_end = date(year, expected_md[0], expected_md[1])
    if report_period_end != expected_end:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"financial_pit row for {instrument_id}/{field} has mismatched "
                f"report_period={report_period} vs "
                f"report_period_end={report_period_end.isoformat()}"
            ),
            details={
                "instrument_id": instrument_id,
                "field": field,
                "report_period": report_period,
                "report_period_end": report_period_end.isoformat(),
                "expected_report_period_end": expected_end.isoformat(),
            },
        )
    return report_period


def _build_series_metadata(
    *,
    output_field: str,
    source_field: str,
    metric_kind: FinancialMetricKind,
    derivation: FinancialSeriesDerivation,
) -> FinancialSeriesMetadata:
    if derivation == "ytd":
        formula = f"financial_pit.{source_field} (cumulative YTD flow as disclosed)"
        warning = None
    elif derivation == "single_quarter":
        formula = (
            f"Q1: ytd({source_field}, Y, 1); "
            f"Q2..Q4: ytd({source_field}, Y, q) - ytd({source_field}, Y, q-1) "
            f"(strictly skipped if prior same-year quarter not visible)"
        )
        warning = None
    elif derivation == "ttm":
        formula = (
            f"Q4: ytd({source_field}, Y, 4); "
            f"Q1..Q3: ytd({source_field}, Y, q) + ytd({source_field}, Y-1, 4) "
            f"- ytd({source_field}, Y-1, q) "
            f"(strictly skipped if any required prior quarter not visible)"
        )
        warning = None
    elif derivation == "point":
        formula = f"financial_pit.{source_field} (period-end stock/point balance)"
        warning = None
    elif derivation == "ratio":
        formula = f"financial_pit.{source_field} (dimensionless decimal ratio)"
        warning = None
    else:
        formula = f"financial_pit.{source_field} (unadjusted raw per-share figure)"
        warning = PER_SHARE_RAW_WARNING

    return FinancialSeriesMetadata(
        output_field=output_field,
        source_field=source_field,
        metric_kind=metric_kind,
        derivation=derivation,
        formula=formula,
        warning=warning,
    )


def _derive_flow_ytd_series(
    field: str,
    deduped_updates: list[tuple[date, int, float]],
    *,
    instrument_id: str,
) -> list[tuple[str, FinancialSeriesDerivation, list[_PitRecord]]]:
    """Run the strict atomic-batch PIT state machine for one ``(instrument, flow_ytd field)``."""
    updates_by_date: dict[date, list[tuple[int, float]]] = {}
    for eff_date, rp, val in deduped_updates:
        updates_by_date.setdefault(eff_date, []).append((rp, val))

    visible_ytd: dict[int, float] = {}
    last_emitted_sq: dict[int, float] = {}
    last_emitted_ttm: dict[int, float] = {}

    ytd_records: list[_PitRecord] = []
    sq_records: list[_PitRecord] = []
    ttm_records: list[_PitRecord] = []

    for eff_date in sorted(updates_by_date):
        date_int = _date_to_int(eff_date)
        batch = sorted(updates_by_date[eff_date], key=lambda item: item[0])

        # Step 1: Atomic apply all raw updates for this effective_date batch
        affected_sq: set[int] = set()
        affected_ttm: set[int] = set()

        for rp, val in batch:
            norm_val = _normalize_zero(val)
            visible_ytd[rp] = norm_val
            ytd_records.append(_PitRecord(date_int=date_int, period_int=rp, value=norm_val))

            year, q = divmod(rp, 100)
            affected_sq.add(rp)
            if q < 4:
                affected_sq.add(year * 100 + (q + 1))

            if q == 4:
                affected_ttm.add(rp)
                next_year_base = (year + 1) * 100
                affected_ttm.add(next_year_base + 1)
                affected_ttm.add(next_year_base + 2)
                affected_ttm.add(next_year_base + 3)
            else:
                affected_ttm.add(rp)
                affected_ttm.add((year + 1) * 100 + q)

        # Step 2 & 3: Unified recompute & unique emission per (effective_date, report_period)
        for rp in sorted(affected_sq):
            year, q = divmod(rp, 100)
            sq_val: float | None = None
            if q == 1:
                if rp in visible_ytd:
                    sq_val = visible_ytd[rp]
            else:
                prev_rp = year * 100 + (q - 1)
                if rp in visible_ytd and prev_rp in visible_ytd:
                    sq_val = visible_ytd[rp] - visible_ytd[prev_rp]

            if sq_val is None:
                continue
            if not math.isfinite(sq_val):
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"non-finite single-quarter derivation for {instrument_id}/{field} "
                        f"period={rp} on {eff_date.isoformat()}"
                    ),
                    details={
                        "instrument_id": instrument_id,
                        "field": field,
                        "report_period": rp,
                        "effective_date": eff_date.isoformat(),
                    },
                )
            sq_val = _normalize_zero(sq_val)
            if rp not in last_emitted_sq or sq_val != last_emitted_sq[rp]:
                sq_records.append(_PitRecord(date_int=date_int, period_int=rp, value=sq_val))
                last_emitted_sq[rp] = sq_val

        for rp in sorted(affected_ttm):
            year, q = divmod(rp, 100)
            ttm_val: float | None = None
            if q == 4:
                if rp in visible_ytd:
                    ttm_val = visible_ytd[rp]
            else:
                prev_y_q4 = (year - 1) * 100 + 4
                prev_y_q = (year - 1) * 100 + q
                if rp in visible_ytd and prev_y_q4 in visible_ytd and prev_y_q in visible_ytd:
                    ttm_val = visible_ytd[rp] + visible_ytd[prev_y_q4] - visible_ytd[prev_y_q]

            if ttm_val is None:
                continue
            if not math.isfinite(ttm_val):
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"non-finite TTM derivation for {instrument_id}/{field} "
                        f"period={rp} on {eff_date.isoformat()}"
                    ),
                    details={
                        "instrument_id": instrument_id,
                        "field": field,
                        "report_period": rp,
                        "effective_date": eff_date.isoformat(),
                    },
                )
            ttm_val = _normalize_zero(ttm_val)
            if rp not in last_emitted_ttm or ttm_val != last_emitted_ttm[rp]:
                ttm_records.append(_PitRecord(date_int=date_int, period_int=rp, value=ttm_val))
                last_emitted_ttm[rp] = ttm_val

    outputs: list[tuple[str, FinancialSeriesDerivation, list[_PitRecord]]] = []
    if ytd_records:
        outputs.append((f"{field}_ytd_q", "ytd", ytd_records))
    if sq_records:
        outputs.append((f"{field}_sq_q", "single_quarter", sq_records))
    if ttm_records:
        outputs.append((f"{field}_ttm_q", "ttm", ttm_records))
    return outputs


def _serialize_pit_series(records: list[_PitRecord]) -> tuple[bytes, bytes]:
    """Serialize strictly ascending ``(date_int, period_int)`` records to ``(.data, .index)``."""
    count = len(records)
    assert count > 0

    max_offset = (count - 1) * QLIB_PIT_RECORD_SIZE
    if max_offset >= QLIB_PIT_NA_INDEX:
        raise QuantError(
            code=CFG_INVALID,
            message=f"PIT series byte offset {max_offset} overflows uint32 index limit",
            details={"record_count": count, "max_offset": max_offset},
        )

    next_offsets: list[int] = [QLIB_PIT_NA_INDEX] * count
    last_idx_by_period: dict[int, int] = {}
    first_offset_by_period: dict[int, int] = {}

    first_year = records[0].period_int // 100
    last_year = first_year

    for idx, rec in enumerate(records):
        byte_offset = idx * QLIB_PIT_RECORD_SIZE
        period = rec.period_int
        yr = period // 100
        if yr < first_year:
            first_year = yr
        if yr > last_year:
            last_year = yr

        prev_idx = last_idx_by_period.get(period)
        if prev_idx is not None:
            next_offsets[prev_idx] = byte_offset
        else:
            first_offset_by_period[period] = byte_offset
        last_idx_by_period[period] = idx

    data_buf = bytearray(count * QLIB_PIT_RECORD_SIZE)
    for idx, rec in enumerate(records):
        struct.pack_into(
            QLIB_PIT_DATA_FORMAT,
            data_buf,
            idx * QLIB_PIT_RECORD_SIZE,
            rec.date_int,
            rec.period_int,
            rec.value,
            next_offsets[idx],
        )

    num_slots = (last_year - first_year + 1) * 4
    index_arr = np.full(1 + num_slots, QLIB_PIT_NA_INDEX, dtype="<u4")
    index_arr[0] = np.uint32(first_year)
    for period, first_offset in first_offset_by_period.items():
        yr, q = divmod(period, 100)
        slot_idx = (yr - first_year) * 4 + (q - 1)
        index_arr[1 + slot_idx] = np.uint32(first_offset)

    return bytes(data_buf), index_arr.tobytes()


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


def _ensure_exact_lowercase_dir(financial_root: Path, lower_dir: str) -> Path:
    """Create ``financial_root / lower_dir`` and normalize legacy casing on Windows NTFS."""
    if financial_root.exists() and not financial_root.is_dir():
        financial_root.unlink()
    financial_root.mkdir(parents=True, exist_ok=True)
    target = financial_root / lower_dir
    for entry in financial_root.iterdir():
        if entry.name.lower() == lower_dir and entry.name != lower_dir:
            if entry.is_dir():
                tmp_dir = financial_root / f".tmp-rename-{lower_dir}-{uuid.uuid4().hex[:8]}"
                entry.rename(tmp_dir)
                tmp_dir.rename(target)
            else:
                entry.unlink()
            break
    target.mkdir(parents=True, exist_ok=True)
    return target


def _prune_stale_financial_entries(
    financial_root: Path,
    expected_files_by_dir: dict[str, frozenset[str]],
) -> None:
    """Remove stale symbol subdirectories and extraneous files under ``financial/``."""
    if not financial_root.is_dir():
        return
    for child in list(financial_root.iterdir()):
        expected_files = expected_files_by_dir.get(child.name) if child.is_dir() else None
        if child.is_dir() and expected_files is not None:
            for item in list(child.iterdir()):
                if item.is_dir():
                    shutil.rmtree(item)
                elif item.name not in expected_files:
                    item.unlink()
        elif child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()


def remove_financial_dir(financial_dir: Path | str) -> None:
    """Remove a Qlib ``financial/`` directory (or stray file) if present."""
    financial_root = Path(financial_dir)
    if not financial_root.exists():
        return
    if financial_root.is_dir():
        shutil.rmtree(financial_root)
    else:
        financial_root.unlink()


def prepare_qlib_financial_export(
    store: DataStore,
    *,
    as_of_date: date,
    ann_date_shift_sessions: int = 1,
    calendar: TradingCalendar | None = None,
) -> PreparedFinancialExport:
    """Low-level in-memory preparation seam for Qlib financial PIT exports (zero disk mutation).

    This function does NOT run the financial Layer 1 QA gate; callers wanting the QA-safe
    public export entry should use ``export_qlib_financial`` instead.

    Reads ALL historical ``financial_pit`` rows with ``report_period_end <= as_of_date``
    (never truncated by any start date), validates and shifts each disclosure ``ann_date``
    conservatively along the trading calendar to ``effective_date``, excludes rows with
    ``effective_date > as_of_date`` or past calendar end, runs the strict atomic-batch PIT
    state machine for ``flow_ytd`` single-quarter/TTM series, and pre-serializes binaries.
    """
    validate_date(as_of_date, label="as_of_date")
    shift_sessions = validate_ann_date_shift_sessions(ann_date_shift_sessions)

    open_dates: list[date] = (
        _load_open_dates(store, calendar) if shift_sessions > 0 else []
    )

    # Full-history PIT load with physical-schema-first preflight on participating files
    # (retains NULL report_period_end / NULL ann_date rows for legacy corrupt-row diagnostics).
    fin_df = store.read_financial_export_candidates(as_of_date)
    validate_modern_canonical(store.root, "financial_pit", fin_df)

    # Validate PIT-visible rows and deduplicate per (instrument_id, field, report_period, eff_date)
    deduped: dict[tuple[str, str, int, date], _DedupCandidate] = {}
    metric_kind_by_field: dict[str, FinancialMetricKind] = {}
    symbol_map: dict[str, tuple[str, str]] = {}

    if not fin_df.empty:
        for rec in fin_df.to_dict(orient="records"):
            ann_date = coerce_optional_date(rec.get("ann_date"))
            if ann_date is None:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message="financial_pit row has missing ann_date",
                    details={
                        "instrument_id": repr(rec.get("instrument_id")),
                        "field": repr(rec.get("field")),
                        "report_period": repr(rec.get("report_period")),
                    },
                )

            # Strict PIT cutoff BEFORE validating future announcements
            if ann_date > as_of_date:
                continue

            # Pre-shift guard: announced rows with report_period_end <= as_of_date (or NULL)
            # must reject missing/invalid report_period_end or report_period BEFORE disclosure
            # shift pushes them past as_of_date.
            rpe = coerce_optional_date(rec.get("report_period_end"))
            rp: int | None = None
            if rpe is None or rpe <= as_of_date:
                raw_inst_label = (
                    ""
                    if is_null(rec.get("instrument_id"))
                    else str(rec.get("instrument_id")).strip()
                )
                raw_field_label = (
                    "" if is_null(rec.get("field")) else str(rec.get("field")).strip()
                )
                rp = _validate_report_period(
                    _coerce_strict_int(rec.get("report_period")),
                    rpe,
                    instrument_id=raw_inst_label,
                    field=raw_field_label,
                )

            effective_date = _shift_ann_date(
                ann_date,
                open_dates=open_dates,
                shift_sessions=shift_sessions,
            )
            if effective_date is None or effective_date > as_of_date:
                continue

            raw_inst = rec.get("instrument_id")
            if is_null(raw_inst) or not str(raw_inst).strip():
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message="financial_pit row has missing instrument_id",
                    details={"field": repr(rec.get("field")), "ann_date": ann_date.isoformat()},
                )
            inst_id = str(raw_inst).strip()
            if inst_id not in symbol_map:
                try:
                    symbol_map[inst_id] = to_qlib_symbol(inst_id)
                except ValueError as exc:
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=f"invalid instrument_id in financial_pit: {inst_id!r}",
                        details={"instrument_id": inst_id, "error": str(exc)},
                    ) from exc

            raw_field = rec.get("field")
            if is_null(raw_field) or not str(raw_field).strip():
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=f"financial_pit row for {inst_id} has empty field name",
                    details={"instrument_id": inst_id, "ann_date": ann_date.isoformat()},
                )
            field_name = str(raw_field).strip()
            if not _SAFE_FIELD_RE.match(field_name):
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"unsafe financial_pit field name: {field_name!r}",
                    details={"instrument_id": inst_id, "field": field_name},
                )

            if rp is None:
                rp = _validate_report_period(
                    _coerce_strict_int(rec.get("report_period")),
                    rpe,
                    instrument_id=inst_id,
                    field=field_name,
                )
            assert rpe is not None
            if ann_date < rpe:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"financial_pit row for {inst_id}/{field_name} period={rp} has "
                        f"ann_date={ann_date.isoformat()} < report_period_end={rpe.isoformat()}"
                    ),
                    details={
                        "instrument_id": inst_id,
                        "field": field_name,
                        "report_period": rp,
                        "ann_date": ann_date.isoformat(),
                        "report_period_end": rpe.isoformat(),
                    },
                )

            raw_kind = rec.get("metric_kind")
            kind_str = "" if is_null(raw_kind) else str(raw_kind).strip()
            if kind_str not in _VALID_METRIC_KINDS:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"financial_pit row for {inst_id}/{field_name} has unknown "
                        f"metric_kind={kind_str!r}"
                    ),
                    details={
                        "instrument_id": inst_id,
                        "field": field_name,
                        "metric_kind": kind_str,
                        "valid_metric_kinds": sorted(_VALID_METRIC_KINDS),
                    },
                )
            metric_kind = cast(FinancialMetricKind, kind_str)

            if metric_kind == "per_share_raw" and not field_name.endswith("_raw"):
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"per_share_raw field {field_name!r} must end with '_raw' suffix "
                        f"(to prevent accidental division by backward-adjusted $close)"
                    ),
                    details={
                        "instrument_id": inst_id,
                        "field": field_name,
                        "metric_kind": metric_kind,
                    },
                )

            prev_kind = metric_kind_by_field.get(field_name)
            if prev_kind is not None and prev_kind != metric_kind:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"conflicting metric_kind for field {field_name!r}: "
                        f"{prev_kind!r} vs {metric_kind!r}"
                    ),
                    details={
                        "field": field_name,
                        "existing_metric_kind": prev_kind,
                        "incoming_metric_kind": metric_kind,
                    },
                )
            metric_kind_by_field[field_name] = metric_kind

            val = to_finite_float(rec.get("value"))
            if val is None:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"financial_pit row for {inst_id}/{field_name} period={rp} has "
                        f"non-finite value={rec.get('value')!r}"
                    ),
                    details={
                        "instrument_id": inst_id,
                        "field": field_name,
                        "report_period": rp,
                        "value": repr(rec.get("value")),
                    },
                )

            update_flag = validate_financial_update_flag_scalar(
                rec.get("update_flag"),
                error_code=DATA_QUALITY_BLOCKER,
                context={
                    "instrument_id": inst_id,
                    "field": field_name,
                    "report_period": rp,
                },
            )

            dedup_key = (inst_id, field_name, rp, effective_date)
            candidate = _DedupCandidate(
                update_flag=update_flag,
                ann_date=ann_date,
                value=val,
            )
            prev_cand = deduped.get(dedup_key)
            if prev_cand is None or (candidate.update_flag, candidate.ann_date) >= (
                prev_cand.update_flag,
                prev_cand.ann_date,
            ):
                deduped[dedup_key] = candidate

    # Group deduplicated updates by (instrument_id, field)
    updates_by_inst_field: dict[tuple[str, str], list[tuple[date, int, float]]] = {}
    for (inst_id, field_name, rp, eff_date), cand in deduped.items():
        updates_by_inst_field.setdefault((inst_id, field_name), []).append(
            (eff_date, rp, cand.value)
        )

    # Run PIT state machine / direct series assembly completely in memory before disk I/O
    series_by_inst: dict[str, dict[str, list[_PitRecord]]] = {}
    series_metadata: dict[str, FinancialSeriesMetadata] = {}
    output_field_by_lower: dict[str, str] = {}

    for (inst_id, field_name) in sorted(updates_by_inst_field):
        metric_kind = metric_kind_by_field[field_name]
        updates = updates_by_inst_field[(inst_id, field_name)]

        produced: list[tuple[str, FinancialSeriesDerivation, list[_PitRecord]]]
        if metric_kind == "flow_ytd":
            produced = _derive_flow_ytd_series(
                field_name,
                updates,
                instrument_id=inst_id,
            )
        else:
            derivation: FinancialSeriesDerivation = (
                "point"
                if metric_kind == "stock_point"
                else ("ratio" if metric_kind == "ratio" else "per_share_raw")
            )
            direct_records = [
                _PitRecord(
                    date_int=_date_to_int(eff_date),
                    period_int=rp,
                    value=_normalize_zero(val),
                )
                for eff_date, rp, val in sorted(updates, key=lambda item: (item[0], item[1]))
            ]
            produced = [(f"{field_name}_q", derivation, direct_records)] if direct_records else []

        inst_bucket = series_by_inst.setdefault(inst_id, {})
        for output_field, deriv, recs in produced:
            meta = _build_series_metadata(
                output_field=output_field,
                source_field=field_name,
                metric_kind=metric_kind,
                derivation=deriv,
            )
            lower_output = output_field.lower()
            prev_cased = output_field_by_lower.get(lower_output)
            if prev_cased is not None and prev_cased != output_field:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"case-insensitive output financial series collision: "
                        f"{prev_cased!r} vs {output_field!r}"
                    ),
                    details={
                        "existing_output_field": prev_cased,
                        "incoming_output_field": output_field,
                    },
                )
            output_field_by_lower[lower_output] = output_field

            existing_meta = series_metadata.get(output_field)
            if existing_meta is not None and (
                existing_meta.source_field != meta.source_field
                or existing_meta.metric_kind != meta.metric_kind
                or existing_meta.derivation != meta.derivation
            ):
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"output financial series name collision on {output_field!r}: "
                        f"{existing_meta.source_field} ({existing_meta.derivation}) vs "
                        f"{meta.source_field} ({meta.derivation})"
                    ),
                    details={
                        "output_field": output_field,
                        "existing_source_field": existing_meta.source_field,
                        "incoming_source_field": meta.source_field,
                    },
                )
            if output_field in inst_bucket:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"duplicate output financial series {output_field!r} for {inst_id}"
                    ),
                    details={"instrument_id": inst_id, "output_field": output_field},
                )
            series_metadata[output_field] = meta
            inst_bucket[output_field] = recs

    # Drop any instrument with zero emitted series
    active_inst_ids = sorted(
        (iid for iid, bucket in series_by_inst.items() if bucket),
        key=lambda iid: (symbol_map[iid][0], iid),
    )

    if not active_inst_ids:
        return PreparedFinancialExport(
            as_of_date=as_of_date,
            ann_date_shift_sessions=shift_sessions,
            instrument_count=0,
            series_count=0,
            record_count=0,
            series_metadata={},
            _active_inst_ids=(),
            _symbol_map={},
            _serialized_by_inst={},
        )

    # Pre-serialize all payloads completely in memory so any overflow fails before disk I/O
    serialized_by_inst: dict[str, tuple[tuple[str, bytes, bytes, int], ...]] = {}
    total_series = 0
    total_records = 0
    for inst_id in active_inst_ids:
        entries: list[tuple[str, bytes, bytes, int]] = []
        for output_field in sorted(series_by_inst[inst_id]):
            recs = series_by_inst[inst_id][output_field]
            data_bytes, index_bytes = _serialize_pit_series(recs)
            entries.append((output_field, data_bytes, index_bytes, len(recs)))
            total_series += 1
            total_records += len(recs)
        serialized_by_inst[inst_id] = tuple(entries)

    ordered_metadata = {k: series_metadata[k] for k in sorted(series_metadata)}
    return PreparedFinancialExport(
        as_of_date=as_of_date,
        ann_date_shift_sessions=shift_sessions,
        instrument_count=len(active_inst_ids),
        series_count=total_series,
        record_count=total_records,
        series_metadata=ordered_metadata,
        _active_inst_ids=tuple(active_inst_ids),
        _symbol_map=dict(symbol_map),
        _serialized_by_inst=serialized_by_inst,
    )


def write_qlib_financial_export(
    prepared: PreparedFinancialExport,
    output_dir: Path | str,
    *,
    exported_at: datetime | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> QlibFinancialExportResult:
    """Low-level atomic writing seam for Qlib ``financial/`` binaries.

    This function does NOT run the financial Layer 1 QA gate; callers wanting the QA-safe
    public export entry should use ``export_qlib_financial`` instead.
    """
    timestamp = (
        exported_at if exported_at is not None else _resolve_exported_at(now_fn)
    )
    out_root = Path(output_dir)
    financial_root = out_root / "financial"

    if not prepared.has_exportable_records:
        remove_financial_dir(financial_root)
        return QlibFinancialExportResult(
            output_dir=out_root,
            financial_dir=financial_root,
            as_of_date=prepared.as_of_date,
            exported_at=timestamp,
            ann_date_shift_sessions=prepared.ann_date_shift_sessions,
            instrument_count=0,
            series_count=0,
            record_count=0,
            series_metadata={},
            files_written=[],
        )

    files_written: list[Path] = []
    expected_files_by_dir: dict[str, frozenset[str]] = {}

    for inst_id in prepared._active_inst_ids:
        _, lower_dir = prepared._symbol_map[inst_id]
        sym_dir = _ensure_exact_lowercase_dir(financial_root, lower_dir)
        expected_names: set[str] = set()

        for output_field, data_bytes, index_bytes, _rec_len in prepared._serialized_by_inst[
            inst_id
        ]:
            data_name = f"{output_field}.data"
            index_name = f"{output_field}.index"
            data_path = _atomic_write_bytes(data_bytes, sym_dir / data_name)
            index_path = _atomic_write_bytes(index_bytes, sym_dir / index_name)
            files_written.append(data_path)
            files_written.append(index_path)
            expected_names.add(data_name)
            expected_names.add(index_name)

        expected_files_by_dir[lower_dir] = frozenset(expected_names)

    # Prune stale symbol directories & extraneous files after all new binaries succeed
    _prune_stale_financial_entries(financial_root, expected_files_by_dir)

    return QlibFinancialExportResult(
        output_dir=out_root,
        financial_dir=financial_root,
        as_of_date=prepared.as_of_date,
        exported_at=timestamp,
        ann_date_shift_sessions=prepared.ann_date_shift_sessions,
        instrument_count=prepared.instrument_count,
        series_count=prepared.series_count,
        record_count=prepared.record_count,
        series_metadata=dict(prepared.series_metadata),
        files_written=files_written,
    )


def export_qlib_financial(
    store: DataStore,
    output_dir: Path | str,
    *,
    as_of_date: date,
    ann_date_shift_sessions: int = 1,
    calendar: TradingCalendar | None = None,
    now_fn: Callable[[], datetime] | None = None,
    require_qa_passed: bool = True,
) -> QlibFinancialExportResult:
    """Export canonical ``financial_pit`` records to Qlib native ``financial/`` binaries.

    Strictly zero ``pyqlib`` dependency. Inputs are validated, the export is prepared in
    memory, the shared ``scope='financial_pit'`` Layer 1 QA gate is enforced when there are
    actual exportable records (identical contract to ``export_qlib``), and only then are
    binaries written atomically. Empty/non-exportable data skips the gate and cleans any
    stale ``financial/`` directory. Gate failures leave pre-existing output untouched.

    Reads ALL historical ``financial_pit`` rows with ``report_period_end <= as_of_date``
    (never truncated by any start date), shifts each disclosure ``ann_date`` conservatively
    along the trading calendar to ``effective_date``, excludes any row with
    ``effective_date > as_of_date`` or past calendar end, and runs the strict atomic-batch
    PIT state machine for ``flow_ytd`` single-quarter and TTM series.
    """
    validate_date(as_of_date, label="as_of_date")
    validate_ann_date_shift_sessions(ann_date_shift_sessions)
    exported_at = _resolve_exported_at(now_fn)
    with store_workflow(store.root):
        require_identity_coverage(store.root, as_of_date)
        prepared = prepare_qlib_financial_export(
            store,
            as_of_date=as_of_date,
            ann_date_shift_sessions=ann_date_shift_sessions,
            calendar=calendar,
        )
        if prepared.has_exportable_records:
            DataReadiness(store, now_fn=now_fn, logger=logger).require_export(
                ExportReadiness(
                    financial_as_of=prepared.as_of_date,
                    require_qa_passed=require_qa_passed,
                )
            )
        return write_qlib_financial_export(
            prepared,
            output_dir,
            exported_at=exported_at,
        )


__all__ = [
    "FinancialSeriesDerivation",
    "FinancialSeriesMetadata",
    "PER_SHARE_RAW_WARNING",
    "PreparedFinancialExport",
    "QLIB_PIT_DATA_FORMAT",
    "QLIB_PIT_INDEX_FORMAT",
    "QLIB_PIT_NA_INDEX",
    "QLIB_PIT_RECORD_SIZE",
    "QlibFinancialExportResult",
    "export_qlib_financial",
    "prepare_qlib_financial_export",
    "remove_financial_dir",
    "validate_ann_date_shift_sessions",
    "write_qlib_financial_export",
]
