"""Single-direction Qlib data directory exporter with zero pyqlib dependency (p1 §3.4, ADR-0002)."""

from __future__ import annotations

import logging
import os
import shutil
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, NamedTuple

import numpy as np
from pydantic import AwareDatetime, BaseModel, ConfigDict

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import to_qlib_symbol
from qw.core.run_log import SHANGHAI_TZ
from qw.data._pit_helpers import coerce_optional_date, to_finite_float, validate_date
from qw.data.adjust import compute_pit_adjusted_bars
from qw.data.store import DataStore
from qw.data.universe import UniversePolicy, build_universe

logger = logging.getLogger(__name__)

QLIB_SCHEMA_VERSION: Final[str] = "1.0"
_MAX_FLOAT32_EXACT_INT: Final[int] = 1 << 24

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
)
_EXPECTED_BIN_NAMES: Final[frozenset[str]] = frozenset(f"{fld}.day.bin" for fld in QLIB_FIELDS)

QLIB_FIELD_DEFINITIONS: Final[dict[str, dict[str, str]]] = {
    "open": {
        "unit": "CNY (backward-adjusted)",
        "formula": "raw_open * adj_factor (PIT <= end_date)",
    },
    "high": {
        "unit": "CNY (backward-adjusted)",
        "formula": "raw_high * adj_factor (PIT <= end_date)",
    },
    "low": {
        "unit": "CNY (backward-adjusted)",
        "formula": "raw_low * adj_factor (PIT <= end_date)",
    },
    "close": {
        "unit": "CNY (backward-adjusted)",
        "formula": "raw_close * adj_factor (PIT <= end_date)",
    },
    "volume": {
        "unit": "adjusted-equivalent shares",
        "formula": (
            "volume_shares / adj_factor "
            "(preserves close*volume and vwap*volume == turnover_cny)"
        ),
    },
    "factor": {
        "unit": "dimensionless multiplier",
        "formula": "adj_factor (satisfies close / factor == raw_close)",
    },
    "vwap": {
        "unit": "CNY (backward-adjusted)",
        "formula": "(turnover_cny / volume_shares) * adj_factor when volume_shares > 0 else NaN",
    },
    "turn": {
        "unit": "decimal fraction",
        "formula": "daily_basic.turnover_rate (NaN if absent)",
    },
    "circ_mv": {
        "unit": "CNY",
        "formula": "daily_basic.circ_mv_cny (NaN if absent)",
    },
}


class _DailyBasicMetrics(NamedTuple):
    turnover_rate: float | None
    circ_mv_cny: float | None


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
    source_data_dir: str
    universe_policy: dict[str, Any]


@dataclass(frozen=True)
class QlibExportResult:
    """Summary and artifact paths produced by ``export_qlib``."""

    output_dir: Path
    manifest: QlibExportManifest
    manifest_path: Path
    calendar_path: Path
    all_instruments_path: Path
    tradable_instruments_path: Path
    feature_files_written: int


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


def _validate_exported_bars(
    ordered_inst_ids: list[str],
    bars_by_inst: dict[str, list[tuple[int, dict[str, Any]]]],
    cal_dates: list[date],
) -> None:
    """Ensure every exported bar has finite positive adj_factor and raw OHLC (fail-loud)."""
    bad_samples: list[str] = []
    bad_count = 0

    for inst_id in ordered_inst_ids:
        for cal_idx, bar in sorted(bars_by_inst[inst_id], key=lambda item: item[0]):
            td = cal_dates[cal_idx]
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


def _prune_stale_feature_entries(
    features_root: Path,
    expected_lower_dirs: set[str],
) -> None:
    """Remove stale symbol directories and extraneous files under ``features/``."""
    if not features_root.is_dir():
        return
    for child in list(features_root.iterdir()):
        if child.is_dir() and child.name in expected_lower_dirs:
            for item in list(child.iterdir()):
                if item.is_dir():
                    shutil.rmtree(item)
                elif item.name not in _EXPECTED_BIN_NAMES:
                    item.unlink()
        elif child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()


def export_qlib(
    store: DataStore,
    output_dir: Path | str,
    *,
    start: date | None = None,
    end: date | None = None,
    universe_policy: UniversePolicy | None = None,
    calendar: TradingCalendar | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> QlibExportResult:
    """Export canonical PIT-adjusted A-share data to a standalone Qlib provider directory.

    Strictly zero ``pyqlib`` dependency: binary feature files are written directly as
    little-endian float32 (``<f4``) with element ``0`` holding the 0-based calendar start index.
    """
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
            )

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

    # Validate all bars upfront before touching disk (fail loudly on corrupt/missing adj_factor)
    _validate_exported_bars(ordered_inst_ids, bars_by_inst, cal_dates)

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

        for cal_idx, bar in indexed_rows:
            pos = cal_idx - start_idx
            td = cal_dates[cal_idx]

            tr_open = to_finite_float(bar.get("tr_open"))
            tr_high = to_finite_float(bar.get("tr_high"))
            tr_low = to_finite_float(bar.get("tr_low"))
            tr_close = to_finite_float(bar.get("tr_close"))
            adj_factor = to_finite_float(bar.get("adj_factor"))
            vol_shares = to_finite_float(bar.get("volume_shares"))
            turnover_cny = to_finite_float(bar.get("turnover_cny"))

            assert (
                tr_open is not None
                and tr_high is not None
                and tr_low is not None
                and tr_close is not None
                and adj_factor is not None
                and adj_factor > 0.0
            )
            field_arrays["open"][pos] = np.float32(tr_open)
            field_arrays["high"][pos] = np.float32(tr_high)
            field_arrays["low"][pos] = np.float32(tr_low)
            field_arrays["close"][pos] = np.float32(tr_close)
            field_arrays["factor"][pos] = np.float32(adj_factor)

            if vol_shares is not None and vol_shares >= 0.0:
                field_arrays["volume"][pos] = np.float32(vol_shares / adj_factor)
            if (
                vol_shares is not None
                and vol_shares > 0.0
                and turnover_cny is not None
                and turnover_cny >= 0.0
            ):
                field_arrays["vwap"][pos] = np.float32((turnover_cny / vol_shares) * adj_factor)

            metrics = basic_lookup.get((inst_id, td))
            if metrics is not None:
                if metrics.turnover_rate is not None:
                    field_arrays["turn"][pos] = np.float32(metrics.turnover_rate)
                if metrics.circ_mv_cny is not None:
                    field_arrays["circ_mv"][pos] = np.float32(metrics.circ_mv_cny)

        inst_feat_dir = _ensure_exact_lowercase_dir(features_root, lower_dir)
        for fld in QLIB_FIELDS:
            _write_qlib_bin(inst_feat_dir / f"{fld}.day.bin", start_idx, field_arrays[fld])
            feature_files_written += 1

        all_entries.append((upper_sym, cal_dates[start_idx], cal_dates[end_idx]))

    # 2. Prune stale feature directories & extraneous files after new binaries are in place
    expected_lower_dirs = {symbol_map[iid][1] for iid in ordered_inst_ids}
    _prune_stale_feature_entries(features_root, expected_lower_dirs)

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
        source_data_dir=str(store.root),
        universe_policy=active_policy.model_dump(mode="json"),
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
        feature_files_written=feature_files_written,
    )


__all__ = [
    "QLIB_FIELDS",
    "QLIB_FIELD_DEFINITIONS",
    "QLIB_SCHEMA_VERSION",
    "QlibExportManifest",
    "QlibExportResult",
    "export_qlib",
]
