"""Offline TDD tests for zero-pyqlib Qlib financial/ PIT exporter (T1.5.4, Issue #65)."""

from __future__ import annotations

import logging
import math
import struct
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from conftest import seed_layer1_qa_records

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import QualityLogRecord, QualityScope, QualityStatus
from qw.data.qlib_financial_export import (
    QLIB_PIT_DATA_FORMAT,
    QLIB_PIT_INDEX_FORMAT,
    QLIB_PIT_NA_INDEX,
    QLIB_PIT_RECORD_SIZE,
    FinancialSeriesMetadata,
    QlibFinancialExportResult,
    export_qlib_financial,
)
from qw.data.store import DataStore

TZ_SH = timezone(timedelta(hours=8))
_FIXED_NOW = datetime(2025, 1, 15, 16, 0, 0, tzinfo=TZ_SH)


# ---------------------------------------------------------------------------
# Independent pure-stdlib Qlib PIT binary parser & query simulator
# ---------------------------------------------------------------------------


def _read_pit_series(
    symbol_dir: Path,
    field_q: str,
) -> tuple[list[tuple[int, int, float, int]], int, list[int]]:
    """Parse ``<field_q>.data`` and ``<field_q>.index`` with pure stdlib ``struct``.

    Validates binary alignment, strict ascending ``(date, period)`` ordering,
    ``_next`` linked-list monotonicity, and exact ``.index`` reachability.
    """
    data_path = symbol_dir / f"{field_q}.data"
    index_path = symbol_dir / f"{field_q}.index"
    assert data_path.is_file(), f"missing .data file: {data_path}"
    assert index_path.is_file(), f"missing .index file: {index_path}"

    raw_data = data_path.read_bytes()
    assert len(raw_data) > 0, "empty .data file should not be written"
    assert len(raw_data) % QLIB_PIT_RECORD_SIZE == 0

    record_count = len(raw_data) // QLIB_PIT_RECORD_SIZE
    records: list[tuple[int, int, float, int]] = []
    for i in range(record_count):
        rec = struct.unpack_from(QLIB_PIT_DATA_FORMAT, raw_data, i * QLIB_PIT_RECORD_SIZE)
        records.append((int(rec[0]), int(rec[1]), float(rec[2]), int(rec[3])))

    # Strictly ascending (date, period) order
    keys = [(d, p) for d, p, _, _ in records]
    assert keys == sorted(keys), f"records not sorted by (date, period): {keys}"
    assert len(set(keys)) == len(keys), f"duplicate (date, period) keys found: {keys}"

    raw_index = index_path.read_bytes()
    assert len(raw_index) >= 4
    assert (len(raw_index) - 4) % 16 == 0, "index must hold first_year + 4 uint32 slots per year"
    num_u32 = len(raw_index) // 4
    u32_vals = list(struct.unpack(f"<{num_u32}I", raw_index))
    first_year = u32_vals[0]
    slots = u32_vals[1:]

    years_in_data = [p // 100 for _, p, _, _ in records]
    assert first_year == min(years_in_data)
    expected_num_slots = (max(years_in_data) - first_year + 1) * 4
    assert len(slots) == expected_num_slots

    # Walk every index slot linked list and confirm exact 1-to-1 reachability
    visited_indices: set[int] = set()
    for slot_idx, head_offset in enumerate(slots):
        yr = first_year + (slot_idx // 4)
        q = (slot_idx % 4) + 1
        expected_period = yr * 100 + q
        if head_offset == QLIB_PIT_NA_INDEX:
            continue
        cur_offset = head_offset
        prev_date = -1
        while cur_offset != QLIB_PIT_NA_INDEX:
            assert cur_offset % QLIB_PIT_RECORD_SIZE == 0
            rec_idx = cur_offset // QLIB_PIT_RECORD_SIZE
            assert 0 <= rec_idx < record_count
            assert rec_idx not in visited_indices, f"cycle or shared node at idx {rec_idx}"
            visited_indices.add(rec_idx)

            rec_date, rec_period, rec_val, rec_next = records[rec_idx]
            assert rec_period == expected_period
            assert math.isfinite(rec_val)
            assert rec_date > prev_date, (
                f"non-strictly-increasing revision dates for {expected_period}: "
                f"{prev_date} -> {rec_date}"
            )
            prev_date = rec_date
            if rec_next != QLIB_PIT_NA_INDEX:
                assert rec_next > cur_offset, (
                    f"_next offset must strictly increase: {cur_offset} -> {rec_next}"
                )
            cur_offset = rec_next

    assert visited_indices == set(range(record_count)), (
        f"unreachable records in .data: {set(range(record_count)) - visited_indices}"
    )
    return records, first_year, slots


def _query_pit_period(
    symbol_dir: Path,
    field_q: str,
    period: int,
    as_of: date,
) -> float | None:
    """Simulate Qlib ``PITProvider`` query for a specific ``period`` with ``date <= as_of``."""
    records, first_year, slots = _read_pit_series(symbol_dir, field_q)
    yr, q = divmod(period, 100)
    slot_idx = (yr - first_year) * 4 + (q - 1)
    if slot_idx < 0 or slot_idx >= len(slots):
        return None
    offset = slots[slot_idx]
    if offset == QLIB_PIT_NA_INDEX:
        return None

    cur_time = as_of.year * 10000 + as_of.month * 100 + as_of.day
    result: float | None = None
    while offset != QLIB_PIT_NA_INDEX:
        rec_date, _, rec_val, rec_next = records[offset // QLIB_PIT_RECORD_SIZE]
        if rec_date <= cur_time:
            result = rec_val
        else:
            break
        offset = rec_next
    return result


def _query_pit_latest(
    symbol_dir: Path,
    field_q: str,
    as_of: date,
) -> tuple[int, float] | None:
    """Simulate Qlib ``P($$field_q)`` returning ``(latest_period, value)`` as of ``as_of``."""
    records, first_year, slots = _read_pit_series(symbol_dir, field_q)
    cur_time = as_of.year * 10000 + as_of.month * 100 + as_of.day

    for slot_idx in range(len(slots) - 1, -1, -1):
        offset = slots[slot_idx]
        if offset == QLIB_PIT_NA_INDEX:
            continue
        val: float | None = None
        while offset != QLIB_PIT_NA_INDEX:
            rec_date, _, rec_val, rec_next = records[offset // QLIB_PIT_RECORD_SIZE]
            if rec_date <= cur_time:
                val = rec_val
            else:
                break
            offset = rec_next
        if val is not None:
            yr = first_year + (slot_idx // 4)
            q = (slot_idx % 4) + 1
            return yr * 100 + q, val
    return None


# ---------------------------------------------------------------------------
# Fixture helpers
# ---------------------------------------------------------------------------


def _quarter_end(period: int) -> date:
    yr, q = divmod(period, 100)
    return {
        1: date(yr, 3, 31),
        2: date(yr, 6, 30),
        3: date(yr, 9, 30),
        4: date(yr, 12, 31),
    }[q]


def _make_fin_row(
    *,
    instrument_id: str = "XSHG:600000",
    report_period: int = 202401,
    report_period_end: date | None = None,
    ann_date: date | None = date(2024, 4, 25),
    update_flag: int = 0,
    report_type: str = "1",
    statement: str = "income",
    field: str = "net_profit_attr",
    metric_kind: str = "flow_ytd",
    value: float = 100.0,
    source: str = "tushare",
) -> dict[str, Any]:
    rpe = report_period_end if report_period_end is not None else _quarter_end(report_period)
    return {
        "instrument_id": instrument_id,
        "report_period_end": rpe,
        "report_period": report_period,
        "ann_date": ann_date,
        "update_flag": update_flag,
        "report_type": report_type,
        "statement": statement,
        "field": field,
        "metric_kind": metric_kind,
        "value": value,
        "source": source,
    }


def _seed_financial_qa(
    store: DataStore,
    dates: list[date],
    *,
    status: QualityStatus = "pass",
    checked_at: datetime = _FIXED_NOW,
    scope: QualityScope = "financial_pit",
) -> None:
    """Append synthetic Layer 1 quality_log records via the unified Q9 helper."""
    seed_layer1_qa_records(
        store,
        dates,
        scope=scope,
        status=status,
        checked_at=checked_at,
    )


def _write_weekday_calendar(
    store: DataStore,
    start: date,
    end: date,
    *,
    holidays: set[date] | None = None,
    seed_qa: bool = False,
) -> list[date]:
    """Write a canonical ``trade_cal`` with Mon–Fri open excluding ``holidays``.

    Per Q9, this helper does NOT pre-seed financial QA on the first open date;
    each test registers Layer 1 QA at its actual cutoff after writing canonical data.
    ``seed_qa`` is kept solely for signature compatibility and is ignored.
    """
    _ = seed_qa
    closed = holidays or set()
    rows: list[dict[str, Any]] = []
    open_dates: list[date] = []
    cur = start
    while cur <= end:
        is_open = cur.weekday() < 5 and cur not in closed
        rows.append({"exchange": "SSE", "trade_date": cur, "is_open": is_open})
        if is_open:
            open_dates.append(cur)
        cur += timedelta(days=1)
    store.write_canonical("trade_cal", pd.DataFrame(rows))
    return open_dates


def _snapshot_tree_bytes(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


# ---------------------------------------------------------------------------
# 1. Binary format, layout, metadata & metric_kind coverage
# ---------------------------------------------------------------------------


class TestBinaryFormatAndLayout:
    def test_binary_layout_index_slots_lowercase_dirs_and_all_metric_kinds(
        self, tmp_path: Path
    ) -> None:
        assert QLIB_PIT_DATA_FORMAT == "<IIdI"
        assert QLIB_PIT_RECORD_SIZE == 20
        assert QLIB_PIT_INDEX_FORMAT == "<I"
        assert QLIB_PIT_NA_INDEX == 0xFFFFFFFF

        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2022, 1, 1), date(2024, 12, 31))

        rows = [
            # Multi-year gap (2022Q4 and 2024Q1, skipping all of 2023) for stock_point
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202204,
                ann_date=date(2023, 3, 28),
                statement="balancesheet",
                field="total_assets",
                metric_kind="stock_point",
                value=5000.0,
            ),
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                statement="balancesheet",
                field="total_assets",
                metric_kind="stock_point",
                value=5500.0,
            ),
            # Ratio metric on SZ stock
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                statement="fina_indicator",
                field="roe_wa",
                metric_kind="ratio",
                value=0.0425,
            ),
            # Valid per_share_raw metric with _raw suffix on BJ stock
            _make_fin_row(
                instrument_id="XBSE:430047",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                statement="fina_indicator",
                field="eps_raw",
                metric_kind="per_share_raw",
                value=0.85,
            ),
            # flow_ytd metric with full 2023 + 2024Q1 so ytd, sq, and ttm are all produced
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202301,
                ann_date=date(2023, 4, 25),
                field="revenue",
                metric_kind="flow_ytd",
                value=100.0,
            ),
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202304,
                ann_date=date(2024, 3, 28),
                field="revenue",
                metric_kind="flow_ytd",
                value=450.0,
            ),
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                field="revenue",
                metric_kind="flow_ytd",
                value=120.0,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 5, 10)])

        out_dir = tmp_path / "qlib_out"
        res = export_qlib_financial(
            store,
            out_dir,
            as_of_date=date(2024, 5, 10),
            ann_date_shift_sessions=1,
            now_fn=lambda: _FIXED_NOW,
        )

        assert isinstance(res, QlibFinancialExportResult)
        assert res.output_dir == out_dir
        assert res.financial_dir == out_dir / "financial"
        assert res.as_of_date == date(2024, 5, 10)
        assert res.exported_at == _FIXED_NOW
        assert res.ann_date_shift_sessions == 1
        assert res.instrument_count == 3
        # sh600000: total_assets_q, revenue_ytd_q, revenue_sq_q, revenue_ttm_q (4)
        # sz000001: roe_wa_q (1)
        # bj430047: eps_raw_q (1)
        assert res.series_count == 6
        assert len(res.files_written) == 12
        assert all(p.is_file() for p in res.files_written)

        # Lowercase directories only, _q suffix only (never _a)
        dir_names = sorted(p.name for p in res.financial_dir.iterdir() if p.is_dir())
        assert dir_names == ["bj430047", "sh600000", "sz000001"]
        for p in res.files_written:
            assert p.suffix in (".data", ".index")
            assert p.stem.endswith("_q")
            assert not p.stem.endswith("_a")

        # Verify exact multi-year gap .index layout for sh600000/total_assets_q
        sh_dir = res.financial_dir / "sh600000"
        ta_records, first_year, slots = _read_pit_series(sh_dir, "total_assets_q")
        assert first_year == 2022
        assert len(slots) == 12  # 2022, 2023, 2024 × 4 quarters
        # 2022Q4 is slot 3 -> offset 0; 2024Q1 is slot 8 -> offset 20; all others NA
        expected_slots = [QLIB_PIT_NA_INDEX] * 12
        expected_slots[3] = 0
        expected_slots[8] = 20
        assert slots == expected_slots
        assert ta_records == [
            (20230329, 202204, 5000.0, QLIB_PIT_NA_INDEX),
            (20240426, 202401, 5500.0, QLIB_PIT_NA_INDEX),
        ]

        # Verify revenue_ttm_q: 2023Q4=450.0 (2024-03-29), 2024Q1=120+450-100=470.0 (2024-04-26)
        assert _query_pit_period(
            sh_dir, "revenue_ttm_q", 202304, date(2024, 3, 29)
        ) == pytest.approx(450.0)
        assert _query_pit_period(
            sh_dir, "revenue_ttm_q", 202401, date(2024, 4, 26)
        ) == pytest.approx(470.0)

        # Verify ratio & per_share_raw values
        assert _query_pit_period(
            res.financial_dir / "sz000001", "roe_wa_q", 202401, date(2024, 4, 26)
        ) == pytest.approx(0.0425)
        assert _query_pit_period(
            res.financial_dir / "bj430047", "eps_raw_q", 202401, date(2024, 4, 26)
        ) == pytest.approx(0.85)

        # Verify series_metadata completeness and per_share_raw warning
        assert set(res.series_metadata) == {
            "total_assets_q",
            "revenue_ytd_q",
            "revenue_sq_q",
            "revenue_ttm_q",
            "roe_wa_q",
            "eps_raw_q",
        }
        for name, meta in res.series_metadata.items():
            assert isinstance(meta, FinancialSeriesMetadata)
            assert meta.output_field == name
            assert meta.formula

        assert res.series_metadata["revenue_ytd_q"].derivation == "ytd"
        assert res.series_metadata["revenue_sq_q"].derivation == "single_quarter"
        assert res.series_metadata["revenue_ttm_q"].derivation == "ttm"
        assert res.series_metadata["total_assets_q"].derivation == "point"
        assert res.series_metadata["roe_wa_q"].derivation == "ratio"
        eps_meta = res.series_metadata["eps_raw_q"]
        assert eps_meta.source_field == "eps_raw"
        assert eps_meta.metric_kind == "per_share_raw"
        assert eps_meta.derivation == "per_share_raw"
        assert eps_meta.warning is not None
        assert "$close / $factor" in eps_meta.warning
        assert res.series_metadata["revenue_ttm_q"].warning is None


# ---------------------------------------------------------------------------
# 2. Disclosure shift edge cases & deterministic same-day deduplication
# ---------------------------------------------------------------------------


class TestDisclosureShiftAndDedup:
    def test_shift_edge_cases_weekday_weekend_holiday_pre_calendar_and_cutoff(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "store")
        # Calendar starts 2024-01-02 and ends 2024-10-18, with National Day Oct 1-7 closed
        holidays = {date(2024, 10, d) for d in range(1, 8)}
        _write_weekday_calendar(
            store,
            date(2024, 1, 2),
            date(2024, 10, 18),
            holidays=holidays,
        )

        rows = [
            # 1) Pre-calendar announcement (2023-10-25 < 2024-01-02) -> kept as 2023-10-25
            _make_fin_row(
                report_period=202303,
                ann_date=date(2023, 10, 25),
                field="roe_wa",
                metric_kind="ratio",
                value=0.11,
            ),
            # 2) Trading day announcement (Thu 2024-04-25) -> Fri 2024-04-26
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 4, 25),
                field="roe_wa",
                metric_kind="ratio",
                value=0.12,
            ),
            # 3) Weekend announcement (Sat 2024-08-24) -> Mon 2024-08-26
            _make_fin_row(
                report_period=202402,
                ann_date=date(2024, 8, 24),
                field="roe_wa",
                metric_kind="ratio",
                value=0.13,
            ),
            # 4) Multi-day holiday announcement (Thu 2024-10-03) -> Tue 2024-10-08
            _make_fin_row(
                report_period=202402,
                ann_date=date(2024, 10, 3),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.135,
            ),
            # 5) Exactly lands on as_of_date (Thu 2024-10-16 -> Fri 2024-10-17 == as_of_date)
            _make_fin_row(
                report_period=202403,
                ann_date=date(2024, 10, 16),
                field="roe_wa",
                metric_kind="ratio",
                value=0.14,
            ),
            # 6) Lands after as_of_date (Thu 2024-10-17 -> Fri 2024-10-18 > 2024-10-17)
            _make_fin_row(
                report_period=202403,
                ann_date=date(2024, 10, 17),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.99,
            ),
            # 7) Past calendar end (Fri 2024-10-18 is last cal day -> excluded even if as_of > 18)
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202403,
                ann_date=date(2024, 10, 18),
                field="roe_wa",
                metric_kind="ratio",
                value=0.55,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 10, 17), date(2024, 10, 31)])

        # Test as_of_date = 2024-10-17
        out_dir = tmp_path / "out_shift1"
        res = export_qlib_financial(
            store,
            out_dir,
            as_of_date=date(2024, 10, 17),
            ann_date_shift_sessions=1,
        )
        assert res.instrument_count == 1
        sh_dir = res.financial_dir / "sh600000"
        recs, _, _ = _read_pit_series(sh_dir, "roe_wa_q")
        assert [(d, p, v) for d, p, v, _ in recs] == [
            (20231025, 202303, 0.11),
            (20240426, 202401, 0.12),
            (20240826, 202402, 0.13),
            (20241008, 202402, 0.135),
            (20241017, 202403, 0.14),
        ]

        # Even with as_of_date = 2024-10-31, record #7 (ann_date=2024-10-18, last cal day)
        # shifts past calendar end and must be strictly excluded!
        out_dir_late = tmp_path / "out_late"
        res_late = export_qlib_financial(
            store,
            out_dir_late,
            as_of_date=date(2024, 10, 31),
            ann_date_shift_sessions=1,
        )
        assert not (res_late.financial_dir / "sz000001").exists()
        recs_late, _, _ = _read_pit_series(res_late.financial_dir / "sh600000", "roe_wa_q")
        assert (20241018, 202403, 0.99) in [(d, p, v) for d, p, v, _ in recs_late]

    def test_shift_zero_and_shift_two(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "store")
        # Deliberately test shift=0 without needing trade_cal, then with trade_cal for shift=2
        rows = [
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 4, 27),  # Saturday
                field="roe_wa",
                metric_kind="ratio",
                value=0.10,
            ),
            _make_fin_row(
                report_period=202402,
                ann_date=date(2024, 8, 22),  # Thursday
                field="roe_wa",
                metric_kind="ratio",
                value=0.12,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 8, 22)])

        res0 = export_qlib_financial(
            store,
            tmp_path / "out_shift0",
            as_of_date=date(2024, 8, 22),
            ann_date_shift_sessions=0,
        )
        recs0, _, _ = _read_pit_series(res0.financial_dir / "sh600000", "roe_wa_q")
        assert [(d, p, v) for d, p, v, _ in recs0] == [
            (20240427, 202401, 0.10),
            (20240822, 202402, 0.12),
        ]

        # Now write calendar and verify shift=2:
        # Sat 2024-04-27 -> Mon Apr 29 (1st) -> Tue Apr 30 (2nd)
        # Thu 2024-08-22 -> Fri Aug 23 (1st) -> Mon Aug 26 (2nd)
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 9, 30))
        res2 = export_qlib_financial(
            store,
            tmp_path / "out_shift2",
            as_of_date=date(2024, 8, 26),
            ann_date_shift_sessions=2,
        )
        recs2, _, _ = _read_pit_series(res2.financial_dir / "sh600000", "roe_wa_q")
        assert [(d, p, v) for d, p, v, _ in recs2] == [
            (20240430, 202401, 0.10),
            (20240826, 202402, 0.12),
        ]

    def test_deterministic_same_effective_date_deduplication(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31))

        # Fri 2024-04-26, Sat 2024-04-27, Sun 2024-04-28 all shift to Mon 2024-04-29 (shift=1).
        rows = [
            # Case A: update_flag=1 beats update_flag=0 even if update_flag=0 has later ann_date
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202401,
                ann_date=date(2024, 4, 27),
                update_flag=0,
                field="roe_wa",
                metric_kind="ratio",
                value=0.10,
            ),
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202401,
                ann_date=date(2024, 4, 26),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.15,
            ),
            # Case B: same update_flag=1 -> later original ann_date (Sun > Fri) wins
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202401,
                ann_date=date(2024, 4, 26),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.20,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202401,
                ann_date=date(2024, 4, 28),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.25,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202401,
                ann_date=date(2024, 4, 27),
                update_flag=0,
                field="roe_wa",
                metric_kind="ratio",
                value=0.18,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 5, 10)])

        res = export_qlib_financial(
            store,
            tmp_path / "out_dedup",
            as_of_date=date(2024, 5, 10),
            ann_date_shift_sessions=1,
        )
        recs_sh, _, _ = _read_pit_series(res.financial_dir / "sh600000", "roe_wa_q")
        assert [(d, p, v) for d, p, v, _ in recs_sh] == [(20240429, 202401, 0.15)]

        recs_sz, _, _ = _read_pit_series(res.financial_dir / "sz000001", "roe_wa_q")
        assert [(d, p, v) for d, p, v, _ in recs_sz] == [(20240429, 202401, 0.25)]

    @pytest.mark.parametrize("bad_shift", [-1, -10, True, False, 1.5, "1"])
    def test_invalid_ann_date_shift_sessions_raises_cfg_invalid(
        self, tmp_path: Path, bad_shift: Any
    ) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31))
        with pytest.raises(QuantError) as exc_info:
            export_qlib_financial(
                store,
                tmp_path / "out",
                as_of_date=date(2024, 12, 31),
                ann_date_shift_sessions=bad_shift,
            )
        assert exc_info.value.code == CFG_INVALID

    def test_missing_calendar_with_positive_shift_and_naive_now_fn_rejected(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "store")

        with pytest.raises(QuantError) as exc_cal:
            export_qlib_financial(
                store,
                tmp_path / "out",
                as_of_date=date(2024, 12, 31),
                ann_date_shift_sessions=1,
            )
        assert exc_cal.value.code == CFG_INVALID

        cal = TradingCalendar([date(2024, 1, 2), date(2024, 1, 3)])
        with pytest.raises(QuantError) as exc_now:
            export_qlib_financial(
                store,
                tmp_path / "out",
                as_of_date=date(2024, 1, 3),
                calendar=cal,
                now_fn=lambda: datetime(2024, 1, 3, 12, 0, 0),  # naive!
            )
        assert exc_now.value.code == CFG_INVALID

        with pytest.raises(QuantError) as exc_dt:
            export_qlib_financial(
                store,
                tmp_path / "out",
                as_of_date=datetime(2024, 1, 3, 0, 0, 0),  # datetime instead of date
                calendar=cal,
            )
        assert exc_dt.value.code == CFG_INVALID


# ---------------------------------------------------------------------------
# 3. Strict PIT state machine: restatement propagation, same-day batching & gaps
# ---------------------------------------------------------------------------


class TestStrictPitStateMachine:
    def test_golden_restatement_propagation_2024q1_restated_on_2024_10_15(
        self, tmp_path: Path
    ) -> None:
        """Golden PIT test:
        - XSHG:600000 restates 2024Q1 AND carried H1 2024Q2 on 2024-10-15 (effective 2024-10-16):
          Before 2024-10-16 (including 2024-10-15!), Q1 YTD/SQ/TTM, Q2 SQ, and Q2 TTM stay at old
          values; on/after 2024-10-16 all switch cleanly to restated/recalculated values.
        - XSHE:000001 restates ONLY 2024Q1 on 2024-10-15 (H1 2024Q2 unchanged, revenue reallocated
          between Q1 and Q2):
          On 2024-10-16, Q1 YTD/SQ/TTM and Q2 SQ switch cleanly while Q2 TTM remains unchanged.
        - XSHG:600036 restates 2023Q4 on 2024-10-15:
          Propagates cleanly into 2023Q4 SQ/TTM AND 2024Q1/2024Q2 TTM on 2024-10-16!
        """
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2023, 1, 1), date(2024, 12, 31))

        def _base_2023_2024(inst: str) -> list[dict[str, Any]]:
            return [
                _make_fin_row(
                    instrument_id=inst,
                    report_period=202301,
                    ann_date=date(2023, 4, 25),
                    value=100.0,
                ),
                _make_fin_row(
                    instrument_id=inst,
                    report_period=202302,
                    ann_date=date(2023, 8, 22),
                    value=220.0,
                ),
                _make_fin_row(
                    instrument_id=inst,
                    report_period=202303,
                    ann_date=date(2023, 10, 25),
                    value=350.0,
                ),
                _make_fin_row(
                    instrument_id=inst,
                    report_period=202304,
                    ann_date=date(2024, 3, 28),
                    value=500.0,
                ),
                _make_fin_row(
                    instrument_id=inst,
                    report_period=202401,
                    ann_date=date(2024, 4, 25),
                    value=110.0,
                ),
                _make_fin_row(
                    instrument_id=inst,
                    report_period=202402,
                    ann_date=date(2024, 8, 22),
                    value=250.0,
                ),
            ]

        rows = (
            _base_2023_2024("XSHG:600000")
            + [
                # 2024Q1 restated +20 (110 -> 130) and carried into H1 2024Q2 (+30: 250 -> 280)
                _make_fin_row(
                    instrument_id="XSHG:600000",
                    report_period=202401,
                    ann_date=date(2024, 10, 15),
                    update_flag=1,
                    value=130.0,
                ),
                _make_fin_row(
                    instrument_id="XSHG:600000",
                    report_period=202402,
                    ann_date=date(2024, 10, 15),
                    update_flag=1,
                    value=280.0,
                ),
            ]
            + _base_2023_2024("XSHE:000001")
            + [
                # ONLY 2024Q1 restated (110 -> 130); 2024Q2 cumulative stays 250
                _make_fin_row(
                    instrument_id="XSHE:000001",
                    report_period=202401,
                    ann_date=date(2024, 10, 15),
                    update_flag=1,
                    value=130.0,
                ),
            ]
            + _base_2023_2024("XSHG:600036")
            + [
                # 2023Q4 restated (500 -> 540) on 2024-10-15 -> propagates into 2024Q1 & 2024Q2 TTM
                _make_fin_row(
                    instrument_id="XSHG:600036",
                    report_period=202304,
                    ann_date=date(2024, 10, 15),
                    update_flag=1,
                    value=540.0,
                ),
            ]
        )
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 11, 1)])

        res = export_qlib_financial(
            store,
            tmp_path / "out",
            as_of_date=date(2024, 11, 1),
            ann_date_shift_sessions=1,
        )

        # --- XSHG:600000 (Q1 + H1 restated on 2024-10-15 -> effective 2024-10-16) ---
        d600 = res.financial_dir / "sh600000"
        d_pre = date(2024, 10, 15)
        d_eff = date(2024, 10, 16)
        # Before effective date (on announcement date 2024-10-15): strictly OLD values!
        assert _query_pit_period(d600, "net_profit_attr_ytd_q", 202401, d_pre) == pytest.approx(
            110.0
        )
        assert _query_pit_period(d600, "net_profit_attr_sq_q", 202401, d_pre) == pytest.approx(
            110.0
        )
        assert _query_pit_period(d600, "net_profit_attr_sq_q", 202402, d_pre) == pytest.approx(
            140.0
        )
        assert _query_pit_period(d600, "net_profit_attr_ttm_q", 202401, d_pre) == pytest.approx(
            510.0
        )
        assert _query_pit_period(d600, "net_profit_attr_ttm_q", 202402, d_pre) == pytest.approx(
            530.0
        )
        assert _query_pit_latest(d600, "net_profit_attr_ttm_q", d_pre) == (
            202402,
            pytest.approx(530.0),
        )

        # On effective date 2024-10-16 and after: strictly NEW recalculated values!
        for qd in (d_eff, date(2024, 10, 31)):
            assert _query_pit_period(d600, "net_profit_attr_ytd_q", 202401, qd) == pytest.approx(
                130.0
            )
            assert _query_pit_period(d600, "net_profit_attr_sq_q", 202401, qd) == pytest.approx(
                130.0
            )
            # Q2 SQ = 280 - 130 = 150 (was 250 - 110 = 140)
            assert _query_pit_period(d600, "net_profit_attr_sq_q", 202402, qd) == pytest.approx(
                150.0
            )
            # Q1 TTM = 130 + 500 - 100 = 530 (was 510)
            assert _query_pit_period(d600, "net_profit_attr_ttm_q", 202401, qd) == pytest.approx(
                530.0
            )
            # Q2 TTM = 280 + 500 - 220 = 560 (was 530)
            assert _query_pit_period(d600, "net_profit_attr_ttm_q", 202402, qd) == pytest.approx(
                560.0
            )
            assert _query_pit_latest(d600, "net_profit_attr_ttm_q", qd) == (
                202402,
                pytest.approx(560.0),
            )

        # --- XSHE:000001 (ONLY 2024Q1 restated 110 -> 130; 2024Q2 cumulative unchanged at 250) ---
        d001 = res.financial_dir / "sz000001"
        assert _query_pit_period(d001, "net_profit_attr_sq_q", 202402, d_pre) == pytest.approx(
            140.0
        )
        assert _query_pit_period(d001, "net_profit_attr_sq_q", 202402, d_eff) == pytest.approx(
            120.0
        )
        assert _query_pit_period(d001, "net_profit_attr_ttm_q", 202401, d_pre) == pytest.approx(
            510.0
        )
        assert _query_pit_period(d001, "net_profit_attr_ttm_q", 202401, d_eff) == pytest.approx(
            530.0
        )
        # Q2 TTM = ytd(2024,2) + ytd(2023,4) - ytd(2023,2) = 250 + 500 - 220 = 530 (unchanged)
        assert _query_pit_period(d001, "net_profit_attr_ttm_q", 202402, d_eff) == pytest.approx(
            530.0
        )

        # --- XSHG:600036 (2023Q4 restated 500 -> 540 on 2024-10-15 -> effective 2024-10-16) ---
        d036 = res.financial_dir / "sh600036"
        assert _query_pit_period(d036, "net_profit_attr_sq_q", 202304, d_pre) == pytest.approx(
            150.0
        )
        assert _query_pit_period(d036, "net_profit_attr_sq_q", 202304, d_eff) == pytest.approx(
            190.0
        )
        assert _query_pit_period(d036, "net_profit_attr_ttm_q", 202401, d_pre) == pytest.approx(
            510.0
        )
        assert _query_pit_period(d036, "net_profit_attr_ttm_q", 202401, d_eff) == pytest.approx(
            550.0
        )
        assert _query_pit_period(d036, "net_profit_attr_ttm_q", 202402, d_pre) == pytest.approx(
            530.0
        )
        assert _query_pit_period(d036, "net_profit_attr_ttm_q", 202402, d_eff) == pytest.approx(
            570.0
        )

    def test_same_day_multi_quarter_restatement_emits_single_merged_ttm_record(
        self, tmp_path: Path
    ) -> None:
        """Issue #65 AC #4:
        When 2023Q1 AND 2023Q4 are BOTH restated on the SAME effective_date:
        - 2024Q1 *_ttm_q emits EXACTLY 1 merged recalculated record on that date!
        - When restatements cancel out identically (+15 on 2023Q1 and +15 on 2023Q4),
          2024Q1 *_ttm_q emits ZERO redundant revision records on that date!
        """
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2023, 1, 1), date(2024, 12, 31))

        rows = [
            # XSHG:600000: net change on 2024Q1 TTM
            _make_fin_row(report_period=202301, ann_date=date(2023, 4, 25), value=100.0),
            _make_fin_row(report_period=202304, ann_date=date(2024, 3, 28), value=500.0),
            _make_fin_row(report_period=202401, ann_date=date(2024, 4, 25), value=120.0),
            # Both 2023Q1 (100->110) and 2023Q4 (500->530) restated on 2024-08-20 (eff 2024-08-21)
            # Merged 2024Q1 TTM = 120 + 530 - 110 = 540 (old was 120 + 500 - 100 = 520)
            _make_fin_row(
                report_period=202301,
                ann_date=date(2024, 8, 20),
                update_flag=1,
                value=110.0,
            ),
            _make_fin_row(
                report_period=202304,
                ann_date=date(2024, 8, 20),
                update_flag=1,
                value=530.0,
            ),
            # XSHE:000001: cancelling restatements (+15 on 2023Q1 & 2023Q4 -> net 0 on 2024Q1 TTM)
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202301,
                ann_date=date(2023, 4, 25),
                value=100.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202304,
                ann_date=date(2024, 3, 28),
                value=500.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                value=120.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202301,
                ann_date=date(2024, 8, 20),
                update_flag=1,
                value=115.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202304,
                ann_date=date(2024, 8, 20),
                update_flag=1,
                value=515.0,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 9, 1)])

        res = export_qlib_financial(
            store,
            tmp_path / "out",
            as_of_date=date(2024, 9, 1),
            ann_date_shift_sessions=1,
        )

        # _read_pit_series also asserts strict monotonicity & zero duplicate (date, period)
        sh_ttm, _, _ = _read_pit_series(res.financial_dir / "sh600000", "net_profit_attr_ttm_q")
        q1_2024_recs = [(d, p, v) for d, p, v, _ in sh_ttm if p == 202401]
        assert q1_2024_recs == [
            (20240426, 202401, 520.0),
            (20240821, 202401, 540.0),
        ]

        # Cancelling case: 202401 TTM stays at 520.0 with NO duplicate revision on 2024-08-21
        sz_ttm, _, _ = _read_pit_series(res.financial_dir / "sz000001", "net_profit_attr_ttm_q")
        sz_q1_2024_recs = [(d, p, v) for d, p, v, _ in sz_ttm if p == 202401]
        assert sz_q1_2024_recs == [(20240426, 202401, 520.0)]

    def test_missing_prior_quarters_strictly_skipped_no_interpolation(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2023, 1, 1), date(2024, 12, 31))

        rows = [
            # Newly listed stock A: only 2024Q1 -> ytd & sq emitted, ttm strictly absent
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                value=80.0,
            ),
            # Stock B: only 2024Q2 (missing 2024Q1) -> only ytd emitted, both sq & ttm absent
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202402,
                ann_date=date(2024, 8, 22),
                value=200.0,
            ),
            # Stock C: 2023Q4 and 2024Q1 (missing 2023Q3 and 2023Q1)
            # -> ytd has 2023Q4 & 2024Q1
            # -> sq has ONLY 2024Q1 (2023Q4 skipped due to missing 2023Q3)
            # -> ttm has ONLY 2023Q4 (2024Q1 skipped due to missing 2023Q1)
            _make_fin_row(
                instrument_id="XSHG:600036",
                report_period=202304,
                ann_date=date(2024, 3, 28),
                value=400.0,
            ),
            _make_fin_row(
                instrument_id="XSHG:600036",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                value=110.0,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 9, 1)])

        res = export_qlib_financial(
            store,
            tmp_path / "out",
            as_of_date=date(2024, 9, 1),
            ann_date_shift_sessions=1,
        )

        # Stock A
        dir_a = res.financial_dir / "sh600000"
        assert (dir_a / "net_profit_attr_ytd_q.data").is_file()
        assert (dir_a / "net_profit_attr_sq_q.data").is_file()
        assert not (dir_a / "net_profit_attr_ttm_q.data").exists()

        # Stock B
        dir_b = res.financial_dir / "sz000001"
        assert (dir_b / "net_profit_attr_ytd_q.data").is_file()
        assert not (dir_b / "net_profit_attr_sq_q.data").exists()
        assert not (dir_b / "net_profit_attr_ttm_q.data").exists()

        # Stock C
        dir_c = res.financial_dir / "sh600036"
        sq_c, _, _ = _read_pit_series(dir_c, "net_profit_attr_sq_q")
        assert [(d, p, v) for d, p, v, _ in sq_c] == [(20240426, 202401, 110.0)]
        ttm_c, _, _ = _read_pit_series(dir_c, "net_profit_attr_ttm_q")
        assert [(d, p, v) for d, p, v, _ in ttm_c] == [(20240329, 202304, 400.0)]

    def test_simultaneous_q4_and_q1_disclosure_delayed_q4_and_three_revision_chain(
        self, tmp_path: Path
    ) -> None:
        """Real-world A-share filing patterns:
        1) 2023Q4 annual report and 2024Q1 report disclosed on the EXACT SAME day -> both
           2023Q4 TTM and 2024Q1 TTM become available on that effective_date.
        2) 2024Q1 disclosed BEFORE delayed 2023Q4 -> 2024Q1 TTM stays unavailable until
           2023Q4 arrives, then emits cleanly on 2023Q4's effective_date.
        3) 3-revision chain (original -> 1st restatement -> 2nd restatement) walks 3 linked
           nodes cleanly across all 4 query windows.
        """
        store = DataStore(tmp_path / "store")
        cal_dates = [
            d
            for d in (
                date(2023, 1, 1) + timedelta(days=i)
                for i in range((date(2024, 12, 31) - date(2023, 1, 1)).days + 1)
            )
            if d.weekday() < 5
        ]
        # Pass explicit TradingCalendar without writing trade_cal to store
        cal = TradingCalendar(cal_dates)

        rows = [
            # XSHG:600000: simultaneous 2023Q4 + 2024Q1 on 2024-04-29 (eff 2024-04-30)
            _make_fin_row(report_period=202301, ann_date=date(2023, 4, 25), value=100.0),
            _make_fin_row(report_period=202304, ann_date=date(2024, 4, 29), value=500.0),
            _make_fin_row(report_period=202401, ann_date=date(2024, 4, 29), value=125.0),
            # XSHE:000001: 2024Q1 on Apr 25 (eff Apr 26), delayed 2023Q4 on Apr 29 (eff Apr 30)
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202301,
                ann_date=date(2023, 4, 25),
                value=100.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                value=130.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202304,
                ann_date=date(2024, 4, 29),
                value=480.0,
            ),
            # 3-revision chain on XSHG:600000 roe_wa 2024Q1
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 4, 25),
                update_flag=0,
                field="roe_wa",
                metric_kind="ratio",
                value=0.10,
            ),
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 6, 10),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.11,
            ),
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 8, 15),
                update_flag=1,
                field="roe_wa",
                metric_kind="ratio",
                value=0.12,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 9, 1)])

        res = export_qlib_financial(
            store,
            tmp_path / "out",
            as_of_date=date(2024, 9, 1),
            ann_date_shift_sessions=1,
            calendar=cal,
        )

        # Simultaneous 2023Q4 + 2024Q1
        d600 = res.financial_dir / "sh600000"
        assert _query_pit_period(d600, "net_profit_attr_ttm_q", 202304, date(2024, 4, 29)) is None
        assert _query_pit_period(d600, "net_profit_attr_ttm_q", 202401, date(2024, 4, 29)) is None
        assert _query_pit_period(
            d600, "net_profit_attr_ttm_q", 202304, date(2024, 4, 30)
        ) == pytest.approx(500.0)
        assert _query_pit_period(
            d600, "net_profit_attr_ttm_q", 202401, date(2024, 4, 30)
        ) == pytest.approx(525.0)

        # Delayed 2023Q4
        d001 = res.financial_dir / "sz000001"
        assert _query_pit_period(d001, "net_profit_attr_ttm_q", 202401, date(2024, 4, 26)) is None
        assert _query_pit_period(d001, "net_profit_attr_ttm_q", 202401, date(2024, 4, 29)) is None
        assert _query_pit_period(
            d001, "net_profit_attr_ttm_q", 202401, date(2024, 4, 30)
        ) == pytest.approx(510.0)

        # 3-revision chain offsets: 0 -> 20 -> 40 -> NA
        roe_recs, _, _ = _read_pit_series(d600, "roe_wa_q")
        assert roe_recs == [
            (20240426, 202401, 0.10, 20),
            (20240611, 202401, 0.11, 40),
            (20240816, 202401, 0.12, QLIB_PIT_NA_INDEX),
        ]
        assert _query_pit_period(d600, "roe_wa_q", 202401, date(2024, 4, 25)) is None
        assert _query_pit_period(d600, "roe_wa_q", 202401, date(2024, 4, 26)) == pytest.approx(0.10)
        assert _query_pit_period(d600, "roe_wa_q", 202401, date(2024, 6, 10)) == pytest.approx(0.10)
        assert _query_pit_period(d600, "roe_wa_q", 202401, date(2024, 6, 11)) == pytest.approx(0.11)
        assert _query_pit_period(d600, "roe_wa_q", 202401, date(2024, 8, 15)) == pytest.approx(0.11)
        assert _query_pit_period(d600, "roe_wa_q", 202401, date(2024, 8, 16)) == pytest.approx(0.12)


# ---------------------------------------------------------------------------
# 4. Input validation & fail-loud error handling
# ---------------------------------------------------------------------------


class TestValidationAndErrorHandling:
    def test_per_share_raw_without_raw_suffix_raises_and_writes_nothing(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31))
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period=202401,
                        ann_date=date(2024, 4, 25),
                        field="eps",  # missing _raw suffix!
                        metric_kind="per_share_raw",
                        value=0.75,
                    )
                ]
            ),
        )

        out_dir = tmp_path / "out"
        with pytest.raises(QuantError) as exc_info:
            export_qlib_financial(store, out_dir, as_of_date=date(2024, 5, 10))
        assert exc_info.value.code == CFG_INVALID
        assert not (out_dir / "financial").exists()

    @pytest.mark.parametrize(
        "corrupt_kwargs",
        [
            {"value": float("nan")},
            {"value": float("inf")},
            {"report_period": 202405, "report_period_end": date(2024, 3, 31)},
            {"report_period": 202402, "report_period_end": date(2024, 3, 31)},
            {
                "report_period": 202401,
                "report_period_end": date(2024, 3, 31),
                "ann_date": date(2024, 3, 15),
            },
            {"report_period": 202401, "ann_date": None},
            {"metric_kind": "unknown_kind"},
            {"instrument_id": "INVALID_CODE"},
        ],
    )
    def test_corrupt_pit_visible_rows_raise_data_quality_blocker(
        self, tmp_path: Path, corrupt_kwargs: dict[str, Any]
    ) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31))
        store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(**corrupt_kwargs)]),
        )

        with pytest.raises(QuantError) as exc_info:
            export_qlib_financial(store, tmp_path / "out", as_of_date=date(2024, 6, 1))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

    def test_conflicting_metric_kind_and_output_field_collision_rejected(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31))

        # Conflicting metric_kind for the same field -> DATA_QUALITY_BLOCKER
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period=202401,
                        ann_date=date(2024, 4, 25),
                        field="revenue",
                        metric_kind="flow_ytd",
                        value=100.0,
                    ),
                    _make_fin_row(
                        report_period=202402,
                        ann_date=date(2024, 8, 22),
                        field="revenue",
                        metric_kind="stock_point",
                        value=200.0,
                    ),
                ]
            ),
        )
        with pytest.raises(QuantError) as exc_kind:
            export_qlib_financial(store, tmp_path / "out1", as_of_date=date(2024, 9, 1))
        assert exc_kind.value.code == DATA_QUALITY_BLOCKER

        # Output field collision: flow_ytd "rev" produces "rev_sq_q" colliding with ratio "rev_sq"
        store2 = DataStore(tmp_path / "store2")
        _write_weekday_calendar(store2, date(2024, 1, 2), date(2024, 12, 31))
        store2.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period=202401,
                        ann_date=date(2024, 4, 25),
                        field="rev",
                        metric_kind="flow_ytd",
                        value=100.0,
                    ),
                    _make_fin_row(
                        report_period=202401,
                        ann_date=date(2024, 4, 25),
                        field="rev_sq",
                        metric_kind="ratio",
                        value=0.5,
                    ),
                ]
            ),
        )
        with pytest.raises(QuantError) as exc_coll:
            export_qlib_financial(store2, tmp_path / "out2", as_of_date=date(2024, 9, 1))
        assert exc_coll.value.code == CFG_INVALID


# ---------------------------------------------------------------------------
# 5. Byte-for-byte PIT future-mutation invariance & stale/empty cleanup
# ---------------------------------------------------------------------------


class TestPitInvarianceAndStaleCleanup:
    def test_byte_for_byte_pit_invariance_under_future_mutations(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "store")
        holidays = {date(2024, 10, d) for d in range(1, 8)}
        _write_weekday_calendar(
            store,
            date(2023, 1, 1),
            date(2025, 6, 30),
            holidays=holidays,
        )

        base_rows = [
            _make_fin_row(report_period=202301, ann_date=date(2023, 4, 25), value=100.0),
            _make_fin_row(report_period=202304, ann_date=date(2024, 3, 28), value=500.0),
            _make_fin_row(report_period=202401, ann_date=date(2024, 4, 25), value=120.0),
            _make_fin_row(report_period=202402, ann_date=date(2024, 8, 22), value=260.0),
            _make_fin_row(
                report_period=202402,
                ann_date=date(2024, 8, 22),
                field="roe_wa",
                metric_kind="ratio",
                value=0.09,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(base_rows))

        as_of = date(2024, 9, 30)
        _seed_financial_qa(store, [as_of])
        out_before = tmp_path / "out_before"
        export_qlib_financial(store, out_before, as_of_date=as_of, ann_date_shift_sessions=1)
        snap_before = _snapshot_tree_bytes(out_before / "financial")
        assert len(snap_before) > 0

        # Mutate canonical store with future records:
        # 1) Restatement announced ON 2024-09-30 -> shifts to 2024-10-08 > as_of!
        # 2) Restatement announced on 2024-10-15 for 2024Q1
        # 3) Brand-new 2024Q3 and 2024Q4 reports
        # 4) Brand-new instrument announced after as_of
        future_rows = [
            _make_fin_row(
                report_period=202402,
                ann_date=date(2024, 9, 30),
                update_flag=1,
                value=999.0,
            ),
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 10, 15),
                update_flag=1,
                value=888.0,
            ),
            _make_fin_row(
                report_period=202403,
                ann_date=date(2024, 10, 28),
                value=400.0,
            ),
            _make_fin_row(
                report_period=202404,
                ann_date=date(2025, 3, 28),
                value=600.0,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202402,
                ann_date=date(2024, 10, 10),
                field="roe_wa",
                metric_kind="ratio",
                value=0.15,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(future_rows))

        # Mutating financial_pit bumps generation -> stale until re-checked.
        with pytest.raises(QuantError) as exc_stale:
            export_qlib_financial(
                store,
                tmp_path / "out_after_stale",
                as_of_date=as_of,
                ann_date_shift_sessions=1,
            )
        assert exc_stale.value.code == DATA_QUALITY_BLOCKER
        assert exc_stale.value.details["reason"] == "generation_mismatch"
        assert not (tmp_path / "out_after_stale").exists()

        _seed_financial_qa(store, [as_of], checked_at=_FIXED_NOW + timedelta(days=1))
        out_after = tmp_path / "out_after"
        export_qlib_financial(store, out_after, as_of_date=as_of, ann_date_shift_sessions=1)
        snap_after = _snapshot_tree_bytes(out_after / "financial")
        assert snap_after == snap_before

    def test_stale_directory_pruning_casing_normalization_and_empty_export_cleanup(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "store")
        _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31))

        rows = [
            _make_fin_row(
                instrument_id="XSHG:600000",
                report_period=202401,
                ann_date=date(2024, 4, 25),
                field="roe_wa",
                metric_kind="ratio",
                value=0.05,
            ),
            _make_fin_row(
                instrument_id="XSHE:000001",
                report_period=202402,
                ann_date=date(2024, 8, 22),
                field="roe_wa",
                metric_kind="ratio",
                value=0.08,
            ),
        ]
        store.write_canonical("financial_pit", pd.DataFrame(rows))
        _seed_financial_qa(store, [date(2024, 5, 1), date(2024, 9, 1)])

        out_dir = tmp_path / "qlib_out"
        # Create sibling features/ marker to prove financial exporter never touches it
        features_marker = out_dir / "features" / "sh600000" / "close.day.bin"
        features_marker.parent.mkdir(parents=True, exist_ok=True)
        features_marker.write_bytes(b"daily-marker")

        # 1) First export at 2024-09-01 writes both sh600000 and sz000001
        res1 = export_qlib_financial(store, out_dir, as_of_date=date(2024, 9, 1))
        assert res1.instrument_count == 2
        assert (out_dir / "financial" / "sh600000" / "roe_wa_q.data").is_file()
        assert (out_dir / "financial" / "sz000001" / "roe_wa_q.data").is_file()

        # Plant extraneous file, stale symbol dir, loose file, and legacy uppercase dir
        (out_dir / "financial" / "sh600000" / "obsolete_q.data").write_bytes(b"stale")
        # Two-step rename sh600000 -> SH600000 to verify Windows NTFS legacy casing normalization
        tmp_upper = out_dir / "financial" / "_tmp_case"
        (out_dir / "financial" / "sh600000").rename(tmp_upper)
        tmp_upper.rename(out_dir / "financial" / "SH600000")
        stale_dir = out_dir / "financial" / "sh600999"
        stale_dir.mkdir(parents=True, exist_ok=True)
        (stale_dir / "roe_wa_q.data").write_bytes(b"stale-sym")
        (out_dir / "financial" / "stray.txt").write_text("stray", encoding="utf-8")

        # 2) Re-export at earlier as_of_date=2024-05-01 -> only sh600000 qualifies
        res2 = export_qlib_financial(store, out_dir, as_of_date=date(2024, 5, 1))
        assert res2.instrument_count == 1
        assert sorted(p.name for p in (out_dir / "financial").iterdir()) == ["sh600000"]
        assert sorted(p.name for p in (out_dir / "financial" / "sh600000").iterdir()) == [
            "roe_wa_q.data",
            "roe_wa_q.index",
        ]
        assert features_marker.read_bytes() == b"daily-marker"

        # 3) Re-export at 2024-04-01 -> zero qualifying records -> financial/ directory removed!
        res3 = export_qlib_financial(store, out_dir, as_of_date=date(2024, 4, 1))
        assert res3.instrument_count == 0
        assert res3.series_count == 0
        assert res3.record_count == 0
        assert res3.series_metadata == {}
        assert res3.files_written == []
        assert not (out_dir / "financial").exists()
        assert features_marker.read_bytes() == b"daily-marker"

        # 4) Empty canonical financial_pit table also cleanly removes any pre-existing financial/
        empty_store = DataStore(tmp_path / "empty_store")
        _write_weekday_calendar(empty_store, date(2024, 1, 2), date(2024, 12, 31))
        residual = out_dir / "financial" / "sh600000" / "leftover_q.data"
        residual.parent.mkdir(parents=True, exist_ok=True)
        residual.write_bytes(b"leftover")

        res4 = export_qlib_financial(empty_store, out_dir, as_of_date=date(2024, 12, 31))
        assert res4.instrument_count == 0
        assert not (out_dir / "financial").exists()
        assert features_marker.read_bytes() == b"daily-marker"


# ---------------------------------------------------------------------------
# 6. Shared financial Layer 1 QA gate contract at the standalone public seam
# ---------------------------------------------------------------------------


_QA_AS_OF = date(2024, 5, 10)


def _make_standalone_qa_store(
    tmp_path: Path,
    name: str,
    *,
    rows: list[dict[str, Any]] | None = None,
) -> DataStore:
    store = DataStore(tmp_path / name)
    _write_weekday_calendar(store, date(2024, 1, 2), date(2024, 12, 31), seed_qa=False)
    if rows is None:
        rows = [
            _make_fin_row(
                report_period=202401,
                ann_date=date(2024, 4, 25),
                field="roe_wa",
                metric_kind="ratio",
                value=0.05,
            )
        ]
    if rows:
        store.write_canonical("financial_pit", pd.DataFrame(rows))
    return store


class TestStandaloneFinancialQaGate:
    def test_blocked_qa_blocks_with_require_qa_passed_true_and_false(
        self, tmp_path: Path
    ) -> None:
        store = _make_standalone_qa_store(tmp_path, "store_blocked")
        _seed_financial_qa(store, [_QA_AS_OF], status="blocked")

        for require_qa in (True, False):
            out_dir = tmp_path / f"out_blocked_{require_qa}"
            with pytest.raises(QuantError) as exc_info:
                export_qlib_financial(
                    store,
                    out_dir,
                    as_of_date=_QA_AS_OF,
                    require_qa_passed=require_qa,
                )
            assert exc_info.value.code == DATA_QUALITY_BLOCKER
            assert exc_info.value.details["scope"] == "financial_pit"
            assert exc_info.value.details["status"] == "blocked"
            assert not out_dir.exists()

    def test_missing_qa_blocks_by_default_and_allows_unverified_with_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = _make_standalone_qa_store(tmp_path, "store_missing")

        with pytest.raises(QuantError) as exc_missing:
            export_qlib_financial(store, tmp_path / "out_missing", as_of_date=_QA_AS_OF)
        assert exc_missing.value.code == DATA_QUALITY_BLOCKER
        assert exc_missing.value.details["scope"] == "financial_pit"

        with caplog.at_level(logging.WARNING, logger="qw.data.qlib_financial_export"):
            res = export_qlib_financial(
                store,
                tmp_path / "out_unverified",
                as_of_date=_QA_AS_OF,
                require_qa_passed=False,
            )
        assert res.instrument_count > 0
        assert any("financial_pit" in rec.message for rec in caplog.records)

    def test_unexpected_status_always_blocks(self, tmp_path: Path) -> None:
        store = _make_standalone_qa_store(tmp_path, "store_unexpected")
        store.append_quality_log(
            pd.DataFrame(
                [
                    {
                        "trade_date": _QA_AS_OF,
                        "layer": "layer1",
                        "scope": "financial_pit",
                        "status": "mystery",
                        "blocker_count": 0,
                        "warning_count": 0,
                        "checked_at": _FIXED_NOW,
                        "available_at": _FIXED_NOW,
                        "availability_basis": "observed",
                        "report_uri": None,
                    }
                ]
            )
        )

        for require_qa in (True, False):
            out_dir = tmp_path / f"out_unexpected_{require_qa}"
            with pytest.raises(QuantError) as exc_info:
                export_qlib_financial(
                    store,
                    out_dir,
                    as_of_date=_QA_AS_OF,
                    require_qa_passed=require_qa,
                )
            assert exc_info.value.code == DATA_QUALITY_BLOCKER
            assert exc_info.value.details["scope"] == "financial_pit"
            assert exc_info.value.details["status"] == "mystery"
            assert not out_dir.exists()

    def test_exact_end_wins_latest_le_used_and_future_records_ignored(
        self, tmp_path: Path
    ) -> None:
        # Exact resolved_end pass overrides an older blocked record; future blocked ignored.
        store_exact = _make_standalone_qa_store(tmp_path, "store_exact")
        _seed_financial_qa(store_exact, [date(2024, 5, 1)], status="blocked")
        _seed_financial_qa(
            store_exact,
            [_QA_AS_OF],
            status="pass",
            checked_at=_FIXED_NOW + timedelta(days=1),
        )
        _seed_financial_qa(
            store_exact,
            [date(2024, 5, 11)],
            status="blocked",
            checked_at=_FIXED_NOW + timedelta(days=2),
        )
        res_exact = export_qlib_financial(
            store_exact, tmp_path / "out_exact", as_of_date=_QA_AS_OF
        )
        assert res_exact.instrument_count > 0

        # No exact record: latest <= resolved_end (blocked) wins and blocks.
        store_latest = _make_standalone_qa_store(tmp_path, "store_latest")
        _seed_financial_qa(store_latest, [date(2024, 5, 1)], status="blocked")
        with pytest.raises(QuantError) as exc_latest:
            export_qlib_financial(
                store_latest, tmp_path / "out_latest", as_of_date=_QA_AS_OF
            )
        assert exc_latest.value.code == DATA_QUALITY_BLOCKER
        assert exc_latest.value.details["trade_date"] == date(2024, 5, 1).isoformat()

        # Future blocked record strictly after resolved_end is ignored.
        store_future = _make_standalone_qa_store(tmp_path, "store_future")
        _seed_financial_qa(store_future, [date(2024, 5, 1)], status="pass")
        _seed_financial_qa(store_future, [date(2024, 5, 11)], status="blocked")
        res_future = export_qlib_financial(
            store_future, tmp_path / "out_future", as_of_date=_QA_AS_OF
        )
        assert res_future.instrument_count > 0

    @pytest.mark.parametrize("qa_mode", ["blocked", "missing"])
    @pytest.mark.parametrize("row_mode", ["empty", "future_ann", "shifted_past_as_of"])
    def test_empty_or_all_filtered_rows_skip_gate_and_clean_stale_financial_dir(
        self,
        tmp_path: Path,
        qa_mode: str,
        row_mode: str,
    ) -> None:
        if row_mode == "empty":
            rows: list[dict[str, Any]] = []
        elif row_mode == "future_ann":
            rows = [
                _make_fin_row(
                    report_period=202401,
                    ann_date=date(2024, 5, 20),
                    field="roe_wa",
                    metric_kind="ratio",
                    value=0.05,
                )
            ]
        else:
            # ann_date == as_of shifts +1 open session past as_of and is filtered out.
            rows = [
                _make_fin_row(
                    report_period=202401,
                    ann_date=_QA_AS_OF,
                    field="roe_wa",
                    metric_kind="ratio",
                    value=0.05,
                )
            ]
        store = _make_standalone_qa_store(
            tmp_path,
            f"store_skip_{qa_mode}_{row_mode}",
            rows=rows,
        )
        if qa_mode == "blocked":
            _seed_financial_qa(store, [_QA_AS_OF], status="blocked")

        out_dir = tmp_path / f"out_skip_{qa_mode}_{row_mode}"
        stale = out_dir / "financial" / "sh600000" / "stale_q.data"
        stale.parent.mkdir(parents=True)
        stale.write_bytes(b"stale-financial")
        sibling = out_dir / "features" / "sh600000" / "close.day.bin"
        sibling.parent.mkdir(parents=True)
        sibling.write_bytes(b"daily-marker")

        res = export_qlib_financial(
            store,
            out_dir,
            as_of_date=_QA_AS_OF,
            require_qa_passed=True,
        )
        assert res.instrument_count == 0
        assert res.series_count == 0
        assert res.record_count == 0
        assert res.series_metadata == {}
        assert res.files_written == []
        assert not (out_dir / "financial").exists()
        assert sibling.read_bytes() == b"daily-marker"

    def test_non_empty_invalid_data_raises_validation_error_before_gate_and_writes(
        self, tmp_path: Path
    ) -> None:
        store = _make_standalone_qa_store(
            tmp_path,
            "store_invalid",
            rows=[
                _make_fin_row(
                    report_period=202401,
                    ann_date=date(2024, 4, 25),
                    field="eps",  # per_share_raw missing required _raw suffix
                    metric_kind="per_share_raw",
                    value=0.75,
                )
            ],
        )
        _seed_financial_qa(store, [_QA_AS_OF], status="blocked")
        out_dir = tmp_path / "out_invalid"
        existing = out_dir / "financial" / "sh600000" / "keep_q.data"
        existing.parent.mkdir(parents=True)
        existing.write_bytes(b"keep")
        snapshot = _snapshot_tree_bytes(out_dir)

        with pytest.raises(QuantError) as exc_info:
            export_qlib_financial(
                store,
                out_dir,
                as_of_date=_QA_AS_OF,
                require_qa_passed=False,
            )
        assert exc_info.value.code == CFG_INVALID
        assert _snapshot_tree_bytes(out_dir) == snapshot

    def test_failed_gate_leaves_preexisting_output_tree_byte_for_byte_untouched(
        self, tmp_path: Path
    ) -> None:
        store = _make_standalone_qa_store(tmp_path, "store_untouched")
        _seed_financial_qa(store, [_QA_AS_OF], status="pass")
        out_dir = tmp_path / "out_existing"
        export_qlib_financial(store, out_dir, as_of_date=_QA_AS_OF)
        snapshot = _snapshot_tree_bytes(out_dir)
        assert snapshot

        _seed_financial_qa(
            store,
            [_QA_AS_OF],
            status="blocked",
            checked_at=_FIXED_NOW + timedelta(days=1),
        )
        with pytest.raises(QuantError) as exc_blocked:
            export_qlib_financial(
                store,
                out_dir,
                as_of_date=_QA_AS_OF,
                require_qa_passed=False,
            )
        assert exc_blocked.value.code == DATA_QUALITY_BLOCKER
        assert _snapshot_tree_bytes(out_dir) == snapshot


# ---------------------------------------------------------------------------
# Phase 1.6 / T1.6.6 (#85) — Physical Preflight, Friday Shift & Registry Gate
# ---------------------------------------------------------------------------


def _write_raw_fin_partition_typed(
    store: DataStore,
    *,
    partition_year: int,
    rows: list[dict[str, Any]],
    flag_type: Any,
) -> Path:
    import pyarrow as pa
    import pyarrow.parquet as pq

    part_path = store.canonical_path("financial_pit", year=partition_year)
    part_path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema(
        [
            ("instrument_id", pa.string()),
            ("report_period_end", pa.date32()),
            ("report_period", pa.int32()),
            ("ann_date", pa.date32()),
            ("update_flag", flag_type),
            ("report_type", pa.string()),
            ("statement", pa.string()),
            ("field", pa.string()),
            ("metric_kind", pa.string()),
            ("value", pa.float64()),
            ("source", pa.string()),
        ]
    )
    data = {name: [r.get(name) for r in rows] for name in schema.names}
    pq.write_table(pa.Table.from_pydict(data, schema=schema), part_path)
    return part_path


class TestPhase16FinancialExportPreflightAndGate:
    """T1.6.6 (#85): Friday shift=0 vs shift=1 update_flag clock, preflight, and registry gate."""

    @pytest.mark.parametrize("bad_int_flag", [2, -1, None])
    def test_friday_bad_integer_flag_blocks_shift0_and_next_open_but_not_friday_shift1(
        self, tmp_path: Path, bad_int_flag: int | None
    ) -> None:
        import pyarrow as pa

        from qw.data.qlib_financial_export import prepare_qlib_financial_export

        store = DataStore(tmp_path)
        friday = date(2024, 5, 10)
        monday = date(2024, 5, 13)
        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [
                    {"exchange": "XSHG", "trade_date": date(2024, 5, 9), "is_open": True},
                    {"exchange": "XSHG", "trade_date": friday, "is_open": True},
                    {"exchange": "XSHG", "trade_date": monday, "is_open": True},
                ]
            ),
        )
        _write_raw_fin_partition_typed(
            store,
            partition_year=2024,
            rows=[
                # Earlier valid row so shift=1 still has an exportable series
                _make_fin_row(
                    report_period=202304,
                    report_period_end=date(2023, 12, 31),
                    ann_date=date(2024, 4, 20),
                    field="roe_wa",
                    metric_kind="ratio",
                    value=0.10,
                    update_flag=0,
                ),
                # Friday disclosure with invalid integer flag (2 / -1 / NULL) inside int8 column
                {
                    **_make_fin_row(
                        report_period=202401,
                        report_period_end=date(2024, 3, 31),
                        ann_date=friday,
                        field="roe_wa",
                        metric_kind="ratio",
                        value=0.12,
                    ),
                    "update_flag": bad_int_flag,
                },
            ],
            flag_type=pa.int8(),
        )

        # Friday shift=0 sees the Friday row as effective -> DATA_QUALITY_BLOCKER
        with pytest.raises(QuantError) as exc_s0:
            prepare_qlib_financial_export(
                store, as_of_date=friday, ann_date_shift_sessions=0
            )
        assert exc_s0.value.code == DATA_QUALITY_BLOCKER

        # Friday shift=1 shifts Friday row to Monday -> excluded before value validation!
        prep_s1 = prepare_qlib_financial_export(
            store, as_of_date=friday, ann_date_shift_sessions=1
        )
        assert prep_s1.has_exportable_records is True
        assert prep_s1.record_count == 1

        # Monday shift=1 makes Friday row effective -> DATA_QUALITY_BLOCKER!
        with pytest.raises(QuantError) as exc_mon:
            prepare_qlib_financial_export(
                store, as_of_date=monday, ann_date_shift_sessions=1
            )
        assert exc_mon.value.code == DATA_QUALITY_BLOCKER

    @pytest.mark.parametrize(
        ("flag_type_name", "raw_val"),
        [("double", 1.0), ("bool", True)],
    )
    def test_friday_non_integer_physical_flag_blocks_both_shift0_and_shift1(
        self, tmp_path: Path, flag_type_name: str, raw_val: Any
    ) -> None:
        import pyarrow as pa

        from qw.data.qlib_financial_export import prepare_qlib_financial_export

        flag_type = pa.float64() if flag_type_name == "double" else pa.bool_()
        store = DataStore(tmp_path)
        friday = date(2024, 5, 10)
        monday = date(2024, 5, 13)
        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [
                    {"exchange": "XSHG", "trade_date": friday, "is_open": True},
                    {"exchange": "XSHG", "trade_date": monday, "is_open": True},
                ]
            ),
        )
        # File contains ONLY the not-yet-effective Friday announcement
        _write_raw_fin_partition_typed(
            store,
            partition_year=2024,
            rows=[
                {
                    **_make_fin_row(
                        report_period=202401,
                        report_period_end=date(2024, 3, 31),
                        ann_date=friday,
                        field="roe_wa",
                        metric_kind="ratio",
                        value=0.12,
                    ),
                    "update_flag": raw_val,
                }
            ],
            flag_type=flag_type,
        )

        # Physical column type MUST block BEFORE shift (both shift=0 and shift=1)!
        for shift in (0, 1):
            with pytest.raises(QuantError) as exc_info:
                prepare_qlib_financial_export(
                    store, as_of_date=friday, ann_date_shift_sessions=shift
                )
            assert exc_info.value.code == DATA_QUALITY_BLOCKER
            assert exc_info.value.details["column"] == "update_flag"

    def test_preshift_missing_report_period_and_misplaced_double_null_block_export(
        self, tmp_path: Path
    ) -> None:
        import pyarrow as pa

        from qw.data.qlib_financial_export import prepare_qlib_financial_export

        friday = date(2024, 5, 10)
        monday = date(2024, 5, 13)

        # Case 1: NULL report_period_end with Friday ann_date blocks even under shift=1
        store1 = DataStore(tmp_path / "s1")
        store1.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [
                    {"exchange": "XSHG", "trade_date": friday, "is_open": True},
                    {"exchange": "XSHG", "trade_date": monday, "is_open": True},
                ]
            ),
        )
        _write_raw_fin_partition_typed(
            store1,
            partition_year=2024,
            rows=[
                {
                    **_make_fin_row(ann_date=friday),
                    "report_period_end": None,
                    "report_period": None,
                }
            ],
            flag_type=pa.int8(),
        )
        with pytest.raises(QuantError) as exc_rpe:
            prepare_qlib_financial_export(
                store1, as_of_date=friday, ann_date_shift_sessions=1
            )
        assert exc_rpe.value.code == DATA_QUALITY_BLOCKER

        # Case 2: double-NULL misplaced in year=2099 blocks historical export
        store2 = DataStore(tmp_path / "s2")
        _write_raw_fin_partition_typed(
            store2,
            partition_year=2099,
            rows=[
                {
                    **_make_fin_row(),
                    "report_period_end": None,
                    "report_period": None,
                    "ann_date": None,
                }
            ],
            flag_type=pa.int8(),
        )
        with pytest.raises(QuantError) as exc_dn:
            prepare_qlib_financial_export(
                store2, as_of_date=friday, ann_date_shift_sessions=0
            )
        assert exc_dn.value.code == DATA_QUALITY_BLOCKER

    def test_enabled_gate_rejects_corrupt_or_missing_registry_even_allow_unverified(
        self, tmp_path: Path
    ) -> None:
        from qw.data.quality_evidence import policy_fingerprint

        store = _make_standalone_qa_store(tmp_path, "store_bad_reg")
        _seed_financial_qa(store, [_QA_AS_OF], status="pass")
        out_dir = tmp_path / "out_keep"
        export_qlib_financial(store, out_dir, as_of_date=_QA_AS_OF)
        snapshot = _snapshot_tree_bytes(out_dir)

        # Corrupt canonical_generations.parquet -> fails even with require_qa_passed=False
        gen_path = store.canonical_path("canonical_generations")
        gen_path.write_bytes(b"corrupt-registry")
        with pytest.raises(QuantError) as exc_corrupt:
            export_qlib_financial(
                store, out_dir, as_of_date=_QA_AS_OF, require_qa_passed=False
            )
        assert exc_corrupt.value.code == DATA_QUALITY_BLOCKER
        assert _snapshot_tree_bytes(out_dir) == snapshot

        # Missing registry after non-NULL generation evidence (even on another date/scope!)
        store2 = _make_standalone_qa_store(tmp_path, "store_missing_reg")
        store2.append_quality_log(
            QualityLogRecord(
                trade_date=date(2024, 5, 1),
                layer="layer1",
                scope="market",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=_FIXED_NOW,
                available_at=_FIXED_NOW,
                availability_basis="observed",
                data_generation=0,
                policy_fingerprint=policy_fingerprint("market"),
            )
        )
        store2.canonical_path("canonical_generations").unlink()
        with pytest.raises(QuantError) as exc_missing:
            export_qlib_financial(
                store2, out_dir, as_of_date=_QA_AS_OF, require_qa_passed=False
            )
        assert exc_missing.value.code == DATA_QUALITY_BLOCKER
        assert _snapshot_tree_bytes(out_dir) == snapshot

    def test_empty_standalone_financial_export_skips_bad_registry_and_cleans_only_financial_dir(
        self, tmp_path: Path
    ) -> None:
        store = _make_standalone_qa_store(tmp_path, "store_empty_bad_reg", rows=[])
        gen_path = store.canonical_path("canonical_generations")
        gen_path.write_bytes(b"corrupt-registry")

        out_dir = tmp_path / "out_empty_bad_reg"
        stale = out_dir / "financial" / "sh600000" / "old_q.data"
        stale.parent.mkdir(parents=True)
        stale.write_bytes(b"stale")
        root_keep = out_dir / "features" / "sh600000" / "close.day.bin"
        root_keep.parent.mkdir(parents=True)
        root_keep.write_bytes(b"keep-root")

        res = export_qlib_financial(
            store, out_dir, as_of_date=_QA_AS_OF, require_qa_passed=True
        )
        assert res.instrument_count == 0
        assert not (out_dir / "financial").exists()
        assert root_keep.read_bytes() == b"keep-root"
        # Corrupt registry untouched; fresh empty store also does NOT create registry
        assert gen_path.read_bytes() == b"corrupt-registry"

        # Fresh empty store (no canonical writes) MUST NOT have registry created by empty export
        store_fresh = DataStore(tmp_path / "store_empty_fresh")
        assert not store_fresh.canonical_path("canonical_generations").exists()
        export_qlib_financial(
            store_fresh,
            tmp_path / "out_fresh",
            as_of_date=_QA_AS_OF,
            ann_date_shift_sessions=0,
        )
        assert not store_fresh.canonical_path("canonical_generations").exists()

    @pytest.mark.parametrize("bad_rp", [None, 202405])
    def test_preshift_missing_or_invalid_report_period_blocks_even_under_shift1(
        self, tmp_path: Path, bad_rp: int | None
    ) -> None:
        import pyarrow as pa

        from qw.data.qlib_financial_export import prepare_qlib_financial_export

        friday = date(2024, 5, 10)
        monday = date(2024, 5, 13)
        store = DataStore(tmp_path)
        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [
                    {"exchange": "XSHG", "trade_date": friday, "is_open": True},
                    {"exchange": "XSHG", "trade_date": monday, "is_open": True},
                ]
            ),
        )
        _write_raw_fin_partition_typed(
            store,
            partition_year=2024,
            rows=[
                {
                    **_make_fin_row(
                        report_period_end=date(2024, 3, 31),
                        ann_date=friday,
                    ),
                    "report_period": bad_rp,
                }
            ],
            flag_type=pa.int8(),
        )
        with pytest.raises(QuantError) as exc_info:
            prepare_qlib_financial_export(
                store, as_of_date=friday, ann_date_shift_sessions=1
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

    def test_corrupt_evidence_seq_blocks_financial_export_even_allow_unverified(
        self, tmp_path: Path
    ) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        store = _make_standalone_qa_store(tmp_path, "store_bad_seq")
        _seed_financial_qa(store, [_QA_AS_OF], status="pass")
        out_dir = tmp_path / "out_keep"
        export_qlib_financial(store, out_dir, as_of_date=_QA_AS_OF)
        snapshot = _snapshot_tree_bytes(out_dir)

        qlog_path = store.canonical_path("quality_log")
        tbl = pq.read_table(qlog_path)
        # Duplicate the row with identical evidence_seq=1 to corrupt sequence uniqueness
        dup = pa.concat_tables([tbl, tbl])
        pq.write_table(dup, qlog_path)

        with pytest.raises(QuantError) as exc_info:
            export_qlib_financial(
                store, out_dir, as_of_date=_QA_AS_OF, require_qa_passed=False
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert _snapshot_tree_bytes(out_dir) == snapshot


