"""Repeatable opt-in Phase 1.6 performance benchmark (Issue #88 / T1.6.9).

Run from repository root:
    uv run --extra dev --extra viz python tests/viz/bench_phase16.py

This script is intentionally NOT named ``test_*.py`` so default ``pytest`` does
not collect it. It builds the exact frozen 9-table, 5,200-instrument, 20-session
fixture in a temporary directory (cleaned up in ``finally``), validates PIT ROE
selection semantics, and benchmarks the three target read-only viz queries:

1. All-industry cross-section aggregation (``I00``..``I39``)
2. ``I00`` price bubbles + top 50 rows sorted by circulating market cap + total count
3. ``I00`` ROE bubbles + top 50 rows sorted by circulating market cap + total count

Each group runs 1 warmup followed by 20 timed executions on an idle store.
p95 is defined as the 19th sorted timing (index 18) and MUST be ``< 1.0s`` for
all three groups.
"""

from __future__ import annotations

import ctypes
import json
import os
import platform
import shutil
import sys
import tempfile
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from qw.data.store import CANONICAL_SPECS
from qw.viz.queries import (
    query_industry_cross_section,
    query_industry_drilldown,
)

# Frozen benchmark parameters (docs/plans/p1.6-data-hardening-readiness-and-viz.md §3.3 / p1.6:351)
NUM_INSTRUMENTS = 5_200
NUM_INDUSTRIES = 40
NUM_SESSIONS = 20
FIRST_SESSION = date(2026, 3, 2)
LAST_SESSION = date(2026, 3, 27)
WARMUP_RUNS = 1
TIMED_RUNS = 20
P95_INDEX = 18  # 19th item in 0-based ascending sorted timings (1..20)
P95_TARGET_SECONDS = 1.0
ROW_GROUP_SIZE = 65_536
COMPRESSION = "zstd"

# Exact 21 canonical financial_pit fields with canonical (statement, field, metric_kind)
FINANCIAL_21_SPECS: tuple[tuple[str, str, str], ...] = (
    ("income", "revenue", "flow_ytd"),
    ("income", "oper_cost", "flow_ytd"),
    ("income", "oper_profit", "flow_ytd"),
    ("income", "net_profit", "flow_ytd"),
    ("income", "net_profit_attr", "flow_ytd"),
    ("fina_indicator", "net_profit_dedt", "flow_ytd"),
    ("cashflow", "ocf", "flow_ytd"),
    ("cashflow", "icf", "flow_ytd"),
    ("cashflow", "capex", "flow_ytd"),
    ("balancesheet", "total_assets", "stock_point"),
    ("balancesheet", "total_liab", "stock_point"),
    ("balancesheet", "total_equity", "stock_point"),
    ("balancesheet", "total_equity_incl_min_int", "stock_point"),
    ("balancesheet", "total_cur_assets", "stock_point"),
    ("balancesheet", "total_cur_liab", "stock_point"),
    ("balancesheet", "money_cap", "stock_point"),
    ("fina_indicator", "roe_wa", "ratio"),
    ("fina_indicator", "roa", "ratio"),
    ("fina_indicator", "gross_margin", "ratio"),
    ("fina_indicator", "net_margin", "ratio"),
    ("fina_indicator", "debt_to_assets", "ratio"),
)

QUARTERS_8: tuple[tuple[date, int], ...] = (
    (date(2024, 3, 31), 202401),
    (date(2024, 6, 30), 202402),
    (date(2024, 9, 30), 202403),
    (date(2024, 12, 31), 202404),
    (date(2025, 3, 31), 202501),
    (date(2025, 6, 30), 202502),
    (date(2025, 9, 30), 202503),
    (date(2025, 12, 31), 202504),
)


def _get_total_ram_gb() -> float | None:
    if sys.platform == "win32":
        class _MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        stat = _MemoryStatusEx()
        stat.dwLength = ctypes.sizeof(_MemoryStatusEx)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
            return round(stat.ullTotalPhys / (1024.0**3), 2)
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        return round((pages * page_size) / (1024.0**3), 2)
    except (AttributeError, ValueError, OSError):
        return None


def _build_sessions() -> list[date]:
    days: list[date] = []
    cur = FIRST_SESSION
    while cur <= LAST_SESSION:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    assert len(days) == NUM_SESSIONS, f"Expected {NUM_SESSIONS} sessions, got {len(days)}"
    assert days[0] == FIRST_SESSION and days[-1] == LAST_SESSION
    return days


def _write_canonical_sorted(
    root: Path,
    dataset: str,
    table: pa.Table,
    *,
    year: int | None = None,
) -> int:
    spec = CANONICAL_SPECS[dataset]
    sort_spec = [(col, "ascending") for col in spec.sort_columns]
    sorted_table = table.sort_by(sort_spec)

    canonical = root / "canonical"
    if spec.partitioned_by_year:
        assert year is not None
        path = canonical / dataset / f"year={year}" / "part.parquet"
    else:
        path = canonical / f"{dataset}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        sorted_table,
        path,
        compression=COMPRESSION,
        row_group_size=ROW_GROUP_SIZE,
    )
    return int(sorted_table.num_rows)


def build_frozen_fixture(root: Path) -> tuple[list[date], dict[str, int]]:
    """Build the exact frozen 9-table canonical Parquet fixture under ``root``."""
    sessions = _build_sessions()
    row_counts: dict[str, int] = {}

    # 5,200 fixed-index instruments
    indices = np.arange(NUM_INSTRUMENTS, dtype=np.int64)
    symbols: list[str] = []
    exchanges: list[str] = []
    instrument_ids: list[str] = []
    boards: list[str] = []
    industries: list[str] = []
    board_cycle = ("main", "main", "chinext", "star")

    for i in range(NUM_INSTRUMENTS):
        if i % 2 == 0:
            sym = f"{600000 + i:06d}"
            exch = "XSHG"
            inst = f"XSHG:{sym}"
        else:
            sym = f"{1 + i:06d}"
            exch = "XSHE"
            inst = f"XSHE:{sym}"
        symbols.append(sym)
        exchanges.append(exch)
        instrument_ids.append(inst)
        boards.append(board_cycle[i % len(board_cycle)])
        industries.append(f"I{i % NUM_INDUSTRIES:02d}")

    # 1. trade_cal (dual-exchange XSHG + XSHE x 20 open sessions = 40 rows)
    cal_exch = ["XSHG"] * NUM_SESSIONS + ["XSHE"] * NUM_SESSIONS
    cal_dates = sessions + sessions
    cal_open = [True] * (2 * NUM_SESSIONS)
    row_counts["trade_cal"] = _write_canonical_sorted(
        root,
        "trade_cal",
        pa.table(
            {"exchange": cal_exch, "trade_date": cal_dates, "is_open": cal_open},
            schema=CANONICAL_SPECS["trade_cal"].schema,
        ),
    )

    # 2. stock_basic (5,200 rows)
    list_date_arr = pa.array([date(2015, 1, 5)] * NUM_INSTRUMENTS, type=pa.date32())
    delist_arr = pa.array([None] * NUM_INSTRUMENTS, type=pa.date32())
    row_counts["stock_basic"] = _write_canonical_sorted(
        root,
        "stock_basic",
        pa.table(
            {
                "instrument_id": instrument_ids,
                "symbol": symbols,
                "exchange": exchanges,
                "board": boards,
                "list_status": ["L"] * NUM_INSTRUMENTS,
                "list_date": list_date_arr,
                "delist_date": delist_arr,
            },
            schema=CANONICAL_SPECS["stock_basic"].schema,
        ),
    )

    # 3. industry_map (5,200 rows -> I00..I39 via idx % 40)
    row_counts["industry_map"] = _write_canonical_sorted(
        root,
        "industry_map",
        pa.table(
            {
                "instrument_id": instrument_ids,
                "industry_l1": industries,
                "effective_from": pa.array([date(2020, 1, 1)] * NUM_INSTRUMENTS, type=pa.date32()),
                "effective_to": pa.array([None] * NUM_INSTRUMENTS, type=pa.date32()),
                "pit_quality": ["pit_exact"] * NUM_INSTRUMENTS,
                "source": ["tushare"] * NUM_INSTRUMENTS,
            },
            schema=CANONICAL_SPECS["industry_map"].schema,
        ),
    )

    # 4. namechange (ST history for idx % 20 == 0 -> 260 rows)
    st_indices = [i for i in range(NUM_INSTRUMENTS) if i % 20 == 0]
    row_counts["namechange"] = _write_canonical_sorted(
        root,
        "namechange",
        pa.table(
            {
                "instrument_id": [instrument_ids[i] for i in st_indices],
                "name": [f"*ST{i:04d}" for i in st_indices],
                "start_date": pa.array([date(2025, 6, 1)] * len(st_indices), type=pa.date32()),
                "end_date": pa.array([None] * len(st_indices), type=pa.date32()),
                "is_st": [True] * len(st_indices),
            },
            schema=CANONICAL_SPECS["namechange"].schema,
        ),
    )

    # 5. suspend (explicit suspensions on sessions 19 & 20; 52 suspended on session 20)
    susp_dates: list[date] = []
    susp_insts: list[str] = []
    susp_types: list[str] = []
    suspended_last_day: set[int] = set()
    for i in range(NUM_INSTRUMENTS):
        if i % 100 == 99:
            susp_dates.append(sessions[-1])
            susp_insts.append(instrument_ids[i])
            susp_types.append("S")
            suspended_last_day.add(i)
        elif i % 100 == 98:
            susp_dates.append(sessions[-2])
            susp_insts.append(instrument_ids[i])
            susp_types.append("S")
            susp_dates.append(sessions[-1])
            susp_insts.append(instrument_ids[i])
            susp_types.append("R")
    row_counts["suspend"] = _write_canonical_sorted(
        root,
        "suspend",
        pa.table(
            {
                "trade_date": pa.array(susp_dates, type=pa.date32()),
                "instrument_id": susp_insts,
                "suspend_type": susp_types,
                "source": ["tushare"] * len(susp_dates),
            },
            schema=CANONICAL_SPECS["suspend"].schema,
        ),
        year=2026,
    )

    # 6. daily, 7. daily_basic, 8. stk_limit (20 sessions x 5,200 instruments)
    inst_arr = np.array(instrument_ids, dtype=object)
    base_price = 10.0 + (indices % 200) * 0.25  # 10.0 .. 59.75
    base_mv = (2.0 + (indices % 150) * 1.5) * 1e9  # 2B .. 225.5B CNY
    base_pe = 8.0 + (indices % 80) * 0.75
    base_pb = 0.8 + (indices % 50) * 0.12

    daily_date_chunks: list[pa.Array] = []
    daily_inst_chunks: list[pa.Array] = []
    daily_open_chunks: list[np.ndarray] = []
    daily_high_chunks: list[np.ndarray] = []
    daily_low_chunks: list[np.ndarray] = []
    daily_close_chunks: list[np.ndarray] = []
    daily_pre_chunks: list[np.ndarray] = []
    daily_vol_chunks: list[np.ndarray] = []
    daily_turn_chunks: list[np.ndarray] = []

    db_date_chunks: list[pa.Array] = []
    db_inst_chunks: list[pa.Array] = []
    db_tr_chunks: list[np.ndarray] = []
    db_cmv_chunks: list[np.ndarray] = []
    db_tmv_chunks: list[np.ndarray] = []
    db_pe_chunks: list[np.ndarray] = []
    db_pb_chunks: list[np.ndarray] = []

    lim_date_chunks: list[pa.Array] = []
    lim_inst_chunks: list[pa.Array] = []
    lim_up_chunks: list[np.ndarray] = []
    lim_dn_chunks: list[np.ndarray] = []

    last_day_mask = np.array([i not in suspended_last_day for i in range(NUM_INSTRUMENTS)])
    prev_day_mask = np.array([(i % 100 != 98) for i in range(NUM_INSTRUMENTS)])

    for s_idx, s_date in enumerate(sessions):
        if s_idx == NUM_SESSIONS - 1:
            mask = last_day_mask
        elif s_idx == NUM_SESSIONS - 2:
            mask = prev_day_mask
        else:
            mask = np.ones(NUM_INSTRUMENTS, dtype=bool)

        active_idx = indices[mask]
        n_act = int(active_idx.size)
        pre_c = base_price[active_idx] * (1.0 + 0.002 * s_idx)
        ret = (((active_idx * 7 + s_idx * 13) % 19) - 9) * 0.005  # -4.5% .. +4.5%
        close_c = pre_c * (1.0 + ret)
        open_c = pre_c * (1.0 + ret * 0.4)
        high_c = np.maximum(open_c, close_c) * 1.01
        low_c = np.minimum(open_c, close_c) * 0.99
        up_lim = np.round(pre_c * 1.10, 2)
        dn_lim = np.round(pre_c * 0.90, 2)

        # Inject realistic limit-up / limit-down touches on final session
        if s_idx == NUM_SESSIONS - 1:
            lu_sel = (active_idx % 50) == 0
            ld_sel = (active_idx % 75) == 0
            high_c = np.where(lu_sel, up_lim, high_c)
            low_c = np.where(ld_sel, dn_lim, low_c)

        vol = (100_000 + (active_idx % 500) * 1_000).astype(np.int64)
        turn = close_c * vol

        d_arr = pa.array([s_date] * n_act, type=pa.date32())
        i_arr = pa.array(inst_arr[active_idx].tolist(), type=pa.string())

        daily_date_chunks.append(d_arr)
        daily_inst_chunks.append(i_arr)
        daily_open_chunks.append(open_c)
        daily_high_chunks.append(high_c)
        daily_low_chunks.append(low_c)
        daily_close_chunks.append(close_c)
        daily_pre_chunks.append(pre_c)
        daily_vol_chunks.append(vol)
        daily_turn_chunks.append(turn)

        cmv = base_mv[active_idx] * (1.0 + 0.002 * s_idx)
        tmv = cmv * 1.15
        pe = base_pe[active_idx] * (1.0 + ret)
        pb = base_pb[active_idx] * (1.0 + ret)
        tr = 0.005 + (active_idx % 40) * 0.0015

        db_date_chunks.append(d_arr)
        db_inst_chunks.append(i_arr)
        db_tr_chunks.append(tr)
        db_cmv_chunks.append(cmv)
        db_tmv_chunks.append(tmv)
        db_pe_chunks.append(pe)
        db_pb_chunks.append(pb)

        lim_date_chunks.append(d_arr)
        lim_inst_chunks.append(i_arr)
        lim_up_chunks.append(up_lim)
        lim_dn_chunks.append(dn_lim)

    total_daily = sum(len(c) for c in daily_date_chunks)
    row_counts["daily"] = _write_canonical_sorted(
        root,
        "daily",
        pa.table(
            {
                "trade_date": pa.concat_arrays(daily_date_chunks),
                "instrument_id": pa.concat_arrays(daily_inst_chunks),
                "open": pa.array(np.concatenate(daily_open_chunks), type=pa.float64()),
                "high": pa.array(np.concatenate(daily_high_chunks), type=pa.float64()),
                "low": pa.array(np.concatenate(daily_low_chunks), type=pa.float64()),
                "close": pa.array(np.concatenate(daily_close_chunks), type=pa.float64()),
                "pre_close": pa.array(np.concatenate(daily_pre_chunks), type=pa.float64()),
                "volume_shares": pa.array(np.concatenate(daily_vol_chunks), type=pa.int64()),
                "turnover_cny": pa.array(np.concatenate(daily_turn_chunks), type=pa.float64()),
                "source": pa.array(["tushare"] * total_daily, type=pa.string()),
            },
            schema=CANONICAL_SPECS["daily"].schema,
        ),
        year=2026,
    )

    row_counts["daily_basic"] = _write_canonical_sorted(
        root,
        "daily_basic",
        pa.table(
            {
                "trade_date": pa.concat_arrays(db_date_chunks),
                "instrument_id": pa.concat_arrays(db_inst_chunks),
                "turnover_rate": pa.array(np.concatenate(db_tr_chunks), type=pa.float64()),
                "circ_mv_cny": pa.array(np.concatenate(db_cmv_chunks), type=pa.float64()),
                "total_mv_cny": pa.array(np.concatenate(db_tmv_chunks), type=pa.float64()),
                "pe_ttm": pa.array(np.concatenate(db_pe_chunks), type=pa.float64()),
                "pb": pa.array(np.concatenate(db_pb_chunks), type=pa.float64()),
                "source": pa.array(["tushare"] * total_daily, type=pa.string()),
            },
            schema=CANONICAL_SPECS["daily_basic"].schema,
        ),
        year=2026,
    )

    row_counts["stk_limit"] = _write_canonical_sorted(
        root,
        "stk_limit",
        pa.table(
            {
                "trade_date": pa.concat_arrays(lim_date_chunks),
                "instrument_id": pa.concat_arrays(lim_inst_chunks),
                "up_limit": pa.array(np.concatenate(lim_up_chunks), type=pa.float64()),
                "down_limit": pa.array(np.concatenate(lim_dn_chunks), type=pa.float64()),
                "source": pa.array(["tushare"] * total_daily, type=pa.string()),
            },
            schema=CANONICAL_SPECS["stk_limit"].schema,
        ),
        year=2026,
    )

    # 9. financial_pit (exact frozen contract):
    # - 8 quarters (2024Q1..2025Q4) x 21 canonical fields first disclosure (update_flag=0)
    #   announced on sessions 2..9 (0-based indices 1..8) ascending by quarter.
    # - idx % 10 == 0 restates 2025Q4 roe_wa on session 12 (index 11), update_flag=1.
    # - idx % 10 == 1 restates 2025Q3 roe_wa on session 15 (index 14), update_flag=1.
    # - No other revisions. Partitioned by report_period_end year (year=2024, year=2025).
    fin_total = 0
    for target_year in (2024, 2025):
        year_quarters = [
            (q_idx, rpe, rp)
            for q_idx, (rpe, rp) in enumerate(QUARTERS_8)
            if rpe.year == target_year
        ]
        # Build vectorized arrays per quarter x 21 fields
        inst_parts: list[pa.Array] = []
        rpe_parts: list[pa.Array] = []
        rp_parts: list[pa.Array] = []
        ann_parts: list[pa.Array] = []
        uf_parts: list[pa.Array] = []
        rt_parts: list[pa.Array] = []
        stmt_parts: list[pa.Array] = []
        fld_parts: list[pa.Array] = []
        mk_parts: list[pa.Array] = []
        val_parts: list[np.ndarray] = []

        n_fields = len(FINANCIAL_21_SPECS)
        inst_rep = np.repeat(inst_arr, n_fields)
        stmt_tile = np.tile([s[0] for s in FINANCIAL_21_SPECS], NUM_INSTRUMENTS)
        fld_tile = np.tile([s[1] for s in FINANCIAL_21_SPECS], NUM_INSTRUMENTS)
        mk_tile = np.tile([s[2] for s in FINANCIAL_21_SPECS], NUM_INSTRUMENTS)
        idx_rep = np.repeat(indices, n_fields)
        f_idx_tile = np.tile(np.arange(n_fields, dtype=np.int64), NUM_INSTRUMENTS)

        roe_f_idx = next(
            k for k, (_, f, _) in enumerate(FINANCIAL_21_SPECS) if f == "roe_wa"
        )

        for q_idx, rpe, rp in year_quarters:
            n_q = NUM_INSTRUMENTS * n_fields
            ann_d = sessions[1 + q_idx]  # sessions 2..9 (0-based 1..8)
            base_vals = np.where(
                f_idx_tile == roe_f_idx,
                0.08 + (idx_rep % 40) * 0.002 + q_idx * 0.005,
                1e7 * (1.0 + f_idx_tile * 0.1 + q_idx * 0.05) + (idx_rep % 100) * 1e4,
            )
            inst_parts.append(pa.array(inst_rep.tolist(), type=pa.string()))
            rpe_parts.append(pa.array([rpe] * n_q, type=pa.date32()))
            rp_parts.append(pa.array(np.full(n_q, rp, dtype=np.int32), type=pa.int32()))
            ann_parts.append(pa.array([ann_d] * n_q, type=pa.date32()))
            uf_parts.append(pa.array(np.zeros(n_q, dtype=np.int8), type=pa.int8()))
            rt_parts.append(pa.array(["1"] * n_q, type=pa.string()))
            stmt_parts.append(pa.array(stmt_tile.tolist(), type=pa.string()))
            fld_parts.append(pa.array(fld_tile.tolist(), type=pa.string()))
            mk_parts.append(pa.array(mk_tile.tolist(), type=pa.string()))
            val_parts.append(base_vals.astype(np.float64))

        # Revisions belong strictly to year=2025 (2025Q4 and 2025Q3)
        if target_year == 2025:
            # idx % 10 == 0 restates 2025Q4 (q_idx=7) roe_wa on session 12 (index 11)
            rev0_idx = indices[indices % 10 == 0]
            n0 = int(rev0_idx.size)
            inst_parts.append(pa.array(inst_arr[rev0_idx].tolist(), type=pa.string()))
            rpe_parts.append(pa.array([date(2025, 12, 31)] * n0, type=pa.date32()))
            rp_parts.append(pa.array(np.full(n0, 202504, dtype=np.int32), type=pa.int32()))
            ann_parts.append(pa.array([sessions[11]] * n0, type=pa.date32()))
            uf_parts.append(pa.array(np.ones(n0, dtype=np.int8), type=pa.int8()))
            rt_parts.append(pa.array(["4"] * n0, type=pa.string()))
            stmt_parts.append(pa.array(["fina_indicator"] * n0, type=pa.string()))
            fld_parts.append(pa.array(["roe_wa"] * n0, type=pa.string()))
            mk_parts.append(pa.array(["ratio"] * n0, type=pa.string()))
            val_parts.append(
                (0.08 + (rev0_idx % 40) * 0.002 + 7 * 0.005 + 0.025).astype(np.float64)
            )

            # idx % 10 == 1 restates 2025Q3 (q_idx=6) roe_wa on session 15 (index 14)
            rev1_idx = indices[indices % 10 == 1]
            n1 = int(rev1_idx.size)
            inst_parts.append(pa.array(inst_arr[rev1_idx].tolist(), type=pa.string()))
            rpe_parts.append(pa.array([date(2025, 9, 30)] * n1, type=pa.date32()))
            rp_parts.append(pa.array(np.full(n1, 202503, dtype=np.int32), type=pa.int32()))
            ann_parts.append(pa.array([sessions[14]] * n1, type=pa.date32()))
            uf_parts.append(pa.array(np.ones(n1, dtype=np.int8), type=pa.int8()))
            rt_parts.append(pa.array(["4"] * n1, type=pa.string()))
            stmt_parts.append(pa.array(["fina_indicator"] * n1, type=pa.string()))
            fld_parts.append(pa.array(["roe_wa"] * n1, type=pa.string()))
            mk_parts.append(pa.array(["ratio"] * n1, type=pa.string()))
            val_parts.append(
                (0.08 + (rev1_idx % 40) * 0.002 + 6 * 0.005 + 0.050).astype(np.float64)
            )

        n_yr = sum(len(a) for a in inst_parts)
        fin_yr_rows = _write_canonical_sorted(
            root,
            "financial_pit",
            pa.table(
                {
                    "instrument_id": pa.concat_arrays(inst_parts),
                    "report_period_end": pa.concat_arrays(rpe_parts),
                    "report_period": pa.concat_arrays(rp_parts),
                    "ann_date": pa.concat_arrays(ann_parts),
                    "update_flag": pa.concat_arrays(uf_parts),
                    "report_type": pa.concat_arrays(rt_parts),
                    "statement": pa.concat_arrays(stmt_parts),
                    "field": pa.concat_arrays(fld_parts),
                    "metric_kind": pa.concat_arrays(mk_parts),
                    "value": pa.array(np.concatenate(val_parts), type=pa.float64()),
                    "source": pa.array(["tushare"] * n_yr, type=pa.string()),
                },
                schema=CANONICAL_SPECS["financial_pit"].schema,
            ),
            year=target_year,
        )
        row_counts[f"financial_pit_year={target_year}"] = fin_yr_rows
        fin_total += fin_yr_rows

    row_counts["financial_pit_total"] = fin_total
    return sessions, row_counts


def _run_timed_group(label: str, fn: Any) -> dict[str, Any]:
    # 1 warmup run (not timed)
    warmup_res = fn()
    timings: list[float] = []
    for _ in range(TIMED_RUNS):
        t0 = time.perf_counter()
        _ = fn()
        t1 = time.perf_counter()
        timings.append(t1 - t0)
    sorted_t = sorted(timings)
    p95 = sorted_t[P95_INDEX]
    p50 = sorted_t[len(sorted_t) // 2]
    return {
        "label": label,
        "warmup_res": warmup_res,
        "raw_timings_s": [round(x, 6) for x in timings],
        "p50_s": round(p50, 6),
        "p95_s": round(p95, 6),
        "min_s": round(sorted_t[0], 6),
        "max_s": round(sorted_t[-1], 6),
        "passed": p95 < P95_TARGET_SECONDS,
    }


def main() -> int:
    tmp_root = Path(tempfile.mkdtemp(prefix="qw_bench_p16_"))
    try:
        t_gen0 = time.perf_counter()
        sessions, row_counts = build_frozen_fixture(tmp_root)
        gen_seconds = time.perf_counter() - t_gen0
        cross_date = sessions[-1]

        # Sanity-check I01 (idx % 40 == 1 -> idx % 10 == 1): 2025Q3 restatement on
        # session 15 MUST NOT overwrite 2025Q4 first disclosure from session 9!
        i01_check = query_industry_drilldown(
            tmp_root,
            "I01",
            trade_date=cross_date,
            y_mode="roe",
            x_metric="pe_ttm",
            sort_by="circ_mv_cny",
            descending=True,
            page=1,
            page_size=50,
            today=cross_date,
        )
        assert i01_check.total_rows == NUM_INSTRUMENTS // NUM_INDUSTRIES
        for r in i01_check.rows:
            assert r.roe_report_period == 202504, (
                f"I01 {r.instrument_id} picked {r.roe_report_period} instead of 202504"
            )
            assert r.roe_effective_date == sessions[9]  # ann session 9 -> eff session 10

        # Group 1: All-industry cross-section aggregation (I00..I39)
        g1 = _run_timed_group(
            "1_all_industry_cross_section",
            lambda: query_industry_cross_section(
                tmp_root,
                trade_date=cross_date,
                today=cross_date,
            ),
        )
        res1 = g1.pop("warmup_res")
        assert len(res1.industries) == NUM_INDUSTRIES
        assert res1.industries[0].industry_l1 == "I00"
        assert res1.total_listed_count == NUM_INSTRUMENTS

        # Group 2: I00 price bubbles + top 50 rows sorted by circ_mv_cny DESC + total count
        g2 = _run_timed_group(
            "2_I00_price_bubbles_top50",
            lambda: query_industry_drilldown(
                tmp_root,
                "I00",
                trade_date=cross_date,
                y_mode="price",
                x_metric="pe_ttm",
                color_by="board",
                sort_by="circ_mv_cny",
                descending=True,
                page=1,
                page_size=50,
                today=cross_date,
            ),
        )
        res2 = g2.pop("warmup_res")
        assert res2.industry_l1 == "I00"
        assert res2.total_rows == NUM_INSTRUMENTS // NUM_INDUSTRIES
        assert len(res2.rows) == 50
        assert len(res2.bubbles) == res2.total_rows

        # Group 3: I00 ROE bubbles + top 50 rows sorted by circ_mv_cny DESC + total count
        g3 = _run_timed_group(
            "3_I00_roe_bubbles_top50",
            lambda: query_industry_drilldown(
                tmp_root,
                "I00",
                trade_date=cross_date,
                y_mode="roe",
                x_metric="pe_ttm",
                color_by="board",
                sort_by="circ_mv_cny",
                descending=True,
                page=1,
                page_size=50,
                today=cross_date,
            ),
        )
        res3 = g3.pop("warmup_res")
        assert res3.industry_l1 == "I00"
        assert res3.total_rows == NUM_INSTRUMENTS // NUM_INDUSTRIES
        assert len(res3.rows) == 50
        assert len(res3.bubbles) == res3.total_rows
        # Every I00 stock has idx % 40 == 0 -> idx % 10 == 0 -> 2025Q4 restatement on session 12
        # -> effective session 13 (sessions[12])
        for r in res3.rows:
            assert r.roe_report_period == 202504
            assert r.roe_effective_date == sessions[12]
            assert r.latest_roe is not None
            assert abs(r.latest_roe - (0.08 + 7 * 0.005 + 0.025)) < 1e-9

        # Prove read-only invariant even under full benchmark
        assert not (tmp_root / "qw.duckdb").exists()
        assert not (tmp_root / "run_meta.json").exists()

        report = {
            "environment": {
                "os": platform.platform(),
                "machine": platform.machine(),
                "processor": platform.processor(),
                "cpu_count": os.cpu_count(),
                "total_ram_gb": _get_total_ram_gb(),
                "python_version": platform.python_version(),
                "duckdb_version": duckdb.__version__,
                "pyarrow_version": pa.__version__,
            },
            "fixture": {
                "num_instruments": NUM_INSTRUMENTS,
                "num_industries": NUM_INDUSTRIES,
                "first_industry": res1.industries[0].industry_l1,
                "num_sessions": NUM_SESSIONS,
                "date_range": [FIRST_SESSION.isoformat(), LAST_SESSION.isoformat()],
                "cross_section_date": cross_date.isoformat(),
                "compression": COMPRESSION,
                "row_group_size": ROW_GROUP_SIZE,
                "generation_seconds": round(gen_seconds, 3),
                "row_counts": row_counts,
            },
            "benchmark_params": {
                "warmup_runs": WARMUP_RUNS,
                "timed_runs": TIMED_RUNS,
                "p95_definition": "19th sorted ascending timing (index 18)",
                "p95_target_seconds": P95_TARGET_SECONDS,
            },
            "results": [g1, g2, g3],
            "all_passed": bool(g1["passed"] and g2["passed"] and g3["passed"]),
        }
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["all_passed"] else 1
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
