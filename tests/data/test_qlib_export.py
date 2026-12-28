"""Offline unit, CLI, and Phase 1 E2E tests for Qlib export and qw data CLI (T1.6)."""

from __future__ import annotations

import json
import logging
import math
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

from qw.__main__ import main
from qw.core.calendar import TradingCalendar
from qw.core.config import RuntimePathsConfig, SourcesConfig, load_capabilities_manifest
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    DATA_SPOT_MISMATCH,
    SOURCE_AUTH_FAILED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, RunMeta
from qw.core.run_log import SHANGHAI_TZ
from qw.data.adjust import compute_holding_period_labels
from qw.data.cli import EXIT_BLOCKED, EXIT_FAILED, EXIT_OK
from qw.data.qlib_export import QLIB_FIELDS, export_qlib
from qw.data.sources import qmt_exporter_script as qmt_exporter
from qw.data.sources.base import DataSource
from qw.data.sources.qmt_export import QmtExportDataSource
from qw.data.store import DataStore
from qw.data.universe import UniversePolicy, build_universe


@pytest.fixture(autouse=True)
def _isolate_host_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent host environment variables from leaking into offline tests."""
    for var in (
        "TUSHARE_TOKEN",
        "QUANT_QMT_EXPORT_DIR",
        "QUANT_DATA_DIR",
        "QUANT_RUNS_DIR",
    ):
        monkeypatch.delenv(var, raising=False)


# ---------------------------------------------------------------------------
# Pure NumPy Qlib .day.bin reader (ZERO pyqlib dependency!)
# ---------------------------------------------------------------------------


def read_qlib_bin(path: Path) -> tuple[int, np.ndarray]:
    """Read a Qlib ``*.day.bin`` file using pure NumPy little-endian float32."""
    raw = np.fromfile(path, dtype="<f4")
    assert raw.size >= 1, f"empty Qlib bin file: {path}"
    start_idx_f = float(raw[0])
    assert start_idx_f.is_integer() and start_idx_f >= 0, (
        f"invalid start index {start_idx_f!r} in {path}"
    )
    return int(start_idx_f), raw[1:]


def read_instruments_txt(path: Path) -> list[tuple[str, str, str]]:
    """Parse tab-separated Qlib ``instruments/*.txt`` rows."""
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    rows: list[tuple[str, str, str]] = []
    for line in lines:
        parts = line.split("\t")
        assert len(parts) == 3, f"expected 3 tab-separated columns, got {parts!r}"
        rows.append((parts[0], parts[1], parts[2]))
    return rows


# ---------------------------------------------------------------------------
# Synthetic store builder for Qlib export tests
# ---------------------------------------------------------------------------

# 10 open A-share trading dates (Mon-Fri across two weeks in July 2026)
_CAL_DATES: list[date] = [
    date(2026, 7, 6),   # idx 0
    date(2026, 7, 7),   # idx 1
    date(2026, 7, 8),   # idx 2
    date(2026, 7, 9),   # idx 3
    date(2026, 7, 10),  # idx 4
    date(2026, 7, 13),  # idx 5
    date(2026, 7, 14),  # idx 6
    date(2026, 7, 15),  # idx 7
    date(2026, 7, 16),  # idx 8
    date(2026, 7, 17),  # idx 9
]


def _seed_qlib_export_store(store: DataStore) -> None:
    """Seed 6 synthetic A-share stocks covering SH/SZ/BJ, ex-div, delisted, ST, suspended."""
    # Trade calendar (include weekend closed days to verify only open days are exported)
    cal_rows = [
        {"exchange": "XSHG", "trade_date": d, "is_open": True} for d in _CAL_DATES
    ] + [
        {"exchange": "XSHG", "trade_date": date(2026, 7, 11), "is_open": False},
        {"exchange": "XSHG", "trade_date": date(2026, 7, 12), "is_open": False},
    ]
    store.write_canonical("trade_cal", pd.DataFrame(cal_rows))

    stock_basic = pd.DataFrame(
        [
            # 1. XSHG main board: normal + ex-dividend on idx 4 (2026-07-10)
            {
                "instrument_id": "XSHG:600000",
                "symbol": "600000",
                "exchange": "XSHG",
                "board": "main",
                "list_status": "L",
                "list_date": date(2020, 1, 2),
                "delist_date": None,
            },
            # 2. XSHE main board: suspended on idx 3 (2026-07-09) -> creates 2 tradable spans!
            {
                "instrument_id": "XSHE:000001",
                "symbol": "000001",
                "exchange": "XSHE",
                "board": "main",
                "list_status": "L",
                "list_date": date(2020, 1, 2),
                "delist_date": None,
            },
            # 3. XBSE (BSE): excluded from cn_tradable by default policy, included in all.txt
            {
                "instrument_id": "XBSE:430047",
                "symbol": "430047",
                "exchange": "XBSE",
                "board": "bse",
                "list_status": "L",
                "list_date": date(2021, 11, 15),
                "delist_date": None,
            },
            # 4. XSHG STAR board: delisted on 2026-07-13 (idx 5) -> active idx 0..4 only!
            {
                "instrument_id": "XSHG:688001",
                "symbol": "688001",
                "exchange": "XSHG",
                "board": "star",
                "list_status": "D",
                "list_date": date(2021, 1, 4),
                "delist_date": date(2026, 7, 13),
            },
            # 5. XSHE ChiNext: ST during [2026-07-08, 2026-07-14) (idx 2..5), unstamped on idx 6!
            {
                "instrument_id": "XSHE:300001",
                "symbol": "300001",
                "exchange": "XSHE",
                "board": "chinext",
                "list_status": "L",
                "list_date": date(2020, 6, 1),
                "delist_date": None,
            },
            # 6. XSHG main board: listed late (idx 5 = 2026-07-13) to test non-zero start_idx
            {
                "instrument_id": "XSHG:600519",
                "symbol": "600519",
                "exchange": "XSHG",
                "board": "main",
                "list_status": "L",
                "list_date": date(2026, 7, 13),
                "delist_date": None,
            },
        ]
    )
    store.write_canonical("stock_basic", stock_basic)

    # Namechange: XSHE:300001 is *ST during [2026-07-08, 2026-07-14)
    store.write_canonical(
        "namechange",
        pd.DataFrame(
            [
                {
                    "instrument_id": "XSHE:300001",
                    "name": "*ST创业测试",
                    "start_date": date(2026, 7, 8),
                    "end_date": date(2026, 7, 14),
                    "is_st": True,
                },
                {
                    "instrument_id": "XSHE:300001",
                    "name": "创业测试",
                    "start_date": date(2026, 7, 14),
                    "end_date": None,
                    "is_st": False,
                },
            ]
        ),
    )

    daily_rows: list[dict[str, Any]] = []
    adj_rows: list[dict[str, Any]] = []
    basic_rows: list[dict[str, Any]] = []

    for idx, td in enumerate(_CAL_DATES):
        # 1. XSHG:600000 — cash div 0.50 on idx 4 (2026-07-10), adj jumps from 2.0 to 2.10526316
        if idx < 4:
            raw_close = 10.00 + 0.10 * idx
            adj = 2.0
        else:
            raw_close = 9.80 + 0.10 * (idx - 4)
            adj = 2.0 * (10.30 / (10.30 - 0.50))  # ~2.10204082
        raw_open = round(raw_close - 0.05, 4)
        raw_high = round(raw_close + 0.15, 4)
        raw_low = round(raw_close - 0.15, 4)
        vol = 5_000_000
        vwap_raw = raw_close + 0.02
        turnover = vol * vwap_raw
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "open": raw_open,
                "high": raw_high,
                "low": raw_low,
                "close": raw_close,
                "pre_close": raw_open,
                "volume_shares": vol,
                "turnover_cny": turnover,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "adj_factor": adj,
                "source": "tushare",
            }
        )
        basic_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "turnover_rate": 0.015 + 0.001 * idx,
                "circ_mv_cny": 1.2e10 + 1e8 * idx,
                "total_mv_cny": 1.5e10,
                "pe_ttm": 8.5,
                "pb": 0.9,
                "source": "tushare",
            }
        )

        # 2. XSHE:000001 — suspended (missing bar) on idx 3 (2026-07-09)
        if idx != 3:
            p = 12.00 + 0.20 * idx
            vol_sz = 3_000_000
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "open": p - 0.10,
                    "high": p + 0.20,
                    "low": p - 0.20,
                    "close": p,
                    "pre_close": p - 0.10,
                    "volume_shares": vol_sz,
                    "turnover_cny": vol_sz * (p + 0.03),
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "adj_factor": 1.5,
                    "source": "tushare",
                }
            )
            basic_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "turnover_rate": 0.02,
                    "circ_mv_cny": 2.0e10,
                    "total_mv_cny": 2.2e10,
                    "pe_ttm": 10.0,
                    "pb": 1.1,
                    "source": "tushare",
                }
            )

        # 3. XBSE:430047 — BSE stock, active all 10 days (no daily_basic on idx 0 to test NaN)
        p_bj = 8.00 + 0.05 * idx
        vol_bj = 2_000_000
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XBSE:430047",
                "open": p_bj - 0.04,
                "high": p_bj + 0.10,
                "low": p_bj - 0.10,
                "close": p_bj,
                "pre_close": p_bj - 0.04,
                "volume_shares": vol_bj,
                "turnover_cny": vol_bj * p_bj,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XBSE:430047",
                "adj_factor": 1.25,
                "source": "tushare",
            }
        )
        if idx > 0:
            basic_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XBSE:430047",
                    "turnover_rate": 0.03,
                    "circ_mv_cny": 5.0e8,
                    "total_mv_cny": 8.0e8,
                    "pe_ttm": 15.0,
                    "pb": 2.0,
                    "source": "tushare",
                }
            )

        # 4. XSHG:688001 — delisted on 2026-07-13 (idx 5), so bars only on idx 0..4
        if idx < 5:
            p_del = 5.00 - 0.10 * idx
            vol_del = 4_000_000
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:688001",
                    "open": p_del + 0.02,
                    "high": p_del + 0.08,
                    "low": p_del - 0.08,
                    "close": p_del,
                    "pre_close": p_del + 0.02,
                    "volume_shares": vol_del,
                    "turnover_cny": vol_del * p_del,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:688001",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            )

        # 5. XSHE:300001 — ST during idx 2..5, normal on idx 0..1 and 6..9
        p_st = 20.00 + 0.10 * idx
        vol_st = 2_500_000
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHE:300001",
                "open": p_st - 0.10,
                "high": p_st + 0.25,
                "low": p_st - 0.25,
                "close": p_st,
                "pre_close": p_st - 0.10,
                "volume_shares": vol_st,
                "turnover_cny": vol_st * p_st,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHE:300001",
                "adj_factor": 3.0,
                "source": "tushare",
            }
        )

        # 6. XSHG:600519 — listed on idx 5 (2026-07-13), bars on idx 5..9
        if idx >= 5:
            p_new = 100.0 + 1.0 * (idx - 5)
            vol_new = 500_000
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600519",
                    "open": p_new - 0.5,
                    "high": p_new + 1.0,
                    "low": p_new - 1.0,
                    "close": p_new,
                    "pre_close": p_new - 0.5,
                    "volume_shares": vol_new,
                    "turnover_cny": vol_new * p_new,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600519",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            )

    store.write_canonical("daily", pd.DataFrame(daily_rows), source="tushare")
    store.write_canonical("adj_factor", pd.DataFrame(adj_rows), source="tushare")
    store.write_canonical("daily_basic", pd.DataFrame(basic_rows), source="tushare")
    store.write_canonical(
        "suspend",
        pd.DataFrame(
            [
                {
                    "trade_date": _CAL_DATES[3],
                    "instrument_id": "XSHE:000001",
                    "suspend_type": "S",
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )


# ---------------------------------------------------------------------------
# Slice 1: Unit tests for qw.data.qlib_export.export_qlib
# ---------------------------------------------------------------------------


def test_export_qlib_binary_format_casing_and_math_invariants(tmp_path: Path) -> None:
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    out_dir = tmp_path / "qlib_out"

    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
        exclude_boards=("bse",),
    )

    result = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
    )

    # 1. calendars/day.txt contains strictly the 10 open trading dates (no weekends)
    cal_lines = (out_dir / "calendars" / "day.txt").read_text(encoding="utf-8").splitlines()
    assert cal_lines == [d.isoformat() for d in _CAL_DATES]

    # 2. instruments/all.txt uses UPPERCASE Qlib symbols and INCLUDES delisted + BSE stocks
    all_rows = read_instruments_txt(out_dir / "instruments" / "all.txt")
    all_by_sym = {sym: (s, e) for sym, s, e in all_rows}
    assert set(all_by_sym) == {
        "BJ430047",
        "SH600000",
        "SH600519",
        "SH688001",
        "SZ000001",
        "SZ300001",
    }
    # Deterministic sorted order by Qlib symbol
    assert [sym for sym, _, _ in all_rows] == sorted(sym for sym, _, _ in all_rows)
    # Delisted stock SH688001 appears in all.txt for its active pre-delist span
    assert all_by_sym["SH688001"] == ("2026-07-06", "2026-07-10")
    assert all_by_sym["SH600519"] == ("2026-07-13", "2026-07-17")

    # 3. instruments/cn_tradable.txt uses UPPERCASE symbols with contiguous open-session spans
    tradable_rows = read_instruments_txt(out_dir / "instruments" / "cn_tradable.txt")
    tradable_by_sym: dict[str, list[tuple[str, str]]] = {}
    for sym, s, e in tradable_rows:
        tradable_by_sym.setdefault(sym, []).append((s, e))

    # BSE excluded by default policy
    assert "BJ430047" not in tradable_by_sym
    # SH600000 tradable all 10 days -> single contiguous span across weekend!
    assert tradable_by_sym["SH600000"] == [("2026-07-06", "2026-07-17")]
    # SZ000001 suspended on 2026-07-09 (idx 3) -> split into 2 contiguous spans!
    assert tradable_by_sym["SZ000001"] == [
        ("2026-07-06", "2026-07-08"),
        ("2026-07-10", "2026-07-17"),
    ]
    # SZ300001 was *ST during [2026-07-08, 2026-07-14) -> excluded during ST, included before/after!
    assert tradable_by_sym["SZ300001"] == [
        ("2026-07-06", "2026-07-07"),
        ("2026-07-14", "2026-07-17"),
    ]
    # Delisted stock SH688001 tradable before delist_date
    assert tradable_by_sym["SH688001"] == [("2026-07-06", "2026-07-10")]

    # 4. features/<symbol_lower>/<field>.day.bin uses LOWERCASE directories
    feature_dirs = sorted(p.name for p in (out_dir / "features").iterdir() if p.is_dir())
    assert feature_dirs == [
        "bj430047",
        "sh600000",
        "sh600519",
        "sh688001",
        "sz000001",
        "sz300001",
    ]
    for lower_dir in feature_dirs:
        for field in QLIB_FIELDS:
            assert (out_dir / "features" / lower_dir / f"{field}.day.bin").is_file()

    # 5. Pure NumPy readback on SH600000 (ex-dividend on idx 4):
    #    open/high/low/close / factor == raw OHLC (< 1e-5) AND vwap * volume == turnover_cny
    sh_dir = out_dir / "features" / "sh600000"
    idx_open, arr_open = read_qlib_bin(sh_dir / "open.day.bin")
    idx_high, arr_high = read_qlib_bin(sh_dir / "high.day.bin")
    idx_low, arr_low = read_qlib_bin(sh_dir / "low.day.bin")
    idx_close, arr_close = read_qlib_bin(sh_dir / "close.day.bin")
    idx_factor, arr_factor = read_qlib_bin(sh_dir / "factor.day.bin")
    idx_vol, arr_vol = read_qlib_bin(sh_dir / "volume.day.bin")
    idx_vwap, arr_vwap = read_qlib_bin(sh_dir / "vwap.day.bin")
    idx_turn, arr_turn = read_qlib_bin(sh_dir / "turn.day.bin")
    idx_cmv, arr_cmv = read_qlib_bin(sh_dir / "circ_mv.day.bin")

    assert (
        idx_open,
        idx_high,
        idx_low,
        idx_close,
        idx_factor,
        idx_vol,
        idx_vwap,
        idx_turn,
        idx_cmv,
    ) == (0, 0, 0, 0, 0, 0, 0, 0, 0)
    assert len(arr_close) == 10

    expected_raw_close = [
        10.00 + 0.10 * i if i < 4 else 9.80 + 0.10 * (i - 4) for i in range(10)
    ]
    reconstructed_open = arr_open / arr_factor
    reconstructed_high = arr_high / arr_factor
    reconstructed_low = arr_low / arr_factor
    reconstructed_raw = arr_close / arr_factor
    for i, exp_c in enumerate(expected_raw_close):
        assert abs(float(reconstructed_open[i]) - round(exp_c - 0.05, 4)) < 1e-5
        assert abs(float(reconstructed_high[i]) - round(exp_c + 0.15, 4)) < 1e-5
        assert abs(float(reconstructed_low[i]) - round(exp_c - 0.15, 4)) < 1e-5
        assert abs(float(reconstructed_raw[i]) - exp_c) < 1e-5
        expected_turnover = 5_000_000 * (exp_c + 0.02)
        reconstructed_turnover = float(arr_vwap[i]) * float(arr_vol[i])
        assert abs(reconstructed_turnover - expected_turnover) / expected_turnover < 1e-5
        assert abs(float(arr_turn[i]) - (0.015 + 0.001 * i)) < 1e-5
        assert abs(float(arr_cmv[i]) - (1.2e10 + 1e8 * i)) / (1.2e10 + 1e8 * i) < 1e-5

    # 6. Pure NumPy readback on SZ000001 (suspended on idx 3 -> NaN inside span!)
    sz_dir = out_dir / "features" / "sz000001"
    sz_start, sz_close = read_qlib_bin(sz_dir / "close.day.bin")
    assert sz_start == 0
    assert len(sz_close) == 10
    assert math.isnan(float(sz_close[3]))
    assert not math.isnan(float(sz_close[2]))
    assert not math.isnan(float(sz_close[4]))

    # 7. Pure NumPy readback on SH600519 (listed at idx 5 -> start_calendar_index == 5!)
    new_dir = out_dir / "features" / "sh600519"
    new_start, new_close = read_qlib_bin(new_dir / "close.day.bin")
    assert new_start == 5
    assert len(new_close) == 5
    assert abs(float(new_close[0]) - 100.0) < 1e-5
    assert abs(float(new_close[4]) - 104.0) < 1e-5

    # 8. Pure NumPy readback on BJ430047 (missing daily_basic on idx 0 -> NaN turn/circ_mv)
    bj_dir = out_dir / "features" / "bj430047"
    _, bj_turn = read_qlib_bin(bj_dir / "turn.day.bin")
    _, bj_cmv = read_qlib_bin(bj_dir / "circ_mv.day.bin")
    assert math.isnan(float(bj_turn[0]))
    assert math.isnan(float(bj_cmv[0]))
    assert abs(float(bj_turn[1]) - 0.03) < 1e-5
    assert abs(float(bj_cmv[1]) - 5.0e8) / 5.0e8 < 1e-5

    # 9. export_manifest.json schema and values
    manifest_raw = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["schema_version"] == "1.0"
    assert manifest_raw["start_date"] == "2026-07-06"
    assert manifest_raw["end_date"] == "2026-07-17"
    assert manifest_raw["calendar_days"] == 10
    assert manifest_raw["instrument_count_all"] == 6
    assert manifest_raw["instrument_count_tradable"] == 5
    assert manifest_raw["source_data_dir"] == str(store.root)
    assert set(manifest_raw["fields"]) == set(QLIB_FIELDS)
    exported_dt = datetime.fromisoformat(manifest_raw["exported_at"])
    assert exported_dt.utcoffset() == SHANGHAI_TZ.utcoffset(None)
    assert result.manifest.calendar_days == 10


def test_export_qlib_pit_invariance_against_future_mutations(tmp_path: Path) -> None:
    """Mutating daily / adj_factor / daily_basic at trade_date > end must not alter output."""
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)

    cutoff = _CAL_DATES[4]  # 2026-07-10
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
        exclude_boards=("bse",),
    )

    out_before = tmp_path / "qlib_before"
    export_qlib(store, out_before, start=_CAL_DATES[0], end=cutoff, universe_policy=policy)

    # Mutate future data (idx 5..9 > cutoff) aggressively
    future_daily = pd.DataFrame(
        [
            {
                "trade_date": _CAL_DATES[5],
                "instrument_id": "XSHG:600000",
                "open": 999.0,
                "high": 1000.0,
                "low": 998.0,
                "close": 999.5,
                "pre_close": 999.0,
                "volume_shares": 99_000_000,
                "turnover_cny": 99_000_000 * 999.5,
                "source": "tushare",
            }
        ]
    )
    future_adj = pd.DataFrame(
        [
            {
                "trade_date": _CAL_DATES[5],
                "instrument_id": "XSHG:600000",
                "adj_factor": 99.0,
                "source": "tushare",
            }
        ]
    )
    store.write_canonical("daily", future_daily, source="tushare")
    store.write_canonical("adj_factor", future_adj, source="tushare")

    out_after = tmp_path / "qlib_after"
    export_qlib(store, out_after, start=_CAL_DATES[0], end=cutoff, universe_policy=policy)

    # Byte-for-byte identical calendars, instruments, and all feature .day.bin files!
    for rel in (
        Path("calendars/day.txt"),
        Path("instruments/all.txt"),
        Path("instruments/cn_tradable.txt"),
    ):
        assert (out_before / rel).read_bytes() == (out_after / rel).read_bytes()

    before_bins = sorted(
        p.relative_to(out_before) for p in (out_before / "features").rglob("*.bin")
    )
    after_bins = sorted(p.relative_to(out_after) for p in (out_after / "features").rglob("*.bin"))
    assert before_bins == after_bins
    for rel_bin in before_bins:
        assert (out_before / rel_bin).read_bytes() == (out_after / rel_bin).read_bytes()


def test_export_qlib_zero_volume_row_sets_vwap_nan_and_validates_date_range(
    tmp_path: Path,
) -> None:
    store = DataStore(tmp_path / "data_store")
    cal = TradingCalendar([date(2026, 7, 6), date(2026, 7, 7)])
    store.write_canonical(
        "trade_cal",
        pd.DataFrame(
            [
                {"exchange": "XSHG", "trade_date": date(2026, 7, 6), "is_open": True},
                {"exchange": "XSHG", "trade_date": date(2026, 7, 7), "is_open": True},
            ]
        ),
    )
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.8,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
                {
                    "trade_date": date(2026, 7, 7),
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.8,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10100.0,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 2.0,
                    "source": "tushare",
                },
                {
                    "trade_date": date(2026, 7, 7),
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 2.0,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )

    with pytest.raises(QuantError) as exc_info:
        export_qlib(store, tmp_path / "bad_out", start=date(2026, 7, 8), end=date(2026, 7, 6))
    assert exc_info.value.code == CFG_INVALID

    out_dir = tmp_path / "ok_out"
    export_qlib(store, out_dir, calendar=cal)
    _, vwap_arr = read_qlib_bin(out_dir / "features" / "sh600000" / "vwap.day.bin")
    _, vol_arr = read_qlib_bin(out_dir / "features" / "sh600000" / "volume.day.bin")
    assert math.isnan(float(vwap_arr[0]))
    assert float(vol_arr[0]) == 0.0
    assert abs(float(vwap_arr[1]) - 20.2) < 1e-5
    assert abs(float(vol_arr[1]) - 500.0) < 1e-5


# ---------------------------------------------------------------------------
# Offline synthetic DataSource & QMT ContextInfo helpers for CLI & E2E tests
# ---------------------------------------------------------------------------


def _load_all_run_metas(runs_dir: Path) -> list[RunMeta]:
    metas = [
        RunMeta.model_validate_json(p.read_text(encoding="utf-8"))
        for p in runs_dir.glob("*/run_meta.json")
    ]
    return sorted(metas, key=lambda m: (m.started_at, m.finished_at, m.run_id))


class _FakeQmtContextInfo:
    """Offline stand-in for QMT built-in ContextInfo."""

    def __init__(
        self,
        *,
        sector_stocks: dict[str, list[str]],
        instrument_details: dict[str, dict[str, Any]],
        market_data: dict[str, Any],
        version: str = "QMT-3.6.e2e",
    ) -> None:
        self._sector_stocks = sector_stocks
        self._instrument_details = instrument_details
        self._market_data = market_data
        self.version = version
        self.registered_timers: list[tuple[str, str, str, str]] = []

    def run_time(
        self,
        func_name: str,
        time_interval: str,
        start_time: str,
        time_zone: str = "SH",
    ) -> None:
        self.registered_timers.append((func_name, time_interval, start_time, time_zone))

    def get_stock_list_in_sector(self, sector_name: str) -> list[str]:
        return list(self._sector_stocks.get(sector_name, []))

    def get_instrumentdetail(self, code: str) -> dict[str, Any]:
        return dict(self._instrument_details.get(code, {}))

    def get_market_data_ex(
        self,
        fields: list[str],
        stock_code: list[str],
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
    ) -> dict[str, Any]:
        assert dividend_type == "none"
        return {code: self._market_data[code] for code in stock_code if code in self._market_data}

    def get_full_tick(self, stock_code: list[str]) -> dict[str, dict[str, Any]]:
        return {}


class _SyntheticPrimarySource:
    """Offline synthetic Tushare-compatible DataSource covering all Phase 1 datasets."""

    name: str = "tushare"
    sdk_version: str = "synthetic-1.0"

    def __init__(
        self,
        *,
        trade_cal: pd.DataFrame,
        stock_basic: pd.DataFrame,
        namechange: pd.DataFrame,
        daily: pd.DataFrame,
        adj_factor: pd.DataFrame,
        daily_basic: pd.DataFrame,
        stk_limit: pd.DataFrame,
        suspend: pd.DataFrame,
        dividend: pd.DataFrame,
        industry_map: pd.DataFrame,
        fail_auth_message: str | None = None,
    ) -> None:
        self._trade_cal = trade_cal
        self._stock_basic = stock_basic
        self._namechange = namechange
        self._daily = daily
        self._adj_factor = adj_factor
        self._daily_basic = daily_basic
        self._stk_limit = stk_limit
        self._suspend = suspend
        self._dividend = dividend
        self._industry_map = industry_map
        self._fail_auth_message = fail_auth_message

    def _maybe_fail_auth(self) -> None:
        if self._fail_auth_message is not None:
            raise QuantError(code=SOURCE_AUTH_FAILED, message=self._fail_auth_message)

    def probe(self) -> dict[str, EndpointCapability]:
        self._maybe_fail_auth()
        now = datetime(2026, 7, 15, 15, 30, tzinfo=SHANGHAI_TZ)
        return {
            ds: EndpointCapability(status="verified", verified_at=now, note="offline ok")
            for ds in (
                "trade_cal",
                "stock_basic",
                "namechange",
                "daily",
                "adj_factor",
                "daily_basic",
                "stk_limit",
                "suspend",
                "dividend",
                "industry_map",
            )
        }

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._trade_cal.loc[
            (self._trade_cal["trade_date"] >= start) & (self._trade_cal["trade_date"] <= end)
        ].reset_index(drop=True)

    def fetch_stock_basic(self) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._stock_basic.copy()

    def fetch_namechange(self) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._namechange.copy()

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._daily.loc[self._daily["trade_date"] == trade_date].reset_index(drop=True)

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._adj_factor.loc[
            self._adj_factor["trade_date"] == trade_date
        ].reset_index(drop=True)

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._daily_basic.loc[
            self._daily_basic["trade_date"] == trade_date
        ].reset_index(drop=True)

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._stk_limit.loc[
            self._stk_limit["trade_date"] == trade_date
        ].reset_index(drop=True)

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._suspend.loc[self._suspend["trade_date"] == trade_date].reset_index(drop=True)

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        self._maybe_fail_auth()
        if self._dividend.empty:
            return self._dividend.copy()
        return self._dividend.loc[
            (self._dividend["ex_date"] >= start) & (self._dividend["ex_date"] <= end)
        ].reset_index(drop=True)

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="index_daily not seeded")

    def fetch_industry_map(self) -> pd.DataFrame:
        self._maybe_fail_auth()
        return self._industry_map.copy()

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="tushare has no spot snapshot")


class _SyntheticAkshareSource:
    """Offline synthetic AKShare DataSource for spot reconciliation fallback & probe."""

    name: str = "akshare"
    sdk_version: str = "synthetic-ak-1.0"

    def __init__(self, spot_df: pd.DataFrame) -> None:
        self._spot_df = spot_df
        self.spot_calls: int = 0

    def probe(self) -> dict[str, EndpointCapability]:
        now = datetime(2026, 7, 15, 15, 30, tzinfo=SHANGHAI_TZ)
        return {
            "market_spot": EndpointCapability(
                status="verified", verified_at=now, note="offline akshare spot ok"
            ),
            "industry_map": EndpointCapability(
                status="verified", verified_at=now, note="offline akshare industry ok"
            ),
        }

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        self.spot_calls += 1
        return self._spot_df.copy()

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unused in test")

    def fetch_stock_basic(self) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_namechange(self) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")

    def fetch_industry_map(self) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="unsupported")


def _build_e2e_dataset() -> tuple[list[date], dict[str, pd.DataFrame]]:
    """Create 8 trading days x (7 scenario + 15 control = 22) synthetic stocks.

    Having 22 stocks keeps single-stock suspension/delisting drops (1/22 = 4.5%)
    within the real production ``config/sources.yaml`` 5% coverage threshold.
    """
    cal_dates = _CAL_DATES[:8]  # 2026-07-06 (idx 0) .. 2026-07-15 (idx 7)
    trade_cal = pd.DataFrame(
        [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in cal_dates]
        + [
            {"exchange": "XSHG", "trade_date": date(2026, 7, 11), "is_open": False},
            {"exchange": "XSHG", "trade_date": date(2026, 7, 12), "is_open": False},
        ]
    )

    control_ids = [f"XSHG:600{101 + i:03d}" for i in range(15)]

    stock_basic_rows: list[dict[str, Any]] = [
        {
            "instrument_id": "XSHG:600000",
            "symbol": "600000",
            "exchange": "XSHG",
            "board": "main",
            "list_status": "L",
            "list_date": date(2020, 1, 2),
            "delist_date": None,
        },
        {
            "instrument_id": "XSHE:000001",
            "symbol": "000001",
            "exchange": "XSHE",
            "board": "main",
            "list_status": "L",
            "list_date": date(2020, 1, 2),
            "delist_date": None,
        },
        {
            "instrument_id": "XSHE:300001",
            "symbol": "300001",
            "exchange": "XSHE",
            "board": "chinext",
            "list_status": "L",
            "list_date": date(2020, 6, 1),
            "delist_date": None,
        },
        {
            "instrument_id": "XSHG:688001",
            "symbol": "688001",
            "exchange": "XSHG",
            "board": "star",
            "list_status": "D",
            "list_date": date(2021, 1, 4),
            "delist_date": date(2026, 7, 13),  # delisted on idx 5!
        },
        {
            "instrument_id": "XBSE:430047",
            "symbol": "430047",
            "exchange": "XBSE",
            "board": "bse",
            "list_status": "L",
            "list_date": date(2021, 11, 15),
            "delist_date": None,
        },
        {
            "instrument_id": "XSHG:600519",
            "symbol": "600519",
            "exchange": "XSHG",
            "board": "main",
            "list_status": "L",
            "list_date": date(2019, 1, 2),
            "delist_date": None,
        },
        {
            "instrument_id": "XSHE:000002",
            "symbol": "000002",
            "exchange": "XSHE",
            "board": "main",
            "list_status": "L",
            "list_date": date(2019, 1, 2),
            "delist_date": None,
        },
    ]
    for cid in control_ids:
        stock_basic_rows.append(
            {
                "instrument_id": cid,
                "symbol": cid.split(":")[1],
                "exchange": "XSHG",
                "board": "main",
                "list_status": "L",
                "list_date": date(2019, 1, 2),
                "delist_date": None,
            }
        )
    stock_basic = pd.DataFrame(stock_basic_rows)

    namechange = pd.DataFrame(
        [
            {
                "instrument_id": "XSHE:300001",
                "name": "*ST创测",
                "start_date": date(2026, 7, 8),   # idx 2
                "end_date": date(2026, 7, 13),    # idx 5 (unstamped!)
                "is_st": True,
            },
            {
                "instrument_id": "XSHE:300001",
                "name": "创测股份",
                "start_date": date(2026, 7, 13),
                "end_date": None,
                "is_st": False,
            },
        ]
    )

    # Cash dividend 0.50 CNY/share on XSHG:600000 at idx 4 (2026-07-10).
    # prev_close on idx 3 = 10.30 -> theoretical adj multiplier = 10.30 / (10.30 - 0.50).
    dividend = pd.DataFrame(
        [
            {
                "instrument_id": "XSHG:600000",
                "end_date": date(2025, 12, 31),
                "ann_date": date(2026, 7, 1),
                "record_date": date(2026, 7, 9),
                "ex_date": date(2026, 7, 10),
                "pay_date": date(2026, 7, 10),
                "div_listdate": None,
                "cash_div_per_share": 0.50,
                "bonus_ratio": 0.0,
                "source": "tushare",
            }
        ]
    )

    industry_map = pd.DataFrame(
        [
            {
                "instrument_id": inst,
                "industry_l1": ind,
                "effective_from": date(2020, 1, 1),
                "effective_to": None,
                "pit_quality": "pit_exact",
                "source": "tushare",
            }
            for inst, ind in (
                ("XSHG:600000", "银行"),
                ("XSHE:000001", "银行"),
                ("XSHE:300001", "电力设备"),
                ("XSHG:688001", "电子"),
                ("XBSE:430047", "机械设备"),
                ("XSHG:600519", "食品饮料"),
                ("XSHE:000002", "房地产"),
            )
        ]
    )

    daily_rows: list[dict[str, Any]] = []
    adj_rows: list[dict[str, Any]] = []
    basic_rows: list[dict[str, Any]] = []
    limit_rows: list[dict[str, Any]] = []
    suspend_rows: list[dict[str, Any]] = []

    for idx, td in enumerate(cal_dates):
        # 1. XSHG:600000 (ex-dividend on idx 4)
        if idx < 4:
            c = round(10.00 + 0.10 * idx, 4)
            adj = 2.0
        else:
            c = round(9.80 + 0.10 * (idx - 4), 4)
            adj = 2.0 * (10.30 / (10.30 - 0.50))
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "open": round(c - 0.05, 4),
                "high": round(c + 0.15, 4),
                "low": round(c - 0.15, 4),
                "close": c,
                "pre_close": round(c - 0.05, 4),
                "volume_shares": 5_000_000,
                "turnover_cny": 5_000_000 * c,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "adj_factor": adj,
                "source": "tushare",
            }
        )
        basic_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "turnover_rate": 0.018,
                "circ_mv_cny": 1.2e10,
                "total_mv_cny": 1.5e10,
                "pe_ttm": 8.0,
                "pb": 0.9,
                "source": "tushare",
            }
        )
        limit_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600000",
                "up_limit": round(c * 1.1, 2),
                "down_limit": round(c * 0.9, 2),
                "source": "tushare",
            }
        )

        # 2. XSHE:000001 (suspended on idx 3 = 2026-07-09)
        if idx == 3:
            suspend_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "suspend_type": "S",
                    "source": "tushare",
                }
            )
        else:
            p = round(12.00 + 0.10 * idx, 4)
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "open": round(p - 0.05, 4),
                    "high": round(p + 0.15, 4),
                    "low": round(p - 0.15, 4),
                    "close": p,
                    "pre_close": round(p - 0.05, 4),
                    "volume_shares": 4_000_000,
                    "turnover_cny": 4_000_000 * p,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "adj_factor": 1.5,
                    "source": "tushare",
                }
            )
            basic_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHE:000001",
                    "turnover_rate": 0.02,
                    "circ_mv_cny": 2.0e10,
                    "total_mv_cny": 2.2e10,
                    "pe_ttm": 9.5,
                    "pb": 1.0,
                    "source": "tushare",
                }
            )

        # 3. XSHE:300001 (ST on idx 2..4, unstamped on idx 5..7)
        p_st = round(20.00 + 0.10 * idx, 4)
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHE:300001",
                "open": round(p_st - 0.05, 4),
                "high": round(p_st + 0.20, 4),
                "low": round(p_st - 0.20, 4),
                "close": p_st,
                "pre_close": round(p_st - 0.05, 4),
                "volume_shares": 3_000_000,
                "turnover_cny": 3_000_000 * p_st,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHE:300001",
                "adj_factor": 1.2,
                "source": "tushare",
            }
        )

        # 4. XSHG:688001 (delisted on idx 5 = 2026-07-13, bars on idx 0..4)
        if idx < 5:
            p_del = round(5.00 - 0.05 * idx, 4)
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:688001",
                    "open": round(p_del + 0.02, 4),
                    "high": round(p_del + 0.08, 4),
                    "low": round(p_del - 0.08, 4),
                    "close": p_del,
                    "pre_close": round(p_del + 0.02, 4),
                    "volume_shares": 6_000_000,
                    "turnover_cny": 6_000_000 * p_del,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:688001",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            )

        # 5. XBSE:430047 (BSE)
        p_bj = round(8.00 + 0.05 * idx, 4)
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XBSE:430047",
                "open": round(p_bj - 0.04, 4),
                "high": round(p_bj + 0.10, 4),
                "low": round(p_bj - 0.10, 4),
                "close": p_bj,
                "pre_close": round(p_bj - 0.04, 4),
                "volume_shares": 4_000_000,
                "turnover_cny": 4_000_000 * p_bj,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XBSE:430047",
                "adj_factor": 1.25,
                "source": "tushare",
            }
        )

        # 6. XSHG:600519 (high liquidity control)
        p_mt = round(100.0 + 0.5 * idx, 4)
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600519",
                "open": round(p_mt - 0.2, 4),
                "high": round(p_mt + 0.8, 4),
                "low": round(p_mt - 0.8, 4),
                "close": p_mt,
                "pre_close": round(p_mt - 0.2, 4),
                "volume_shares": 800_000,
                "turnover_cny": 800_000 * p_mt,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHG:600519",
                "adj_factor": 4.0,
                "source": "tushare",
            }
        )

        # 7. XSHE:000002 (low ADV: 500,000 CNY/day < 20,000,000 default threshold!)
        p_low = round(5.00 + 0.02 * idx, 4)
        daily_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHE:000002",
                "open": round(p_low - 0.01, 4),
                "high": round(p_low + 0.05, 4),
                "low": round(p_low - 0.05, 4),
                "close": p_low,
                "pre_close": round(p_low - 0.01, 4),
                "volume_shares": 100_000,
                "turnover_cny": 100_000 * p_low,
                "source": "tushare",
            }
        )
        adj_rows.append(
            {
                "trade_date": td,
                "instrument_id": "XSHE:000002",
                "adj_factor": 1.0,
                "source": "tushare",
            }
        )

        # Control main-board stocks
        for c_idx, cid in enumerate(control_ids):
            p_ctrl = round(15.0 + 0.2 * c_idx + 0.05 * idx, 4)
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": cid,
                    "open": round(p_ctrl - 0.04, 4),
                    "high": round(p_ctrl + 0.12, 4),
                    "low": round(p_ctrl - 0.12, 4),
                    "close": p_ctrl,
                    "pre_close": round(p_ctrl - 0.04, 4),
                    "volume_shares": 1_000_000,
                    "turnover_cny": 1_000_000 * p_ctrl,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {"trade_date": td, "instrument_id": cid, "adj_factor": 1.0, "source": "tushare"}
            )

    return cal_dates, {
        "trade_cal": trade_cal,
        "stock_basic": stock_basic,
        "namechange": namechange,
        "daily": pd.DataFrame(daily_rows),
        "adj_factor": pd.DataFrame(adj_rows),
        "daily_basic": pd.DataFrame(basic_rows),
        "stk_limit": pd.DataFrame(limit_rows),
        "suspend": pd.DataFrame(suspend_rows),
        "dividend": dividend,
        "industry_map": industry_map,
    }


def _export_qmt_day_via_real_script(
    qmt_dir: Path,
    daily_df: pd.DataFrame,
    trade_date: date,
    *,
    close_override: dict[str, float] | None = None,
) -> None:
    """Use REAL ``qmt_exporter_script`` to write ``qmt_meta.json``, preopen, and daily CSV+.fin."""
    day_df = daily_df.loc[daily_df["trade_date"] == trade_date]
    date_compact = trade_date.strftime("%Y%m%d")
    overrides = close_override or {}

    codes: list[str] = []
    details: dict[str, dict[str, Any]] = {}
    market_data: dict[str, dict[str, dict[str, Any]]] = {}

    for rec in day_df.to_dict(orient="records"):
        inst_id = str(rec["instrument_id"])
        ex, code = inst_id.split(":")
        if ex == "XBSE":
            continue  # Matches default ["沪深A股"] sector
        suffix = "SH" if ex == "XSHG" else "SZ"
        qmt_code = f"{code}.{suffix}"
        codes.append(qmt_code)
        c_val = overrides.get(inst_id, float(rec["close"]))
        h_val = max(float(rec["high"]), c_val)
        l_val = min(float(rec["low"]), c_val)
        vol_lots = int(rec["volume_shares"]) // 100
        details[qmt_code] = {
            "PreClose": float(rec["pre_close"]),
            "UpStopPrice": round(float(rec["pre_close"]) * 1.1, 2),
            "DownStopPrice": round(float(rec["pre_close"]) * 0.9, 2),
            "InstrumentStatus": 0,
        }
        market_data[qmt_code] = {
            date_compact: {
                "open": float(rec["open"]),
                "high": h_val,
                "low": l_val,
                "close": c_val,
                "volume": vol_lots,
                "amount": float(rec["turnover_cny"]),
                "preClose": float(rec["pre_close"]),
            }
        }

    cfg = {
        "export_dir": str(qmt_dir),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.e2e",
    }
    ctx = _FakeQmtContextInfo(
        sector_stocks={"沪深A股": codes},
        instrument_details=details,
        market_data=market_data,
    )
    qmt_exporter.init(ctx, config=cfg)
    qmt_exporter.export_preopen(ctx, trade_date=date_compact, config=cfg)
    qmt_exporter.export_daily(ctx, trade_date=date_compact, config=cfg)


# ---------------------------------------------------------------------------
# Slice 2: CLI subcommand unit & error/blocker tests
# ---------------------------------------------------------------------------


def test_cli_probe_wires_tushare_qmt_export_and_akshare_and_writes_run_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[-1]
    qmt_dir = tmp_path / "qmt_export"
    runs_dir = tmp_path / "runs"
    cap_out = tmp_path / "capabilities.yaml"

    _export_qmt_day_via_real_script(qmt_dir, tables["daily"], target_date)
    monkeypatch.setenv("QUANT_QMT_EXPORT_DIR", str(qmt_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)
    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].loc[tables["daily"]["trade_date"] == target_date])

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "qmt_export": QmtExportDataSource(
                config=cfg.qmt_export,
                export_dir=paths.qmt_export_dir,
                clock=lambda: now_dt,
            ),
            "akshare": ak,
        }

    rc = main(
        ["data", "probe", "--output", str(cap_out)],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc == 0
    assert cap_out.is_file()

    manifest = load_capabilities_manifest(cap_out)
    assert set(manifest.providers) == {"tushare", "qmt_export", "akshare"}
    assert manifest.providers["tushare"].datasets["daily"].status == "verified"
    assert manifest.providers["qmt_export"].datasets["daily"].status == "verified"
    assert manifest.providers["qmt_export"].datasets["market_spot"].status == "verified"
    assert manifest.providers["akshare"].datasets["market_spot"].status == "verified"

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].command == "qw data probe"
    assert metas[0].status == "success"
    assert str(cap_out) in metas[0].artifacts


def test_cli_check_prioritizes_qmt_export_and_falls_back_to_akshare(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[-1]
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    qmt_dir = tmp_path / "qmt_export"

    store = DataStore(data_dir)
    store.write_canonical("trade_cal", tables["trade_cal"])
    store.write_canonical("daily", tables["daily"], source="tushare")
    store.write_canonical("adj_factor", tables["adj_factor"], source="tushare")

    _export_qmt_day_via_real_script(qmt_dir, tables["daily"], target_date)
    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)
    day_spot = tables["daily"].loc[tables["daily"]["trade_date"] == target_date]
    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(day_spot)

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "qmt_export": QmtExportDataSource(
                config=cfg.qmt_export,
                export_dir=paths.qmt_export_dir,
                clock=lambda: now_dt,
            ),
            "akshare": ak,
        }

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    # Case A: QUANT_QMT_EXPORT_DIR available -> qmt_export used, AKShare NOT called
    monkeypatch.setenv("QUANT_QMT_EXPORT_DIR", str(qmt_dir))
    rc_qmt = main(
        ["data", "check", "--date", target_date.isoformat(), "--layer", "2"],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_qmt == 0
    assert ak.spot_calls == 0

    # Case B: QUANT_QMT_EXPORT_DIR unset -> automatically falls back to AKShare
    monkeypatch.delenv("QUANT_QMT_EXPORT_DIR", raising=False)
    rc_ak = main(
        ["data", "check", "--date", target_date.isoformat(), "--layer", "2"],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_ak == 0
    assert ak.spot_calls == 1

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 2
    assert all(m.status == "success" for m in metas)


def test_cli_check_blocks_on_layer1_blocker_and_layer2_spot_mismatch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[-1]
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    qmt_dir = tmp_path / "qmt_export"
    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)

    # 1. Corrupt Layer 1 (invert high < low on target_date)
    bad_daily = tables["daily"].copy()
    mask = (bad_daily["trade_date"] == target_date) & (bad_daily["instrument_id"] == "XSHG:600000")
    bad_daily.loc[mask, "high"] = 5.0
    bad_daily.loc[mask, "low"] = 20.0

    store = DataStore(data_dir)
    store.write_canonical("trade_cal", tables["trade_cal"])
    store.write_canonical("daily", bad_daily, source="tushare")
    store.write_canonical("adj_factor", tables["adj_factor"], source="tushare")

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].loc[tables["daily"]["trade_date"] == target_date])

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "qmt_export": QmtExportDataSource(
                config=cfg.qmt_export,
                export_dir=paths.qmt_export_dir,
                clock=lambda: now_dt,
            ),
            "akshare": ak,
        }

    rc_l1 = main(
        ["data", "check", "--date", target_date.isoformat(), "--layer", "1"],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_l1 != 0
    err_l1 = capsys.readouterr().err
    assert DATA_QUALITY_BLOCKER in err_l1

    metas_l1 = _load_all_run_metas(runs_dir)
    assert metas_l1[-1].status == "blocked"
    assert metas_l1[-1].error_code == DATA_QUALITY_BLOCKER

    # 2. Restore valid daily, but inject 0.05 CNY close mismatch into QMT snapshot (> 0.01 tol)
    store.write_canonical("daily", tables["daily"], source="tushare")
    _export_qmt_day_via_real_script(
        qmt_dir,
        tables["daily"],
        target_date,
        close_override={"XSHG:600000": 10.15},  # canonical close is 10.10 -> 0.05 diff!
    )
    monkeypatch.setenv("QUANT_QMT_EXPORT_DIR", str(qmt_dir))

    rc_l2 = main(
        ["data", "check", "--date", target_date.isoformat(), "--layer", "2"],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_l2 != 0
    err_l2 = capsys.readouterr().err
    assert DATA_SPOT_MISMATCH in err_l2

    metas_l2 = _load_all_run_metas(runs_dir)
    assert metas_l2[-1].status == "blocked"
    assert metas_l2[-1].error_code == DATA_SPOT_MISMATCH


def test_cli_redacts_tushare_token_on_auth_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    secret_token = "secret_tok_9876543210abcdef123456"
    runs_dir = tmp_path / "runs"
    data_dir = tmp_path / "data_store"

    monkeypatch.setenv("TUSHARE_TOKEN", secret_token)
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))

    failing_primary = _SyntheticPrimarySource(
        **tables,
        fail_auth_message=f"invalid token={secret_token}",
    )
    ak = _SyntheticAkshareSource(tables["daily"].head(1))

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": failing_primary,
            "qmt_export": QmtExportDataSource(config=cfg.qmt_export, export_dir=None),
            "akshare": ak,
        }

    rc = main(
        [
            "data",
            "sync",
            "--start",
            cal_dates[0].isoformat(),
            "--end",
            cal_dates[1].isoformat(),
            "--datasets",
            "stock_basic",
        ],
        source_factory=_factory,
    )
    assert rc != 0
    captured = capsys.readouterr()
    assert SOURCE_AUTH_FAILED in captured.err
    assert secret_token not in captured.err
    assert secret_token not in captured.out

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "failed"
    assert metas[0].error_code == SOURCE_AUTH_FAILED
    raw_meta_text = next(runs_dir.glob("*/run_meta.json")).read_text(encoding="utf-8")
    assert secret_token not in raw_meta_text


# ---------------------------------------------------------------------------
# Slice 3: Full Phase 1 Offline E2E Pipeline Test
# ---------------------------------------------------------------------------


def test_phase1_offline_e2e_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end offline Phase 1 verification:
    probe -> sync -> update -> check (QMT + AKShare fallback) -> PIT universe & labels
    -> export-qlib -> pure NumPy .day.bin readback.
    """
    cal_dates, tables = _build_e2e_dataset()
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    qmt_dir = tmp_path / "qmt_export"
    cap_path = tmp_path / "capabilities.yaml"
    qlib_dir = tmp_path / "qlib_cn_pit"

    last_day = cal_dates[-1]  # 2026-07-15 (idx 7)
    now_dt = datetime(2026, 7, 15, 15, 40, tzinfo=SHANGHAI_TZ)

    # 1. Produce real QMT atomic CSV+.fin export for last_day via qmt_exporter_script
    _export_qmt_day_via_real_script(qmt_dir, tables["daily"], last_day)

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
    monkeypatch.setenv("QUANT_QMT_EXPORT_DIR", str(qmt_dir))

    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].loc[tables["daily"]["trade_date"] == last_day])

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "qmt_export": QmtExportDataSource(
                config=cfg.qmt_export,
                export_dir=paths.qmt_export_dir,
                clock=lambda: now_dt,
            ),
            "akshare": ak,
        }

    # 2. qw data probe
    assert (
        main(
            ["data", "probe", "--output", str(cap_path)],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )
    cap_manifest = load_capabilities_manifest(cap_path)
    assert cap_manifest.providers["qmt_export"].datasets["market_spot"].status == "verified"

    # 3. qw data sync (days 0..6, auto Layer 1 writes quality_log.parquet!)
    assert (
        main(
            [
                "data",
                "sync",
                "--start",
                cal_dates[0].isoformat(),
                "--end",
                cal_dates[6].isoformat(),
            ],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )

    # 4. qw data update (day 7 incremental + auto Layer 1)
    assert (
        main(
            ["data", "update", "--date", last_day.isoformat()],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )

    # 5. qw data check --layer all (prioritizes qmt_export for Layer 2)
    assert (
        main(
            ["data", "check", "--date", last_day.isoformat(), "--layer", "all"],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )
    assert ak.spot_calls == 0

    # 6. qw data check --layer 2 with unavailable QMT dir -> fallback to AKShare
    monkeypatch.delenv("QUANT_QMT_EXPORT_DIR", raising=False)
    assert (
        main(
            ["data", "check", "--date", last_day.isoformat(), "--layer", "2"],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )
    assert ak.spot_calls == 1

    # 7. PIT universe & holding-period labels reading quality_log.parquet
    store = DataStore(data_dir)
    qlog = store.read_quality_log(layer="layer1", latest_only=True)
    assert set(qlog["trade_date"].tolist()) == set(cal_dates)
    assert (qlog["status"] == "pass").all()

    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=5_000_000.0,
        require_full_adv_window=False,
        exclude_boards=("bse",),
    )
    # On idx 3 (2026-07-09): XSHG:688001 is still in_research & tradable; XSHE:000001 suspended;
    # XSHE:300001 is *ST; XBSE:430047 excluded board; XSHE:000002 excluded low_adv!
    uni_d3 = build_universe(store, cal_dates[3], policy=policy).set_index("instrument_id")
    assert bool(uni_d3.loc["XSHG:688001", "in_research"]) is True
    assert bool(uni_d3.loc["XSHG:688001", "in_tradable"]) is True
    assert "suspended" in uni_d3.loc["XSHE:000001", "exclude_reasons"]
    assert "st" in uni_d3.loc["XSHE:300001", "exclude_reasons"]
    assert "excluded_board" in uni_d3.loc["XBSE:430047", "exclude_reasons"]
    assert "low_adv" in uni_d3.loc["XSHE:000002", "exclude_reasons"]

    # On idx 5 (2026-07-13): XSHG:688001 is delisted; XSHE:300001 unstamped & tradable!
    uni_d5 = build_universe(store, cal_dates[5], policy=policy).set_index("instrument_id")
    assert bool(uni_d5.loc["XSHG:688001", "in_research"]) is False
    assert bool(uni_d5.loc["XSHE:300001", "in_tradable"]) is True

    # Holding-period labels from decision_date=idx 1 (entry=idx 2, exit=idx 5 -> h=3):
    # - XSHG:600000 spans ex-dividend day idx 4 -> exact total return matches hand math
    # - XSHG:688001 delisted on idx 5 -> status == "delisted_early" (never 0 or dropped!)
    labels = compute_holding_period_labels(
        store,
        decision_date=cal_dates[1],
        holding_sessions=3,
    ).set_index("instrument_id")
    assert labels.loc["XSHG:600000", "status"] == "ok"
    assert labels.loc["XSHG:600000", "label_available_time"] is not None
    # entry (idx 2): raw_open = 10.15, adj = 2.0; exit (idx 5): raw_open = 9.85, adj = 2*(10.3/9.8)
    exp_ret_600000 = (9.85 * 2.0 * (10.30 / 9.80)) / (10.15 * 2.0) - 1.0
    assert abs(float(labels.loc["XSHG:600000", "gross_return"]) - exp_ret_600000) < 1e-9
    assert labels.loc["XSHG:688001", "status"] == "delisted_early"
    assert labels.loc["XSHG:688001", "terminal_date"] == cal_dates[4]

    # 8. qw data export-qlib -> pure NumPy readback verification
    assert (
        main(
            [
                "data",
                "export-qlib",
                "--output",
                str(qlib_dir),
                "--start",
                cal_dates[0].isoformat(),
                "--end",
                last_day.isoformat(),
                "--min-listed-sessions",
                "0",
                "--adv-window",
                "1",
                "--min-adv-cny",
                "5000000",
                "--no-full-adv-window",
            ],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )

    all_rows = read_instruments_txt(qlib_dir / "instruments" / "all.txt")
    all_syms = {sym for sym, _, _ in all_rows}
    assert {
        "BJ430047",
        "SH600000",
        "SH600519",
        "SH688001",
        "SZ000001",
        "SZ000002",
        "SZ300001",
    }.issubset(all_syms)
    assert len(all_syms) == 22

    tradable_rows = read_instruments_txt(qlib_dir / "instruments" / "cn_tradable.txt")
    tradable_by_sym: dict[str, list[tuple[str, str]]] = {}
    for sym, s, e in tradable_rows:
        tradable_by_sym.setdefault(sym, []).append((s, e))
    assert "BJ430047" not in tradable_by_sym
    assert "SZ000002" not in tradable_by_sym
    assert tradable_by_sym["SH688001"] == [("2026-07-06", "2026-07-10")]
    assert tradable_by_sym["SZ000001"] == [
        ("2026-07-06", "2026-07-08"),
        ("2026-07-10", "2026-07-15"),
    ]
    assert tradable_by_sym["SZ300001"] == [
        ("2026-07-06", "2026-07-07"),
        ("2026-07-13", "2026-07-15"),
    ]

    # Pure NumPy verification of close / factor == raw_close across ex-div day
    start_idx, close_arr = read_qlib_bin(qlib_dir / "features" / "sh600000" / "close.day.bin")
    _, factor_arr = read_qlib_bin(qlib_dir / "features" / "sh600000" / "factor.day.bin")
    assert start_idx == 0
    assert len(close_arr) == len(cal_dates)
    raw_600000 = (
        tables["daily"]
        .loc[tables["daily"]["instrument_id"] == "XSHG:600000"]
        .sort_values("trade_date")["close"]
        .tolist()
    )
    for i, exp_c in enumerate(raw_600000):
        assert abs(float(close_arr[i] / factor_arr[i]) - exp_c) < 1e-5

    # Every CLI invocation wrote a valid run_meta.json with status == "success"
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 6
    assert [m.command for m in metas] == [
        "qw data probe",
        "qw data sync",
        "qw data update",
        "qw data check",
        "qw data check",
        "qw data export-qlib",
    ]
    assert all(m.status == "success" for m in metas)


# ---------------------------------------------------------------------------
# Code-Review Round 1 Regression Tests (C1–C5, HV-1, A1–A3)
# ---------------------------------------------------------------------------


def test_export_qlib_default_policy_short_calendar_skips_warmup_without_crash(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """C1 (i): Fresh 10-day store with default UniversePolicy (min_listed_sessions=60)
    must not crash; skips unprovable warmup dates from cn_tradable.txt with warning.
    """
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    out_dir = tmp_path / "qlib_default"

    with caplog.at_level(logging.WARNING, logger="qw.data.qlib_export"):
        result = export_qlib(store, out_dir)

    assert result.manifest.calendar_days == 10
    assert result.manifest.instrument_count_all == 6
    assert result.manifest.instrument_count_tradable == 0
    assert result.manifest.tradable_warmup_skipped_days == 10
    assert read_instruments_txt(out_dir / "instruments" / "cn_tradable.txt") == []
    assert len(read_instruments_txt(out_dir / "instruments" / "all.txt")) == 6
    assert any("warmup" in rec.message.lower() for rec in caplog.records)

    manifest_raw = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["tradable_warmup_skipped_days"] == 10


def test_export_qlib_default_policy_exports_tradable_once_warmup_completes(
    tmp_path: Path,
) -> None:
    """C1 (ii): Store spanning > 60 open sessions with default UniversePolicy() skips
    warmup sessions 1..59 and populates cn_tradable.txt starting at session 60.
    """
    store = DataStore(tmp_path / "data_store")

    # Build 65 weekday open dates starting 2026-01-05
    open_dates: list[date] = []
    cur = date(2026, 1, 5)
    while len(open_dates) < 65:
        if cur.weekday() < 5:
            open_dates.append(cur)
        cur += timedelta(days=1)

    store.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in open_dates]),
    )
    store.write_canonical(
        "stock_basic",
        pd.DataFrame(
            [
                {
                    "instrument_id": "XSHG:600000",
                    "symbol": "600000",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2020, 1, 2),
                    "delist_date": None,
                }
            ]
        ),
    )
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.8,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 3_000_000,
                    "turnover_cny": 30_300_000.0,
                    "source": "tushare",
                }
                for d in open_dates
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 1.5,
                    "source": "tushare",
                }
                for d in open_dates
            ]
        ),
        source="tushare",
    )

    out_dir = tmp_path / "qlib_65d"
    result = export_qlib(store, out_dir)
    assert result.manifest.tradable_warmup_skipped_days == 59
    assert result.manifest.instrument_count_tradable == 1
    tradable_rows = read_instruments_txt(out_dir / "instruments" / "cn_tradable.txt")
    # 60th open session is open_dates[59] (0-based)
    assert tradable_rows == [("SH600000", open_dates[59].isoformat(), open_dates[-1].isoformat())]


def test_export_qlib_blocks_on_missing_or_non_positive_adj_factor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """C2: Missing or <= 0 adj_factor must raise DATA_QUALITY_BLOCKER and block CLI."""
    # Case A: Missing adj_factor for one exported bar
    store_missing = DataStore(tmp_path / "store_missing")
    store_missing.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": date(2026, 7, 6), "is_open": True}]),
    )
    store_missing.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.8,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10100.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )

    with pytest.raises(QuantError) as exc_missing:
        export_qlib(store_missing, tmp_path / "out_missing")
    assert exc_missing.value.code == DATA_QUALITY_BLOCKER
    assert exc_missing.value.details["affected_count"] == 1
    assert not (tmp_path / "out_missing" / "export_manifest.json").exists()

    # Case B: Non-positive (<= 0) adj_factor via direct call and CLI
    store_nonpos = DataStore(tmp_path / "store_nonpos")
    store_nonpos.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": date(2026, 7, 6), "is_open": True}]),
    )
    store_nonpos.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.8,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10100.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )
    store_nonpos.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 0.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )

    with pytest.raises(QuantError) as exc_nonpos:
        export_qlib(store_nonpos, tmp_path / "out_nonpos")
    assert exc_nonpos.value.code == DATA_QUALITY_BLOCKER

    runs_dir = tmp_path / "runs_nonpos"
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "store_nonpos"))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
    rc = main(["data", "export-qlib", "--output", str(tmp_path / "out_cli_nonpos")])
    assert rc == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "blocked"
    assert metas[0].error_code == DATA_QUALITY_BLOCKER


def test_export_qlib_prunes_stale_features_on_reexport(tmp_path: Path) -> None:
    """C3: Re-exporting an earlier date range into an existing output_dir removes stale
    feature directories and extraneous files so binaries stay aligned with calendars/day.txt.
    """
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    out_dir = tmp_path / "qlib_reexport"
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
        exclude_boards=("bse",),
    )

    # First export: full 10-day window (includes SH600519 listed on idx 5)
    export_qlib(store, out_dir, start=_CAL_DATES[0], end=_CAL_DATES[-1], universe_policy=policy)
    assert (out_dir / "features" / "sh600519").is_dir()

    # Drop an extraneous file inside a surviving symbol dir to verify cleanup
    stale_file = out_dir / "features" / "sh600000" / "obsolete.day.bin"
    stale_file.write_bytes(b"stale")

    # Second export: earlier cutoff at idx 4 (excludes SH600519!)
    export_qlib(store, out_dir, start=_CAL_DATES[0], end=_CAL_DATES[4], universe_policy=policy)
    assert not (out_dir / "features" / "sh600519").exists()
    assert not stale_file.exists()

    cal_lines = (out_dir / "calendars" / "day.txt").read_text(encoding="utf-8").splitlines()
    assert len(cal_lines) == 5
    start_idx, close_arr = read_qlib_bin(out_dir / "features" / "sh600000" / "close.day.bin")
    assert start_idx == 0
    assert len(close_arr) == 5


def test_export_qlib_rejects_naive_now_fn(tmp_path: Path) -> None:
    """C5/JC-8: Naive datetime returned by now_fn raises CFG_INVALID."""
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )
    with pytest.raises(QuantError) as exc_info:
        export_qlib(
            store,
            tmp_path / "qlib_naive",
            universe_policy=policy,
            now_fn=lambda: datetime(2026, 7, 17, 15, 30, 0),  # naive!
        )
    assert exc_info.value.code == CFG_INVALID
    assert "timezone-aware" in exc_info.value.message


@pytest.mark.parametrize(
    "extra_args",
    [
        ["--min-listed-sessions", "-1"],
        ["--adv-window", "0"],
        ["--min-adv-cny", "-10"],
        ["--min-adv-cny", "nan"],
        ["--min-adv-cny", "inf"],
        ["--exclude-boards", "bogus"],
        ["--exclude-boards", "star", "--include-all-boards"],
        ["--start", "not-a-date"],
        ["--end", "2026-99-99"],
    ],
)
def test_cli_export_qlib_invalid_args_record_cfg_invalid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    extra_args: list[str],
) -> None:
    """HV-1/C4/A3: Invalid policy, board, or date args must fail with CFG_INVALID."""
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    _seed_qlib_export_store(store)

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    rc = main(["data", "export-qlib", "--output", str(tmp_path / "qlib_out"), *extra_args])
    assert rc == EXIT_FAILED
    err_text = capsys.readouterr().err
    assert CFG_INVALID in err_text
    assert "trade_cal" not in err_text

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "failed"
    assert metas[0].error_code == CFG_INVALID


def test_cli_export_qlib_records_board_params_in_run_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A2: run_meta.json params include exclude_boards and include_all_boards."""
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    _seed_qlib_export_store(store)

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    rc = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(tmp_path / "qlib_out"),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--exclude-boards",
            "bse",
            "star",
        ]
    )
    assert rc == EXIT_OK
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].params["exclude_boards"] == ["bse", "star"]
    assert metas[0].params["include_all_boards"] is False


def test_cli_sync_blocks_on_layer1_without_duplicate_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A1/JC-7: qw data sync blocks with exit code 2 and deduplicated artifact paths."""
    cal_dates, tables = _build_e2e_dataset()
    bad_daily = tables["daily"].copy()
    # Corrupt OHLC on day 0 and day 1 so Layer 1 blocks both dates
    for bad_d in (cal_dates[0], cal_dates[1]):
        mask = (bad_daily["trade_date"] == bad_d) & (bad_daily["instrument_id"] == "XSHG:600000")
        bad_daily.loc[mask, "high"] = 2.0
        bad_daily.loc[mask, "low"] = 25.0

    corrupt_tables = {**tables, "daily": bad_daily}
    primary = _SyntheticPrimarySource(**corrupt_tables)
    ak = _SyntheticAkshareSource(bad_daily.head(1))
    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "qmt_export": QmtExportDataSource(config=cfg.qmt_export, export_dir=None),
            "akshare": ak,
        }

    runs_dir = tmp_path / "runs"
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "data_store"))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    rc = main(
        [
            "data",
            "sync",
            "--start",
            cal_dates[0].isoformat(),
            "--end",
            cal_dates[1].isoformat(),
        ],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "blocked"
    assert metas[0].error_code == DATA_QUALITY_BLOCKER
    assert len(metas[0].artifacts) == len(set(metas[0].artifacts))


def test_cli_update_blocks_on_layer1_and_skips_closed_day(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A1: qw data update blocks on Layer 1 blocker and skips closed non-trading days."""
    cal_dates, tables = _build_e2e_dataset()
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)

    store = DataStore(data_dir)
    store.write_canonical("trade_cal", tables["trade_cal"])

    # Corrupt day 0 daily in synthetic source so update triggers Layer 1 blocker
    bad_daily = tables["daily"].copy()
    mask = (bad_daily["trade_date"] == cal_dates[0]) & (bad_daily["instrument_id"] == "XSHG:600000")
    bad_daily.loc[mask, "high"] = 1.0
    bad_daily.loc[mask, "low"] = 30.0
    primary = _SyntheticPrimarySource(**{**tables, "daily": bad_daily})
    ak = _SyntheticAkshareSource(bad_daily.head(1))

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "qmt_export": QmtExportDataSource(config=cfg.qmt_export, export_dir=None),
            "akshare": ak,
        }

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    # 1. Closed Saturday (2026-07-11) skips Layer 1 and succeeds
    rc_closed = main(
        ["data", "update", "--date", "2026-07-11"],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_closed == EXIT_OK

    # 2. Corrupt open trading day blocks on Layer 1
    rc_bad = main(
        ["data", "update", "--date", cal_dates[0].isoformat()],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_bad == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err

    # 3. Invalid --date argument records CFG_INVALID
    rc_invalid = main(
        ["data", "update", "--date", "bad-date"],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_invalid == EXIT_FAILED
    assert CFG_INVALID in capsys.readouterr().err

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 3
    assert metas[0].status == "success"
    assert metas[1].status == "blocked"
    assert metas[1].error_code == DATA_QUALITY_BLOCKER
    assert metas[2].status == "failed"
    assert metas[2].error_code == CFG_INVALID


