"""Offline unit, CLI, and Phase 1 E2E tests for Qlib export and qw data CLI (T1.6)."""

from __future__ import annotations

import json
import logging
import math
import struct
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
from conftest import seed_layer1_qa_records

import qw.data.qlib_export as qlib_export_module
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
from qw.core.models import (
    EndpointCapability,
    QualityLogRecord,
    QualityScope,
    QualityStatus,
    RunMeta,
)
from qw.core.run_log import SHANGHAI_TZ
from qw.data.adjust import compute_holding_period_labels
from qw.data.cli import EXIT_BLOCKED, EXIT_FAILED, EXIT_OK
from qw.data.qlib_export import QLIB_FIELDS, export_qlib
from qw.data.qlib_financial_export import PER_SHARE_RAW_WARNING, export_qlib_financial
from qw.data.readiness import DataReadiness
from qw.data.sources._common import FINANCIAL_PIT_COLS, INDEX_DAILY_COLS
from qw.data.sources.base import DataSource
from qw.data.store import DataStore
from qw.data.universe import UniversePolicy, build_universe


@pytest.fixture(autouse=True)
def _isolate_host_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent host environment variables from leaking into offline tests."""
    for var in (
        "TUSHARE_TOKEN",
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


def _seed_layer1_qa(
    store: DataStore,
    dates: list[date],
    *,
    status: QualityStatus = "pass",
    checked_at: datetime | None = None,
    scope: QualityScope = "market",
) -> None:
    """Append synthetic Layer 1 quality_log records via the unified Q9 helper."""
    seed_layer1_qa_records(
        store,
        dates,
        scope=scope,
        status=status,
        checked_at=checked_at,
    )


def _seed_qlib_export_store(store: DataStore, *, seed_qa: bool = True) -> None:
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
    if seed_qa:
        _seed_layer1_qa(store, _CAL_DATES, status="pass")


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
    assert manifest_raw["schema_version"] == "1.1"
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
    """Mutating daily / adj_factor / daily_basic / stk_limit / suspend / index_daily /
    quality_log at trade_date > end must not alter output by a single byte."""
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store, seed_qa=False)
    store.write_canonical(
        "stk_limit",
        pd.DataFrame(
            [
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600000",
                    "up_limit": 11.0 + 0.1 * idx,
                    "down_limit": 9.0 + 0.1 * idx,
                    "source": "tushare",
                }
                for idx, td in enumerate(_CAL_DATES)
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "index_daily",
        pd.DataFrame(
            [
                {
                    "trade_date": td,
                    "index_id": "XSHG:000300",
                    "open": 3500.0 + 10.0 * idx,
                    "high": 3520.0 + 10.0 * idx,
                    "low": 3490.0 + 10.0 * idx,
                    "close": 3510.0 + 10.0 * idx,
                    "source": "tushare",
                }
                for idx, td in enumerate(_CAL_DATES)
            ]
        ),
        source="tushare",
    )
    _seed_layer1_qa(store, _CAL_DATES)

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

    # Mutate future data (idx 5..9 > cutoff) aggressively across ALL tables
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
    future_limit = pd.DataFrame(
        [
            {
                "trade_date": _CAL_DATES[5],
                "instrument_id": "XSHG:600000",
                "up_limit": 888.0,
                "down_limit": 777.0,
                "source": "tushare",
            }
        ]
    )
    future_suspend = pd.DataFrame(
        [
            {
                "trade_date": _CAL_DATES[5],
                "instrument_id": "XSHG:600000",
                "suspend_type": "S",
                "source": "tushare",
            }
        ]
    )
    future_index = pd.DataFrame(
        [
            {
                "trade_date": _CAL_DATES[5],
                "index_id": "XSHG:000300",
                "open": 9999.0,
                "high": 9999.0,
                "low": 9999.0,
                "close": 9999.0,
                "source": "tushare",
            }
        ]
    )
    store.write_canonical("daily", future_daily, source="tushare")
    store.write_canonical("adj_factor", future_adj, source="tushare")
    store.write_canonical("stk_limit", future_limit, source="tushare")
    store.write_canonical("suspend", future_suspend, source="tushare")
    store.write_canonical("index_daily", future_index, source="tushare")
    _seed_layer1_qa(
        store,
        [_CAL_DATES[5]],
        status="blocked",
        checked_at=datetime(2026, 7, 21, 16, 0, tzinfo=SHANGHAI_TZ),
    )

    out_after = tmp_path / "qlib_after"
    export_qlib(store, out_after, start=_CAL_DATES[0], end=cutoff, universe_policy=policy)

    # Byte-for-byte identical calendars, instruments, benchmarks, and all feature .day.bin files!
    for rel in (
        Path("calendars/day.txt"),
        Path("instruments/all.txt"),
        Path("instruments/cn_tradable.txt"),
        Path("instruments/benchmarks.txt"),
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
    _seed_layer1_qa(store, [date(2026, 7, 6), date(2026, 7, 7)], status="pass")

    with pytest.raises(QuantError) as exc_info:
        export_qlib(store, tmp_path / "bad_out", start=date(2026, 7, 8), end=date(2026, 7, 6))
    assert exc_info.value.code == CFG_INVALID

    out_dir = tmp_path / "ok_out"
    export_qlib(store, out_dir, calendar=cal)
    for fld in QLIB_FIELDS:
        _, arr = read_qlib_bin(out_dir / "features" / "sh600000" / f"{fld}.day.bin")
        assert math.isnan(float(arr[0])), f"zero-volume day must be NaN for {fld}"
    _, vwap_arr = read_qlib_bin(out_dir / "features" / "sh600000" / "vwap.day.bin")
    _, vol_arr = read_qlib_bin(out_dir / "features" / "sh600000" / "volume.day.bin")
    assert abs(float(vwap_arr[1]) - 20.2) < 1e-5
    assert abs(float(vol_arr[1]) - 500.0) < 1e-5


# ---------------------------------------------------------------------------
# Offline synthetic DataSource helpers for CLI & E2E tests
# ---------------------------------------------------------------------------


def _load_all_run_metas(runs_dir: Path) -> list[RunMeta]:
    metas = [
        RunMeta.model_validate_json(p.read_text(encoding="utf-8"))
        for p in runs_dir.glob("*/run_meta.json")
    ]
    return sorted(metas, key=lambda m: (m.started_at, m.finished_at, m.run_id))


class _SyntheticPrimarySource:
    """Offline synthetic Tushare-compatible market and Financial PIT source."""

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

    def resolve_financial_batch_mode(self) -> str:
        return "by_symbol"

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raise QuantError(code=SOURCE_UNSUPPORTED, message="tushare has no spot snapshot")


class _SyntheticAkshareSource:
    """Offline synthetic AKShare DataSource for spot reconciliation fallback & probe."""

    sdk_version: str = "synthetic-ak-1.0"

    def __init__(self, spot_df: pd.DataFrame, *, name: str = "akshare") -> None:
        self.name = name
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

    factors = pd.DataFrame(adj_rows)
    daily = pd.DataFrame(daily_rows).merge(
        factors[["trade_date", "instrument_id", "adj_factor"]],
        on=["trade_date", "instrument_id"],
        validate="one_to_one",
    )
    prior_adjusted = (daily["close"] * daily["adj_factor"]).groupby(daily["instrument_id"]).shift()
    daily["pre_close"] = (prior_adjusted / daily.pop("adj_factor")).fillna(daily["pre_close"])
    return cal_dates, {
        "trade_cal": trade_cal,
        "stock_basic": stock_basic,
        "namechange": namechange,
        "daily": daily,
        "adj_factor": factors,
        "daily_basic": pd.DataFrame(basic_rows),
        "stk_limit": pd.DataFrame(limit_rows),
        "suspend": pd.DataFrame(suspend_rows),
        "dividend": dividend,
        "industry_map": industry_map,
    }


# ---------------------------------------------------------------------------
# Slice 2: CLI subcommand unit & error/blocker tests
# ---------------------------------------------------------------------------


def test_cli_probe_wires_tushare_and_akshare_and_writes_run_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[-1]
    runs_dir = tmp_path / "runs"
    cap_out = tmp_path / "capabilities.yaml"
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)
    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].loc[tables["daily"]["trade_date"] == target_date])

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {"tushare": primary, "akshare": ak}

    rc = main(
        ["data", "probe", "--output", str(cap_out)],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc == 0
    assert cap_out.is_file()

    manifest = load_capabilities_manifest(cap_out)
    assert set(manifest.providers) == {"tushare", "akshare"}
    assert manifest.providers["tushare"].datasets["daily"].status == "verified"
    assert manifest.providers["akshare"].datasets["market_spot"].status == "verified"

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].command == "qw data probe"
    assert metas[0].status == "success"
    assert str(cap_out) in metas[0].artifacts


def test_cli_probe_drops_legacy_qmt_export_and_preserves_custom_provider(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[-1]
    cap_out = tmp_path / "capabilities.yaml"
    secret = "legacy_qmt_secret_do_not_log"
    cap_out.write_text(
        "providers:\n"
        "  qmt_export:\n"
        "    sdk_version: legacy-qmt\n"
        "    datasets:\n"
        f"      daily: {{status: verified, note: {secret}}}\n"
        "  custom_provider:\n"
        "    sdk_version: custom-1.0\n"
        "    datasets:\n"
        "      custom_dataset: {status: unavailable, note: preserve custom provider}\n",
        encoding="utf-8",
    )
    custom_provider = load_capabilities_manifest(cap_out).providers["custom_provider"]
    monkeypatch.setenv("QUANT_RUNS_DIR", str(tmp_path / "runs"))

    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].loc[tables["daily"]["trade_date"] == target_date])

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {"tushare": primary, "akshare": ak}

    with caplog.at_level(logging.WARNING, logger="qw.data.sources.probe"):
        rc = main(
            ["data", "probe", "--output", str(cap_out)],
            source_factory=_factory,
        )
    assert rc == EXIT_OK

    rewritten = load_capabilities_manifest(cap_out)
    assert set(rewritten.providers) == {"tushare", "akshare", "custom_provider"}
    assert rewritten.providers["custom_provider"] == custom_provider
    assert rewritten.providers["tushare"].datasets["daily"].status == "verified"
    assert rewritten.providers["akshare"].datasets["market_spot"].status == "verified"
    assert "qmt_export" not in cap_out.read_text(encoding="utf-8")
    assert secret not in cap_out.read_text(encoding="utf-8")

    migration_warnings = [
        record.message
        for record in caplog.records
        if record.name == "qw.data.sources.probe"
        and "qmt_export" in record.message
        and "removed" in record.message.lower()
    ]
    assert len(migration_warnings) == 1
    assert str(cap_out) not in migration_warnings[0]
    assert secret not in migration_warnings[0]


def test_cli_check_uses_configured_verify_source_and_falls_back(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[-1]
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"

    store = DataStore(data_dir)
    store.write_canonical("trade_cal", tables["trade_cal"])
    store.write_canonical("daily", tables["daily"], source="tushare")
    store.write_canonical("adj_factor", tables["adj_factor"], source="tushare")

    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)
    day_spot = tables["daily"].loc[tables["daily"]["trade_date"] == target_date]
    primary = _SyntheticPrimarySource(**tables)
    primary_verify = _SyntheticAkshareSource(day_spot, name="fake_verify")
    ak = _SyntheticAkshareSource(day_spot, name="akshare")

    custom_sources = tmp_path / "sources.yaml"
    custom_sources.write_text(
        "datasets:\n"
        "  daily: {primary: tushare, fallback: [akshare], "
        "daily_verify: [fake_verify, akshare]}\n",
        encoding="utf-8",
    )

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {
            "tushare": primary,
            "fake_verify": primary_verify,
            "akshare": ak,
        }

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    # Case A: first configured verify source available -> fallback source NOT called
    rc_primary = main(
        [
            "data",
            "check",
            "--date",
            target_date.isoformat(),
            "--layer",
            "2",
            "--sources-config",
            str(custom_sources),
        ],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_primary == 0
    assert primary_verify.spot_calls == 1
    assert ak.spot_calls == 0

    # Case B: first configured verify source returns empty -> automatically falls back
    primary_verify._spot_df = day_spot.iloc[0:0]
    rc_fallback = main(
        [
            "data",
            "check",
            "--date",
            target_date.isoformat(),
            "--layer",
            "2",
            "--sources-config",
            str(custom_sources),
        ],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_fallback == 0
    assert primary_verify.spot_calls == 2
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

    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "not-the-cli-data-dir"))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    primary = _SyntheticPrimarySource(**tables)
    day_spot = tables["daily"].loc[tables["daily"]["trade_date"] == target_date]
    ak = _SyntheticAkshareSource(day_spot)

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        assert paths.data_dir == data_dir
        return {"tushare": primary, "akshare": ak}

    rc_l1 = main(
        [
            "data",
            "check",
            "--data-dir",
            str(data_dir),
            "--date",
            target_date.isoformat(),
            "--layer",
            "1",
        ],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_l1 != 0
    err_l1 = capsys.readouterr().err
    assert DATA_QUALITY_BLOCKER in err_l1

    metas_l1 = _load_all_run_metas(runs_dir)
    assert metas_l1[-1].status == "blocked"
    assert metas_l1[-1].error_code == DATA_QUALITY_BLOCKER

    # 2. Restore valid daily, but inject 0.05 CNY close mismatch into verify snapshot (> 0.01 tol)
    store.write_canonical("daily", tables["daily"], source="tushare")
    mismatch_spot = day_spot.copy()
    mismatch_mask = mismatch_spot["instrument_id"] == "XSHG:600000"
    mismatch_spot.loc[mismatch_mask, "close"] = 10.15  # canonical close 10.10 -> 0.05 diff
    ak._spot_df = mismatch_spot

    rc_l2 = main(
        [
            "data",
            "check",
            "--data-dir",
            str(data_dir),
            "--date",
            target_date.isoformat(),
            "--layer",
            "2",
        ],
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
        fail_auth_message=f"access denied for credential {secret_token}",
    )
    ak = _SyntheticAkshareSource(tables["daily"].head(1))

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {"tushare": failing_primary, "akshare": ak}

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
    key = f"{cal_dates[0].isoformat()}_{cal_dates[1].isoformat()}"
    checkpoint = DataStore(data_dir).get_checkpoint("stock_basic", key)
    assert checkpoint is not None and checkpoint.status == "failed"
    assert checkpoint.note is not None and secret_token not in checkpoint.note


# ---------------------------------------------------------------------------
# Slice 3: Full Phase 1 Offline E2E Pipeline Test
# ---------------------------------------------------------------------------


def test_phase1_offline_e2e_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end offline Phase 1 verification:
    probe -> sync -> update -> check (Tushare + AKShare) -> PIT universe & labels
    -> export-qlib -> pure NumPy .day.bin readback.
    """
    cal_dates, tables = _build_e2e_dataset()
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    cap_path = tmp_path / "capabilities.yaml"
    qlib_dir = tmp_path / "qlib_cn_pit"

    last_day = cal_dates[-1]  # 2026-07-15 (idx 7)
    now_dt = datetime(2026, 7, 15, 15, 40, tzinfo=SHANGHAI_TZ)

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].loc[tables["daily"]["trade_date"] == last_day])

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {"tushare": primary, "akshare": ak}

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
    assert cap_manifest.providers["akshare"].datasets["market_spot"].status == "verified"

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

    # 5. qw data check --layer all (Layer 2 uses configured akshare verify source)
    assert (
        main(
            ["data", "check", "--date", last_day.isoformat(), "--layer", "all"],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )
    assert ak.spot_calls == 1

    # 6. qw data check --layer 2 again -> akshare verify source invoked again cleanly
    assert (
        main(
            ["data", "check", "--date", last_day.isoformat(), "--layer", "2"],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == 0
    )
    assert ak.spot_calls == 2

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

    _seed_layer1_qa(store, open_dates, status="pass")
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
    _seed_layer1_qa(store_missing, [date(2026, 7, 6)], status="pass")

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
    _seed_layer1_qa(store_nonpos, [date(2026, 7, 6)], status="pass")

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


def test_cli_sync_records_layer1_warning_and_clean_pass_in_run_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)

    class _SkipLimitSuspendSource(_SyntheticPrimarySource):
        def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
            raise QuantError(code=SOURCE_AUTH_FAILED, message="stk_limit needs 5000 pts")

        def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
            raise QuantError(code=SOURCE_AUTH_FAILED, message="suspend needs 5000 pts")

    def _run_sync(
        primary: _SyntheticPrimarySource,
        data_dir: Path,
        runs_dir: Path,
        start: date,
        end: date,
    ) -> tuple[int, RunMeta]:
        ak = _SyntheticAkshareSource(tables["daily"].head(1))

        def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
            return {"tushare": primary, "akshare": ak}

        monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
        monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
        rc = main(
            [
                "data",
                "sync",
                "--start",
                start.isoformat(),
                "--end",
                end.isoformat(),
            ],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        metas = _load_all_run_metas(runs_dir)
        assert len(metas) == 1
        return rc, metas[0]

    warning_data_dir = tmp_path / "warning_data"
    warning_rc, warning_meta = _run_sync(
        _SkipLimitSuspendSource(**tables),
        warning_data_dir,
        tmp_path / "warning_runs",
        cal_dates[0],
        cal_dates[1],
    )
    assert warning_rc == EXIT_OK
    assert warning_meta.status == "success"
    assert warning_meta.error_code is None
    assert warning_meta.params["layer1_quality"] == [
        {
            "trade_date": trade_date.isoformat(),
            "layer": "layer1",
            "scope": "market",
            "status": "warning",
            "warning_count": 2,
            "blocker_count": 0,
        }
        for trade_date in cal_dates[:2]
    ]
    warning_qlog = str(DataStore(warning_data_dir).canonical_path("quality_log"))
    assert warning_meta.artifacts.count(warning_qlog) == 1

    clean_data_dir = tmp_path / "clean_data"
    clean_rc, clean_meta = _run_sync(
        _SyntheticPrimarySource(**tables),
        clean_data_dir,
        tmp_path / "clean_runs",
        cal_dates[0],
        cal_dates[0],
    )
    assert clean_rc == EXIT_OK
    assert clean_meta.status == "success"
    assert clean_meta.params["layer1_quality"] == [
        {
            "trade_date": cal_dates[0].isoformat(),
            "layer": "layer1",
            "scope": "market",
            "status": "pass",
            "warning_count": 0,
            "blocker_count": 0,
        }
    ]
    clean_qlog = str(DataStore(clean_data_dir).canonical_path("quality_log"))
    assert clean_meta.artifacts.count(clean_qlog) == 1


def test_cli_update_records_layer1_warning_and_clean_pass_in_run_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    target_date = cal_dates[0]
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    now_dt = datetime(2026, 7, 15, 15, 35, tzinfo=SHANGHAI_TZ)

    class _SkipLimitSuspendSource(_SyntheticPrimarySource):
        def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
            raise QuantError(
                code=SOURCE_AUTH_FAILED, message="stk_limit needs 5000 pts"
            )

        def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
            raise QuantError(
                code=SOURCE_AUTH_FAILED, message="suspend needs 5000 pts"
            )

    primary = _SkipLimitSuspendSource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].head(1))

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {"tushare": primary, "akshare": ak}

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    rc = main(
        ["data", "update", "--date", target_date.isoformat()],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc == EXIT_OK
    out = capsys.readouterr().out
    assert "status=warning" in out
    assert "warnings=2" in out

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "success"
    assert metas[0].error_code is None
    assert metas[0].params["layer1_quality"] == {
        "trade_date": target_date.isoformat(),
        "layer": "layer1",
        "scope": "market",
        "status": "warning",
        "warning_count": 2,
        "blocker_count": 0,
    }
    warning_qlog = str(DataStore(data_dir).canonical_path("quality_log"))
    assert metas[0].artifacts.count(warning_qlog) == 1
    assert set(metas[0].artifacts) == {str(data_dir), warning_qlog}

    store = DataStore(data_dir)
    logs = store.read_quality_log_records(trade_date=target_date, layer="layer1")
    assert len(logs) == 1
    assert logs[0].status == "warning"
    assert logs[0].blocker_count == 0
    assert logs[0].warning_count == 2

    clean_data_dir = tmp_path / "clean_data"
    clean_runs_dir = tmp_path / "clean_runs"
    primary = _SyntheticPrimarySource(**tables)
    ak = _SyntheticAkshareSource(tables["daily"].head(1))
    monkeypatch.setenv("QUANT_DATA_DIR", str(clean_data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(clean_runs_dir))

    clean_rc = main(
        ["data", "update", "--date", target_date.isoformat()],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert clean_rc == EXIT_OK
    clean_metas = _load_all_run_metas(clean_runs_dir)
    assert len(clean_metas) == 1
    assert clean_metas[0].status == "success"
    assert clean_metas[0].params["layer1_quality"] == {
        "trade_date": target_date.isoformat(),
        "layer": "layer1",
        "scope": "market",
        "status": "pass",
        "warning_count": 0,
        "blocker_count": 0,
    }
    clean_qlog = str(DataStore(clean_data_dir).canonical_path("quality_log"))
    assert clean_metas[0].artifacts.count(clean_qlog) == 1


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
        return {"tushare": primary, "akshare": ak}

    runs_dir = tmp_path / "runs"
    data_dir = tmp_path / "data_store"
    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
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
    assert [entry["trade_date"] for entry in metas[0].params["layer1_quality"]] == [
        trade_date.isoformat() for trade_date in cal_dates[:2]
    ]
    assert [entry["status"] for entry in metas[0].params["layer1_quality"]] == [
        "blocked",
        "blocked",
    ]
    assert all(entry["blocker_count"] > 0 for entry in metas[0].params["layer1_quality"])
    qlog = str(DataStore(data_dir).canonical_path("quality_log"))
    assert metas[0].artifacts.count(qlog) == 1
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
        return {"tushare": primary, "akshare": ak}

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
    blocked_quality = metas[1].params["layer1_quality"]
    assert blocked_quality["trade_date"] == cal_dates[0].isoformat()
    assert blocked_quality["status"] == "blocked"
    assert blocked_quality["blocker_count"] > 0
    blocked_qlog = str(DataStore(data_dir).canonical_path("quality_log"))
    assert metas[1].artifacts.count(blocked_qlog) == 1
    consolidated_report = str(
        data_dir / "quality_reports" / f"layer1_anomalies_{cal_dates[0]:%Y%m%d}.csv"
    )
    assert metas[1].artifacts.count(consolidated_report) == 1
    assert metas[2].status == "failed"
    assert metas[2].error_code == CFG_INVALID


# ---------------------------------------------------------------------------
# Phase 1.5 / T1.5.1 (Issue #62) — Slice 1: Layer 1 Quality Gate & CLI Flag
# ---------------------------------------------------------------------------


def test_export_qlib_layer1_gate_blocks_missing_and_allows_warning_or_repassed(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Default require_qa_passed=True checks ALL open sessions (including missing-bars days)."""
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store, seed_qa=False)
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )

    # 1. Missing Layer 1 QA logs for all open dates -> DATA_QUALITY_BLOCKER, no files written
    out_missing = tmp_path / "out_missing"
    with pytest.raises(QuantError) as exc_missing:
        export_qlib(
            store,
            out_missing,
            start=_CAL_DATES[0],
            end=_CAL_DATES[3],
            universe_policy=policy,
        )
    assert exc_missing.value.code == DATA_QUALITY_BLOCKER
    assert exc_missing.value.details["missing_count"] == 4
    assert not out_missing.exists()

    # 2. Seed pass for idx 0..2 + warning for idx 3, plus an EXTRA open session (idx 10)
    #    that has NO daily bars at all -> must catch the missing-bars open session!
    extra_open_day = date(2026, 7, 20)
    store.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": extra_open_day, "is_open": True}]),
    )
    _seed_layer1_qa(store, _CAL_DATES[:3], status="pass")
    _seed_layer1_qa(store, [_CAL_DATES[3]], status="warning")
    _seed_layer1_qa(store, _CAL_DATES[4:], status="pass")

    with pytest.raises(QuantError) as exc_gap:
        export_qlib(
            store,
            tmp_path / "out_gap",
            start=_CAL_DATES[0],
            end=extra_open_day,
            universe_policy=policy,
        )
    assert exc_gap.value.code == DATA_QUALITY_BLOCKER
    assert extra_open_day.isoformat() in exc_gap.value.details["sample_missing_dates"]

    # 3. Export strictly over _CAL_DATES[0..3] (pass + warning) succeeds!
    out_ok = tmp_path / "out_ok"
    res = export_qlib(
        store,
        out_ok,
        start=_CAL_DATES[0],
        end=_CAL_DATES[3],
        universe_policy=policy,
    )
    assert res.manifest.calendar_days == 4

    # 4. require_qa_passed=False allows missing Layer 1 QA on extra_open_day with a warning
    with caplog.at_level(logging.WARNING, logger="qw.data.qlib_export"):
        res_unverified = export_qlib(
            store,
            tmp_path / "out_unverified",
            start=_CAL_DATES[0],
            end=extra_open_day,
            universe_policy=policy,
            require_qa_passed=False,
        )
    assert res_unverified.manifest.calendar_days == 11
    assert any("unverified" in rec.message.lower() for rec in caplog.records)

    # 5. Earlier 'blocked' superseded by newer 'pass' (latest_only=True) succeeds
    store_repass = DataStore(tmp_path / "store_repass")
    _seed_qlib_export_store(store_repass, seed_qa=False)
    _seed_layer1_qa(
        store_repass,
        _CAL_DATES[:2],
        status="blocked",
        checked_at=datetime(2026, 7, 10, 16, 0, tzinfo=SHANGHAI_TZ),
    )
    _seed_layer1_qa(
        store_repass,
        _CAL_DATES[:2],
        status="pass",
        checked_at=datetime(2026, 7, 10, 17, 0, tzinfo=SHANGHAI_TZ),
    )
    res_repass = export_qlib(
        store_repass,
        tmp_path / "out_repass",
        start=_CAL_DATES[0],
        end=_CAL_DATES[1],
        universe_policy=policy,
    )
    assert res_repass.manifest.calendar_days == 2


def test_export_qlib_layer1_blocked_date_always_rejected_even_with_allow_unverified(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Explicit 'blocked' status unconditionally raises DATA_QUALITY_BLOCKER and exits 2."""
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    out_dir = tmp_path / "qlib_out"

    store = DataStore(data_dir)
    _seed_qlib_export_store(store, seed_qa=False)
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    # 1. CLI default (no QA records) -> EXIT_BLOCKED
    rc_default = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(out_dir),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[2].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
        ]
    )
    assert rc_default == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err
    assert not out_dir.exists()

    # 2. CLI with --allow-unverified -> EXIT_OK and records params in run_meta.json
    rc_allow = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(out_dir),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[2].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--allow-unverified",
        ]
    )
    assert rc_allow == EXIT_OK
    sentinel_manifest = (out_dir / "export_manifest.json").read_bytes()

    # 3. Mark idx 1 as 'blocked' -> BOTH require_qa_passed=False AND CLI --allow-unverified fail
    #    and leave existing output_dir untouched!
    _seed_layer1_qa(store, [_CAL_DATES[1]], status="blocked")

    with pytest.raises(QuantError) as exc_blocked:
        export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[2],
            universe_policy=policy,
            require_qa_passed=False,
        )
    assert exc_blocked.value.code == DATA_QUALITY_BLOCKER
    assert _CAL_DATES[1].isoformat() in exc_blocked.value.details["sample_blocked_dates"]

    rc_blocked = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(out_dir),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[2].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--allow-unverified",
        ]
    )
    assert rc_blocked == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err
    assert (out_dir / "export_manifest.json").read_bytes() == sentinel_manifest

    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 3
    assert metas[0].status == "blocked"
    assert metas[0].params["require_qa_passed"] is True
    assert metas[0].params["allow_unverified"] is False
    assert metas[1].status == "success"
    assert metas[1].params["require_qa_passed"] is False
    assert metas[1].params["allow_unverified"] is True
    assert metas[2].status == "blocked"
    assert metas[2].error_code == DATA_QUALITY_BLOCKER


# ---------------------------------------------------------------------------
# Phase 1.5 / T1.5.1 (Issue #62) — Slice 2: Suspension Masking & 15 Daily Fields
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("suspend_type", "timing"),
    [("R", None), ("S", "09:30-10:00"), ("S", "14:00-14:30")],
)
def test_export_qlib_suspension_masking_table_and_zero_volume(
    tmp_path: Path, suspend_type: str, timing: str | None
) -> None:
    """Mask full-day suspensions and zero-volume bars, but keep traded partial halts."""
    dates = _CAL_DATES[:4]
    store = DataStore(tmp_path / "data_store")
    store.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in dates]),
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
            ]
        ),
    )
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                # d0: active
                {
                    "trade_date": dates[0],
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
                # d1: suspend_type='S' with bogus raw_open=0 and missing adj_factor -> masked!
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600000",
                    "open": 0.0,
                    "high": 0.0,
                    "low": 0.0,
                    "close": 0.0,
                    "pre_close": 10.1,
                    "volume_shares": 500,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
                # d2: volume_shares == 0 and adj_factor == 0.0 -> masked without blocker!
                {
                    "trade_date": dates[2],
                    "instrument_id": "XSHG:600000",
                    "open": 10.1,
                    "high": 10.1,
                    "low": 10.1,
                    "close": 10.1,
                    "pre_close": 10.1,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
                # d3: resumption or partial halt with volume -> exported normally!
                {
                    "trade_date": dates[3],
                    "instrument_id": "XSHG:600000",
                    "open": 10.2,
                    "high": 10.5,
                    "low": 10.1,
                    "close": 10.4,
                    "pre_close": 10.1,
                    "volume_shares": 2000,
                    "turnover_cny": 20600.0,
                    "source": "tushare",
                },
                # XSHE:000001: suspended for its entire span (all zero-volume, no adj_factor)
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHE:000001",
                    "open": 8.0,
                    "high": 8.0,
                    "low": 8.0,
                    "close": 8.0,
                    "pre_close": 8.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHE:000001",
                    "open": 8.0,
                    "high": 8.0,
                    "low": 8.0,
                    "close": 8.0,
                    "pre_close": 8.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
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
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 2.0,
                    "source": "tushare",
                },
                # Deliberately omit d1 and put 0.0 on d2 (both suspended)
                {
                    "trade_date": dates[2],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 0.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[3],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 2.0,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "suspend",
        pd.DataFrame(
            [
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600000",
                    "suspend_type": "S",
                    "source": "tushare",
                },
                {
                    "trade_date": dates[3],
                    "instrument_id": "XSHG:600000",
                    "suspend_type": suspend_type,
                    "suspend_timing": timing,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "stk_limit",
        pd.DataFrame(
            [
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600000",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                }
                for d in dates
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "daily_basic",
        pd.DataFrame(
            [
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600000",
                    "turnover_rate": 0.02,
                    "circ_mv_cny": 1.0e10,
                    "total_mv_cny": 1.5e10,
                    "pe_ttm": 12.0,
                    "pb": 1.5,
                    "source": "tushare",
                }
                for d in dates
            ]
        ),
        source="tushare",
    )
    _seed_layer1_qa(store, dates, status="pass")

    out_dir = tmp_path / "qlib_suspend"
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000.0,
        require_full_adv_window=False,
    )
    export_qlib(store, out_dir, universe_policy=policy)

    assert len(QLIB_FIELDS) == 15
    sh_dir = out_dir / "features" / "sh600000"
    for fld in QLIB_FIELDS:
        s_idx, arr = read_qlib_bin(sh_dir / f"{fld}.day.bin")
        assert s_idx == 0
        assert len(arr) == 4
        assert not math.isnan(float(arr[0])), f"d0 active bar should be finite for {fld}"
        assert math.isnan(float(arr[1])), f"d1 suspend_type=S must be NaN for {fld}"
        assert math.isnan(float(arr[2])), f"d2 volume==0 must be NaN for {fld}"
        assert math.isfinite(float(arr[3])), f"d3 traded bar should be finite for {fld}"

    # All-suspended stock SZ000001 exports cleanly as all-NaN, in all.txt, out of cn_tradable.txt
    sz_dir = out_dir / "features" / "sz000001"
    for fld in QLIB_FIELDS:
        s_idx, arr = read_qlib_bin(sz_dir / f"{fld}.day.bin")
        assert s_idx == 0
        assert len(arr) == 2
        assert np.all(np.isnan(arr)), f"all-suspended stock must be all-NaN for {fld}"

    all_rows = {
        sym: (s, e)
        for sym, s, e in read_instruments_txt(out_dir / "instruments" / "all.txt")
    }
    assert all_rows["SZ000001"] == (dates[0].isoformat(), dates[1].isoformat())
    tradable_syms = {
        sym for sym, _, _ in read_instruments_txt(out_dir / "instruments" / "cn_tradable.txt")
    }
    assert "SZ000001" not in tradable_syms


def test_export_qlib_change_ex_div_fallback_and_first_valid_bar(tmp_path: Path) -> None:
    """Verify change across ex-div pre_close, missing pre_close tr_close fallback (skipping
    suspended bars and looking back strictly < resolved_start), and first valid bar == NaN."""
    dates = _CAL_DATES[:4]
    store = DataStore(tmp_path / "data_store")
    store.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in dates]),
    )
    adj_pre = 2.0
    adj_post = 2.0 * (10.0 / 9.5)  # cash div 0.50 on 10.00 close -> ex-div ref 9.50
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                # Stock A: no stock_basic metadata; positive pre_close must not be treated as IPO.
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600000",
                    "open": 9.9,
                    "high": 10.1,
                    "low": 9.8,
                    "close": 10.0,
                    "pre_close": 9.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10000.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600000",
                    "open": 9.6,
                    "high": 10.0,
                    "low": 9.5,
                    "close": 9.975,
                    "pre_close": 9.50,
                    "volume_shares": 1000,
                    "turnover_cny": 9975.0,
                    "source": "tushare",
                },
                # Stock B: d0 first valid (no pre_close), d1 suspended, d2 ex-div no pre_close,
                #          d3 pre_close=0.0 (fallback to d2 tr_close)
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHE:000001",
                    "open": 9.9,
                    "high": 10.1,
                    "low": 9.8,
                    "close": 10.0,
                    "pre_close": None,
                    "volume_shares": 1000,
                    "turnover_cny": 10000.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHE:000001",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[2],
                    "instrument_id": "XSHE:000001",
                    "open": 9.6,
                    "high": 10.0,
                    "low": 9.5,
                    "close": 9.975,
                    "pre_close": None,
                    "volume_shares": 1000,
                    "turnover_cny": 9975.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[3],
                    "instrument_id": "XSHE:000001",
                    "open": 10.0,
                    "high": 11.0,
                    "low": 10.0,
                    "close": 10.9725,
                    "pre_close": 0.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10972.5,
                    "source": "tushare",
                },
                # Stock C: trusted IPO date with an issue price incorrectly supplied as
                # pre_close; the next session deliberately omits pre_close.
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600111",
                    "open": 9.8,
                    "high": 10.2,
                    "low": 9.7,
                    "close": 10.0,
                    "pre_close": 8.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10000.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600111",
                    "open": 10.8,
                    "high": 11.2,
                    "low": 10.7,
                    "close": 11.0,
                    "pre_close": None,
                    "volume_shares": 1000,
                    "turnover_cny": 11000.0,
                    "source": "tushare",
                },
                # Stock D: left-truncated history with a known earlier listing date.
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600222",
                    "open": 19.8,
                    "high": 20.2,
                    "low": 19.7,
                    "close": 20.0,
                    "pre_close": 19.0,
                    "volume_shares": 1000,
                    "turnover_cny": 20000.0,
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
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": adj_pre,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": adj_post,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHE:000001",
                    "adj_factor": adj_pre,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[2],
                    "instrument_id": "XSHE:000001",
                    "adj_factor": adj_post,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[3],
                    "instrument_id": "XSHE:000001",
                    "adj_factor": adj_post,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600111",
                    "adj_factor": adj_pre,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600111",
                    "adj_factor": adj_post,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600222",
                    "adj_factor": adj_pre,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "stock_basic",
        pd.DataFrame(
            [
                {
                    "instrument_id": "XSHG:600111",
                    "symbol": "600111",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": dates[0],
                    "delist_date": None,
                },
                {
                    "instrument_id": "XSHG:600222",
                    "symbol": "600222",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2020, 1, 2),
                    "delist_date": None,
                },
            ]
        ),
    )
    _seed_layer1_qa(store, dates, status="pass")

    out_full = tmp_path / "qlib_full"
    export_qlib(store, out_full, start=dates[0], end=dates[3])

    _, sh_chg = read_qlib_bin(out_full / "features" / "sh600000" / "change.day.bin")
    assert float(sh_chg[0]) == pytest.approx(10.0 / 9.0 - 1.0, abs=1e-6)
    assert abs(float(sh_chg[1]) - 0.05) < 1e-6

    _, sz_chg = read_qlib_bin(out_full / "features" / "sz000001" / "change.day.bin")
    assert math.isnan(float(sz_chg[0]))
    assert math.isnan(float(sz_chg[1]))
    assert abs(float(sz_chg[2]) - 0.05) < 1e-6
    assert abs(float(sz_chg[3]) - 0.10) < 1e-6

    _, ipo_chg = read_qlib_bin(out_full / "features" / "sh600111" / "change.day.bin")
    assert math.isnan(float(ipo_chg[0]))
    expected_ipo_fallback = (11.0 * adj_post) / (10.0 * adj_pre) - 1.0
    assert float(ipo_chg[1]) == pytest.approx(expected_ipo_fallback, abs=1e-6)

    _, truncated_chg = read_qlib_bin(out_full / "features" / "sh600222" / "change.day.bin")
    assert float(truncated_chg[0]) == pytest.approx(20.0 / 19.0 - 1.0, abs=1e-6)

    # Sub-range export [d2, d3]: d2 has missing pre_close, seamlessly looks back to d0 (< start)
    out_sub = tmp_path / "qlib_sub"
    export_qlib(store, out_sub, start=dates[2], end=dates[3])
    s_sub, sz_chg_sub = read_qlib_bin(out_sub / "features" / "sz000001" / "change.day.bin")
    assert s_sub == 0
    assert len(sz_chg_sub) == 2
    assert abs(float(sz_chg_sub[0]) - 0.05) < 1e-6
    assert abs(float(sz_chg_sub[1]) - 0.10) < 1e-6


def test_export_qlib_stk_limit_and_valuation_fields_and_manifest(tmp_path: Path) -> None:
    """Verify up_limit/down_limit scaling (limit / factor == raw_limit) and unadjusted
    total_mv/pe_ttm/pb (NEVER scaled by adj_factor) with NaN on missing dates."""
    dates = _CAL_DATES[:3]
    store = DataStore(tmp_path / "data_store")
    store.write_canonical(
        "trade_cal",
        pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in dates]),
    )
    adj_val = 2.5
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": dates[i],
                    "instrument_id": "XSHG:600000",
                    "open": 10.0 + i,
                    "high": 10.5 + i,
                    "low": 9.5 + i,
                    "close": 10.2 + i,
                    "pre_close": 10.0 + i,
                    "volume_shares": 1_000_000,
                    "turnover_cny": (10.2 + i) * 1_000_000,
                    "source": "tushare",
                }
                for i in range(3)
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": dates[i],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": adj_val,
                    "source": "tushare",
                }
                for i in range(3)
            ]
        ),
        source="tushare",
    )
    # stk_limit present on d0, d1; missing on d2
    store.write_canonical(
        "stk_limit",
        pd.DataFrame(
            [
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600000",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[1],
                    "instrument_id": "XSHG:600000",
                    "up_limit": 12.1,
                    "down_limit": 9.9,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )
    # daily_basic present on d0 (negative PE!) & d2; missing on d1
    store.write_canonical(
        "daily_basic",
        pd.DataFrame(
            [
                {
                    "trade_date": dates[0],
                    "instrument_id": "XSHG:600000",
                    "turnover_rate": 0.025,
                    "circ_mv_cny": 2.0e10,
                    "total_mv_cny": 3.5e10,
                    "pe_ttm": -12.5,
                    "pb": 1.85,
                    "source": "tushare",
                },
                {
                    "trade_date": dates[2],
                    "instrument_id": "XSHG:600000",
                    "turnover_rate": 0.030,
                    "circ_mv_cny": 2.1e10,
                    "total_mv_cny": 3.6e10,
                    "pe_ttm": 18.2,
                    "pb": 1.90,
                    "source": "tushare",
                },
            ]
        ),
        source="tushare",
    )
    _seed_layer1_qa(store, dates, status="pass")

    out_dir = tmp_path / "qlib_fields"
    export_qlib(store, out_dir)

    sh_dir = out_dir / "features" / "sh600000"
    _, factor_arr = read_qlib_bin(sh_dir / "factor.day.bin")
    _, up_arr = read_qlib_bin(sh_dir / "up_limit.day.bin")
    _, down_arr = read_qlib_bin(sh_dir / "down_limit.day.bin")
    _, tmv_arr = read_qlib_bin(sh_dir / "total_mv.day.bin")
    _, pe_arr = read_qlib_bin(sh_dir / "pe_ttm.day.bin")
    _, pb_arr = read_qlib_bin(sh_dir / "pb.day.bin")

    # up_limit / factor == raw_up_limit and down_limit / factor == raw_down_limit
    assert abs(float(up_arr[0] / factor_arr[0]) - 11.0) < 1e-5
    assert abs(float(down_arr[0] / factor_arr[0]) - 9.0) < 1e-5
    assert abs(float(up_arr[1] / factor_arr[1]) - 12.1) < 1e-5
    assert abs(float(down_arr[1] / factor_arr[1]) - 9.9) < 1e-5
    assert math.isnan(float(up_arr[2]))
    assert math.isnan(float(down_arr[2]))

    # total_mv, pe_ttm, pb strictly unadjusted (never multiplied/divided by adj_factor=2.5)
    assert abs(float(tmv_arr[0]) - 3.5e10) / 3.5e10 < 1e-5
    assert abs(float(pe_arr[0]) - (-12.5)) < 1e-5
    assert abs(float(pb_arr[0]) - 1.85) < 1e-5
    assert math.isnan(float(tmv_arr[1]))
    assert math.isnan(float(pe_arr[1]))
    assert math.isnan(float(pb_arr[1]))
    assert abs(float(tmv_arr[2]) - 3.6e10) / 3.6e10 < 1e-5
    assert abs(float(pe_arr[2]) - 18.2) < 1e-5
    assert abs(float(pb_arr[2]) - 1.90) < 1e-5

    manifest_raw = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert len(manifest_raw["fields"]) == 15
    assert set(manifest_raw["fields"]) == {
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
    }
    for fld_meta in manifest_raw["fields"].values():
        assert "unit" in fld_meta
        assert "adjustment" in fld_meta
        assert "formula" in fld_meta


# ---------------------------------------------------------------------------
# Phase 1.5 / T1.5.1 (Issue #62) — Slice 3: Benchmark Index Export & Pruning
# ---------------------------------------------------------------------------


def test_export_qlib_benchmarks_export_exclusion_and_pruning(tmp_path: Path) -> None:
    """Export index_daily as 6-field lowercase dirs + instruments/benchmarks.txt, exclude from
    all.txt & cn_tradable.txt, preserve valid benchmarks on re-export while pruning stale dirs."""
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store, seed_qa=False)

    idx_rows: list[dict[str, Any]] = []
    # XSHG:000300 active across idx 0..9 EXCEPT gap at idx 3
    for idx, td in enumerate(_CAL_DATES):
        if idx == 3:
            continue
        base = 3500.0 + 25.0 * idx
        idx_rows.append(
            {
                "trade_date": td,
                "index_id": "XSHG:000300",
                "open": base - 5.0,
                "high": base + 15.0,
                "low": base - 15.0,
                "close": base,
                "source": "tushare",
            }
        )
    # XSHE:399001 active only on idx 5..9 (non-zero start_idx == 5; pruned on 0..4 re-export)
    for idx in range(5, 10):
        base = 10000.0 + 50.0 * (idx - 5)
        idx_rows.append(
            {
                "trade_date": _CAL_DATES[idx],
                "index_id": "XSHE:399001",
                "open": base - 10.0,
                "high": base + 20.0,
                "low": base - 20.0,
                "close": base,
                "source": "tushare",
            }
        )
    store.write_canonical("index_daily", pd.DataFrame(idx_rows), source="tushare")
    _seed_layer1_qa(store, _CAL_DATES)

    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
        exclude_boards=("bse",),
    )
    out_dir = tmp_path / "qlib_bench"
    res = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
    )

    # 6 stocks * 15 fields + 2 benchmarks * 6 fields = 102 feature files
    assert res.feature_files_written == 6 * 15 + 2 * 6

    # Benchmark directories exist in lowercase with exact 6 .day.bin files
    expected_bench_bins = {
        "open.day.bin",
        "high.day.bin",
        "low.day.bin",
        "close.day.bin",
        "factor.day.bin",
        "change.day.bin",
    }
    for bdir in ("sh000300", "sz399001"):
        p = out_dir / "features" / bdir
        assert p.is_dir()
        assert {item.name for item in p.iterdir()} == expected_bench_bins

    # Pure NumPy readback on SH000300 (with gap at idx 3)
    s300, c300 = read_qlib_bin(out_dir / "features" / "sh000300" / "close.day.bin")
    _, f300 = read_qlib_bin(out_dir / "features" / "sh000300" / "factor.day.bin")
    _, chg300 = read_qlib_bin(out_dir / "features" / "sh000300" / "change.day.bin")
    assert s300 == 0
    assert len(c300) == 10
    assert abs(float(c300[0]) - 3500.0) < 1e-4
    assert float(f300[0]) == 1.0
    assert math.isnan(float(chg300[0]))
    assert abs(float(chg300[1]) - (3525.0 / 3500.0 - 1.0)) < 1e-6
    # No single-session return across the gap; the next consecutive pair resumes change.
    assert math.isnan(float(c300[3]))
    assert math.isnan(float(f300[3]))
    assert math.isnan(float(chg300[3]))
    assert float(f300[4]) == 1.0
    assert math.isnan(float(chg300[4]))
    assert float(chg300[5]) == pytest.approx(3625.0 / 3600.0 - 1.0)

    # Pure NumPy readback on SZ399001 (start_idx == 5)
    s399, c399 = read_qlib_bin(out_dir / "features" / "sz399001" / "close.day.bin")
    _, f399 = read_qlib_bin(out_dir / "features" / "sz399001" / "factor.day.bin")
    _, chg399 = read_qlib_bin(out_dir / "features" / "sz399001" / "change.day.bin")
    assert s399 == 5
    assert len(c399) == 5
    assert float(f399[0]) == 1.0
    assert math.isnan(float(chg399[0]))
    assert abs(float(chg399[1]) - (10050.0 / 10000.0 - 1.0)) < 1e-6

    # Benchmarks listed in instruments/benchmarks.txt & manifest, EXCLUDED from all & cn_tradable
    bench_rows = read_instruments_txt(out_dir / "instruments" / "benchmarks.txt")
    assert bench_rows == [
        ("SH000300", _CAL_DATES[0].isoformat(), _CAL_DATES[-1].isoformat()),
        ("SZ399001", _CAL_DATES[5].isoformat(), _CAL_DATES[-1].isoformat()),
    ]
    all_syms = {sym for sym, _, _ in read_instruments_txt(out_dir / "instruments" / "all.txt")}
    tradable_syms = {
        sym for sym, _, _ in read_instruments_txt(out_dir / "instruments" / "cn_tradable.txt")
    }
    assert "SH000300" not in all_syms
    assert "SZ399001" not in all_syms
    assert "SH000300" not in tradable_syms
    assert "SZ399001" not in tradable_syms

    manifest_raw = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["benchmarks"] == ["SH000300", "SZ399001"]
    assert set(manifest_raw["benchmark_fields"]) == {
        "open",
        "high",
        "low",
        "close",
        "factor",
        "change",
    }

    # Drop stale benchmark dir + extraneous file inside surviving benchmark dir, then re-export 0..4
    stale_bench_dir = out_dir / "features" / "sh000905"
    stale_bench_dir.mkdir(parents=True)
    (stale_bench_dir / "close.day.bin").write_bytes(b"stale")
    extra_file = out_dir / "features" / "sh000300" / "volume.day.bin"
    extra_file.write_bytes(b"extraneous")

    res2 = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[4],
        universe_policy=policy,
    )
    assert (out_dir / "features" / "sh000300").is_dir()
    assert not extra_file.exists()
    assert not (out_dir / "features" / "sz399001").exists()
    assert not stale_bench_dir.exists()
    assert not (out_dir / "features" / "sh600519").exists()
    assert res2.manifest.benchmarks == ["SH000300"]
    assert read_instruments_txt(out_dir / "instruments" / "benchmarks.txt") == [
        ("SH000300", _CAL_DATES[0].isoformat(), _CAL_DATES[4].isoformat())
    ]

    # Re-exporting from a store with NO index_daily clears benchmarks.txt and prunes sh000300
    store_no_idx = DataStore(tmp_path / "data_store_no_idx")
    _seed_qlib_export_store(store_no_idx)
    res3 = export_qlib(
        store_no_idx,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[4],
        universe_policy=policy,
    )
    assert not (out_dir / "features" / "sh000300").exists()
    assert read_instruments_txt(out_dir / "instruments" / "benchmarks.txt") == []
    assert res3.manifest.benchmarks == []


def test_export_qlib_benchmark_invalid_ohlc_blocks_without_mutating_output(tmp_path: Path) -> None:
    """Any non-finite or <= 0 index OHLC raises DATA_QUALITY_BLOCKER before touching output_dir."""
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )
    out_dir = tmp_path / "qlib_out"
    export_qlib(store, out_dir, start=_CAL_DATES[0], end=_CAL_DATES[1], universe_policy=policy)
    sentinel_manifest = (out_dir / "export_manifest.json").read_bytes()

    # Case 1: non-positive low == 0.0
    store.write_canonical(
        "index_daily",
        pd.DataFrame(
            [
                {
                    "trade_date": _CAL_DATES[0],
                    "index_id": "XSHG:000300",
                    "open": 3500.0,
                    "high": 3520.0,
                    "low": 0.0,
                    "close": 3510.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )
    _seed_layer1_qa(store, [_CAL_DATES[0]])
    with pytest.raises(QuantError) as exc_nonpos:
        export_qlib(store, out_dir, start=_CAL_DATES[0], end=_CAL_DATES[1], universe_policy=policy)
    assert exc_nonpos.value.code == DATA_QUALITY_BLOCKER
    assert exc_nonpos.value.details["affected_count"] == 1
    assert (out_dir / "export_manifest.json").read_bytes() == sentinel_manifest

    # Case 2: non-finite close == NaN
    store.write_canonical(
        "index_daily",
        pd.DataFrame(
            [
                {
                    "trade_date": _CAL_DATES[0],
                    "index_id": "XSHG:000300",
                    "open": 3500.0,
                    "high": 3520.0,
                    "low": 3490.0,
                    "close": float("nan"),
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )
    _seed_layer1_qa(store, [_CAL_DATES[0]])
    with pytest.raises(QuantError) as exc_nan:
        export_qlib(store, out_dir, start=_CAL_DATES[0], end=_CAL_DATES[1], universe_policy=policy)
    assert exc_nan.value.code == DATA_QUALITY_BLOCKER
    assert (out_dir / "export_manifest.json").read_bytes() == sentinel_manifest


# ---------------------------------------------------------------------------
# Phase 1.5 / T1.5.5 (Issue #66) — Unified snapshot, financial QA gate & manifest v1.1
# ---------------------------------------------------------------------------

_INTEGRATION_NOW = datetime(2026, 7, 20, 16, 0, 0, tzinfo=SHANGHAI_TZ)
_PIT_DATA_FMT = "<IIdI"
_PIT_RECORD_SIZE = 20
_PIT_NA_INDEX = 0xFFFFFFFF


def _make_fin_row(
    *,
    instrument_id: str = "XSHG:600000",
    report_period: int = 202601,
    report_period_end: date | None = None,
    ann_date: date | None = date(2026, 4, 25),
    update_flag: int = 0,
    report_type: str = "1",
    statement: str = "income",
    field: str = "net_profit_attr",
    metric_kind: str = "flow_ytd",
    value: float = 100.0,
    source: str = "tushare",
) -> dict[str, Any]:
    if report_period_end is None:
        yr, q = divmod(report_period, 100)
        report_period_end = {
            1: date(yr, 3, 31),
            2: date(yr, 6, 30),
            3: date(yr, 9, 30),
            4: date(yr, 12, 31),
        }[q]
    return {
        "instrument_id": instrument_id,
        "report_period_end": report_period_end,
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


def _integrated_financial_rows() -> list[dict[str, Any]]:
    return [
        _make_fin_row(
            report_period=202501,
            ann_date=date(2025, 4, 25),
            value=100.0,
        ),
        _make_fin_row(
            report_period=202504,
            ann_date=date(2026, 3, 28),
            value=400.0,
        ),
        _make_fin_row(
            report_period=202601,
            ann_date=date(2026, 4, 25),
            update_flag=0,
            value=120.0,
        ),
        _make_fin_row(
            report_period=202601,
            ann_date=date(2026, 7, 8),
            update_flag=1,
            value=150.0,
        ),
        _make_fin_row(
            report_period=202601,
            ann_date=date(2026, 4, 25),
            statement="fina_indicator",
            field="roe_wa",
            metric_kind="ratio",
            value=0.05,
        ),
        _make_fin_row(
            report_period=202601,
            ann_date=date(2026, 4, 25),
            statement="fina_indicator",
            field="eps_raw",
            metric_kind="per_share_raw",
            value=0.85,
        ),
        _make_fin_row(
            instrument_id="XSHE:000001",
            report_period=202601,
            ann_date=date(2026, 4, 25),
            statement="fina_indicator",
            field="roe_wa",
            metric_kind="ratio",
            value=0.08,
        ),
    ]


def _seed_integrated_financial(store: DataStore) -> None:
    store.write_canonical("financial_pit", pd.DataFrame(_integrated_financial_rows()))


def _read_pit_series(
    symbol_dir: Path,
    field_q: str,
) -> tuple[list[tuple[int, int, float, int]], int, list[int]]:
    data_raw = (symbol_dir / f"{field_q}.data").read_bytes()
    index_raw = (symbol_dir / f"{field_q}.index").read_bytes()
    assert len(data_raw) > 0 and len(data_raw) % _PIT_RECORD_SIZE == 0
    records = [
        struct.unpack_from(_PIT_DATA_FMT, data_raw, i)
        for i in range(0, len(data_raw), _PIT_RECORD_SIZE)
    ]
    normalized = [
        (int(d), int(p), float(v), int(nxt)) for d, p, v, nxt in records
    ]
    keys = [(d, p) for d, p, _, _ in normalized]
    assert keys == sorted(keys)
    assert len(set(keys)) == len(keys)

    u32_vals = list(struct.unpack(f"<{len(index_raw) // 4}I", index_raw))
    first_year = int(u32_vals[0])
    slots = [int(v) for v in u32_vals[1:]]
    return normalized, first_year, slots


def _query_pit_period(
    symbol_dir: Path,
    field_q: str,
    period: int,
    as_of: date,
) -> float | None:
    records, first_year, slots = _read_pit_series(symbol_dir, field_q)
    yr, q = divmod(period, 100)
    slot_idx = (yr - first_year) * 4 + (q - 1)
    if slot_idx < 0 or slot_idx >= len(slots):
        return None
    offset = slots[slot_idx]
    if offset == _PIT_NA_INDEX:
        return None
    cur_time = as_of.year * 10000 + as_of.month * 100 + as_of.day
    result: float | None = None
    while offset != _PIT_NA_INDEX:
        rec_date, _, rec_val, rec_next = records[offset // _PIT_RECORD_SIZE]
        if rec_date <= cur_time:
            result = rec_val
        else:
            break
        offset = rec_next
    return result


def _snapshot_tree_bytes(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _integration_policy() -> UniversePolicy:
    return UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )


def test_export_qlib_integrated_snapshot_manifest_v11_and_binary_readback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    _seed_qlib_export_store(store, seed_qa=False)
    store.write_canonical(
        "stk_limit",
        pd.DataFrame(
            [
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600000",
                    "up_limit": 11.0 + 0.1 * idx,
                    "down_limit": 9.0 + 0.1 * idx,
                    "source": "tushare",
                }
                for idx, td in enumerate(_CAL_DATES)
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "index_daily",
        pd.DataFrame(
            [
                {
                    "trade_date": td,
                    "index_id": "XSHG:000300",
                    "open": 3500.0 + 10.0 * idx,
                    "high": 3520.0 + 10.0 * idx,
                    "low": 3490.0 + 10.0 * idx,
                    "close": 3510.0 + 10.0 * idx,
                    "source": "tushare",
                }
                for idx, td in enumerate(_CAL_DATES)
            ]
        ),
        source="tushare",
    )
    _seed_integrated_financial(store)
    _seed_layer1_qa(store, _CAL_DATES)
    _seed_layer1_qa(
        store,
        [_CAL_DATES[-1]],
        status="pass",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW,
    )
    policy = _integration_policy()

    out_dir = tmp_path / "qlib_out"
    res = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
        now_fn=lambda: _INTEGRATION_NOW,
    )

    # Manifest v1.1
    manifest = res.manifest
    assert manifest.schema_version == "1.1"
    assert manifest.financial_exported is True
    assert manifest.financial_ann_date_shift_sessions == 1
    assert manifest.financial_instrument_count == 2
    assert set(manifest.financial_series) == {
        "net_profit_attr_ytd_q",
        "net_profit_attr_sq_q",
        "net_profit_attr_ttm_q",
        "roe_wa_q",
        "eps_raw_q",
    }
    ttm_meta = manifest.financial_series["net_profit_attr_ttm_q"]
    assert ttm_meta.metric_kind == "flow_ytd"
    assert ttm_meta.derivation == "ttm"
    assert ttm_meta.formula
    sq_meta = manifest.financial_series["net_profit_attr_sq_q"]
    assert sq_meta.derivation == "single_quarter"
    eps_meta = manifest.financial_series["eps_raw_q"]
    assert eps_meta.metric_kind == "per_share_raw"
    assert eps_meta.warning == PER_SHARE_RAW_WARNING
    assert "$close / $factor" in eps_meta.warning
    assert "net_profit_attr_ytd_q" in manifest.financial_series
    assert manifest.financial_series["net_profit_attr_ytd_q"].derivation == "ytd"
    assert "sz000001/roe_wa_q" not in manifest.financial_series
    assert manifest.financial_series["roe_wa_q"].metric_kind == "ratio"

    manifest_raw = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["schema_version"] == "1.1"
    assert manifest_raw["financial_exported"] is True
    assert manifest_raw["financial_ann_date_shift_sessions"] == 1
    assert manifest_raw["financial_instrument_count"] == 2
    assert manifest_raw["financial_series"]["net_profit_attr_ttm_q"][
        "derivation"
    ] == "ttm"
    assert manifest_raw["financial_series"]["eps_raw_q"]["warning"] == PER_SHARE_RAW_WARNING
    assert res.financial_dir == out_dir / "financial"
    assert res.financial_result is not None
    assert res.financial_result.instrument_count == 2

    # Aligned calendars, instruments, benchmarks
    cal_lines = (out_dir / "calendars" / "day.txt").read_text(encoding="utf-8").splitlines()
    assert cal_lines == [d.isoformat() for d in _CAL_DATES]
    bench_rows = read_instruments_txt(out_dir / "instruments" / "benchmarks.txt")
    assert bench_rows == [("SH000300", _CAL_DATES[0].isoformat(), _CAL_DATES[-1].isoformat())]
    all_syms = {sym for sym, _, _ in read_instruments_txt(out_dir / "instruments" / "all.txt")}
    assert "SH000300" not in all_syms

    # Daily + benchmark + stk_limit readback
    sh_dir = out_dir / "features" / "sh600000"
    _, close_arr = read_qlib_bin(sh_dir / "close.day.bin")
    _, factor_arr = read_qlib_bin(sh_dir / "factor.day.bin")
    _, up_arr = read_qlib_bin(sh_dir / "up_limit.day.bin")
    assert len(close_arr) == len(_CAL_DATES)
    assert abs(float(up_arr[0] / factor_arr[0]) - 11.0) < 1e-5
    bench_start, bench_close = read_qlib_bin(
        out_dir / "features" / "sh000300" / "close.day.bin"
    )
    _, bench_factor = read_qlib_bin(out_dir / "features" / "sh000300" / "factor.day.bin")
    assert bench_start == 0
    assert abs(float(bench_close[0]) - 3510.0) < 1e-4
    assert float(bench_factor[0]) == 1.0

    # Financial PIT binary readback with restatement chain
    fin_sh = out_dir / "financial" / "sh600000"
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ytd_q", 202601, date(2026, 7, 8)
    ) == pytest.approx(120.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ytd_q", 202601, date(2026, 7, 9)
    ) == pytest.approx(150.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_sq_q", 202601, date(2026, 7, 8)
    ) == pytest.approx(120.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_sq_q", 202601, date(2026, 7, 9)
    ) == pytest.approx(150.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ttm_q", 202601, date(2026, 7, 8)
    ) == pytest.approx(420.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ttm_q", 202601, date(2026, 7, 9)
    ) == pytest.approx(450.0)
    assert (out_dir / "financial" / "sz000001" / "roe_wa_q.data").is_file()
    assert (out_dir / "financial" / "sh600000" / "eps_raw_q.data").is_file()

    # CLI export produces the same v1.1 aligned snapshot, run_meta params & artifacts
    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
    cli_dir = tmp_path / "qlib_cli"
    rc = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(cli_dir),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[-1].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
        ],
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert rc == EXIT_OK
    out_text = capsys.readouterr().out
    assert "financial" in out_text.lower()
    assert (cli_dir / "export_manifest.json").read_bytes() == (
        out_dir / "export_manifest.json"
    ).read_bytes()
    assert (cli_dir / "financial" / "sh600000" / "net_profit_attr_ttm_q.data").is_file()
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].params["include_financial"] is True
    assert metas[0].params["skip_financial"] is False
    assert metas[0].params["ann_date_shift_sessions"] == 1
    assert str(cli_dir / "financial") in metas[0].artifacts


def test_financial_qa_gate_missing_blocks_by_default_and_allows_unverified(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    _seed_integrated_financial(store)
    policy = _integration_policy()

    out_missing = tmp_path / "out_missing"
    with pytest.raises(QuantError) as exc_missing:
        export_qlib(
            store,
            out_missing,
            start=_CAL_DATES[0],
            end=_CAL_DATES[-1],
            universe_policy=policy,
            now_fn=lambda: _INTEGRATION_NOW,
        )
    assert exc_missing.value.code == DATA_QUALITY_BLOCKER
    assert exc_missing.value.details["scope"] == "financial_pit"
    assert not out_missing.exists()

    with caplog.at_level(logging.WARNING, logger="qw.data.qlib_export"):
        res_unverified = export_qlib(
            store,
            tmp_path / "out_unverified",
            start=_CAL_DATES[0],
            end=_CAL_DATES[-1],
            universe_policy=policy,
            require_qa_passed=False,
            now_fn=lambda: _INTEGRATION_NOW,
        )
    assert res_unverified.manifest.financial_exported is True
    assert any("financial_pit" in rec.message for rec in caplog.records)


def test_financial_qa_gate_blocked_unconditional_and_cli_allow_unverified_blocks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    _seed_qlib_export_store(store)
    _seed_integrated_financial(store)
    _seed_layer1_qa(
        store,
        [_CAL_DATES[-1]],
        status="blocked",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW,
    )
    policy = _integration_policy()

    for require_qa in (True, False):
        with pytest.raises(QuantError) as exc_blocked:
            export_qlib(
                store,
                tmp_path / f"out_block_{require_qa}",
                start=_CAL_DATES[0],
                end=_CAL_DATES[-1],
                universe_policy=policy,
                require_qa_passed=require_qa,
                now_fn=lambda: _INTEGRATION_NOW,
            )
        assert exc_blocked.value.code == DATA_QUALITY_BLOCKER
        assert exc_blocked.value.details["scope"] == "financial_pit"
        assert exc_blocked.value.details["status"] == "blocked"

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
    out_cli = tmp_path / "out_cli_blocked"
    rc = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(out_cli),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[-1].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--allow-unverified",
        ],
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert rc == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err
    assert not out_cli.exists()
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "blocked"
    assert metas[0].error_code == DATA_QUALITY_BLOCKER


def test_financial_qa_gate_selects_resolved_end_else_latest_le_resolved_end(
    tmp_path: Path,
) -> None:
    policy = _integration_policy()

    # Case 1: blocked at latest <= resolved_end (no record exactly at resolved_end) blocks
    store_latest = DataStore(tmp_path / "store_latest")
    _seed_qlib_export_store(store_latest)
    _seed_integrated_financial(store_latest)
    _seed_layer1_qa(
        store_latest,
        [_CAL_DATES[5]],
        status="blocked",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW,
    )
    for require_qa in (True, False):
        with pytest.raises(QuantError) as exc_latest:
            export_qlib(
                store_latest,
                tmp_path / f"out_latest_{require_qa}",
                start=_CAL_DATES[0],
                end=_CAL_DATES[-1],
                universe_policy=policy,
                require_qa_passed=require_qa,
                now_fn=lambda: _INTEGRATION_NOW,
            )
        assert exc_latest.value.code == DATA_QUALITY_BLOCKER
        assert exc_latest.value.details["trade_date"] == _CAL_DATES[5].isoformat()

    # Case 2: resolved_end pass overrides earlier blocked; later-than-end blocked ignored
    store_end = DataStore(tmp_path / "store_end")
    _seed_qlib_export_store(store_end)
    _seed_integrated_financial(store_end)
    _seed_layer1_qa(
        store_end,
        [_CAL_DATES[5]],
        status="blocked",
        scope="financial_pit",
        checked_at=datetime(2026, 7, 18, 16, 0, tzinfo=SHANGHAI_TZ),
    )
    _seed_layer1_qa(
        store_end,
        [_CAL_DATES[-1]],
        status="pass",
        scope="financial_pit",
        checked_at=datetime(2026, 7, 19, 16, 0, tzinfo=SHANGHAI_TZ),
    )
    _seed_layer1_qa(
        store_end,
        [date(2026, 7, 20)],
        status="blocked",
        scope="financial_pit",
        checked_at=datetime(2026, 7, 20, 16, 0, tzinfo=SHANGHAI_TZ),
    )
    res = export_qlib(
        store_end,
        tmp_path / "out_end_pass",
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert res.manifest.financial_exported is True


def test_gate_failure_leaves_preexisting_output_dir_untouched(tmp_path: Path) -> None:
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    _seed_integrated_financial(store)
    _seed_layer1_qa(
        store,
        [_CAL_DATES[-1]],
        status="pass",
        scope="financial_pit",
        checked_at=datetime(2026, 7, 19, 16, 0, tzinfo=SHANGHAI_TZ),
    )
    policy = _integration_policy()
    out_dir = tmp_path / "qlib_existing"
    export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    snapshot = _snapshot_tree_bytes(out_dir)
    assert snapshot

    _seed_layer1_qa(
        store,
        [_CAL_DATES[-1]],
        status="blocked",
        scope="financial_pit",
        checked_at=datetime(2026, 7, 21, 16, 0, tzinfo=SHANGHAI_TZ),
    )
    with pytest.raises(QuantError) as exc_blocked:
        export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[-1],
            universe_policy=policy,
            require_qa_passed=False,
            now_fn=lambda: _INTEGRATION_NOW,
        )
    assert exc_blocked.value.code == DATA_QUALITY_BLOCKER
    assert _snapshot_tree_bytes(out_dir) == snapshot


def test_skip_financial_ignores_blocked_financial_qa_and_removes_stale_financial_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    _seed_qlib_export_store(store)
    _seed_integrated_financial(store)
    _seed_layer1_qa(
        store,
        [_CAL_DATES[-1]],
        status="blocked",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW,
    )
    policy = _integration_policy()

    out_dir = tmp_path / "out_skip"
    stale_file = out_dir / "financial" / "sh600000" / "stale_q.data"
    stale_file.parent.mkdir(parents=True)
    stale_file.write_bytes(b"stale-financial")
    sibling_file = out_dir / "custom_sibling" / "keep.txt"
    sibling_file.parent.mkdir(parents=True)
    sibling_file.write_text("keep", encoding="utf-8")

    res = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
        include_financial=False,
        require_qa_passed=True,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert res.manifest.financial_exported is False
    assert res.manifest.financial_ann_date_shift_sessions == 1
    assert res.manifest.financial_instrument_count == 0
    assert res.manifest.financial_series == {}
    assert res.financial_dir is None
    assert res.financial_result is None
    assert not (out_dir / "financial").exists()
    assert sibling_file.read_text(encoding="utf-8") == "keep"
    assert (out_dir / "features" / "sh600000" / "close.day.bin").is_file()
    manifest_raw = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["schema_version"] == "1.1"
    assert manifest_raw["financial_exported"] is False

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))
    cli_out = tmp_path / "out_cli_skip"
    cli_stale = cli_out / "financial" / "sh600000" / "old_q.data"
    cli_stale.parent.mkdir(parents=True)
    cli_stale.write_bytes(b"old-financial")
    rc = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(cli_out),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[-1].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--skip-financial",
        ],
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert rc == EXIT_OK
    assert not (cli_out / "financial").exists()
    assert (cli_out / "features" / "sh600000" / "close.day.bin").is_file()
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].params["include_financial"] is False
    assert metas[0].params["skip_financial"] is True
    assert metas[0].params["ann_date_shift_sessions"] == 1


def test_empty_financial_pit_succeeds_without_financial_qa_and_removes_stale_dir(
    tmp_path: Path,
) -> None:
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    out_dir = tmp_path / "out_empty"
    stale_file = out_dir / "financial" / "sh600000" / "leftover_q.data"
    stale_file.parent.mkdir(parents=True)
    stale_file.write_bytes(b"leftover")
    sibling_file = out_dir / "notes" / "keep.txt"
    sibling_file.parent.mkdir(parents=True)
    sibling_file.write_text("keep", encoding="utf-8")

    res = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=_integration_policy(),
        require_qa_passed=True,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert res.manifest.schema_version == "1.1"
    assert res.manifest.financial_exported is False
    assert res.manifest.financial_instrument_count == 0
    assert res.manifest.financial_series == {}
    assert res.financial_dir is None
    assert res.financial_result is None
    assert not (out_dir / "financial").exists()
    assert sibling_file.read_text(encoding="utf-8") == "keep"


def test_ann_date_shift_validation_rejects_bad_values_before_any_reads(
    tmp_path: Path,
) -> None:
    store = DataStore(tmp_path / "empty_store")
    for idx, bad_shift in enumerate((-1, -10, True, False, 1.5, "1")):
        out_dir = tmp_path / f"bad_out_{idx}"
        with pytest.raises(QuantError) as exc_info:
            export_qlib(
                store,
                out_dir,
                ann_date_shift_sessions=bad_shift,  # type: ignore[arg-type]
            )
        assert exc_info.value.code == CFG_INVALID
        assert not out_dir.exists()


def test_cli_ann_date_shift_negative_cfg_invalid_and_zero_keeps_ann_date(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    _seed_qlib_export_store(store)
    _seed_integrated_financial(store)
    _seed_layer1_qa(
        store,
        [_CAL_DATES[-1]],
        status="pass",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW,
    )
    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    out_bad = tmp_path / "out_bad_shift"
    rc_bad = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(out_bad),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[-1].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--ann-date-shift-sessions",
            "-1",
        ],
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert rc_bad == EXIT_FAILED
    assert CFG_INVALID in capsys.readouterr().err
    assert not out_bad.exists()
    metas_bad = _load_all_run_metas(runs_dir)
    assert len(metas_bad) == 1
    assert metas_bad[0].status == "failed"
    assert metas_bad[0].error_code == CFG_INVALID

    out_zero = tmp_path / "out_zero_shift"
    rc_zero = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(out_zero),
            "--start",
            _CAL_DATES[0].isoformat(),
            "--end",
            _CAL_DATES[-1].isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--ann-date-shift-sessions",
            "0",
        ],
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert rc_zero == EXIT_OK
    manifest_raw = json.loads((out_zero / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["financial_ann_date_shift_sessions"] == 0
    fin_sh = out_zero / "financial" / "sh600000"
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ytd_q", 202601, date(2026, 7, 8)
    ) == pytest.approx(150.0)
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 2
    assert metas[1].params["ann_date_shift_sessions"] == 0
    assert metas[1].params["include_financial"] is True
    assert metas[1].params["skip_financial"] is False


class _SyntheticE2EPrimarySource(_SyntheticPrimarySource):
    """Offline Tushare-compatible source with index_daily & FinancialPitDataSource."""

    def __init__(
        self,
        *,
        index_daily: pd.DataFrame,
        financial_rows: list[dict[str, Any]],
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._index_daily = index_daily
        self._financial_rows = financial_rows

    def probe(self) -> dict[str, EndpointCapability]:
        caps = super().probe()
        caps["financial_pit"] = EndpointCapability(
            status="verified",
            verified_at=datetime(2026, 7, 15, 15, 30, tzinfo=SHANGHAI_TZ),
            note="offline vip ok",
        )
        return caps

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        if self._index_daily.empty:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)
        out = self._index_daily.loc[
            (self._index_daily["index_id"] == index_id)
            & (self._index_daily["trade_date"] >= start)
            & (self._index_daily["trade_date"] <= end)
        ]
        return out.reset_index(drop=True)

    def resolve_financial_batch_mode(self) -> Any:
        return "vip"

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        rows = [
            dict(rec)
            for rec in self._financial_rows
            if rec["report_period_end"] == period
        ]
        return pd.DataFrame(rows, columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        rows = [
            dict(rec)
            for rec in self._financial_rows
            if rec["ann_date"] == ann_date
        ]
        return pd.DataFrame(rows, columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        rows = [
            dict(rec)
            for rec in self._financial_rows
            if rec["instrument_id"] == instrument_id
        ]
        if start is not None:
            rows = [r for r in rows if r["report_period_end"] >= start]
        if end is not None:
            rows = [r for r in rows if r["report_period_end"] <= end]
        return pd.DataFrame(rows, columns=FINANCIAL_PIT_COLS)


def test_issue66_offline_e2e_sync_quality_export_v11_and_pit_zero_lookahead(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cal_dates, tables = _build_e2e_dataset()
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    now_dt = datetime(2026, 7, 15, 16, 0, tzinfo=SHANGHAI_TZ)
    resolved_end = cal_dates[-1]

    index_rows = [
        {
            "trade_date": td,
            "index_id": "XSHG:000300",
            "open": 3500.0 + 10.0 * idx,
            "high": 3520.0 + 10.0 * idx,
            "low": 3490.0 + 10.0 * idx,
            "close": 3510.0 + 10.0 * idx,
            "source": "tushare",
        }
        for idx, td in enumerate(cal_dates)
    ]
    financial_rows = _integrated_financial_rows()
    primary = _SyntheticE2EPrimarySource(
        index_daily=pd.DataFrame(index_rows),
        financial_rows=financial_rows,
        **tables,
    )

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, DataSource]:
        return {"tushare": primary}

    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    sync_datasets = [
        "trade_cal",
        "stock_basic",
        "namechange",
        "dividend",
        "index_daily",
        "daily",
        "adj_factor",
        "daily_basic",
        "stk_limit",
        "suspend",
        "industry_map",
        "financial_pit",
    ]
    rc_sync = main(
        [
            "data",
            "sync",
            "--start",
            cal_dates[0].isoformat(),
            "--end",
            resolved_end.isoformat(),
            "--datasets",
            *sync_datasets,
            "--index-ids",
            "XSHG:000300",
        ],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_sync == EXIT_OK

    store = DataStore(data_dir)
    financial_canonical = store.read_canonical("financial_pit")
    assert len(financial_canonical) == len(financial_rows)
    assert set(financial_canonical["update_flag"].tolist()) == {0, 1}
    market_logs = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    assert set(market_logs["trade_date"].tolist()) == set(cal_dates)

    rc_fin_check = main(
        [
            "data",
            "check",
            "--date",
            resolved_end.isoformat(),
            "--scope",
            "financial_pit",
            "--layer",
            "1",
        ],
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_fin_check == EXIT_OK
    fin_logs = store.read_quality_log_records(
        trade_date=resolved_end,
        layer="layer1",
        scope="financial_pit",
        latest_only=True,
    )
    assert len(fin_logs) == 1
    assert fin_logs[0].status in ("pass", "warning")

    qlib_dir = tmp_path / "qlib_e2e"
    rc_export = main(
        [
            "data",
            "export-qlib",
            "--output",
            str(qlib_dir),
            "--start",
            cal_dates[0].isoformat(),
            "--end",
            resolved_end.isoformat(),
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
    assert rc_export == EXIT_OK

    manifest_raw = json.loads((qlib_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest_raw["schema_version"] == "1.1"
    assert manifest_raw["financial_exported"] is True
    assert manifest_raw["financial_instrument_count"] == 2
    assert manifest_raw["financial_series"]["net_profit_attr_ttm_q"][
        "metric_kind"
    ] == "flow_ytd"
    assert manifest_raw["financial_series"]["net_profit_attr_ttm_q"][
        "derivation"
    ] == "ttm"
    assert "$close / $factor" in manifest_raw["financial_series"]["eps_raw_q"]["warning"]

    # Pure NumPy daily + benchmark readback
    _, close_arr = read_qlib_bin(qlib_dir / "features" / "sh600000" / "close.day.bin")
    _, factor_arr = read_qlib_bin(qlib_dir / "features" / "sh600000" / "factor.day.bin")
    assert len(close_arr) == len(cal_dates)
    assert all(float(c / factor_arr[i]) > 0.0 for i, c in enumerate(close_arr))
    bench_rows = read_instruments_txt(qlib_dir / "instruments" / "benchmarks.txt")
    assert bench_rows == [("SH000300", cal_dates[0].isoformat(), resolved_end.isoformat())]
    _, bench_close = read_qlib_bin(qlib_dir / "features" / "sh000300" / "close.day.bin")
    assert abs(float(bench_close[0]) - 3510.0) < 1e-4

    # Pure PIT binary readback with restatement
    fin_sh = qlib_dir / "financial" / "sh600000"
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ytd_q", 202601, date(2026, 7, 8)
    ) == pytest.approx(120.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ytd_q", 202601, date(2026, 7, 9)
    ) == pytest.approx(150.0)
    assert _query_pit_period(
        fin_sh, "net_profit_attr_ttm_q", 202601, date(2026, 7, 9)
    ) == pytest.approx(450.0)

    # Mutate market & financial rows strictly AFTER resolved_end, then re-export
    future_day = date(2026, 7, 16)
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": future_day,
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
        ),
        source="tushare",
    )
    store.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": future_day,
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 99.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "daily_basic",
        pd.DataFrame(
            [
                {
                    "trade_date": future_day,
                    "instrument_id": "XSHG:600000",
                    "turnover_rate": 0.99,
                    "circ_mv_cny": 1.0,
                    "total_mv_cny": 1.0,
                    "pe_ttm": 99.0,
                    "pb": 99.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )
    future_fin_rows = [
        _make_fin_row(
            report_period=202601,
            ann_date=future_day,
            update_flag=1,
            value=999.0,
        ),
        _make_fin_row(
            report_period=202602,
            ann_date=future_day,
            value=888.0,
        ),
    ]
    store.write_canonical(
        "financial_pit",
        pd.DataFrame(future_fin_rows),
        source="tushare",
    )

    # Writing new financial_pit rows bumps financial_pit generation -> stale until re-checked.
    qlib_future_dir = tmp_path / "qlib_e2e_future"
    export_future_argv = [
        "data",
        "export-qlib",
        "--output",
        str(qlib_future_dir),
        "--start",
        cal_dates[0].isoformat(),
        "--end",
        resolved_end.isoformat(),
        "--min-listed-sessions",
        "0",
        "--adv-window",
        "1",
        "--min-adv-cny",
        "5000000",
        "--no-full-adv-window",
    ]
    assert (
        main(export_future_argv, source_factory=_factory, now_fn=lambda: now_dt)
        == EXIT_BLOCKED
    )
    assert not qlib_future_dir.exists()
    assert (
        main(
            [
                "data",
                "check",
                "--date",
                resolved_end.isoformat(),
                "--layer",
                "1",
                "--scope",
                "financial_pit",
            ],
            source_factory=_factory,
            now_fn=lambda: now_dt,
        )
        == EXIT_OK
    )
    rc_future = main(
        export_future_argv,
        source_factory=_factory,
        now_fn=lambda: now_dt,
    )
    assert rc_future == EXIT_OK
    assert _snapshot_tree_bytes(qlib_dir) == _snapshot_tree_bytes(qlib_future_dir)


def test_financial_qa_gate_skipped_when_all_rows_ann_after_resolved_end(
    tmp_path: Path,
) -> None:
    policy = _integration_policy()
    for idx, qa_mode in enumerate(("blocked", "missing")):
        store = DataStore(tmp_path / f"store_future_ann_{idx}")
        _seed_qlib_export_store(store)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period=202601,
                        ann_date=date(2026, 7, 20),
                        value=123.0,
                    )
                ]
            ),
        )
        if qa_mode == "blocked":
            _seed_layer1_qa(
                store,
                [_CAL_DATES[-1]],
                status="blocked",
                scope="financial_pit",
                checked_at=_INTEGRATION_NOW,
            )
        out_dir = tmp_path / f"out_future_ann_{idx}"
        stale = out_dir / "financial" / "sh600000" / "old_q.data"
        stale.parent.mkdir(parents=True)
        stale.write_bytes(b"stale")

        res = export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[-1],
            universe_policy=policy,
            require_qa_passed=True,
            now_fn=lambda: _INTEGRATION_NOW,
        )
        assert res.manifest.financial_exported is False
        assert res.manifest.financial_instrument_count == 0
        assert res.manifest.financial_series == {}
        assert res.financial_dir is None
        assert res.financial_result is None
        assert not (out_dir / "financial").exists()


def test_financial_qa_gate_skipped_when_rows_filtered_by_shift_or_calendar_end(
    tmp_path: Path,
) -> None:
    policy = _integration_policy()
    for idx, qa_mode in enumerate(("blocked", "missing")):
        store = DataStore(tmp_path / f"store_shift_filtrated_{idx}")
        _seed_qlib_export_store(store)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period=202601,
                        ann_date=_CAL_DATES[-1],
                        value=123.0,
                    )
                ]
            ),
        )
        if qa_mode == "blocked":
            _seed_layer1_qa(
                store,
                [_CAL_DATES[-1]],
                status="blocked",
                scope="financial_pit",
                checked_at=_INTEGRATION_NOW,
            )
        out_dir = tmp_path / f"out_shift_filtrated_{idx}"
        stale = out_dir / "financial" / "sh600000" / "old_q.data"
        stale.parent.mkdir(parents=True)
        stale.write_bytes(b"stale")

        res = export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[-1],
            universe_policy=policy,
            require_qa_passed=True,
            now_fn=lambda: _INTEGRATION_NOW,
        )
        assert res.manifest.financial_exported is False
        assert res.manifest.financial_instrument_count == 0
        assert res.manifest.financial_series == {}
        assert res.financial_dir is None
        assert res.financial_result is None
        assert not (out_dir / "financial").exists()


def test_financial_qa_gate_unexpected_status_fails_closed_even_allow_unverified(
    tmp_path: Path,
) -> None:
    store = DataStore(tmp_path / "store_unexpected_status")
    _seed_qlib_export_store(store)
    _seed_integrated_financial(store)
    store.append_quality_log(
        pd.DataFrame(
            [
                {
                    "trade_date": _CAL_DATES[-1],
                    "layer": "layer1",
                    "scope": "financial_pit",
                    "status": "mystery",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": _INTEGRATION_NOW,
                    "available_at": _INTEGRATION_NOW,
                    "availability_basis": "observed",
                    "report_uri": None,
                }
            ]
        )
    )
    policy = _integration_policy()
    for require_qa in (True, False):
        out_dir = tmp_path / f"out_unexpected_status_{require_qa}"
        with pytest.raises(QuantError) as exc_info:
            export_qlib(
                store,
                out_dir,
                start=_CAL_DATES[0],
                end=_CAL_DATES[-1],
                universe_policy=policy,
                require_qa_passed=require_qa,
                now_fn=lambda: _INTEGRATION_NOW,
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["scope"] == "financial_pit"
        assert exc_info.value.details["status"] == "mystery"
        assert not out_dir.exists()


def test_non_empty_financial_pit_with_null_ann_date_blocks_without_mutating_output(
    tmp_path: Path,
) -> None:
    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store)
    policy = _integration_policy()
    out_dir = tmp_path / "qlib_existing"
    export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[-1],
        universe_policy=policy,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    snapshot = _snapshot_tree_bytes(out_dir)
    assert snapshot

    store.write_canonical(
        "financial_pit",
        pd.DataFrame(
            [
                _make_fin_row(
                    report_period=202601,
                    ann_date=None,
                    value=100.0,
                )
            ]
        ),
    )
    with pytest.raises(QuantError) as exc_info:
        export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[-1],
            universe_policy=policy,
            require_qa_passed=False,
            now_fn=lambda: _INTEGRATION_NOW,
        )
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert "ann_date" in exc_info.value.message
    assert _snapshot_tree_bytes(out_dir) == snapshot


# ---------------------------------------------------------------------------
# Phase 1.6 / T1.6.5 (Issue #83) — Unified open-session cutoff
# ---------------------------------------------------------------------------


_CUTOFF_FRIDAY = date(2026, 7, 17)
_CUTOFF_SATURDAY = date(2026, 7, 18)
_CUTOFF_SUNDAY = date(2026, 7, 19)


def _seed_open_session_cutoff_store(root: Path) -> DataStore:
    store = DataStore(root)
    store.write_canonical(
        "trade_cal",
        pd.DataFrame(
            [
                {"exchange": "XSHG", "trade_date": _CUTOFF_FRIDAY, "is_open": True},
                {"exchange": "XSHG", "trade_date": _CUTOFF_SATURDAY, "is_open": False},
                {"exchange": "XSHG", "trade_date": _CUTOFF_SUNDAY, "is_open": False},
            ]
        ),
    )
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": _CUTOFF_FRIDAY,
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.8,
                    "low": 9.9,
                    "close": 10.5,
                    "pre_close": 10.0,
                    "volume_shares": 1_000_000,
                    "turnover_cny": 10_500_000.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
    )
    store.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": _CUTOFF_FRIDAY,
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 2.0,
                    "source": "tushare",
                }
            ]
        ),
        source="tushare",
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
        "financial_pit",
        pd.DataFrame(
            [
                _make_fin_row(
                    report_period=202601,
                    ann_date=_CUTOFF_FRIDAY,
                    field="roe_wa",
                    metric_kind="ratio",
                    value=0.10,
                ),
                _make_fin_row(
                    report_period=202602,
                    ann_date=_CUTOFF_SUNDAY,
                    field="roe_wa",
                    metric_kind="ratio",
                    value=0.20,
                ),
            ]
        ),
    )
    _seed_layer1_qa(store, [_CUTOFF_FRIDAY], status="pass")
    _seed_layer1_qa(store, [_CUTOFF_FRIDAY], status="pass", scope="financial_pit")
    return store


def test_unified_export_freezes_last_open_date_for_financial_and_gate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    friday = _CUTOFF_FRIDAY
    sunday = _CUTOFF_SUNDAY
    calendar = TradingCalendar([friday])
    store = _seed_open_session_cutoff_store(tmp_path / "shared_store")

    prepared_cutoffs: list[date] = []
    gate_cutoffs: list[date] = []
    market_gate_dates: list[tuple[date, ...]] = []
    quality_gate_scopes: list[str] = []
    original_prepare = qlib_export_module.prepare_qlib_financial_export
    original_require_export = DataReadiness.require_export
    original_read_quality_log = store.read_quality_log

    def record_prepare(*args: Any, **kwargs: Any) -> Any:
        prepared_cutoffs.append(kwargs["as_of_date"])
        return original_prepare(*args, **kwargs)

    def record_require_export(self: DataReadiness, request: Any) -> Any:
        if request.market_dates:
            market_gate_dates.append(tuple(request.market_dates))
        if request.financial_as_of is not None:
            gate_cutoffs.append(request.financial_as_of)
        return original_require_export(self, request)

    def record_quality_log_scope(*args: Any, **kwargs: Any) -> Any:
        quality_gate_scopes.append(kwargs.get("scope", "market"))
        return original_read_quality_log(*args, **kwargs)

    monkeypatch.setattr(qlib_export_module, "prepare_qlib_financial_export", record_prepare)
    monkeypatch.setattr(DataReadiness, "require_export", record_require_export)
    monkeypatch.setattr(store, "read_quality_log", record_quality_log_scope)

    common_kwargs = {
        "start": friday,
        "universe_policy": _integration_policy(),
        "calendar": calendar,
        "now_fn": lambda: _INTEGRATION_NOW,
        "ann_date_shift_sessions": 0,
    }
    out_friday = tmp_path / "out_friday"
    out_sunday = tmp_path / "out_sunday"
    result_friday = export_qlib(store, out_friday, end=friday, **common_kwargs)
    result_sunday = export_qlib(store, out_sunday, end=sunday, **common_kwargs)

    assert result_friday.manifest.end_date == friday
    assert result_sunday.manifest.end_date == friday
    assert result_sunday.manifest.schema_version == "1.1"
    assert result_sunday.manifest.financial_exported is True
    assert prepared_cutoffs == [friday, friday]
    assert gate_cutoffs == [friday, friday]
    assert market_gate_dates == [(friday,), (friday,)]
    assert quality_gate_scopes == ["market", "financial_pit", "market", "financial_pit"]
    assert _snapshot_tree_bytes(out_sunday) == _snapshot_tree_bytes(out_friday)
    assert result_friday.manifest.source_data_dir == str(store.root)
    assert result_sunday.manifest.source_data_dir == str(store.root)
    manifest_raw = json.loads((out_sunday / "export_manifest.json").read_text(encoding="utf-8"))
    assert "financial_as_of_date" not in manifest_raw
    assert _query_pit_period(
        out_sunday / "financial" / "sh600000", "roe_wa_q", 202601, friday
    ) == pytest.approx(0.10)
    assert _query_pit_period(
        out_sunday / "financial" / "sh600000", "roe_wa_q", 202602, sunday
    ) is None

    # Friday financial QA does NOT cover Sunday announcement (uncovered_financial_window)
    with pytest.raises(QuantError) as exc_standalone_stale:
        export_qlib_financial(
            store,
            tmp_path / "standalone_sunday_stale",
            as_of_date=sunday,
            ann_date_shift_sessions=0,
            calendar=calendar,
            now_fn=lambda: _INTEGRATION_NOW,
        )
    assert exc_standalone_stale.value.code == DATA_QUALITY_BLOCKER
    assert exc_standalone_stale.value.details["reason"] == "uncovered_financial_window"
    assert not (tmp_path / "standalone_sunday_stale").exists()

    # Once Sunday financial QA passes, standalone Sunday export includes Sunday announcement
    _seed_layer1_qa(
        store,
        [sunday],
        status="pass",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW,
    )
    standalone = export_qlib_financial(
        store,
        tmp_path / "standalone_sunday",
        as_of_date=sunday,
        ann_date_shift_sessions=0,
        calendar=calendar,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert standalone.as_of_date == sunday
    assert _query_pit_period(
        standalone.financial_dir / "sh600000", "roe_wa_q", 202602, sunday
    ) == pytest.approx(0.20)
    sunday_records, _, _ = _read_pit_series(
        standalone.financial_dir / "sh600000", "roe_wa_q"
    )
    assert (20260719, 202602) in [(d, period) for d, period, _, _ in sunday_records]

    _seed_layer1_qa(
        store,
        [sunday],
        status="blocked",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW + timedelta(days=1),
    )
    out_sunday_future_block = tmp_path / "out_sunday_future_block"
    export_qlib(store, out_sunday_future_block, end=sunday, **common_kwargs)
    assert gate_cutoffs[-1] == friday
    assert market_gate_dates[-1] == (friday,)
    assert _snapshot_tree_bytes(out_sunday_future_block) == _snapshot_tree_bytes(out_friday)

    out_standalone_blocked = tmp_path / "standalone_sunday_blocked"
    with pytest.raises(QuantError) as exc_standalone_blocked:
        export_qlib_financial(
            store,
            out_standalone_blocked,
            as_of_date=sunday,
            ann_date_shift_sessions=0,
            calendar=calendar,
            now_fn=lambda: _INTEGRATION_NOW,
        )
    assert exc_standalone_blocked.value.code == DATA_QUALITY_BLOCKER
    assert exc_standalone_blocked.value.details["scope"] == "financial_pit"
    assert exc_standalone_blocked.value.details["trade_date"] == sunday.isoformat()
    assert not out_standalone_blocked.exists()


def test_unified_closed_end_friday_financial_block_preserves_existing_output(
    tmp_path: Path,
) -> None:
    friday = _CUTOFF_FRIDAY
    sunday = _CUTOFF_SUNDAY
    calendar = TradingCalendar([friday])
    store = _seed_open_session_cutoff_store(tmp_path / "shared_store")
    common_kwargs = {
        "start": friday,
        "universe_policy": _integration_policy(),
        "calendar": calendar,
        "now_fn": lambda: _INTEGRATION_NOW,
        "ann_date_shift_sessions": 0,
    }
    out_dir = tmp_path / "existing_output"
    export_qlib(store, out_dir, end=friday, **common_kwargs)
    original_output = _snapshot_tree_bytes(out_dir)
    assert original_output

    _seed_layer1_qa(
        store,
        [friday],
        status="blocked",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW + timedelta(days=1),
    )
    _seed_layer1_qa(
        store,
        [sunday],
        status="pass",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW + timedelta(days=2),
    )
    with pytest.raises(QuantError) as exc_info:
        export_qlib(store, out_dir, end=sunday, **common_kwargs)
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert exc_info.value.details["scope"] == "financial_pit"
    assert exc_info.value.details["trade_date"] == friday.isoformat()
    assert _snapshot_tree_bytes(out_dir) == original_output

    standalone = export_qlib_financial(
        store,
        tmp_path / "standalone_sunday_pass",
        as_of_date=sunday,
        ann_date_shift_sessions=0,
        calendar=calendar,
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert standalone.as_of_date == sunday
    assert _query_pit_period(
        standalone.financial_dir / "sh600000", "roe_wa_q", 202602, sunday
    ) == pytest.approx(0.20)


def test_unified_export_closed_only_calendar_range_is_cfg_invalid(tmp_path: Path) -> None:
    store = DataStore(tmp_path / "store")
    out_dir = tmp_path / "out"
    with pytest.raises(QuantError) as exc_info:
        export_qlib(
            store,
            out_dir,
            start=date(2026, 7, 18),
            end=date(2026, 7, 19),
            calendar=TradingCalendar([date(2026, 7, 17)]),
        )
    assert exc_info.value.code == CFG_INVALID
    assert not out_dir.exists()


def test_cli_closed_end_cutoff_exit_codes_and_run_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    friday = _CUTOFF_FRIDAY
    sunday = _CUTOFF_SUNDAY
    data_dir = tmp_path / "shared_store"
    runs_dir = tmp_path / "runs"
    store = _seed_open_session_cutoff_store(data_dir)
    monkeypatch.setenv("QUANT_DATA_DIR", str(data_dir))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_dir))

    def cli_args(output: Path, *, start: date = friday, end: date = sunday) -> list[str]:
        return [
            "data",
            "export-qlib",
            "--output",
            str(output),
            "--start",
            start.isoformat(),
            "--end",
            end.isoformat(),
            "--min-listed-sessions",
            "0",
            "--adv-window",
            "1",
            "--min-adv-cny",
            "1000000",
            "--no-full-adv-window",
            "--ann-date-shift-sessions",
            "0",
        ]

    def meta_for(output: Path) -> RunMeta:
        return next(
            meta
            for meta in _load_all_run_metas(runs_dir)
            if meta.params["output"] == str(output)
        )

    out_success = tmp_path / "cli_success"
    rc_success = main(cli_args(out_success), now_fn=lambda: _INTEGRATION_NOW)
    assert rc_success == EXIT_OK
    capsys.readouterr()
    success_meta = meta_for(out_success)
    assert success_meta.status == "success"
    assert success_meta.error_code is None
    assert success_meta.params["end"] == sunday.isoformat()
    assert str(out_success / "export_manifest.json") in success_meta.artifacts
    success_manifest = json.loads(
        (out_success / "export_manifest.json").read_text(encoding="utf-8")
    )
    assert success_manifest["schema_version"] == "1.1"
    assert success_manifest["end_date"] == friday.isoformat()

    out_empty = tmp_path / "cli_empty"
    rc_empty = main(
        cli_args(out_empty, start=_CUTOFF_SATURDAY, end=sunday),
        now_fn=lambda: _INTEGRATION_NOW,
    )
    assert rc_empty == EXIT_FAILED
    assert CFG_INVALID in capsys.readouterr().err
    empty_meta = meta_for(out_empty)
    assert empty_meta.status == "failed"
    assert empty_meta.error_code == CFG_INVALID
    assert not out_empty.exists()

    _seed_layer1_qa(
        store,
        [friday],
        status="blocked",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW + timedelta(days=1),
    )
    _seed_layer1_qa(
        store,
        [sunday],
        status="pass",
        scope="financial_pit",
        checked_at=_INTEGRATION_NOW + timedelta(days=2),
    )
    out_blocked = tmp_path / "cli_blocked"
    rc_blocked = main(cli_args(out_blocked), now_fn=lambda: _INTEGRATION_NOW)
    assert rc_blocked == EXIT_BLOCKED
    assert DATA_QUALITY_BLOCKER in capsys.readouterr().err
    blocked_meta = meta_for(out_blocked)
    assert blocked_meta.status == "blocked"
    assert blocked_meta.error_code == DATA_QUALITY_BLOCKER
    assert not out_blocked.exists()
    assert len(_load_all_run_metas(runs_dir)) == 3


# ---------------------------------------------------------------------------
# Phase 1.6 / T1.6.6 (#85) — Enabled Gate Registry Preflight & Future Partition Isolation
# ---------------------------------------------------------------------------


def test_export_qlib_stale_v1_policy_preserves_existing_output(tmp_path: Path) -> None:
    from qw.data.quality_evidence import policy_fingerprint

    store = DataStore(tmp_path / "store")
    _seed_qlib_export_store(store)
    out_dir = tmp_path / "out"
    day = _CAL_DATES[0]
    export_qlib(store, out_dir, start=day, end=day)
    before = {p.relative_to(out_dir): p.read_bytes() for p in out_dir.rglob("*") if p.is_file()}

    legacy = policy_fingerprint("market").replace("market-layer1-v2:", "market-layer1-v1:")
    seed_layer1_qa_records(store, [day], scope="market", policy_fingerprint=legacy)
    with pytest.raises(QuantError) as err:
        export_qlib(store, out_dir, start=day, end=day)
    assert err.value.code == DATA_QUALITY_BLOCKER
    assert err.value.details["stale_count"] == 1
    assert err.value.details["expected_policy_fingerprint"].startswith("market-layer1-v2:")
    assert {
        p.relative_to(out_dir): p.read_bytes() for p in out_dir.rglob("*") if p.is_file()
    } == before


def test_export_qlib_interrupted_overwrite_does_not_leave_old_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = DataStore(tmp_path / "store")
    _seed_qlib_export_store(store)
    out_dir = tmp_path / "out"
    day = _CAL_DATES[0]
    original = export_qlib(store, out_dir, start=day, end=day, include_financial=False)
    assert original.manifest_path.is_file()

    real_write = qlib_export_module._write_qlib_bin
    written: list[Path] = []

    def fail_after_first_file(target: Path, start_idx: int, values: np.ndarray) -> Path:
        if written:
            raise OSError("injected feature write failure")
        result = real_write(target, start_idx, values)
        written.append(result)
        return result

    monkeypatch.setattr(qlib_export_module, "_write_qlib_bin", fail_after_first_file)
    with pytest.raises(OSError, match="injected feature write failure"):
        export_qlib(store, out_dir, start=day, end=day, include_financial=False)
    assert written and written[0].is_file()
    assert not original.manifest_path.exists()


def test_export_qlib_enabled_gate_rejects_corrupt_or_missing_registry_no_cleanup(
    tmp_path: Path,
) -> None:
    """Enabled market gate validates canonical_generations before selecting evidence,
    failing closed even under require_qa_passed=False without touching output_dir."""
    from qw.data.quality_evidence import policy_fingerprint

    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store, seed_qa=True)
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )
    out_dir = tmp_path / "qlib_out"
    export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[2],
        universe_policy=policy,
    )
    sentinel = (out_dir / "export_manifest.json").read_bytes()

    # 1. Corrupt registry -> blocks even with require_qa_passed=False & leaves output untouched
    gen_path = store.canonical_path("canonical_generations")
    gen_path.write_bytes(b"corrupt-registry-bytes")
    with pytest.raises(QuantError) as exc_corrupt:
        export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[2],
            universe_policy=policy,
            require_qa_passed=False,
        )
    assert exc_corrupt.value.code == DATA_QUALITY_BLOCKER
    assert (out_dir / "export_manifest.json").read_bytes() == sentinel

    # 2. Missing registry while non-NULL generation evidence exists on ANY date/scope -> blocks
    store2 = DataStore(tmp_path / "data_store_missing")
    _seed_qlib_export_store(store2, seed_qa=False)
    checked_now = datetime(2025, 1, 15, 16, 0, tzinfo=SHANGHAI_TZ)
    store2.append_quality_log(
        QualityLogRecord(
            trade_date=date(2020, 1, 2),
            layer="layer1",
            scope="market",
            status="pass",
            blocker_count=0,
            warning_count=0,
            checked_at=checked_now,
            available_at=checked_now,
            availability_basis="observed",
            data_generation=0,
            policy_fingerprint=policy_fingerprint("market"),
        )
    )
    store2.canonical_path("canonical_generations").unlink()
    with pytest.raises(QuantError) as exc_missing:
        export_qlib(
            store2,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[2],
            universe_policy=policy,
            require_qa_passed=False,
        )
    assert exc_missing.value.code == DATA_QUALITY_BLOCKER
    assert (out_dir / "export_manifest.json").read_bytes() == sentinel


def test_export_qlib_ignores_non_participating_future_corrupt_financial_partition(
    tmp_path: Path,
) -> None:
    """Unified export_qlib succeeds when a future financial_pit partition has corrupt
    update_flag schema but zero rows participating <= resolved_end."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store, seed_qa=True)
    future_part = store.canonical_path("financial_pit", year=2099)
    future_part.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pydict(
            {
                "instrument_id": ["XSHG:600000"],
                "report_period_end": [date(2099, 3, 31)],
                "report_period": [209901],
                "ann_date": [date(2099, 4, 25)],
                "update_flag": [1.0],
                "report_type": ["1"],
                "statement": ["income"],
                "field": ["revenue"],
                "metric_kind": ["flow_ytd"],
                "value": [100.0],
                "source": ["tushare"],
            },
            schema=pa.schema(
                [
                    ("instrument_id", pa.string()),
                    ("report_period_end", pa.date32()),
                    ("report_period", pa.int32()),
                    ("ann_date", pa.date32()),
                    ("update_flag", pa.float64()),
                    ("report_type", pa.string()),
                    ("statement", pa.string()),
                    ("field", pa.string()),
                    ("metric_kind", pa.string()),
                    ("value", pa.float64()),
                    ("source", pa.string()),
                ]
            ),
        ),
        future_part,
    )

    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )
    out_dir = tmp_path / "qlib_ok"
    res = export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[2],
        universe_policy=policy,
        include_financial=True,
    )
    assert res.feature_files_written > 0
    assert not (out_dir / "financial").exists()


def test_export_qlib_corrupt_evidence_seq_blocks_even_allow_unverified(
    tmp_path: Path,
) -> None:
    """Corrupt quality_log.evidence_seq blocks unified export_qlib even with
    require_qa_passed=False and leaves existing output untouched."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    store = DataStore(tmp_path / "data_store")
    _seed_qlib_export_store(store, seed_qa=True)
    policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=1_000_000.0,
        require_full_adv_window=False,
    )
    out_dir = tmp_path / "qlib_out"
    export_qlib(
        store,
        out_dir,
        start=_CAL_DATES[0],
        end=_CAL_DATES[2],
        universe_policy=policy,
    )
    sentinel = (out_dir / "export_manifest.json").read_bytes()

    qlog_path = store.canonical_path("quality_log")
    tbl = pq.read_table(qlog_path)
    # Replace evidence_seq with a duplicate sequence across rows
    corrupt_tbl = tbl.set_column(
        tbl.schema.get_field_index("evidence_seq"),
        "evidence_seq",
        pa.array([1] * tbl.num_rows, type=pa.int64()),
    )
    pq.write_table(corrupt_tbl, qlog_path)

    with pytest.raises(QuantError) as exc_info:
        export_qlib(
            store,
            out_dir,
            start=_CAL_DATES[0],
            end=_CAL_DATES[2],
            universe_policy=policy,
            require_qa_passed=False,
        )
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert (out_dir / "export_manifest.json").read_bytes() == sentinel



