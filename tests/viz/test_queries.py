"""Offline unit and contract tests for read-only viz Parquet queries (Issue #87)."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import qw.viz.queries as queries_mod
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.data.store import CANONICAL_SPECS
from qw.viz.queries import (
    FINANCIAL_FIELD_GROUPS,
    FINANCIAL_GROUP_ORDER,
    enumerate_canonical_files,
    query_financial_pit,
    query_quality_log,
    query_stock_overview,
    query_store_overview,
    search_instruments,
)


def _write_dataset(
    root: Path,
    dataset: str,
    rows: list[dict[str, object]],
    *,
    year: int | None = None,
    schema: pa.Schema | None = None,
) -> Path:
    spec = CANONICAL_SPECS[dataset]
    target_schema = schema if schema is not None else spec.schema
    canonical = root / "canonical"
    if spec.partitioned_by_year:
        assert year is not None, f"year required for partitioned dataset {dataset}"
        path = canonical / dataset / f"year={year}" / "part.parquet"
    else:
        path = canonical / f"{dataset}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        columns = {name: [r.get(name) for r in rows] for name in target_schema.names}
        table = pa.table(columns, schema=target_schema)
    else:
        table = pa.table(
            {field.name: pa.array([], type=field.type) for field in target_schema},
            schema=target_schema,
        )
    pq.write_table(table, path)
    return path


def _make_weekdays(start: date, count: int) -> list[date]:
    days: list[date] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


class TestReadOnlySafetyAndEnumeration:
    def test_missing_root_and_missing_canonical_create_nothing(self, tmp_path: Path) -> None:
        missing_root = tmp_path / "never_created"
        assert not missing_root.exists()

        overview = query_store_overview(missing_root)
        assert overview.state == "missing_root"
        assert overview.available_tables == ()

        search = search_instruments(missing_root, query="000001")
        assert search.store_state == "missing_root"
        assert search.options == ()

        stock = query_stock_overview(missing_root, "000001.SZ", today=date(2026, 3, 27))
        assert stock.store_state == "missing_root"
        assert stock.bars == ()

        fin = query_financial_pit(missing_root, "000001.SZ", today=date(2026, 3, 27))
        assert fin.store_state == "missing_root"
        assert fin.cutoff_date is None
        assert fin.can_plot_trend is False

        qlog = query_quality_log(missing_root)
        assert qlog.store_state == "missing_root"
        assert qlog.table_exists is False

        # Strict prohibition: never create directories, qw.duckdb, or run_meta.json
        assert not missing_root.exists()

        empty_root = tmp_path / "empty_root"
        empty_root.mkdir()
        ov_empty = query_store_overview(empty_root)
        assert ov_empty.state == "missing_canonical"
        assert list(empty_root.iterdir()) == []

    def test_enumerate_only_standard_published_canonical_files(self, tmp_path: Path) -> None:
        canonical = tmp_path / "canonical"
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10200.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        # Write temp/backup/non-standard noise files that MUST be ignored
        (canonical / "daily" / "year=2026" / ".part.parquet.tmp_123").write_bytes(b"corrupt")
        (canonical / "daily" / "year=2026" / "extra.parquet").write_bytes(b"corrupt")
        (canonical / "daily" / "year=notayear").mkdir(parents=True)
        (canonical / "daily" / "year=notayear" / "part.parquet").write_bytes(b"corrupt")
        (canonical / ".publish.lock").write_bytes(b"")
        (canonical / "stock_basic.parquet.bak").write_bytes(b"corrupt")

        files = enumerate_canonical_files(canonical, "daily")
        assert files == (canonical / "daily" / "year=2026" / "part.parquet",)
        assert enumerate_canonical_files(canonical, "stock_basic") == ()

        # Overview must succeed without reading noise files and without creating qw.duckdb
        ov = query_store_overview(tmp_path)
        assert ov.state == "ready"
        assert "daily" in ov.available_tables
        assert "stock_basic" in ov.missing_tables
        assert ov.latest_daily_date == date(2026, 3, 2)
        assert ov.instrument_count == 1
        assert ov.instrument_source == "daily"
        assert not (tmp_path / "qw.duckdb").exists()
        assert not (tmp_path / "run_meta.json").exists()

    def test_distinguishes_empty_parquet_table_from_missing_and_zero_values(
        self, tmp_path: Path
    ) -> None:
        _write_dataset(tmp_path, "stock_basic", [])
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        ov = query_store_overview(tmp_path)
        # stock_basic exists as 0-row Parquet, so search/overview falls back to daily
        assert "stock_basic" in ov.available_tables
        assert "trade_cal" in ov.missing_tables
        assert ov.instrument_source == "daily"
        assert ov.instrument_count == 1
        # Zero volume row is preserved as zero_volume, NOT empty/missing
        stock = query_stock_overview(tmp_path, "000001.SZ", today=date(2026, 3, 2))
        assert len(stock.bars) == 1
        assert stock.bars[0].bar_status == "zero_volume"
        assert stock.bars[0].volume_shares == 0

    def test_single_transient_retry_succeeds_but_corrupt_parquet_raises_blocker(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.9,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 500,
                    "turnover_cny": 5050.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )

        # Simulate one transient file-not-found race on first attempt, then normal execution
        real_open = queries_mod._open_memory_duckdb
        attempts = 0

        class _FlakyCon:
            def execute(self, *args: object, **kwargs: object) -> object:
                raise duckdb.IOException("No such file or directory: replaced partition")

            def close(self) -> None:
                pass

        def _flaky_open() -> duckdb.DuckDBPyConnection:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return _FlakyCon()  # type: ignore[return-value]
            return real_open()

        monkeypatch.setattr(queries_mod, "_open_memory_duckdb", _flaky_open)
        ov = query_store_overview(tmp_path)
        assert attempts == 2
        assert ov.latest_daily_date == date(2026, 3, 2)

        # Corrupt Parquet MUST raise DATA_QUALITY_BLOCKER and never look empty
        monkeypatch.setattr(queries_mod, "_open_memory_duckdb", real_open)
        corrupt_path = tmp_path / "canonical" / "stock_basic.parquet"
        corrupt_path.write_bytes(b"NOT_A_VALID_PARQUET_FILE")
        with pytest.raises(QuantError) as exc_info:
            query_store_overview(tmp_path)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER


class TestStockOverviewPanel:
    def test_dual_exchange_calendar_dedup_and_default_120_session_window_no_backfill(
        self, tmp_path: Path
    ) -> None:
        # Build 130 open sessions across dual exchanges (SSE + SZSE) + 1 future session
        sessions = _make_weekdays(date(2025, 9, 1), 131)
        today = sessions[129]
        future_session = sessions[130]

        cal_rows: list[dict[str, object]] = []
        for idx, d in enumerate(sessions):
            cal_rows.append({"exchange": "SSE", "trade_date": d, "is_open": True})
            # Mix SZSE is_open=False on every 5th day to verify BOOL_OR keeps it open
            cal_rows.append({"exchange": "SZSE", "trade_date": d, "is_open": idx % 5 != 0})
        _write_dataset(tmp_path, "trade_cal", cal_rows)

        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": "000001.SZ",
                    "symbol": "000001",
                    "exchange": "SZSE",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(1991, 4, 3),
                    "delist_date": None,
                },
                {
                    "instrument_id": "600000.SH",
                    "symbol": "600000",
                    "exchange": "SSE",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(1999, 11, 10),
                    "delist_date": None,
                },
            ],
        )

        # Last 120 sessions are sessions[10:130].
        # Give benchmark stock 600000.SH bars on all 130 sessions + future_session.
        # Give target stock 000001.SZ bars on sessions[0:10] (older than 120-window!),
        # skip sessions[20:25] as suspended, skip sessions[30:35] as missing bars (NOT suspended),
        # and make sessions[40] zero volume (no suspend entry).
        window_120 = sessions[10:130]
        suspended_days = set(window_120[10:15])
        missing_days = set(window_120[20:25])
        zero_vol_day = window_120[30]

        daily_by_year: dict[int, list[dict[str, object]]] = {}
        for d in [*sessions[:130], future_session]:
            daily_by_year.setdefault(d.year, []).append(
                {
                    "trade_date": d,
                    "instrument_id": "600000.SH",
                    "open": 8.0,
                    "high": 8.2,
                    "low": 7.9,
                    "close": 8.1,
                    "pre_close": 8.0,
                    "volume_shares": 100_000,
                    "turnover_cny": 810_000.0,
                    "source": "tushare",
                }
            )
            if d == future_session or d in suspended_days or d in missing_days:
                continue
            vol = 0 if d == zero_vol_day else 250_000
            daily_by_year[d.year].append(
                {
                    "trade_date": d,
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.6,
                    "low": 9.8,
                    "close": 10.4,
                    "pre_close": 10.0,
                    "volume_shares": vol,
                    "turnover_cny": float(vol) * 10.4,
                    "source": "tushare",
                }
            )
        for yr, rows in daily_by_year.items():
            _write_dataset(tmp_path, "daily", rows, year=yr)

        susp_by_year: dict[int, list[dict[str, object]]] = {}
        for d in sorted(suspended_days):
            susp_by_year.setdefault(d.year, []).append(
                {
                    "trade_date": d,
                    "instrument_id": "000001.SZ",
                    "suspend_type": "S",
                    "source": "tushare",
                }
            )
        for yr, rows in susp_by_year.items():
            _write_dataset(tmp_path, "suspend", rows, year=yr)

        res = query_stock_overview(tmp_path, "000001.SZ", today=today)
        assert res.end_date == today
        assert res.start_date == window_120[0]
        assert len(res.bars) == 120
        # Zero duplicate dates despite dual-exchange trade_cal
        assert [b.trade_date for b in res.bars] == window_120
        # Must NOT backfill from day 121 (sessions[9])
        assert sessions[9] not in {b.trade_date for b in res.bars}
        # Must NOT include future_session
        assert future_session not in {b.trade_date for b in res.bars}

        by_date = {b.trade_date: b for b in res.bars}
        for d in suspended_days:
            assert by_date[d].bar_status == "suspended"
            assert by_date[d].is_explicit_suspend is True
            assert by_date[d].display_open is None
        for d in missing_days:
            assert by_date[d].bar_status == "missing_bar"
            assert by_date[d].is_explicit_suspend is False
            assert by_date[d].display_open is None
        assert by_date[zero_vol_day].bar_status == "zero_volume"
        assert by_date[zero_vol_day].display_open is None
        assert by_date[zero_vol_day].volume_shares == 0

        traded_count = sum(1 for b in res.bars if b.bar_status == "traded")
        assert traded_count == 120 - 5 - 5 - 1

    def test_adjusted_mode_resumption_st_intervals_ex_div_dedup_and_as_of(
        self, tmp_path: Path
    ) -> None:
        days = _make_weekdays(date(2026, 3, 2), 6)
        d0, d1, d2, d3, d4, d5 = days
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "SZSE", "trade_date": d, "is_open": True} for d in days],
        )
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": "000001.SZ",
                    "symbol": "000001",
                    "exchange": "SZSE",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(1991, 4, 3),
                    "delist_date": None,
                }
            ],
        )
        # d0: normal traded + valid adj_factor=2.0
        # d1: suspended (even if daily has volume > 0, suspend_type='S' suppresses candle)
        # d2: resumption (suspend_type='R') with volume > 0 -> restores candle, valid adj_factor=2.5
        # d3: traded with INVALID adj_factor=0.0 -> adjusted mode leaves prices None + warning
        # d4: traded with MISSING adj_factor -> adjusted mode leaves prices None + warning
        # d5: after as_of=d4 -> excluded when as_of_date=d4
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d,
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.0,
                    "close": 10.5,
                    "pre_close": 10.0,
                    "volume_shares": 123_456,
                    "turnover_cny": 1_296_288.0,
                    "source": "tushare",
                }
                for d in days
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "adj_factor",
            [
                {
                    "trade_date": d0,
                    "instrument_id": "000001.SZ",
                    "adj_factor": 2.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d2,
                    "instrument_id": "000001.SZ",
                    "adj_factor": 2.5,
                    "source": "tushare",
                },
                {
                    "trade_date": d3,
                    "instrument_id": "000001.SZ",
                    "adj_factor": 0.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d5,
                    "instrument_id": "000001.SZ",
                    "adj_factor": 3.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "stk_limit",
            [
                {
                    "trade_date": d,
                    "instrument_id": "000001.SZ",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                }
                for d in days
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "suspend",
            [
                {
                    "trade_date": d1,
                    "instrument_id": "000001.SZ",
                    "suspend_type": "S",
                    "source": "tushare",
                },
                {
                    "trade_date": d2,
                    "instrument_id": "000001.SZ",
                    "suspend_type": "R",
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        # Historical ST: same-day start_date tie favors ST; half-open [start_date, end_date);
        # NULL start_date ignored so no retroactive leakage.
        _write_dataset(
            tmp_path,
            "namechange",
            [
                {
                    "instrument_id": "000001.SZ",
                    "name": "平安银行",
                    "start_date": d0,
                    "end_date": d3,
                    "is_st": False,
                },
                {
                    "instrument_id": "000001.SZ",
                    "name": "*ST平安",
                    "start_date": d0,
                    "end_date": d2,
                    "is_st": True,
                },
                {
                    "instrument_id": "000001.SZ",
                    "name": "ST未来污染",
                    "start_date": None,
                    "end_date": None,
                    "is_st": True,
                },
            ],
        )
        # Dividend: 2 rows on d2 with ann_date <= d4 (deduplicated into 1 marker),
        # 1 row on d3 with future ann_date=d5 (excluded when as_of=d4),
        # 1 row on d4 with NULL ann_date (excluded).
        _write_dataset(
            tmp_path,
            "dividend",
            [
                {
                    "instrument_id": "000001.SZ",
                    "end_date": date(2025, 12, 31),
                    "ann_date": d0,
                    "record_date": d1,
                    "ex_date": d2,
                    "pay_date": d3,
                    "div_listdate": None,
                    "cash_div_per_share": 0.25,
                    "bonus_ratio": 0.1,
                    "source": "tushare",
                },
                {
                    "instrument_id": "000001.SZ",
                    "end_date": date(2025, 6, 30),
                    "ann_date": d1,
                    "record_date": d1,
                    "ex_date": d2,
                    "pay_date": d3,
                    "div_listdate": None,
                    "cash_div_per_share": 0.15,
                    "bonus_ratio": 0.0,
                    "source": "tushare",
                },
                {
                    "instrument_id": "000001.SZ",
                    "end_date": date(2026, 3, 31),
                    "ann_date": d5,
                    "record_date": d2,
                    "ex_date": d3,
                    "pay_date": d4,
                    "div_listdate": None,
                    "cash_div_per_share": 0.50,
                    "bonus_ratio": 0.0,
                    "source": "tushare",
                },
                {
                    "instrument_id": "000001.SZ",
                    "end_date": date(2025, 9, 30),
                    "ann_date": None,
                    "record_date": d3,
                    "ex_date": d4,
                    "pay_date": d5,
                    "div_listdate": None,
                    "cash_div_per_share": 0.10,
                    "bonus_ratio": 0.0,
                    "source": "tushare",
                },
            ],
        )
        _write_dataset(
            tmp_path,
            "daily_basic",
            [
                {
                    "trade_date": d0,
                    "instrument_id": "000001.SZ",
                    "pe_ttm": 5.5,
                    "pb": 0.65,
                    "total_mv_cny": 200e9,
                    "circ_mv_cny": 180e9,
                    "turnover_rate": 0.0125,
                    "source": "tushare",
                }
            ],
            year=2026,
        )

        res = query_stock_overview(
            tmp_path,
            "000001.SZ",
            as_of_date=d4,
            price_mode="adjusted",
            today=d5,
        )
        # Clamped to as_of_date=d4 -> 5 bars, zero row multiplication
        assert [b.trade_date for b in res.bars] == [d0, d1, d2, d3, d4]
        by_date = {b.trade_date: b for b in res.bars}

        # d0: adjusted by 2.0, volume_shares unscaled!
        assert by_date[d0].display_open == pytest.approx(20.0)
        assert by_date[d0].display_close == pytest.approx(21.0)
        assert by_date[d0].display_up_limit == pytest.approx(22.0)
        assert by_date[d0].display_down_limit == pytest.approx(18.0)
        assert by_date[d0].volume_shares == 123_456
        assert by_date[d0].is_st is True
        assert by_date[d0].st_name == "*ST平安"
        assert by_date[d0].pe_ttm == pytest.approx(5.5)
        assert by_date[d0].turnover_rate == pytest.approx(0.0125)

        # d1: suspended -> NO candlestick; still inside [d0, d2) ST interval
        assert by_date[d1].bar_status == "suspended"
        assert by_date[d1].display_open is None
        assert by_date[d1].is_st is True

        # d2: resumption with volume -> candlestick restored, scaled by 2.5;
        # end_date=d2 is exclusive so ST is False!
        assert by_date[d2].bar_status == "traded"
        assert by_date[d2].is_resumption is True
        assert by_date[d2].display_close == pytest.approx(26.25)
        assert by_date[d2].volume_shares == 123_456
        assert by_date[d2].is_st is False
        assert by_date[d2].st_name == "平安银行"

        # d1 (suspended with stk_limit & no adj_factor), d3 (adj=0.0), d4 (adj missing):
        # adjusted prices & limits MUST be None, volume unscaled
        assert by_date[d1].display_up_limit is None
        assert by_date[d3].display_open is None
        assert by_date[d3].display_up_limit is None
        assert by_date[d3].volume_shares == 123_456
        assert by_date[d4].display_open is None
        assert by_date[d4].volume_shares == 123_456
        assert res.invalid_adj_factor_days == 3
        assert any("adj_factor" in w for w in res.warnings)

        # Ex-dividend: strictly 1 deduplicated marker on d2 (future d3 & null-ann d4 excluded)
        assert len(res.ex_dividend_markers) == 1
        marker = res.ex_dividend_markers[0]
        assert marker.ex_date == d2
        assert marker.event_count == 2
        assert marker.total_cash_div_per_share == pytest.approx(0.40)
        assert marker.total_bonus_ratio == pytest.approx(0.10)
        assert marker.ann_dates == (d0, d1)

        # Raw mode returns unscaled prices even on d3/d4
        raw_res = query_stock_overview(
            tmp_path, "000001.SZ", as_of_date=d4, price_mode="raw", today=d5
        )
        raw_by_date = {b.trade_date: b for b in raw_res.bars}
        assert raw_by_date[d0].display_close == pytest.approx(10.5)
        assert raw_by_date[d3].display_close == pytest.approx(10.5)
        assert raw_res.invalid_adj_factor_days == 0

    def test_missing_trade_cal_marks_incomplete_and_search_falls_back_to_daily(
        self, tmp_path: Path
    ) -> None:
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "instrument_id": "300750.SZ",
                    "open": 200.0,
                    "high": 205.0,
                    "low": 198.0,
                    "close": 204.0,
                    "pre_close": 200.0,
                    "volume_shares": 50_000,
                    "turnover_cny": 10_200_000.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        search = search_instruments(tmp_path, query="300750")
        assert search.source_table == "daily"
        assert [item.instrument_id for item in search.options] == ["300750.SZ"]

        res = query_stock_overview(tmp_path, "300750.SZ", today=date(2026, 3, 27))
        assert res.calendar_complete is False
        assert len(res.bars) == 1
        assert any("trade_cal" in w for w in res.warnings)


class TestFinancialPitPanel:
    def test_21_field_groups_definition(self) -> None:
        assert FINANCIAL_GROUP_ORDER == ("盈利", "现金流", "资产负债", "比率")
        counts = {g: len(FINANCIAL_FIELD_GROUPS[g]) for g in FINANCIAL_GROUP_ORDER}
        assert counts == {"盈利": 6, "现金流": 3, "资产负债": 7, "比率": 5}
        assert sum(counts.values()) == 21

    def test_default_cutoff_does_not_advance_past_latest_daily(self, tmp_path: Path) -> None:
        # Calendar has open dates through 2026-04-03; today is 2026-04-01;
        # canonical daily only goes up to Friday 2026-03-27.
        cal_days = _make_weekdays(date(2026, 3, 23), 10)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "SSE", "trade_date": d, "is_open": True} for d in cal_days],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 27),
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.9,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 10_000,
                    "turnover_cny": 101_000.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                # Announced 2026-03-26 -> effective 2026-03-27 (verified <= cutoff 2026-03-27)
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 26),
                    "report_type": "1",
                    "update_flag": 0,
                    "statement": "income",
                    "field": "revenue",
                    "metric_kind": "flow_ytd",
                    "value": 1000.0,
                    "source": "tushare",
                },
                # Announced 2026-03-27 -> effective 2026-03-30 (pending_after_cutoff!)
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 27),
                    "report_type": "1",
                    "update_flag": 1,
                    "statement": "income",
                    "field": "revenue",
                    "metric_kind": "flow_ytd",
                    "value": 1050.0,
                    "source": "tushare",
                },
                # Announced 2026-03-30 -> AFTER default cutoff 2026-03-27, MUST be excluded!
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2026, 3, 31),
                    "report_period": 20260331,
                    "ann_date": date(2026, 3, 30),
                    "report_type": "1",
                    "update_flag": 0,
                    "statement": "income",
                    "field": "revenue",
                    "metric_kind": "flow_ytd",
                    "value": 250.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )

        res = query_financial_pit(
            tmp_path, "000001.SZ", field_group="盈利", today=date(2026, 4, 1)
        )
        assert res.cutoff_mode == "market_and_calendar"
        assert res.cutoff_date == date(2026, 3, 27)
        assert res.can_plot_trend is True
        # Trend picks ONLY the effective 2026-03-27 version (1000.0), NOT the pending 1050.0!
        assert len(res.trend_points) == 1
        assert res.trend_points[0].value == pytest.approx(1000.0)
        assert res.trend_points[0].effective_date == date(2026, 3, 27)
        # Revision table shows 2 rows (2026-03-27 pending_after_cutoff + 2026-03-26 verified)
        # ordered by ann_date DESC; excludes 2026-03-30.
        assert [r.ann_date for r in res.revision_rows] == [date(2026, 3, 27), date(2026, 3, 26)]
        assert res.revision_rows[0].effective_status == "pending_after_cutoff"
        assert res.revision_rows[0].is_revision_highlight is True
        assert res.revision_rows[1].effective_status == "verified"

    def test_cutoff_fallbacks_no_daily_no_calendar_and_empty(self, tmp_path: Path) -> None:
        # 1) Empty store (neither daily nor trade_cal)
        empty = query_financial_pit(tmp_path, "000001.SZ", today=date(2026, 3, 28))
        assert empty.cutoff_mode == "empty_no_market_or_cal"
        assert empty.cutoff_date is None
        assert empty.can_plot_trend is False

        # 2) Daily exists, NO trade_cal -> daily_only_no_calendar, NEVER draws unverified trend
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 27),
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 100,
                    "turnover_cny": 1000.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 20),
                    "report_type": "1",
                    "update_flag": 0,
                    "statement": "income",
                    "field": "revenue",
                    "metric_kind": "flow_ytd",
                    "value": 500.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        no_cal = query_financial_pit(tmp_path, "000001.SZ", today=date(2026, 3, 28))
        assert no_cal.cutoff_mode == "daily_only_no_calendar"
        assert no_cal.cutoff_date == date(2026, 3, 27)
        assert no_cal.can_plot_trend is False
        assert no_cal.trend_points == ()
        assert len(no_cal.revision_rows) == 1
        assert no_cal.revision_rows[0].effective_status == "unverified_no_calendar"

        # 3) Calendar exists, NO daily -> calendar_only_no_daily, marks no market data
        cal_only_root = tmp_path / "cal_only"
        _write_dataset(
            cal_only_root,
            "trade_cal",
            [
                {"exchange": "SSE", "trade_date": date(2026, 3, 26), "is_open": True},
                {"exchange": "SSE", "trade_date": date(2026, 3, 27), "is_open": True},
                {"exchange": "SSE", "trade_date": date(2026, 3, 30), "is_open": True},
            ],
        )
        cal_only = query_financial_pit(cal_only_root, "000001.SZ", today=date(2026, 3, 28))
        assert cal_only.cutoff_mode == "calendar_only_no_daily"
        assert cal_only.cutoff_date == date(2026, 3, 27)
        assert cal_only.has_market_data is False
        assert any("market data" in w.lower() or "daily" in w.lower() for w in cal_only.warnings)

    def test_legacy_pre_calendar_pending_no_successor_priority_and_legacy_schema(
        self, tmp_path: Path
    ) -> None:
        # Calendar spans only 2026-03-25..2026-03-27
        _write_dataset(
            tmp_path,
            "trade_cal",
            [
                {"exchange": "SSE", "trade_date": date(2026, 3, 25), "is_open": True},
                {"exchange": "SSE", "trade_date": date(2026, 3, 26), "is_open": True},
                {"exchange": "SSE", "trade_date": date(2026, 3, 27), "is_open": True},
            ],
        )
        # Write a LEGACY financial_pit partition WITHOUT report_type column!
        legacy_schema = pa.schema(
            [
                ("instrument_id", pa.string()),
                ("report_period_end", pa.date32()),
                ("report_period", pa.int32()),
                ("ann_date", pa.date32()),
                ("update_flag", pa.int8()),
                ("statement", pa.string()),
                ("field", pa.string()),
                ("metric_kind", pa.string()),
                ("value", pa.float64()),
                ("source", pa.string()),
            ]
        )
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                # Pre-calendar disclosure (ann_date < 2026-03-25) -> legacy_pre_calendar_unverified
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 9, 30),
                    "report_period": 20250930,
                    "ann_date": date(2025, 10, 28),
                    "update_flag": 0,
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.11,
                    "source": "tushare",
                },
                # Same ann_date=2026-03-25, update_flag 0 vs 1 -> update_flag=1 wins trend!
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 25),
                    "update_flag": 0,
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.12,
                    "source": "tushare",
                },
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 25),
                    "update_flag": 1,
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.135,
                    "source": "tushare",
                },
                # Announced on last calendar date 2026-03-27 -> NO successor open session -> pending
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2026, 3, 31),
                    "report_period": 20260331,
                    "ann_date": date(2026, 3, 27),
                    "update_flag": 0,
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.04,
                    "source": "tushare",
                },
            ],
            year=2026,
            schema=legacy_schema,
        )

        res = query_financial_pit(
            tmp_path,
            "000001.SZ",
            cutoff_date=date(2026, 3, 27),
            field_group="比率",
            today=date(2026, 3, 27),
        )
        assert res.can_plot_trend is True
        trend_by_period = {pt.report_period: pt for pt in res.trend_points}
        # Pre-calendar point is marked legacy_pre_calendar_unverified
        assert trend_by_period[20250930].effective_status == "legacy_pre_calendar_unverified"
        assert trend_by_period[20250930].is_legacy_unverified is True
        # 20251231 picks update_flag=1 (0.135) with effective_date=2026-03-26
        assert trend_by_period[20251231].value == pytest.approx(0.135)
        assert trend_by_period[20251231].update_flag == 1
        assert trend_by_period[20251231].effective_date == date(2026, 3, 26)
        assert trend_by_period[20251231].report_type == "1"
        # 20260331 has no successor session -> excluded from trend, shown as 待生效 in revisions
        assert 20260331 not in trend_by_period
        pending_rows = [r for r in res.revision_rows if r.report_period == 20260331]
        assert len(pending_rows) == 1
        assert pending_rows[0].effective_status == "pending_no_next_session"
        assert "待生效" in pending_rows[0].effective_status_label
        assert pending_rows[0].effective_date is None

    def test_invalid_update_flag_arrow_type_or_scalar_raises_blocker(
        self, tmp_path: Path
    ) -> None:
        _write_dataset(
            tmp_path,
            "trade_cal",
            [
                {"exchange": "SSE", "trade_date": date(2026, 3, 25), "is_open": True},
                {"exchange": "SSE", "trade_date": date(2026, 3, 26), "is_open": True},
            ],
        )
        # 1) Invalid physical Arrow type (float64)
        bad_type_schema = pa.schema(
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
        )
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 25),
                    "update_flag": 1.0,
                    "report_type": "1",
                    "statement": "income",
                    "field": "revenue",
                    "metric_kind": "flow_ytd",
                    "value": 100.0,
                    "source": "tushare",
                }
            ],
            year=2026,
            schema=bad_type_schema,
        )
        with pytest.raises(QuantError) as exc_info:
            query_financial_pit(tmp_path, "000001.SZ", cutoff_date=date(2026, 3, 26))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

        # 2) Valid int8 type, invalid scalar value (2)
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 20251231,
                    "ann_date": date(2026, 3, 25),
                    "update_flag": 2,
                    "report_type": "1",
                    "statement": "income",
                    "field": "revenue",
                    "metric_kind": "flow_ytd",
                    "value": 100.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        with pytest.raises(QuantError) as exc_info2:
            query_financial_pit(tmp_path, "000001.SZ", cutoff_date=date(2026, 3, 26))
        assert exc_info2.value.code == DATA_QUALITY_BLOCKER


class TestQualityLogSharedReadSeam:
    def test_legacy_projection_int64_fidelity_unicode_scope_and_whitelist(
        self, tmp_path: Path
    ) -> None:
        from datetime import UTC, datetime

        # Legacy quality_log WITHOUT scope / data_generation / policy_fingerprint / evidence_seq
        legacy_schema = pa.schema(
            [
                ("trade_date", pa.date32()),
                ("layer", pa.string()),
                ("status", pa.string()),
                ("blocker_count", pa.int64()),
                ("warning_count", pa.int64()),
                ("checked_at", pa.timestamp("us", tz="UTC")),
                ("available_at", pa.timestamp("us", tz="UTC")),
                ("availability_basis", pa.string()),
            ]
        )
        ts = datetime(2026, 3, 1, 10, 0, 0, tzinfo=UTC)
        _write_dataset(
            tmp_path,
            "quality_log",
            [
                {
                    "trade_date": date(2026, 3, 1),
                    "layer": "canonical",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 2,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                }
            ],
            schema=legacy_schema,
        )
        res = query_quality_log(tmp_path)
        assert res.table_exists is True
        assert len(res.rows) == 1
        assert res.rows[0].evidence_seq == 1
        assert res.rows[0].scope == "market"

        # Strict sort-column whitelist rejects arbitrary SQL identifiers
        with pytest.raises(QuantError) as exc_info:
            query_quality_log(tmp_path, sort_by="1; DROP TABLE x")
        assert exc_info.value.code == CFG_INVALID

        # Modern quality_log with 2**53 + 1 int64 precision and Unicode whitespace scope
        from qw.data.quality_evidence import policy_fingerprint

        big_seq = (1 << 53) + 1
        valid_fp = policy_fingerprint("market")
        _write_dataset(
            tmp_path,
            "quality_log",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "layer": "canonical",
                    "scope": "\u3000  \t",
                    "status": "blocker",
                    "blocker_count": 1,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": "file:///tmp/report.json",
                    "data_generation": big_seq,
                    "policy_fingerprint": valid_fp,
                    "evidence_seq": big_seq,
                }
            ],
        )
        res2 = query_quality_log(tmp_path)
        assert res2.rows[0].evidence_seq == big_seq
        assert res2.rows[0].data_generation == big_seq
        assert res2.rows[0].scope == "market"
        assert res2.rows[0].policy_fingerprint == valid_fp

    def test_corrupt_quality_log_does_not_affect_stock_or_financial_panels(
        self, tmp_path: Path
    ) -> None:
        from datetime import UTC, datetime

        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "SSE", "trade_date": date(2026, 3, 2), "is_open": True}],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "instrument_id": "000001.SZ",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.9,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10200.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        ts = datetime(2026, 3, 2, 10, 0, 0, tzinfo=UTC)
        # Negative evidence_seq in quality_log -> DATA_QUALITY_BLOCKER on quality_log ONLY
        _write_dataset(
            tmp_path,
            "quality_log",
            [
                {
                    "trade_date": date(2026, 3, 2),
                    "layer": "canonical",
                    "scope": "canonical",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": None,
                    "data_generation": 1,
                    "policy_fingerprint": "fp",
                    "evidence_seq": -5,
                }
            ],
        )
        with pytest.raises(QuantError) as exc_info:
            query_quality_log(tmp_path)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

        # Stock and Financial PIT panels remain completely unaffected
        stock = query_stock_overview(tmp_path, "000001.SZ", today=date(2026, 3, 2))
        assert len(stock.bars) == 1
        fin = query_financial_pit(tmp_path, "000001.SZ", today=date(2026, 3, 2))
        assert fin.cutoff_date == date(2026, 3, 2)
