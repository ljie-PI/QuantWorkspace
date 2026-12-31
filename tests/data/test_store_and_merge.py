"""Offline unit and integration tests for DataStore, merge laws, and DataSyncer (T1.3 / #39)."""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.config import DatasetRouteConfig, SourcesConfig, load_sources_config
from qw.core.errors import (
    CFG_INVALID,
    DATA_ADJ_SOURCE_MIXED,
    DATA_QUALITY_BLOCKER,
    SOURCE_AUTH_FAILED,
    SOURCE_DATA_NOT_READY,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, QualityLogRecord
from qw.data.sources.base import DataSource
from qw.data.store import DataStore, RevisionRecord
from qw.data.sync import DataSyncer, sync, update


class TestRawArchiveLayer:
    """Seam 1: provider-isolated raw archive layer under raw/{provider}/{dataset}/."""

    def test_raw_archives_are_isolated_per_provider_and_atomic(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)

        tushare_df = pd.DataFrame(
            {
                "ts_code": ["600000.SH"],
                "trade_date": ["20260706"],
                "close": [10.50],
            }
        )
        akshare_df = pd.DataFrame(
            {
                "code": ["600000"],
                "date": ["2026-07-06"],
                "close": [10.51],
            }
        )

        ts_path = store.write_raw("tushare", "daily", tushare_df, td)
        ak_path = store.write_raw("akshare", "daily", akshare_df, td)

        assert ts_path.parent == tmp_path.resolve() / "raw" / "tushare" / "daily" / "2026-07-06"
        assert ak_path.parent == tmp_path.resolve() / "raw" / "akshare" / "daily" / "2026-07-06"
        assert ts_path.is_file()
        assert ak_path.is_file()

        # No leftover temporary files after atomic replace.
        assert list(ts_path.parent.glob(".tmp-*")) == []
        assert list(ak_path.parent.glob(".tmp-*")) == []

        # Providers never overwrite each other's raw archives.
        read_ts = store.read_raw("tushare", "daily", td)
        read_ak = store.read_raw("akshare", "daily", td)
        assert list(read_ts.columns) == ["ts_code", "trade_date", "close"]
        assert read_ts["close"].iloc[0] == pytest.approx(10.50)
        assert list(read_ak.columns) == ["code", "date", "close"]
        assert read_ak["close"].iloc[0] == pytest.approx(10.51)

        assert store.list_raw("tushare", "daily") == [ts_path]
        assert store.list_raw("akshare", "daily") == [ak_path]

    def test_raw_archive_preserves_multiple_batches_for_same_key(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)

        df1 = pd.DataFrame({"ts_code": ["600000.SH"], "close": [10.50]})
        df2 = pd.DataFrame({"ts_code": ["600000.SH"], "close": [10.55]})

        p1 = store.write_raw("tushare", "daily", df1, td, batch_id="batch_01")
        p2 = store.write_raw("tushare", "daily", df2, td, batch_id="batch_02")

        assert p1 != p2
        assert p1.is_file()
        assert p2.is_file()
        assert store.list_raw("tushare", "daily", partition_key=td) == [p1, p2]
        # Default read_raw returns the latest batch; explicit batch_id reads the earlier one.
        assert store.read_raw("tushare", "daily", td)["close"].iloc[0] == pytest.approx(10.55)
        assert store.read_raw("tushare", "daily", td, batch_id="batch_01")["close"].iloc[
            0
        ] == pytest.approx(10.50)

        # Consecutive auto-generated batch IDs also never overwrite each other.
        p3 = store.write_raw("tushare", "daily", df1, td)
        p4 = store.write_raw("tushare", "daily", df2, td)
        assert p3 != p4
        assert len(store.list_raw("tushare", "daily", partition_key=td)) == 4

        # Duplicate explicit batch_id must raise CFG_INVALID and leave original untouched.
        with pytest.raises(QuantError) as exc_dup:
            store.write_raw("tushare", "daily", df2, td, batch_id="batch_01")
        assert exc_dup.value.code == CFG_INVALID
        assert store.read_raw("tushare", "daily", td, batch_id="batch_01")["close"].iloc[
            0
        ] == pytest.approx(10.50)

    def test_raw_archive_rejects_path_traversal_and_datetime_key(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        df = pd.DataFrame({"x": [1]})

        with pytest.raises(QuantError) as exc_info:
            store.write_raw("../escape", "daily", df, "2026-07-06")
        assert exc_info.value.code == CFG_INVALID

        with pytest.raises(QuantError) as exc_info2:
            store.write_raw("tushare", "daily", df, "../../bad")
        assert exc_info2.value.code == CFG_INVALID

        with pytest.raises(QuantError) as exc_dt:
            store.write_raw("tushare", "daily", df, datetime(2026, 7, 6, 15, 0, tzinfo=UTC))
        assert exc_dt.value.code == CFG_INVALID


class TestCanonicalParquetAndPartitions:
    """Seam 2: canonical schemas, annual partitions, dividend end_date/div_listdate."""

    def test_daily_writes_annual_partitions_and_reads_with_filters(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        df = pd.DataFrame(
            {
                "trade_date": [date(2025, 12, 31), date(2026, 1, 5), date(2026, 1, 5)],
                "instrument_id": ["XSHG:600000", "XSHG:600000", "XSHE:000001"],
                "open": [10.0, 10.2, 12.0],
                "high": [10.5, 10.6, 12.4],
                "low": [9.9, 10.1, 11.9],
                "close": [10.3, 10.5, 12.2],
                "pre_close": [10.0, 10.3, 12.0],
                "volume_shares": [100_000, 120_000, 80_000],
                "turnover_cny": [1_030_000.0, 1_260_000.0, 976_000.0],
                "source": ["tushare", "tushare", "tushare"],
            }
        )

        result = store.write_canonical("daily", df)

        part_2025 = tmp_path / "canonical" / "daily" / "year=2025" / "part.parquet"
        part_2026 = tmp_path / "canonical" / "daily" / "year=2026" / "part.parquet"
        assert part_2025.is_file()
        assert part_2026.is_file()
        assert result.inserted_rows == 3
        assert result.updated_rows == 0
        assert set(result.partitions_written) == {part_2025, part_2026}

        # Filter by date range and instrument_id
        filtered = store.read_canonical(
            "daily",
            start_date=date(2026, 1, 1),
            end_date=date(2026, 1, 31),
            instrument_ids=["XSHE:000001"],
        )
        assert len(filtered) == 1
        assert filtered["instrument_id"].iloc[0] == "XSHE:000001"
        assert filtered["trade_date"].iloc[0] == date(2026, 1, 5)
        assert filtered["volume_shares"].iloc[0] == 80_000

    def test_dividend_schema_preserves_end_date_and_div_listdate(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        div_df = pd.DataFrame(
            {
                "instrument_id": ["XSHG:600000", "XSHG:600000"],
                "end_date": [date(2025, 12, 31), date(2026, 6, 30)],
                "ann_date": [date(2026, 4, 20), date(2026, 8, 25)],
                "record_date": [date(2026, 6, 10), date(2026, 9, 15)],
                "ex_date": [date(2026, 6, 11), date(2026, 9, 16)],
                "pay_date": [date(2026, 6, 11), date(2026, 9, 16)],
                "div_listdate": [date(2026, 6, 12), None],
                "cash_div_per_share": [Decimal("0.50"), Decimal("0.20")],
                "bonus_ratio": [Decimal("0.2"), Decimal("0.0")],
                "source": ["tushare", "tushare"],
            }
        )

        store.write_canonical("dividend", div_df)

        target = tmp_path / "canonical" / "dividend.parquet"
        assert target.is_file()

        out = store.read_canonical("dividend")
        assert list(out.columns) == [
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
        assert len(out) == 2
        assert out["end_date"].tolist() == [date(2025, 12, 31), date(2026, 6, 30)]
        assert out["div_listdate"].tolist() == [date(2026, 6, 12), None]
        assert out["cash_div_per_share"].iloc[0] == pytest.approx(0.50)
        assert out["bonus_ratio"].iloc[0] == pytest.approx(0.2)

    def test_empty_canonical_read_and_schema_validation(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)

        empty_daily = store.read_canonical("daily")
        assert empty_daily.empty
        assert list(empty_daily.columns) == [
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

        with pytest.raises(QuantError) as exc_unknown:
            store.read_canonical("nonexistent_table")
        assert exc_unknown.value.code == CFG_INVALID

        bad_df = pd.DataFrame({"trade_date": [date(2026, 7, 6)], "close": [10.0]})
        with pytest.raises(QuantError) as exc_cols:
            store.write_canonical("daily", bad_df)
        assert exc_cols.value.code == CFG_INVALID

    def test_numeric_coercion_rejects_invalid_strings_and_fractional_ints(
        self,
        tmp_path: Path,
    ) -> None:
        store = DataStore(tmp_path)
        bad_float_df = pd.DataFrame(
            {
                "trade_date": [date(2026, 7, 6)],
                "instrument_id": ["XSHG:600000"],
                "open": ["not_a_number"],
                "high": [10.5],
                "low": [9.5],
                "close": [10.0],
                "pre_close": [10.0],
                "volume_shares": [100_000],
                "turnover_cny": [1_000_000.0],
                "source": ["tushare"],
            }
        )
        with pytest.raises(QuantError) as exc_flt:
            store.write_canonical("daily", bad_float_df)
        assert exc_flt.value.code == CFG_INVALID

        fractional_int_df = pd.DataFrame(
            {
                "trade_date": [date(2026, 7, 6)],
                "instrument_id": ["XSHG:600000"],
                "open": [10.0],
                "high": [10.5],
                "low": [9.5],
                "close": [10.0],
                "pre_close": [10.0],
                "volume_shares": [100.7],
                "turnover_cny": [1_000_000.0],
                "source": ["tushare"],
            }
        )
        with pytest.raises(QuantError) as exc_int:
            store.write_canonical("daily", fractional_int_df)
        assert exc_int.value.code == CFG_INVALID


class TestDuckDBViewsAndCheckpoints:
    """Seam 3: DuckDB qw.duckdb canonical views and sync_checkpoints persistence."""

    def test_duckdb_views_work_before_and_after_canonical_writes(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        assert (tmp_path / "qw.duckdb").is_file()

        # Empty views should exist and return 0 rows with exact canonical columns.
        empty_daily = store.query("SELECT * FROM daily")
        assert empty_daily.empty
        assert list(empty_daily.columns) == [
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

        # Write multi-year partitioned daily data and single-file dividend data.
        daily_df = pd.DataFrame(
            {
                "trade_date": [date(2025, 12, 31), date(2026, 1, 5)],
                "instrument_id": ["XSHG:600000", "XSHG:600000"],
                "open": [10.0, 10.2],
                "high": [10.5, 10.6],
                "low": [9.9, 10.1],
                "close": [10.3, 10.5],
                "pre_close": [10.0, 10.3],
                "volume_shares": [100_000, 120_000],
                "turnover_cny": [1_030_000.0, 1_260_000.0],
                "source": ["tushare", "tushare"],
            }
        )
        store.write_canonical("daily", daily_df)

        queried = store.query("SELECT * FROM daily ORDER BY trade_date")
        assert len(queried) == 2
        assert "year" not in queried.columns
        assert queried["close"].tolist() == pytest.approx([10.3, 10.5])

        # Re-opening DataStore on the same directory preserves views and data.
        reopened = DataStore(tmp_path)
        agg = reopened.query("SELECT COUNT(*) AS cnt, SUM(volume_shares) AS vol FROM daily")
        assert int(agg["cnt"].iloc[0]) == 2
        assert int(agg["vol"].iloc[0]) == 220_000

    def test_suspend_legacy_partitions_read_and_merge_with_new_schema(self, tmp_path: Path) -> None:
        legacy_day, current_day = date(2025, 12, 31), date(2026, 1, 5)
        store = DataStore(tmp_path)
        legacy = store.canonical_path("suspend", year=2025)
        legacy.parent.mkdir(parents=True)
        pq.write_table(
            pa.table(
                {
                    "trade_date": [legacy_day],
                    "instrument_id": ["XSHG:600000"],
                    "suspend_type": ["S"],
                    "source": ["tushare"],
                }
            ),
            legacy,
        )
        stored = DataStore(tmp_path)
        assert stored.read_canonical("suspend")["suspend_timing"].tolist() == [None]
        projected = stored.query(
            "SELECT suspend_timing, typeof(suspend_timing) AS dtype FROM suspend"
        )
        assert projected["dtype"].tolist() == ["VARCHAR"]
        assert projected["suspend_timing"].isna().all()

        current = {
            "trade_date": current_day,
            "instrument_id": "XSHG:600000",
            "suspend_type": "S",
            "suspend_timing": "14:00-14:30",
            "source": "tushare",
        }
        stored.write_canonical("suspend", pd.DataFrame([current]))
        for result in (
            stored.read_canonical("suspend"),
            stored.query("SELECT * FROM suspend ORDER BY trade_date"),
        ):
            assert pd.isna(result.iloc[0]["suspend_timing"])
            assert result.iloc[1]["suspend_timing"] == "14:00-14:30"

        incoming = {**current, "trade_date": legacy_day, "instrument_id": "XSHG:600001"}
        stored.write_canonical("suspend", pd.DataFrame([incoming]))
        assert pq.read_table(legacy)["suspend_timing"].to_pylist() == [None, "14:00-14:30"]

    @pytest.mark.parametrize("timing", [None, "09:30-10:00"], ids=["legacy", "current"])
    def test_suspend_view_is_persisted_at_cold_open(
        self, tmp_path: Path, timing: str | None
    ) -> None:
        day = date(2026, 1, 5)
        path = tmp_path / "canonical" / "suspend" / "year=2026" / "part.parquet"
        path.parent.mkdir(parents=True)
        table = pa.table(
            {
                "trade_date": [day],
                "instrument_id": ["XSHG:600000"],
                "suspend_type": ["S"],
                "source": ["tushare"],
            }
        )
        if timing is not None:
            table = table.add_column(3, "suspend_timing", pa.array([timing]))
        pq.write_table(table, path)

        with DataStore(tmp_path).duckdb_connection() as con:
            assert ("suspend",) in con.execute("SHOW TABLES").fetchall()
            assert con.execute("SELECT trade_date, suspend_timing FROM suspend").fetchall() == [
                (day, timing)
            ]

    def test_suspend_view_is_persisted_after_canonical_write(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        day = date(2026, 1, 5)
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": day,
                        "instrument_id": "XSHG:600000",
                        "suspend_type": "S",
                        "suspend_timing": "14:00-14:30",
                        "source": "tushare",
                    }
                ]
            ),
        )
        with store.duckdb_connection() as con:
            assert ("suspend",) in con.execute("SHOW TABLES").fetchall()
            assert con.execute("SELECT trade_date, suspend_timing FROM suspend").fetchall() == [
                (day, "14:00-14:30")
            ]

    def test_corrupt_suspend_partition_does_not_prevent_reopening_store(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        part = store.canonical_path("suspend", year=2026)
        part.parent.mkdir(parents=True)
        pq.write_table(
            pa.table(
                {
                    "trade_date": [date(2026, 1, 5)],
                    "instrument_id": ["XSHG:600000"],
                    "suspend_type": ["S"],
                    "source": ["tushare"],
                }
            ),
            part,
        )
        assert len(store.query("SELECT * FROM suspend")) == 1
        part.write_bytes(b"corrupt")

        reopened = DataStore(tmp_path)
        with reopened.duckdb_connection() as con:
            tables = con.execute("SHOW TABLES").fetchall()
        assert ("daily",) in tables
        assert ("suspend",) not in tables
        with pytest.raises(pa.ArrowInvalid):
            reopened.query("SELECT * FROM suspend")

    def test_suspend_cold_open_propagates_directory_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = DataStore(tmp_path)
        store.canonical_path("suspend", year=2025).parent.mkdir(parents=True)
        suspend_dir = store.canonical_path("suspend")
        iterdir = Path.iterdir

        def denied_iterdir(path: Path) -> Iterator[Path]:
            if path == suspend_dir:
                raise PermissionError("cannot enumerate suspend directory")
            return iterdir(path)

        monkeypatch.setattr(Path, "iterdir", denied_iterdir)
        with pytest.raises(PermissionError, match="cannot enumerate suspend directory"):
            DataStore(tmp_path)

    @pytest.mark.parametrize("damaged", [False, True], ids=["create-conflict", "drop-conflict"])
    def test_suspend_cold_open_propagates_physical_table_conflict(
        self, tmp_path: Path, damaged: bool
    ) -> None:
        store = DataStore(tmp_path)
        store.write_canonical("suspend", _sample_suspend_row(date(2025, 12, 31)))
        with store.duckdb_connection() as con:
            con.execute("DROP VIEW suspend")
            con.execute("CREATE TABLE suspend (sentinel INT)")
        if damaged:
            store.canonical_path("suspend", year=2025).write_bytes(b"corrupt")

        with pytest.raises(duckdb.Error, match="suspend"):
            DataStore(tmp_path)

    @pytest.mark.parametrize("damage", ["bad-footer", "missing-column"])
    def test_suspend_write_keeps_result_when_historical_partition_is_damaged(
        self, tmp_path: Path, damage: str
    ) -> None:
        store = DataStore(tmp_path)
        store.write_canonical("suspend", _sample_suspend_row(date(2025, 12, 31)))
        historical = store.canonical_path("suspend", year=2025)
        if damage == "bad-footer":
            historical.write_bytes(b"corrupt")
        else:
            table = pq.ParquetFile(historical).read().drop(["instrument_id"])
            pq.write_table(table, historical)

        day = date(2026, 1, 5)
        result = store.write_canonical("suspend", _sample_suspend_row(day))
        assert result.inserted_rows == 1
        written = pq.read_table(store.canonical_path("suspend", year=day.year))
        assert written["suspend_timing"].to_pylist() == ["14:00-14:30"]
        with store.duckdb_connection() as con:
            assert ("suspend",) not in con.execute("SHOW TABLES").fetchall()
        if damage == "bad-footer":
            with pytest.raises(pa.ArrowInvalid):
                store.query("SELECT * FROM suspend")
        else:
            with pytest.raises(QuantError) as exc_info:
                store.query("SELECT * FROM suspend")
            assert exc_info.value.code == DATA_QUALITY_BLOCKER

    def test_suspend_write_does_not_skip_damaged_target_on_view_refresh(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = DataStore(tmp_path)
        store.write_canonical("suspend", _sample_suspend_row(date(2025, 12, 31)))
        store.canonical_path("suspend", year=2025).write_bytes(b"corrupt")
        day = date(2026, 1, 5)
        target = store.canonical_path("suspend", year=day.year)
        read_schema = pq.read_schema

        def unreadable_target_schema(path: Path) -> pa.Schema:
            if path == target:
                raise OSError("cannot read target suspend partition schema")
            return read_schema(path)

        monkeypatch.setattr(pq, "read_schema", unreadable_target_schema)
        with pytest.raises(OSError, match="cannot read target suspend partition schema"):
            store.write_canonical("suspend", _sample_suspend_row(day))
        assert pq.read_table(target).num_rows == 1
        with store.duckdb_connection() as con:
            assert ("suspend",) not in con.execute("SHOW TABLES").fetchall()

    def test_suspend_view_reflects_external_schema_upgrade_and_new_year(
        self, tmp_path: Path
    ) -> None:
        old_day, new_day = date(2025, 12, 31), date(2026, 1, 5)

        def publish(day: date, timing: str | None = None) -> None:
            path = tmp_path / "canonical" / "suspend" / f"year={day.year}" / "part.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            table = pa.table(
                {
                    "trade_date": [day],
                    "instrument_id": ["XSHG:600000"],
                    "suspend_type": ["S"],
                    "source": ["tushare"],
                }
            )
            if timing is not None:
                table = table.add_column(3, "suspend_timing", pa.array([timing]))
            pq.write_table(table, path)

        publish(old_day)
        store = DataStore(tmp_path)
        select = "SELECT * FROM suspend ORDER BY trade_date"
        legacy = store.query(select)
        assert len(legacy) == 1
        assert legacy["suspend_timing"].isna().all()

        publish(old_day, "09:30-10:00")
        publish(new_day, "14:00-14:30")
        refreshed = store.query(select)
        rows = list(zip(refreshed["trade_date"].dt.date, refreshed["suspend_timing"], strict=True))
        assert rows == [(old_day, "09:30-10:00"), (new_day, "14:00-14:30")]

    def test_sync_checkpoints_upsert_query_and_clear(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)

        assert store.get_checkpoint("daily", "2026-07-06") is None
        assert not store.is_checkpoint_completed("daily", "2026-07-06")

        cp_fail = store.record_checkpoint(
            "daily",
            "2026-07-06",
            status="failed",
            source="tushare",
            row_count=0,
            note="rate limited",
        )
        assert cp_fail.status == "failed"
        assert not store.is_checkpoint_completed("daily", "2026-07-06")

        cp_ok = store.record_checkpoint(
            "daily",
            "2026-07-06",
            status="completed",
            source="tushare",
            row_count=5120,
        )
        assert cp_ok.status == "completed"
        assert cp_ok.row_count == 5120
        assert store.is_checkpoint_completed("daily", "2026-07-06")

        store.record_checkpoint(
            "stk_limit",
            "2026-07-06",
            status="skipped",
            source=None,
            row_count=0,
            note="missing_policy=derive_in_backtest",
        )

        # Persists across re-instantiation
        reopened = DataStore(tmp_path)
        loaded = reopened.get_checkpoint("daily", "2026-07-06")
        assert loaded is not None
        assert loaded.status == "completed"
        assert loaded.source == "tushare"
        assert loaded.row_count == 5120

        all_cps = reopened.list_checkpoints()
        assert len(all_cps) == 2
        skipped_cps = reopened.list_checkpoints(status="skipped")
        assert len(skipped_cps) == 1
        assert skipped_cps[0].dataset == "stk_limit"

        reopened.clear_checkpoints(dataset="daily")
        assert not reopened.is_checkpoint_completed("daily", "2026-07-06")
        assert len(reopened.list_checkpoints()) == 1

    def test_duckdb_views_survive_cwd_change_with_relative_root(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dir_a = tmp_path / "dir_a"
        dir_b = tmp_path / "dir_b"
        dir_a.mkdir()
        dir_b.mkdir()

        monkeypatch.chdir(dir_a)
        store = DataStore(Path("relative_store"))
        daily_df = pd.DataFrame(
            {
                "trade_date": [date(2026, 7, 6)],
                "instrument_id": ["XSHG:600000"],
                "open": [10.0],
                "high": [10.5],
                "low": [9.5],
                "close": [10.2],
                "pre_close": [10.0],
                "volume_shares": [100_000],
                "turnover_cny": [1_020_000.0],
                "source": ["tushare"],
            }
        )
        store.write_canonical("daily", daily_df)

        # Change cwd to an unrelated directory and query qw.duckdb directly.
        monkeypatch.chdir(dir_b)
        reopened = DataStore(dir_a / "relative_store")
        out = reopened.query("SELECT close FROM daily")
        assert out["close"].tolist() == pytest.approx([10.2])
        assert os.getcwd() == str(dir_b)


class TestQualityAndRevisionsLogs:
    """Seam 4: quality_log.parquet and revisions_log.parquet read/write APIs."""

    def test_quality_log_append_filter_latest_and_duckdb_view(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        tz8 = timezone(timedelta(hours=8))

        # Empty read returns typed empty DataFrame and empty record list.
        assert store.read_quality_log().empty
        assert store.read_quality_log_records() == []

        rec1 = QualityLogRecord(
            trade_date=date(2026, 7, 6),
            layer="layer1",
            status="blocked",
            blocker_count=2,
            warning_count=0,
            checked_at=datetime(2026, 7, 6, 15, 20, tzinfo=tz8),
            available_at=datetime(2026, 7, 6, 15, 20, tzinfo=tz8),
            availability_basis="observed",
            report_uri="runs/r1/qa.csv",
        )
        rec2 = QualityLogRecord(
            trade_date=date(2026, 7, 6),
            layer="layer1",
            status="pass",
            blocker_count=0,
            warning_count=1,
            checked_at=datetime(2026, 7, 6, 15, 35, tzinfo=tz8),
            available_at=datetime(2026, 7, 6, 15, 35, tzinfo=tz8),
            availability_basis="observed",
            report_uri="runs/r2/qa.csv",
        )
        rec3 = QualityLogRecord(
            trade_date=date(2026, 7, 5),
            layer="layer2",
            status="warning",
            blocker_count=0,
            warning_count=3,
            checked_at=datetime(2026, 7, 6, 16, 0, tzinfo=tz8),
            available_at=datetime(2026, 7, 5, 16, 30, tzinfo=tz8),
            availability_basis="estimated",
            report_uri=None,
        )

        path1 = store.append_quality_log(rec1)
        assert path1 == tmp_path / "canonical" / "quality_log.parquet"
        store.append_quality_log([rec2, rec3])

        all_df = store.read_quality_log()
        assert len(all_df) == 3
        assert list(all_df.columns) == [
            "trade_date",
            "layer",
            "scope",
            "status",
            "blocker_count",
            "warning_count",
            "checked_at",
            "available_at",
            "availability_basis",
            "report_uri",
            "data_generation",
            "policy_fingerprint",
            "evidence_seq",
        ]

        # latest_only returns the newest checked_at per (trade_date, layer)
        latest_l1 = store.read_quality_log_records(
            trade_date=date(2026, 7, 6),
            layer="layer1",
            latest_only=True,
        )
        assert len(latest_l1) == 1
        assert latest_l1[0].status == "pass"
        assert latest_l1[0].warning_count == 1
        assert latest_l1[0].available_at == datetime(2026, 7, 6, 15, 35, tzinfo=tz8)

        # Readable via DuckDB view too
        duck_df = store.query("SELECT COUNT(*) AS cnt FROM quality_log")
        assert int(duck_df["cnt"].iloc[0]) == 3

    def test_revisions_log_append_and_filter(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        assert store.read_revisions_log().empty

        ts = datetime(2026, 7, 6, 16, 0, tzinfo=UTC)
        path = store.append_revisions_log(
            [
                RevisionRecord(
                    logged_at=ts,
                    dataset="daily",
                    instrument_id="XSHG:600000",
                    trade_date=date(2026, 7, 6),
                    field="close",
                    old_value="10.5",
                    new_value="10.55",
                    source="tushare",
                ),
                {
                    "logged_at": ts,
                    "dataset": "adj_factor",
                    "instrument_id": "XSHE:000001",
                    "trade_date": date(2026, 7, 6),
                    "field": "adj_factor",
                    "old_value": "1.0",
                    "new_value": "1.02",
                    "source": "tushare",
                },
            ]
        )
        assert path == tmp_path / "canonical" / "revisions_log.parquet"

        all_rev = store.read_revisions_log()
        assert len(all_rev) == 2
        assert list(all_rev.columns) == [
            "logged_at",
            "dataset",
            "instrument_id",
            "trade_date",
            "field",
            "old_value",
            "new_value",
            "source",
        ]

        filtered = store.read_revisions_log(
            dataset="daily",
            instrument_id="XSHG:600000",
            trade_date=date(2026, 7, 6),
        )
        assert len(filtered) == 1
        assert filtered["old_value"].iloc[0] == "10.5"
        assert filtered["new_value"].iloc[0] == "10.55"

        duck_rev = store.query("SELECT dataset, field FROM revisions_log ORDER BY dataset")
        assert duck_rev["dataset"].tolist() == ["adj_factor", "daily"]


class TestMergeIronLaws:
    """Seam 5: multi-source merge iron laws (p1 §2.4)."""

    @staticmethod
    def _make_daily(rows: list[tuple[date, str, float, str]]) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "trade_date": td,
                    "instrument_id": inst,
                    "open": close,
                    "high": close + 0.5,
                    "low": close - 0.5,
                    "close": close,
                    "pre_close": close,
                    "volume_shares": 100_000,
                    "turnover_cny": close * 100_000,
                    "source": src,
                }
                for td, inst, close, src in rows
            ]
        )

    def test_primary_same_source_is_idempotent_with_no_revisions(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        df = self._make_daily(
            [
                (td, "XSHG:600000", 10.50, "tushare"),
                (td, "XSHE:000001", 12.30, "tushare"),
            ]
        )

        first = store.write_canonical("daily", df, source="tushare")
        assert first.inserted_rows == 2
        assert first.revisions_logged == 0

        # Second write of identical primary data must deduplicate with 0 revisions.
        second = store.write_canonical("daily", df, source="tushare")
        assert second.inserted_rows == 0
        assert second.updated_rows == 0
        assert second.unchanged_rows == 2
        assert second.revisions_logged == 0

        out = store.read_canonical("daily")
        assert len(out) == 2
        assert store.read_revisions_log().empty

    def test_primary_revision_updates_canonical_and_logs_revisions(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        initial = self._make_daily([(td, "XSHG:600000", 10.50, "tushare")])
        store.write_canonical("daily", initial, source="tushare")

        revised = initial.copy()
        revised.loc[0, "close"] = 10.55
        revised.loc[0, "turnover_cny"] = 1_055_000.0

        res = store.write_canonical("daily", revised, source="tushare")
        assert res.inserted_rows == 0
        assert res.updated_rows == 1
        assert res.revisions_logged == 2

        out = store.read_canonical("daily")
        assert len(out) == 1
        assert out["close"].iloc[0] == pytest.approx(10.55)
        assert out["turnover_cny"].iloc[0] == pytest.approx(1_055_000.0)

        rev = store.read_revisions_log(dataset="daily", instrument_id="XSHG:600000")
        assert set(rev["field"].tolist()) == {"close", "turnover_cny"}
        close_rev = rev.loc[rev["field"] == "close"].iloc[0]
        assert close_rev["old_value"] == "10.5"
        assert close_rev["new_value"] == "10.55"
        assert close_rev["source"] == "tushare"
        assert close_rev["trade_date"] == td

    def test_fallback_fills_missing_keys_only_never_overwrites_primary_and_warns(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        sources_cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=sources_cfg)
        td = date(2026, 7, 6)

        primary_df = self._make_daily([(td, "XSHG:600000", 10.50, "tushare")])
        store.write_canonical("daily", primary_df, source="tushare")

        fallback_df = self._make_daily(
            [
                (td, "XSHG:600000", 99.99, "akshare"),  # collides -> MUST NOT overwrite
                (td, "XSHE:000001", 12.30, "akshare"),  # missing -> MUST fill
            ]
        )

        with caplog.at_level(logging.WARNING, logger="qw.data.store"):
            res = store.write_canonical("daily", fallback_df, source="akshare")

        assert res.is_fallback is True
        assert res.inserted_rows == 1
        assert res.skipped_existing_rows == 1
        assert res.updated_rows == 0
        assert res.revisions_logged == 0

        out = store.read_canonical("daily").set_index("instrument_id")
        assert len(out) == 2
        # Existing primary row strictly untouched
        assert out.loc["XSHG:600000", "close"] == pytest.approx(10.50)
        assert out.loc["XSHG:600000", "source"] == "tushare"
        # Missing row filled with real fallback source preserved
        assert out.loc["XSHE:000001", "close"] == pytest.approx(12.30)
        assert out.loc["XSHE:000001", "source"] == "akshare"
        # Degradation warning logged
        assert any(
            "fallback" in rec.message.lower() and "akshare" in rec.message
            for rec in caplog.records
        )

        # Later primary arrival upgrades the fallback-filled row and logs revisions
        primary_upgrade = self._make_daily([(td, "XSHE:000001", 12.35, "tushare")])
        upgrade_res = store.write_canonical("daily", primary_upgrade, source="tushare")
        assert upgrade_res.is_fallback is False
        assert upgrade_res.updated_rows == 1
        assert upgrade_res.revisions_logged >= 2  # close + source (+ ohlc/turnover)

        out_after = store.read_canonical("daily").set_index("instrument_id")
        assert out_after.loc["XSHE:000001", "close"] == pytest.approx(12.35)
        assert out_after.loc["XSHE:000001", "source"] == "tushare"

    def test_null_or_blank_source_is_rejected_on_source_tracked_dataset(
        self,
        tmp_path: Path,
    ) -> None:
        store = DataStore(tmp_path)
        bad_adj = pd.DataFrame(
            {
                "trade_date": [date(2026, 7, 6)],
                "instrument_id": ["XSHG:600000"],
                "adj_factor": [1.0],
                "source": [""],
            }
        )
        with pytest.raises(QuantError) as exc_info:
            store.write_canonical("adj_factor", bad_adj)
        assert exc_info.value.code == CFG_INVALID

    def test_merge_iron_law_enforced_without_sources_config_mixed_df_and_mismatched_source(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        td = date(2026, 7, 6)

        # Case A: sources_config=None -> different source MUST NOT overwrite existing row
        store_no_cfg = DataStore(tmp_path / "no_cfg")
        store_no_cfg.write_canonical(
            "daily",
            self._make_daily([(td, "XSHG:600000", 10.50, "  tushare  ")]),
        )
        # Whitespace stripped on write
        assert store_no_cfg.read_canonical("daily")["source"].iloc[0] == "tushare"

        with caplog.at_level(logging.WARNING, logger="qw.data.store"):
            res_diff = store_no_cfg.write_canonical(
                "daily",
                self._make_daily(
                    [
                        (td, "XSHG:600000", 99.99, "akshare"),
                        (td, "XSHE:000001", 12.30, "akshare"),
                    ]
                ),
            )
        assert res_diff.skipped_existing_rows == 1
        assert res_diff.inserted_rows == 1
        assert res_diff.updated_rows == 0
        out_no_cfg = store_no_cfg.read_canonical("daily").set_index("instrument_id")
        assert out_no_cfg.loc["XSHG:600000", "close"] == pytest.approx(10.50)
        assert out_no_cfg.loc["XSHG:600000", "source"] == "tushare"
        assert out_no_cfg.loc["XSHE:000001", "close"] == pytest.approx(12.30)
        assert out_no_cfg.loc["XSHE:000001", "source"] == "akshare"

        # Explicit is_fallback=False with conflicting source when sources_config is None -> error
        with pytest.raises(QuantError) as exc_conflict:
            store_no_cfg.write_canonical(
                "daily",
                self._make_daily([(td, "XSHG:600000", 88.88, "akshare")]),
                is_fallback=False,
            )
        assert exc_conflict.value.code == CFG_INVALID

        # Case B: mixed-source DataFrame with sources_config -> primary wins & fallback never
        # overwrites primary (both against disk AND for in-batch duplicate keys)
        cfg = load_sources_config()
        store_cfg = DataStore(tmp_path / "with_cfg", sources_config=cfg)
        store_cfg.write_canonical(
            "daily",
            self._make_daily([(td, "XSHG:600000", 10.50, "tushare")]),
        )
        mixed_df = self._make_daily(
            [
                (td, "XSHG:600000", 99.99, "akshare"),  # collides with primary on disk -> skip
                (td, "XSHE:000001", 12.00, "tushare"),  # primary in-batch
                (td, "XSHE:000001", 77.77, "akshare"),  # fallback duplicate after primary -> skip
                (td, "XSHE:000002", 8.50, "akshare"),  # missing -> fill
            ]
        )
        res_mixed = store_cfg.write_canonical("daily", mixed_df)
        assert res_mixed.skipped_existing_rows == 2
        assert res_mixed.inserted_rows == 2
        out_mixed = store_cfg.read_canonical("daily").set_index("instrument_id")
        assert out_mixed.loc["XSHG:600000", "close"] == pytest.approx(10.50)
        assert out_mixed.loc["XSHG:600000", "source"] == "tushare"
        assert out_mixed.loc["XSHE:000001", "close"] == pytest.approx(12.00)
        assert out_mixed.loc["XSHE:000001", "source"] == "tushare"
        assert out_mixed.loc["XSHE:000002", "close"] == pytest.approx(8.50)
        assert out_mixed.loc["XSHE:000002", "source"] == "akshare"

        # Case C: mismatched source= kwarg vs df["source"] -> CFG_INVALID
        with pytest.raises(QuantError) as exc_mismatch:
            store_cfg.write_canonical(
                "daily",
                self._make_daily([(td, "XSHG:600000", 10.50, "akshare")]),
                source="tushare",
            )
        assert exc_mismatch.value.code == CFG_INVALID

    def test_revision_on_sourceless_table_logs_cleanly(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        sb1 = pd.DataFrame(
            {
                "instrument_id": ["XSHG:600000"],
                "symbol": ["600000"],
                "exchange": ["XSHG"],
                "board": ["main"],
                "list_status": ["L"],
                "list_date": [date(1999, 11, 10)],
                "delist_date": [None],
            }
        )
        store.write_canonical("stock_basic", sb1)

        sb2 = sb1.copy()
        sb2.loc[0, "list_status"] = "D"
        sb2.loc[0, "delist_date"] = date(2026, 7, 6)
        res = store.write_canonical("stock_basic", sb2)
        assert res.updated_rows == 1
        assert res.revisions_logged == 2
        revs = store.read_revisions_log(dataset="stock_basic")
        assert set(revs["field"].tolist()) == {"list_status", "delist_date"}

    def test_sourceless_table_fallback_never_overwrites_primary_and_warns(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1, d2 = date(2026, 7, 6), date(2026, 7, 7)

        primary_cal = pd.DataFrame(
            {
                "exchange": ["XSHG"],
                "trade_date": [d1],
                "is_open": [True],
            }
        )
        store.write_canonical("trade_cal", primary_cal, source="tushare")

        fallback_cal = pd.DataFrame(
            {
                "exchange": ["XSHG", "XSHG"],
                "trade_date": [d1, d2],
                "is_open": [False, True],  # d1 collides -> MUST NOT overwrite; d2 missing -> fill
            }
        )
        with caplog.at_level(logging.WARNING, logger="qw.data.store"):
            res = store.write_canonical("trade_cal", fallback_cal, source="akshare")

        assert res.is_fallback is True
        assert res.inserted_rows == 1
        assert res.skipped_existing_rows == 1
        assert res.updated_rows == 0
        out = store.read_canonical("trade_cal").set_index("trade_date")
        assert bool(out.loc[d1, "is_open"]) is True
        assert bool(out.loc[d2, "is_open"]) is True
        assert any(
            "fallback" in rec.message.lower()
            and "akshare" in rec.message
            and "trade_cal" in rec.message
            for rec in caplog.records
        )

        # Explicit is_fallback=False with non-primary source on sourceless table -> CFG_INVALID
        with pytest.raises(QuantError) as exc_conflict:
            store.write_canonical(
                "trade_cal",
                fallback_cal,
                source="akshare",
                is_fallback=False,
            )
        assert exc_conflict.value.code == CFG_INVALID

    def test_adj_factor_forbids_cross_source_mix_across_dates_and_years(
        self,
        tmp_path: Path,
    ) -> None:
        store = DataStore(tmp_path)
        ts_2025 = pd.DataFrame(
            {
                "trade_date": [date(2025, 12, 31)],
                "instrument_id": ["XSHG:600000"],
                "adj_factor": [1.0],
                "source": ["tushare"],
            }
        )
        store.write_canonical("adj_factor", ts_2025, source="tushare")

        # Attempt to write a different source in another year for the SAME instrument_id
        # along with a clean instrument -> MUST reject the whole write atomically!
        mixed_2026 = pd.DataFrame(
            {
                "trade_date": [date(2026, 1, 5), date(2026, 1, 5)],
                "instrument_id": ["XSHG:600000", "XSHE:000001"],
                "adj_factor": [1.05, 2.0],
                "source": ["akshare", "akshare"],
            }
        )
        with pytest.raises(QuantError) as exc_info:
            store.write_canonical("adj_factor", mixed_2026, source="akshare")
        assert exc_info.value.code == DATA_ADJ_SOURCE_MIXED
        assert "XSHG:600000" in str(exc_info.value.details)

        # Even with is_fallback=True, adj_factor cross-source mix must still be rejected.
        with pytest.raises(QuantError) as exc_fb:
            store.write_canonical("adj_factor", mixed_2026, source="akshare", is_fallback=True)
        assert exc_fb.value.code == DATA_ADJ_SOURCE_MIXED

        # Refusal must leave disk completely untouched (no year=2026 partition created).
        assert not (tmp_path / "canonical" / "adj_factor" / "year=2026" / "part.parquet").exists()
        assert len(store.read_canonical("adj_factor")) == 1

        # Mixing two sources within a single incoming batch for the same instrument also raises.
        in_batch_mix = pd.DataFrame(
            {
                "trade_date": [date(2026, 1, 5), date(2026, 1, 6)],
                "instrument_id": ["XSHE:000001", "XSHE:000001"],
                "adj_factor": [2.0, 2.01],
                "source": ["tushare", "akshare"],
            }
        )
        with pytest.raises(QuantError) as exc_batch:
            store.write_canonical("adj_factor", in_batch_mix)
        assert exc_batch.value.code == DATA_ADJ_SOURCE_MIXED
        assert len(store.read_canonical("adj_factor")) == 1

        # Same source across years for the same instrument succeeds normally.
        ts_2026 = pd.DataFrame(
            {
                "trade_date": [date(2026, 1, 5)],
                "instrument_id": ["XSHG:600000"],
                "adj_factor": [1.05],
                "source": ["tushare"],
            }
        )
        res = store.write_canonical("adj_factor", ts_2026, source="tushare")
        assert res.inserted_rows == 1
        assert len(store.read_canonical("adj_factor")) == 2


class _FakeDataSource:
    """Offline fake DataSource conforming strictly to qw.data.sources.base.DataSource."""

    def __init__(
        self,
        name: str,
        *,
        trade_cal: pd.DataFrame | None = None,
        stock_basic: pd.DataFrame | None = None,
        namechange: pd.DataFrame | None = None,
        daily_by_date: dict[date, pd.DataFrame] | None = None,
        adj_by_date: dict[date, pd.DataFrame] | None = None,
        daily_basic_by_date: dict[date, pd.DataFrame] | None = None,
        stk_limit_by_date: dict[date, pd.DataFrame] | None = None,
        suspend_by_date: dict[date, pd.DataFrame] | None = None,
        dividends: pd.DataFrame | None = None,
        index_daily: dict[str, pd.DataFrame] | None = None,
        industry_map: pd.DataFrame | None = None,
        fail_on: dict[tuple[str, date | None], Exception] | None = None,
    ) -> None:
        self.name = name
        self._trade_cal = trade_cal
        self._stock_basic = stock_basic
        self._namechange = namechange
        self._daily = daily_by_date or {}
        self._adj = adj_by_date or {}
        self._daily_basic = daily_basic_by_date or {}
        self._stk_limit = stk_limit_by_date or {}
        self._suspend = suspend_by_date or {}
        self._dividends = dividends
        self._index_daily = index_daily or {}
        self._industry_map = industry_map
        self.fail_on: dict[tuple[str, date | None], Exception] = dict(fail_on or {})
        self.calls: list[tuple[str, date | None]] = []

    def _record_and_maybe_fail(self, dataset: str, td: date | None = None) -> None:
        self.calls.append((dataset, td))
        exc = self.fail_on.get((dataset, td)) or self.fail_on.get((dataset, None))
        if exc is not None:
            raise exc

    def _unsupported(self, endpoint: str) -> QuantError:
        return QuantError(
            code=SOURCE_UNSUPPORTED,
            message=f"{self.name} does not support {endpoint}",
        )

    def probe(self) -> dict[str, EndpointCapability]:
        return {}

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        self._record_and_maybe_fail("trade_cal", None)
        if self._trade_cal is None:
            raise self._unsupported("trade_cal")
        return self._trade_cal.copy()

    def fetch_stock_basic(self) -> pd.DataFrame:
        self._record_and_maybe_fail("stock_basic", None)
        if self._stock_basic is None:
            raise self._unsupported("stock_basic")
        return self._stock_basic.copy()

    def fetch_namechange(self) -> pd.DataFrame:
        self._record_and_maybe_fail("namechange", None)
        if self._namechange is None:
            raise self._unsupported("namechange")
        return self._namechange.copy()

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        self._record_and_maybe_fail("daily", trade_date)
        if trade_date not in self._daily:
            raise self._unsupported("daily")
        return self._daily[trade_date].copy()

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        self._record_and_maybe_fail("adj_factor", trade_date)
        if trade_date not in self._adj:
            raise self._unsupported("adj_factor")
        return self._adj[trade_date].copy()

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        self._record_and_maybe_fail("daily_basic", trade_date)
        if trade_date not in self._daily_basic:
            raise self._unsupported("daily_basic")
        return self._daily_basic[trade_date].copy()

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        self._record_and_maybe_fail("stk_limit", trade_date)
        if trade_date not in self._stk_limit:
            raise self._unsupported("stk_limit")
        return self._stk_limit[trade_date].copy()

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        self._record_and_maybe_fail("suspend", trade_date)
        if trade_date not in self._suspend:
            raise self._unsupported("suspend")
        return self._suspend[trade_date].copy()

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        self._record_and_maybe_fail("dividend", None)
        if self._dividends is None:
            raise self._unsupported("dividend")
        return self._dividends.copy()

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        self._record_and_maybe_fail("index_daily", None)
        if index_id not in self._index_daily:
            raise self._unsupported("index_daily")
        return self._index_daily[index_id].copy()

    def fetch_industry_map(self) -> pd.DataFrame:
        self._record_and_maybe_fail("industry_map", None)
        if self._industry_map is None:
            raise self._unsupported("industry_map")
        return self._industry_map.copy()

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raise self._unsupported("market_spot")


def _sample_trade_cal() -> pd.DataFrame:
    # 2026-07-06 (Mon), 07 (Tue), 08 (Wed) open; 2026-07-04/05 weekend closed
    return pd.DataFrame(
        {
            "exchange": ["XSHG"] * 5,
            "trade_date": [
                date(2026, 7, 4),
                date(2026, 7, 5),
                date(2026, 7, 6),
                date(2026, 7, 7),
                date(2026, 7, 8),
            ],
            "is_open": [False, False, True, True, True],
        }
    )


def _sample_daily_row(td: date, inst: str, close: float, src: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "trade_date": [td],
            "instrument_id": [inst],
            "open": [close],
            "high": [close + 0.5],
            "low": [close - 0.5],
            "close": [close],
            "pre_close": [close],
            "volume_shares": [100_000],
            "turnover_cny": [close * 100_000],
            "source": [src],
        }
    )


def _sample_suspend_row(day: date) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "trade_date": [day],
            "instrument_id": ["XSHG:600000"],
            "suspend_type": ["S"],
            "suspend_timing": ["14:00-14:30"],
            "source": ["tushare"],
        }
    )


class TestDataSyncAndUpdate:
    """Seam 6: resumable backfill sync(), daily update(), fallback routing, and missing_policy."""

    def test_suspend_sync_completes_checkpoint_despite_damaged_historical_partition(
        self, tmp_path: Path
    ) -> None:
        cfg = SourcesConfig(
            datasets={
                "trade_cal": DatasetRouteConfig(primary="tushare", fallback=[]),
                "suspend": DatasetRouteConfig(primary="tushare", fallback=[]),
            }
        )
        store = DataStore(tmp_path, sources_config=cfg)
        store.write_canonical("trade_cal", _sample_trade_cal())
        store.write_canonical("suspend", _sample_suspend_row(date(2025, 12, 31)))
        store.canonical_path("suspend", year=2025).write_bytes(b"corrupt")
        day = date(2026, 7, 6)
        source = _FakeDataSource("tushare", suspend_by_date={day: _sample_suspend_row(day)})

        report = sync(store, {"tushare": source}, cfg, day, day, datasets=["suspend"])
        checkpoint = store.get_checkpoint("suspend", day.isoformat())
        assert checkpoint is not None
        assert (checkpoint.status, checkpoint.row_count) == ("completed", 1)
        assert report.steps[0].row_count == 1
        assert pq.read_table(store.canonical_path("suspend", year=day.year)).num_rows == 1

    def test_resumable_backfill_skips_completed_checkpoints_and_archives_raw(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1, d2, d3 = date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 8)

        ts_source = _FakeDataSource(
            "tushare",
            trade_cal=_sample_trade_cal(),
            daily_by_date={
                d1: _sample_daily_row(d1, "XSHG:600000", 10.0, "tushare"),
                d2: _sample_daily_row(d2, "XSHG:600000", 10.2, "tushare"),
                d3: _sample_daily_row(d3, "XSHG:600000", 10.4, "tushare"),
            },
            adj_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.0],
                        "source": ["tushare"],
                    }
                ),
                d2: pd.DataFrame(
                    {
                        "trade_date": [d2],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.0],
                        "source": ["tushare"],
                    }
                ),
                d3: pd.DataFrame(
                    {
                        "trade_date": [d3],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.05],
                        "source": ["tushare"],
                    }
                ),
            },
            fail_on={("daily", d2): QuantError(code=SOURCE_RATE_LIMITED, message="429")},
        )
        assert isinstance(ts_source, DataSource)

        # First run fails on d2 after saving d1 and recording d1 checkpoint.
        with pytest.raises(QuantError) as exc_info:
            sync(
                store,
                {"tushare": ts_source},
                cfg,
                date(2026, 7, 4),
                d3,
                datasets=["trade_cal", "daily", "adj_factor"],
            )
        assert exc_info.value.code == SOURCE_RATE_LIMITED
        assert store.is_checkpoint_completed("daily", d1.isoformat())
        assert store.is_checkpoint_completed("adj_factor", d1.isoformat())
        cp_d2 = store.get_checkpoint("daily", d2.isoformat())
        assert cp_d2 is not None and cp_d2.status == "failed"
        assert store.raw_path("tushare", "daily", d1).is_file()

        # Recover primary and resume backfill: d1 must NOT be fetched again!
        ts_source.fail_on.clear()
        calls_before_resume = list(ts_source.calls)
        report = sync(
            store,
            {"tushare": ts_source},
            cfg,
            date(2026, 7, 4),
            d3,
            datasets=["trade_cal", "daily", "adj_factor"],
            resume=True,
        )

        new_calls = ts_source.calls[len(calls_before_resume) :]
        assert ("daily", d1) not in new_calls
        assert ("adj_factor", d1) not in new_calls
        assert ("daily", d2) in new_calls
        assert ("daily", d3) in new_calls
        assert report.resumed_count >= 2

        daily_out = store.read_canonical("daily")
        assert daily_out["trade_date"].tolist() == [d1, d2, d3]
        assert daily_out["close"].tolist() == pytest.approx([10.0, 10.2, 10.4])

    def test_sync_routes_to_fallback_and_skips_missing_policy_with_warning(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1 = date(2026, 7, 6)

        ts_source = _FakeDataSource(
            "tushare",
            trade_cal=_sample_trade_cal(),
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.0, "tushare")},
            # Tushare 2000-pt lacks industry_map, stk_limit, and suspend
            fail_on={
                ("industry_map", None): QuantError(
                    code=SOURCE_AUTH_FAILED,
                    message="needs 5000 pts",
                ),
            },
        )
        ak_source = _FakeDataSource(
            "akshare",
            industry_map=pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "industry_l1": ["银行"],
                    "effective_from": [d1],
                    "effective_to": [None],
                    "pit_quality": ["current_snapshot_approx"],
                    "source": ["akshare"],
                }
            ),
        )

        # stk_limit & suspend have empty fallback lists and tushare failed -> NO available
        # source, but both declare missing_policy -> MUST log WARNING, record skipped, not raise!
        with caplog.at_level(logging.WARNING, logger="qw.data.sync"):
            report = sync(
                store,
                {"tushare": ts_source, "akshare": ak_source},
                cfg,
                d1,
                d1,
                datasets=["trade_cal", "daily", "industry_map", "stk_limit", "suspend"],
            )

        # industry_map fell back cleanly to akshare
        ind_df = store.read_canonical("industry_map")
        assert len(ind_df) == 1
        assert ind_df["source"].iloc[0] == "akshare"
        assert store.raw_path(
            "akshare",
            "industry_map",
            f"{d1.isoformat()}_{d1.isoformat()}",
        ).is_file()

        # stk_limit & suspend skipped with warning (no SOURCE_UNSUPPORTED crash)
        assert report.skipped_count == 2
        cp_lim = store.get_checkpoint("stk_limit", d1.isoformat())
        cp_sus = store.get_checkpoint("suspend", d1.isoformat())
        assert cp_lim is not None and cp_lim.status == "skipped"
        assert cp_sus is not None and cp_sus.status == "skipped"
        warning_text = "\n".join(rec.message for rec in caplog.records)
        assert "stk_limit" in warning_text and "derive_in_backtest" in warning_text
        assert "suspend" in warning_text and "infer_missing_bar" in warning_text

    def test_daily_update_applies_revisions_fills_fallback_and_skips_closed_day(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1 = date(2026, 7, 6)
        closed_day = date(2026, 7, 5)

        store.write_canonical("trade_cal", _sample_trade_cal())

        ts_source = _FakeDataSource(
            "tushare",
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.0, "tushare")},
        )
        fallback_source = _FakeDataSource(
            "akshare",
            daily_by_date={
                d1: pd.concat(
                    [
                        _sample_daily_row(d1, "XSHG:600000", 99.0, "akshare"),
                        _sample_daily_row(d1, "XSHE:000001", 12.5, "akshare"),
                    ],
                    ignore_index=True,
                )
            },
        )

        # Closed calendar day does not call data sources
        closed_report = update(
            store,
            {"tushare": ts_source, "akshare": fallback_source},
            cfg,
            closed_day,
            datasets=["daily"],
        )
        assert closed_report.completed_count == 0
        assert ts_source.calls == []

        # Open day with fill_missing_from_fallback=True merges primary + fallback without overwrite
        fill_report = update(
            store,
            {"tushare": ts_source, "akshare": fallback_source},
            cfg,
            d1,
            datasets=["daily"],
            fill_missing_from_fallback=True,
        )
        daily_step = fill_report.steps[0]
        # Accurate net row_count = 1 (tushare) + 1 (akshare inserted) = 2 (NOT 3!)
        assert daily_step.row_count == 2
        assert len(daily_step.merge_results) == 2
        assert daily_step.merge_results[0].source == "tushare"
        assert daily_step.merge_results[1].source == "akshare"
        assert daily_step.merge_result is not None
        assert daily_step.merge_result.source == "tushare"
        cp_d1 = store.get_checkpoint("daily", d1.isoformat())
        assert cp_d1 is not None and cp_d1.row_count == 2

        out1 = store.read_canonical("daily").set_index("instrument_id")
        assert out1.loc["XSHG:600000", "close"] == pytest.approx(10.0)
        assert out1.loc["XSHG:600000", "source"] == "tushare"
        assert out1.loc["XSHE:000001", "close"] == pytest.approx(12.5)
        assert out1.loc["XSHE:000001", "source"] == "akshare"

        # Subsequent update on same date re-fetches primary, preserves prior raw archive, logs rev
        ts_source._daily[d1] = _sample_daily_row(d1, "XSHG:600000", 10.15, "tushare")
        update(store, {"tushare": ts_source}, cfg, d1, datasets=["daily"])
        assert len(store.list_raw("tushare", "daily", partition_key=d1)) == 2
        out2 = store.read_canonical("daily").set_index("instrument_id")
        assert out2.loc["XSHG:600000", "close"] == pytest.approx(10.15)
        rev = store.read_revisions_log(dataset="daily", instrument_id="XSHG:600000")
        assert "close" in rev["field"].tolist()

    def test_stale_trade_cal_refresh_and_all_closed_calendar_handling(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1, d2, d3 = date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 9)

        initial_cal = pd.DataFrame(
            {
                "exchange": ["XSHG", "XSHG"],
                "trade_date": [d1, d2],
                "is_open": [True, True],
            }
        )
        extended_cal = pd.DataFrame(
            {
                "exchange": ["XSHG"],
                "trade_date": [d3],
                "is_open": [True],
            }
        )
        ts_source = _FakeDataSource(
            "tushare",
            trade_cal=initial_cal,
            daily_by_date={
                d1: _sample_daily_row(d1, "XSHG:600000", 10.0, "tushare"),
                d2: _sample_daily_row(d2, "XSHG:600000", 10.1, "tushare"),
                d3: _sample_daily_row(d3, "XSHG:600000", 10.3, "tushare"),
            },
        )

        # (i) sync(d1, d2) followed by update(d3 > d2) with default refresh_metadata=False
        # must auto-refresh trade_cal instead of falsely claiming d3 is a holiday!
        sync(store, {"tushare": ts_source}, cfg, d1, d2, datasets=["trade_cal", "daily"])
        ts_source._trade_cal = extended_cal
        upd_report = update(store, {"tushare": ts_source}, cfg, d3, datasets=["daily"])
        assert upd_report.is_trading_day is True
        assert store.read_canonical("daily")["trade_date"].tolist() == [d1, d2, d3]

        # If refreshed trade_cal still doesn't cover a future date -> CFG_INVALID
        d4 = date(2026, 7, 15)
        with pytest.raises(QuantError) as exc_uncovered:
            update(store, {"tushare": ts_source}, cfg, d4, datasets=["daily"])
        assert exc_uncovered.value.code == CFG_INVALID

        # (ii) sync() without refreshing trade_cal when range exceeds stored coverage -> CFG_INVALID
        with pytest.raises(QuantError) as exc_stale:
            sync(store, {"tushare": ts_source}, cfg, d1, date(2026, 7, 20), datasets=["daily"])
        assert exc_stale.value.code == CFG_INVALID

        # (iii) Weekend-only all-closed trade_cal handled cleanly without TradingCalendar crash
        weekend_store = DataStore(tmp_path / "weekend", sources_config=cfg)
        sat, sun = date(2026, 7, 4), date(2026, 7, 5)
        weekend_cal = pd.DataFrame(
            {
                "exchange": ["XSHG", "XSHG"],
                "trade_date": [sat, sun],
                "is_open": [False, False],
            }
        )
        wk_source = _FakeDataSource("tushare", trade_cal=weekend_cal)
        wk_sync = sync(
            weekend_store,
            {"tushare": wk_source},
            cfg,
            sat,
            sun,
            datasets=["trade_cal", "daily"],
        )
        assert wk_sync.completed_count == 1  # only trade_cal; 0 daily steps, no crash
        wk_upd = update(weekend_store, {"tushare": wk_source}, cfg, sat, datasets=["daily"])
        assert wk_upd.is_trading_day is False
        assert wk_upd.completed_count == 0

    def test_rate_limit_on_missing_policy_dataset_raises_instead_of_skipping(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())

        ts_source = _FakeDataSource(
            "tushare",
            fail_on={
                ("stk_limit", d1): QuantError(code=SOURCE_RATE_LIMITED, message="429 throttled")
            },
        )
        # stk_limit has missing_policy=derive_in_backtest, but transient 429 MUST raise & mark
        # checkpoint failed rather than silently skipping!
        with pytest.raises(QuantError) as exc_rl:
            sync(store, {"tushare": ts_source}, cfg, d1, d1, datasets=["stk_limit"])
        assert exc_rl.value.code == SOURCE_RATE_LIMITED
        cp = store.get_checkpoint("stk_limit", d1.isoformat())
        assert cp is not None and cp.status == "failed"

    def test_explicit_index_daily_without_index_ids_raises_cfg_invalid(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())

        with pytest.raises(QuantError) as exc_sync:
            sync(store, {}, cfg, d1, d1, datasets=["index_daily"])
        assert exc_sync.value.code == CFG_INVALID

        with pytest.raises(QuantError) as exc_upd:
            update(store, {}, cfg, d1, datasets=["index_daily"])
        assert exc_upd.value.code == CFG_INVALID

    def test_write_raw_io_error_marks_checkpoint_failed(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())
        ts_source = _FakeDataSource(
            "tushare",
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.0, "tushare")},
        )

        def _boom(*_args: object, **_kwargs: object) -> Path:
            raise OSError("disk full")

        monkeypatch.setattr(store, "write_raw", _boom)
        with pytest.raises(OSError, match="disk full"):
            sync(store, {"tushare": ts_source}, cfg, d1, d1, datasets=["daily"])

        cp = store.get_checkpoint("daily", d1.isoformat())
        assert cp is not None and cp.status == "failed"

    def test_sync_propagates_adj_source_mixed_never_swallowed(self, tmp_path: Path) -> None:
        # Even if someone misconfigures a fallback on adj_factor, DATA_ADJ_SOURCE_MIXED propagates!
        custom_cfg = SourcesConfig(
            datasets={
                "trade_cal": DatasetRouteConfig(primary="tushare", fallback=[]),
                "adj_factor": DatasetRouteConfig(
                    primary="tushare",
                    fallback=["akshare"],
                    forbid_cross_source_mix=True,
                ),
            }
        )
        store = DataStore(tmp_path, sources_config=custom_cfg)
        d1, d2 = date(2026, 7, 6), date(2026, 7, 7)

        ts_source = _FakeDataSource(
            "tushare",
            trade_cal=_sample_trade_cal(),
            adj_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.0],
                        "source": ["tushare"],
                    }
                )
            },
            # d2 fails on tushare -> falls back to akshare -> store MUST reject mix!
        )
        ak_source = _FakeDataSource(
            "akshare",
            adj_by_date={
                d2: pd.DataFrame(
                    {
                        "trade_date": [d2],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.02],
                        "source": ["akshare"],
                    }
                )
            },
        )

        syncer = DataSyncer(store, {"tushare": ts_source, "akshare": ak_source}, custom_cfg)
        with pytest.raises(QuantError) as exc_info:
            syncer.sync(d1, d2, datasets=["trade_cal", "adj_factor"])
        assert exc_info.value.code == DATA_ADJ_SOURCE_MIXED
        assert len(store.read_canonical("adj_factor")) == 1

    def test_full_dataset_sync_and_error_guards(self, tmp_path: Path) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path, sources_config=cfg)
        d1 = date(2026, 7, 6)

        # start > end rejected
        with pytest.raises(QuantError) as exc_range:
            sync(store, {}, cfg, date(2026, 7, 8), d1)
        assert exc_range.value.code == CFG_INVALID

        # Missing trade_cal rejected when syncing by-date datasets
        with pytest.raises(QuantError) as exc_cal:
            sync(store, {}, cfg, d1, d1, datasets=["daily"])
        assert exc_cal.value.code == CFG_INVALID

        # Required dataset without missing_policy raises when all sources fail
        store.write_canonical("trade_cal", _sample_trade_cal())
        empty_ts = _FakeDataSource("tushare")
        with pytest.raises(QuantError) as exc_unavail:
            sync(store, {"tushare": empty_ts}, cfg, d1, d1, datasets=["daily"])
        assert exc_unavail.value.code == SOURCE_UNSUPPORTED

        # Full 11-dataset sync writes all canonical tables and DuckDB views
        full_ts = _FakeDataSource(
            "tushare",
            trade_cal=_sample_trade_cal(),
            stock_basic=pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "symbol": ["600000"],
                    "exchange": ["XSHG"],
                    "board": ["main"],
                    "list_status": ["L"],
                    "list_date": [date(1999, 11, 10)],
                    "delist_date": [None],
                }
            ),
            namechange=pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "name": ["浦发银行"],
                    "start_date": [date(1999, 11, 10)],
                    "end_date": [None],
                    "is_st": [False],
                }
            ),
            industry_map=pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "industry_l1": ["银行"],
                    "effective_from": [date(2020, 1, 1)],
                    "effective_to": [None],
                    "pit_quality": ["historical_pit"],
                    "source": ["tushare"],
                }
            ),
            dividends=pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "end_date": [date(2025, 12, 31)],
                    "ann_date": [date(2026, 4, 20)],
                    "record_date": [date(2026, 7, 3)],
                    "ex_date": [d1],
                    "pay_date": [d1],
                    "div_listdate": [date(2026, 7, 7)],
                    "cash_div_per_share": [Decimal("0.40")],
                    "bonus_ratio": [Decimal("0.0")],
                    "source": ["tushare"],
                }
            ),
            index_daily={
                "XSHG:000300": pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "index_id": ["XSHG:000300"],
                        "open": [3800.0],
                        "high": [3850.0],
                        "low": [3790.0],
                        "close": [3840.0],
                        "source": ["tushare"],
                    }
                )
            },
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.5, "tushare")},
            adj_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.05],
                        "source": ["tushare"],
                    }
                )
            },
            daily_basic_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHG:600000"],
                        "turnover_rate": [0.012],
                        "circ_mv_cny": [3.0e11],
                        "total_mv_cny": [3.0e11],
                        "pe_ttm": [6.5],
                        "pb": [0.55],
                        "source": ["tushare"],
                    }
                )
            },
            stk_limit_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHG:600000"],
                        "up_limit": [11.55],
                        "down_limit": [9.45],
                        "source": ["tushare"],
                    }
                )
            },
            suspend_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHE:000002"],
                        "suspend_type": ["S"],
                        "source": ["tushare"],
                    }
                )
            },
        )

        report = sync(
            store,
            {"tushare": full_ts},
            cfg,
            d1,
            d1,
            index_ids=["XSHG:000300"],
            resume=False,
        )
        assert report.completed_count == 11
        assert report.failed_count == 0

        for table_name in (
            "trade_cal",
            "stock_basic",
            "namechange",
            "industry_map",
            "dividend",
            "index_daily",
            "daily",
            "adj_factor",
            "daily_basic",
            "stk_limit",
            "suspend",
        ):
            cnt = int(store.query(f"SELECT COUNT(*) AS cnt FROM {table_name}")["cnt"].iloc[0])
            assert cnt >= 1, f"DuckDB view {table_name} expected >= 1 row"

    def test_source_data_not_ready_fails_checkpoint_and_resumes_on_retry(
        self,
        tmp_path: Path,
    ) -> None:
        custom_cfg = SourcesConfig(
            datasets={
                "trade_cal": DatasetRouteConfig(primary="tushare", fallback=[]),
                "daily": DatasetRouteConfig(primary="fake_export", fallback=[]),
            }
        )
        store = DataStore(tmp_path / "store", sources_config=custom_cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())

        not_ready = QuantError(code=SOURCE_DATA_NOT_READY, message="export not finalized yet")
        export_src = _FakeDataSource(
            "fake_export",
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.2, "fake_export")},
            fail_on={("daily", d1): not_ready},
        )

        # 1. Not yet ready -> sync() and update() raise SOURCE_DATA_NOT_READY, checkpoint failed
        with pytest.raises(QuantError) as exc_missing:
            sync(store, {"fake_export": export_src}, custom_cfg, d1, d1, datasets=["daily"])
        assert exc_missing.value.code == SOURCE_DATA_NOT_READY
        assert not store.is_checkpoint_completed("daily", d1.isoformat())
        cp_missing = store.get_checkpoint("daily", d1.isoformat())
        assert cp_missing is not None and cp_missing.status == "failed"

        with pytest.raises(QuantError) as exc_update_missing:
            update(store, {"fake_export": export_src}, custom_cfg, d1, datasets=["daily"])
        assert exc_update_missing.value.code == SOURCE_DATA_NOT_READY
        assert not store.is_checkpoint_completed("daily", d1.isoformat())

        # 2. Repeated retry while still not ready keeps checkpoint failed (never completed)
        with pytest.raises(QuantError) as exc_retry_fail:
            sync(
                store,
                {"fake_export": export_src},
                custom_cfg,
                d1,
                d1,
                datasets=["daily"],
                resume=True,
            )
        assert exc_retry_fail.value.code == SOURCE_DATA_NOT_READY
        cp_still = store.get_checkpoint("daily", d1.isoformat())
        assert cp_still is not None and cp_still.status == "failed"

        # 3. Source becomes available -> resume=True retries and completes
        export_src.fail_on.clear()
        report = sync(
            store,
            {"fake_export": export_src},
            custom_cfg,
            d1,
            d1,
            datasets=["daily"],
            resume=True,
        )
        assert report.completed_count == 1
        assert report.steps[0].status == "completed"
        assert report.steps[0].row_count == 1
        assert store.is_checkpoint_completed("daily", d1.isoformat())
        daily_df = store.read_canonical("daily")
        assert len(daily_df) == 1
        assert daily_df.iloc[0]["instrument_id"] == "XSHG:600000"
        assert daily_df.iloc[0]["close"] == pytest.approx(10.2)

    def test_source_data_not_ready_primary_seamlessly_falls_back(
        self,
        tmp_path: Path,
    ) -> None:
        custom_cfg = SourcesConfig(
            datasets={
                "trade_cal": DatasetRouteConfig(primary="tushare", fallback=[]),
                "daily": DatasetRouteConfig(primary="fake_primary", fallback=["fake_fallback"]),
            }
        )
        store = DataStore(tmp_path / "store", sources_config=custom_cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())

        primary_src = _FakeDataSource(
            "fake_primary",
            fail_on={
                ("daily", d1): QuantError(
                    code=SOURCE_DATA_NOT_READY, message="primary export not ready"
                )
            },
        )
        fallback_src = _FakeDataSource(
            "fake_fallback",
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.5, "fake_fallback")},
        )

        report = sync(
            store,
            {"fake_primary": primary_src, "fake_fallback": fallback_src},
            custom_cfg,
            d1,
            d1,
            datasets=["daily"],
        )
        assert report.completed_count == 1
        assert report.steps[0].source == "fake_fallback"
        assert store.is_checkpoint_completed("daily", d1.isoformat())
        daily_df = store.read_canonical("daily")
        assert len(daily_df) == 1
        assert daily_df.iloc[0]["source"] == "fake_fallback"
        assert daily_df.iloc[0]["close"] == pytest.approx(10.5)

    def test_failed_checkpoint_is_retried_after_transient_error(
        self,
        tmp_path: Path,
    ) -> None:
        custom_cfg = SourcesConfig(
            datasets={
                "trade_cal": DatasetRouteConfig(primary="tushare", fallback=[]),
                "daily": DatasetRouteConfig(primary="fake_primary", fallback=[]),
            }
        )
        store = DataStore(tmp_path / "store", sources_config=custom_cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())
        primary_src = _FakeDataSource(
            "fake_primary",
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.4, "fake_primary")},
            fail_on={
                ("daily", d1): QuantError(
                    code=SOURCE_RATE_LIMITED, message="429 throttled"
                )
            },
        )
        with pytest.raises(QuantError) as exc_rl:
            sync(store, {"fake_primary": primary_src}, custom_cfg, d1, d1, datasets=["daily"])
        assert exc_rl.value.code == SOURCE_RATE_LIMITED
        cp_failed = store.get_checkpoint("daily", d1.isoformat())
        assert cp_failed is not None and cp_failed.status == "failed"

        primary_src.fail_on.clear()
        report = sync(
            store,
            {"fake_primary": primary_src},
            custom_cfg,
            d1,
            d1,
            datasets=["daily"],
            resume=True,
        )
        assert report.completed_count == 1
        assert store.is_checkpoint_completed("daily", d1.isoformat())
        assert store.read_canonical("daily")["close"].iloc[0] == pytest.approx(10.4)

    def test_zero_row_completed_source_records_completed_checkpoint(
        self,
        tmp_path: Path,
    ) -> None:
        custom_cfg = SourcesConfig(
            datasets={
                "trade_cal": DatasetRouteConfig(primary="tushare", fallback=[]),
                "daily": DatasetRouteConfig(primary="fake_export", fallback=[]),
            }
        )
        store = DataStore(tmp_path / "store", sources_config=custom_cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())
        empty_daily = pd.DataFrame(
            columns=[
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
        )
        export_src = _FakeDataSource("fake_export", daily_by_date={d1: empty_daily})

        report = sync(store, {"fake_export": export_src}, custom_cfg, d1, d1, datasets=["daily"])
        assert report.completed_count == 1
        assert report.steps[0].status == "completed"
        assert report.steps[0].row_count == 0
        cp = store.get_checkpoint("daily", d1.isoformat())
        assert cp is not None and cp.status == "completed" and cp.row_count == 0

        # Subsequent resume=True skips the legitimately completed 0-row day
        resumed = sync(
            store,
            {"fake_export": export_src},
            custom_cfg,
            d1,
            d1,
            datasets=["daily"],
            resume=True,
        )
        assert resumed.resumed_count == 1

    def test_missing_policy_skipped_is_not_completed_and_resumes_later(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        store = DataStore(tmp_path / "store", sources_config=cfg)
        d1 = date(2026, 7, 6)
        store.write_canonical("trade_cal", _sample_trade_cal())

        # Tushare 2000-pt user lacks stk_limit & suspend on first attempt
        ts_src = _FakeDataSource(
            "tushare",
            stk_limit_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1, d1],
                        "instrument_id": ["XSHG:600000", "XSHE:000001"],
                        "up_limit": [10.89, 22.0],
                        "down_limit": [8.91, 18.0],
                        "source": ["tushare", "tushare"],
                    }
                )
            },
            suspend_by_date={
                d1: pd.DataFrame(
                    {
                        "trade_date": [d1],
                        "instrument_id": ["XSHE:000001"],
                        "suspend_type": ["S"],
                        "source": ["tushare"],
                    }
                )
            },
            fail_on={
                ("stk_limit", d1): QuantError(code=SOURCE_AUTH_FAILED, message="needs 5000 pts"),
                ("suspend", d1): QuantError(code=SOURCE_AUTH_FAILED, message="needs 5000 pts"),
            },
        )

        report1 = sync(
            store,
            {"tushare": ts_src},
            cfg,
            d1,
            d1,
            datasets=["stk_limit", "suspend"],
            resume=True,
        )
        assert report1.skipped_count == 2
        assert report1.completed_count == 0
        cp_lim = store.get_checkpoint("stk_limit", d1.isoformat())
        cp_sus = store.get_checkpoint("suspend", d1.isoformat())
        assert cp_lim is not None and cp_lim.status == "skipped"
        assert cp_sus is not None and cp_sus.status == "skipped"
        assert not store.is_checkpoint_completed("stk_limit", d1.isoformat())
        assert not store.is_checkpoint_completed("suspend", d1.isoformat())

        # Once credentials/data become available, resume=True retries and completes both
        ts_src.fail_on.clear()
        report2 = sync(
            store,
            {"tushare": ts_src},
            cfg,
            d1,
            d1,
            datasets=["stk_limit", "suspend"],
            resume=True,
        )
        assert report2.completed_count == 2
        assert store.is_checkpoint_completed("stk_limit", d1.isoformat())
        assert store.is_checkpoint_completed("suspend", d1.isoformat())
        assert len(store.read_canonical("stk_limit")) == 2
        assert store.read_canonical("suspend")["instrument_id"].tolist() == ["XSHE:000001"]

    @pytest.mark.parametrize(
        "target_date",
        [date(2026, 7, 5), date(2026, 7, 6)],
        ids=["weekend_closed", "weekday_open"],
    )
    def test_update_raises_cfg_invalid_when_trade_cal_missing_and_no_route(
        self,
        tmp_path: Path,
        target_date: date,
    ) -> None:
        cfg_no_cal = SourcesConfig(
            datasets={"daily": DatasetRouteConfig(primary="tushare", fallback=[])}
        )
        store = DataStore(tmp_path / "store", sources_config=cfg_no_cal)
        ts_source = _FakeDataSource(
            "tushare",
            daily_by_date={
                target_date: _sample_daily_row(target_date, "XSHG:600000", 10.5, "tushare")
            },
        )

        assert not store.canonical_path("trade_cal").exists()
        with pytest.raises(QuantError) as exc_info:
            update(store, {"tushare": ts_source}, cfg_no_cal, target_date, datasets=["daily"])

        assert exc_info.value.code == CFG_INVALID
        assert "trade_cal" in exc_info.value.message
        assert exc_info.value.details.get("trade_date") == target_date.isoformat()
        assert ts_source.calls == []
        assert store.get_checkpoint("daily", target_date.isoformat()) is None
        assert store.read_canonical("daily").empty

    def test_update_raises_cfg_invalid_when_trade_cal_empty_and_no_route(
        self,
        tmp_path: Path,
    ) -> None:
        cfg_no_cal = SourcesConfig(
            datasets={"daily": DatasetRouteConfig(primary="tushare", fallback=[])}
        )
        store = DataStore(tmp_path / "store", sources_config=cfg_no_cal)
        cal_path = store.canonical_path("trade_cal")
        cal_path.parent.mkdir(parents=True, exist_ok=True)
        empty_tbl = pa.Table.from_pydict(
            {"exchange": [], "trade_date": [], "is_open": []},
            schema=store.get_spec("trade_cal").schema,
        )
        pq.write_table(empty_tbl, cal_path)
        assert cal_path.is_file()
        assert store.read_canonical("trade_cal").empty

        weekend = date(2026, 7, 5)
        ts_source = _FakeDataSource(
            "tushare",
            daily_by_date={weekend: _sample_daily_row(weekend, "XSHG:600000", 10.5, "tushare")},
        )

        with pytest.raises(QuantError) as exc_info:
            update(store, {"tushare": ts_source}, cfg_no_cal, weekend, datasets=["daily"])

        assert exc_info.value.code == CFG_INVALID
        assert "trade_cal" in exc_info.value.message
        assert exc_info.value.details.get("trade_date") == weekend.isoformat()
        assert ts_source.calls == []
        assert store.get_checkpoint("daily", weekend.isoformat()) is None
        assert store.read_canonical("daily").empty

    def test_update_auto_refreshes_missing_trade_cal_for_open_and_closed_days(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()

        # Case A: Open trading day without local trade_cal.parquet -> auto-refresh then update
        d_open = date(2026, 7, 6)
        store_open = DataStore(tmp_path / "open_store", sources_config=cfg)
        ts_open = _FakeDataSource(
            "tushare",
            trade_cal=_sample_trade_cal(),
            daily_by_date={d_open: _sample_daily_row(d_open, "XSHG:600000", 10.5, "tushare")},
        )
        assert not store_open.canonical_path("trade_cal").exists()

        report_open = update(store_open, {"tushare": ts_open}, cfg, d_open, datasets=["daily"])
        assert report_open.is_trading_day is True
        assert ts_open.calls == [("trade_cal", None), ("daily", d_open)]
        assert store_open.is_checkpoint_completed("daily", d_open.isoformat())
        daily_out = store_open.read_canonical("daily")
        assert len(daily_out) == 1
        assert daily_out.iloc[0]["close"] == pytest.approx(10.5)

        # Case B: Closed non-trading day without local trade_cal.parquet -> auto-refresh then skip
        d_closed = date(2026, 7, 5)
        store_closed = DataStore(tmp_path / "closed_store", sources_config=cfg)
        ts_closed = _FakeDataSource(
            "tushare",
            trade_cal=_sample_trade_cal(),
            daily_by_date={d_closed: _sample_daily_row(d_closed, "XSHG:600000", 10.5, "tushare")},
        )
        assert not store_closed.canonical_path("trade_cal").exists()

        report_closed = update(
            store_closed,
            {"tushare": ts_closed},
            cfg,
            d_closed,
            datasets=["daily"],
        )
        assert report_closed.is_trading_day is False
        assert ts_closed.calls == [("trade_cal", None)]
        assert store_closed.get_checkpoint("daily", d_closed.isoformat()) is None
        assert store_closed.read_canonical("daily").empty

        # Case C: Explicit datasets=["trade_cal"] on closed day refreshes once and sets flag False
        store_cal_only = DataStore(tmp_path / "cal_only_store", sources_config=cfg)
        ts_cal_only = _FakeDataSource("tushare", trade_cal=_sample_trade_cal())
        report_cal_only = update(
            store_cal_only,
            {"tushare": ts_cal_only},
            cfg,
            d_closed,
            datasets=["trade_cal"],
        )
        assert report_cal_only.is_trading_day is False
        assert ts_cal_only.calls == [("trade_cal", None)]

    def test_update_raises_cfg_invalid_when_auto_refresh_fails_to_cover_target_date(
        self,
        tmp_path: Path,
    ) -> None:
        cfg = load_sources_config()
        d1 = date(2026, 7, 6)
        empty_cal = pd.DataFrame(columns=["exchange", "trade_date", "is_open"])

        # Subcase A: datasets=["daily"] with empty calendar returned by auto-refresh
        store_daily = DataStore(tmp_path / "empty_refresh_daily", sources_config=cfg)
        ts_daily = _FakeDataSource(
            "tushare",
            trade_cal=empty_cal,
            daily_by_date={d1: _sample_daily_row(d1, "XSHG:600000", 10.5, "tushare")},
        )
        with pytest.raises(QuantError) as exc_daily:
            update(store_daily, {"tushare": ts_daily}, cfg, d1, datasets=["daily"])
        assert exc_daily.value.code == CFG_INVALID
        assert ts_daily.calls == [("trade_cal", None)]
        assert store_daily.get_checkpoint("daily", d1.isoformat()) is None
        assert store_daily.read_canonical("daily").empty

        # Subcase B: datasets=["trade_cal"] with empty calendar returned refreshes once then raises
        store_cal = DataStore(tmp_path / "empty_refresh_cal", sources_config=cfg)
        ts_cal = _FakeDataSource("tushare", trade_cal=empty_cal)
        with pytest.raises(QuantError) as exc_cal:
            update(store_cal, {"tushare": ts_cal}, cfg, d1, datasets=["trade_cal"])
        assert exc_cal.value.code == CFG_INVALID
        assert ts_cal.calls == [("trade_cal", None)]
