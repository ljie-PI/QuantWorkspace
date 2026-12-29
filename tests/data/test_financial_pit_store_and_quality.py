"""Offline TDD tests for financial_pit canonical store, quality_log scope isolation,
and Financial PIT Layer 1 quality checks (Phase 1.5 / T1.5.2, Issue #63).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.__main__ import main
from qw.core.config import load_sources_config
from qw.core.errors import CFG_INVALID, DATA_ADJ_SOURCE_MIXED, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import QualityLogRecord, RunMeta
from qw.data.cli import EXIT_BLOCKED, EXIT_FAILED, EXIT_OK
from qw.data.quality import DataQualityChecker, check_financial_pit
from qw.data.store import CANONICAL_SPECS, DataStore

TZ_SH = timezone(timedelta(hours=8))


def _make_fin_row(
    *,
    instrument_id: str = "XSHG:600000",
    report_period_end: date | None = date(2024, 3, 31),
    report_period: int | None = 202401,
    ann_date: date | None = date(2024, 4, 25),
    update_flag: int = 0,
    report_type: str | None = "1",
    statement: str = "income",
    field: str = "revenue",
    metric_kind: str = "flow_ytd",
    value: float = 1_000_000_000.0,
    source: str = "tushare",
    include_report_type: bool = True,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "instrument_id": instrument_id,
        "report_period_end": report_period_end,
        "report_period": report_period,
        "ann_date": ann_date,
        "update_flag": update_flag,
        "statement": statement,
        "field": field,
        "metric_kind": metric_kind,
        "value": value,
        "source": source,
    }
    if include_report_type:
        row["report_type"] = report_type
    return row


def _write_raw_financial_rows(
    store: DataStore, rows: list[dict[str, Any]], *, partition_year: int
) -> Path:
    part_path = store.canonical_path("financial_pit", year=partition_year)
    part_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=CANONICAL_SPECS["financial_pit"].schema)
    pq.write_table(table, part_path)
    return part_path


class TestFinancialPitCanonicalStore:
    """Canonical financial_pit partitioning, DuckDB view, dedup, revisions & single-source guard."""

    def test_yearly_partitioning_duckdb_view_and_default_report_type(
        self, tmp_path: Path
    ) -> None:
        assert "financial_pit" in CANONICAL_SPECS
        spec = CANONICAL_SPECS["financial_pit"]
        assert spec.partitioned_by_year is True
        assert spec.date_column == "report_period_end"
        assert spec.key_columns == (
            "instrument_id",
            "field",
            "report_period",
            "ann_date",
            "update_flag",
        )

        store = DataStore(tmp_path)

        # Input without report_type column must default report_type to "1"
        df_no_rt = pd.DataFrame(
            [
                _make_fin_row(
                    report_period_end=date(2023, 12, 31),
                    report_period=202304,
                    ann_date=date(2024, 3, 28),
                    value=5_000_000_000.0,
                    include_report_type=False,
                ),
                _make_fin_row(
                    report_period_end=date(2024, 3, 31),
                    report_period=202401,
                    ann_date=date(2024, 4, 25),
                    value=1_200_000_000.0,
                    include_report_type=False,
                ),
            ]
        )
        res = store.write_canonical("financial_pit", df_no_rt)
        assert res.inserted_rows == 2
        assert res.updated_rows == 0
        assert (tmp_path / "canonical" / "financial_pit" / "year=2023" / "part.parquet").is_file()
        assert (tmp_path / "canonical" / "financial_pit" / "year=2024" / "part.parquet").is_file()

        loaded = store.read_canonical("financial_pit")
        assert len(loaded) == 2
        assert loaded["report_type"].tolist() == ["1", "1"]

        # Null/blank report_type also defaults to "1", while explicit "4"/"5" is preserved
        df_mixed_rt = pd.DataFrame(
            [
                _make_fin_row(
                    instrument_id="XSHE:000001",
                    report_period_end=date(2024, 6, 30),
                    report_period=202402,
                    ann_date=date(2024, 8, 20),
                    report_type=None,
                    value=2_000_000_000.0,
                ),
                _make_fin_row(
                    instrument_id="XSHE:000001",
                    report_period_end=date(2024, 6, 30),
                    report_period=202402,
                    ann_date=date(2024, 10, 15),
                    update_flag=1,
                    report_type="4",
                    value=2_100_000_000.0,
                ),
            ]
        )
        store.write_canonical("financial_pit", df_mixed_rt)

        # DuckDB view returns typed rows without hive partition leakage
        duck_df = store.query(
            """
            SELECT instrument_id, report_period, ann_date, update_flag, report_type, value
            FROM financial_pit
            ORDER BY report_period, instrument_id, ann_date, update_flag
            """
        )
        assert len(duck_df) == 4
        assert "year" not in duck_df.columns
        assert duck_df["report_type"].tolist() == ["1", "1", "1", "4"]
        assert duck_df["update_flag"].tolist() == [0, 0, 0, 1]

        # Year partition pruning on report_period_end
        only_2024 = store.read_canonical(
            "financial_pit",
            start_date=date(2024, 1, 1),
            end_date=date(2024, 12, 31),
        )
        assert len(only_2024) == 3
        assert all(d.year == 2024 for d in only_2024["report_period_end"])

    def test_idempotent_rewrite_revision_logging_and_multi_revision_preservation(
        self, tmp_path: Path
    ) -> None:
        cfg = load_sources_config(Path("config/sources.yaml"))
        store = DataStore(tmp_path, sources_config=cfg)

        orig = pd.DataFrame(
            [
                _make_fin_row(
                    ann_date=date(2024, 4, 25),
                    update_flag=0,
                    value=1_000_000_000.0,
                )
            ]
        )
        r1 = store.write_canonical("financial_pit", orig)
        assert r1.inserted_rows == 1
        assert r1.revisions_logged == 0

        # Exact re-write is idempotent
        r2 = store.write_canonical("financial_pit", orig)
        assert r2.inserted_rows == 0
        assert r2.updated_rows == 0
        assert r2.unchanged_rows == 1
        assert r2.revisions_logged == 0
        assert r2.partitions_written == []

        # Same source, new revisions (different ann_date & update_flag=1) preserved with original
        restated = pd.DataFrame(
            [
                _make_fin_row(
                    ann_date=date(2024, 8, 28),
                    update_flag=1,
                    value=1_050_000_000.0,
                ),
                _make_fin_row(
                    ann_date=date(2024, 10, 30),
                    update_flag=1,
                    value=1_060_000_000.0,
                ),
            ]
        )
        r3 = store.write_canonical("financial_pit", restated)
        assert r3.inserted_rows == 2
        assert r3.updated_rows == 0
        assert len(store.read_canonical("financial_pit")) == 3

        # Updating value on the exact same business PK logs to revisions_log.parquet
        corrected_same_pk = pd.DataFrame(
            [
                _make_fin_row(
                    ann_date=date(2024, 4, 25),
                    update_flag=0,
                    value=1_010_000_000.0,
                )
            ]
        )
        r4 = store.write_canonical("financial_pit", corrected_same_pk)
        assert r4.updated_rows == 1
        assert r4.revisions_logged == 1

        revs = store.read_revisions_log(dataset="financial_pit", instrument_id="XSHG:600000")
        assert len(revs) == 1
        assert revs["field"].iloc[0] == "value"
        assert float(revs["old_value"].iloc[0]) == pytest.approx(1_000_000_000.0)
        assert float(revs["new_value"].iloc[0]) == pytest.approx(1_010_000_000.0)
        assert revs["source"].iloc[0] == "tushare"

    def test_same_batch_report_type_collisions_obey_4_1_5_priority(
        self, tmp_path: Path
    ) -> None:
        values = {"1": 10.0, "4": 40.0, "5": 50.0}
        pairs = (
            ("1", "4", "4"),
            ("4", "5", "4"),
            ("1", "5", "1"),
        )
        for pair_index, (first, second, expected_type) in enumerate(pairs):
            for order_index, ordered in enumerate(((first, second), (second, first))):
                store = DataStore(tmp_path / f"pair{pair_index}_order{order_index}")
                rows = [
                    _make_fin_row(report_type=rt, value=values[rt]) for rt in ordered
                ]
                res = store.write_canonical("financial_pit", pd.DataFrame(rows))
                assert res.inserted_rows == 1
                assert res.updated_rows == 0
                assert res.revisions_logged == 0
                out = store.read_canonical("financial_pit")
                assert len(out) == 1
                assert out.iloc[0]["report_type"] == expected_type
                assert out.iloc[0]["value"] == pytest.approx(values[expected_type])

    def test_equal_report_type_value_revisions_and_lower_priority_rejection(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        r1 = store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(report_type="1", value=100.0)]),
        )
        assert r1.inserted_rows == 1
        assert r1.revisions_logged == 0

        # Equal report_type value change still logs a revision.
        r2 = store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(report_type="1", value=120.0)]),
        )
        assert r2.updated_rows == 1
        assert r2.revisions_logged == 1

        # Identical rewrite remains idempotent.
        r3 = store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(report_type="1", value=120.0)]),
        )
        assert r3.unchanged_rows == 1
        assert r3.revisions_logged == 0

        # Higher priority upgrades lower while preserving revision logging.
        r4 = store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(report_type="4", value=150.0)]),
        )
        assert r4.updated_rows == 1
        assert r4.revisions_logged >= 1
        revisions_after_upgrade = store.read_revisions_log(dataset="financial_pit")

        # Rejected lower-priority write emits no revision and alters nothing.
        r5 = store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(report_type="5", value=999.0)]),
        )
        assert r5.inserted_rows == 0
        assert r5.updated_rows == 0
        assert r5.skipped_existing_rows == 1
        assert r5.revisions_logged == 0
        out = store.read_canonical("financial_pit")
        assert len(out) == 1
        assert out.iloc[0]["report_type"] == "4"
        assert out.iloc[0]["value"] == pytest.approx(150.0)
        revisions_after_reject = store.read_revisions_log(dataset="financial_pit")
        assert len(revisions_after_reject) == len(revisions_after_upgrade)

    def test_cross_source_mix_forbidden_by_default_and_with_config(self, tmp_path: Path) -> None:
        # Even without sources_config, financial_pit is protected by default (matching adj_factor)
        store = DataStore(tmp_path)

        store.write_canonical(
            "financial_pit",
            pd.DataFrame([_make_fin_row(source="tushare", value=1_000.0)]),
        )

        # Second source for the same instrument_id must raise DATA_ADJ_SOURCE_MIXED
        with pytest.raises(QuantError) as exc_info:
            store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _make_fin_row(
                            report_period_end=date(2024, 6, 30),
                            report_period=202402,
                            ann_date=date(2024, 8, 25),
                            source="akshare",
                            value=2_000.0,
                        )
                    ]
                ),
            )
        assert exc_info.value.code == DATA_ADJ_SOURCE_MIXED

        # In-batch conflict for a fresh instrument is also rejected
        with pytest.raises(QuantError) as exc_batch:
            store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _make_fin_row(
                            instrument_id="XSHE:000001",
                            source="tushare",
                            value=100.0,
                        ),
                        _make_fin_row(
                            instrument_id="XSHE:000001",
                            ann_date=date(2024, 8, 25),
                            update_flag=1,
                            source="akshare",
                            value=105.0,
                        ),
                    ]
                ),
            )
        assert exc_batch.value.code == DATA_ADJ_SOURCE_MIXED

        # Writing a DIFFERENT instrument from another source does not conflict with XSHG:600000
        # (and XSHG:600000 still only has its single tushare row)
        assert len(store.read_canonical("financial_pit", instrument_ids=["XSHG:600000"])) == 1


class TestQualityLogScopeIsolation:
    """quality_log scope isolation & backward compatibility with legacy Parquet files."""

    def test_market_and_financial_pit_scopes_isolated_in_latest_only_and_filters(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        t1 = datetime(2026, 7, 6, 15, 10, 0, tzinfo=TZ_SH)
        t2 = datetime(2026, 7, 6, 15, 20, 0, tzinfo=TZ_SH)
        t3 = datetime(2026, 7, 6, 15, 30, 0, tzinfo=TZ_SH)
        avail = datetime(2026, 7, 6, 15, 30, 0, tzinfo=TZ_SH)

        rec_market_blocked = QualityLogRecord(
            trade_date=td,
            layer="layer1",
            scope="market",
            status="blocked",
            blocker_count=1,
            warning_count=0,
            checked_at=t1,
            available_at=avail,
            availability_basis="observed",
        )
        rec_fin_pass = QualityLogRecord(
            trade_date=td,
            layer="layer1",
            scope="financial_pit",
            status="pass",
            blocker_count=0,
            warning_count=0,
            checked_at=t2,
            available_at=avail,
            availability_basis="observed",
        )
        rec_fin_warn = QualityLogRecord(
            trade_date=td,
            layer="layer1",
            scope="financial_pit",
            status="warning",
            blocker_count=0,
            warning_count=2,
            checked_at=t3,
            available_at=avail,
            availability_basis="observed",
        )

        store.append_quality_log(rec_market_blocked)
        store.append_quality_log([rec_fin_pass, rec_fin_warn])

        # Default scope="market" protects all existing callers from financial_pit records!
        default_latest = store.read_quality_log_records(
            trade_date=td, layer="layer1", latest_only=True
        )
        assert len(default_latest) == 1
        assert default_latest[0].scope == "market"
        assert default_latest[0].status == "blocked"

        # Explicit scope="financial_pit" returns latest financial_pit record independently
        fin_latest = store.read_quality_log_records(
            trade_date=td, layer="layer1", scope="financial_pit", latest_only=True
        )
        assert len(fin_latest) == 1
        assert fin_latest[0].scope == "financial_pit"
        assert fin_latest[0].status == "warning"
        assert fin_latest[0].warning_count == 2

        # scope=None with latest_only=True returns 1 latest row PER (trade_date, layer, scope)
        both_latest = store.read_quality_log_records(
            trade_date=td, layer="layer1", scope=None, latest_only=True
        )
        assert len(both_latest) == 2
        by_scope = {r.scope: r for r in both_latest}
        assert by_scope["market"].status == "blocked"
        assert by_scope["financial_pit"].status == "warning"

        # scope=None without latest_only returns all 3 records
        all_df = store.read_quality_log(trade_date=td, scope=None, latest_only=False)
        assert len(all_df) == 3

        # Invalid scope in raw DataFrame append raises CFG_INVALID
        bad_df = pd.DataFrame(
            [
                {
                    "trade_date": td,
                    "layer": "layer1",
                    "scope": "unknown_scope",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": t3,
                    "available_at": avail,
                    "availability_basis": "observed",
                    "report_uri": None,
                }
            ]
        )
        with pytest.raises(QuantError) as exc_bad:
            store.append_quality_log(bad_df)
        assert exc_bad.value.code == CFG_INVALID

    def test_legacy_quality_log_without_scope_column_reads_and_upgrades_cleanly(
        self, tmp_path: Path
    ) -> None:
        # Write a legacy quality_log.parquet WITHOUT the "scope" column
        legacy_dir = tmp_path / "canonical"
        legacy_dir.mkdir(parents=True, exist_ok=True)
        td = date(2026, 7, 6)
        t1 = datetime(2026, 7, 6, 15, 10, 0, tzinfo=TZ_SH)
        avail = datetime(2026, 7, 6, 15, 10, 0, tzinfo=TZ_SH)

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
                ("report_uri", pa.string()),
            ]
        )
        legacy_table = pa.Table.from_pydict(
            {
                "trade_date": [td],
                "layer": ["layer1"],
                "status": ["pass"],
                "blocker_count": [0],
                "warning_count": [0],
                "checked_at": [t1],
                "available_at": [avail],
                "availability_basis": ["observed"],
                "report_uri": [None],
            },
            schema=legacy_schema,
        )
        pq.write_table(legacy_table, legacy_dir / "quality_log.parquet")

        # Open DataStore on top of the legacy Parquet file
        store = DataStore(tmp_path)

        # 1. DuckDB view exposes scope="market"
        duck_df = store.query("SELECT trade_date, layer, scope, status FROM quality_log")
        assert len(duck_df) == 1
        assert duck_df["scope"].iloc[0] == "market"

        # 2. read_canonical / read_quality_log / read_quality_log_records backfill scope="market"
        canon_df = store.read_canonical("quality_log")
        assert "scope" in canon_df.columns
        assert canon_df["scope"].tolist() == ["market"]

        recs = store.read_quality_log_records(trade_date=td, layer="layer1", latest_only=True)
        assert len(recs) == 1
        assert recs[0].scope == "market"
        assert recs[0].status == "pass"

        assert store.read_quality_log_records(scope="financial_pit") == []

        # 3. Appending a new financial_pit record upgrades the file cleanly preserving legacy row
        fin_rec = QualityLogRecord(
            trade_date=td,
            layer="layer1",
            scope="financial_pit",
            status="warning",
            blocker_count=0,
            warning_count=1,
            checked_at=datetime(2026, 7, 6, 15, 25, 0, tzinfo=TZ_SH),
            available_at=datetime(2026, 7, 6, 15, 25, 0, tzinfo=TZ_SH),
            availability_basis="observed",
        )
        store.append_quality_log(fin_rec)

        both = store.read_quality_log_records(
            trade_date=td, layer="layer1", scope=None, latest_only=True
        )
        assert len(both) == 2
        by_scope = {r.scope: r for r in both}
        assert by_scope["market"].status == "pass"
        assert by_scope["financial_pit"].status == "warning"


def _write_valid_bs_rows(
    store: DataStore,
    *,
    instrument_id: str = "XSHG:600000",
    report_period_end: date = date(2024, 3, 31),
    report_period: int = 202401,
    ann_date: date = date(2024, 4, 25),
    update_flag: int = 0,
    total_assets: float = 1_000.0,
    total_liab: float = 600.0,
    total_equity_incl_min_int: float | None = 400.0,
    total_equity: float | None = 350.0,
) -> None:
    rows = [
        _make_fin_row(
            instrument_id=instrument_id,
            report_period_end=report_period_end,
            report_period=report_period,
            ann_date=ann_date,
            update_flag=update_flag,
            statement="balancesheet",
            field="total_assets",
            metric_kind="stock_point",
            value=total_assets,
        ),
        _make_fin_row(
            instrument_id=instrument_id,
            report_period_end=report_period_end,
            report_period=report_period,
            ann_date=ann_date,
            update_flag=update_flag,
            statement="balancesheet",
            field="total_liab",
            metric_kind="stock_point",
            value=total_liab,
        ),
    ]
    if total_equity_incl_min_int is not None:
        rows.append(
            _make_fin_row(
                instrument_id=instrument_id,
                report_period_end=report_period_end,
                report_period=report_period,
                ann_date=ann_date,
                update_flag=update_flag,
                statement="balancesheet",
                field="total_equity_incl_min_int",
                metric_kind="stock_point",
                value=total_equity_incl_min_int,
            )
        )
    if total_equity is not None:
        rows.append(
            _make_fin_row(
                instrument_id=instrument_id,
                report_period_end=report_period_end,
                report_period=report_period,
                ann_date=ann_date,
                update_flag=update_flag,
                statement="balancesheet",
                field="total_equity",
                metric_kind="stock_point",
                value=total_equity,
            )
        )
    store.write_canonical("financial_pit", pd.DataFrame(rows))


class TestFinancialPitLayer1Quality:
    """Financial PIT Layer 1 checks (blockers, warnings, PIT cutoff, scope isolation & CLI)."""

    def test_valid_data_and_empty_table_pass_with_financial_pit_scope(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 5, 1)
        now = datetime(2024, 5, 1, 16, 0, 0, tzinfo=TZ_SH)

        # Empty table passes cleanly
        empty_report = check_financial_pit(store, as_of, now_fn=lambda: now)
        assert empty_report.status == "pass"
        assert empty_report.scope == "financial_pit"
        assert empty_report.layer == "layer1"
        assert empty_report.trade_date == as_of
        assert empty_report.blocker_count == 0
        assert empty_report.warning_count == 0

        # Valid rows: all 4 metric_kinds, original + restatement, balanced BS
        _write_valid_bs_rows(
            store,
            total_assets=1000.0,
            total_liab=600.0,
            total_equity_incl_min_int=400.0,
        )
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        field="revenue",
                        metric_kind="flow_ytd",
                        ann_date=date(2024, 4, 25),
                        update_flag=0,
                        value=500.0,
                    ),
                    _make_fin_row(
                        field="revenue",
                        metric_kind="flow_ytd",
                        ann_date=date(2024, 4, 29),
                        update_flag=1,
                        value=510.0,
                    ),
                    _make_fin_row(
                        statement="fina_indicator",
                        field="roe_wa",
                        metric_kind="ratio",
                        ann_date=date(2024, 4, 25),
                        value=0.05,
                    ),
                    _make_fin_row(
                        statement="fina_indicator",
                        field="eps_raw",
                        metric_kind="per_share_raw",
                        ann_date=date(2024, 4, 25),
                        value=0.42,
                    ),
                ]
            ),
        )

        checker = DataQualityChecker(store, now_fn=lambda: now)
        report = checker.check_financial_pit(as_of, raise_on_blocker=True, persist_log=True)
        assert report.status == "pass"
        assert report.scope == "financial_pit"
        assert report.blocker_count == 0
        assert report.warning_count == 0

        # Persisted under scope="financial_pit" and does NOT leak into default scope="market"
        assert store.read_quality_log_records(trade_date=as_of, layer="layer1") == []
        fin_logs = store.read_quality_log_records(
            trade_date=as_of, layer="layer1", scope="financial_pit", latest_only=True
        )
        assert len(fin_logs) == 1
        assert fin_logs[0].status == "pass"
        assert fin_logs[0].scope == "financial_pit"

    def test_null_ann_date_enters_qa_only_when_report_period_reaches_cutoff(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        historical_cutoff = date(2024, 5, 1)
        current_cutoff = date(2024, 6, 30)
        future_row = _make_fin_row(
            instrument_id="XSHE:000001",
            report_period_end=current_cutoff,
            report_period=202402,
            ann_date=None,
        )
        _write_raw_financial_rows(
            store,
            [_make_fin_row(), future_row],
            partition_year=2024,
        )
        checker = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2024, 6, 30, 16, 0, 0, tzinfo=TZ_SH),
        )

        historical = checker.check_financial_pit(historical_cutoff, persist_log=False)
        assert historical.status == "pass"
        historical_date_check = next(
            check
            for check in historical.checks
            if check.check_id == "layer1_financial_pit_ann_date_order"
        )
        assert historical_date_check.severity == "pass"
        assert historical_date_check.affected_count == 0
        assert historical_date_check.sample_uri is None

        current = checker.check_financial_pit(current_cutoff, persist_log=False)
        assert current.status == "blocked"
        assert current.blocker_count == 1
        current_date_check = next(
            check
            for check in current.checks
            if check.check_id == "layer1_financial_pit_ann_date_order"
        )
        assert current_date_check.severity == "blocker"
        assert current_date_check.affected_count == 1
        assert current_date_check.sample_uri is not None
        sample = pd.read_csv(current_date_check.sample_uri)
        assert sample["instrument_id"].tolist() == ["XSHE:000001"]
        assert sample["reason"].tolist() == ["null_ann_date"]

        with pytest.raises(QuantError) as exc_info:
            checker.check_financial_pit(current_cutoff, raise_on_blocker=True)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["scope"] == "financial_pit"
        assert exc_info.value.details["blocker_count"] == 1
        assert exc_info.value.details["failed_checks"] == [
            "layer1_financial_pit_ann_date_order"
        ]

    def test_double_null_dates_in_misplaced_future_partition_block_historical_qa(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 5, 1)
        part_path = _write_raw_financial_rows(
            store,
            [
                _make_fin_row(
                    report_period_end=None,
                    report_period=None,
                    ann_date=None,
                )
            ],
            partition_year=2099,
        )
        assert part_path.parent.name == "year=2099"

        report = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2024, 5, 1, 16, 0, 0, tzinfo=TZ_SH),
        ).check_financial_pit(as_of, persist_log=False)

        assert report.status == "blocked"
        assert report.blocker_count == 1
        date_check = next(
            check
            for check in report.checks
            if check.check_id == "layer1_financial_pit_ann_date_order"
        )
        assert date_check.affected_count == 1
        assert date_check.sample_uri is not None
        sample = pd.read_csv(date_check.sample_uri)
        assert sample["instrument_id"].tolist() == ["XSHG:600000"]
        assert sample["reason"].tolist() == ["null_ann_date"]

    def test_announced_row_before_future_report_period_end_is_bad_order(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 5, 1)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period_end=date(2024, 6, 30),
                        report_period=202402,
                        ann_date=date(2024, 4, 25),
                    )
                ]
            ),
        )

        checker = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2024, 5, 1, 16, 0, 0, tzinfo=TZ_SH),
        )
        report = checker.check_financial_pit(as_of, persist_log=False)

        assert report.status == "blocked"
        assert report.blocker_count == 1
        date_check = next(
            check
            for check in report.checks
            if check.check_id == "layer1_financial_pit_ann_date_order"
        )
        assert date_check.severity == "blocker"
        assert date_check.affected_count == 1
        assert date_check.sample_uri is not None
        sample = pd.read_csv(date_check.sample_uri)
        assert sample["reason"].tolist() == ["ann_date_before_report_period_end"]

        with pytest.raises(QuantError) as exc_info:
            checker.check_financial_pit(as_of, raise_on_blocker=True)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["failed_checks"] == [
            "layer1_financial_pit_ann_date_order"
        ]

    def test_null_report_period_end_with_announced_row_uses_report_period_diagnostic(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 5, 1)
        _write_raw_financial_rows(
            store,
            [_make_fin_row(report_period_end=None, report_period=None)],
            partition_year=2024,
        )

        report = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2024, 5, 1, 16, 0, 0, tzinfo=TZ_SH),
        ).check_financial_pit(as_of, persist_log=False)

        assert report.status == "blocked"
        assert report.blocker_count == 1
        period_check = next(
            check
            for check in report.checks
            if check.check_id == "layer1_financial_pit_report_period"
        )
        assert period_check.severity == "blocker"
        assert period_check.affected_count == 1
        assert period_check.sample_uri is not None
        sample = pd.read_csv(period_check.sample_uri)
        assert sample["reason"].tolist() == ["invalid_or_mismatched_report_period"]
        date_check = next(
            check
            for check in report.checks
            if check.check_id == "layer1_financial_pit_ann_date_order"
        )
        assert date_check.severity == "pass"

    def test_orphan_restatement_warning(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 9, 1)
        now = datetime(2024, 9, 1, 16, 0, 0, tzinfo=TZ_SH)

        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    # Non-orphan: has both update_flag=0 and update_flag=1
                    _make_fin_row(
                        instrument_id="XSHG:600000",
                        field="revenue",
                        ann_date=date(2024, 4, 20),
                        update_flag=0,
                        value=100.0,
                    ),
                    _make_fin_row(
                        instrument_id="XSHG:600000",
                        field="revenue",
                        ann_date=date(2024, 8, 20),
                        update_flag=1,
                        value=105.0,
                    ),
                    # Orphan 1: only update_flag=1
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        field="revenue",
                        ann_date=date(2024, 4, 25),
                        update_flag=1,
                        value=200.0,
                    ),
                    # Orphan 2: only update_flag=1 (2 rows for same period count as 1 period)
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        field="net_profit_attr",
                        ann_date=date(2024, 4, 25),
                        update_flag=1,
                        value=20.0,
                    ),
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        field="net_profit_attr",
                        ann_date=date(2024, 8, 25),
                        update_flag=1,
                        value=21.0,
                    ),
                ]
            ),
        )

        report = DataQualityChecker(store, now_fn=lambda: now).check_financial_pit(
            as_of, raise_on_blocker=True
        )
        assert report.status == "warning"
        assert report.blocker_count == 0
        assert report.warning_count == 1
        orphan_checks = [
            c for c in report.checks if c.check_id == "layer1_financial_pit_orphan_restatement"
        ]
        assert len(orphan_checks) == 1
        assert orphan_checks[0].severity == "warning"
        assert orphan_checks[0].affected_count == 2
        assert orphan_checks[0].sample_uri is not None
        assert Path(orphan_checks[0].sample_uri).is_file()

    def test_balance_sheet_identity_uses_equity_incl_min_int_and_1pct_threshold(
        self, tmp_path: Path
    ) -> None:
        as_of = date(2024, 5, 1)
        now = datetime(2024, 5, 1, 16, 0, 0, tzinfo=TZ_SH)

        # Case 1: Exact 1% deviation (1.0 vs 0.6 + 0.39 -> float 0.010000000000000009) passes,
        # AND divergent total_equity (0.10) does NOT cause a false warning!
        store_ok = DataStore(tmp_path / "ok")
        _write_valid_bs_rows(
            store_ok,
            instrument_id="XSHG:600000",
            total_assets=1.0,
            total_liab=0.60,
            total_equity_incl_min_int=0.39,
            total_equity=0.10,
        )
        # Missing total_equity_incl_min_int (only total_equity present) does NOT warn
        _write_valid_bs_rows(
            store_ok,
            instrument_id="XSHE:000001",
            total_assets=1000.0,
            total_liab=500.0,
            total_equity_incl_min_int=None,
            total_equity=100.0,
        )
        rep_ok = DataQualityChecker(store_ok, now_fn=lambda: now).check_financial_pit(as_of)
        assert rep_ok.status == "pass"
        assert rep_ok.warning_count == 0

        # Case 2: Deviation > 1% (e.g. 1.5%: 1000 vs 600 + 385) triggers warning
        store_warn = DataStore(tmp_path / "warn")
        _write_valid_bs_rows(
            store_warn,
            instrument_id="XSHG:600000",
            total_assets=1000.0,
            total_liab=600.0,
            total_equity_incl_min_int=385.0,
            total_equity=400.0,  # even if total_equity would match, incl_min_int governs!
        )
        rep_warn = DataQualityChecker(store_warn, now_fn=lambda: now).check_financial_pit(as_of)
        assert rep_warn.status == "warning"
        assert rep_warn.blocker_count == 0
        assert rep_warn.warning_count == 1
        bs_checks = [
            c
            for c in rep_warn.checks
            if c.check_id == "layer1_financial_pit_balance_sheet_identity"
        ]
        assert len(bs_checks) == 1
        assert bs_checks[0].severity == "warning"
        assert bs_checks[0].affected_count == 1

    @pytest.mark.parametrize(
        ("case_name", "bad_row_kwargs", "expected_check_id"),
        [
            (
                "ann_date_before_period_end",
                {
                    "report_period_end": date(2024, 3, 31),
                    "report_period": 202401,
                    "ann_date": date(2024, 3, 30),
                },
                "layer1_financial_pit_ann_date_order",
            ),
            (
                "invalid_quarter_code_05",
                {
                    "report_period_end": date(2024, 3, 31),
                    "report_period": 202405,
                    "ann_date": date(2024, 4, 25),
                },
                "layer1_financial_pit_report_period",
            ),
            (
                "invalid_quarter_code_00",
                {
                    "report_period_end": date(2024, 3, 31),
                    "report_period": 202400,
                    "ann_date": date(2024, 4, 25),
                },
                "layer1_financial_pit_report_period",
            ),
            (
                "quarter_mismatch_with_period_end",
                {
                    "report_period_end": date(2024, 3, 31),
                    "report_period": 202402,
                    "ann_date": date(2024, 4, 25),
                },
                "layer1_financial_pit_report_period",
            ),
            (
                "year_mismatch_with_period_end",
                {
                    "report_period_end": date(2023, 3, 31),
                    "report_period": 202401,
                    "ann_date": date(2024, 4, 25),
                },
                "layer1_financial_pit_report_period",
            ),
            (
                "non_quarter_end_date",
                {
                    "report_period_end": date(2024, 5, 31),
                    "report_period": 202402,
                    "ann_date": date(2024, 6, 15),
                },
                "layer1_financial_pit_report_period",
            ),
            (
                "nan_value",
                {"value": float("nan")},
                "layer1_financial_pit_finite_value",
            ),
            (
                "pos_inf_value",
                {"value": float("inf")},
                "layer1_financial_pit_finite_value",
            ),
            (
                "neg_inf_value",
                {"value": float("-inf")},
                "layer1_financial_pit_finite_value",
            ),
            (
                "unknown_metric_kind",
                {"metric_kind": "bogus_kind"},
                "layer1_financial_pit_metric_kind",
            ),
            (
                "zero_total_assets",
                {
                    "statement": "balancesheet",
                    "field": "total_assets",
                    "metric_kind": "stock_point",
                    "value": 0.0,
                },
                "layer1_financial_pit_total_assets_positive",
            ),
            (
                "negative_total_assets",
                {
                    "statement": "balancesheet",
                    "field": "total_assets",
                    "metric_kind": "stock_point",
                    "value": -100.0,
                },
                "layer1_financial_pit_total_assets_positive",
            ),
        ],
    )
    def test_all_five_blocker_classes_block_persist_and_raise(
        self,
        tmp_path: Path,
        case_name: str,
        bad_row_kwargs: dict[str, Any],
        expected_check_id: str,
    ) -> None:
        store = DataStore(tmp_path / case_name)
        as_of = date(2024, 7, 1)
        now = datetime(2024, 7, 1, 16, 0, 0, tzinfo=TZ_SH)

        store.write_canonical("financial_pit", pd.DataFrame([_make_fin_row(**bad_row_kwargs)]))

        checker = DataQualityChecker(store, now_fn=lambda: now)
        with pytest.raises(QuantError) as exc_info:
            checker.check_financial_pit(as_of, raise_on_blocker=True, persist_log=True)

        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert expected_check_id in exc_info.value.details["failed_checks"]
        assert exc_info.value.details["scope"] == "financial_pit"
        report_uri = exc_info.value.details["report_uri"]
        assert isinstance(report_uri, str) and Path(report_uri).is_file()
        assert "financial_pit" in Path(report_uri).name

        # Persisted to quality_log with scope="financial_pit" BEFORE raising
        logs = store.read_quality_log_records(
            trade_date=as_of, layer="layer1", scope="financial_pit", latest_only=True
        )
        assert len(logs) == 1
        assert logs[0].status == "blocked"
        assert logs[0].blocker_count >= 1
        assert logs[0].report_uri == report_uri

    def test_raw_arrow_nan_value_blocked_and_future_ann_date_ignored_pit_safe(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 5, 1)
        now = datetime(2024, 5, 1, 16, 0, 0, tzinfo=TZ_SH)

        # Write a valid row with ann_date <= as_of AND dirty rows with ann_date > as_of
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        instrument_id="XSHG:600000",
                        ann_date=date(2024, 4, 25),
                        value=1000.0,
                    ),
                    # Future dirty rows (ann_date > 2024-05-01) must be ignored (PIT-safe)
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        report_period_end=date(2024, 6, 30),
                        report_period=202499,
                        ann_date=date(2024, 8, 1),
                        field="total_assets",
                        metric_kind="invalid_future_kind",
                        value=-50.0,
                    ),
                ]
            ),
        )

        checker = DataQualityChecker(store, now_fn=lambda: now)
        rep_pit = checker.check_financial_pit(as_of, raise_on_blocker=True)
        assert rep_pit.status == "pass"

        # Now write a raw Arrow NaN (non-null IEEE NaN) directly into the 2024 partition
        part_path = store.canonical_path("financial_pit", year=2024)
        raw_tbl = pa.Table.from_pydict(
            {
                "instrument_id": ["XSHG:600000"],
                "report_period_end": [date(2024, 3, 31)],
                "report_period": [202401],
                "ann_date": [date(2024, 4, 25)],
                "update_flag": [0],
                "report_type": ["1"],
                "statement": ["income"],
                "field": ["revenue"],
                "metric_kind": ["flow_ytd"],
                "value": [float("nan")],
                "source": ["tushare"],
            },
            schema=CANONICAL_SPECS["financial_pit"].schema,
        )
        pq.write_table(raw_tbl, part_path)

        rep_nan = checker.check_financial_pit(as_of, raise_on_blocker=False)
        assert rep_nan.status == "blocked"
        assert any(
            c.check_id == "layer1_financial_pit_finite_value" and c.severity == "blocker"
            for c in rep_nan.checks
        )

    def test_cli_data_check_scope_financial_pit_and_all(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "data"
        runs_dir = tmp_path / "runs"
        as_of = date(2024, 5, 6)
        now = datetime(2024, 5, 6, 16, 0, 0, tzinfo=TZ_SH)
        store = DataStore(data_dir)

        # Populate valid financial_pit + valid market daily for 2024-05-06
        _write_valid_bs_rows(
            store,
            total_assets=1000.0,
            total_liab=600.0,
            total_equity_incl_min_int=400.0,
        )
        store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": as_of, "is_open": True}]),
        )
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": as_of,
                        "instrument_id": "XSHG:600000",
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.8,
                        "close": 10.2,
                        "pre_close": 10.0,
                        "volume_shares": 100_000,
                        "turnover_cny": 1_015_000.0,
                        "source": "tushare",
                    }
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": as_of,
                        "instrument_id": "XSHG:600000",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    }
                ]
            ),
        )

        # 1. Valid financial_pit -> exits 0
        rc_pass = main(
            [
                "data",
                "check",
                "--date",
                as_of.isoformat(),
                "--scope",
                "financial_pit",
                "--data-dir",
                str(data_dir),
                "--runs-dir",
                str(runs_dir),
            ],
            now_fn=lambda: now,
        )
        assert rc_pass == EXIT_OK
        fin_logs = store.read_quality_log_records(
            trade_date=as_of, layer="layer1", scope="financial_pit", latest_only=True
        )
        assert len(fin_logs) == 1
        assert fin_logs[0].status == "pass"

        # 2. --scope financial_pit --layer 2 -> exits 1 (CFG_INVALID)
        rc_bad_layer = main(
            [
                "data",
                "check",
                "--date",
                as_of.isoformat(),
                "--scope",
                "financial_pit",
                "--layer",
                "2",
                "--data-dir",
                str(data_dir),
                "--runs-dir",
                str(runs_dir),
            ],
            now_fn=lambda: now,
        )
        assert rc_bad_layer == EXIT_FAILED

        # 3. Inject a financial_pit blocker -> --scope financial_pit exits 2 (EXIT_BLOCKED)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        statement="balancesheet",
                        field="total_assets",
                        metric_kind="stock_point",
                        ann_date=date(2024, 4, 28),
                        value=-1.0,
                    )
                ]
            ),
        )
        runs_blocked = tmp_path / "runs_blocked"
        rc_blocked = main(
            [
                "data",
                "check",
                "--date",
                as_of.isoformat(),
                "--scope",
                "financial_pit",
                "--data-dir",
                str(data_dir),
                "--runs-dir",
                str(runs_blocked),
            ],
            now_fn=lambda: now,
        )
        assert rc_blocked == EXIT_BLOCKED
        meta_files = list(runs_blocked.rglob("run_meta.json"))
        assert len(meta_files) == 1
        meta = RunMeta.model_validate_json(meta_files[0].read_text(encoding="utf-8"))
        assert meta.status == "blocked"
        assert meta.error_code == DATA_QUALITY_BLOCKER
        assert meta.params["scope"] == "financial_pit"

        # 4. --scope all --layer 1 runs BOTH market (pass) and financial_pit (blocked),
        # persists both scopes independently, and returns EXIT_BLOCKED
        runs_all = tmp_path / "runs_all"
        rc_all = main(
            [
                "data",
                "check",
                "--date",
                as_of.isoformat(),
                "--layer",
                "1",
                "--scope",
                "all",
                "--data-dir",
                str(data_dir),
                "--runs-dir",
                str(runs_all),
            ],
            now_fn=lambda: now,
        )
        assert rc_all == EXIT_BLOCKED
        both_logs = store.read_quality_log_records(
            trade_date=as_of, layer="layer1", scope=None, latest_only=True
        )
        by_scope = {r.scope: r for r in both_logs}
        assert by_scope["market"].status == "pass"
        assert by_scope["financial_pit"].status == "blocked"


# ---------------------------------------------------------------------------
# Phase 1.6 / T1.6.6 (#85) — Cold Reopen, Lazy Views, Physical Preflight & Windows
# ---------------------------------------------------------------------------


def _write_raw_fin_parquet_custom_flag(
    store: DataStore,
    *,
    partition_year: int,
    rows: list[dict[str, Any]],
    flag_type: pa.DataType | None,
) -> Path:
    """Write a raw financial_pit partition with arbitrary physical update_flag column type."""
    part_path = store.canonical_path("financial_pit", year=partition_year)
    part_path.parent.mkdir(parents=True, exist_ok=True)
    fields: list[tuple[str, pa.DataType]] = [
        ("instrument_id", pa.string()),
        ("report_period_end", pa.date32()),
        ("report_period", pa.int32()),
        ("ann_date", pa.date32()),
    ]
    if flag_type is not None:
        fields.append(("update_flag", flag_type))
    fields.extend(
        [
            ("report_type", pa.string()),
            ("statement", pa.string()),
            ("field", pa.string()),
            ("metric_kind", pa.string()),
            ("value", pa.float64()),
            ("source", pa.string()),
        ]
    )
    schema = pa.schema(fields)
    data = {name: [r.get(name) for r in rows] for name, _ in fields}
    pq.write_table(pa.Table.from_pydict(data, schema=schema), part_path)
    return part_path


class TestPhase16FinancialPitPreflightAndColdReopen:
    """T1.6.6 (#85): cold reopen, lazy views, physical update_flag preflight, and PIT windows."""

    def test_cold_reopen_skips_lazy_views_and_query_validates_strictly(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": date(2025, 5, 6),
                        "instrument_id": "XSHG:600000",
                        "open": 10.0,
                        "high": 10.2,
                        "low": 9.9,
                        "close": 10.1,
                        "pre_close": 10.0,
                        "volume_shares": 1000,
                        "turnover_cny": 10100.0,
                        "source": "tushare",
                    }
                ]
            ),
        )
        # Corrupt all 3 lazy canonical datasets on disk
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2027,
            rows=[
                _make_fin_row(
                    report_period_end=date(2027, 3, 31),
                    report_period=202701,
                    ann_date=date(2027, 4, 25),
                    update_flag=1.0,  # type: ignore[arg-type]
                )
            ],
            flag_type=pa.float64(),
        )
        gen_path = store.canonical_path("canonical_generations")
        gen_path.write_bytes(b"corrupt-registry")
        qlog_path = store.canonical_path("quality_log")
        qlog_path.write_bytes(b"corrupt-quality-log")

        # Cold reopen MUST NOT bind or scan financial_pit / canonical_generations / quality_log
        reopened = DataStore(tmp_path)
        daily_df = reopened.query("SELECT COUNT(*) AS n FROM daily")
        assert int(daily_df.iloc[0]["n"]) == 1

        # Explicit full-table query / refresh on each lazy view MUST fail closed (no fake empty)
        for bad_view in ("financial_pit", "canonical_generations", "quality_log"):
            with pytest.raises(QuantError) as exc_q:
                reopened.query(f"SELECT * FROM {bad_view}")
            assert exc_q.value.code == DATA_QUALITY_BLOCKER

            with pytest.raises(QuantError) as exc_r:
                reopened.refresh_views([bad_view])
            assert exc_r.value.code == DATA_QUALITY_BLOCKER

    @pytest.mark.parametrize(
        "cold_reopen",
        [False, True],
        ids=["already_open", "cold_reopen"],
    )
    def test_same_open_store_historical_write_succeeds_then_first_query_blocks_on_corrupt_future(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        cold_reopen: bool,
    ) -> None:
        """Paired already-open vs cold-reopen regression: historical financial_pit merge
        replaces disk partition without eager full-table refresh despite corrupt future
        update_flag partition; cross-year mixed-source write is still rejected pre-write;
        first explicit full-table query() triggers lazy binding and raises DATA_QUALITY_BLOCKER."""
        store = DataStore(tmp_path)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period_end=date(2025, 3, 31),
                        report_period=202501,
                        ann_date=date(2025, 4, 25),
                        value=100.0,
                        source="tushare",
                    )
                ]
            ),
        )
        # Ensure view was queried once earlier on the original open instance
        assert len(store.query("SELECT * FROM financial_pit")) == 1
        g_before = store.current_generation("financial_pit", date(2025, 5, 1))
        assert g_before == 1

        # Introduce a corrupt future partition (DOUBLE update_flag=1.0) on disk with a second
        # instrument from a different source so cross-year mix protection is also verified.
        future_path = _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2027,
            rows=[
                _make_fin_row(
                    instrument_id="XSHE:000002",
                    report_period_end=date(2027, 3, 31),
                    report_period=202701,
                    ann_date=date(2027, 4, 25),
                    update_flag=1.0,  # type: ignore[arg-type]
                    source="akshare",
                )
            ],
            flag_type=pa.float64(),
        )

        active_store = DataStore(tmp_path) if cold_reopen else store
        refreshed_datasets: list[str] = []
        real_refresh = active_store.refresh_views

        def _spy_refresh(datasets: Any = None) -> None:
            if datasets is None:
                refreshed_datasets.append("__ALL__")
            else:
                refreshed_datasets.extend(list(datasets))
            real_refresh(datasets)

        monkeypatch.setattr(active_store, "refresh_views", _spy_refresh)

        path_2025 = active_store.canonical_path("financial_pit", year=2025)
        orig_2025_bytes = path_2025.read_bytes()

        # Historical merge into year=2025 MUST succeed on both already-open and cold-reopen
        # instances, physically replace year=2025, and NOT trigger eager full-table refresh.
        res = active_store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period_end=date(2025, 3, 31),
                        report_period=202501,
                        ann_date=date(2025, 4, 25),
                        value=125.0,
                        source="tushare",
                    )
                ]
            ),
        )
        assert res.updated_rows == 1
        assert res.financial_generation_changed is True
        assert path_2025.read_bytes() != orig_2025_bytes
        assert "financial_pit" not in refreshed_datasets
        assert "__ALL__" not in refreshed_datasets
        assert active_store.current_generation("financial_pit", date(2025, 5, 1)) == g_before + 1

        # Historical ranged read sees the replaced 2025 value
        hist_df = active_store.read_canonical(
            "financial_pit",
            start_date=date(2025, 1, 1),
            end_date=date(2025, 12, 31),
        )
        assert len(hist_df) == 1
        assert float(hist_df.iloc[0]["value"]) == 125.0

        # Introducing a different source for XSHE:000002 in year=2025 MUST still be rejected
        # pre-write without reading year=2027's corrupt update_flag
        bytes_after_merge = path_2025.read_bytes()
        with pytest.raises(QuantError) as exc_mix:
            active_store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _make_fin_row(
                            instrument_id="XSHE:000002",
                            report_period_end=date(2025, 3, 31),
                            report_period=202501,
                            ann_date=date(2025, 4, 25),
                            source="tushare",
                        )
                    ]
                ),
            )
        assert exc_mix.value.code == DATA_ADJ_SOURCE_MIXED
        assert path_2025.read_bytes() == bytes_after_merge
        assert active_store.current_generation("financial_pit", date(2025, 5, 1)) == g_before + 1

        # First public query() on financial_pit MUST trigger lazy full-table binding
        # and fail closed with DATA_QUALITY_BLOCKER
        with pytest.raises(QuantError) as exc_info:
            active_store.query("SELECT * FROM financial_pit")
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["path"] == str(future_path)
        assert exc_info.value.details["column"] == "update_flag"
        assert "double" in exc_info.value.details["arrow_type"].lower()

    @pytest.mark.parametrize(
        "bad_flag",
        [True, False, 0.0, 1.0, "0", "1", None, -1, 2, 10],
    )
    def test_write_canonical_rejects_invalid_update_flag_before_coercion(
        self, tmp_path: Path, bad_flag: Any
    ) -> None:
        store = DataStore(tmp_path)
        row = _make_fin_row(
            report_period_end=date(2025, 3, 31),
            report_period=202501,
            ann_date=date(2025, 4, 25),
        )
        row["update_flag"] = bad_flag
        with pytest.raises(QuantError) as exc_info:
            store.write_canonical("financial_pit", pd.DataFrame([row]))
        assert exc_info.value.code == CFG_INVALID
        assert not store.canonical_path("financial_pit", year=2025).exists()

    @pytest.mark.parametrize(
        ("flag_type", "bad_val"),
        [
            (pa.float64(), 1.0),
            (pa.bool_(), True),
            (pa.int8(), 2),
            (pa.int8(), -1),
            (pa.int8(), None),
            (None, None),
        ],
    )
    def test_overwrite_corrupt_existing_target_partition_aborts_without_replace(
        self, tmp_path: Path, flag_type: pa.DataType | None, bad_val: Any
    ) -> None:
        store = DataStore(tmp_path)
        row = _make_fin_row(
            report_period_end=date(2025, 3, 31),
            report_period=202501,
            ann_date=date(2025, 4, 25),
        )
        row["update_flag"] = bad_val
        target = _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2025,
            rows=[row],
            flag_type=flag_type,
        )
        orig_bytes = target.read_bytes()

        with pytest.raises(QuantError) as exc_info:
            store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _make_fin_row(
                            instrument_id="XSHE:000001",
                            report_period_end=date(2025, 3, 31),
                            report_period=202501,
                            ann_date=date(2025, 4, 26),
                            update_flag=0,
                        )
                    ]
                ),
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert target.read_bytes() == orig_bytes
        assert store.current_generation("financial_pit", date(2025, 5, 1)) == 0

    @pytest.mark.parametrize(
        ("flag_type", "bad_val"),
        [
            (pa.float64(), 1.0),
            (pa.int8(), 2),
        ],
    )
    def test_multi_year_write_aborts_before_any_partition_replace_or_bump_on_corrupt_later_target(
        self, tmp_path: Path, flag_type: pa.DataType, bad_val: Any
    ) -> None:
        store = DataStore(tmp_path)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        report_period_end=date(2024, 3, 31),
                        report_period=202401,
                        ann_date=date(2024, 4, 25),
                        value=100.0,
                    )
                ]
            ),
        )
        bad_2025_row = _make_fin_row(
            report_period_end=date(2025, 3, 31),
            report_period=202501,
            ann_date=date(2025, 4, 25),
            value=200.0,
        )
        bad_2025_row["update_flag"] = bad_val
        path_2025 = _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2025,
            rows=[bad_2025_row],
            flag_type=flag_type,
        )
        path_2024 = store.canonical_path("financial_pit", year=2024)
        gen_path = store.canonical_path("canonical_generations")
        orig_2024_bytes = path_2024.read_bytes()
        orig_2025_bytes = path_2025.read_bytes()
        orig_gen_bytes = gen_path.read_bytes()
        g_before = store.current_generation("financial_pit", date(2025, 5, 1))
        assert g_before == 1

        with pytest.raises(QuantError) as exc_info:
            store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _make_fin_row(
                            report_period_end=date(2024, 3, 31),
                            report_period=202401,
                            ann_date=date(2024, 4, 25),
                            value=999.0,
                        ),
                        _make_fin_row(
                            instrument_id="XSHE:000001",
                            report_period_end=date(2025, 3, 31),
                            report_period=202501,
                            ann_date=date(2025, 4, 26),
                            value=300.0,
                        ),
                    ]
                ),
            )

        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["path"] == str(path_2025)
        assert path_2024.read_bytes() == orig_2024_bytes
        assert path_2025.read_bytes() == orig_2025_bytes
        assert gen_path.read_bytes() == orig_gen_bytes
        assert store.current_generation("financial_pit", date(2025, 5, 1)) == g_before

    def test_unify_financial_pit_error_reports_real_offending_file_path(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        bad_path = store.canonical_path("financial_pit", year=2025)
        bad_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.table(
                {
                    "instrument_id": pa.array(["XSHG:600000"], type=pa.string()),
                    "report_period_end": pa.array([date(2025, 3, 31)], type=pa.date32()),
                    "report_period": pa.array(["2025Q1"], type=pa.string()),
                    "ann_date": pa.array([date(2025, 4, 25)], type=pa.date32()),
                    "update_flag": pa.array([0], type=pa.int8()),
                    "report_type": pa.array(["1"], type=pa.string()),
                    "statement": pa.array(["income"], type=pa.string()),
                    "field": pa.array(["revenue"], type=pa.string()),
                    "metric_kind": pa.array(["flow_ytd"], type=pa.string()),
                    "value": pa.array([100.0], type=pa.float64()),
                    "source": pa.array(["tushare"], type=pa.string()),
                }
            ),
            bad_path,
        )
        with pytest.raises(QuantError) as exc_info:
            store.read_canonical(
                "financial_pit",
                start_date=date(2025, 1, 1),
                end_date=date(2025, 12, 31),
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["path"] == str(bad_path)
        assert exc_info.value.details["column"] == "report_period"

    @pytest.mark.parametrize(
        "cold_reopen",
        [False, True],
        ids=["already_open", "cold_reopen"],
    )
    def test_cross_source_mix_check_projects_only_inst_and_source_ignoring_future_bad_flag(
        self, tmp_path: Path, cold_reopen: bool
    ) -> None:
        store = DataStore(tmp_path)
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2027,
            rows=[
                _make_fin_row(
                    instrument_id="XSHG:600000",
                    report_period_end=date(2027, 3, 31),
                    report_period=202701,
                    ann_date=date(2027, 4, 25),
                    update_flag=1.0,  # type: ignore[arg-type]
                    source="akshare",
                )
            ],
            flag_type=pa.float64(),
        )

        active_store = DataStore(tmp_path) if cold_reopen else store

        # Different instrument into 2025 succeeds (never touches 2027's update_flag)
        active_store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        report_period_end=date(2025, 3, 31),
                        report_period=202501,
                        ann_date=date(2025, 4, 25),
                        source="tushare",
                    )
                ]
            ),
        )

        # Same instrument XSHG:600000 with different source MUST still fail DATA_ADJ_SOURCE_MIXED
        with pytest.raises(QuantError) as exc_mix:
            active_store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _make_fin_row(
                            instrument_id="XSHG:600000",
                            report_period_end=date(2025, 3, 31),
                            report_period=202501,
                            ann_date=date(2025, 4, 25),
                            source="tushare",
                        )
                    ]
                ),
            )
        assert exc_mix.value.code == DATA_ADJ_SOURCE_MIXED

    def test_heterogeneous_integer_widths_uint64_overflow_and_no_float_fallback(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2024,
            rows=[
                _make_fin_row(
                    report_period_end=date(2024, 3, 31),
                    report_period=202401,
                    ann_date=date(2024, 4, 25),
                    update_flag=0,
                ),
                # Same partition future ann_date with NULL update_flag must NOT coerce 0 to 0.0!
                _make_fin_row(
                    instrument_id="XSHE:000001",
                    report_period_end=date(2024, 6, 30),
                    report_period=202402,
                    ann_date=date(2024, 8, 25),
                    update_flag=None,  # type: ignore[arg-type]
                ),
            ],
            flag_type=pa.int8(),
        )
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2025,
            rows=[
                _make_fin_row(
                    report_period_end=date(2025, 3, 31),
                    report_period=202501,
                    ann_date=date(2025, 4, 25),
                    update_flag=1,
                )
            ],
            flag_type=pa.int64(),
        )
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2026,
            rows=[
                _make_fin_row(
                    report_period_end=date(2026, 3, 31),
                    report_period=202601,
                    ann_date=date(2026, 4, 25),
                    update_flag=1,
                )
            ],
            flag_type=pa.uint64(),
        )

        # Historical candidates <= 2024-05-01 keep exact integer 0 (no float 0.0 coercion)
        cands = store.read_financial_export_candidates(date(2024, 5, 1))
        assert len(cands) == 1
        assert int(cands.iloc[0]["update_flag"]) == 0
        assert not isinstance(cands.iloc[0]["update_flag"], float)

        # Across int8 + int64 + uint64 (2025..2026): lossless unification works
        ranged = store.read_canonical(
            "financial_pit",
            start_date=date(2025, 1, 1),
            end_date=date(2026, 12, 31),
        )
        assert ranged["update_flag"].tolist() == [1, 1]

        # Unrepresentable uint64 > INT64_MAX treated as bad value (no overflow crash)
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2026,
            rows=[
                _make_fin_row(
                    report_period_end=date(2026, 3, 31),
                    report_period=202601,
                    ann_date=date(2026, 4, 25),
                    update_flag=(1 << 63) + 5,
                )
            ],
            flag_type=pa.uint64(),
        )
        with pytest.raises(QuantError) as exc_read:
            store.read_canonical(
                "financial_pit",
                start_date=date(2026, 1, 1),
                end_date=date(2026, 12, 31),
            )
        assert exc_read.value.code == DATA_QUALITY_BLOCKER

        rep_u64 = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2026, 5, 1, 16, 0, tzinfo=TZ_SH),
        ).check_financial_pit(date(2026, 5, 1), persist_log=False)
        assert rep_u64.status == "blocked"
        assert any(
            c.check_id == "layer1_financial_pit_update_flag" and c.severity == "blocker"
            for c in rep_u64.checks
        )

    def test_read_canonical_date_bounds_misplaced_rows_null_rpe_and_corrupt_date_col(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        # Valid 2024 row misplaced in year=2099 + NULL rpe row in year=2099
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2099,
            rows=[
                _make_fin_row(
                    instrument_id="XSHG:600000",
                    report_period_end=date(2024, 3, 31),
                    report_period=202401,
                    ann_date=date(2024, 4, 25),
                    update_flag=0,
                ),
                _make_fin_row(
                    instrument_id="XSHE:000001",
                    report_period_end=None,
                    report_period=None,
                    ann_date=date(2024, 4, 25),
                    update_flag=0,
                ),
            ],
            flag_type=pa.int8(),
        )
        # Ranged read finds misplaced 2024 row in year=2099 and excludes NULL report_period_end
        ranged = store.read_canonical(
            "financial_pit",
            start_date=date(2024, 1, 1),
            end_date=date(2024, 12, 31),
        )
        assert ranged["instrument_id"].tolist() == ["XSHG:600000"]

        # Unbounded read retains NULL report_period_end row
        unbounded = store.read_canonical("financial_pit")
        assert set(unbounded["instrument_id"].tolist()) == {"XSHG:600000", "XSHE:000001"}

        # Corrupt / non-date report_period_end cannot be treated as non-participating
        bad_date_path = store.canonical_path("financial_pit", year=2028)
        bad_date_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.table({"report_period_end": pa.array([12345], type=pa.int64())}),
            bad_date_path,
        )
        with pytest.raises(QuantError) as exc_bad_date:
            store.read_canonical(
                "financial_pit",
                start_date=date(2024, 1, 1),
                end_date=date(2024, 12, 31),
            )
        assert exc_bad_date.value.code == DATA_QUALITY_BLOCKER

    @pytest.mark.parametrize(
        ("flag_type", "bad_val"),
        [
            (pa.float64(), 1.0),
            (pa.bool_(), True),
            (pa.string(), "1"),
            (None, None),
        ],
    )
    def test_qa_physical_schema_preflight_blocks_participating_and_ignores_non_participating(
        self, tmp_path: Path, flag_type: pa.DataType | None, bad_val: Any
    ) -> None:
        store = DataStore(tmp_path)
        as_of = date(2024, 5, 1)
        now = datetime(2024, 5, 1, 16, 0, tzinfo=TZ_SH)
        store.write_canonical("financial_pit", pd.DataFrame([_make_fin_row()]))

        # Non-participating future file with bad physical flag type MUST NOT block historical QA
        future_row = _make_fin_row(
            instrument_id="XSHE:000001",
            report_period_end=date(2026, 3, 31),
            report_period=202601,
            ann_date=date(2026, 4, 25),
        )
        future_row["update_flag"] = bad_val
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2026,
            rows=[future_row],
            flag_type=flag_type,
        )
        rep_ok = DataQualityChecker(store, now_fn=lambda: now).check_financial_pit(
            as_of, persist_log=False
        )
        assert rep_ok.status == "pass"

        # Misplaced double-NULL row inside future year=2028 participates -> MUST fail preflight!
        bad_part_row = _make_fin_row(
            instrument_id="XSHE:000002",
            report_period_end=None,
            report_period=None,
            ann_date=None,
        )
        bad_part_row["update_flag"] = bad_val
        bad_path = _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2028,
            rows=[bad_part_row],
            flag_type=flag_type,
        )
        with pytest.raises(QuantError) as exc_bad:
            DataQualityChecker(store, now_fn=lambda: now).check_financial_pit(
                as_of, persist_log=False
            )
        assert exc_bad.value.code == DATA_QUALITY_BLOCKER
        assert exc_bad.value.details["path"] == str(bad_path)
        assert exc_bad.value.details["column"] == "update_flag"

    @pytest.mark.parametrize("bad_int_flag", [2, -1, None])
    def test_qa_update_flag_value_blocker_respects_ann_date_cutoff(
        self, tmp_path: Path, bad_int_flag: int | None
    ) -> None:
        store = DataStore(tmp_path)
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2024,
            rows=[
                _make_fin_row(ann_date=date(2024, 4, 25), update_flag=0),
                _make_fin_row(
                    instrument_id="XSHE:000001",
                    report_period_end=date(2024, 3, 31),
                    report_period=202401,
                    ann_date=date(2024, 5, 10),
                    update_flag=bad_int_flag,  # type: ignore[arg-type]
                ),
            ],
            flag_type=pa.int8(),
        )
        checker = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2024, 5, 10, 16, 0, tzinfo=TZ_SH),
        )
        # Before ann_date=2024-05-10 -> passes!
        rep_before = checker.check_financial_pit(date(2024, 5, 1), persist_log=False)
        assert rep_before.status == "pass"

        # On ann_date=2024-05-10 -> layer1_financial_pit_update_flag blocker!
        rep_on = checker.check_financial_pit(date(2024, 5, 10), persist_log=False)
        assert rep_on.status == "blocked"
        flag_chk = next(
            c for c in rep_on.checks if c.check_id == "layer1_financial_pit_update_flag"
        )
        assert flag_chk.severity == "blocker"
        assert flag_chk.affected_count == 1
        assert flag_chk.sample_uri is not None
        assert rep_on.report_uri is not None and Path(rep_on.report_uri).is_file()

    def test_financial_window_has_unchecked_rows_predicates(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        rec_d = date(2024, 5, 1)
        eff_d = date(2024, 5, 10)
        # Empty store -> False
        assert store.financial_window_has_unchecked_rows(rec_d, eff_d) is False

        # Historical row (ann <= rec_d) + future row (ann > eff_d) + future rpe null ann -> False
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(ann_date=date(2024, 4, 25)),
                    _make_fin_row(
                        instrument_id="XSHE:000001",
                        report_period_end=date(2024, 6, 30),
                        report_period=202402,
                        ann_date=date(2024, 8, 1),
                    ),
                ]
            ),
        )
        _write_raw_fin_parquet_custom_flag(
            store,
            partition_year=2026,
            rows=[
                _make_fin_row(
                    instrument_id="XSHE:000002",
                    report_period_end=date(2026, 3, 31),
                    report_period=202601,
                    ann_date=None,
                    update_flag=1.0,  # type: ignore[arg-type]  # future bad flag ignored!
                )
            ],
            flag_type=pa.float64(),
        )
        # Non-standard temp file must be ignored
        stray = store.canonical_dir / "financial_pit" / "year=2024" / ".tmp-part.parquet"
        stray.write_bytes(b"not-a-parquet")
        assert store.financial_window_has_unchecked_rows(rec_d, eff_d) is False

        # Case 1: ann_date in (rec_d, eff_d] -> True
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _make_fin_row(
                        instrument_id="XSHE:000003",
                        ann_date=date(2024, 5, 6),
                    )
                ]
            ),
        )
        assert store.financial_window_has_unchecked_rows(rec_d, eff_d) is True

        # Case 2: fresh store with null ann_date and rpe <= eff_d -> True
        store2 = DataStore(tmp_path / "s2")
        _write_raw_fin_parquet_custom_flag(
            store2,
            partition_year=2024,
            rows=[
                _make_fin_row(
                    report_period_end=date(2024, 3, 31),
                    report_period=202401,
                    ann_date=None,
                )
            ],
            flag_type=pa.int8(),
        )
        assert store2.financial_window_has_unchecked_rows(rec_d, eff_d) is True

        # Case 3: fresh store with double NULL misplaced in year=2099 -> True
        store3 = DataStore(tmp_path / "s3")
        _write_raw_fin_parquet_custom_flag(
            store3,
            partition_year=2099,
            rows=[
                _make_fin_row(
                    report_period_end=None,
                    report_period=None,
                    ann_date=None,
                )
            ],
            flag_type=pa.int8(),
        )
        assert store3.financial_window_has_unchecked_rows(rec_d, eff_d) is True

