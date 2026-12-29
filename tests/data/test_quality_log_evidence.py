"""Tests for quality_log 13-column persistence, evidence_seq, legacy upgrade, and PIT labels."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import QualityLogRecord
from qw.data.adjust import compute_holding_period_labels
from qw.data.quality_evidence import QUALITY_LOG_COLUMNS, policy_fingerprint
from qw.data.store import DataStore

INT64_MAX = (1 << 63) - 1


def _write_raw_quality_log(store: DataStore, table: pa.Table) -> Path:
    path = store.canonical_path("quality_log")
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


def _make_legacy_quality_table() -> pa.Table:
    ts1 = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
    ts2 = datetime(2026, 7, 5, 15, 30, tzinfo=UTC)
    return pa.table(
        {
            # Deliberately put 2026-07-06 at physical row 0 and 2026-07-05 at physical row 1
            "trade_date": pa.array([date(2026, 7, 6), date(2026, 7, 5)], type=pa.date32()),
            "layer": pa.array(["layer1", "layer1"], type=pa.string()),
            "status": pa.array(["pass", "warning"], type=pa.string()),
            "blocker_count": pa.array([0, 0], type=pa.int64()),
            "warning_count": pa.array([0, 1], type=pa.int64()),
            "checked_at": pa.array([ts1, ts2], type=pa.timestamp("us", tz="UTC")),
            "available_at": pa.array([ts1, ts2], type=pa.timestamp("us", tz="UTC")),
            "availability_basis": pa.array(["observed", "observed"], type=pa.string()),
            "report_uri": pa.array([None, "r.csv"], type=pa.string()),
        }
    )


def _make_full_row_table(
    *,
    evidence_seq_array: pa.Array | None = None,
    data_generation_array: pa.Array | None = None,
    policy_fingerprint_array: pa.Array | None = None,
    scope_array: pa.Array | None = None,
    rows: int = 2,
) -> pa.Table:
    ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
    cols: dict[str, pa.Array] = {
        "trade_date": pa.array([date(2026, 7, 6)] * rows, type=pa.date32()),
        "layer": pa.array(["layer1"] * rows, type=pa.string()),
        "scope": scope_array
        if scope_array is not None
        else pa.array(["market"] * rows, type=pa.string()),
        "status": pa.array(["pass"] * rows, type=pa.string()),
        "blocker_count": pa.array([0] * rows, type=pa.int64()),
        "warning_count": pa.array([0] * rows, type=pa.int64()),
        "checked_at": pa.array([ts] * rows, type=pa.timestamp("us", tz="UTC")),
        "available_at": pa.array([ts] * rows, type=pa.timestamp("us", tz="UTC")),
        "availability_basis": pa.array(["observed"] * rows, type=pa.string()),
        "report_uri": pa.array([None] * rows, type=pa.string()),
        "data_generation": data_generation_array
        if data_generation_array is not None
        else pa.array([None] * rows, type=pa.int64()),
        "policy_fingerprint": policy_fingerprint_array
        if policy_fingerprint_array is not None
        else pa.array([None] * rows, type=pa.string()),
    }
    if evidence_seq_array is not None:
        cols["evidence_seq"] = evidence_seq_array
    return pa.table(cols)


class TestQualityLogPersistenceAndPrecision:
    def test_lossless_int64_generation_distinguishes_null_zero_and_above_2_53(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        big_gen = (1 << 53) + 1
        fp = policy_fingerprint("market")

        recs = [
            QualityLogRecord(
                trade_date=date(2026, 7, 4),
                layer="layer1",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=ts,
                available_at=ts,
                availability_basis="observed",
                data_generation=None,
                policy_fingerprint=None,
            ),
            QualityLogRecord(
                trade_date=date(2026, 7, 5),
                layer="layer1",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=ts,
                available_at=ts,
                availability_basis="observed",
                data_generation=0,
                policy_fingerprint=fp,
            ),
            QualityLogRecord(
                trade_date=date(2026, 7, 6),
                layer="layer1",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=ts,
                available_at=ts,
                availability_basis="observed",
                data_generation=big_gen,
                policy_fingerprint=fp,
            ),
        ]
        store.append_quality_log(recs)

        df = store.read_quality_log()
        assert tuple(df.columns) == QUALITY_LOG_COLUMNS
        assert str(df["data_generation"].dtype) == "Int64"
        assert pd.isna(df.loc[df["trade_date"] == date(2026, 7, 4), "data_generation"].iloc[0])
        assert int(df.loc[df["trade_date"] == date(2026, 7, 5), "data_generation"].iloc[0]) == 0
        assert (
            int(df.loc[df["trade_date"] == date(2026, 7, 6), "data_generation"].iloc[0])
            == big_gen
        )
        assert df["evidence_seq"].tolist() == [1, 2, 3]

        # Model read drops evidence_seq and preserves None, 0, and exact 2^53+1
        models = store.read_quality_log_records()
        assert [m.data_generation for m in models] == [None, 0, big_gen]
        assert not hasattr(models[0], "evidence_seq")

        # DuckDB view returns identical 13 columns and lossless 2^53+1
        duck_df = store.query("SELECT * FROM quality_log ORDER BY trade_date")
        assert tuple(duck_df.columns) == QUALITY_LOG_COLUMNS
        assert int(duck_df["data_generation"].iloc[2]) == big_gen
        assert int(duck_df["evidence_seq"].iloc[2]) == 3

    def test_same_checked_at_tie_breaks_by_evidence_seq_and_respects_blocked_and_recheck(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        same_ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        fp = policy_fingerprint("market")

        # 1. Earlier pass, then same-timestamp blocked -> blocked MUST win (not masked by pass)
        store.append_quality_log(
            QualityLogRecord(
                trade_date=date(2026, 7, 6),
                layer="layer1",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=same_ts,
                available_at=same_ts,
                availability_basis="observed",
                data_generation=1,
                policy_fingerprint=fp,
            )
        )
        store.append_quality_log(
            QualityLogRecord(
                trade_date=date(2026, 7, 6),
                layer="layer1",
                status="blocked",
                blocker_count=2,
                warning_count=0,
                checked_at=same_ts,
                available_at=same_ts,
                availability_basis="observed",
                data_generation=1,
                policy_fingerprint=fp,
            )
        )
        latest = store.read_quality_log_records(
            trade_date=date(2026, 7, 6), layer="layer1", latest_only=True
        )
        assert len(latest) == 1
        assert latest[0].status == "blocked"
        assert latest[0].blocker_count == 2

        # 2. Newer recheck pass at same timestamp -> higher evidence_seq wins
        store.append_quality_log(
            QualityLogRecord(
                trade_date=date(2026, 7, 6),
                layer="layer1",
                status="pass",
                blocker_count=0,
                warning_count=1,
                checked_at=same_ts,
                available_at=same_ts,
                availability_basis="observed",
                data_generation=2,
                policy_fingerprint=fp,
            )
        )
        latest_after = store.read_quality_log(
            trade_date=date(2026, 7, 6), layer="layer1", latest_only=True
        )
        assert len(latest_after) == 1
        assert latest_after["status"].iloc[0] == "pass"
        assert int(latest_after["data_generation"].iloc[0]) == 2
        assert int(latest_after["evidence_seq"].iloc[0]) == 3

    def test_append_ignores_caller_supplied_evidence_seq_in_dataframe(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        df = pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "layer": "layer1",
                    "scope": "market",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "observed",
                    "report_uri": None,
                    "data_generation": None,
                    "policy_fingerprint": None,
                    "evidence_seq": 99999,
                },
                {
                    "trade_date": date(2026, 7, 7),
                    "layer": "layer1",
                    "scope": "market",
                    "status": "warning",
                    "blocker_count": 0,
                    "warning_count": 1,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "observed",
                    "report_uri": None,
                    "data_generation": None,
                    "policy_fingerprint": None,
                    "evidence_seq": -5,
                },
            ]
        )
        store.append_quality_log(df)
        out = store.read_quality_log()
        assert out["evidence_seq"].tolist() == [1, 2]


class TestLegacyUpgradeAndWhitespaceScope:
    def test_legacy_file_synthesizes_physical_row_seq_and_persists_on_first_append(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        _write_raw_quality_log(store, _make_legacy_quality_table())

        # Physical row 0 is 2026-07-06 (seq=1), physical row 1 is 2026-07-05 (seq=2)
        df = store.read_quality_log()
        assert tuple(df.columns) == QUALITY_LOG_COLUMNS
        by_date = {row["trade_date"]: int(row["evidence_seq"]) for _, row in df.iterrows()}
        assert by_date == {date(2026, 7, 6): 1, date(2026, 7, 5): 2}

        duck_df = store.query("SELECT trade_date, scope, evidence_seq FROM quality_log")
        duck_by_date = {
            pd.Timestamp(row["trade_date"]).date(): (row["scope"], int(row["evidence_seq"]))
            for _, row in duck_df.iterrows()
        }
        assert duck_by_date == {
            date(2026, 7, 6): ("market", 1),
            date(2026, 7, 5): ("market", 2),
        }

        # First append persists synthesized seqs 1, 2 and assigns new row seq=3
        ts3 = datetime(2026, 7, 4, 15, 30, tzinfo=UTC)
        store.append_quality_log(
            QualityLogRecord(
                trade_date=date(2026, 7, 4),
                layer="layer1",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=ts3,
                available_at=ts3,
                availability_basis="observed",
            )
        )
        persisted = pq.read_table(store.canonical_path("quality_log"))
        assert "evidence_seq" in persisted.column_names
        after = store.read_quality_log()
        after_map = {row["trade_date"]: int(row["evidence_seq"]) for _, row in after.iterrows()}
        assert after_map == {
            date(2026, 7, 4): 3,
            date(2026, 7, 5): 2,
            date(2026, 7, 6): 1,
        }

    def test_whitespace_only_scope_normalizes_to_market_in_python_and_duckdb(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        tbl = _make_full_row_table(
            scope_array=pa.array(["\t\r\n ", " \nfinancial_pit\t"], type=pa.string()),
            evidence_seq_array=pa.array([1, 2], type=pa.int64()),
            rows=2,
        )
        _write_raw_quality_log(store, tbl)

        df_all = store.read_quality_log(scope=None)
        assert df_all["scope"].tolist() == ["market", "financial_pit"]

        duck_all = store.query("SELECT scope FROM quality_log ORDER BY evidence_seq")
        assert duck_all["scope"].tolist() == ["market", "financial_pit"]


class TestCorruptEvidenceSeqAndInvalidWriteParams:
    @pytest.mark.parametrize(
        "bad_seq",
        [
            pa.array([1, None], type=pa.int64()),  # NULL
            pa.array([2, 2], type=pa.int64()),  # duplicate
            pa.array([1.0, 2.0], type=pa.float64()),  # float
            pa.array([True, False], type=pa.bool_()),  # bool
            pa.array(["1", "2"], type=pa.string()),  # string
            pa.array([0, 1], type=pa.int64()),  # zero
            pa.array([-1, 1], type=pa.int64()),  # negative
            pa.array([1, INT64_MAX + 1], type=pa.uint64()),  # int64 overflow
        ],
    )
    def test_corrupt_evidence_seq_blocks_read_view_and_append_without_modifying_file(
        self,
        tmp_path: Path,
        bad_seq: pa.Array,
    ) -> None:
        store = DataStore(tmp_path)
        path = _write_raw_quality_log(store, _make_full_row_table(evidence_seq_array=bad_seq))
        orig_bytes = path.read_bytes()

        for fn in (
            lambda: store.read_canonical("quality_log"),
            lambda: store.read_quality_log(scope="financial_pit"),  # full-file check before filter!
            lambda: store.read_quality_log_records(),
            lambda: store.refresh_views(["quality_log"]),
            lambda: store.query("SELECT * FROM quality_log"),
        ):
            with pytest.raises(QuantError) as exc_info:
                fn()
            assert exc_info.value.code == DATA_QUALITY_BLOCKER

        ts = datetime(2026, 7, 7, 15, 30, tzinfo=UTC)
        with pytest.raises(QuantError) as exc_info:
            store.append_quality_log(
                QualityLogRecord(
                    trade_date=date(2026, 7, 7),
                    layer="layer1",
                    status="pass",
                    blocker_count=0,
                    warning_count=0,
                    checked_at=ts,
                    available_at=ts,
                    availability_basis="observed",
                )
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert path.read_bytes() == orig_bytes

    def test_evidence_seq_max_plus_one_exhaustion_blocks_append_and_preserves_file(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        path = _write_raw_quality_log(
            store,
            _make_full_row_table(
                evidence_seq_array=pa.array([1, INT64_MAX], type=pa.int64()),
                rows=2,
            ),
        )
        orig_bytes = path.read_bytes()
        # Reading existing INT64_MAX is valid
        assert store.read_quality_log()["evidence_seq"].tolist() == [1, INT64_MAX]

        # Appending any row overflows INT64_MAX -> DATA_QUALITY_BLOCKER, file untouched
        ts = datetime(2026, 7, 7, 15, 30, tzinfo=UTC)
        with pytest.raises(QuantError) as exc_info:
            store.append_quality_log(
                QualityLogRecord(
                    trade_date=date(2026, 7, 7),
                    layer="layer1",
                    status="pass",
                    blocker_count=0,
                    warning_count=0,
                    checked_at=ts,
                    available_at=ts,
                    availability_basis="observed",
                )
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert path.read_bytes() == orig_bytes

    @pytest.mark.parametrize(
        ("gen_arr", "fp_arr"),
        [
            (pa.array([-1, 0], type=pa.int64()), None),
            (pa.array([1.0, 2.0], type=pa.float64()), None),
            (pa.array([0, INT64_MAX + 1], type=pa.uint64()), None),
            (None, pa.array(["bad-fp", None], type=pa.string())),
            (None, pa.array(["financial-pit-layer1-v1", None], type=pa.string())),
        ],
    )
    def test_corrupt_persisted_generation_or_fingerprint_raises_blocker(
        self,
        tmp_path: Path,
        gen_arr: pa.Array | None,
        fp_arr: pa.Array | None,
    ) -> None:
        store = DataStore(tmp_path)
        _write_raw_quality_log(
            store,
            _make_full_row_table(
                data_generation_array=gen_arr,
                policy_fingerprint_array=fp_arr,
                evidence_seq_array=pa.array([1, 2], type=pa.int64()),
                rows=2,
            ),
        )
        with pytest.raises(QuantError) as exc_info:
            store.read_quality_log()
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

    @pytest.mark.parametrize(
        "bad_col_override",
        [
            {"data_generation": -1},
            {"data_generation": True},
            {"data_generation": 1.5},
            {"data_generation": INT64_MAX + 1},
            {"policy_fingerprint": "not-a-fingerprint"},
            {"policy_fingerprint": "financial-pit-layer1-v1"},  # market scope mismatch
            {"scope": "bogus_scope"},
        ],
    )
    def test_append_rejects_bad_non_seq_write_args_with_cfg_invalid(
        self,
        tmp_path: Path,
        bad_col_override: dict[str, object],
    ) -> None:
        store = DataStore(tmp_path)
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        row: dict[str, object] = {
            "trade_date": date(2026, 7, 6),
            "layer": "layer1",
            "scope": "market",
            "status": "pass",
            "blocker_count": 0,
            "warning_count": 0,
            "checked_at": ts,
            "available_at": ts,
            "availability_basis": "observed",
            "report_uri": None,
            "data_generation": None,
            "policy_fingerprint": None,
        }
        row.update(bad_col_override)
        with pytest.raises(QuantError) as exc_info:
            store.append_quality_log(pd.DataFrame([row]))
        assert exc_info.value.code == CFG_INVALID
        assert not store.canonical_path("quality_log").exists()


class TestAdjustPitLabelsWithLegacyQualityLog:
    def test_compute_holding_period_labels_reads_legacy_quality_log_without_new_columns(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        d1, d2, d3 = date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 8)
        cal = TradingCalendar([d1, d2, d3])

        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [
                    {"exchange": "XSHG", "trade_date": d, "is_open": True}
                    for d in (d1, d2, d3)
                ]
            ),
        )
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600000",
                        "symbol": "600000",
                        "exchange": "XSHG",
                        "name": "Pufa",
                        "list_status": "L",
                        "list_date": date(2000, 1, 1),
                        "delist_date": None,
                        "board": "main",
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
                        "open": px,
                        "high": px,
                        "low": px,
                        "close": px,
                        "pre_close": 10.0,
                        "volume_shares": 1000.0,
                        "turnover_cny": px * 1000.0,
                        "source": "tushare",
                    }
                    for d, px in [(d1, 10.0), (d2, 10.0), (d3, 11.0)]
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
                        "adj_factor": 1.0,
                        "source": "tushare",
                    }
                    for d in (d1, d2, d3)
                ]
            ),
            source="tushare",
        )
        # Write a legacy 9-column quality_log (no scope, data_generation,
        # policy_fingerprint, evidence_seq). Give exit_date (d3) two rows at the
        # SAME checked_at: physical row 0 = blocked, physical row 1 = pass ->
        # synthesized evidence_seq (1 vs 2) must select pass!
        ts_entry = datetime(2026, 7, 7, 15, 30, tzinfo=UTC)
        ts_exit = datetime(2026, 7, 8, 15, 30, tzinfo=UTC)
        legacy_table = pa.table(
            {
                "trade_date": pa.array([d2, d3, d3], type=pa.date32()),
                "layer": pa.array(["layer1", "layer1", "layer1"], type=pa.string()),
                "status": pa.array(["pass", "blocked", "pass"], type=pa.string()),
                "blocker_count": pa.array([0, 1, 0], type=pa.int64()),
                "warning_count": pa.array([0, 0, 0], type=pa.int64()),
                "checked_at": pa.array(
                    [ts_entry, ts_exit, ts_exit],
                    type=pa.timestamp("us", tz="UTC"),
                ),
                "available_at": pa.array(
                    [ts_entry, ts_exit, ts_exit],
                    type=pa.timestamp("us", tz="UTC"),
                ),
                "availability_basis": pa.array(
                    ["observed", "observed", "observed"],
                    type=pa.string(),
                ),
                "report_uri": pa.array([None, None, None], type=pa.string()),
            }
        )
        _write_raw_quality_log(store, legacy_table)

        labels = compute_holding_period_labels(
            store,
            d1,
            holding_sessions=1,
            calendar=cal,
            instrument_ids=["XSHG:600000"],
        )
        assert len(labels) == 1
        assert labels["status"].iloc[0] == "ok"
        assert labels["gross_return"].iloc[0] == pytest.approx(0.10)
        assert labels["availability_basis"].iloc[0] == "observed"


class TestRound1ReviewQualityLogRegressions:
    def test_evidence_seq_exhaustion_does_not_create_missing_registry_or_mutate_log(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        gen_path = store.canonical_path("canonical_generations")
        assert not gen_path.exists()

        # Seed a legacy quality_log (NULL data_generation) whose evidence_seq is at INT64_MAX
        qlog_path = _write_raw_quality_log(
            store,
            _make_full_row_table(
                evidence_seq_array=pa.array([INT64_MAX], type=pa.int64()),
                data_generation_array=pa.array([None], type=pa.int64()),
                policy_fingerprint_array=pa.array([None], type=pa.string()),
                rows=1,
            ),
        )
        orig_qlog_bytes = qlog_path.read_bytes()

        with pytest.raises(QuantError) as exc_info:
            store.append_quality_log(
                QualityLogRecord(
                    trade_date=date(2026, 7, 7),
                    layer="layer1",
                    scope="market",
                    status="pass",
                    blocker_count=0,
                    warning_count=0,
                    checked_at=datetime(2026, 7, 7, 15, 30, tzinfo=UTC),
                    available_at=datetime(2026, 7, 7, 15, 30, tzinfo=UTC),
                    availability_basis="observed",
                    data_generation=0,
                    policy_fingerprint=policy_fingerprint("market"),
                )
            )

        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert not gen_path.exists()
        assert qlog_path.read_bytes() == orig_qlog_bytes

    def test_append_quality_log_external_df_missing_new_columns(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        external_df = pd.DataFrame(
            [
                {
                    "trade_date": date(2026, 7, 6),
                    "layer": "layer1",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "observed",
                    "report_uri": None,
                }
            ]
        )
        store.append_quality_log(external_df)

        df = store.read_canonical("quality_log")
        assert list(df.columns) == list(QUALITY_LOG_COLUMNS)
        assert len(df) == 1
        assert df.iloc[0]["scope"] == "market"
        assert pd.isna(df.iloc[0]["data_generation"])
        assert df.iloc[0]["policy_fingerprint"] is None
        assert int(df.iloc[0]["evidence_seq"]) == 1

        records = store.read_quality_log_records(latest_only=True)
        assert len(records) == 1
        assert records[0].scope == "market"
        assert records[0].data_generation is None
        assert records[0].policy_fingerprint is None
        assert not hasattr(records[0], "evidence_seq")

