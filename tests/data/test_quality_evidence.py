"""Unit tests for the pure qw.data.quality_evidence module and QualityLogRecord extensions."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from qw.core.config import QualityThresholdsConfig, SourcesConfig
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import QualityLogRecord, QualityReport
from qw.data.quality_evidence import (
    QUALITY_LOG_COLUMNS,
    normalize_quality_scope,
    policy_fingerprint,
    quality_log_projection_sql,
    quality_scope_sql,
    validate_evidence_seq,
)

INT64_MAX = (1 << 63) - 1


def _expected_market_fingerprint(adj_ratio_rel_tol: float, coverage_drop_threshold: float) -> str:
    adj = 0.0 if adj_ratio_rel_tol == 0.0 else float(adj_ratio_rel_tol)
    cov = 0.0 if coverage_drop_threshold == 0.0 else float(coverage_drop_threshold)
    payload = {
        "adj_ratio_rel_tol": adj.hex(),
        "coverage_drop_threshold": cov.hex(),
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return f"market-layer1-v1:{hashlib.sha256(raw.encode('utf-8')).hexdigest()}"


class TestPolicyFingerprint:
    def test_market_default_matches_independent_canonical_json_sha256(self) -> None:
        defaults = QualityThresholdsConfig()
        expected = _expected_market_fingerprint(
            defaults.adj_ratio_rel_tol,
            defaults.coverage_drop_threshold,
        )
        assert policy_fingerprint("market") == expected
        assert policy_fingerprint("market", SourcesConfig(datasets={})) == expected

    def test_market_changes_only_on_layer1_thresholds_not_advisory_or_other_fields(self) -> None:
        base_cfg = SourcesConfig(datasets={})
        base_fp = policy_fingerprint("market", base_cfg)

        # Changing Layer 2/3 or unrelated config must NOT change market Layer 1 fingerprint
        advisory_cfg = SourcesConfig(
            datasets={},
            quality=QualityThresholdsConfig(
                adj_ratio_rel_tol=base_cfg.quality.adj_ratio_rel_tol,
                coverage_drop_threshold=base_cfg.quality.coverage_drop_threshold,
                spot_close_abs_tol_cny=0.123,
                spot_turnover_rel_tol=0.09,
                spot_turnover_abs_tol_cny=999999.0,
            ),
        )
        assert policy_fingerprint("market", advisory_cfg) == base_fp

        # Changing either Layer 1 threshold MUST change the fingerprint
        adj_cfg = SourcesConfig(
            datasets={},
            quality=QualityThresholdsConfig(adj_ratio_rel_tol=0.025),
        )
        cov_cfg = SourcesConfig(
            datasets={},
            quality=QualityThresholdsConfig(coverage_drop_threshold=0.12),
        )
        assert policy_fingerprint("market", adj_cfg) != base_fp
        assert policy_fingerprint("market", cov_cfg) != base_fp
        assert policy_fingerprint("market", adj_cfg) == _expected_market_fingerprint(
            0.025, base_cfg.quality.coverage_drop_threshold
        )

    def test_market_negative_zero_normalizes_to_positive_zero(self) -> None:
        pos_zero = SourcesConfig.model_construct(
            quality=QualityThresholdsConfig.model_construct(
                adj_ratio_rel_tol=0.0,
                coverage_drop_threshold=0.0,
            )
        )
        neg_zero = SourcesConfig.model_construct(
            quality=QualityThresholdsConfig.model_construct(
                adj_ratio_rel_tol=-0.0,
                coverage_drop_threshold=-0.0,
            )
        )
        assert policy_fingerprint("market", neg_zero) == policy_fingerprint("market", pos_zero)
        assert policy_fingerprint("market", neg_zero) == _expected_market_fingerprint(0.0, 0.0)

    @pytest.mark.parametrize("bad_val", [float("nan"), float("inf"), float("-inf")])
    def test_market_rejects_non_finite_thresholds(self, bad_val: float) -> None:
        bad_cfg = SourcesConfig.model_construct(
            quality=QualityThresholdsConfig.model_construct(
                adj_ratio_rel_tol=bad_val,
                coverage_drop_threshold=0.05,
            )
        )
        with pytest.raises(QuantError) as exc_info:
            policy_fingerprint("market", bad_cfg)
        assert exc_info.value.code == CFG_INVALID

    def test_financial_pit_constant_ignores_sources_config(self) -> None:
        cfg = SourcesConfig(datasets={}, quality=QualityThresholdsConfig(adj_ratio_rel_tol=0.5))
        assert policy_fingerprint("financial_pit") == "financial-pit-layer1-v1"
        assert policy_fingerprint("financial_pit", cfg) == "financial-pit-layer1-v1"

    def test_unknown_scope_raises_cfg_invalid(self) -> None:
        with pytest.raises(QuantError) as exc_info:
            policy_fingerprint("unknown")  # type: ignore[arg-type]
        assert exc_info.value.code == CFG_INVALID


class TestNormalizeQualityScopeAndSql:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (None, "market"),
            ("", "market"),
            ("   ", "market"),
            ("\t\r\n ", "market"),
            ("\u00a0\u3000\u2003", "market"),
            ("market", "market"),
            ("  market\t\n", "market"),
            ("\t\r\nfinancial_pit\n\r\t ", "financial_pit"),
            ("  custom_scope  ", "custom_scope"),
            ("UNKNOWN", "UNKNOWN"),
        ],
    )
    def test_python_and_duckdb_scope_normalization_match(
        self,
        raw: str | None,
        expected: str,
    ) -> None:
        assert normalize_quality_scope(raw) == expected

        con = duckdb.connect(":memory:")
        try:
            expr = quality_scope_sql("col")
            got = con.execute(
                f"SELECT {expr} FROM (VALUES (?)) AS t(col)",
                [raw],
            ).fetchone()
            assert got is not None and got[0] == expected
        finally:
            con.close()

    def test_all_python_isspace_chars_match_duckdb_trim(self) -> None:
        ws_chars = [chr(cp) for cp in range(0x110000) if chr(cp).isspace()]
        assert len(ws_chars) >= 25
        con = duckdb.connect(":memory:")
        try:
            expr = quality_scope_sql("col")
            for ch in ws_chars:
                val = f"{ch}financial_pit{ch}"
                assert normalize_quality_scope(val) == "financial_pit"
                got_val = con.execute(
                    f"SELECT {expr} FROM (VALUES (?)) AS t(col)", [val]
                ).fetchone()
                assert got_val is not None and got_val[0] == "financial_pit"

                blank = f"{ch}{ch}"
                assert normalize_quality_scope(blank) == "market"
                got_blank = con.execute(
                    f"SELECT {expr} FROM (VALUES (?)) AS t(col)", [blank]
                ).fetchone()
                assert got_blank is not None and got_blank[0] == "market"
        finally:
            con.close()

    def test_quality_scope_sql_none_returns_market(self) -> None:
        con = duckdb.connect(":memory:")
        try:
            got = con.execute(f"SELECT {quality_scope_sql(None)}").fetchone()
            assert got is not None and got[0] == "market"
        finally:
            con.close()


class TestQualityLogProjectionSql:
    def test_projects_legacy_parquet_without_scope_gen_fp_seq(self, tmp_path: Path) -> None:
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        legacy = pa.table(
            {
                "trade_date": pa.array([date(2026, 7, 5), date(2026, 7, 6)], type=pa.date32()),
                "layer": pa.array(["layer1", "layer1"], type=pa.string()),
                "status": pa.array(["pass", "warning"], type=pa.string()),
                "blocker_count": pa.array([0, 0], type=pa.int64()),
                "warning_count": pa.array([0, 2], type=pa.int64()),
                "checked_at": pa.array([ts, ts], type=pa.timestamp("us", tz="UTC")),
                "available_at": pa.array([ts, ts], type=pa.timestamp("us", tz="UTC")),
                "availability_basis": pa.array(["observed", "observed"], type=pa.string()),
                "report_uri": pa.array([None, "a.csv"], type=pa.string()),
            }
        )
        path = tmp_path / "legacy.parquet"
        pq.write_table(legacy, path)

        sql = quality_log_projection_sql(
            f"read_parquet('{path.as_posix()}', file_row_number=true)",
            legacy.column_names,
            row_number_sql="file_row_number",
        )
        con = duckdb.connect(":memory:")
        try:
            rel = con.sql(sql)
            assert tuple(rel.columns) == QUALITY_LOG_COLUMNS
            rows = rel.fetchall()
            assert len(rows) == 2
            # scope defaults to market, data_generation/policy_fingerprint NULL, seq = 1, 2
            assert rows[0][2] == "market"
            assert rows[0][10] is None
            assert rows[0][11] is None
            assert rows[0][12] == 1
            assert rows[1][12] == 2
        finally:
            con.close()

    def test_preserves_existing_evidence_seq_and_normalizes_whitespace_scope(
        self, tmp_path: Path
    ) -> None:
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        big_gen = (1 << 53) + 1
        table = pa.table(
            {
                "trade_date": pa.array([date(2026, 7, 6)], type=pa.date32()),
                "layer": pa.array(["layer1"], type=pa.string()),
                "scope": pa.array(["\t \r\n"], type=pa.string()),
                "status": pa.array(["pass"], type=pa.string()),
                "blocker_count": pa.array([0], type=pa.int64()),
                "warning_count": pa.array([0], type=pa.int64()),
                "checked_at": pa.array([ts], type=pa.timestamp("us", tz="UTC")),
                "available_at": pa.array([ts], type=pa.timestamp("us", tz="UTC")),
                "availability_basis": pa.array(["observed"], type=pa.string()),
                "report_uri": pa.array([None], type=pa.string()),
                "data_generation": pa.array([big_gen], type=pa.int64()),
                "policy_fingerprint": pa.array([policy_fingerprint("market")], type=pa.string()),
                "evidence_seq": pa.array([42], type=pa.int64()),
            }
        )
        path = tmp_path / "modern.parquet"
        pq.write_table(table, path)

        sql = quality_log_projection_sql(
            f"read_parquet('{path.as_posix()}', file_row_number=true)",
            table.column_names,
            row_number_sql="file_row_number",
        )
        con = duckdb.connect(":memory:")
        try:
            row = con.execute(sql).fetchone()
            assert row is not None
            assert row[2] == "market"
            assert row[10] == big_gen
            assert row[12] == 42
        finally:
            con.close()


class TestValidateEvidenceSeq:
    def test_accepts_missing_column_and_valid_integer_widths(self) -> None:
        validate_evidence_seq(pa.table({"layer": ["layer1"]}))
        validate_evidence_seq(pa.table({"evidence_seq": pa.array([], type=pa.int64())}))
        validate_evidence_seq(pa.table({"evidence_seq": pa.array([1, 2], type=pa.int8())}))
        validate_evidence_seq(
            pa.table(
                {
                    "evidence_seq": pa.array(
                        [1, (1 << 53) + 1, INT64_MAX],
                        type=pa.uint64(),
                    )
                }
            )
        )

    @pytest.mark.parametrize(
        "bad_col",
        [
            pa.array([1, None], type=pa.int64()),  # NULL
            pa.array([2, 2], type=pa.int64()),  # duplicate
            pa.array([1.0, 2.0], type=pa.float64()),  # float
            pa.array([True], type=pa.bool_()),  # bool
            pa.array(["1", "2"], type=pa.string()),  # string
            pa.array([None], type=pa.null()),  # all-null type
            pa.array([0, 1], type=pa.int64()),  # zero (non-positive)
            pa.array([-1, 1], type=pa.int64()),  # negative
            pa.array([1, INT64_MAX + 1], type=pa.uint64()),  # exceeds int64
        ],
    )
    def test_rejects_corrupt_evidence_seq_with_blocker(self, bad_col: pa.Array) -> None:
        with pytest.raises(QuantError) as exc_info:
            validate_evidence_seq(pa.table({"evidence_seq": bad_col}))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER


class TestQualityLogRecordAndReportModels:
    def _base_kwargs(self) -> dict[str, Any]:
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)
        return {
            "trade_date": date(2026, 7, 6),
            "layer": "layer1",
            "status": "pass",
            "blocker_count": 0,
            "warning_count": 0,
            "checked_at": ts,
            "available_at": ts,
            "availability_basis": "observed",
        }

    def test_quality_log_record_accepts_generation_and_fingerprint_without_evidence_seq(
        self,
    ) -> None:
        assert "evidence_seq" not in QualityLogRecord.model_fields
        big_gen = (1 << 53) + 1
        rec = QualityLogRecord(
            **self._base_kwargs(),
            data_generation=big_gen,
            policy_fingerprint=policy_fingerprint("market"),
        )
        assert rec.data_generation == big_gen
        assert rec.policy_fingerprint == policy_fingerprint("market")

        rec_zero = QualityLogRecord(
            **self._base_kwargs(),
            scope="financial_pit",
            data_generation=0,
            policy_fingerprint=policy_fingerprint("financial_pit"),
        )
        assert rec_zero.data_generation == 0
        assert rec_zero.policy_fingerprint == "financial-pit-layer1-v1"

    @pytest.mark.parametrize("bad_gen", [-1, True, False, 1.5, "1", INT64_MAX + 1])
    def test_quality_log_record_rejects_invalid_data_generation(self, bad_gen: Any) -> None:
        with pytest.raises(ValidationError):
            QualityLogRecord(**self._base_kwargs(), data_generation=bad_gen)

    @pytest.mark.parametrize(
        ("scope", "bad_fp"),
        [
            ("market", "financial-pit-layer1-v1"),
            ("market", "market-layer1-v0:" + "a" * 64),
            ("market", "market-layer1-v1:" + "A" * 64),
            ("market", "market-layer1-v1:short"),
            ("market", "market-layer1-v1:" + "a" * 64 + "\n"),
            ("financial_pit", policy_fingerprint("market")),
            ("financial_pit", "financial-pit-layer1-v0"),
            ("financial_pit", "financial-pit-layer1-v1\n"),
            ("financial_pit", ""),
        ],
    )
    def test_quality_log_record_rejects_malformed_or_cross_scope_fingerprint(
        self, scope: str, bad_fp: str
    ) -> None:
        with pytest.raises(ValidationError):
            QualityLogRecord(
                **self._base_kwargs(),
                scope=scope,  # type: ignore[arg-type]
                policy_fingerprint=bad_fp,
            )

    def test_quality_report_supports_optional_report_uri(self) -> None:
        rep = QualityReport(
            **self._base_kwargs(),
            checks=[],
            report_uri="artifacts/summary.csv",
        )
        assert rep.report_uri == "artifacts/summary.csv"
