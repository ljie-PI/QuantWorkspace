"""Contract tests for qw.core and frozen DataSource protocol (Phase 1 / T1.1)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import get_args

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from qw.__main__ import build_parser, main
from qw.core import errors
from qw.core.calendar import TradingCalendar
from qw.core.config import (
    DatasetRouteConfig,
    FinancialBatchMode,
    SourcesConfig,
    TushareSourceConfig,
    load_capabilities_manifest,
    load_runtime_paths,
    load_sources_config,
    load_yaml_config,
)
from qw.core.models import (
    BarRecord,
    CapabilitiesManifest,
    DividendEvent,
    EndpointCapability,
    FinancialMetricKind,
    ProviderCapabilities,
    QualityCheckItem,
    QualityLogRecord,
    QualityReport,
    QualityScope,
    RunMeta,
    derive_board,
    normalize_instrument_id,
    to_qlib_symbol,
)
from qw.core.run_log import RunLogger, get_peak_rss_mb, write_run_meta
from qw.data.sources import FinancialPitDataSource as ExportedFinancialPitDataSource
from qw.data.sources.base import DataSource, FinancialPitDataSource


def test_quant_error_carries_code_message_and_details() -> None:
    err = errors.QuantError(
        code=errors.CFG_INVALID,
        message="invalid config field",
        details={"field": "datasets.daily.primary"},
    )
    assert isinstance(err, Exception)
    assert err.code == "CFG_INVALID"
    assert err.message == "invalid config field"
    assert err.details == {"field": "datasets.daily.primary"}
    assert "CFG_INVALID" in str(err)
    assert "invalid config field" in str(err)


def test_quant_error_defaults_details_to_empty_dict() -> None:
    err = errors.QuantError(code=errors.SOURCE_UNSUPPORTED, message="not supported")
    assert err.details == {}
    # Mutating one instance must not leak to another
    err.details["x"] = 1
    err2 = errors.QuantError(code=errors.SOURCE_UNSUPPORTED, message="not supported")
    assert err2.details == {}


def test_all_frozen_error_codes_from_plan_exist() -> None:
    expected_codes = {
        "CFG_INVALID",
        "SOURCE_UNSUPPORTED",
        "SOURCE_AUTH_FAILED",
        "SOURCE_RATE_LIMITED",
        "SOURCE_DATA_NOT_READY",
        "DATA_ADJ_SOURCE_MIXED",
        "DATA_QUALITY_BLOCKER",
        "DATA_SPOT_MISMATCH",
        "SIGNAL_CONTRACT_INVALID",
        "PIT_LABEL_NOT_MATURED",
        "OPT_UNCALIBRATED_SCORE",
        "OPT_INFEASIBLE",
        "RULE_NOT_FOUND",
        "RULE_AMBIGUOUS",
        "RULE_SELLABLE_INSUFFICIENT",
        "RULE_LOT_INVALID",
        "RULE_CASH_INSUFFICIENT",
        "REJECT_SUSPENDED",
        "REJECT_LIMIT_UP_OPEN",
        "REJECT_LIMIT_DOWN_OPEN",
        "LEDGER_ACCOUNTING_MISMATCH",
        "LIVE_KILL_SWITCH_ACTIVE",
        "LIVE_PRETRADE_BLOCKED",
        "LIVE_PACKAGE_DUPLICATE",
        "LIVE_PACKAGE_EXPIRED",
        "LIVE_PACKAGE_TAMPERED",
        "LIVE_RECONCILE_MISMATCH",
        "LIVE_PACKAGE_UNKNOWN",
    }
    assert errors.FROZEN_ERROR_CODES == expected_codes
    assert set(get_args(errors.ErrorCode)) == expected_codes
    for code in expected_codes:
        assert getattr(errors, code) == code


def test_quant_error_can_be_raised_and_caught() -> None:
    with pytest.raises(errors.QuantError) as exc_info:
        raise errors.QuantError(errors.DATA_ADJ_SOURCE_MIXED, "mixed adj source")
    assert exc_info.value.code == "DATA_ADJ_SOURCE_MIXED"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("XSHG:600000", "XSHG:600000"),
        ("XSHG:000300", "XSHG:000300"),
        ("xshg:600000", "XSHG:600000"),
        ("600000.SH", "XSHG:600000"),
        ("600000.sh", "XSHG:600000"),
        ("SH600000", "XSHG:600000"),
        ("sh600000", "XSHG:600000"),
        ("000001.SZ", "XSHE:000001"),
        ("SZ000001", "XSHE:000001"),
        ("sz000001", "XSHE:000001"),
        ("XSHE:000001", "XSHE:000001"),
        ("430047.BJ", "XBSE:430047"),
        ("BJ430047", "XBSE:430047"),
        ("bj430047", "XBSE:430047"),
        ("  689009.SH  ", "XSHG:689009"),
    ],
)
def test_normalize_instrument_id_valid_inputs(raw: str, expected: str) -> None:
    assert normalize_instrument_id(raw) == expected


@pytest.mark.parametrize(
    "invalid",
    ["", "600000", "XSHG:60000", "XSHG:6000001", "XHKG:00700", "XX600000", "60000A.SH"],
)
def test_normalize_instrument_id_rejects_invalid_inputs(invalid: str) -> None:
    with pytest.raises(ValueError):
        normalize_instrument_id(invalid)


@pytest.mark.parametrize(
    ("instrument_id", "expected"),
    [
        ("XSHG:600000", ("SH600000", "sh600000")),
        ("600000.SH", ("SH600000", "sh600000")),
        ("XSHE:000001", ("SZ000001", "sz000001")),
        ("XBSE:430047", ("BJ430047", "bj430047")),
    ],
)
def test_to_qlib_symbol_returns_upper_and_lower_pair(
    instrument_id: str, expected: tuple[str, str]
) -> None:
    assert to_qlib_symbol(instrument_id) == expected


@pytest.mark.parametrize(
    ("exchange", "symbol", "tushare_market", "expected"),
    [
        ("XSHG", "600000", "主板", "main"),
        ("XSHG", "601398", None, "main"),
        ("XSHG", "603259", "", "main"),
        ("XSHG", "605001", "主板", "main"),
        ("XSHE", "000001", "主板", "main"),
        ("XSHE", "001979", None, "main"),
        ("XSHE", "002594", "中小板", "main"),
        ("XSHE", "003816", "主板", "main"),
        ("XSHE", "003999", None, "main"),
        ("XSHE", "004000", None, "main"),
        ("XSHE", "004999", None, "main"),
        ("XSHE", "300000", None, "chinext"),
        ("XSHE", "300750", "创业板", "chinext"),
        ("XSHE", "301001", None, "chinext"),
        ("XSHE", "302132", None, "chinext"),
        ("XSHE", "309799", None, "chinext"),
        ("XSHG", "688981", "科创板", "star"),
        ("XSHG", "689009", "CDR", "star"),
        ("XSHG", "689009", None, "star"),
        ("XBSE", "430047", "北交所", "bse"),
        ("XBSE", "830799", None, "bse"),
        ("XBSE", "870001", "北交所", "bse"),
        ("XBSE", "880001", None, "bse"),
        ("XBSE", "920001", "北交所", "bse"),
    ],
)
def test_derive_board_valid_and_cdr_non_conflict(
    exchange: str, symbol: str, tushare_market: str | None, expected: str
) -> None:
    assert derive_board(exchange, symbol, tushare_market=tushare_market) == expected


@pytest.mark.parametrize(
    ("exchange", "symbol", "tushare_market"),
    [
        ("XSHG", "600000", "科创板"),  # known tushare_market conflicts with prefix
        ("XSHE", "300750", "主板"),  # known tushare_market conflicts with prefix
        ("XSHG", "900901", None),  # B-share prefix rejected
        ("XSHE", "200002", None),  # B-share prefix rejected
        ("XSHE", "005000", None),
        ("XSHE", "299999", None),
        ("XSHE", "309800", "CDR"),
        ("XSHE", "309999", None),
        ("XSHG", "300001", None),  # wrong exchange for chinext prefix
        ("XSHE", "920001", None),
        ("XBSE", "600000", None),
        ("XHKG", "000700", None),  # unknown exchange
        ("XSHG", "60000", None),  # invalid symbol length
        ("XSHG", "\u00b2" * 6, None),  # unicode superscript digits rejected
        ("XBSE", "\u00b2" * 6, None),  # unicode superscript digits rejected even on XBSE
        ("XSHG", "\uff16\uff10\uff10\uff10\uff10\uff10", None),  # fullwidth digits rejected
    ],
)
def test_derive_board_raises_cfg_invalid_on_conflict_or_unknown(
    exchange: str, symbol: str, tushare_market: str | None
) -> None:
    with pytest.raises(errors.QuantError) as exc_info:
        derive_board(exchange, symbol, tushare_market=tushare_market)
    assert exc_info.value.code == errors.CFG_INVALID


def test_bar_record_normalizes_instrument_id_and_rejects_invalid() -> None:
    bar = BarRecord(
        trade_date=date(2026, 7, 6),
        instrument_id="600000.SH",
        open=10.0,
        high=10.5,
        low=9.8,
        close=10.2,
        pre_close=9.9,
        volume_shares=1_000_000,
        turnover_cny=10_150_000.0,
        source="tushare",
    )
    assert bar.instrument_id == "XSHG:600000"

    with pytest.raises(ValidationError):
        BarRecord(
            trade_date=date(2026, 7, 6),
            instrument_id="INVALID",
            open=10.0,
            high=10.5,
            low=9.8,
            close=10.2,
            volume_shares=100,
            turnover_cny=1000.0,
            source="tushare",
        )


def test_dividend_event_includes_end_date_and_div_listdate() -> None:
    ev = DividendEvent(
        instrument_id="sz000001",
        end_date=date(2025, 12, 31),
        ann_date=date(2026, 3, 20),
        record_date=date(2026, 6, 10),
        ex_date=date(2026, 6, 11),
        pay_date=date(2026, 6, 11),
        div_listdate=date(2026, 6, 12),
        cash_div_per_share=Decimal("0.50"),
        bonus_ratio=Decimal("0.3"),
        source="tushare",
    )
    assert ev.instrument_id == "XSHE:000001"
    assert ev.end_date == date(2025, 12, 31)
    assert ev.div_listdate == date(2026, 6, 12)
    assert ev.cash_div_per_share == Decimal("0.50")
    assert ev.bonus_ratio == Decimal("0.3")


def test_quality_models_and_capabilities_manifest_and_run_meta() -> None:
    tz_sh = timezone(timedelta(hours=8))
    checked = datetime(2026, 7, 6, 15, 20, 0, tzinfo=tz_sh)
    available = datetime(2026, 7, 6, 16, 30, 0, tzinfo=tz_sh)

    item = QualityCheckItem(
        check_id="l1_ohlc_order",
        layer="layer1",
        severity="pass",
        message="all bars valid",
        affected_count=0,
    )
    report = QualityReport(
        trade_date=date(2026, 7, 6),
        layer="layer1",
        status="pass",
        checked_at=checked,
        available_at=available,
        availability_basis="observed",
        checks=[item],
        blocker_count=0,
        warning_count=0,
    )
    assert report.availability_basis == "observed"

    log_rec = QualityLogRecord(
        trade_date=date(2026, 7, 6),
        layer="layer1",
        status="pass",
        blocker_count=0,
        warning_count=0,
        checked_at=checked,
        available_at=available,
        availability_basis="estimated",
        report_uri="runs/q/report.json",
    )
    assert log_rec.availability_basis == "estimated"

    # Naive datetimes must be rejected by AwareDatetime
    with pytest.raises(ValidationError):
        QualityLogRecord(
            trade_date=date(2026, 7, 6),
            layer="layer1",
            status="pass",
            blocker_count=0,
            warning_count=0,
            checked_at=datetime(2026, 7, 6, 15, 20, 0),
            available_at=available,
            availability_basis="observed",
        )

    manifest = CapabilitiesManifest(
        updated_at=checked,
        providers={
            "tushare": ProviderCapabilities(
                provider="tushare",
                sdk_version="1.4.0",
                datasets={"daily": EndpointCapability(status="verified", rate_limit_per_min=180)},
            )
        },
    )
    assert manifest.providers["tushare"].datasets["daily"].status == "verified"

    meta = RunMeta(
        run_id="run_001",
        command="qw data check",
        started_at=checked,
        finished_at=available,
        wall_time_ms=120,
        peak_rss_mb=42.5,
        status="success",
        params={"date": "2026-07-06"},
        artifacts=["runs/run_001/run_meta.json"],
    )
    assert meta.status == "success"


def test_load_repo_sources_yaml_and_fallback_vs_missing_policy() -> None:
    cfg = load_sources_config(Path("config/sources.yaml"))
    assert isinstance(cfg, SourcesConfig)
    assert cfg.datasets["daily"].primary == "tushare"
    assert cfg.datasets["daily"].fallback == ["akshare"]
    assert cfg.datasets["daily"].daily_verify == ["akshare"]
    assert cfg.datasets["adj_factor"].forbid_cross_source_mix is True
    assert cfg.datasets["adj_factor"].fallback == []
    assert cfg.datasets["stk_limit"].fallback == []
    assert cfg.datasets["stk_limit"].missing_policy == "derive_in_backtest"
    assert cfg.datasets["suspend"].fallback == []
    assert cfg.datasets["suspend"].missing_policy == "infer_missing_bar"
    assert cfg.tushare.max_calls_per_min == 180
    assert cfg.tushare.rate_limit_backoff_secs == (5.0, 20.0, 40.0)
    assert cfg.quality.spot_close_abs_tol_cny == 0.01
    assert not hasattr(cfg, "qmt_export")


@pytest.mark.parametrize(
    ("tushare_yaml", "expected"),
    [
        ("tushare: {retry_times: 2}", (5.0, 20.0, 40.0)),
        ("tushare: {rate_limit_backoff_secs: [0, 3.5]}", (0.0, 3.5)),
        ("tushare: {rate_limit_backoff_secs: []}", None),
        ("tushare: {rate_limit_backoff_secs: [1, -0.5]}", None),
        ("tushare: {rate_limit_backoff_secs: [.nan]}", None),
        ("tushare: {rate_limit_backoff_secs: [.inf]}", None),
    ],
)
def test_tushare_rate_limit_backoff_yaml(
    tmp_path: Path, tushare_yaml: str, expected: tuple[float, ...] | None
) -> None:
    config_path = tmp_path / "sources.yaml"
    config_path.write_text(f"datasets: {{}}\n{tushare_yaml}\n", encoding="utf-8")
    if expected is None:
        with pytest.raises(errors.QuantError) as exc_info:
            load_sources_config(config_path)
        assert exc_info.value.code == errors.CFG_INVALID
        assert "rate_limit_backoff_secs" in str(exc_info.value.details)
    else:
        assert load_sources_config(config_path).tushare.rate_limit_backoff_secs == expected


def test_load_repo_capabilities_yaml_template() -> None:
    manifest = load_capabilities_manifest(Path("config/capabilities.yaml"))
    assert manifest.updated_at is None
    assert set(manifest.providers.keys()) == {"tushare", "akshare"}
    assert manifest.providers["tushare"].provider == "tushare"
    assert manifest.providers["tushare"].datasets["daily"].status == "untested"
    assert manifest.providers["akshare"].datasets["industry_map"].status == "untested"
    assert "qmt_export" not in manifest.providers


def test_legacy_top_level_qmt_export_block_is_ignored_with_migration_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    legacy_yaml = tmp_path / "legacy_sources.yaml"
    legacy_yaml.write_text(
        "datasets:\n"
        "  daily: {primary: tushare, fallback: [akshare]}\n"
        "qmt_export:\n"
        "  export_dir_env: QUANT_QMT_EXPORT_DIR\n"
        "  volume_unit: lot\n"
        "quality:\n"
        "  spot_close_abs_tol_cny: 0.01\n",
        encoding="utf-8",
    )
    with caplog.at_level("WARNING", logger="qw.core.config"):
        cfg = load_sources_config(legacy_yaml)
    assert cfg.datasets["daily"].primary == "tushare"
    assert cfg.datasets["daily"].fallback == ["akshare"]
    assert not hasattr(cfg, "qmt_export")
    assert "qmt_export" in caplog.text
    assert "removed" in caplog.text.lower()
    assert "Tushare + AKShare" in caplog.text


@pytest.mark.parametrize(
    "field_snippet,field_name",
    [
        ("daily: {primary: qmt_export, fallback: []}", "primary"),
        ("daily: {primary: tushare, fallback: [qmt_export]}", "fallback"),
        ("daily: {primary: tushare, daily_verify: [qmt_export]}", "daily_verify"),
    ],
)
def test_legacy_qmt_export_route_fails_config_load_with_migration_error(
    tmp_path: Path, field_snippet: str, field_name: str
) -> None:
    bad_yaml = tmp_path / "legacy_route.yaml"
    bad_yaml.write_text(f"datasets:\n  {field_snippet}\n", encoding="utf-8")
    with pytest.raises(errors.QuantError) as exc_info:
        load_sources_config(bad_yaml)
    assert exc_info.value.code == errors.CFG_INVALID
    assert "daily" in exc_info.value.message or "daily" in str(exc_info.value.details)
    assert field_name in str(exc_info.value.details)
    assert "qmt_export" in str(exc_info.value.details)
    assert "tushare" in str(exc_info.value.details)
    assert "akshare" in str(exc_info.value.details)


def test_clean_current_sources_config_has_no_qmt_ingestion_surface() -> None:
    cfg = load_sources_config(Path("config/sources.yaml"))
    assert set(cfg.datasets) == {
        "trade_cal",
        "stock_basic",
        "namechange",
        "daily",
        "adj_factor",
        "daily_basic",
        "stk_limit",
        "suspend",
        "dividend",
        "index_daily",
        "industry_map",
        "financial_pit",
    }
    for route in cfg.datasets.values():
        assert "qmt_export" not in [route.primary, *route.fallback, *route.daily_verify]


def test_config_rejects_missing_policy_in_fallback_and_missing_files(tmp_path: Path) -> None:
    with pytest.raises(errors.QuantError) as exc_info:
        load_sources_config(tmp_path / "does_not_exist.yaml")
    assert exc_info.value.code == errors.CFG_INVALID

    bad_yaml = tmp_path / "bad_sources.yaml"
    bad_yaml.write_text(
        "datasets:\n"
        "  stk_limit: {primary: tushare, fallback: [derive_in_backtest]}\n",
        encoding="utf-8",
    )
    with pytest.raises(errors.QuantError) as exc_info2:
        load_yaml_config(bad_yaml, SourcesConfig)
    assert exc_info2.value.code == errors.CFG_INVALID

    malformed = tmp_path / "malformed.yaml"
    malformed.write_text(":\n  - [unclosed\n", encoding="utf-8")
    with pytest.raises(errors.QuantError) as exc_info3:
        load_yaml_config(malformed, SourcesConfig)
    assert exc_info3.value.code == errors.CFG_INVALID

    unknown_top_key = tmp_path / "unknown_top.yaml"
    unknown_top_key.write_text(
        "datasets:\n"
        "  daily: {primary: tushare, fallback: []}\n"
        "unknown_section: {foo: bar}\n",
        encoding="utf-8",
    )
    with pytest.raises(errors.QuantError) as exc_info4:
        load_yaml_config(unknown_top_key, SourcesConfig)
    assert exc_info4.value.code == errors.CFG_INVALID

    unknown_dataset_key = tmp_path / "unknown_dataset_key.yaml"
    unknown_dataset_key.write_text(
        "datasets:\n"
        "  daily: {primary: tushare, falback: [akshare]}\n",
        encoding="utf-8",
    )
    with pytest.raises(errors.QuantError) as exc_info5:
        load_yaml_config(unknown_dataset_key, SourcesConfig)
    assert exc_info5.value.code == errors.CFG_INVALID


def test_runtime_paths_support_env_overrides(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv("QUANT_DATA_DIR", raising=False)
    monkeypatch.delenv("QUANT_RUNS_DIR", raising=False)
    monkeypatch.delenv("QUANT_QMT_EXPORT_DIR", raising=False)
    with caplog.at_level("WARNING", logger="qw.core.config"):
        defaults = load_runtime_paths()
    assert defaults.data_dir == Path("data_store")
    assert defaults.runs_dir == Path("runs")
    assert not hasattr(defaults, "qmt_export_dir")
    assert "QUANT_QMT_EXPORT_DIR" not in caplog.text

    data_override = tmp_path / "custom_data"
    runs_override = tmp_path / "custom_runs"
    monkeypatch.setenv("QUANT_DATA_DIR", str(data_override))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(runs_override))
    overridden = load_runtime_paths()
    assert overridden.data_dir == data_override
    assert overridden.runs_dir == runs_override


def test_qmt_export_dir_env_emits_explicit_ignored_warning(
    caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    env = {
        "QUANT_DATA_DIR": str(tmp_path / "data"),
        "QUANT_QMT_EXPORT_DIR": str(tmp_path / "qmt_legacy"),
    }
    with caplog.at_level("WARNING", logger="qw.core.config"):
        paths = load_runtime_paths(env=env)
    assert paths.data_dir == tmp_path / "data"
    assert "QUANT_QMT_EXPORT_DIR" in caplog.text
    assert "ignored" in caplog.text.lower()
    assert "Phase 4" in caplog.text


def test_cli_probe_accepts_legacy_config_warns_and_redacts_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    legacy_yaml = tmp_path / "legacy_sources.yaml"
    legacy_yaml.write_text(
        "datasets:\n"
        "  daily: {primary: tushare, fallback: [akshare]}\n"
        "qmt_export:\n"
        "  export_dir_env: QUANT_QMT_EXPORT_DIR\n",
        encoding="utf-8",
    )
    secret = "CLI_PROBE_LEGACY_SECRET_TOKEN_123"
    monkeypatch.setenv("QUANT_QMT_EXPORT_DIR", str(tmp_path / "qmt_legacy"))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(tmp_path / "runs"))
    monkeypatch.setenv("TUSHARE_TOKEN", secret)

    from qw.core.models import EndpointCapability

    class _FakeSource:
        name = "tushare"

        def probe(self) -> dict[str, EndpointCapability]:
            return {"daily": EndpointCapability(status="verified", note="offline ok")}

        def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_stock_basic(self) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_namechange(self) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_industry_map(self) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_market_spot_snapshot(self) -> pd.DataFrame:
            return pd.DataFrame()

    output_path = tmp_path / "capabilities.yaml"
    with caplog.at_level("WARNING", logger="qw.core.config"):
        rc = main(
            [
                "data",
                "probe",
                "--sources-config",
                str(legacy_yaml),
                "--output",
                str(output_path),
            ],
            source_factory=lambda cfg, paths: {"tushare": _FakeSource()},
        )
    assert rc == 0
    assert output_path.is_file()
    assert "qmt_export" in caplog.text
    assert "QUANT_QMT_EXPORT_DIR" in caplog.text
    assert "ignored" in caplog.text.lower()
    captured = capsys.readouterr()
    assert secret not in captured.out
    assert secret not in captured.err
    assert secret not in output_path.read_text(encoding="utf-8")


def test_cli_fails_fast_on_legacy_qmt_route_with_migration_message(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    legacy_route = tmp_path / "legacy_route.yaml"
    legacy_route.write_text(
        "datasets:\n"
        "  daily: {primary: qmt_export, fallback: []}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("QUANT_RUNS_DIR", str(tmp_path / "runs"))
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "data"))
    rc = main(
        [
            "data",
            "sync",
            "--start",
            "2026-07-06",
            "--end",
            "2026-07-06",
            "--datasets",
            "daily",
            "--sources-config",
            str(legacy_route),
        ],
        source_factory=lambda cfg, paths: {},
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert errors.CFG_INVALID in err
    assert "daily" in err
    assert "primary" in err
    assert "tushare" in err and "akshare" in err


def test_trading_calendar_from_parquet_and_operations() -> None:
    fixture = Path("tests/fixtures/core/trade_cal.parquet")
    cal = TradingCalendar.from_parquet(fixture)

    all_days = cal.range(date(2026, 4, 1), date(2026, 6, 1))
    assert len(all_days) == 20
    assert all_days[0] == date(2026, 4, 20)
    assert all_days[-1] == date(2026, 5, 20)

    # Open weekday vs weekend vs holiday
    assert cal.is_open(date(2026, 4, 30)) is True
    assert cal.is_open(date(2026, 4, 25)) is False  # Saturday
    assert cal.is_open(date(2026, 5, 1)) is False  # Labor Day holiday
    assert cal.is_open(date(2026, 5, 4)) is False  # Holiday Monday
    assert cal.is_open(date(2026, 5, 6)) is True

    # Shift across holiday and weekend
    assert cal.shift(date(2026, 4, 30), 0) == date(2026, 4, 30)
    assert cal.shift(date(2026, 4, 30), 1) == date(2026, 5, 6)
    assert cal.shift(date(2026, 5, 6), -1) == date(2026, 4, 30)
    assert cal.shift(date(2026, 4, 24), 1) == date(2026, 4, 27)
    # Shift from a closed day (holiday)
    assert cal.shift(date(2026, 5, 3), 1) == date(2026, 5, 6)
    assert cal.shift(date(2026, 5, 3), -1) == date(2026, 4, 30)

    # Range filtering
    sub = cal.range(date(2026, 4, 29), date(2026, 5, 7))
    assert sub == [date(2026, 4, 29), date(2026, 4, 30), date(2026, 5, 6), date(2026, 5, 7)]
    assert cal.range(date(2026, 5, 10), date(2026, 5, 1)) == []

    # Out-of-bounds shift raises QuantError(CFG_INVALID)
    with pytest.raises(errors.QuantError) as exc_low:
        cal.shift(date(2026, 4, 20), -1)
    assert exc_low.value.code == errors.CFG_INVALID

    with pytest.raises(errors.QuantError) as exc_high:
        cal.shift(date(2026, 5, 20), 1)
    assert exc_high.value.code == errors.CFG_INVALID

    with pytest.raises(errors.QuantError) as exc_closed_zero:
        cal.shift(date(2026, 5, 1), 0)
    assert exc_closed_zero.value.code == errors.CFG_INVALID

    # Input date outside calendar span must raise QuantError(CFG_INVALID) even when n points inward
    with pytest.raises(errors.QuantError) as exc_before_span:
        cal.shift(date(2026, 4, 1), 1)
    assert exc_before_span.value.code == errors.CFG_INVALID

    with pytest.raises(errors.QuantError) as exc_after_span:
        cal.shift(date(2026, 6, 1), -1)
    assert exc_after_span.value.code == errors.CFG_INVALID


def test_trading_calendar_from_parquet_validates_date_and_is_open_strictly(
    tmp_path: Path,
) -> None:
    # String is_open values ("0", "False", "1", "true") must parse accurately
    str_flags_path = tmp_path / "str_flags.parquet"
    pq.write_table(
        pa.table(
            {
                "trade_date": ["2026-04-20", "2026-04-21", "2026-04-22", "2026-04-23"],
                "is_open": ["1", "0", "False", "true"],
            }
        ),
        str_flags_path,
    )
    cal = TradingCalendar.from_parquet(str_flags_path)
    assert cal.range(date(2026, 4, 20), date(2026, 4, 23)) == [
        date(2026, 4, 20),
        date(2026, 4, 23),
    ]

    # Malformed date strings must raise QuantError(CFG_INVALID), not raw ValueError
    for bad_date in ("20269999", "not-a-date"):
        bad_date_path = tmp_path / f"bad_{bad_date}.parquet"
        pq.write_table(
            pa.table({"trade_date": [bad_date], "is_open": [True]}),
            bad_date_path,
        )
        with pytest.raises(errors.QuantError) as exc_date:
            TradingCalendar.from_parquet(bad_date_path)
        assert exc_date.value.code == errors.CFG_INVALID

    # Unrecognized or null is_open values must raise QuantError(CFG_INVALID)
    for idx, bad_flag in enumerate(("maybe", None, 2)):
        bad_flag_path = tmp_path / f"bad_flag_{idx}.parquet"
        pq.write_table(
            pa.table({"trade_date": ["2026-04-20"], "is_open": [bad_flag]}),
            bad_flag_path,
        )
        with pytest.raises(errors.QuantError) as exc_flag:
            TradingCalendar.from_parquet(bad_flag_path)
        assert exc_flag.value.code == errors.CFG_INVALID


def test_trading_calendar_in_memory_dedup_sort_and_invalid_inputs(tmp_path: Path) -> None:
    cal = TradingCalendar([date(2026, 1, 6), date(2026, 1, 5), date(2026, 1, 6)])
    assert cal.range(date(2026, 1, 1), date(2026, 1, 31)) == [
        date(2026, 1, 5),
        date(2026, 1, 6),
    ]

    with pytest.raises(errors.QuantError) as exc_empty:
        TradingCalendar([])
    assert exc_empty.value.code == errors.CFG_INVALID

    with pytest.raises(errors.QuantError) as exc_missing:
        TradingCalendar.from_parquet(tmp_path / "missing.parquet")
    assert exc_missing.value.code == errors.CFG_INVALID


def test_run_logger_writes_valid_run_meta_on_success_and_error(tmp_path: Path) -> None:
    rss = get_peak_rss_mb()
    assert rss is not None
    assert rss > 0.0

    with RunLogger(command="qw data check", runs_dir=tmp_path, params={"date": "2026-07-06"}) as rl:
        rl.add_artifact("report.csv")

    assert rl.meta_path is not None
    assert rl.meta_path.is_file()
    loaded = RunMeta.model_validate_json(rl.meta_path.read_text(encoding="utf-8"))
    assert loaded.command == "qw data check"
    assert loaded.status == "success"
    assert loaded.error_code is None
    assert loaded.wall_time_ms >= 0
    assert loaded.peak_rss_mb is not None and loaded.peak_rss_mb > 0.0
    assert loaded.params == {"date": "2026-07-06"}
    assert "report.csv" in loaded.artifacts

    with pytest.raises(errors.QuantError):
        with RunLogger(command="qw data check", runs_dir=tmp_path) as rl_err:
            raise errors.QuantError(errors.DATA_QUALITY_BLOCKER, "ohlc inverted")

    assert rl_err.meta_path is not None
    loaded_err = RunMeta.model_validate_json(rl_err.meta_path.read_text(encoding="utf-8"))
    assert loaded_err.status == "failed"
    assert loaded_err.error_code == errors.DATA_QUALITY_BLOCKER

    # Direct write_run_meta helper
    explicit_path = tmp_path / "custom" / "run_meta.json"
    written = write_run_meta(loaded, explicit_path)
    assert written == explicit_path
    assert RunMeta.model_validate_json(explicit_path.read_text(encoding="utf-8")) == loaded


def test_data_source_protocol_contract_and_runtime_check() -> None:
    expected_methods = {
        "probe",
        "fetch_trade_cal",
        "fetch_stock_basic",
        "fetch_namechange",
        "fetch_daily_by_date",
        "fetch_adj_factor_by_date",
        "fetch_daily_basic_by_date",
        "fetch_stk_limit_by_date",
        "fetch_suspend_by_date",
        "fetch_dividends",
        "fetch_index_daily",
        "fetch_industry_map",
        "fetch_market_spot_snapshot",
    }
    for method_name in expected_methods:
        assert hasattr(DataSource, method_name), f"DataSource missing {method_name}"

    class _DummySource:
        name: str = "dummy"

        def probe(self) -> dict[str, EndpointCapability]:
            return {"daily": EndpointCapability(status="verified")}

        def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_stock_basic(self) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_namechange(self) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "not supported")

        def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_industry_map(self) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_market_spot_snapshot(self) -> pd.DataFrame:
            return pd.DataFrame()

    dummy: DataSource = _DummySource()
    assert isinstance(dummy, DataSource)
    with pytest.raises(errors.QuantError) as exc_info:
        dummy.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED


def test_cli_help_and_data_subcommand_skeleton(capsys: pytest.CaptureFixture[str]) -> None:
    parser = build_parser()
    assert parser.prog == "qw"

    with pytest.raises(SystemExit) as exc_top:
        main(["--help"])
    assert exc_top.value.code == 0
    out_top = capsys.readouterr().out
    assert "data" in out_top

    with pytest.raises(SystemExit) as exc_data:
        main(["data", "--help"])
    assert exc_data.value.code == 0
    out_data = capsys.readouterr().out
    for sub in ("probe", "sync", "update", "check", "export-qlib"):
        assert sub in out_data


def test_quality_scope_and_financial_metric_kind_contracts() -> None:
    assert set(get_args(QualityScope)) == {"market", "financial_pit"}
    assert set(get_args(FinancialMetricKind)) == {
        "flow_ytd",
        "stock_point",
        "ratio",
        "per_share_raw",
    }

    tz_sh = timezone(timedelta(hours=8))
    checked = datetime(2026, 7, 6, 15, 20, 0, tzinfo=tz_sh)
    available = datetime(2026, 7, 6, 16, 30, 0, tzinfo=tz_sh)

    # Omitting scope defaults to "market" for backward compatibility
    report_default = QualityReport(
        trade_date=date(2026, 7, 6),
        layer="layer1",
        status="pass",
        checked_at=checked,
        available_at=available,
        availability_basis="observed",
        checks=[],
        blocker_count=0,
        warning_count=0,
    )
    assert report_default.scope == "market"

    log_default = QualityLogRecord(
        trade_date=date(2026, 7, 6),
        layer="layer1",
        status="pass",
        blocker_count=0,
        warning_count=0,
        checked_at=checked,
        available_at=available,
        availability_basis="observed",
    )
    assert log_default.scope == "market"

    # Explicit scope="financial_pit" works
    report_fin = QualityReport(
        trade_date=date(2026, 7, 6),
        layer="layer1",
        scope="financial_pit",
        status="pass",
        checked_at=checked,
        available_at=available,
        availability_basis="observed",
        checks=[],
        blocker_count=0,
        warning_count=0,
    )
    assert report_fin.scope == "financial_pit"

    log_fin = QualityLogRecord(
        trade_date=date(2026, 7, 6),
        layer="layer1",
        scope="financial_pit",
        status="pass",
        blocker_count=0,
        warning_count=0,
        checked_at=checked,
        available_at=available,
        availability_basis="observed",
    )
    assert log_fin.scope == "financial_pit"

    # Invalid scope is rejected
    with pytest.raises(ValidationError):
        QualityLogRecord(
            trade_date=date(2026, 7, 6),
            layer="layer1",
            scope="invalid_scope",  # type: ignore[arg-type]
            status="pass",
            blocker_count=0,
            warning_count=0,
            checked_at=checked,
            available_at=available,
            availability_basis="observed",
        )


def test_financial_pit_config_and_capabilities_contracts(tmp_path: Path) -> None:
    assert set(get_args(FinancialBatchMode)) == {"auto", "vip", "by_symbol"}
    assert TushareSourceConfig().financial_batch_mode == "auto"
    assert TushareSourceConfig(financial_batch_mode="vip").financial_batch_mode == "vip"
    assert TushareSourceConfig(financial_batch_mode="by_symbol").financial_batch_mode == "by_symbol"

    cfg = load_sources_config(Path("config/sources.yaml"))
    assert "financial_pit" in cfg.datasets
    assert cfg.datasets["financial_pit"].primary == "tushare"
    assert cfg.datasets["financial_pit"].fallback == []
    assert cfg.datasets["financial_pit"].forbid_cross_source_mix is True
    assert cfg.tushare.financial_batch_mode == "auto"

    manifest = load_capabilities_manifest(Path("config/capabilities.yaml"))
    assert "financial_pit" in manifest.providers["tushare"].datasets
    assert manifest.providers["tushare"].datasets["financial_pit"].status == "untested"

    bad_mode_yaml = tmp_path / "bad_financial_mode.yaml"
    bad_mode_yaml.write_text(
        "datasets:\n"
        "  financial_pit: {primary: tushare, fallback: [], forbid_cross_source_mix: true}\n"
        "tushare:\n"
        "  financial_batch_mode: invalid_mode\n",
        encoding="utf-8",
    )
    with pytest.raises(errors.QuantError) as exc_info:
        load_yaml_config(bad_mode_yaml, SourcesConfig)
    assert exc_info.value.code == errors.CFG_INVALID


@pytest.mark.parametrize(
    ("route_yaml", "tushare_yaml"),
    [
        ("primary: akshare, fallback: [], forbid_cross_source_mix: true", ""),
        ("primary: unknown, fallback: [], forbid_cross_source_mix: true", ""),
        ("primary: tushare, fallback: [akshare], forbid_cross_source_mix: true", ""),
        ("primary: tushare, fallback: [], forbid_cross_source_mix: false", ""),
        (
            "primary: tushare, fallback: [], forbid_cross_source_mix: true",
            "tushare:\n  financial_batch_mode: bogus\n",
        ),
    ],
)
def test_load_sources_config_rejects_invalid_financial_route_or_mode(
    tmp_path: Path,
    route_yaml: str,
    tushare_yaml: str,
) -> None:
    path = tmp_path / "sources.yaml"
    path.write_text(
        "datasets:\n"
        f"  financial_pit: {{{route_yaml}}}\n"
        f"{tushare_yaml}",
        encoding="utf-8",
    )

    with pytest.raises(errors.QuantError) as exc_info:
        load_sources_config(path)

    assert exc_info.value.code == errors.CFG_INVALID


@pytest.mark.parametrize(
    "route",
    [
        DatasetRouteConfig(
            primary="akshare", fallback=[], forbid_cross_source_mix=True
        ),
        DatasetRouteConfig(
            primary="tushare", fallback=["akshare"], forbid_cross_source_mix=True
        ),
        DatasetRouteConfig(
            primary="tushare", fallback=[], forbid_cross_source_mix=False
        ),
    ],
)
def test_financial_pit_route_requires_tushare_single_source(
    route: DatasetRouteConfig,
) -> None:
    with pytest.raises(ValidationError):
        SourcesConfig(datasets={"financial_pit": route})

    assert SourcesConfig(datasets={}).datasets == {}


def test_financial_pit_data_source_optional_protocol_and_frozen_data_source_intact() -> None:
    assert FinancialPitDataSource is ExportedFinancialPitDataSource

    expected_fin_methods = {
        "resolve_financial_batch_mode",
        "fetch_financial_pit_by_period",
        "fetch_financial_pit_by_ann_date",
        "fetch_financial_pit_by_symbol",
    }
    for method_name in expected_fin_methods:
        assert hasattr(FinancialPitDataSource, method_name)
        assert not hasattr(DataSource, method_name)

    class _FinancialCapableStub:
        def resolve_financial_batch_mode(self) -> str:
            return "vip"

        def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_financial_pit_by_symbol(
            self,
            instrument_id: str,
            start: date | None = None,
            end: date | None = None,
        ) -> pd.DataFrame:
            return pd.DataFrame()

    class _MarketOnlyStub:
        name: str = "market_only"

    assert isinstance(_FinancialCapableStub(), FinancialPitDataSource)
    assert not isinstance(_MarketOnlyStub(), FinancialPitDataSource)






