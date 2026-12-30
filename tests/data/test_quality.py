"""Offline TDD tests for three-layer data quality checks and quality_log rules (T1.4 / #40)."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.config import DatasetRouteConfig, SourcesConfig, load_sources_config
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    DATA_SPOT_MISMATCH,
    SOURCE_DATA_NOT_READY,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability
from qw.core.run_log import SHANGHAI_TZ
from qw.data.quality import (
    DataQualityChecker,
    compare_adj_ratios,
    compute_availability,
    run_layer1,
    run_layer2,
    run_layer3,
)
from qw.data.sources.base import DataSource
from qw.data.store import CANONICAL_SPECS, DataStore


class TestAvailabilityRules:
    """Seam 1: quality_log available_at & availability_basis rules (p1 §3.1)."""

    def test_same_day_before_close_clamps_to_1500_observed(self) -> None:
        td = date(2026, 7, 6)
        checked = datetime(2026, 7, 6, 14, 50, 0, tzinfo=SHANGHAI_TZ)

        available_at, basis = compute_availability(td, checked)

        assert basis == "observed"
        assert available_at == datetime(2026, 7, 6, 15, 0, 0, tzinfo=SHANGHAI_TZ)

    def test_same_day_after_close_uses_checked_at_observed(self) -> None:
        td = date(2026, 7, 6)
        checked = datetime(2026, 7, 6, 15, 35, 12, tzinfo=SHANGHAI_TZ)

        available_at, basis = compute_availability(td, checked)

        assert basis == "observed"
        assert available_at == checked

    def test_same_day_utc_timestamp_converts_to_shanghai_date(self) -> None:
        # 2026-07-06 07:40:00 UTC == 2026-07-06 15:40:00+08:00 (same day, after close)
        td = date(2026, 7, 6)
        checked_utc = datetime(2026, 7, 6, 7, 40, 0, tzinfo=UTC)

        available_at, basis = compute_availability(td, checked_utc)

        assert basis == "observed"
        assert available_at == datetime(2026, 7, 6, 15, 40, 0, tzinfo=SHANGHAI_TZ)

    def test_historical_backfill_sets_1630_estimated(self) -> None:
        td = date(2026, 7, 3)
        checked = datetime(2026, 7, 6, 10, 15, 0, tzinfo=SHANGHAI_TZ)

        available_at, basis = compute_availability(td, checked)

        assert basis == "estimated"
        assert available_at == datetime(2026, 7, 3, 16, 30, 0, tzinfo=SHANGHAI_TZ)

    def test_future_trade_date_raises_cfg_invalid(self) -> None:
        td = date(2026, 7, 7)
        checked = datetime(2026, 7, 6, 18, 0, 0, tzinfo=SHANGHAI_TZ)

        with pytest.raises(QuantError) as exc_info:
            compute_availability(td, checked)
        assert exc_info.value.code == CFG_INVALID

    def test_naive_checked_at_raises_cfg_invalid(self) -> None:
        td = date(2026, 7, 6)
        naive_checked = datetime(2026, 7, 6, 15, 30, 0)

        with pytest.raises(QuantError) as exc_info:
            compute_availability(td, naive_checked)
        assert exc_info.value.code == CFG_INVALID


def _sources_config_with_routes(
    *,
    daily_verify: tuple[str, ...] = ("akshare",),
    daily_fallback: tuple[str, ...] = ("akshare",),
) -> SourcesConfig:
    """Clone the repo sources config with explicit daily verify/fallback provider names."""
    base = load_sources_config()
    datasets = dict(base.datasets)
    datasets["daily"] = DatasetRouteConfig(
        primary="tushare",
        fallback=list(daily_fallback),
        daily_verify=list(daily_verify),
    )
    return base.model_copy(update={"datasets": datasets})


def _make_clean_daily_rows(
    trade_date: date,
    count: int = 10,
    *,
    base_price: float = 10.0,
    source: str = "tushare",
) -> pd.DataFrame:
    rows = []
    for idx in range(count):
        code = f"XSHG:600{idx:03d}"
        close = round(base_price + idx * 0.5, 2)
        open_p = round(close - 0.10, 2)
        high_p = round(close + 0.20, 2)
        low_p = round(close - 0.20, 2)
        vol = 100_000 + idx * 10_000
        turnover = round(vol * close, 2)
        rows.append(
            {
                "trade_date": trade_date,
                "instrument_id": code,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close,
                "pre_close": close,
                "volume_shares": vol,
                "turnover_cny": turnover,
                "source": source,
            }
        )
    return pd.DataFrame(rows)


def _seed_unit_factors(store: DataStore, dates: list[date], count: int) -> None:
    store.write_canonical(
        "adj_factor",
        pd.DataFrame(
            [
                {
                    "trade_date": day,
                    "instrument_id": f"XSHG:600{idx:03d}",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
                for day in dates
                for idx in range(count)
            ]
        ),
    )


class TestLayer1HardQualityChecks:
    """Seam 2: Layer 1 single-source full-market DuckDB hard quality checks."""

    def test_clean_day_passes_and_persists_observed_and_estimated_logs(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        td_live = date(2026, 7, 6)
        td_hist = date(2026, 7, 3)

        store.write_canonical("daily", _make_clean_daily_rows(td_hist, count=6))
        store.write_canonical("daily", _make_clean_daily_rows(td_live, count=6))
        _seed_unit_factors(store, [td_hist, td_live], 6)

        live_clock = datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ)
        checker = DataQualityChecker(
            store,
            sources_config=sources_cfg,
            now_fn=lambda: live_clock,
        )

        hist_report = checker.run_layer1(td_hist)
        live_report = checker.run_layer1(td_live)

        assert hist_report.status == "pass"
        assert hist_report.blocker_count == 0
        assert hist_report.availability_basis == "estimated"
        assert hist_report.available_at == datetime(2026, 7, 3, 16, 30, 0, tzinfo=SHANGHAI_TZ)

        assert live_report.status == "pass"
        assert live_report.blocker_count == 0
        assert live_report.availability_basis == "observed"
        assert live_report.available_at == live_clock

        # Verify persisted records in canonical/quality_log.parquet
        hist_logs = store.read_quality_log_records(trade_date=td_hist, layer="layer1")
        live_logs = store.read_quality_log_records(trade_date=td_live, layer="layer1")
        assert len(hist_logs) == 1
        assert hist_logs[0].status == "pass"
        assert hist_logs[0].availability_basis == "estimated"
        assert hist_logs[0].available_at == datetime(2026, 7, 3, 16, 30, 0, tzinfo=SHANGHAI_TZ)
        assert hist_logs[0].checked_at == live_clock
        assert hist_logs[0].report_uri is None

        assert len(live_logs) == 1
        assert live_logs[0].status == "pass"
        assert live_logs[0].availability_basis == "observed"
        assert live_logs[0].available_at == live_clock
        assert live_logs[0].checked_at == live_clock

    def test_volume_div_100_unit_error_triggers_layer1_blocker_and_csv(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        df = _make_clean_daily_rows(td, count=5)
        # Simulate forgetting Tushare lot -> share (x100) conversion on one stock
        df.loc[0, "volume_shares"] = int(df.loc[0, "volume_shares"]) // 100
        store.write_canonical("daily", df)

        clock = datetime(2026, 7, 6, 15, 20, 0, tzinfo=SHANGHAI_TZ)
        report = run_layer1(store, td, now_fn=lambda: clock)

        assert report.status == "blocked"
        assert report.blocker_count >= 1
        avg_check = next(c for c in report.checks if c.check_id == "layer1_avg_price_unit")
        assert avg_check.severity == "blocker"
        assert avg_check.affected_count == 1
        assert avg_check.sample_uri is not None
        sample_path = Path(avg_check.sample_uri)
        assert sample_path.is_file()
        sample_df = pd.read_csv(sample_path)
        assert "XSHG:600000" in sample_df["instrument_id"].tolist()

        # Verify raising mode persists quality_log BEFORE raising DATA_QUALITY_BLOCKER
        with pytest.raises(QuantError) as exc_info:
            run_layer1(store, td, raise_on_blocker=True, now_fn=lambda: clock)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

        logs = store.read_quality_log_records(trade_date=td, layer="layer1")
        assert len(logs) == 2
        assert all(rec.status == "blocked" for rec in logs)
        assert logs[-1].report_uri is not None
        assert Path(logs[-1].report_uri).is_file()

    def test_turnover_kcny_unit_error_and_zero_volume_rules(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        df = _make_clean_daily_rows(td, count=3)
        # Row 0: valid suspended row (volume=0, turnover=0) -> allowed
        df.loc[0, "volume_shares"] = 0
        df.loc[0, "turnover_cny"] = 0.0
        # Row 1: kCNY instead of CNY (turnover / 1000) -> blocker
        df.loc[1, "turnover_cny"] = float(df.loc[1, "turnover_cny"]) / 1000.0
        # Row 2: zero volume with positive turnover -> blocker
        df.loc[2, "volume_shares"] = 0
        df.loc[2, "turnover_cny"] = 5000.0
        store.write_canonical("daily", df)
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": "XSHG:600000",
                        "suspend_type": "S",
                        "source": "tushare",
                    }
                ]
            ),
        )

        report = run_layer1(
            store,
            td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        avg_check = next(c for c in report.checks if c.check_id == "layer1_avg_price_unit")
        assert avg_check.severity == "blocker"
        assert avg_check.affected_count == 2
        sample_df = pd.read_csv(Path(avg_check.sample_uri or ""))
        assert set(sample_df["instrument_id"]) == {"XSHG:600001", "XSHG:600002"}

    def test_xbse_avg_price_warning_and_hard_failures_are_reported_separately(
        self, tmp_path: Path
    ) -> None:
        td = date(2026, 7, 6)
        store = DataStore(tmp_path)
        daily = _make_clean_daily_rows(td, count=14)
        ids = [f"XBSE:920{i:03d}" for i in range(len(daily))]
        ids[2] = "XSHE:000001"
        daily["instrument_id"] = ids
        daily[["open", "high", "low", "close"]] = (10.0, 10.1, 9.9, 10.0)
        daily["pre_close"] = 10.0
        daily["turnover_cny"] = daily["volume_shares"] * 9.5
        daily.loc[3:5, "turnover_cny"] = daily.loc[3:5, "volume_shares"] * pd.Series(
            [100.0, 1000.0, 10000.0], index=[3, 4, 5]
        )
        daily.loc[6, "open"] = float("nan")
        daily.loc[7:8, ["volume_shares", "turnover_cny"]] = 0
        daily.loc[9, "turnover_cny"] = 0
        daily.loc[10, "turnover_cny"] = daily.loc[10, "volume_shares"] * 7.0
        daily.loc[11, "turnover_cny"] = float("inf")
        daily.loc[12, "turnover_cny"] = daily.loc[12, "volume_shares"] * 13.0
        daily.loc[13, "turnover_cny"] = daily.loc[13, "volume_shares"] * 20.0
        store.write_canonical("daily", daily)
        limits = pd.DataFrame(
            {
                "trade_date": td,
                "instrument_id": ids,
                "down_limit": 7.0,
                "up_limit": 13.0,
                "source": "tushare",
            }
        )
        limits.loc[1, ["down_limit", "up_limit"]] = (0.0, 99999.99)
        limits.loc[3:5, "up_limit"] = 20000.0
        limits.loc[13, ["down_limit", "up_limit"]] = (1.0, 100.0)
        store.write_canonical("stk_limit", limits)
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                {
                    "trade_date": td,
                    "instrument_id": ids[7:9],
                    "suspend_type": ["S", "R"],
                    "source": "tushare",
                }
            ),
        )

        report = run_layer1(store, td, now_fn=lambda: datetime(2026, 7, 6, 16, tzinfo=SHANGHAI_TZ))
        assert report.status == "blocked"
        checks = [c for c in report.checks if c.check_id == "layer1_avg_price_unit"]
        assert {c.severity: c.affected_count for c in checks} == {"warning": 3, "blocker": 10}
        evidence = pd.read_csv(Path(report.report_uri or ""))
        rows = evidence.loc[evidence["check_id"] == "layer1_avg_price_unit"].set_index(
            "instrument_id"
        )
        assert set(rows.index) == set(ids) - {ids[7]}
        assert rows.loc[ids[0], "severity"] == "WARN"
        assert rows.loc[ids[0], "rule"] == "block_trade_avg_price_deviation"
        assert rows.loc[ids[0], "avg_price"] == pytest.approx(9.5)
        assert set(rows.loc[[ids[0], ids[10], ids[12]], "severity"]) == {"WARN"}
        assert set(rows.drop([ids[0], ids[10], ids[12]])["severity"]) == {"BLOCK"}
        assert rows.loc[ids[13], "reason"] == "invalid_or_missing_price_limits"
        assert set(rows.loc[ids[3:6], "reason"]) == {"unit_scale_mismatch"}

    def test_ohlc_inversion_and_non_finite_prices_trigger_blocker(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        df = _make_clean_daily_rows(td, count=4)
        # Row 0: high < close (OHLC inversion)
        df.loc[0, "high"] = float(df.loc[0, "close"]) - 0.05
        # Row 1: low <= 0
        df.loc[1, "low"] = 0.0
        # Row 2: NaN open, Row 3: +inf close
        df.loc[2, "open"] = math.nan
        df.loc[3, "close"] = math.inf
        store.write_canonical("daily", df)

        report = run_layer1(
            store,
            td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        ohlc_check = next(c for c in report.checks if c.check_id == "layer1_ohlc_order")
        assert ohlc_check.severity == "blocker"
        assert ohlc_check.affected_count == 4
        sample_df = pd.read_csv(Path(ohlc_check.sample_uri or ""))
        assert set(sample_df["instrument_id"]) == {
            "XSHG:600000",
            "XSHG:600001",
            "XSHG:600002",
            "XSHG:600003",
        }

    def test_coverage_drop_50_percent_blocked_and_few_prior_days_no_false_positive(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prior_dates = [
            date(2026, 6, 29),
            date(2026, 6, 30),
            date(2026, 7, 1),
            date(2026, 7, 2),
            date(2026, 7, 3),
        ]
        clock = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)

        # Day 1 (0 prior days): must pass without false positive
        store.write_canonical("daily", _make_clean_daily_rows(prior_dates[0], count=20))
        _seed_unit_factors(store, [*prior_dates, date(2026, 7, 6)], 20)
        r0 = run_layer1(store, prior_dates[0], now_fn=lambda: clock)
        assert r0.status == "pass"

        # Day 2 (1 prior day, < 5 prior days): same count -> must pass without false positive
        store.write_canonical("daily", _make_clean_daily_rows(prior_dates[1], count=20))
        r1 = run_layer1(store, prior_dates[1], now_fn=lambda: clock)
        assert r1.status == "pass"

        # Populate remaining 3 prior days (5 trailing days total, mean = 20)
        for d in prior_dates[2:]:
            store.write_canonical("daily", _make_clean_daily_rows(d, count=20))

        # Target day with 50% stock count drop (10 vs trailing 5-day mean 20) -> blocker
        td_drop = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(td_drop, count=10))

        r_drop = run_layer1(store, td_drop, now_fn=lambda: clock)
        assert r_drop.status == "blocked"
        cov_check = next(c for c in r_drop.checks if c.check_id == "layer1_coverage_drop")
        assert cov_check.severity == "blocker"
        assert cov_check.sample_uri is not None
        assert Path(cov_check.sample_uri).is_file()

    def test_duplicate_primary_key_in_daily_and_adj_factor_blocked(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        df = _make_clean_daily_rows(td, count=3)
        # Write raw Parquet directly with a duplicate (instrument_id, trade_date) row
        dup_daily = pd.concat([df, df.iloc[[0]]], ignore_index=True)
        daily_part = store.canonical_path("daily", year=2026)
        daily_part.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(
                dup_daily, schema=CANONICAL_SPECS["daily"].schema, preserve_index=False
            ),
            daily_part,
        )

        # Also write duplicate primary key into adj_factor
        dup_adj = pd.DataFrame(
            {
                "trade_date": [td, td],
                "instrument_id": ["XSHG:600001", "XSHG:600001"],
                "adj_factor": [1.5, 1.5],
                "source": ["tushare", "tushare"],
            }
        )
        adj_part = store.canonical_path("adj_factor", year=2026)
        adj_part.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(
                dup_adj, schema=CANONICAL_SPECS["adj_factor"].schema, preserve_index=False
            ),
            adj_part,
        )

        report = run_layer1(
            store,
            td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        pk_check = next(c for c in report.checks if c.check_id == "layer1_pk_unique")
        assert pk_check.severity == "blocker"
        assert pk_check.affected_count == 2
        sample_df = pd.read_csv(Path(pk_check.sample_uri or ""))
        assert set(sample_df["dataset"]) == {"daily", "adj_factor"}

    def test_ex_dividend_consistency_valid_mismatch_and_invalid_cash_div(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        ex_td = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)

        # Three stocks with prev_close = 10.00, 10.50, 11.00
        store.write_canonical("daily", _make_clean_daily_rows(prev_td, count=3, base_price=10.0))
        current = _make_clean_daily_rows(ex_td, count=3, base_price=10.0)
        current["pre_close"] = (6.33, 10.0, 11.0)
        store.write_canonical("daily", current)

        # Stock 0 (prev_close=10.0): cash_div=0.50, bonus_ratio=0.5
        #   theoretical = (10.0 * 1.5) / (10.0 - 0.5) = 15.0 / 9.5 = 1.5789473684
        # Stock 1 (prev_close=10.5): cash_div=0.50, bonus_ratio=0.0
        #   theoretical = 10.5 / 10.0 = 1.05
        # Case A: Both match within 0.5% tolerance -> PASS
        adj_prev = pd.DataFrame(
            {
                "trade_date": [prev_td, prev_td, prev_td],
                "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600002"],
                "adj_factor": [2.0, 2.0, 2.0],
                "source": ["tushare", "tushare", "tushare"],
            }
        )
        adj_ex_valid = pd.DataFrame(
            {
                "trade_date": [ex_td, ex_td, ex_td],
                "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600002"],
                "adj_factor": [2.0 * (15.0 / 9.5), 2.0 * 1.05, 2.0],
                "source": ["tushare", "tushare", "tushare"],
            }
        )
        div_valid = pd.DataFrame(
            {
                "instrument_id": ["XSHG:600000", "XSHG:600001"],
                "end_date": [date(2025, 12, 31), date(2025, 12, 31)],
                "ann_date": [date(2026, 4, 1), date(2026, 4, 1)],
                "record_date": [prev_td, prev_td],
                "ex_date": [ex_td, ex_td],
                "pay_date": [ex_td, ex_td],
                "div_listdate": [ex_td, None],
                "cash_div_per_share": [0.50, 0.50],
                "bonus_ratio": [0.50, 0.0],
                "source": ["tushare", "tushare"],
            }
        )
        store.write_canonical("adj_factor", adj_prev)
        store.write_canonical("adj_factor", adj_ex_valid)
        store.write_canonical("dividend", div_valid)

        pass_report = run_layer1(store, ex_td, now_fn=lambda: clock)
        assert pass_report.status == "pass"

        # Case B: Corrupt Stock 0 adj_factor (unchanged on ex_date)
        # and Stock 2 has cash_div >= prev_close (denominator <= 0)
        adj_ex_bad = pd.DataFrame(
            {
                "trade_date": [ex_td],
                "instrument_id": ["XSHG:600000"],
                "adj_factor": [2.0],  # missing ex-div jump!
                "source": ["tushare"],
            }
        )
        div_edge = pd.DataFrame(
            {
                "instrument_id": ["XSHG:600002"],
                "end_date": [date(2025, 12, 31)],
                "ann_date": [date(2026, 4, 1)],
                "record_date": [prev_td],
                "ex_date": [ex_td],
                "pay_date": [ex_td],
                "div_listdate": [None],
                "cash_div_per_share": [11.00],  # equals prev_close (11.00) -> denominator <= 0!
                "bonus_ratio": [0.0],
                "source": ["tushare"],
            }
        )
        store.write_canonical("adj_factor", adj_ex_bad)
        store.write_canonical("dividend", div_edge)

        bad_report = run_layer1(store, ex_td, now_fn=lambda: clock)
        assert bad_report.status == "blocked"
        ex_check = next(
            c for c in bad_report.checks if c.check_id == "layer1_ex_dividend_consistency"
        )
        assert ex_check.severity == "blocker"
        assert ex_check.affected_count == 2
        sample_df = pd.read_csv(Path(ex_check.sample_uri or ""))
        assert set(sample_df["instrument_id"]) == {"XSHG:600000", "XSHG:600002"}

    @pytest.mark.parametrize(
        ("factor", "pre_close", "cash", "gap_factor", "gap_event", "severity", "reason", "bonus"),
        [
            (2.5, 8.0, (1.0, 1.0), 2.0, False, None, None, 0.0),
            (2.5, 8.0, (2.0,), 2.01, False, "BLOCK", "intervening_factor_change", 0.0),
            (2.5, 8.0, (2.0,), 2.0, True, "BLOCK", "intervening_ex_dividend_event", 0.0),
            (2.5, 10.0, (2.0,), 2.0, False, "BLOCK", "factor_reference_conflict", 0.0),
            (2.0, 10.0, (2.0,), 2.0, False, "BLOCK", "cash_adjustment_below_floor", 0.0),
            (2.0, 10.0, (0.005,), 2.0, False, None, None, 0.0),
            (2.44, 8.20, (2.0,), 2.0, False, "WARN", "non_standard_ex_dividend", 0.0),
            (2.6, 7.69, (2.0,), 2.0, False, "BLOCK", "adj_ratio_outside_dilution_range", 0.0),
            (1.9, 10.53, (2.0,), 2.0, False, "BLOCK", "reverse_ex_dividend_adjustment", 0.0),
            (2.4, 8.33, (), 2.0, False, "BLOCK", "unexplained_adjustment_without_event", 0.0),
            (2.0, 8.0, (), 2.0, False, "BLOCK", "factor_reference_conflict", 0.0),
            (2.0, 10.0, (), 2.0, False, None, None, 0.0),
            (2.5, None, (2.0,), 2.0, False, "BLOCK", "missing_or_invalid_pre_close", 0.0),
            (2.5, float("inf"), (2.0,), 2.0, False, "BLOCK", "missing_or_invalid_pre_close", 0.0),
            (None, 8.0, (2.0,), 2.0, False, "BLOCK", "missing_or_invalid_ex_date_adj_factor", 0.0),
            (2.0, 10.0, (0.0,), 2.0, False, "WARN", "no_ex_right_adjustment", 1.4),
            (2.001, 10.0, (0.0,), 2.0, False, "WARN", "no_ex_right_adjustment", 1.4),
            (1.999, 10.0, (0.0,), 2.0, False, "BLOCK", "reverse_ex_dividend_adjustment", 1.4),
            (2.0, 9.98, (0.0,), 2.0, False, "BLOCK", "factor_reference_conflict", 1.4),
            (2.001, 10.0, (2.0,), 2.0, False, "BLOCK", "cash_adjustment_below_floor", 0.0),
            (2.001, 9.995, (0.005,), 2.0, False, None, None, 0.0),
            (2.001, 10.0, (), 1.999, False, None, None, 0.0),
            (2.002, 10.0, (), 2.002, False, None, None, 0.0),
            (2.0, 10.0, (), 1.998, False, None, None, 0.0),
            (2.00202, 10.0, (), 2.0, False, "BLOCK", "factor_reference_conflict", 0.0),
            (
                2.00202,
                10.0 / 1.00101,
                (),
                2.0,
                False,
                "BLOCK",
                "unexplained_adjustment_without_event",
                0.0,
            ),
            (2.0, 10.0, (), 1.99798, False, "BLOCK", "intervening_factor_change", 0.0),
            (2.0, 9.99, (), 2.0, False, None, None, 0.0),
            (2.0, 9.9899, (), 2.0, False, "BLOCK", "factor_reference_conflict", 0.0),
        ],
    )
    def test_ex_dividend_uses_traded_anchor_and_independent_reference(
        self,
        tmp_path: Path,
        factor: float | None,
        pre_close: float | None,
        cash: tuple[float, ...],
        gap_factor: float,
        gap_event: bool,
        severity: str | None,
        reason: str | None,
        bonus: float,
    ) -> None:
        prev, gap, td = date(2026, 7, 2), date(2026, 7, 3), date(2026, 7, 6)
        store = DataStore(tmp_path)
        inst = "XSHG:600000"
        store.write_canonical("daily", _make_clean_daily_rows(prev, count=1))
        store.write_canonical(
            "daily",
            _make_clean_daily_rows(td, count=1).assign(
                pre_close=pre_close,
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev, gap, td],
                    "instrument_id": inst,
                    "adj_factor": [2.0, gap_factor, factor],
                    "source": "tushare",
                }
            ),
        )
        events = [
            {
                "instrument_id": inst,
                "end_date": date(2025, 12, 31 - i),
                "ann_date": prev,
                "record_date": prev,
                "ex_date": effective,
                "pay_date": effective,
                "div_listdate": None,
                "cash_div_per_share": amount,
                "bonus_ratio": bonus if effective == td else 0.0,
                "source": "tushare",
            }
            for i, (effective, amount) in enumerate(
                [(td, value) for value in cash] + ([(gap, 1.0)] if gap_event else [])
            )
        ]
        if events:
            store.write_canonical("dividend", pd.DataFrame([*events, events[0]]))
        report = run_layer1(store, td, now_fn=lambda: datetime(2026, 7, 6, 16, tzinfo=SHANGHAI_TZ))
        check = next(c for c in report.checks if c.check_id == "layer1_ex_dividend_consistency")
        if severity is None:
            assert check.severity == "pass"
        else:
            assert check.severity == {"BLOCK": "blocker", "WARN": "warning"}[severity]
            row = pd.read_csv(Path(check.sample_uri or "")).iloc[0]
            assert row["severity"] == severity
            assert row["reason"] == reason
            assert row["prev_daily_date"] == "2026-07-02"
            if reason == "no_ex_right_adjustment":
                assert row["rule"] == "non_standard_ex_dividend"
                assert row["reference_ratio"] == pytest.approx(1.0)
                assert row["theoretical_ratio"] == pytest.approx(2.4)
            elif severity == "WARN":
                assert row["actual_ratio"] == pytest.approx(1.22)
                assert row["reference_ratio"] == pytest.approx(10.0 / 8.20)
                assert row["theoretical_ratio"] == pytest.approx(1.25)

    @pytest.mark.parametrize(
        ("anchor", "reference", "ratio", "cash", "bonus", "expected"),
        [
            (20.0, 19.99, 20 / 19.99, 0.05, 0.0, "cash_adjustment_below_floor"),
            (20.0, 19.99, 20 / 19.99, 1.0, 0.0, "cash_adjustment_below_floor"),
            (100.0, 99.99, 100 / 99.99, 10.0, 0.0, "cash_adjustment_below_floor"),
            (100.0, 99.0, 100 / 99.0, 10.0, 0.0, "cash_adjustment_below_floor"),
            (100.0, 100.0, 1.0, 0.1, 0.4, "cash_adjustment_below_floor"),
            (20.0, 20.02, 20 / 20.02, 0.01, 0.0, "reverse_ex_dividend_adjustment"),
            (20.0, 20.0, 0.9996, 0.01, 0.0, "reverse_ex_dividend_adjustment"),
            (20.0, 19.05, 20 / 19.05, 1.0, 0.0, "pass"),
            (20.0, 20.0, 1.0, 0.005, 0.0, "pass"),
            (20.0, 20.0, 1.0, 0.00501, 0.0, "cash_adjustment_below_floor"),
        ],
    )
    def test_cash_event_requires_both_evidence_channels_above_the_cash_floor(
        self,
        tmp_path: Path,
        anchor: float,
        reference: float,
        ratio: float,
        cash: float,
        bonus: float,
        expected: str,
    ) -> None:
        prev, today = date(2026, 7, 3), date(2026, 7, 6)
        store = DataStore(tmp_path)
        inst = "XSHG:600000"
        store.write_canonical("daily", _make_clean_daily_rows(prev, 1, base_price=anchor))
        store.write_canonical(
            "daily",
            _make_clean_daily_rows(today, 1, base_price=anchor).assign(pre_close=reference),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev, today],
                    "instrument_id": inst,
                    "adj_factor": [1.0, ratio],
                    "source": "tushare",
                }
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "end_date": date(2025, 12, 31),
                        "ann_date": prev,
                        "record_date": prev,
                        "ex_date": today,
                        "pay_date": today,
                        "div_listdate": None,
                        "cash_div_per_share": cash,
                        "bonus_ratio": bonus,
                        "source": "tushare",
                    }
                ]
            ),
        )
        report = run_layer1(
            store, today, now_fn=lambda: datetime(2026, 7, 6, 16, tzinfo=SHANGHAI_TZ)
        )
        check = next(c for c in report.checks if c.check_id == "layer1_ex_dividend_consistency")
        if expected == "pass":
            assert check.severity == "pass"
        else:
            assert check.severity == "blocker"
            assert pd.read_csv(Path(check.sample_uri or "")).iloc[0]["reason"] == expected

    def test_empty_daily_date_is_blocked(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        report = run_layer1(
            store,
            td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        assert any(
            c.check_id == "layer1_daily_non_empty" and c.severity == "blocker"
            for c in report.checks
        )

    def test_closed_bar_is_not_an_anchor_and_empty_factors_block(self, tmp_path: Path) -> None:
        prev, closed, td = date(2026, 7, 2), date(2026, 7, 3), date(2026, 7, 6)
        store = DataStore(tmp_path)
        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                {
                    "trade_date": [prev, closed, td],
                    "exchange": "XSHG",
                    "is_open": [True, False, True],
                }
            ),
        )
        for day, close in [(prev, 10.0), (closed, 20.0), (td, 10.0)]:
            store.write_canonical("daily", _make_clean_daily_rows(day, 1, base_price=close))

        def clock() -> datetime:
            return datetime(2026, 7, 6, 16, tzinfo=SHANGHAI_TZ)

        missing = run_layer1(store, td, now_fn=clock)
        assert missing.status == "blocked"
        assert pd.read_csv(Path(missing.report_uri or ""))["reason"].tolist() == [
            "missing_or_invalid_ex_date_adj_factor"
        ]
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev, closed, td],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": [1.0, 10.0, 1.0],
                    "source": "tushare",
                }
            ),
        )
        assert run_layer1(store, td, now_fn=clock).status == "pass"

    def test_true_listing_day_may_omit_previous_close(self, tmp_path: Path) -> None:
        td = date(2026, 7, 6)
        store = DataStore(tmp_path)
        store.write_canonical("daily", _make_clean_daily_rows(td, 1).assign(pre_close=None))
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [td],
                    "instrument_id": "XSHG:600000",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            ),
        )

        def clock() -> datetime:
            return datetime(2026, 7, 6, 16, tzinfo=SHANGHAI_TZ)

        assert run_layer1(store, td, now_fn=clock).status == "blocked"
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
                        "list_date": td,
                        "delist_date": None,
                    }
                ]
            ),
        )
        assert run_layer1(store, td, now_fn=clock).status == "pass"

    def test_suspended_ex_dividend_reference_and_resumption_do_not_require_trade(
        self,
        tmp_path: Path,
    ) -> None:
        store = DataStore(tmp_path)
        prev, ex, resumed = date(2026, 7, 2), date(2026, 7, 3), date(2026, 7, 6)
        inst = "XSHG:600000"
        store.write_canonical(
            "daily",
            pd.concat(
                [
                    _make_clean_daily_rows(prev, 1),
                    _make_clean_daily_rows(ex, 1, base_price=9.5).assign(
                        volume_shares=0, turnover_cny=0.0
                    ),
                    _make_clean_daily_rows(resumed, 1, base_price=9.5),
                ],
                ignore_index=True,
            ),
        )
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": ex,
                        "instrument_id": inst,
                        "suspend_type": "S",
                        "source": "tushare",
                    }
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev, ex, resumed],
                    "instrument_id": inst,
                    "adj_factor": [1.0, 10 / 9.5, 10 / 9.5],
                    "source": "tushare",
                }
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "end_date": date(2025, 12, 31),
                        "ann_date": prev,
                        "record_date": prev,
                        "ex_date": ex,
                        "pay_date": ex,
                        "div_listdate": None,
                        "cash_div_per_share": 0.5,
                        "bonus_ratio": 0.0,
                        "source": "tushare",
                    }
                ]
            ),
        )

        def clock() -> datetime:
            return datetime(2026, 7, 6, 16, tzinfo=SHANGHAI_TZ)

        assert run_layer1(store, ex, now_fn=clock).status == "pass"
        assert run_layer1(store, resumed, now_fn=clock).status == "pass"
        path = store.canonical_path("dividend")
        original = pq.read_table(path)
        pq.write_table(pa.concat_tables([original, original]), path)
        broken = run_layer1(store, ex, now_fn=clock)
        assert pd.read_csv(Path(broken.report_uri or ""))["reason"].tolist() == [
            "duplicate_dividend_key"
        ]

    def test_null_and_blank_instrument_id_blocked_in_pk_check(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        df = _make_clean_daily_rows(td, count=3)
        df.loc[0, "instrument_id"] = None
        df.loc[1, "instrument_id"] = "   "
        daily_part = store.canonical_path("daily", year=2026)
        daily_part.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(
                df, schema=CANONICAL_SPECS["daily"].schema, preserve_index=False
            ),
            daily_part,
        )

        adj_df = pd.DataFrame(
            {
                "trade_date": [td],
                "instrument_id": [None],
                "adj_factor": [1.0],
                "source": ["tushare"],
            }
        )
        adj_part = store.canonical_path("adj_factor", year=2026)
        adj_part.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(
                adj_df, schema=CANONICAL_SPECS["adj_factor"].schema, preserve_index=False
            ),
            adj_part,
        )

        report = run_layer1(
            store,
            td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        pk_check = next(c for c in report.checks if c.check_id == "layer1_pk_unique")
        assert pk_check.severity == "blocker"
        assert pk_check.affected_count == 3
        sample_df = pd.read_csv(Path(pk_check.sample_uri or ""))
        assert set(sample_df["reason"]) == {"null_or_blank_primary_key"}
        assert set(sample_df["dataset"]) == {"daily", "adj_factor"}

    def test_ex_dividend_first_day_no_prior_history_emits_warning_not_blocker(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        ex_td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(ex_td, count=2, base_price=10.0))
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [ex_td, ex_td],
                    "instrument_id": ["XSHG:600000", "XSHG:600001"],
                    "adj_factor": [1.2, 1.0],
                    "source": ["tushare", "tushare"],
                }
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "end_date": [date(2025, 12, 31)],
                    "ann_date": [date(2026, 4, 1)],
                    "record_date": [date(2026, 7, 3)],
                    "ex_date": [ex_td],
                    "pay_date": [ex_td],
                    "div_listdate": [None],
                    "cash_div_per_share": [0.50],
                    "bonus_ratio": [0.0],
                    "source": ["tushare"],
                }
            ),
        )

        report = run_layer1(
            store,
            ex_td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        assert report.blocker_count == 0
        assert report.warning_count == 1
        warn_check = next(
            c for c in report.checks if c.check_id == "layer1_ex_dividend_missing_history"
        )
        assert warn_check.severity == "warning"
        assert warn_check.affected_count == 1

    def test_ex_dividend_prev_adj_date_gap_blocked_and_cooccurring_warning_retained(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td_m2 = date(2026, 7, 2)
        td_m1 = date(2026, 7, 3)
        ex_td = date(2026, 7, 6)

        # Stock 0 traded on td_m2, td_m1, ex_td, but adj_factor is MISSING on td_m1 (gap!)
        # Stock 1 only has bars starting on ex_td (no prior history -> warning)
        # Stock 2 has history and a bonus event whose factor and reference both stay unchanged.
        d_m2 = _make_clean_daily_rows(td_m2, count=3, base_price=10.0)
        d_m2 = d_m2.loc[d_m2["instrument_id"] != "XSHG:600001"]
        d_m1 = _make_clean_daily_rows(td_m1, count=3, base_price=10.0)
        d_m1 = d_m1.loc[d_m1["instrument_id"] != "XSHG:600001"]
        d_ex = _make_clean_daily_rows(ex_td, count=3, base_price=10.0)
        store.write_canonical("daily", pd.concat([d_m2, d_m1, d_ex], ignore_index=True))

        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [td_m2, ex_td, ex_td, td_m1, ex_td],
                    "instrument_id": [
                        "XSHG:600000",
                        "XSHG:600000",
                        "XSHG:600001",
                        "XSHG:600002",
                        "XSHG:600002",
                    ],
                    "adj_factor": [2.0, 2.1, 1.5, 1.0, 1.0],
                    "source": ["tushare"] * 5,
                }
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600002"],
                    "end_date": date(2025, 12, 31),
                    "ann_date": date(2026, 4, 1),
                    "record_date": td_m1,
                    "ex_date": ex_td,
                    "pay_date": ex_td,
                    "div_listdate": None,
                    "cash_div_per_share": [0.50, 0.50, 0.0],
                    "bonus_ratio": [0.0, 0.0, 1.4],
                    "source": "tushare",
                }
            ),
        )

        report = run_layer1(
            store,
            ex_td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        assert report.blocker_count == 1
        assert report.warning_count == 2

        blocker_check = next(
            c for c in report.checks if c.check_id == "layer1_ex_dividend_consistency"
        )
        warn_check = next(
            c for c in report.checks if c.check_id == "layer1_ex_dividend_missing_history"
        )
        assert blocker_check.severity == "blocker"
        assert blocker_check.affected_count == 1
        assert warn_check.severity == "warning"
        assert warn_check.affected_count == 1

        sample_df = pd.read_csv(Path(blocker_check.sample_uri or ""))
        assert set(sample_df["instrument_id"]) == {"XSHG:600000", "XSHG:600001", "XSHG:600002"}
        by_inst = sample_df.set_index("instrument_id")
        assert by_inst.loc["XSHG:600000", "reason"] == "missing_prev_day_adj_factor"
        assert by_inst.loc["XSHG:600000", "severity"] == "BLOCK"
        assert by_inst.loc["XSHG:600001", "severity"] == "WARN"
        assert by_inst.loc["XSHG:600002", "severity"] == "WARN"
        assert by_inst.loc["XSHG:600002", "rule"] == "non_standard_ex_dividend"
        assert by_inst.loc["XSHG:600002", "reason"] == "no_ex_right_adjustment"

    def test_ex_dividend_prior_daily_exists_but_no_prior_adj_factor_is_blocker(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        ex_td = date(2026, 7, 6)

        # Prior daily bar exists on t-1, and adj_factor exists on ex_date,
        # but NO adj_factor row exists prior to ex_date -> MUST be blocker (not warning)!
        store.write_canonical("daily", _make_clean_daily_rows(prev_td, count=2, base_price=10.0))
        store.write_canonical("daily", _make_clean_daily_rows(ex_td, count=2, base_price=10.0))
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [ex_td, ex_td, prev_td],
                    "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600001"],
                    "adj_factor": [1.05, 1.0, 1.0],
                    "source": ["tushare"] * 3,
                }
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                {
                    "instrument_id": ["XSHG:600000"],
                    "end_date": [date(2025, 12, 31)],
                    "ann_date": [date(2026, 4, 1)],
                    "record_date": [prev_td],
                    "ex_date": [ex_td],
                    "pay_date": [ex_td],
                    "div_listdate": [None],
                    "cash_div_per_share": [0.50],
                    "bonus_ratio": [0.0],
                    "source": ["tushare"],
                }
            ),
        )

        report = run_layer1(
            store,
            ex_td,
            now_fn=lambda: datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        assert report.blocker_count == 1
        assert report.warning_count == 0
        ex_check = next(
            c for c in report.checks if c.check_id == "layer1_ex_dividend_consistency"
        )
        assert ex_check.severity == "blocker"
        sample_df = pd.read_csv(Path(ex_check.sample_uri or ""))
        assert sample_df["reason"].tolist() == ["missing_prev_day_adj_factor"]

    def test_trade_cal_anchors_coverage_ignores_stray_closed_day_and_flags_closed_bars(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        open_prior = [
            date(2026, 6, 29),
            date(2026, 6, 30),
            date(2026, 7, 1),
            date(2026, 7, 2),
            date(2026, 7, 3),
        ]
        closed_day = date(2026, 7, 4)  # Saturday (closed)
        td_target = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)

        cal_df = pd.DataFrame(
            {
                "exchange": ["XSHG"] * 7,
                "trade_date": [*open_prior, closed_day, td_target],
                "is_open": [True, True, True, True, True, False, True],
            }
        )
        store.write_canonical("trade_cal", cal_df)

        # Populate 4 of the 5 prior open days with 20 stocks (skip 2026-07-01 as missing session),
        # plus a stray 1-stock bar on the closed Saturday!
        for d in (open_prior[0], open_prior[1], open_prior[3], open_prior[4]):
            store.write_canonical("daily", _make_clean_daily_rows(d, count=20))
        store.write_canonical("daily", _make_clean_daily_rows(closed_day, count=1))
        # Target day has 18 stocks (10% drop vs true open-day mean 20, whereas diluted/stray
        # mean would have been lower and could hide the drop!)
        store.write_canonical("daily", _make_clean_daily_rows(td_target, count=18))

        report_open = run_layer1(store, td_target, now_fn=lambda: clock)
        assert report_open.status == "blocked"
        cov_check = next(c for c in report_open.checks if c.check_id == "layer1_coverage_drop")
        assert cov_check.severity == "blocker"
        cov_df = pd.read_csv(Path(cov_check.sample_uri or ""), keep_default_na=False)
        assert cov_df["prior_mean"].iloc[0] == pytest.approx(20.0)
        assert cov_df["instrument_id"].iloc[0] == ""

        # Missing prior open session 2026-07-01 is surfaced as a warning without diluting mean
        miss_check = next(
            c for c in report_open.checks if c.check_id == "layer1_prior_open_session_missing"
        )
        assert miss_check.severity == "warning"
        assert miss_check.affected_count == 1

        # Running Layer 1 directly on the closed Saturday with a stray bar flags trade_cal blocker
        report_closed = run_layer1(store, closed_day, now_fn=lambda: clock)
        assert report_closed.status == "blocked"
        cal_check = next(
            c for c in report_closed.checks if c.check_id == "layer1_trade_cal_open"
        )
        assert cal_check.severity == "blocker"


class TestLayer1CheckpointAvailability:
    """Seam 2b: source-agnostic Layer 1 visibility for skipped/failed limit/suspend sync."""

    @pytest.mark.parametrize("status", ["skipped", "failed"])
    def test_skipped_or_failed_limit_suspend_checkpoints_warn_and_persist_quality_log(
        self, tmp_path: Path, status: str
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(td, count=5))
        _seed_unit_factors(store, [td], 5)
        store.record_checkpoint(
            "stk_limit",
            td.isoformat(),
            status=status,  # type: ignore[arg-type]
            source=None,
            row_count=0,
            note="missing_policy=derive_in_backtest; tushare: [SOURCE_AUTH_FAILED] needs 5000 pts",
        )
        store.record_checkpoint(
            "suspend",
            td.isoformat(),
            status=status,  # type: ignore[arg-type]
            source=None,
            row_count=0,
            note="missing_policy=infer_missing_bar; tushare: [SOURCE_AUTH_FAILED] needs 5000 pts",
        )
        clock = datetime(2026, 7, 6, 15, 40, 0, tzinfo=SHANGHAI_TZ)
        report = run_layer1(
            store,
            td,
            sources_config=load_sources_config(),
            now_fn=lambda: clock,
        )
        assert report.status == "warning"
        assert report.blocker_count == 0
        assert report.warning_count == 2

        lim_check = next(
            c for c in report.checks if c.check_id == "layer1_stk_limit_availability"
        )
        sus_check = next(
            c for c in report.checks if c.check_id == "layer1_suspend_availability"
        )
        for check, dataset in ((lim_check, "stk_limit"), (sus_check, "suspend")):
            assert check.severity == "warning"
            assert check.affected_count == 5
            assert dataset in check.message
            assert status in check.message
            assert "SOURCE_AUTH_FAILED" in check.message
            assert check.sample_uri is not None
            sample_df = pd.read_csv(Path(check.sample_uri))
            row = sample_df.iloc[0]
            assert row["dataset"] == dataset
            assert row["status"] == status
            assert row["checkpoint_key"] == td.isoformat()
            assert int(row["active_instrument_count"]) == 5
            assert "SOURCE_AUTH_FAILED" in str(row["reason"])

        logs = store.read_quality_log_records(trade_date=td, layer="layer1")
        assert len(logs) == 1
        assert logs[0].status == "warning"
        assert logs[0].blocker_count == 0
        assert logs[0].warning_count == 2

    def test_completed_zero_row_suspend_is_legitimate_no_false_warning(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(td, count=5))
        _seed_unit_factors(store, [td], 5)
        store.record_checkpoint(
            "stk_limit",
            td.isoformat(),
            status="completed",
            source="tushare",
            row_count=5,
        )
        store.record_checkpoint(
            "suspend",
            td.isoformat(),
            status="completed",
            source="tushare",
            row_count=0,
        )
        report = run_layer1(
            store,
            td,
            sources_config=load_sources_config(),
            now_fn=lambda: datetime(2026, 7, 6, 15, 40, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "pass"
        assert report.warning_count == 0
        sus_check = next(
            c for c in report.checks if c.check_id == "layer1_suspend_availability"
        )
        assert sus_check.severity == "pass"
        assert "row_count=0" in sus_check.message
        logs = store.read_quality_log_records(trade_date=td, layer="layer1")
        assert len(logs) == 1
        assert logs[0].status == "pass"
        assert logs[0].warning_count == 0

    def test_normal_populated_limit_and_suspend_tables_pass_availability(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(td, count=3))
        _seed_unit_factors(store, [td], 3)
        store.write_canonical(
            "stk_limit",
            pd.DataFrame(
                {
                    "trade_date": [td, td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600002"],
                    "up_limit": [11.0, 11.55, 12.1],
                    "down_limit": [9.0, 9.45, 9.9],
                    "source": ["tushare"] * 3,
                }
            ),
        )
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                {
                    "trade_date": [td],
                    "instrument_id": ["XSHE:000001"],
                    "suspend_type": ["S"],
                    "source": ["tushare"],
                }
            ),
        )
        store.record_checkpoint(
            "stk_limit", td.isoformat(), status="completed", source="tushare", row_count=3
        )
        store.record_checkpoint(
            "suspend", td.isoformat(), status="completed", source="tushare", row_count=1
        )
        report = run_layer1(
            store,
            td,
            sources_config=load_sources_config(),
            now_fn=lambda: datetime(2026, 7, 6, 15, 40, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "pass"
        assert report.warning_count == 0
        assert all(
            c.severity != "warning"
            for c in report.checks
            if c.check_id.endswith("_availability")
        )

    def test_blocker_precedence_unchanged_when_availability_warning_also_present(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        bad_daily = _make_clean_daily_rows(td, count=3)
        bad_daily.loc[0, "high"] = float(bad_daily.loc[0, "close"]) - 0.5
        store.write_canonical("daily", bad_daily)
        store.record_checkpoint(
            "stk_limit",
            td.isoformat(),
            status="skipped",
            source=None,
            row_count=0,
            note="missing_policy=derive_in_backtest",
        )
        report = run_layer1(
            store,
            td,
            sources_config=load_sources_config(),
            now_fn=lambda: datetime(2026, 7, 6, 15, 40, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "blocked"
        assert report.blocker_count >= 1
        assert report.warning_count >= 1
        warn_check = next(
            c for c in report.checks if c.check_id == "layer1_stk_limit_availability"
        )
        assert warn_check.severity == "warning"
        logs = store.read_quality_log_records(trade_date=td, layer="layer1")
        assert logs[-1].status == "blocked"


class _FakeVerifySource:
    """Offline fake implementing the DataSource protocol for Layer 2 & Layer 3 tests."""

    def __init__(
        self,
        name: str,
        *,
        spot_df: pd.DataFrame | None = None,
        spot_error: Exception | None = None,
        daily_by_symbol: dict[str, pd.DataFrame] | None = None,
        symbol_error: Exception | None = None,
        adj_by_date: dict[date, pd.DataFrame] | None = None,
        adj_error: Exception | None = None,
    ) -> None:
        self.name = name
        self._spot_df = spot_df
        self._spot_error = spot_error
        self._daily_by_symbol = daily_by_symbol or {}
        self._symbol_error = symbol_error
        self._adj_by_date = adj_by_date
        self._adj_error = adj_error
        self.spot_calls: int = 0
        self.symbol_daily_queries: list[str] = []
        self.adj_date_queries: list[date] = []

    def _unsupported(self, endpoint: str) -> QuantError:
        return QuantError(
            code=SOURCE_UNSUPPORTED,
            message=f"{self.name} does not support {endpoint}",
        )

    def probe(self) -> dict[str, EndpointCapability]:
        return {}

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        raise self._unsupported("trade_cal")

    def fetch_stock_basic(self) -> pd.DataFrame:
        raise self._unsupported("stock_basic")

    def fetch_namechange(self) -> pd.DataFrame:
        raise self._unsupported("namechange")

    def fetch_daily_by_symbol(
        self, instrument_id: str, start: date, end: date
    ) -> pd.DataFrame:
        self.symbol_daily_queries.append(instrument_id)
        if self._symbol_error is not None:
            raise self._symbol_error
        df = self._daily_by_symbol.get(instrument_id)
        if df is None or df.empty:
            return pd.DataFrame(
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
        mask = (df["trade_date"] >= start) & (df["trade_date"] <= end)
        return df.loc[mask].reset_index(drop=True)

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("daily")

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        self.adj_date_queries.append(trade_date)
        if self._adj_error is not None:
            raise self._adj_error
        if self._adj_by_date is None:
            raise self._unsupported("adj_factor")
        df = self._adj_by_date.get(trade_date)
        if df is None:
            return pd.DataFrame(columns=["trade_date", "instrument_id", "adj_factor", "source"])
        return df.copy()

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("daily_basic")

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("stk_limit")

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("suspend")

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        raise self._unsupported("dividend")

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        raise self._unsupported("index_daily")

    def fetch_industry_map(self) -> pd.DataFrame:
        raise self._unsupported("industry_map")

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        self.spot_calls += 1
        if self._spot_error is not None:
            raise self._spot_error
        if self._spot_df is None:
            return pd.DataFrame(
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
        return self._spot_df.copy()


class TestLayer2SpotReconciliation:
    """Seam 3: Layer 2 post-close snapshot light reconciliation (multi-source fallback)."""

    def test_primary_verify_source_used_first_without_calling_fallback(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = _sources_config_with_routes(
            daily_verify=("fake_primary", "fake_secondary")
        )
        td = date(2026, 7, 6)
        canonical_df = _make_clean_daily_rows(td, count=4)
        store.write_canonical("daily", canonical_df)

        primary_df = canonical_df.assign(source="fake_primary")
        primary_src = _FakeVerifySource("fake_primary", spot_df=primary_df)
        secondary_src = _FakeVerifySource(
            "fake_secondary", spot_df=canonical_df.assign(source="fake_secondary")
        )
        assert isinstance(primary_src, DataSource)
        assert isinstance(secondary_src, DataSource)

        clock = datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ)
        report = run_layer2(
            store,
            td,
            sources={"fake_primary": primary_src, "fake_secondary": secondary_src},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )

        assert report.status == "pass"
        assert report.blocker_count == 0
        assert report.warning_count == 0
        assert primary_src.spot_calls == 1
        assert secondary_src.spot_calls == 0

        logs = store.read_quality_log_records(trade_date=td, layer="layer2")
        assert len(logs) == 1
        assert logs[0].status == "pass"
        assert logs[0].availability_basis == "observed"
        assert logs[0].available_at == clock

    def test_falls_back_on_empty_unsupported_unregistered_stale_or_not_ready(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = _sources_config_with_routes(
            daily_verify=("fake_primary", "fake_secondary")
        )
        td = date(2026, 7, 6)
        canonical_df = _make_clean_daily_rows(td, count=3)
        store.write_canonical("daily", canonical_df)
        secondary_df = canonical_df.assign(source="fake_secondary")
        clock = datetime(2026, 7, 6, 15, 40, 0, tzinfo=SHANGHAI_TZ)

        # Mode A: primary returns empty DataFrame
        primary_empty = _FakeVerifySource("fake_primary", spot_df=None)
        secondary_a = _FakeVerifySource("fake_secondary", spot_df=secondary_df)
        r_a = run_layer2(
            store,
            td,
            sources={"fake_primary": primary_empty, "fake_secondary": secondary_a},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_a.status == "pass"
        assert primary_empty.spot_calls == 1
        assert secondary_a.spot_calls == 1

        # Mode B: primary raises SOURCE_UNSUPPORTED
        primary_err = _FakeVerifySource(
            "fake_primary",
            spot_error=QuantError(code=SOURCE_UNSUPPORTED, message="offline"),
        )
        secondary_b = _FakeVerifySource("fake_secondary", spot_df=secondary_df)
        r_b = run_layer2(
            store,
            td,
            sources={"fake_primary": primary_err, "fake_secondary": secondary_b},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_b.status == "pass"
        assert primary_err.spot_calls == 1
        assert secondary_b.spot_calls == 1

        # Mode C: primary not registered at all
        secondary_c = _FakeVerifySource("fake_secondary", spot_df=secondary_df)
        r_c = run_layer2(
            store,
            td,
            sources={"fake_secondary": secondary_c},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_c.status == "pass"
        assert secondary_c.spot_calls == 1

        # Mode D: primary only has yesterday's snapshot (stale/wrong trade_date)
        stale_df = canonical_df.assign(trade_date=date(2026, 7, 3), source="fake_primary")
        primary_stale = _FakeVerifySource("fake_primary", spot_df=stale_df)
        secondary_d = _FakeVerifySource("fake_secondary", spot_df=secondary_df)
        r_d = run_layer2(
            store,
            td,
            sources={"fake_primary": primary_stale, "fake_secondary": secondary_d},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_d.status == "pass"
        assert primary_stale.spot_calls == 1
        assert secondary_d.spot_calls == 1

        # Mode E: primary raises SOURCE_DATA_NOT_READY
        primary_not_ready = _FakeVerifySource(
            "fake_primary",
            spot_error=QuantError(code=SOURCE_DATA_NOT_READY, message="not finalized"),
        )
        secondary_e = _FakeVerifySource("fake_secondary", spot_df=secondary_df)
        r_e = run_layer2(
            store,
            td,
            sources={
                "fake_primary": primary_not_ready,
                "fake_secondary": secondary_e,
            },
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_e.status == "pass"
        assert primary_not_ready.spot_calls == 1
        assert secondary_e.spot_calls == 1

    def test_close_mismatch_0_02_cny_writes_diff_report_and_raises_spot_mismatch(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        td = date(2026, 7, 6)
        canonical_df = _make_clean_daily_rows(td, count=3, base_price=10.0)
        # Set row 1 to 10.10 so 10.11 - 10.10 exercises IEEE-754 float boundary!
        canonical_df.loc[1, "close"] = 10.10
        vol_row1 = int(canonical_df.loc[1, "volume_shares"])
        canonical_df.loc[1, "turnover_cny"] = round(vol_row1 * 10.10, 2)
        store.write_canonical("daily", canonical_df)

        ak_df = canonical_df.assign(source="akshare")
        # Row 0: +0.02 CNY diff (> 0.01 tol) -> MUST flag
        ak_df.loc[0, "close"] = float(ak_df.loc[0, "close"]) + 0.02
        # Row 1: +0.01 CNY diff (== 0.01 tol) -> MUST pass
        ak_df.loc[1, "close"] = 10.11

        ak_src = _FakeVerifySource("akshare", spot_df=ak_df)
        clock = datetime(2026, 7, 6, 15, 45, 0, tzinfo=SHANGHAI_TZ)

        report = run_layer2(
            store,
            td,
            sources={"akshare": ak_src},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert report.status == "warning"
        assert report.warning_count >= 1
        close_check = next(
            c for c in report.checks if c.check_id == "layer2_spot_close_mismatch"
        )
        assert close_check.severity == "warning"
        assert close_check.affected_count == 1
        assert close_check.sample_uri is not None
        diff_path = Path(close_check.sample_uri)
        assert diff_path.name == "diff_report_20260706.csv"
        assert diff_path.is_file()
        diff_df = pd.read_csv(diff_path)
        assert diff_df["instrument_id"].tolist() == ["XSHG:600000"]
        assert diff_df["close_abs_diff"].iloc[0] == pytest.approx(0.02, abs=1e-6)

        with pytest.raises(QuantError) as exc_info:
            run_layer2(
                store,
                td,
                sources={"akshare": ak_src},
                sources_config=sources_cfg,
                now_fn=lambda: clock,
                raise_on_mismatch=True,
            )
        assert exc_info.value.code == DATA_SPOT_MISMATCH

        logs = store.read_quality_log_records(trade_date=td, layer="layer2")
        assert len(logs) == 2
        assert logs[-1].status == "warning"
        assert logs[-1].report_uri == str(diff_path)

    def test_turnover_dual_tolerance_or_rule(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        td = date(2026, 7, 6)
        canonical_df = _make_clean_daily_rows(td, count=3, base_price=10.0)
        # Stock 0 (small): canonical=5,000, spot=5,800 (abs_diff=800 <= 1000, rel=13.8%) -> PASS
        canonical_df.loc[0, "volume_shares"] = 500
        canonical_df.loc[0, "turnover_cny"] = 5_000.0
        # Stock 1 (large): canonical=100,000,000, spot=100,050,000 (rel=0.05% <= 0.1%) -> PASS
        canonical_df.loc[1, "volume_shares"] = 10_000_000
        canonical_df.loc[1, "turnover_cny"] = 100_000_000.0
        # Stock 2 (bad): canonical=10M, spot=10.05M (abs=50k > 1k AND rel=0.5% > 0.1%) -> FAIL
        canonical_df.loc[2, "volume_shares"] = 1_000_000
        canonical_df.loc[2, "turnover_cny"] = 10_000_000.0
        store.write_canonical("daily", canonical_df)

        spot_df = canonical_df.assign(source="akshare")
        spot_df.loc[0, "turnover_cny"] = 5_800.0
        spot_df.loc[1, "turnover_cny"] = 100_050_000.0
        spot_df.loc[2, "turnover_cny"] = 10_050_000.0

        report = run_layer2(
            store,
            td,
            sources={"akshare": _FakeVerifySource("akshare", spot_df=spot_df)},
            sources_config=sources_cfg,
            now_fn=lambda: datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        turn_check = next(
            c for c in report.checks if c.check_id == "layer2_spot_turnover_mismatch"
        )
        assert turn_check.severity == "warning"
        assert turn_check.affected_count == 1
        diff_df = pd.read_csv(Path(turn_check.sample_uri or ""))
        assert diff_df["instrument_id"].tolist() == ["XSHG:600002"]

    def test_all_verify_sources_unavailable_emits_warning_not_silent_pass(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = _sources_config_with_routes(
            daily_verify=("fake_primary", "fake_secondary")
        )
        td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(td, count=3))

        report = run_layer2(
            store,
            td,
            sources={
                "fake_primary": _FakeVerifySource("fake_primary", spot_df=None),
                "fake_secondary": _FakeVerifySource(
                    "fake_secondary",
                    spot_error=QuantError(code=SOURCE_UNSUPPORTED, message="down"),
                ),
            },
            sources_config=sources_cfg,
            now_fn=lambda: datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        assert any(
            c.check_id == "layer2_spot_source_unavailable" and c.severity == "warning"
            for c in report.checks
        )
        logs = store.read_quality_log_records(trade_date=td, layer="layer2")
        assert len(logs) == 1
        assert logs[0].status == "warning"

    def test_data_quality_blocker_propagates_without_silent_fallback(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = _sources_config_with_routes(
            daily_verify=("fake_primary", "fake_secondary")
        )
        td = date(2026, 7, 6)
        canonical_df = _make_clean_daily_rows(td, count=3)
        store.write_canonical("daily", canonical_df)

        tampered = _FakeVerifySource(
            "fake_primary",
            spot_error=QuantError(code=DATA_QUALITY_BLOCKER, message="sha256 mismatch"),
        )
        secondary_src = _FakeVerifySource(
            "fake_secondary", spot_df=canonical_df.assign(source="fake_secondary")
        )

        with pytest.raises(QuantError) as exc_info:
            run_layer2(
                store,
                td,
                sources={"fake_primary": tampered, "fake_secondary": secondary_src},
                sources_config=sources_cfg,
                now_fn=lambda: datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ),
            )
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert tampered.spot_calls == 1
        assert secondary_src.spot_calls == 0

    def test_layer2_missing_turnover_and_trade_date_columns_emit_warnings(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        td = date(2026, 7, 6)
        canonical_df = _make_clean_daily_rows(td, count=3)
        store.write_canonical("daily", canonical_df)

        # Snapshot intentionally lacks both turnover_cny and trade_date columns
        partial_spot = canonical_df[["instrument_id", "close"]].copy()
        report = run_layer2(
            store,
            td,
            sources={"akshare": _FakeVerifySource("akshare", spot_df=partial_spot)},
            sources_config=sources_cfg,
            now_fn=lambda: datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        warn_ids = {c.check_id for c in report.checks if c.severity == "warning"}
        assert "layer2_spot_missing_turnover_col" in warn_ids
        assert "layer2_spot_missing_trade_date_col" in warn_ids

    def test_layer2_low_overlap_warns_while_snapshot_excluding_bse_passes(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        td = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 15, 35, 0, tzinfo=SHANGHAI_TZ)

        non_bse_df = _make_clean_daily_rows(td, count=10)
        bse_df = _make_clean_daily_rows(td, count=2)
        bse_df["instrument_id"] = ["XBSE:430047", "XBSE:830799"]
        store.write_canonical("daily", pd.concat([non_bse_df, bse_df], ignore_index=True))

        # Case A: snapshot includes all 10 non-BSE stocks and omits 2 BSE stocks -> PASS
        snapshot_no_bse = non_bse_df.assign(source="akshare")
        r_ok = run_layer2(
            store,
            td,
            sources={"akshare": _FakeVerifySource("akshare", spot_df=snapshot_no_bse)},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_ok.status == "pass"

        # Case B: Snapshot only covers 4 of 10 non-BSE stocks (40% < 95%) -> warning
        snapshot_partial = non_bse_df.iloc[:4].assign(source="akshare")
        r_low = run_layer2(
            store,
            td,
            sources={"akshare": _FakeVerifySource("akshare", spot_df=snapshot_partial)},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert r_low.status == "warning"
        overlap_check = next(
            c for c in r_low.checks if c.check_id == "layer2_spot_low_overlap"
        )
        assert overlap_check.severity == "warning"
        assert overlap_check.affected_count == 6


class TestLayer3AnomalyReview:
    """Seam 4: Layer 3 on-demand return jump detection & base-invariant adj ratio review."""

    def test_compare_adj_ratios_is_base_period_invariant_under_10x_scaling(self) -> None:
        same = compare_adj_ratios(
            primary_adj_prev=1.20,
            primary_adj_curr=1.20 * 1.05263158,
            verify_adj_prev=12.0,
            verify_adj_curr=12.0 * 1.05263158,
            rel_tol=0.005,
        )
        assert same.is_consistent is True
        assert same.rel_diff is not None
        assert same.rel_diff < 1e-6

        diff = compare_adj_ratios(
            primary_adj_prev=1.20,
            primary_adj_curr=1.50,
            verify_adj_prev=12.0,
            verify_adj_curr=12.0,
            rel_tol=0.005,
        )
        assert diff.is_consistent is False
        assert diff.rel_diff == pytest.approx(0.25, abs=1e-6)

        bad_zero = compare_adj_ratios(
            primary_adj_prev=0.0,
            primary_adj_curr=1.0,
            verify_adj_prev=10.0,
            verify_adj_curr=10.0,
        )
        assert bad_zero.is_consistent is False

    def test_layer3_excludes_bse_and_ipo_first_5_sessions_and_queries_only_anomalies(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        cal_dates = [
            date(2026, 6, 29),  # session 1 for STAR 688999
            date(2026, 6, 30),  # session 1 for ChiNext 300999
            date(2026, 7, 1),
            date(2026, 7, 2),
            date(2026, 7, 3),  # prev_td
            date(2026, 7, 6),  # target_td (5th session for 300999; 6th session for 688999)
        ]
        prev_td = cal_dates[-2]
        td = cal_dates[-1]

        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                {
                    "exchange": ["XSHG"] * len(cal_dates),
                    "trade_date": cal_dates,
                    "is_open": [True] * len(cal_dates),
                }
            ),
        )
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                {
                    "instrument_id": [
                        "XSHG:600000",  # normal +5%
                        "XSHG:600001",  # main +30% jump -> ANOMALY (consistent w/ 10x adj)
                        "XBSE:430047",  # BSE +28% -> EXCLUDED
                        "XSHE:300999",  # IPO 5th session +40% -> EXCLUDED
                        "XSHG:688999",  # IPO 6th session -30% -> ANOMALY (fallback mismatch)
                    ],
                    "symbol": ["600000", "600001", "430047", "300999", "688999"],
                    "exchange": ["XSHG", "XSHG", "XBSE", "XSHE", "XSHG"],
                    "board": ["main", "main", "bse", "chinext", "star"],
                    "list_status": ["L", "L", "L", "L", "L"],
                    "list_date": [
                        date(2015, 1, 5),
                        date(2015, 1, 5),
                        date(2020, 1, 2),
                        date(2026, 6, 30),  # 5th session on 2026-07-06
                        date(2026, 6, 29),  # 6th session on 2026-07-06
                    ],
                    "delist_date": [None, None, None, None, None],
                }
            ),
        )

        def _bar(d: date, inst: str, close: float) -> dict[str, object]:
            return {
                "trade_date": d,
                "instrument_id": inst,
                "open": close,
                "high": round(close * 1.01, 4),
                "low": round(close * 0.99, 4),
                "close": close,
                "pre_close": close,
                "volume_shares": 100_000,
                "turnover_cny": round(100_000 * close, 2),
                "source": "tushare",
            }

        # Prev day: all at 10.00, adj = 2.0
        # Target day:
        #   600000: close 10.50, adj 2.0 -> +5% (normal)
        #   600001: close 10.00, adj 2.60 -> tr_r = (10*2.6)/(10*2.0) - 1 = +30% (anomaly!)
        #   430047: close 12.80, adj 2.0 -> +28% (BSE excluded)
        #   300999: close 14.00, adj 2.0 -> +40% (IPO session 5 excluded)
        #   688999: close  7.00, adj 2.0 -> -30% (IPO session 6 included -> anomaly!)
        daily_rows = [
            _bar(prev_td, "XSHG:600000", 10.00),
            _bar(prev_td, "XSHG:600001", 10.00),
            _bar(prev_td, "XBSE:430047", 10.00),
            _bar(prev_td, "XSHE:300999", 10.00),
            _bar(prev_td, "XSHG:688999", 10.00),
            _bar(td, "XSHG:600000", 10.50),
            _bar(td, "XSHG:600001", 10.00),
            _bar(td, "XBSE:430047", 12.80),
            _bar(td, "XSHE:300999", 14.00),
            _bar(td, "XSHG:688999", 7.00),
        ]
        store.write_canonical("daily", pd.DataFrame(daily_rows))

        adj_spec = [
            (prev_td, "XSHG:600000", 2.0),
            (prev_td, "XSHG:600001", 2.0),
            (prev_td, "XBSE:430047", 2.0),
            (prev_td, "XSHE:300999", 2.0),
            (prev_td, "XSHG:688999", 2.0),
            (td, "XSHG:600000", 2.0),
            (td, "XSHG:600001", 2.6),
            (td, "XBSE:430047", 2.0),
            (td, "XSHE:300999", 2.0),
            (td, "XSHG:688999", 2.0),
        ]
        adj_rows = [
            {
                "trade_date": d,
                "instrument_id": inst,
                "adj_factor": factor,
                "source": "tushare",
            }
            for d, inst, factor in adj_spec
        ]
        store.write_canonical("adj_factor", pd.DataFrame(adj_rows))

        # Fallback source:
        #   - 600001 matches raw close on both prev_td and td AND has 10x scaled adj (20 -> 26)
        #   - 688999 disagrees on raw close (7.50 vs 7.00) AND adj ratio (20->22 vs 2->2)
        fallback_src = _FakeVerifySource(
            "akshare",
            daily_by_symbol={
                "XSHG:600001": pd.DataFrame(
                    [_bar(prev_td, "XSHG:600001", 10.00), _bar(td, "XSHG:600001", 10.00)]
                ).assign(source="akshare"),
                "XSHG:688999": pd.DataFrame(
                    [_bar(prev_td, "XSHG:688999", 10.00), _bar(td, "XSHG:688999", 7.50)]
                ).assign(source="akshare"),
            },
            adj_by_date={
                prev_td: pd.DataFrame(
                    {
                        "trade_date": [prev_td, prev_td],
                        "instrument_id": ["XSHG:600001", "XSHG:688999"],
                        "adj_factor": [20.0, 20.0],
                        "source": ["akshare", "akshare"],
                    }
                ),
                td: pd.DataFrame(
                    {
                        "trade_date": [td, td],
                        "instrument_id": ["XSHG:600001", "XSHG:688999"],
                        "adj_factor": [26.0, 22.0],
                        "source": ["akshare", "akshare"],
                    }
                ),
            },
        )

        clock = datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ)
        report = run_layer3(
            store,
            td,
            sources={"akshare": fallback_src},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )

        # Fallback MUST be queried ONLY for the 2 anomalous symbols!
        assert set(fallback_src.symbol_daily_queries) == {"XSHG:600001", "XSHG:688999"}
        assert len(fallback_src.symbol_daily_queries) == 2

        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        assert jump_check.severity == "warning"
        assert jump_check.affected_count == 2
        assert jump_check.sample_uri is not None

        review_csv_path = Path(jump_check.sample_uri)
        assert review_csv_path.is_file()
        assert not review_csv_path.with_suffix(".json").exists()

        review_df = pd.read_csv(review_csv_path).set_index("instrument_id")
        assert set(review_df.index) == {"XSHG:600001", "XSHG:688999"}
        # 600001: 10x base-scaled adj_factor ratio matches!
        assert review_df.loc["XSHG:600001", "close_status"] == "consistent"
        assert review_df.loc["XSHG:600001", "adj_ratio_status"] == "consistent"
        assert review_df.loc["XSHG:600001", "review_conclusion"] == "verified_consistent"
        # 688999: raw close & adj ratio mismatch!
        assert review_df.loc["XSHG:688999", "close_status"] == "mismatch"
        assert review_df.loc["XSHG:688999", "adj_ratio_status"] == "mismatch"
        assert review_df.loc["XSHG:688999", "review_conclusion"] == "mismatch_detected"

        logs = store.read_quality_log_records(trade_date=td, layer="layer3")
        assert len(logs) == 1
        assert logs[0].status == "warning"
        assert logs[0].availability_basis == "observed"
        assert logs[0].available_at == clock
        assert logs[0].report_uri == str(review_csv_path)

    def test_layer3_clean_day_makes_zero_fallback_queries_and_passes(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(prev_td, count=3, base_price=10.0))
        store.write_canonical("daily", _make_clean_daily_rows(td, count=3, base_price=10.5))

        fallback_src = _FakeVerifySource("akshare")
        report = run_layer3(
            store,
            td,
            sources={"akshare": fallback_src},
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "pass"
        assert fallback_src.symbol_daily_queries == []
        assert fallback_src.adj_date_queries == []

        logs = store.read_quality_log_records(trade_date=td, layer="layer3")
        assert len(logs) == 1
        assert logs[0].status == "pass"
        assert logs[0].report_uri is None

    def test_layer3_handles_fallback_without_adj_factor_support_gracefully(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        df_prev = _make_clean_daily_rows(prev_td, count=2, base_price=10.0)
        df_curr = _make_clean_daily_rows(td, count=2, base_price=10.0)
        # Stock 0 jumps +35%
        df_curr.loc[0, "close"] = 13.50
        df_curr.loc[0, "high"] = 13.60
        df_curr.loc[0, "turnover_cny"] = round(int(df_curr.loc[0, "volume_shares"]) * 13.50, 2)
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, prev_td, td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600000", "XSHG:600001"],
                    "adj_factor": [1.5, 1.5, 1.5, 1.5],
                    "source": ["tushare"] * 4,
                }
            ),
        )

        # Fallback has daily_by_symbol; adj_by_date=None raises SOURCE_UNSUPPORTED on adj_factor
        fallback_src = _FakeVerifySource(
            "akshare",
            daily_by_symbol={
                "XSHG:600000": pd.concat(
                    [df_prev.iloc[[0]], df_curr.iloc[[0]]], ignore_index=True
                ).assign(source="akshare")
            },
            adj_by_date=None,
        )
        report = run_layer3(
            store,
            td,
            sources={"akshare": fallback_src},
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["instrument_id"].tolist() == ["XSHG:600000"]
        assert review_df["close_status"].iloc[0] == "consistent"
        assert review_df["adj_ratio_status"].iloc[0] == "unsupported_by_fallback"
        assert review_df["review_conclusion"].iloc[0] == "needs_manual_review"

    def test_layer3_primary_adj_missing_concludes_needs_manual_review(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        df_prev = _make_clean_daily_rows(prev_td, count=1, base_price=20.0)
        df_curr = _make_clean_daily_rows(td, count=1, base_price=10.0)  # -50% unadjusted split
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        # No adj_factor stored -> primary_adj_missing

        fallback_src = _FakeVerifySource(
            "akshare",
            daily_by_symbol={
                "XSHG:600000": pd.concat([df_prev, df_curr], ignore_index=True).assign(
                    source="akshare"
                )
            },
        )
        report = run_layer3(
            store,
            td,
            sources={"akshare": fallback_src},
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["close_status"].iloc[0] == "consistent"
        assert review_df["adj_ratio_status"].iloc[0] == "primary_adj_missing"
        assert review_df["review_conclusion"].iloc[0] == "needs_manual_review"

    def test_layer3_transient_rate_limit_is_fallback_unavailable_not_unsupported(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        df_prev = _make_clean_daily_rows(prev_td, count=1, base_price=10.0)
        df_curr = _make_clean_daily_rows(td, count=1, base_price=13.5)
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600000"],
                    "adj_factor": [1.0, 1.0],
                    "source": ["tushare", "tushare"],
                }
            ),
        )

        rate_limited_src = _FakeVerifySource(
            "akshare",
            daily_by_symbol={"XSHG:600000": df_curr.assign(source="akshare")},
            adj_error=QuantError(code=SOURCE_RATE_LIMITED, message="429 rate limited"),
        )
        report = run_layer3(
            store,
            td,
            sources={"akshare": rate_limited_src},
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["adj_ratio_status"].iloc[0] == "fallback_unavailable"
        assert review_df["review_conclusion"].iloc[0] == "needs_manual_review"

    def test_layer3_ipo_spanning_weekend_holiday_and_pre_listing_bar_not_suppressed(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        # Tue Jun 30 -> Wed Jul 1 -> Thu Jul 2 -> Fri Jul 3 -> (Sat/Sun + Mon Jul 6 holiday)
        # -> Tue Jul 7 (session 5, 7 natural days!) -> Wed Jul 8 (session 6)
        open_dates = [
            date(2026, 6, 30),  # session 1
            date(2026, 7, 1),   # session 2
            date(2026, 7, 2),   # session 3
            date(2026, 7, 3),   # session 4
            date(2026, 7, 7),   # session 5 (natural days since list_date = 7 > 5!)
            date(2026, 7, 8),   # session 6
        ]
        closed_dates = [date(2026, 7, 4), date(2026, 7, 5), date(2026, 7, 6)]
        store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                {
                    "exchange": ["XSHG"] * (len(open_dates) + len(closed_dates)),
                    "trade_date": [*open_dates, *closed_dates],
                    "is_open": [*([True] * len(open_dates)), *([False] * len(closed_dates))],
                }
            ),
        )
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                {
                    "instrument_id": ["XSHE:300888", "XSHG:600777"],
                    "symbol": ["300888", "600777"],
                    "exchange": ["XSHE", "XSHG"],
                    "board": ["chinext", "main"],
                    "list_status": ["L", "L"],
                    "list_date": [
                        date(2026, 6, 30),  # Tue IPO spanning weekend+holiday
                        date(2026, 7, 10),  # Corrupt pre-listing bar (list_date > trade_date)!
                    ],
                    "delist_date": [None, None],
                }
            ),
        )

        def _row(d: date, inst: str, close: float) -> dict[str, object]:
            return {
                "trade_date": d,
                "instrument_id": inst,
                "open": close,
                "high": round(close * 1.01, 4),
                "low": round(close * 0.99, 4),
                "close": close,
                "pre_close": close,
                "volume_shares": 100_000,
                "turnover_cny": round(100_000 * close, 2),
                "source": "tushare",
            }

        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    _row(date(2026, 7, 3), "XSHE:300888", 10.0),
                    _row(date(2026, 7, 3), "XSHG:600777", 10.0),
                    # Jul 7: 300888 jumps +40% on session 5 (excluded);
                    # 600777 pre-listing jumps +40% (must NOT be suppressed!)
                    _row(date(2026, 7, 7), "XSHE:300888", 14.0),
                    _row(date(2026, 7, 7), "XSHG:600777", 14.0),
                    # Jul 8: 300888 jumps +35% on session 6 (now included!)
                    _row(date(2026, 7, 8), "XSHE:300888", 18.9),
                ]
            ),
        )

        fb = _FakeVerifySource("akshare")
        r_s5 = run_layer3(
            store,
            date(2026, 7, 7),
            sources={"akshare": fb},
            now_fn=lambda: datetime(2026, 7, 7, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert r_s5.status == "warning"
        # 300888 (session 5) excluded; 600777 (pre-listing corrupt bar) MUST be surfaced!
        assert fb.symbol_daily_queries == ["XSHG:600777"]

        fb2 = _FakeVerifySource("akshare")
        r_s6 = run_layer3(
            store,
            date(2026, 7, 8),
            sources={"akshare": fb2},
            now_fn=lambda: datetime(2026, 7, 8, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert r_s6.status == "warning"
        assert fb2.symbol_daily_queries == ["XSHE:300888"]

    def test_layer3_verifies_prev_date_close_and_flags_corrupt_prev_close(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        # Canonical prev_td close is corrupted (7.0 instead of 10.0), causing a +42.8% jump
        df_prev_bad = _make_clean_daily_rows(prev_td, count=1, base_price=7.0)
        df_curr = _make_clean_daily_rows(td, count=1, base_price=10.0)
        store.write_canonical("daily", df_prev_bad)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600000"],
                    "adj_factor": [1.0, 1.0],
                    "source": ["tushare", "tushare"],
                }
            ),
        )

        # Fallback has true prev_td close=10.0 and curr close=10.0 (curr matches, prev mismatches!)
        df_prev_true = _make_clean_daily_rows(prev_td, count=1, base_price=10.0)
        fallback_src = _FakeVerifySource(
            "akshare",
            daily_by_symbol={
                "XSHG:600000": pd.concat([df_prev_true, df_curr], ignore_index=True).assign(
                    source="akshare"
                )
            },
            adj_by_date={
                prev_td: pd.DataFrame(
                    {
                        "trade_date": [prev_td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [10.0],
                        "source": ["akshare"],
                    }
                ),
                td: pd.DataFrame(
                    {
                        "trade_date": [td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [10.0],
                        "source": ["akshare"],
                    }
                ),
            },
        )
        report = run_layer3(
            store,
            td,
            sources={"akshare": fallback_src},
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["close_status"].iloc[0] == "mismatch"
        assert review_df["prev_close_abs_diff"].iloc[0] == pytest.approx(3.0, abs=1e-6)
        assert review_df["review_conclusion"].iloc[0] == "mismatch_detected"

    def test_layer3_partial_single_date_fallback_close_is_unavailable_not_consistent(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        df_prev = _make_clean_daily_rows(prev_td, count=1, base_price=10.0)
        df_curr = _make_clean_daily_rows(td, count=1, base_price=13.5)
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600000"],
                    "adj_factor": [1.0, 1.0],
                    "source": ["tushare", "tushare"],
                }
            ),
        )

        # Fallback only provides trade_date close (missing prev_td close) + matching adj ratio
        fallback_partial = _FakeVerifySource(
            "akshare",
            daily_by_symbol={"XSHG:600000": df_curr.assign(source="akshare")},
            adj_by_date={
                prev_td: pd.DataFrame(
                    {
                        "trade_date": [prev_td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [10.0],
                        "source": ["akshare"],
                    }
                ),
                td: pd.DataFrame(
                    {
                        "trade_date": [td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [10.0],
                        "source": ["akshare"],
                    }
                ),
            },
        )
        report = run_layer3(
            store,
            td,
            sources={"akshare": fallback_partial},
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["close_status"].iloc[0] == "fallback_unavailable"
        assert review_df["adj_ratio_status"].iloc[0] == "consistent"
        assert review_df["review_conclusion"].iloc[0] == "needs_manual_review"

    def test_layer3_combines_prev_date_and_trade_date_closes_across_two_fake_sources(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = _sources_config_with_routes(
            daily_fallback=("fake_curr", "fake_prev")
        )
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        df_prev = _make_clean_daily_rows(prev_td, count=1, base_price=10.0)
        df_curr = _make_clean_daily_rows(td, count=1, base_price=13.5)
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600000"],
                    "adj_factor": [1.0, 1.0],
                    "source": ["tushare", "tushare"],
                }
            ),
        )

        # fake_curr has ONLY today's (td) daily bar; fake_prev completes prev_td and adj_factor
        curr_partial = _FakeVerifySource(
            "fake_curr",
            daily_by_symbol={"XSHG:600000": df_curr.assign(source="fake_curr")},
            adj_by_date=None,
        )
        prev_source = _FakeVerifySource(
            "fake_prev",
            daily_by_symbol={"XSHG:600000": df_prev.assign(source="fake_prev")},
            adj_by_date={
                prev_td: pd.DataFrame(
                    {
                        "trade_date": [prev_td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [10.0],
                        "source": ["fake_prev"],
                    }
                ),
                td: pd.DataFrame(
                    {
                        "trade_date": [td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [10.0],
                        "source": ["fake_prev"],
                    }
                ),
            },
        )

        report = run_layer3(
            store,
            td,
            sources={"fake_curr": curr_partial, "fake_prev": prev_source},
            sources_config=sources_cfg,
            now_fn=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        assert report.status == "warning"
        jump_check = next(c for c in report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["verify_close"].iloc[0] == pytest.approx(13.5)
        assert review_df["verify_prev_close"].iloc[0] == pytest.approx(10.0)
        assert review_df["close_status"].iloc[0] == "consistent"
        assert review_df["adj_ratio_status"].iloc[0] == "consistent"
        assert review_df["review_conclusion"].iloc[0] == "verified_consistent"
        assert review_df["verify_source"].iloc[0] == "fake_curr,fake_prev"

    def test_check_date_orchestrates_all_layers_and_persists_logs(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        sources_cfg = load_sources_config()
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        store.write_canonical("daily", _make_clean_daily_rows(prev_td, count=4))
        curr_df = _make_clean_daily_rows(td, count=4)
        store.write_canonical("daily", curr_df)
        _seed_unit_factors(store, [prev_td, td], 4)

        verify_src = _FakeVerifySource("akshare", spot_df=curr_df.assign(source="akshare"))
        checker = DataQualityChecker(
            store,
            sources={"akshare": verify_src},
            sources_config=sources_cfg,
            now_fn=lambda: datetime(2026, 7, 6, 15, 45, 0, tzinfo=SHANGHAI_TZ),
        )
        reports = checker.check_date(td, run_layer2=True, run_layer3=True)
        assert [r.layer for r in reports] == ["layer1", "layer2", "layer3"]
        assert all(r.status == "pass" for r in reports)
        all_logs = store.read_quality_log_records(trade_date=td)
        assert {rec.layer for rec in all_logs} == {"layer1", "layer2", "layer3"}

    def test_layer2_and_layer3_fall_back_when_primary_raises_data_not_ready(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "store")
        sources_cfg = _sources_config_with_routes(
            daily_verify=("fake_primary", "akshare"),
            daily_fallback=("fake_primary", "akshare"),
        )

        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 15, 45, 0, tzinfo=SHANGHAI_TZ)

        df_prev = _make_clean_daily_rows(prev_td, count=2, base_price=10.0)
        df_curr = _make_clean_daily_rows(td, count=2, base_price=10.0)
        # Inject +35% jump on XSHG:600000 so Layer 3 triggers fallback verification
        df_curr.loc[0, "close"] = 13.50
        df_curr.loc[0, "high"] = 13.60
        df_curr.loc[0, "turnover_cny"] = round(int(df_curr.loc[0, "volume_shares"]) * 13.50, 2)
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, prev_td, td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600000", "XSHG:600001"],
                    "adj_factor": [1.0, 1.0, 1.0, 1.0],
                    "source": ["tushare"] * 4,
                }
            ),
        )

        # Primary provider raises SOURCE_DATA_NOT_READY for both snapshot and symbol fetches
        primary_not_ready = _FakeVerifySource(
            "fake_primary",
            spot_error=QuantError(code=SOURCE_DATA_NOT_READY, message="not finalized"),
            symbol_error=QuantError(code=SOURCE_DATA_NOT_READY, message="not finalized"),
        )
        ak_src = _FakeVerifySource(
            "akshare",
            spot_df=df_curr.assign(source="akshare"),
            daily_by_symbol={
                "XSHG:600000": pd.concat(
                    [df_prev.iloc[[0]], df_curr.iloc[[0]]], ignore_index=True
                ).assign(source="akshare")
            },
            adj_by_date={
                prev_td: pd.DataFrame(
                    {
                        "trade_date": [prev_td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [2.0],
                        "source": ["akshare"],
                    }
                ),
                td: pd.DataFrame(
                    {
                        "trade_date": [td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [2.0],
                        "source": ["akshare"],
                    }
                ),
            },
        )

        # Layer 2 must fall back from SOURCE_DATA_NOT_READY to AKShare and pass
        l2_report = run_layer2(
            store,
            td,
            sources={"fake_primary": primary_not_ready, "akshare": ak_src},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert l2_report.status == "pass"
        assert primary_not_ready.spot_calls == 1
        assert ak_src.spot_calls == 1

        # Layer 3 must fall back from SOURCE_DATA_NOT_READY to AKShare and verify consistent
        l3_report = run_layer3(
            store,
            td,
            sources={"fake_primary": primary_not_ready, "akshare": ak_src},
            sources_config=sources_cfg,
            now_fn=lambda: clock,
        )
        assert primary_not_ready.symbol_daily_queries == ["XSHG:600000"]
        assert l3_report.status == "warning"
        jump_check = next(c for c in l3_report.checks if c.check_id == "layer3_return_jump")
        review_df = pd.read_csv(Path(jump_check.sample_uri or ""))
        assert review_df["close_status"].iloc[0] == "consistent"
        assert review_df["adj_ratio_status"].iloc[0] == "consistent"
        assert review_df["review_conclusion"].iloc[0] == "verified_consistent"
        assert review_df["verify_source"].iloc[0] == "akshare"


# ---------------------------------------------------------------------------
# Phase 1.6 / T1.6.6 (#85) — Layer 1 Generation, Policy Fingerprint & report_uri
# ---------------------------------------------------------------------------


class TestPhase16QualityEvidencePersistence:
    """T1.6.6 (#85): Layer 1 persists generation/fingerprint/report_uri; Layer 2/3 NULL."""

    def test_layer1_persists_generation_policy_fingerprint_and_report_uri(
        self, tmp_path: Path
    ) -> None:
        from qw.core.config import QualityThresholdsConfig
        from qw.data.quality_evidence import policy_fingerprint

        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 16, 0, tzinfo=SHANGHAI_TZ)
        store.write_canonical("daily", _make_clean_daily_rows(td, count=2))
        _seed_unit_factors(store, [td], 2)
        expected_gen = store.current_generation("market", td)
        assert expected_gen == 2

        # Default thresholds
        rep_default = run_layer1(store, td, now_fn=lambda: clock)
        assert rep_default.status == "pass"
        assert rep_default.report_uri is None
        logs = store.read_quality_log_records(trade_date=td, layer="layer1", latest_only=True)
        assert len(logs) == 1
        assert logs[0].data_generation == expected_gen
        assert logs[0].policy_fingerprint == policy_fingerprint("market")
        assert logs[0].report_uri is None

        # Custom Layer 1 threshold changes persisted fingerprint
        custom_cfg = load_sources_config().model_copy(
            update={
                "quality": QualityThresholdsConfig(
                    coverage_drop_threshold=0.25,
                    adj_ratio_rel_tol=0.005,
                )
            }
        )
        rep_custom = DataQualityChecker(
            store,
            sources_config=custom_cfg,
            now_fn=lambda: clock,
        ).run_layer1(td)
        logs_custom = store.read_quality_log_records(
            trade_date=td, layer="layer1", latest_only=True
        )
        assert logs_custom[0].data_generation == expected_gen
        assert logs_custom[0].policy_fingerprint == policy_fingerprint("market", custom_cfg)
        assert logs_custom[0].policy_fingerprint != policy_fingerprint("market")
        assert rep_custom.report_uri is None

        # Anomaly run populates BOTH QualityReport.report_uri AND QualityLogRecord.report_uri
        bad_td = date(2026, 7, 7)
        bad_rows = _make_clean_daily_rows(bad_td, count=1)
        bad_rows.loc[0, "high"] = 1.0  # violates high >= low
        store.write_canonical("daily", bad_rows)
        rep_bad = run_layer1(
            store,
            bad_td,
            now_fn=lambda: datetime(2026, 7, 7, 16, 0, tzinfo=SHANGHAI_TZ),
        )
        assert rep_bad.status == "blocked"
        assert rep_bad.report_uri is not None and Path(rep_bad.report_uri).is_file()
        bad_logs = store.read_quality_log_records(
            trade_date=bad_td, layer="layer1", latest_only=True
        )
        assert bad_logs[0].report_uri == rep_bad.report_uri
        assert bad_logs[0].data_generation == store.current_generation("market", bad_td)

    def test_layer2_and_layer3_keep_generation_and_policy_fingerprint_null(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        prev_td = date(2026, 7, 3)
        td = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 16, 0, tzinfo=SHANGHAI_TZ)
        df_prev = _make_clean_daily_rows(prev_td, count=2, base_price=10.0)
        df_curr = _make_clean_daily_rows(td, count=2, base_price=10.0)
        df_curr.loc[0, "close"] = 13.5
        df_curr.loc[0, "high"] = 13.6
        df_curr.loc[0, "turnover_cny"] = round(int(df_curr.loc[0, "volume_shares"]) * 13.5, 2)
        store.write_canonical("daily", df_prev)
        store.write_canonical("daily", df_curr)
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                {
                    "trade_date": [prev_td, prev_td, td, td],
                    "instrument_id": ["XSHG:600000", "XSHG:600001", "XSHG:600000", "XSHG:600001"],
                    "adj_factor": [1.0, 1.0, 1.0, 1.0],
                    "source": ["tushare"] * 4,
                }
            ),
        )
        spot_df = df_curr[["trade_date", "instrument_id", "close"]].copy()
        ak_src = _FakeVerifySource(
            "akshare",
            spot_df=spot_df,
            daily_by_symbol={
                "XSHG:600000": pd.concat(
                    [df_prev.iloc[[0]], df_curr.iloc[[0]]], ignore_index=True
                ).assign(source="akshare")
            },
            adj_by_date={
                prev_td: pd.DataFrame(
                    {
                        "trade_date": [prev_td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.0],
                        "source": ["akshare"],
                    }
                ),
                td: pd.DataFrame(
                    {
                        "trade_date": [td],
                        "instrument_id": ["XSHG:600000"],
                        "adj_factor": [1.0],
                        "source": ["akshare"],
                    }
                ),
            },
        )
        l2 = run_layer2(store, td, sources={"akshare": ak_src}, now_fn=lambda: clock)
        assert l2.report_uri is None
        l2_logs = store.read_quality_log_records(trade_date=td, layer="layer2", latest_only=True)
        assert l2_logs[0].data_generation is None
        assert l2_logs[0].policy_fingerprint is None

        l3 = run_layer3(store, td, sources={"akshare": ak_src}, now_fn=lambda: clock)
        assert l3.report_uri is not None and Path(l3.report_uri).is_file()
        l3_logs = store.read_quality_log_records(trade_date=td, layer="layer3", latest_only=True)
        assert l3_logs[0].data_generation is None
        assert l3_logs[0].policy_fingerprint is None
        assert l3_logs[0].report_uri == l3.report_uri

    def test_layer1_fails_fast_on_corrupt_generation_registry(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        td = date(2026, 7, 6)
        clock = datetime(2026, 7, 6, 16, 0, tzinfo=SHANGHAI_TZ)
        store.write_canonical("daily", _make_clean_daily_rows(td, count=1))
        store.canonical_path("canonical_generations").write_bytes(b"corrupt")

        with pytest.raises(QuantError) as exc_info:
            run_layer1(store, td, now_fn=lambda: clock, persist_log=True)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER




