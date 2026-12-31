"""Offline PIT tests for local backward adjustment and open-to-open labels (p1 §3.3, §4)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pytest

from qw.core.errors import CFG_INVALID, QuantError
from qw.core.models import QualityLogRecord
from qw.core.run_log import SHANGHAI_TZ
from qw.data._pit_helpers import (
    is_full_day_suspended,
    is_intraday_suspended,
    is_open_suspended,
)
from qw.data.adjust import (
    UNAVAILABLE_DELISTED_BEFORE_ENTRY,
    UNAVAILABLE_DELISTED_NO_TERMINAL,
    UNAVAILABLE_ENTRY_ADJ_MISSING,
    UNAVAILABLE_ENTRY_NOT_TRADABLE,
    UNAVAILABLE_EXIT_ADJ_MISSING,
    UNAVAILABLE_EXIT_NOT_TRADABLE,
    UNAVAILABLE_EXIT_QA,
    UNAVAILABLE_TERMINAL_QA_BLOCKED,
    compute_holding_period_labels,
    compute_pit_adjusted_bars,
)
from qw.data.quality import DataQualityChecker
from qw.data.store import DataStore


def _seed_trade_cal(store: DataStore, start: date, end: date) -> list[date]:
    rows: list[dict[str, object]] = []
    open_dates: list[date] = []
    cursor = start
    while cursor <= end:
        is_open = cursor.weekday() < 5
        rows.append({"exchange": "XSHG", "trade_date": cursor, "is_open": is_open})
        if is_open:
            open_dates.append(cursor)
        cursor = date.fromordinal(cursor.toordinal() + 1)
    store.write_canonical("trade_cal", pd.DataFrame(rows))
    return open_dates


def _append_layer1_log(
    store: DataStore,
    trade_date: date,
    *,
    status: str = "pass",
    checked_at: datetime,
    available_at: datetime,
    basis: str = "estimated",
) -> None:
    store.append_quality_log(
        QualityLogRecord(
            trade_date=trade_date,
            layer="layer1",
            status=status,  # type: ignore[arg-type]
            blocker_count=1 if status == "blocked" else 0,
            warning_count=1 if status == "warning" else 0,
            checked_at=checked_at,
            available_at=available_at,
            availability_basis=basis,  # type: ignore[arg-type]
            report_uri=None,
        )
    )


@pytest.mark.parametrize(
    ("stype", "timing", "expected"),
    [
        ("S", None, (True, True, False)),
        ("S", "09:30-10:00", (False, True, True)),
        ("S", "14:00-14:30", (False, False, True)),
        ("S", "09:00-09:30", (False, False, True)),
        ("S", "14:00-14:30,09:30-10:00", (False, True, True)),
        ("S", "12:00-15:00,09:00-12:30", (True, True, False)),
        ("S", "09:30-11:30,13:00-15:00", (True, True, False)),
        ("S", "09:30-11:00,13:00-15:00", (False, True, True)),
        ("S", "09:30-15:00", (True, True, False)),
        ("S", "09:30-10:00,invalid", (True, True, False)),
        ("S", "14:30-14:00", (True, True, False)),
        ("R", "invalid", (False, False, False)),
    ],
)
def test_suspension_classification(
    stype: str, timing: str | None, expected: tuple[bool, bool, bool]
) -> None:
    assert (
        is_full_day_suspended(stype, timing),
        is_open_suspended(stype, timing),
        is_intraday_suspended(stype, timing),
    ) == expected


class TestPitAdjustedBars:
    """Seam: compute_pit_adjusted_bars ex-dividend hand math & zero future drift."""

    def test_ex_dividend_050_old_overnight_and_new_intraday_hand_verified(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 10))
        d0, d1, d2 = open_dates[0], open_dates[1], open_dates[2]
        inst = "XSHG:600001"
        adj_ex = 10.0 / 9.5  # Cash div 0.50 on prev_close 10.00 -> ex-ref 9.50

        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d0,
                        "instrument_id": inst,
                        "open": 9.90,
                        "high": 10.10,
                        "low": 9.85,
                        "close": 10.00,
                        "pre_close": 9.90,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_000_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "open": 9.60,
                        "high": 9.85,
                        "low": 9.55,
                        "close": 9.80,
                        "pre_close": 9.50,  # Ex-dividend reference price
                        "volume_shares": 1_200_000,
                        "turnover_cny": 11_640_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "open": 9.95,
                        "high": 10.20,
                        "low": 9.90,
                        "close": 10.10,
                        "pre_close": 9.80,
                        "volume_shares": 1_100_000,
                        "turnover_cny": 11_000_000.0,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d0,
                        "instrument_id": inst,
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "adj_factor": adj_ex,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "adj_factor": adj_ex,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "end_date": date(2023, 12, 31),
                        "ann_date": date(2024, 4, 20),
                        "record_date": d0,
                        "ex_date": d1,
                        "pay_date": d1,
                        "div_listdate": None,
                        "cash_div_per_share": 0.50,
                        "bonus_ratio": 0.0,
                        "source": "tushare",
                    }
                ]
            ),
        )

        bars = compute_pit_adjusted_bars(store, decision_date=d2).set_index("trade_date")
        assert list(bars.index) == [d0, d1, d2]

        # Ex-dividend pre_close continuity: tr_pre_close(d1) == tr_close(d0)
        assert abs(bars.loc[d1, "tr_pre_close"] - bars.loc[d0, "tr_close"]) < 1e-10

        # Old-position overnight return across ex-date:
        # 1 share worth 10.00 at d0 close receives 0.50 cash div reinvested at ex-ref 9.50 ->
        # (10.0 / 9.5) shares worth 9.60 at d1 open -> return = 9.60 / 9.50 - 1.
        overnight_ret = bars.loc[d1, "tr_open"] / bars.loc[d0, "tr_close"] - 1.0
        assert abs(overnight_ret - (9.60 / 9.50 - 1.0)) < 1e-10

        # New-position intraday return on ex-date (adj_factor cancels out): 9.80 / 9.60 - 1.
        intraday_ret = bars.loc[d1, "tr_close"] / bars.loc[d1, "tr_open"] - 1.0
        assert abs(intraday_ret - (9.80 / 9.60 - 1.0)) < 1e-10

        # New-position post-ex open-to-open return (d1 open -> d2 open): 9.95 / 9.60 - 1.
        post_ex_ret = bars.loc[d2, "tr_open"] / bars.loc[d1, "tr_open"] - 1.0
        assert abs(post_ex_ret - (9.95 / 9.60 - 1.0)) < 1e-10

    def test_future_price_adj_and_dividend_perturbation_zero_drift(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 17))
        d0, d1, d2, d3 = open_dates[0], open_dates[1], open_dates[2], open_dates[3]
        inst = "XSHG:600001"

        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": inst,
                        "open": 10.0 + idx,
                        "high": 10.5 + idx,
                        "low": 9.8 + idx,
                        "close": 10.2 + idx,
                        "pre_close": 10.0 + idx,
                        "volume_shares": 1_000_000,
                        "turnover_cny": (10.2 + idx) * 1_000_000,
                        "source": "tushare",
                    }
                    for idx, td in enumerate([d0, d1])
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": inst,
                        "adj_factor": 2.0,
                        "source": "tushare",
                    }
                    for td in (d0, d1)
                ]
            ),
        )

        baseline = compute_pit_adjusted_bars(store, decision_date=d1)
        assert baseline["trade_date"].tolist() == [d0, d1]

        # Perturb strictly future dates d2, d3 (> decision_date=d1) with split/dividend & prices
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "open": 5.0,
                        "high": 5.5,
                        "low": 4.9,
                        "close": 5.2,
                        "pre_close": 5.0,
                        "volume_shares": 2_000_000,
                        "turnover_cny": 10_400_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "open": 5.3,
                        "high": 5.6,
                        "low": 5.2,
                        "close": 5.5,
                        "pre_close": 5.2,
                        "volume_shares": 2_000_000,
                        "turnover_cny": 11_000_000.0,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "adj_factor": 4.4,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "adj_factor": 9.9,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "dividend",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "end_date": date(2023, 12, 31),
                        "ann_date": d1,
                        "record_date": d1,
                        "ex_date": d2,
                        "pay_date": d2,
                        "div_listdate": d2,
                        "cash_div_per_share": 1.0,
                        "bonus_ratio": 1.0,
                        "source": "tushare",
                    }
                ]
            ),
        )

        perturbed = compute_pit_adjusted_bars(store, decision_date=d1)
        pd.testing.assert_frame_equal(baseline, perturbed)

    def test_missing_null_nonpositive_adj_factor_and_null_volume_turnover_safe(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 17))
        d0, d1, d2, d3 = open_dates[:4]
        inst = "XSHG:600001"

        # d0: missing adj_factor; d1: null adj_factor; d2: <= 0 adj_factor;
        # d3: valid adj_factor but null volume_shares & NaN turnover_cny (C-5 guard).
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d0,
                        "instrument_id": inst,
                        "open": 10.0,
                        "high": 10.2,
                        "low": 9.8,
                        "close": 10.1,
                        "pre_close": 10.0,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_100_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "open": 10.1,
                        "high": 10.3,
                        "low": 9.9,
                        "close": 10.2,
                        "pre_close": 10.1,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_200_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "open": 10.2,
                        "high": 10.4,
                        "low": 10.0,
                        "close": 10.3,
                        "pre_close": 10.2,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_300_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "open": 10.3,
                        "high": 10.5,
                        "low": 10.1,
                        "close": 10.4,
                        "pre_close": 10.3,
                        "volume_shares": None,
                        "turnover_cny": float("nan"),
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "adj_factor": None,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "adj_factor": -1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "adj_factor": 2.0,
                        "source": "tushare",
                    },
                ]
            ),
        )

        bars = compute_pit_adjusted_bars(store, decision_date=d3).set_index("trade_date")
        assert list(bars.index) == [d0, d1, d2, d3]
        for bad_d in (d0, d1, d2):
            assert pd.isna(bars.loc[bad_d, "adj_factor"])
            assert pd.isna(bars.loc[bad_d, "tr_open"])
            assert pd.isna(bars.loc[bad_d, "tr_close"])

        assert bars.loc[d3, "tr_close"] == pytest.approx(20.8, rel=1e-12)
        assert pd.isna(bars.loc[d3, "volume_shares"])
        assert pd.isna(bars.loc[d3, "turnover_cny"])


class TestHoldingPeriodLabelsAndQualityLog:
    """Seam: open-to-open holding-period labels & quality_log label_available_time lookup."""

    def test_open_to_open_label_across_ex_div_and_quality_log_estimated_vs_observed(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 24))
        # decision_date = d0, entry_date = d1 (h=1 -> exit_date = d2; h=2 -> exit_date = d3)
        d0, d1, d2, d3 = open_dates[0], open_dates[1], open_dates[2], open_dates[3]
        inst = "XSHG:600001"
        adj_ex = 10.0 / 9.5  # Cash div 0.50 on ex_date=d2

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d0,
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
                        "trade_date": d0,
                        "instrument_id": inst,
                        "open": 9.80,
                        "high": 10.00,
                        "low": 9.75,
                        "close": 9.95,
                        "pre_close": 9.80,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 9_900_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "open": 10.00,
                        "high": 10.10,
                        "low": 9.90,
                        "close": 10.00,
                        "pre_close": 9.95,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_000_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "open": 9.60,
                        "high": 9.85,
                        "low": 9.55,
                        "close": 9.80,
                        "pre_close": 9.50,
                        "volume_shares": 1_200_000,
                        "turnover_cny": 11_640_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "open": 9.95,
                        "high": 10.10,
                        "low": 9.85,
                        "close": 10.00,
                        "pre_close": 9.80,
                        "volume_shares": 1_100_000,
                        "turnover_cny": 11_000_000.0,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d0,
                        "instrument_id": inst,
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "adj_factor": adj_ex,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "adj_factor": adj_ex,
                        "source": "tushare",
                    },
                ]
            ),
        )

        # Historical backfill ("estimated") on d2 with status="warning" (must STILL be usable!)
        avail_d2 = datetime(d2.year, d2.month, d2.day, 16, 30, 0, tzinfo=SHANGHAI_TZ)
        _append_layer1_log(
            store,
            d2,
            status="warning",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=avail_d2,
            basis="estimated",
        )
        # Same-day live ("observed") on d3 with status="pass"
        avail_d3 = datetime(d3.year, d3.month, d3.day, 15, 18, 0, tzinfo=SHANGHAI_TZ)
        _append_layer1_log(
            store,
            d3,
            status="pass",
            checked_at=avail_d3,
            available_at=avail_d3,
            basis="observed",
        )

        # h=1: entry=d1 (raw_open=10.0, adj=1.0), exit=d2 (raw_open=9.60, adj=10.0/9.5)
        lbl1 = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert len(lbl1) == 1
        row1 = lbl1.iloc[0]
        assert row1["decision_date"] == d0
        assert row1["instrument_id"] == inst
        assert row1["entry_date"] == d1
        assert row1["exit_date"] == d2
        assert row1["terminal_date"] == d2
        assert row1["status"] == "ok"
        assert row1["unavailable_reason"] is None
        expected_ret_1 = (9.60 * adj_ex) / (10.00 * 1.0) - 1.0  # == 9.60 / 9.50 - 1
        assert abs(float(row1["gross_return"]) - expected_ret_1) < 1e-10
        assert row1["label_available_time"] == avail_d2
        assert row1["availability_basis"] == "estimated"

        # h=2: entry=d1 -> exit=d3 (observed)
        lbl2 = compute_holding_period_labels(store, decision_date=d0, holding_sessions=2)
        row2 = lbl2.iloc[0]
        assert row2["exit_date"] == d3
        assert row2["status"] == "ok"
        expected_ret_2 = (9.95 * adj_ex) / (10.00 * 1.0) - 1.0
        assert abs(float(row2["gross_return"]) - expected_ret_2) < 1e-10
        assert row2["label_available_time"] == avail_d3
        assert row2["availability_basis"] == "observed"

    def test_missing_or_blocked_exit_date_qa_marks_unavailable_and_uses_latest_record(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 17))
        d0, d1, d2 = open_dates[0], open_dates[1], open_dates[2]
        inst = "XSHG:600001"

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d0,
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
                        "trade_date": td,
                        "instrument_id": inst,
                        "open": 10.0 + i,
                        "high": 10.5 + i,
                        "low": 9.5 + i,
                        "close": 10.2 + i,
                        "pre_close": 10.0 + i,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_000_000.0,
                        "source": "tushare",
                    }
                    for i, td in enumerate([d0, d1, d2])
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": inst,
                        "adj_factor": 1.0,
                        "source": "tushare",
                    }
                    for td in [d0, d1, d2]
                ]
            ),
        )

        # 1. No Layer 1 record for d2 (even if Layer 2 passed!) -> unavailable, NEVER 0 or dropped
        store.append_quality_log(
            QualityLogRecord(
                trade_date=d2,
                layer="layer2",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=datetime(d2.year, d2.month, d2.day, 15, 35, 0, tzinfo=SHANGHAI_TZ),
                available_at=datetime(d2.year, d2.month, d2.day, 15, 35, 0, tzinfo=SHANGHAI_TZ),
                availability_basis="observed",
                report_uri=None,
            )
        )
        lbl_missing = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert len(lbl_missing) == 1
        r_miss = lbl_missing.iloc[0]
        assert r_miss["status"] == "unavailable"
        assert r_miss["unavailable_reason"] == UNAVAILABLE_EXIT_QA
        assert pd.isna(r_miss["gross_return"])
        assert pd.isna(r_miss["label_available_time"])
        assert r_miss["availability_basis"] is None

        # 2. Layer 1 record with status="blocked" -> unavailable
        _append_layer1_log(
            store,
            d2,
            status="blocked",
            checked_at=datetime(d2.year, d2.month, d2.day, 15, 10, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d2.year, d2.month, d2.day, 15, 10, 0, tzinfo=SHANGHAI_TZ),
            basis="observed",
        )
        lbl_blocked = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert len(lbl_blocked) == 1
        assert lbl_blocked.iloc[0]["status"] == "unavailable"
        assert lbl_blocked.iloc[0]["unavailable_reason"] == UNAVAILABLE_EXIT_QA
        assert pd.isna(lbl_blocked.iloc[0]["gross_return"])

        # 3. Later Layer 1 re-check passes -> latest checked_at wins -> status="ok"!
        avail_pass = datetime(d2.year, d2.month, d2.day, 15, 25, 0, tzinfo=SHANGHAI_TZ)
        _append_layer1_log(
            store,
            d2,
            status="pass",
            checked_at=avail_pass,
            available_at=avail_pass,
            basis="observed",
        )
        lbl_pass = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert lbl_pass.iloc[0]["status"] == "ok"
        assert lbl_pass.iloc[0]["label_available_time"] == avail_pass
        assert abs(float(lbl_pass.iloc[0]["gross_return"]) - (12.0 / 11.0 - 1.0)) < 1e-10

        # 4. Even later Layer 1 audit blocks d2 again -> latest checked_at wins -> unavailable!
        _append_layer1_log(
            store,
            d2,
            status="blocked",
            checked_at=datetime(d2.year, d2.month, d2.day, 16, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d2.year, d2.month, d2.day, 16, 0, 0, tzinfo=SHANGHAI_TZ),
            basis="observed",
        )
        lbl_reblocked = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert lbl_reblocked.iloc[0]["status"] == "unavailable"
        assert lbl_reblocked.iloc[0]["unavailable_reason"] == UNAVAILABLE_EXIT_QA
        assert pd.isna(lbl_reblocked.iloc[0]["gross_return"])


class TestTerminalValuePolicyDelistingAndSuspension:
    """Seam: delisted_early, stale_suspended (>=20 sessions), short suspend, and missing entry."""

    def test_early_delisting_uses_last_tr_close_and_respects_terminal_qa(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 31))
        # decision=d0, entry=d1, h=5 -> exit=d6
        # XSHE:000001 delists on d4 (last traded day d3); XSHE:000002 delists on d1 (before entry)
        # XSHG:600001 trades normally through d6
        d0, d1, d2, d3, d4, d5, d6 = open_dates[:7]

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHE:000001",
                        "symbol": "000001",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "D",
                        "list_date": d0,
                        "delist_date": d4,
                    },
                    {
                        "instrument_id": "XSHE:000002",
                        "symbol": "000002",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "D",
                        "list_date": d0,
                        "delist_date": d1,  # Delisted on entry_date -> cannot enter
                    },
                    {
                        "instrument_id": "XSHG:600001",
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d0,
                        "delist_date": None,
                    },
                ]
            ),
        )

        # 000001: enters at d1 open=10.0 (adj=1.0 -> tr_open=10.0),
        # last traded d3 close=4.0 (adj=1.5 -> tr_close=6.0).
        # Expected delisted_early gross_return = 6.0 / 10.0 - 1.0 = -0.40.
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHE:000001",
                        "open": 10.0,
                        "high": 10.2,
                        "low": 9.0,
                        "close": 9.5,
                        "pre_close": 10.0,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 9_500_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": "XSHE:000001",
                        "open": 8.0,
                        "high": 8.0,
                        "low": 7.0,
                        "close": 7.0,
                        "pre_close": 9.5,
                        "volume_shares": 800_000,
                        "turnover_cny": 5_800_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": "XSHE:000001",
                        "open": 5.0,
                        "high": 5.0,
                        "low": 4.0,
                        "close": 4.0,
                        "pre_close": 7.0,
                        "volume_shares": 600_000,
                        "turnover_cny": 2_600_000.0,
                        "source": "tushare",
                    },
                    *[
                        {
                            "trade_date": td,
                            "instrument_id": "XSHG:600001",
                            "open": 20.0 + i,
                            "high": 20.5 + i,
                            "low": 19.5 + i,
                            "close": 20.2 + i,
                            "pre_close": 20.0 + i,
                            "volume_shares": 1_000_000,
                            "turnover_cny": 20_000_000.0,
                            "source": "tushare",
                        }
                        for i, td in enumerate([d0, d1, d2, d3, d4, d5, d6])
                    ],
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHE:000001",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": "XSHE:000001",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": "XSHE:000001",
                        "adj_factor": 1.5,
                        "source": "tushare",
                    },
                    *[
                        {
                            "trade_date": td,
                            "instrument_id": "XSHG:600001",
                            "adj_factor": 1.0,
                            "source": "tushare",
                        }
                        for td in [d0, d1, d2, d3, d4, d5, d6]
                    ],
                ]
            ),
        )

        avail_d6 = datetime(d6.year, d6.month, d6.day, 16, 30, 0, tzinfo=SHANGHAI_TZ)
        _append_layer1_log(
            store,
            d6,
            status="pass",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=avail_d6,
            basis="estimated",
        )

        lbl = compute_holding_period_labels(store, decision_date=d0, holding_sessions=5)
        # All 3 in_research instruments on d0 must be preserved (never silently dropped!)
        assert lbl["instrument_id"].tolist() == ["XSHE:000001", "XSHE:000002", "XSHG:600001"]
        by_id = lbl.set_index("instrument_id")

        assert by_id.loc["XSHE:000001", "status"] == "delisted_early"
        assert by_id.loc["XSHE:000001", "terminal_date"] == d3
        assert abs(float(by_id.loc["XSHE:000001", "gross_return"]) - (-0.40)) < 1e-10
        assert by_id.loc["XSHE:000001", "label_available_time"] == avail_d6
        assert by_id.loc["XSHE:000001", "availability_basis"] == "estimated"

        assert by_id.loc["XSHE:000002", "status"] == "unavailable"
        assert by_id.loc["XSHE:000002", "unavailable_reason"] == UNAVAILABLE_DELISTED_BEFORE_ENTRY
        assert pd.isna(by_id.loc["XSHE:000002", "gross_return"])

        assert by_id.loc["XSHG:600001", "status"] == "ok"
        assert abs(float(by_id.loc["XSHG:600001", "gross_return"]) - (26.0 / 21.0 - 1.0)) < 1e-10

        # If terminal_date d3 has a blocked Layer 1 QA record, 000001 must become unavailable!
        _append_layer1_log(
            store,
            d3,
            status="blocked",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d3.year, d3.month, d3.day, 16, 30, 0, tzinfo=SHANGHAI_TZ),
            basis="estimated",
        )
        lbl_term_blocked = compute_holding_period_labels(
            store, decision_date=d0, holding_sessions=5
        ).set_index("instrument_id")
        assert lbl_term_blocked.loc["XSHE:000001", "status"] == "unavailable"
        assert (
            lbl_term_blocked.loc["XSHE:000001", "unavailable_reason"]
            == UNAVAILABLE_TERMINAL_QA_BLOCKED
        )
        assert pd.isna(lbl_term_blocked.loc["XSHE:000001", "gross_return"])
        assert lbl_term_blocked.loc["XSHG:600001", "status"] == "ok"

    def test_long_suspension_20_sessions_vs_short_19_sessions_and_untradable_entry(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 2, 29))
        # decision = open_dates[0], entry = open_dates[1], h = 22 -> exit = open_dates[23]
        d0 = open_dates[0]
        exit_d = open_dates[23]

        # 3 stocks:
        # XSHG:600001: trades on open_dates[1..3] (last_traded=open_dates[3]), then suspended for
        #              open_dates[4..23] = exactly 20 consecutive open sessions -> stale_suspended!
        # XSHG:600002: trades on open_dates[1..4] (last_traded=open_dates[4]), then suspended for
        #              open_dates[5..23] = 19 consecutive open sessions (< 20) -> unavailable!
        # XSHG:600003: suspended on entry_date (missing bar) -> unavailable (entry_not_tradable)!
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": f"XSHG:60000{i}",
                        "symbol": f"60000{i}",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d0,
                        "delist_date": None,
                    }
                    for i in (1, 2, 3)
                ]
            ),
        )

        daily_rows: list[dict[str, object]] = []
        adj_rows: list[dict[str, object]] = []

        # 600001 trades on entry_d (open=10.0) .. open_dates[3] (close=11.5)
        for td, op, cl in [
            (open_dates[1], 10.0, 10.4),
            (open_dates[2], 10.5, 11.0),
            (open_dates[3], 11.1, 11.5),
        ]:
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600001",
                    "open": op,
                    "high": cl + 0.1,
                    "low": op - 0.1,
                    "close": cl,
                    "pre_close": op,
                    "volume_shares": 1_000_000,
                    "turnover_cny": cl * 1_000_000,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600001",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            )

        # 600002 trades on open_dates[1..4], missing open_dates[5..23] (19 sessions)
        for td in open_dates[1:5]:
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600002",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 1_000_000,
                    "turnover_cny": 10_200_000.0,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600002",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            )

        # 600003 has bar on d0 and exit_d, but NOT on entry_d -> entry_not_tradable
        for td in (d0, exit_d):
            daily_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600003",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 1_000_000,
                    "turnover_cny": 10_200_000.0,
                    "source": "tushare",
                }
            )
            adj_rows.append(
                {
                    "trade_date": td,
                    "instrument_id": "XSHG:600003",
                    "adj_factor": 1.0,
                    "source": "tushare",
                }
            )

        store.write_canonical("daily", pd.DataFrame(daily_rows))
        store.write_canonical("adj_factor", pd.DataFrame(adj_rows))

        avail_exit = datetime(exit_d.year, exit_d.month, exit_d.day, 16, 30, 0, tzinfo=SHANGHAI_TZ)
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": open_dates[i],
                        "instrument_id": inst,
                        "suspend_type": "S",
                        "suspend_timing": "09:30-10:00",
                        "source": "tushare",
                    }
                    for i, inst in [(3, "XSHG:600001"), (4, "XSHG:600002")]
                ]
            ),
        )
        _append_layer1_log(
            store,
            exit_d,
            status="pass",
            checked_at=datetime(2024, 3, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=avail_exit,
            basis="estimated",
        )

        lbl = compute_holding_period_labels(
            store, decision_date=d0, holding_sessions=22, long_suspend_sessions=20
        )
        assert lbl["instrument_id"].tolist() == ["XSHG:600001", "XSHG:600002", "XSHG:600003"]
        by_id = lbl.set_index("instrument_id")

        # 600001: the opening halt on day 3 does not disqualify its traded close of 11.5.
        assert by_id.loc["XSHG:600001", "status"] == "stale_suspended"
        assert by_id.loc["XSHG:600001", "terminal_date"] == open_dates[3]
        assert abs(float(by_id.loc["XSHG:600001", "gross_return"]) - (11.5 / 10.0 - 1.0)) < 1e-10
        assert by_id.loc["XSHG:600001", "label_available_time"] == avail_exit
        assert by_id.loc["XSHG:600001", "availability_basis"] == "estimated"

        # 600002: the opening halt on day 4 doesn't extend the suspension streak to 20 days.
        assert by_id.loc["XSHG:600002", "status"] == "unavailable"
        assert by_id.loc["XSHG:600002", "unavailable_reason"] == UNAVAILABLE_EXIT_NOT_TRADABLE
        assert pd.isna(by_id.loc["XSHG:600002", "gross_return"])
        assert pd.isna(by_id.loc["XSHG:600002", "label_available_time"])

        # 600003: entry unavailable -> unavailable, NOT 0.0, NOT dropped
        assert by_id.loc["XSHG:600003", "status"] == "unavailable"
        assert by_id.loc["XSHG:600003", "unavailable_reason"] == UNAVAILABLE_ENTRY_NOT_TRADABLE
        assert pd.isna(by_id.loc["XSHG:600003", "gross_return"])

    def test_invalid_holding_sessions_or_non_trading_decision_date_raises_cfg_invalid(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 17))

        with pytest.raises(QuantError) as exc_h:
            compute_holding_period_labels(store, decision_date=date(2024, 5, 6), holding_sessions=0)
        assert exc_h.value.code == CFG_INVALID

        with pytest.raises(QuantError) as exc_d:
            compute_holding_period_labels(
                store, decision_date=date(2024, 5, 11), holding_sessions=1
            )
        assert exc_d.value.code == CFG_INVALID

    def test_delisted_early_missing_terminal_adj_does_not_fallback_to_stale_day(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 20))
        d0, d1, d2, d3, d4 = open_dates[:5]
        inst = "XSHE:000001"

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "symbol": "000001",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "D",
                        "list_date": d0,
                        "delist_date": d3,
                    }
                ]
            ),
        )
        # Traded on d1 (open=10.0) and d2 (crash close=4.0), but adj_factor missing on d2!
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "open": 10.0,
                        "high": 10.2,
                        "low": 9.8,
                        "close": 10.0,
                        "pre_close": 10.0,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_000_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "open": 5.0,
                        "high": 5.0,
                        "low": 4.0,
                        "close": 4.0,
                        "pre_close": 10.0,
                        "volume_shares": 500_000,
                        "turnover_cny": 2_200_000.0,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [{"trade_date": d1, "instrument_id": inst, "adj_factor": 1.0, "source": "tushare"}]
            ),
        )
        _append_layer1_log(
            store,
            d4,
            status="pass",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d4.year, d4.month, d4.day, 16, 30, 0, tzinfo=SHANGHAI_TZ),
            basis="estimated",
        )

        # Must mark unavailable rather than silently falling back to d1's stale close (10.0)!
        lbl = compute_holding_period_labels(store, decision_date=d0, holding_sessions=3)
        assert lbl.iloc[0]["status"] == "unavailable"
        assert lbl.iloc[0]["unavailable_reason"] == UNAVAILABLE_DELISTED_NO_TERMINAL
        assert pd.isna(lbl.iloc[0]["gross_return"])

    def test_integration_with_real_layer1_quality_checker_and_post_exit_invariance(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 20))
        d0, d1, d2, d3 = open_dates[:4]
        inst = "XSHG:600001"

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d0,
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
                        "trade_date": td,
                        "instrument_id": inst,
                        "open": 10.0 + i,
                        "high": 10.5 + i,
                        "low": 9.8 + i,
                        "close": 10.2 + i,
                        "pre_close": 9.2 + i if i else None,
                        "volume_shares": 1_000_000,
                        "turnover_cny": (10.2 + i) * 1_000_000,
                        "source": "tushare",
                    }
                    for i, td in enumerate([d0, d1, d2])
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": inst,
                        "adj_factor": 1.0,
                        "source": "tushare",
                    }
                    for td in [d0, d1, d2]
                ]
            ),
        )

        # Run real Layer 1 checker in historical backfill mode (checked_at > d2 -> estimated 16:30)
        checker = DataQualityChecker(
            store,
            now_fn=lambda: datetime(2024, 6, 1, 9, 0, 0, tzinfo=SHANGHAI_TZ),
        )
        report = checker.run_layer1(d2)
        assert report.status == "pass"

        baseline = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert baseline.iloc[0]["status"] == "ok"
        assert baseline.iloc[0]["availability_basis"] == "estimated"
        assert baseline.iloc[0]["label_available_time"] == datetime(
            d2.year, d2.month, d2.day, 16, 30, 0, tzinfo=SHANGHAI_TZ
        )

        # Perturb data strictly after exit_date (d3 > d2) -> zero drift on labels
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "open": 999.0,
                        "high": 1000.0,
                        "low": 998.0,
                        "close": 999.0,
                        "pre_close": 12.2,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 999_000_000.0,
                        "source": "tushare",
                    }
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [{"trade_date": d3, "instrument_id": inst, "adj_factor": 50.0, "source": "tushare"}]
            ),
        )

        perturbed = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        pd.testing.assert_frame_equal(baseline, perturbed)

    def test_empty_in_research_with_populated_stock_basic_does_not_leak_stray_daily(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 20))
        d0, d1, d2 = open_dates[:3]

        # stock_basic is populated, but NO stock is in_research on d0 (all future IPOs / delisted).
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600999",
                        "symbol": "600999",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d2,  # Future IPO relative to d0
                        "delist_date": None,
                    },
                    {
                        "instrument_id": "XSHE:000999",
                        "symbol": "000999",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "D",
                        "list_date": date(2020, 1, 2),
                        "delist_date": d0,  # Already delisted on d0
                    },
                ]
            ),
        )
        # Stray daily bar on d0/d1/d2 for already-delisted stock
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": "XSHE:000999",
                        "open": 1.0,
                        "high": 1.1,
                        "low": 0.9,
                        "close": 1.0,
                        "pre_close": 1.0,
                        "volume_shares": 100_000,
                        "turnover_cny": 100_000.0,
                        "source": "tushare",
                    }
                    for td in (d0, d1, d2)
                ]
            ),
        )
        _append_layer1_log(
            store,
            d2,
            status="pass",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d2.year, d2.month, d2.day, 16, 30, 0, tzinfo=SHANGHAI_TZ),
            basis="estimated",
        )

        lbl = compute_holding_period_labels(store, decision_date=d0, holding_sessions=1)
        assert lbl.empty

    @pytest.mark.parametrize(
        ("entry_halt", "exit_halt", "reason"),
        [
            ("14:00-14:30", "14:00-14:30", None),
            ("09:30-10:00", "14:00-14:30", UNAVAILABLE_ENTRY_NOT_TRADABLE),
            ("14:00-14:30", "09:30-10:00", UNAVAILABLE_EXIT_NOT_TRADABLE),
            ("14:00-14:30", "invalid", UNAVAILABLE_EXIT_NOT_TRADABLE),
        ],
    )
    def test_entry_exit_adj_missing_exit_out_of_calendar_and_suspend_timing(
        self, tmp_path: Path, entry_halt: str, exit_halt: str, reason: str | None
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 10))
        d0, d1, d2 = open_dates[0], open_dates[1], open_dates[2]

        # exit_date beyond calendar bounds -> QuantError(code=CFG_INVALID)
        with pytest.raises(QuantError) as exc_oob:
            compute_holding_period_labels(store, decision_date=d0, holding_sessions=20)
        assert exc_oob.value.code == CFG_INVALID

        # 4 stocks:
        # 600001: missing entry adj_factor -> entry_adj_factor_missing
        # 600002: missing exit adj_factor -> exit_adj_factor_missing
        # 600003: suspend_type='S' on entry_date despite daily bar -> entry_not_tradable
        # 600004: entry and exit depend on whether the intervals cover the open.
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": f"XSHG:60000{i}",
                        "symbol": f"60000{i}",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": d0,
                        "delist_date": None,
                    }
                    for i in (1, 2, 3, 4)
                ]
            ),
        )
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": f"XSHG:60000{i}",
                        "open": 10.0 if td == d1 else 11.0,
                        "high": 11.5,
                        "low": 9.5,
                        "close": 10.5,
                        "pre_close": 10.0,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 10_500_000.0,
                        "source": "tushare",
                    }
                    for i in (1, 2, 3, 4)
                    for td in (d1, d2)
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d2,
                        "instrument_id": "XSHG:600001",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600002",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600003",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": "XSHG:600003",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600004",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": "XSHG:600004",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600003",
                        "suspend_type": "S",
                        "source": "tushare",
                    },
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600004",
                        "suspend_type": "S",
                        "suspend_timing": entry_halt,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": "XSHG:600004",
                        "suspend_type": "S",
                        "suspend_timing": exit_halt,
                        "source": "tushare",
                    },
                ]
            ),
        )
        _append_layer1_log(
            store,
            d2,
            status="pass",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d2.year, d2.month, d2.day, 16, 30, 0, tzinfo=SHANGHAI_TZ),
            basis="estimated",
        )

        lbl = compute_holding_period_labels(
            store, decision_date=d0, holding_sessions=1, long_suspend_sessions=2
        ).set_index("instrument_id")

        assert lbl.loc["XSHG:600001", "status"] == "unavailable"
        assert lbl.loc["XSHG:600001", "unavailable_reason"] == UNAVAILABLE_ENTRY_ADJ_MISSING

        assert lbl.loc["XSHG:600002", "status"] == "unavailable"
        assert lbl.loc["XSHG:600002", "unavailable_reason"] == UNAVAILABLE_EXIT_ADJ_MISSING

        assert lbl.loc["XSHG:600003", "status"] == "unavailable"
        assert lbl.loc["XSHG:600003", "unavailable_reason"] == UNAVAILABLE_ENTRY_NOT_TRADABLE

        assert lbl.loc["XSHG:600004", "status"] == ("ok" if reason is None else "unavailable")
        if reason is None:
            assert lbl.loc["XSHG:600004", "gross_return"] == pytest.approx(0.10, rel=1e-12)
        else:
            assert lbl.loc["XSHG:600004", "unavailable_reason"] == reason

    def test_early_delisting_strictly_half_open_ignores_bar_on_delist_date(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 5, 6), date(2024, 5, 20))
        d0, d1, d2, d3, d4 = open_dates[:5]
        inst = "XSHE:000001"

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": inst,
                        "symbol": "000001",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "D",
                        "list_date": d0,
                        "delist_date": d3,
                    }
                ]
            ),
        )
        # Spurious bar sits ON delist_date=d3 (close=99.0); half-open td < delist_date must use d2!
        store.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": inst,
                        "open": 10.0,
                        "high": 10.2,
                        "low": 9.8,
                        "close": 9.9,
                        "pre_close": 10.0,
                        "volume_shares": 1_000_000,
                        "turnover_cny": 9_900_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d2,
                        "instrument_id": inst,
                        "open": 8.0,
                        "high": 8.0,
                        "low": 7.0,
                        "close": 7.5,
                        "pre_close": 9.9,
                        "volume_shares": 800_000,
                        "turnover_cny": 6_000_000.0,
                        "source": "tushare",
                    },
                    {
                        "trade_date": d3,
                        "instrument_id": inst,
                        "open": 99.0,
                        "high": 99.0,
                        "low": 99.0,
                        "close": 99.0,
                        "pre_close": 7.5,
                        "volume_shares": 100,
                        "turnover_cny": 9_900.0,
                        "source": "tushare",
                    },
                ]
            ),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": td,
                        "instrument_id": inst,
                        "adj_factor": 1.0,
                        "source": "tushare",
                    }
                    for td in (d1, d2, d3)
                ]
            ),
        )
        _append_layer1_log(
            store,
            d4,
            status="pass",
            checked_at=datetime(2024, 6, 1, 10, 0, 0, tzinfo=SHANGHAI_TZ),
            available_at=datetime(d4.year, d4.month, d4.day, 16, 30, 0, tzinfo=SHANGHAI_TZ),
            basis="estimated",
        )

        lbl = compute_holding_period_labels(store, decision_date=d0, holding_sessions=3)
        assert lbl.iloc[0]["status"] == "delisted_early"
        assert lbl.iloc[0]["terminal_date"] == d2
        assert lbl.iloc[0]["gross_return"] == pytest.approx(-0.25, rel=1e-12)
