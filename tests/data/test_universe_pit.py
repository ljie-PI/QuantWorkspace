"""Offline PIT tests for historical universe construction (p1 §3.2, §4)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from qw.core.errors import CFG_INVALID, QuantError
from qw.data.store import DataStore
from qw.data.universe import (
    EXCLUDE_BOARD,
    EXCLUDE_DELISTED,
    EXCLUDE_INSUFFICIENT_ADV,
    EXCLUDE_LOW_ADV,
    EXCLUDE_NEW_LISTING,
    EXCLUDE_ST,
    EXCLUDE_SUSPENDED,
    UniversePolicy,
    build_universe,
)


def _seed_trade_cal(
    store: DataStore,
    start: date,
    end: date,
    holidays: set[date] | None = None,
) -> list[date]:
    """Seed canonical trade_cal with weekdays open (except holidays) and weekends closed."""
    skip = holidays or set()
    rows: list[dict[str, object]] = []
    open_dates: list[date] = []
    cursor = start
    while cursor <= end:
        is_open = cursor.weekday() < 5 and cursor not in skip
        rows.append({"exchange": "XSHG", "trade_date": cursor, "is_open": is_open})
        if is_open:
            open_dates.append(cursor)
        cursor = date.fromordinal(cursor.toordinal() + 1)
    store.write_canonical("trade_cal", pd.DataFrame(rows))
    return open_dates


def _make_daily_rows(
    trade_dates: list[date],
    instrument_id: str,
    *,
    close: float = 10.0,
    volume_shares: int = 3_000_000,
    turnover_cny: float | None = None,
) -> pd.DataFrame:
    t_cny = float(turnover_cny) if turnover_cny is not None else float(volume_shares) * close
    return pd.DataFrame(
        [
            {
                "trade_date": td,
                "instrument_id": instrument_id,
                "open": close,
                "high": close * 1.01,
                "low": close * 0.99,
                "close": close,
                "pre_close": close,
                "volume_shares": volume_shares,
                "turnover_cny": t_cny,
                "source": "tushare",
            }
            for td in trade_dates
        ]
    )


class TestUniverseResearchAndDelisting:
    """Seam: in_research survivorship-bias-free inclusion & delisting boundaries."""

    def test_delisted_stock_in_research_before_delist_and_false_on_or_after(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2023, 12, 1), date(2024, 7, 15))

        stock_basic = pd.DataFrame(
            [
                {
                    "instrument_id": "XSHG:600001",
                    "symbol": "600001",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2023, 12, 1),
                    "delist_date": None,
                },
                {
                    "instrument_id": "XSHE:000002",
                    "symbol": "000002",
                    "exchange": "XSHE",
                    "board": "main",
                    "list_status": "D",  # Current snapshot says D; must NOT drop historically!
                    "list_date": date(2023, 12, 1),
                    "delist_date": date(2024, 6, 14),
                },
                {
                    "instrument_id": "XSHG:600999",
                    "symbol": "600999",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2024, 7, 1),  # Future IPO relative to Jan/Jun
                    "delist_date": None,
                },
            ]
        )
        store.write_canonical("stock_basic", stock_basic)

        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600001"))
        pre_delist_dates = [d for d in open_dates if d < date(2024, 6, 14)]
        store.write_canonical("daily", _make_daily_rows(pre_delist_dates, "XSHE:000002"))

        policy = UniversePolicy(min_listed_sessions=1, min_adv_cny=0.0)

        # 2024-01-15: strictly before delist_date (2024-06-14), sorted ascending by instrument_id
        u_jan = build_universe(store, date(2024, 1, 15), policy=policy)
        assert u_jan["instrument_id"].tolist() == ["XSHE:000002", "XSHG:600001"]
        jan_by_id = u_jan.set_index("instrument_id")
        assert bool(jan_by_id.loc["XSHE:000002", "in_research"]) is True
        assert bool(jan_by_id.loc["XSHE:000002", "in_tradable"]) is True
        assert jan_by_id.loc["XSHE:000002", "exclude_reasons"] == ()
        # Future IPO must not leak into earlier universe
        assert "XSHG:600999" not in jan_by_id.index

        # 2024-06-13: day before delist_date -> still in_research=True
        u_pre = build_universe(store, date(2024, 6, 13), policy=policy).set_index("instrument_id")
        assert bool(u_pre.loc["XSHE:000002", "in_research"]) is True

        # 2024-06-14: exact delist_date -> in_research=False, in_tradable=False
        u_delist = build_universe(store, date(2024, 6, 14), policy=policy).set_index(
            "instrument_id"
        )
        assert bool(u_delist.loc["XSHE:000002", "in_research"]) is False
        assert bool(u_delist.loc["XSHE:000002", "in_tradable"]) is False
        assert EXCLUDE_DELISTED in u_delist.loc["XSHE:000002", "exclude_reasons"]

        # 2024-06-17: after delist_date -> in_research=False
        u_post = build_universe(store, date(2024, 6, 17), policy=policy).set_index("instrument_id")
        assert bool(u_post.loc["XSHE:000002", "in_research"]) is False
        assert bool(u_post.loc["XSHE:000002", "in_tradable"]) is False

    def test_non_trading_date_raises_cfg_invalid(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        _seed_trade_cal(store, date(2024, 1, 1), date(2024, 1, 31))
        with pytest.raises(QuantError) as exc_info:
            build_universe(store, date(2024, 1, 6))  # Saturday
        assert exc_info.value.code == CFG_INVALID


class TestUniverseSTAndSuspension:
    """Seam: PIT ST half-open [start_date, end_date) and dual suspension detection."""

    def test_st_half_open_interval_boundaries_and_tui_name(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2023, 4, 24), date(2024, 5, 10))
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600100",
                        "symbol": "600100",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2023, 4, 24),
                        "delist_date": None,
                    },
                    {
                        "instrument_id": "XSHE:000200",
                        "symbol": "000200",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2023, 4, 24),
                        "delist_date": None,
                    },
                ]
            ),
        )
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600100"))
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHE:000200"))

        # XSHG:600100 was *ST strictly during [2023-05-04, 2024-04-30), then unstamped.
        # XSHE:000200 has ongoing 退 name even if is_st column were False (defensive check).
        store.write_canonical(
            "namechange",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600100",
                        "name": "测试股份",
                        "start_date": date(2023, 4, 24),
                        "end_date": date(2023, 5, 4),
                        "is_st": False,
                    },
                    {
                        "instrument_id": "XSHG:600100",
                        "name": "*ST测试",
                        "start_date": date(2023, 5, 4),
                        "end_date": date(2024, 4, 30),
                        "is_st": True,
                    },
                    {
                        "instrument_id": "XSHG:600100",
                        "name": "测试股份",
                        "start_date": date(2024, 4, 30),
                        "end_date": None,
                        "is_st": False,
                    },
                    {
                        "instrument_id": "XSHE:000200",
                        "name": "某退",
                        "start_date": date(2024, 4, 29),
                        "end_date": None,
                        "is_st": False,
                    },
                ]
            ),
        )

        policy = UniversePolicy(min_listed_sessions=1, min_adv_cny=0.0)

        # Before ST start_date (2023-05-03): tradable
        u_before = build_universe(store, date(2023, 5, 3), policy=policy).set_index(
            "instrument_id"
        )
        assert bool(u_before.loc["XSHG:600100", "in_tradable"]) is True
        assert u_before.loc["XSHG:600100", "exclude_reasons"] == ()

        # Exact start_date (2023-05-04): excluded as ST
        u_start = build_universe(store, date(2023, 5, 4), policy=policy).set_index("instrument_id")
        assert bool(u_start.loc["XSHG:600100", "in_research"]) is True
        assert bool(u_start.loc["XSHG:600100", "in_tradable"]) is False
        assert EXCLUDE_ST in u_start.loc["XSHG:600100", "exclude_reasons"]

        # Day before end_date (2024-04-29): still excluded as ST; 000200 excluded by '退'
        u_last_st = build_universe(store, date(2024, 4, 29), policy=policy).set_index(
            "instrument_id"
        )
        assert bool(u_last_st.loc["XSHG:600100", "in_tradable"]) is False
        assert EXCLUDE_ST in u_last_st.loc["XSHG:600100", "exclude_reasons"]
        assert bool(u_last_st.loc["XSHE:000200", "in_tradable"]) is False
        assert EXCLUDE_ST in u_last_st.loc["XSHE:000200", "exclude_reasons"]

        # Exact end_date (2024-04-30): half-open -> unstamped, tradable again!
        u_end = build_universe(store, date(2024, 4, 30), policy=policy).set_index("instrument_id")
        assert bool(u_end.loc["XSHG:600100", "in_tradable"]) is True
        assert u_end.loc["XSHG:600100", "exclude_reasons"] == ()
        # 000200 remains excluded (ongoing end_date=None)
        assert bool(u_end.loc["XSHE:000200", "in_tradable"]) is False

    def test_st_ignores_null_start_date_and_latest_start_supersedes_unclosed_st(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 2, 20))
        d_early = open_dates[2]
        d_rename = open_dates[10]
        d_after = open_dates[15]

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600101",
                        "symbol": "600101",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    },
                    {
                        "instrument_id": "XSHG:600102",
                        "symbol": "600102",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    },
                ]
            ),
        )
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600101"))
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600102"))

        # 600101: malformed row with start_date=None & is_st=True must NOT leak ST retroactively.
        # 600102: unclosed earlier ST row (end_date=None) followed by later non-ST rename
        #         (start_date=d_rename, end_date=None) -> unstamped on/after d_rename!
        store.write_canonical(
            "namechange",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600101",
                        "name": "*ST异常",
                        "start_date": None,
                        "end_date": None,
                        "is_st": True,
                    },
                    {
                        "instrument_id": "XSHG:600102",
                        "name": "*ST旧名",
                        "start_date": open_dates[0],
                        "end_date": None,
                        "is_st": True,
                    },
                    {
                        "instrument_id": "XSHG:600102",
                        "name": "摘帽新名",
                        "start_date": d_rename,
                        "end_date": None,
                        "is_st": False,
                    },
                ]
            ),
        )

        policy = UniversePolicy(min_listed_sessions=1, min_adv_cny=0.0)

        u_early = build_universe(store, d_early, policy=policy).set_index("instrument_id")
        assert bool(u_early.loc["XSHG:600101", "in_tradable"]) is True
        assert bool(u_early.loc["XSHG:600102", "in_tradable"]) is False
        assert EXCLUDE_ST in u_early.loc["XSHG:600102", "exclude_reasons"]

        u_after = build_universe(store, d_after, policy=policy).set_index("instrument_id")
        assert bool(u_after.loc["XSHG:600101", "in_tradable"]) is True
        assert bool(u_after.loc["XSHG:600102", "in_tradable"]) is True
        assert u_after.loc["XSHG:600102", "exclude_reasons"] == ()

    @pytest.mark.parametrize(
        ("timing", "tradable"),
        [(None, False), ("09:30-10:00", True), ("14:00-14:30", True), ("invalid", False)],
    )
    def test_dual_suspension_checks_suspend_table_missing_bar_zero_vol_and_resumption(
        self, tmp_path: Path, timing: str | None, tradable: bool
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 1, 10))
        target = date(2024, 1, 8)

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
                        "list_date": date(2024, 1, 2),
                        "delist_date": None,
                    }
                    for i in (1, 2, 3, 4)
                ]
            ),
        )

        # 600001: normal bar on target; only full-day suspension excludes it.
        # 600002: missing daily row on target (no suspend record) -> suspended
        # 600003: daily row on target with volume_shares == 0 -> suspended
        # 600004: normal bar on target + suspend_type='R' (resumption) -> tradable!
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600001"))
        store.write_canonical(
            "daily",
            _make_daily_rows([d for d in open_dates if d != target], "XSHG:600002"),
        )
        store.write_canonical(
            "daily",
            _make_daily_rows([d for d in open_dates if d != target], "XSHG:600003"),
        )
        store.write_canonical(
            "daily",
            _make_daily_rows([target], "XSHG:600003", volume_shares=0, turnover_cny=0.0),
        )
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600004"))

        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": target,
                        "instrument_id": "XSHG:600001",
                        "suspend_type": "S",
                        "suspend_timing": timing,
                        "source": "tushare",
                    },
                    {
                        "trade_date": target,
                        "instrument_id": "XSHG:600004",
                        "suspend_type": "R",
                        "source": "tushare",
                    },
                ]
            ),
        )

        policy = UniversePolicy(min_listed_sessions=1, min_adv_cny=0.0)
        u = build_universe(store, target, policy=policy).set_index("instrument_id")

        for sid in ("XSHG:600002", "XSHG:600003"):
            assert bool(u.loc[sid, "in_research"]) is True
            assert bool(u.loc[sid, "in_tradable"]) is False
            assert EXCLUDE_SUSPENDED in u.loc[sid, "exclude_reasons"]

        assert bool(u.loc["XSHG:600001", "in_research"]) is True
        assert bool(u.loc["XSHG:600001", "in_tradable"]) is tradable
        assert u.loc["XSHG:600001", "exclude_reasons"] == (() if tradable else (EXCLUDE_SUSPENDED,))
        assert bool(u.loc["XSHG:600004", "in_tradable"]) is True
        assert u.loc["XSHG:600004", "exclude_reasons"] == ()


class TestUniverseNewListingCalendar:
    """Seam: IPO min_listed_sessions counted strictly by TradingCalendar across holidays."""

    def test_ipo_sessions_use_trading_calendar_not_calendar_days(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        # Seed Jan 2 .. Jan 25 with a 3-day holiday break (Jan 8, 9, 10)
        holidays = {date(2024, 1, 8), date(2024, 1, 9), date(2024, 1, 10)}
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 1, 25), holidays=holidays)

        # Listed on 2024-01-04 (Thu). Open sessions from Jan 4:
        # 1: Jan 4, 2: Jan 5, (Sat/Sun + Mon/Tue/Wed holiday!), 3: Jan 11, 4: Jan 12, 5: Jan 15
        # Notice Jan 12 is 8 natural days after Jan 4, but only 4 trading sessions!
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600500",
                        "symbol": "600500",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2024, 1, 4),
                        "delist_date": None,
                    }
                ]
            ),
        )
        store.write_canonical(
            "daily",
            _make_daily_rows([d for d in open_dates if d >= date(2024, 1, 4)], "XSHG:600500"),
        )

        policy = UniversePolicy(min_listed_sessions=5, min_adv_cny=0.0)

        # On 2024-01-12: 4 trading sessions (8 calendar days) -> still excluded!
        u4 = build_universe(store, date(2024, 1, 12), policy=policy).set_index("instrument_id")
        assert int(u4.loc["XSHG:600500", "listed_sessions"]) == 4
        assert bool(u4.loc["XSHG:600500", "in_tradable"]) is False
        assert EXCLUDE_NEW_LISTING in u4.loc["XSHG:600500", "exclude_reasons"]

        # On 2024-01-15: 5th trading session -> tradable!
        u5 = build_universe(store, date(2024, 1, 15), policy=policy).set_index("instrument_id")
        assert int(u5.loc["XSHG:600500", "listed_sessions"]) == 5
        assert bool(u5.loc["XSHG:600500", "in_tradable"]) is True
        assert u5.loc["XSHG:600500", "exclude_reasons"] == ()

    def test_veteran_stock_listed_before_calendar_start_boundary(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        # Calendar only covers 10 open trading days starting 2024-01-02
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 1, 15))
        assert len(open_dates) == 10
        target = open_dates[-1]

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
                        "list_date": date(1999, 11, 10),  # Strictly before cal_first_date
                        "delist_date": None,
                    }
                ]
            ),
        )
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600000"))

        # (i) observed_sessions (10) >= min_listed_sessions (10): provably not new_listing,
        #     and listed_sessions is None (unknown exact count, never misleadingly truncated).
        u_ok = build_universe(
            store, target, policy=UniversePolicy(min_listed_sessions=10, min_adv_cny=0.0)
        ).set_index("instrument_id")
        assert bool(u_ok.loc["XSHG:600000", "in_tradable"]) is True
        assert u_ok.loc["XSHG:600000", "exclude_reasons"] == ()
        assert u_ok.loc["XSHG:600000", "listed_sessions"] is None

        # (ii) observed_sessions (10) < min_listed_sessions (60): must fail fast with CFG_INVALID
        #      rather than silently wiping out veteran stocks!
        with pytest.raises(QuantError) as exc_info:
            build_universe(
                store, target, policy=UniversePolicy(min_listed_sessions=60, min_adv_cny=0.0)
            )
        assert exc_info.value.code == CFG_INVALID

        # (iii) min_listed_sessions == 0 disables IPO check even on a short calendar.
        u_zero = build_universe(
            store, target, policy=UniversePolicy(min_listed_sessions=0, min_adv_cny=0.0)
        ).set_index("instrument_id")
        assert bool(u_zero.loc["XSHG:600000", "in_tradable"]) is True
        assert u_zero.loc["XSHG:600000", "listed_sessions"] is None


class TestUniverseAdvBoardIndustryAndPitInvariance:
    """Seam: ADV_20 window, board filter, PIT industry, multi-reason, and PIT invariance."""

    def test_adv_uses_past_traded_sessions_only_and_handles_insufficient_history(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 2, 20))
        # Use 25 open dates; target is open_dates[24]
        target = open_dates[24]

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": f"XSHG:6000{i:02d}",
                        "symbol": f"6000{i:02d}",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    }
                    for i in (1, 2, 3)
                ]
            ),
        )

        # 600001: 20 traded sessions with turnover=25M, plus 5 zero-vol suspended days in between.
        # ADV averages over *traded* sessions only (volume_shares > 0), so ADV_20 == 25M >= 20M!
        # (If zero-vol days were averaged in, 15/20*25M = 18.75M would falsely fail!)
        zero_days = set(open_dates[10:15])  # 5 suspended days
        traded_days_1 = [d for d in open_dates[:25] if d not in zero_days]
        assert len(traded_days_1) == 20
        store.write_canonical(
            "daily",
            _make_daily_rows(
                traded_days_1,
                "XSHG:600001",
                close=10.0,
                volume_shares=2_500_000,
                turnover_cny=25_000_000.0,
            ),
        )
        store.write_canonical(
            "daily",
            _make_daily_rows(
                sorted(zero_days), "XSHG:600001", close=10.0, volume_shares=0, turnover_cny=0.0
            ),
        )

        # 600002: 20 traded sessions with turnover=15M (< 20M) -> low_adv
        store.write_canonical(
            "daily",
            _make_daily_rows(
                open_dates[:25],
                "XSHG:600002",
                close=10.0,
                volume_shares=1_500_000,
                turnover_cny=15_000_000.0,
            ),
        )

        # 600003: only 10 traded sessions <= target (< adv_window=20) -> insufficient_adv_history
        store.write_canonical(
            "daily",
            _make_daily_rows(
                open_dates[15:25],
                "XSHG:600003",
                close=10.0,
                volume_shares=5_000_000,
                turnover_cny=50_000_000.0,
            ),
        )

        policy = UniversePolicy(min_listed_sessions=1, adv_window=20, min_adv_cny=20_000_000.0)
        u = build_universe(store, target, policy=policy).set_index("instrument_id")

        assert bool(u.loc["XSHG:600001", "in_tradable"]) is True
        assert u.loc["XSHG:600001", "adv_20_cny"] == pytest.approx(25_000_000.0, rel=1e-12)

        assert bool(u.loc["XSHG:600002", "in_tradable"]) is False
        assert EXCLUDE_LOW_ADV in u.loc["XSHG:600002", "exclude_reasons"]
        assert u.loc["XSHG:600002", "adv_20_cny"] == pytest.approx(15_000_000.0, rel=1e-12)

        assert bool(u.loc["XSHG:600003", "in_tradable"]) is False
        assert EXCLUDE_INSUFFICIENT_ADV in u.loc["XSHG:600003", "exclude_reasons"]
        assert pd.isna(u.loc["XSHG:600003", "adv_20_cny"])

    def test_adv_partial_window_when_require_full_adv_window_false_and_zero_traded(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 1, 25))
        target = open_dates[9]

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": f"XSHG:60001{i}",
                        "symbol": f"60001{i}",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    }
                    for i in (1, 2, 3)
                ]
            ),
        )
        # 600011: 5 traded sessions (< adv_window=20) with turnover=30M >= 20M -> passes partial ADV
        store.write_canonical(
            "daily",
            _make_daily_rows(
                open_dates[5:10],
                "XSHG:600011",
                close=10.0,
                volume_shares=3_000_000,
                turnover_cny=30_000_000.0,
            ),
        )
        # 600012: 5 traded sessions (< adv_window=20) with turnover=10M < 20M -> low_adv
        store.write_canonical(
            "daily",
            _make_daily_rows(
                open_dates[5:10],
                "XSHG:600012",
                close=10.0,
                volume_shares=1_000_000,
                turnover_cny=10_000_000.0,
            ),
        )
        # 600013: 0 traded sessions (all zero-volume) -> insufficient_adv_history + suspended
        store.write_canonical(
            "daily",
            _make_daily_rows(
                open_dates[:10], "XSHG:600013", close=10.0, volume_shares=0, turnover_cny=0.0
            ),
        )

        policy = UniversePolicy(
            min_listed_sessions=1,
            adv_window=20,
            min_adv_cny=20_000_000.0,
            require_full_adv_window=False,
        )
        u = build_universe(store, target, policy=policy).set_index("instrument_id")

        assert bool(u.loc["XSHG:600011", "in_tradable"]) is True
        assert u.loc["XSHG:600011", "adv_20_cny"] == pytest.approx(30_000_000.0, rel=1e-12)

        assert bool(u.loc["XSHG:600012", "in_tradable"]) is False
        assert EXCLUDE_LOW_ADV in u.loc["XSHG:600012", "exclude_reasons"]
        assert u.loc["XSHG:600012", "adv_20_cny"] == pytest.approx(10_000_000.0, rel=1e-12)

        assert bool(u.loc["XSHG:600013", "in_tradable"]) is False
        assert EXCLUDE_INSUFFICIENT_ADV in u.loc["XSHG:600013", "exclude_reasons"]
        assert EXCLUDE_SUSPENDED in u.loc["XSHG:600013", "exclude_reasons"]
        assert pd.isna(u.loc["XSHG:600013", "adv_20_cny"])

    def test_board_filter_and_multi_reason_collection_no_short_circuit(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 1, 15))
        target = open_dates[3]  # 4th trading day

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XBSE:430047",
                        "symbol": "430047",
                        "exchange": "XBSE",
                        "board": "bse",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    },
                    {
                        "instrument_id": "XSHG:688001",
                        "symbol": "688001",
                        "exchange": "XSHG",
                        "board": "star",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    },
                ]
            ),
        )
        # XSHG:688001 trades normally; XBSE:430047 triggers ST + suspended +
        # new_listing + bse + insufficient_adv_history simultaneously.
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:688001"))
        store.write_canonical(
            "namechange",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XBSE:430047",
                        "name": "ST北交",
                        "start_date": open_dates[0],
                        "end_date": None,
                        "is_st": True,
                    }
                ]
            ),
        )

        policy = UniversePolicy(
            min_listed_sessions=10,
            adv_window=5,
            min_adv_cny=20_000_000.0,
            exclude_boards=("bse",),
        )
        u = build_universe(store, target, policy=policy).set_index("instrument_id")

        bse_reasons = set(u.loc["XBSE:430047", "exclude_reasons"])
        assert bse_reasons == {
            EXCLUDE_ST,
            EXCLUDE_SUSPENDED,
            EXCLUDE_NEW_LISTING,
            EXCLUDE_INSUFFICIENT_ADV,
            EXCLUDE_BOARD,
        }
        assert u.loc["XBSE:430047", "board"] == "bse"
        assert bool(u.loc["XBSE:430047", "in_tradable"]) is False

        # Verify excluding STAR is configurable
        policy_star = UniversePolicy(
            min_listed_sessions=1,
            min_adv_cny=0.0,
            exclude_boards=("bse", "star"),
        )
        u_star = build_universe(store, target, policy=policy_star).set_index("instrument_id")
        assert EXCLUDE_BOARD in u_star.loc["XSHG:688001", "exclude_reasons"]
        assert bool(u_star.loc["XSHG:688001", "in_tradable"]) is False

    def test_pit_industry_mapping_exact_and_snapshot_fallback(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 3, 15))
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2024, 1, 2),
                        "delist_date": None,
                    },
                    {
                        "instrument_id": "XSHE:000001",
                        "symbol": "000001",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2024, 1, 2),
                        "delist_date": None,
                    },
                ]
            ),
        )
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600001"))
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHE:000001"))

        # 600001 switched industry on 2024-02-01:
        # half-open [2024-01-01, 2024-02-01) -> [2024-02-01, None).
        # 000001 only has AKShare snapshot fallback (effective_from=None, effective_to=None)
        store.write_canonical(
            "industry_map",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "银行",
                        "effective_from": date(2024, 1, 1),
                        "effective_to": date(2024, 2, 1),
                        "pit_quality": "pit_exact",
                        "source": "tushare",
                    },
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "非银金融",
                        "effective_from": date(2024, 2, 1),
                        "effective_to": None,
                        "pit_quality": "pit_exact",
                        "source": "tushare",
                    },
                    {
                        "instrument_id": "XSHE:000001",
                        "industry_l1": "医药生物",
                        "effective_from": None,
                        "effective_to": None,
                        "pit_quality": "current_snapshot_approx",
                        "source": "akshare",
                    },
                ]
            ),
        )

        policy = UniversePolicy(min_listed_sessions=1, min_adv_cny=0.0)
        u_jan = build_universe(store, date(2024, 1, 31), policy=policy).set_index("instrument_id")
        assert u_jan.loc["XSHG:600001", "industry_l1"] == "银行"
        assert u_jan.loc["XSHG:600001", "industry_pit_quality"] == "pit_exact"
        assert u_jan.loc["XSHE:000001", "industry_l1"] == "医药生物"
        assert u_jan.loc["XSHE:000001", "industry_pit_quality"] == "current_snapshot_approx"

        # Exact boundary 2024-02-01 -> switched to 非银金融
        u_feb = build_universe(store, date(2024, 2, 1), policy=policy).set_index("instrument_id")
        assert u_feb.loc["XSHG:600001", "industry_l1"] == "非银金融"
        assert u_feb.loc["XSHG:600001", "industry_pit_quality"] == "pit_exact"

    def test_pit_exact_industry_always_beats_current_snapshot_with_later_effective_from(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 2, 15))
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2024, 1, 2),
                        "delist_date": None,
                    }
                ]
            ),
        )
        store.write_canonical("daily", _make_daily_rows(open_dates, "XSHG:600001"))

        # Snapshot approx row has a LATER non-null effective_from <= T, but pit_exact must win!
        store.write_canonical(
            "industry_map",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "银行",
                        "effective_from": date(2024, 1, 1),
                        "effective_to": None,
                        "pit_quality": "pit_exact",
                        "source": "tushare",
                    },
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "计算机",
                        "effective_from": date(2024, 1, 15),
                        "effective_to": None,
                        "pit_quality": "current_snapshot_approx",
                        "source": "akshare",
                    },
                ]
            ),
        )

        policy = UniversePolicy(min_listed_sessions=1, min_adv_cny=0.0)
        u = build_universe(store, date(2024, 2, 1), policy=policy).set_index("instrument_id")
        assert u.loc["XSHG:600001", "industry_l1"] == "银行"
        assert u.loc["XSHG:600001", "industry_pit_quality"] == "pit_exact"

    def test_future_data_perturbation_zero_lookahead(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path / "data_store")
        open_dates = _seed_trade_cal(store, date(2024, 1, 2), date(2024, 3, 29))
        decision_t = open_dates[24]  # 25th trading day
        future_dates = [d for d in open_dates if d > decision_t]
        assert len(future_dates) >= 5

        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": open_dates[0],
                        "delist_date": None,
                    }
                ]
            ),
        )
        store.write_canonical(
            "daily",
            _make_daily_rows(
                open_dates[:25],
                "XSHG:600001",
                close=10.0,
                volume_shares=3_000_000,
                turnover_cny=30_000_000.0,
            ),
        )
        store.write_canonical(
            "industry_map",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "电子",
                        "effective_from": open_dates[0],
                        "effective_to": None,
                        "pit_quality": "pit_exact",
                        "source": "tushare",
                    }
                ]
            ),
        )

        policy = UniversePolicy(min_listed_sessions=5, adv_window=20, min_adv_cny=20_000_000.0)
        baseline = build_universe(store, decision_t, policy=policy)

        # Now perturb ALL future data strictly after decision_t:
        # 1. Extreme future daily turnover/volume
        store.write_canonical(
            "daily",
            _make_daily_rows(
                future_dates,
                "XSHG:600001",
                close=999.0,
                volume_shares=1,
                turnover_cny=999.0,
            ),
        )
        # 2. Future suspension
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": future_dates[0],
                        "instrument_id": "XSHG:600001",
                        "suspend_type": "S",
                        "source": "tushare",
                    }
                ]
            ),
        )
        # 3. Future ST stamping
        store.write_canonical(
            "namechange",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "name": "*ST电子",
                        "start_date": future_dates[0],
                        "end_date": None,
                        "is_st": True,
                    }
                ]
            ),
        )
        # 4. Future industry reclassification + closing prior interval at future_dates[0] > T
        store.write_canonical(
            "industry_map",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "电子",
                        "effective_from": open_dates[0],
                        "effective_to": future_dates[0],
                        "pit_quality": "pit_exact",
                        "source": "tushare",
                    },
                    {
                        "instrument_id": "XSHG:600001",
                        "industry_l1": "计算机",
                        "effective_from": future_dates[0],
                        "effective_to": None,
                        "pit_quality": "pit_exact",
                        "source": "tushare",
                    },
                ]
            ),
        )
        # 5. Future delisting of 600001 + brand new future IPO
        store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "symbol": "600001",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "D",
                        "list_date": open_dates[0],
                        "delist_date": future_dates[2],
                    },
                    {
                        "instrument_id": "XSHE:000888",
                        "symbol": "000888",
                        "exchange": "XSHE",
                        "board": "main",
                        "list_status": "L",
                        "list_date": future_dates[0],
                        "delist_date": None,
                    },
                ]
            ),
        )

        perturbed = build_universe(store, decision_t, policy=policy)
        pd.testing.assert_frame_equal(baseline, perturbed)
