"""Offline unit tests for Tushare, AKShare data source adapters and capability probe (T1.2)."""

from __future__ import annotations

import json
import logging
import os
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from qw.core import errors
from qw.core.config import load_capabilities_manifest
from qw.core.models import EndpointCapability
from qw.data.sources.base import DataSource

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "data"


def _load_fixture(name: str) -> Any:
    return json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8"))


class FakeTushareClient:
    """Recorded/fixture-backed Tushare Pro API fake for offline tests."""

    def __init__(self, *, denied_endpoints: set[str] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.denied_endpoints: set[str] = set(denied_endpoints or ())
        self._stock_basic = _load_fixture("tushare_stock_basic.json")
        self._dividend_pages = _load_fixture("tushare_dividend.json")["pages"]

    def _record_and_check(self, name: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((name, dict(kwargs)))
        if name in self.denied_endpoints:
            raise RuntimeError(f"抱歉，您没有接口访问权限：{name} 需要更高积分")

    def trade_cal(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("trade_cal", kwargs)
        return pd.DataFrame(_load_fixture("tushare_trade_cal.json"))

    def stock_basic(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_basic", kwargs)
        status = kwargs.get("list_status", "L")
        return pd.DataFrame(self._stock_basic.get(status, []))

    def namechange(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("namechange", kwargs)
        return pd.DataFrame(_load_fixture("tushare_namechange.json"))

    def daily(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("daily", kwargs)
        return pd.DataFrame(_load_fixture("tushare_daily.json"))

    def adj_factor(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("adj_factor", kwargs)
        return pd.DataFrame(_load_fixture("tushare_adj_factor.json"))

    def daily_basic(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("daily_basic", kwargs)
        return pd.DataFrame(_load_fixture("tushare_daily_basic.json"))

    def stk_limit(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stk_limit", kwargs)
        return pd.DataFrame(_load_fixture("tushare_stk_limit.json"))

    def suspend_d(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("suspend_d", kwargs)
        return pd.DataFrame(_load_fixture("tushare_suspend_d.json"))

    def dividend(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("dividend", kwargs)
        limit = int(kwargs.get("limit", 2000))
        offset = int(kwargs.get("offset", 0))
        page_idx = offset // limit if limit > 0 else 0
        if page_idx < len(self._dividend_pages):
            return pd.DataFrame(self._dividend_pages[page_idx])
        return pd.DataFrame()

    def index_daily(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_daily", kwargs)
        return pd.DataFrame(_load_fixture("tushare_index_daily.json"))

    def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_member_all", kwargs)
        return pd.DataFrame(_load_fixture("tushare_industry_map.json"))


def test_tushare_daily_and_basic_unit_conversions_and_protocol() -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    source = TushareSource(client=client)
    assert isinstance(source, DataSource)
    assert source.name == "tushare"

    # daily: lots -> shares (x100), thousand CNY -> CNY (x1000)
    daily_df = source.fetch_daily_by_date(date(2026, 7, 6))
    assert list(daily_df.columns) == [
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
    assert client.calls[-1] == ("daily", {"trade_date": "20260706"})
    row0 = daily_df.loc[daily_df["instrument_id"] == "XSHG:600000"].iloc[0]
    assert row0["trade_date"] == date(2026, 7, 6)
    assert row0["open"] == pytest.approx(10.0)
    assert row0["close"] == pytest.approx(10.2)
    assert row0["pre_close"] == pytest.approx(9.9)
    assert row0["volume_shares"] == 1_234_500
    assert row0["turnover_cny"] == pytest.approx(12_530_175.0)
    assert row0["source"] == "tushare"

    # daily_basic: turnover_rate % -> decimal (/100), circ_mv & total_mv 10k CNY -> CNY (x10000)
    basic_df = source.fetch_daily_basic_by_date(date(2026, 7, 6))
    assert list(basic_df.columns) == [
        "trade_date",
        "instrument_id",
        "turnover_rate",
        "circ_mv_cny",
        "total_mv_cny",
        "pe_ttm",
        "pb",
        "source",
    ]
    b0 = basic_df.loc[basic_df["instrument_id"] == "XSHG:600000"].iloc[0]
    assert b0["turnover_rate"] == pytest.approx(0.025)
    assert b0["circ_mv_cny"] == pytest.approx(15_000_000_000.0)
    assert b0["total_mv_cny"] == pytest.approx(20_000_000_000.0)
    assert b0["pe_ttm"] == pytest.approx(6.25)
    assert b0["pb"] == pytest.approx(0.58)
    assert b0["source"] == "tushare"

    # adj_factor, stk_limit, suspend_d, trade_cal, index_daily, industry_map
    adj_df = source.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert list(adj_df.columns) == ["trade_date", "instrument_id", "adj_factor", "source"]
    adj_600000 = adj_df.loc[adj_df["instrument_id"] == "XSHG:600000", "adj_factor"].iloc[0]
    assert adj_600000 == pytest.approx(12.3456)

    lim_df = source.fetch_stk_limit_by_date(date(2026, 7, 6))
    assert list(lim_df.columns) == [
        "trade_date",
        "instrument_id",
        "up_limit",
        "down_limit",
        "source",
    ]
    up_600000 = lim_df.loc[lim_df["instrument_id"] == "XSHG:600000", "up_limit"].iloc[0]
    assert up_600000 == pytest.approx(10.89)

    susp_df = source.fetch_suspend_by_date(date(2026, 7, 6))
    assert list(susp_df.columns) == ["trade_date", "instrument_id", "suspend_type", "source"]
    assert susp_df.iloc[0]["instrument_id"] == "XSHG:600111"
    assert susp_df.iloc[0]["suspend_type"] == "S"

    cal_df = source.fetch_trade_cal(date(2026, 7, 3), date(2026, 7, 7))
    assert list(cal_df.columns) == ["exchange", "trade_date", "is_open"]
    assert set(cal_df["exchange"]) == {"XSHG"}
    assert list(cal_df["is_open"]) == [True, False, False, True, True]

    idx_df = source.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))
    assert list(idx_df.columns) == [
        "trade_date",
        "index_id",
        "open",
        "high",
        "low",
        "close",
        "source",
    ]
    assert idx_df.iloc[0]["index_id"] == "XSHG:000300"
    assert idx_df.iloc[0]["close"] == pytest.approx(3842.25)

    ind_df = source.fetch_industry_map()
    assert list(ind_df.columns) == [
        "instrument_id",
        "industry_l1",
        "effective_from",
        "effective_to",
        "pit_quality",
        "source",
    ]
    ind_600000 = ind_df.loc[ind_df["instrument_id"] == "XSHG:600000"].iloc[0]
    assert ind_600000["industry_l1"] == "银行"
    assert ind_600000["pit_quality"] == "pit_exact"

    # market_spot is unsupported on Tushare -> must raise SOURCE_UNSUPPORTED
    with pytest.raises(errors.QuantError) as exc_info:
        source.fetch_market_spot_snapshot()
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED


def test_tushare_stock_basic_ldp_b_share_filtering_and_cdr_board(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    source = TushareSource(client=client)

    with caplog.at_level(logging.INFO):
        df = source.fetch_stock_basic()

    # Must call stock_basic for L, D, P and request curr_type
    sb_calls = [kw for name, kw in client.calls if name == "stock_basic"]
    assert [kw["list_status"] for kw in sb_calls] == ["L", "D", "P"]
    assert all("curr_type" in kw["fields"] for kw in sb_calls)

    assert list(df.columns) == [
        "instrument_id",
        "symbol",
        "exchange",
        "board",
        "list_status",
        "list_date",
        "delist_date",
    ]

    # 3 B-share/non-CNY rows (900901 USD, 200002 HKD, 900999 B-prefix) filtered before derive_board
    assert source.last_stock_basic_filtered_b_shares == 3
    assert "filtered_non_cny_or_b_shares=3" in caplog.text
    ids = set(df["instrument_id"])
    assert "XSHG:900901" not in ids
    assert "XSHE:200002" not in ids
    assert "XSHG:900999" not in ids

    # All L, D, P A-shares preserved with accurate board derivation including CDR
    by_id = df.set_index("instrument_id")
    assert set(by_id["list_status"]) == {"L", "D", "P"}
    assert by_id.loc["XSHG:600000", "board"] == "main"
    assert by_id.loc["XSHE:002594", "board"] == "main"
    assert by_id.loc["XSHE:300750", "board"] == "chinext"
    assert by_id.loc["XSHG:688981", "board"] == "star"
    assert by_id.loc["XSHG:689009", "board"] == "star"  # market="CDR" -> star
    assert by_id.loc["XBSE:430047", "board"] == "bse"
    assert by_id.loc["XSHE:000018", "list_status"] == "D"
    assert by_id.loc["XSHE:000018", "delist_date"] == date(2024, 6, 20)
    assert by_id.loc["XSHG:600111", "list_status"] == "P"


def test_tushare_namechange_marks_st_and_delisting_names() -> None:
    from qw.data.sources.tushare import TushareSource

    source = TushareSource(client=FakeTushareClient())
    df = source.fetch_namechange()
    assert list(df.columns) == ["instrument_id", "name", "start_date", "end_date", "is_st"]

    by_name = df.set_index("name")
    assert bool(by_name.loc["示例银行", "is_st"]) is False
    assert bool(by_name.loc["*ST示例", "is_st"]) is True
    assert bool(by_name.loc["退市示例", "is_st"]) is True
    assert bool(by_name.loc["ST制造", "is_st"]) is True
    assert bool(by_name.loc["示例制造", "is_st"]) is False
    assert by_name.loc["*ST示例", "start_date"] == date(2023, 5, 4)
    assert by_name.loc["*ST示例", "end_date"] == date(2024, 4, 30)


def test_tushare_dividends_pagination_overlap_dedupe_and_filters() -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    source = TushareSource(client=client, dividend_page_size=2)
    df = source.fetch_dividends(date(2026, 1, 1), date(2026, 12, 31))

    # 4 pages fetched: offsets 0, 2, 4, 6 (page 3 has len 1 < page_size=2 -> stop)
    div_calls = [kw for name, kw in client.calls if name == "dividend"]
    assert [(kw["limit"], kw["offset"]) for kw in div_calls] == [(2, 0), (2, 2), (2, 4), (2, 6)]

    assert list(df.columns) == [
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
    # Expected kept rows:
    # 1. XSHG:600000 end_date=2025-12-31 ex_date=2026-06-11 (cash_div_tax=0.50, bonus=0.0)
    # 2. XSHE:000001 end_date=2025-12-31 ex_date=2026-06-15 (deduped pages 0&1; bo+co=0.5)
    # 3. XSHG:688981 end_date=2025-12-31 ex_date=2026-07-02 (stk_div=0.4, div_listdate=2026-07-03)
    # 4. XSHG:600000 end_date=2026-06-30 ex_date=2026-09-11 (distinct end_date/ex_date -> kept)
    # Excluded: 300750 (div_proc='预案'), 002594 (ex_date=None)
    assert len(df) == 4
    assert "XSHE:300750" not in set(df["instrument_id"])
    assert "XSHE:002594" not in set(df["instrument_id"])

    row_600000 = df.loc[
        (df["instrument_id"] == "XSHG:600000") & (df["end_date"] == date(2025, 12, 31))
    ].iloc[0]
    assert row_600000["cash_div_per_share"] == pytest.approx(0.50)  # pre-tax cash_div_tax, not 0.45
    assert row_600000["bonus_ratio"] == pytest.approx(0.0)

    row_000001 = df.loc[df["instrument_id"] == "XSHE:000001"].iloc[0]
    assert row_000001["cash_div_per_share"] == pytest.approx(0.20)
    # fallback: stk_bo_rate (0.2) + stk_co_rate (0.3)
    assert row_000001["bonus_ratio"] == pytest.approx(0.5)
    assert row_000001["div_listdate"] == date(2026, 6, 16)

    row_688981 = df.loc[df["instrument_id"] == "XSHG:688981"].iloc[0]
    assert row_688981["bonus_ratio"] == pytest.approx(0.4)
    assert row_688981["div_listdate"] == date(2026, 7, 3)


def test_tushare_rate_limit_backoff_throttle_and_token_redaction(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from qw.data.sources.tushare import TushareSource

    secret = "SUPER_SECRET_TUSHARE_TOKEN_9876543210"
    sleeps: list[float] = []
    now_ref = [100.0]

    def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        now_ref[0] += sec

    def fake_clock() -> float:
        return now_ref[0]

    class FlakyRateLimitClient:
        def __init__(self, fail_times: int) -> None:
            self.attempts = 0
            self.fail_times = fail_times

        def adj_factor(self, **kwargs: Any) -> pd.DataFrame:
            self.attempts += 1
            if self.attempts <= self.fail_times:
                raise RuntimeError(
                    f"抱歉，您每分钟最多访问该接口200次 (token={secret})"
                )
            return pd.DataFrame(_load_fixture("tushare_adj_factor.json"))

    # Case 1: succeeds on 3rd attempt after exponential backoff (1.0s, 2.0s) and never leaks token
    flaky = FlakyRateLimitClient(fail_times=2)
    src = TushareSource(
        token=secret,
        client=flaky,
        retry_times=3,
        backoff_base_sec=1.0,
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    assert secret not in repr(src)
    with caplog.at_level(logging.WARNING):
        df = src.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert len(df) == 2
    assert sleeps == [1.0, 2.0]
    assert secret not in caplog.text
    assert "***REDACTED***" in caplog.text

    # Case 2: retries exhausted -> SOURCE_RATE_LIMITED with token redacted
    sleeps.clear()
    always_limited = FlakyRateLimitClient(fail_times=10)
    src_limited = TushareSource(
        token=secret,
        client=always_limited,
        retry_times=2,
        backoff_base_sec=0.5,
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    with pytest.raises(errors.QuantError) as exc_info:
        src_limited.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert exc_info.value.code == errors.SOURCE_RATE_LIMITED
    assert sleeps == [0.5, 1.0]
    assert secret not in str(exc_info.value)
    assert secret not in json.dumps(exc_info.value.details)

    # Case 3: auth failure raises SOURCE_AUTH_FAILED immediately (zero retries) & redacts token
    sleeps.clear()

    class AuthFailClient:
        def __init__(self) -> None:
            self.calls = 0

        def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            raise RuntimeError(f"没有接口访问权限 token={secret}")

    auth_client = AuthFailClient()
    src_auth = TushareSource(
        token=secret,
        client=auth_client,
        retry_times=3,
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    with pytest.raises(errors.QuantError) as auth_exc:
        src_auth.fetch_industry_map()
    assert auth_exc.value.code == errors.SOURCE_AUTH_FAILED
    assert auth_client.calls == 1
    assert sleeps == []
    assert secret not in str(auth_exc.value)

    # Case 4: max_calls_per_min throttling sleeps until 60s window passes
    sleeps.clear()
    now_ref[0] = 1000.0
    src_throttled = TushareSource(
        client=FakeTushareClient(),
        max_calls_per_min=2,
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    src_throttled.fetch_adj_factor_by_date(date(2026, 7, 6))
    now_ref[0] += 5.0
    src_throttled.fetch_adj_factor_by_date(date(2026, 7, 6))
    now_ref[0] += 5.0
    src_throttled.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert sleeps == [50.0]


def test_tushare_missing_token_without_injected_client_raises_auth_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from qw.data.sources.tushare import TushareSource

    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    source = TushareSource()
    with pytest.raises(errors.QuantError) as exc_info:
        source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_info.value.code == errors.SOURCE_AUTH_FAILED


class FakeAKShareClient:
    """Recorded/fixture-backed AKShare fake for offline tests."""

    def __init__(self, *, failing_endpoints: set[str] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.failing_endpoints: set[str] = set(failing_endpoints or ())
        self._industry = _load_fixture("akshare_industry.json")

    def _record_and_check(self, name: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((name, dict(kwargs)))
        if name in self.failing_endpoints:
            raise ConnectionError(f"upstream error on {name}")

    def stock_zh_a_spot_em(self) -> pd.DataFrame:
        self._record_and_check("stock_zh_a_spot_em", {})
        return pd.DataFrame(_load_fixture("akshare_market_spot.json"))

    def stock_zh_a_hist(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_zh_a_hist", kwargs)
        return pd.DataFrame(_load_fixture("akshare_stock_hist.json"))

    def stock_fhps_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_fhps_em", kwargs)
        if kwargs.get("date") == "20251231":
            return pd.DataFrame(_load_fixture("akshare_dividend.json"))
        return pd.DataFrame()

    def tool_trade_date_hist_sina(self) -> pd.DataFrame:
        self._record_and_check("tool_trade_date_hist_sina", {})
        return pd.DataFrame(_load_fixture("akshare_trade_cal.json"))

    def stock_zh_index_daily_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_zh_index_daily_em", kwargs)
        return pd.DataFrame(_load_fixture("akshare_index_daily.json"))

    def stock_board_industry_name_em(self) -> pd.DataFrame:
        self._record_and_check("stock_board_industry_name_em", {})
        return pd.DataFrame(self._industry["boards"])

    def stock_board_industry_cons_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_board_industry_cons_em", kwargs)
        symbol = kwargs.get("symbol", "")
        return pd.DataFrame(self._industry["constituents"].get(symbol, []))


def test_akshare_spot_hist_dividends_calendar_index_and_industry() -> None:
    from qw.data.sources.akshare import AKShareSource

    client = FakeAKShareClient()
    source = AKShareSource(client=client, today_fn=lambda: date(2026, 7, 6))
    assert isinstance(source, DataSource)
    assert source.name == "akshare"

    # 1. Full-market post-close spot snapshot (1 call, lots x100, CNY turnover, skips B/NaN)
    spot_df = source.fetch_market_spot_snapshot()
    assert list(spot_df.columns) == [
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
    assert set(spot_df["instrument_id"]) == {"XSHG:600000", "XSHE:000001", "XBSE:430047"}
    s0 = spot_df.loc[spot_df["instrument_id"] == "XSHG:600000"].iloc[0]
    assert s0["trade_date"] == date(2026, 7, 6)
    assert s0["close"] == pytest.approx(10.2)
    assert s0["volume_shares"] == 1_234_500
    assert s0["turnover_cny"] == pytest.approx(12_530_175.0)
    assert s0["source"] == "akshare"

    # 2. Targeted single-stock raw daily verification (MUST pass adjust="")
    hist_df = source.fetch_daily_by_symbol("XSHG:600000", date(2026, 7, 6), date(2026, 7, 7))
    hist_call = [kw for name, kw in client.calls if name == "stock_zh_a_hist"][-1]
    assert hist_call["adjust"] == ""
    assert hist_call["symbol"] == "600000"
    assert len(hist_df) == 2
    assert hist_df.iloc[0]["instrument_id"] == "XSHG:600000"
    assert hist_df.iloc[0]["volume_shares"] == 1_234_500
    assert hist_df.iloc[0]["turnover_cny"] == pytest.approx(12_530_175.0)

    # fetch_daily_by_date: today uses spot snapshot; historical without symbols -> UNSUPPORTED;
    # targeted historical with explicit symbols uses stock_zh_a_hist(..., adjust="")
    today_df = source.fetch_daily_by_date(date(2026, 7, 6))
    assert len(today_df) == 3
    targeted_df = source.fetch_daily_by_date(date(2026, 7, 7), symbols=["XSHG:600000"])
    assert len(targeted_df) == 1
    assert targeted_df.iloc[0]["trade_date"] == date(2026, 7, 7)
    with pytest.raises(errors.QuantError) as hist_exc:
        source.fetch_daily_by_date(date(2026, 7, 1))
    assert hist_exc.value.code == errors.SOURCE_UNSUPPORTED

    # 3. Dividends: per-10-share divided by 10 -> per-share CNY & bonus_ratio, filters out proposals
    div_df = source.fetch_dividends(date(2026, 6, 1), date(2026, 6, 30))
    assert list(div_df.columns) == [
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
    assert len(div_df) == 2
    assert "XSHE:300750" not in set(div_df["instrument_id"])
    d_600000 = div_df.loc[div_df["instrument_id"] == "XSHG:600000"].iloc[0]
    assert d_600000["cash_div_per_share"] == pytest.approx(0.5)  # 5.0 / 10
    assert d_600000["bonus_ratio"] == pytest.approx(0.0)
    assert d_600000["source"] == "akshare"
    d_000001 = div_df.loc[div_df["instrument_id"] == "XSHE:000001"].iloc[0]
    assert d_000001["cash_div_per_share"] == pytest.approx(0.2)  # 2.0 / 10
    assert d_000001["bonus_ratio"] == pytest.approx(0.5)  # (2.0 + 3.0) / 10

    # 4. Trade calendar
    cal_df = source.fetch_trade_cal(date(2026, 7, 3), date(2026, 7, 7))
    assert list(cal_df.columns) == ["exchange", "trade_date", "is_open"]
    assert list(cal_df["is_open"]) == [True, False, False, True, True]

    # 5. Index daily
    idx_df = source.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))
    idx_call = [kw for name, kw in client.calls if name == "stock_zh_index_daily_em"][-1]
    assert idx_call["symbol"] == "sh000300"
    assert list(idx_df.columns) == [
        "trade_date",
        "index_id",
        "open",
        "high",
        "low",
        "close",
        "source",
    ]
    assert idx_df.iloc[0]["index_id"] == "XSHG:000300"
    assert idx_df.iloc[0]["source"] == "akshare"

    # 6. Industry map with pit_quality == "current_snapshot_approx"
    ind_df = source.fetch_industry_map()
    assert list(ind_df.columns) == [
        "instrument_id",
        "industry_l1",
        "effective_from",
        "effective_to",
        "pit_quality",
        "source",
    ]
    assert len(ind_df) == 3
    assert set(ind_df["pit_quality"]) == {"current_snapshot_approx"}
    assert ind_df.loc[ind_df["instrument_id"] == "XSHE:300750", "industry_l1"].iloc[0] == "电力设备"


@pytest.mark.parametrize(
    "method_name,args",
    [
        ("fetch_stock_basic", ()),
        ("fetch_namechange", ()),
        ("fetch_adj_factor_by_date", (date(2026, 7, 6),)),
        ("fetch_daily_basic_by_date", (date(2026, 7, 6),)),
        ("fetch_stk_limit_by_date", (date(2026, 7, 6),)),
        ("fetch_suspend_by_date", (date(2026, 7, 6),)),
    ],
)
def test_akshare_unsupported_endpoints_raise_source_unsupported(
    method_name: str, args: tuple[Any, ...]
) -> None:
    from qw.data.sources.akshare import AKShareSource

    source = AKShareSource(client=FakeAKShareClient())
    with pytest.raises(errors.QuantError) as exc_info:
        getattr(source, method_name)(*args)
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED


def test_probe_handles_tushare_denied_b_share_note_and_writes_manifest(
    tmp_path: Path,
) -> None:
    from qw.data.sources.akshare import AKShareSource
    from qw.data.sources.probe import probe_sources, run_probe
    from qw.data.sources.tushare import TushareSource

    secret = "PROBE_SECRET_TOKEN_XYZ"
    ts_client = FakeTushareClient(denied_endpoints={"index_member_all", "stk_limit"})
    ak_client = FakeAKShareClient(failing_endpoints={"stock_zh_a_spot_em"})

    ts_src = TushareSource(
        token=secret,
        client=ts_client,
        probe_sample_date=date(2026, 7, 7),
        sdk_version="1.4.0-test",
    )
    ak_src = AKShareSource(
        client=ak_client,
        retry_times=0,
        today_fn=lambda: date(2026, 7, 7),
        probe_sample_date=date(2026, 7, 7),
        sdk_version="1.15.0-test",
    )

    # Seed an existing capabilities.yaml with qmt_export to verify preserve_existing=True
    out_path = tmp_path / "capabilities.yaml"
    out_path.write_text(
        Path("config/capabilities.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    manifest = run_probe([ts_src, ak_src], output_path=out_path, preserve_existing=True)

    # No leftover temporary files
    assert [p.name for p in tmp_path.iterdir()] == ["capabilities.yaml"]

    # Token must NEVER appear in the written YAML
    raw_yaml = out_path.read_text(encoding="utf-8")
    assert secret not in raw_yaml

    # Round-trip validation via frozen load_capabilities_manifest
    reloaded = load_capabilities_manifest(out_path)
    assert reloaded.updated_at is not None
    assert reloaded.updated_at.tzinfo is not None

    # Tushare: denied endpoints marked 'denied', others 'verified', B-share count recorded
    ts_caps = reloaded.providers["tushare"]
    assert ts_caps.sdk_version == "1.4.0-test"
    assert ts_caps.datasets["industry_map"].status == "denied"
    assert ts_caps.datasets["stk_limit"].status == "denied"
    assert ts_caps.datasets["daily"].status == "verified"
    assert ts_caps.datasets["stock_basic"].status == "verified"
    assert "filtered_b_shares=3" in ts_caps.datasets["stock_basic"].note

    # AKShare: failing spot endpoint marked 'unavailable' without crashing, others 'verified'
    ak_caps = reloaded.providers["akshare"]
    assert ak_caps.sdk_version == "1.15.0-test"
    assert ak_caps.datasets["market_spot"].status == "unavailable"
    assert ak_caps.datasets["industry_map"].status == "verified"
    assert ak_caps.datasets["daily"].status == "verified"

    # Existing untouched provider preserved
    assert "qmt_export" in reloaded.providers
    assert reloaded.providers["qmt_export"].datasets["daily"].status == "untested"

    # Also verify Mapping[str, DataSource] input with a custom 3rd source (e.g. qmt_export for T1.6)
    class FakeQmtSource:
        name = "qmt_export"
        sdk_version = "qmt-builtin-1.0"

        def probe(self) -> dict[str, EndpointCapability]:
            return {"daily": EndpointCapability(status="verified", note="fin ok")}

        def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_stock_basic(self) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_namechange(self) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_industry_map(self) -> pd.DataFrame:
            raise errors.QuantError(errors.SOURCE_UNSUPPORTED, "unsupported")

        def fetch_market_spot_snapshot(self) -> pd.DataFrame:
            return pd.DataFrame()

    mapping_manifest = probe_sources(
        {"tushare": ts_src, "akshare": ak_src, "qmt_export": FakeQmtSource()}
    )
    assert set(mapping_manifest.providers.keys()) == {"tushare", "akshare", "qmt_export"}
    assert mapping_manifest.providers["qmt_export"].datasets["daily"].status == "verified"
    assert manifest.providers["tushare"].datasets["daily"].status == "verified"


def test_lazy_sdk_imports_raise_cfg_invalid_when_optional_extras_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib

    from qw.data.sources.akshare import AKShareSource
    from qw.data.sources.tushare import TushareSource

    real_import = importlib.import_module

    def fake_import(name: str, package: str | None = None) -> Any:
        if name in ("tushare", "akshare"):
            raise ImportError(f"simulated missing optional package: {name}")
        return real_import(name, package)

    monkeypatch.setattr(importlib, "import_module", fake_import)

    ts_src = TushareSource(token="dummy_token_for_import_check")
    assert ts_src.sdk_version is None
    with pytest.raises(errors.QuantError) as ts_exc:
        ts_src.fetch_daily_by_date(date(2026, 7, 6))
    assert ts_exc.value.code == errors.CFG_INVALID
    assert "dummy_token_for_import_check" not in str(ts_exc.value)

    ak_src = AKShareSource()
    assert ak_src.sdk_version is None
    with pytest.raises(errors.QuantError) as ak_exc:
        ak_src.fetch_market_spot_snapshot()
    assert ak_exc.value.code == errors.CFG_INVALID


@pytest.mark.online
@pytest.mark.skipif(
    os.environ.get("QW_RUN_ONLINE_TESTS") != "1" or not os.environ.get("TUSHARE_TOKEN"),
    reason="online Tushare test requires QW_RUN_ONLINE_TESTS=1 and TUSHARE_TOKEN",
)
def test_online_tushare_probe_smoke(tmp_path: Path) -> None:
    from qw.data.sources.probe import run_probe
    from qw.data.sources.tushare import TushareSource

    out_path = tmp_path / "capabilities.yaml"
    manifest = run_probe([TushareSource()], output_path=out_path, preserve_existing=False)
    assert manifest.providers["tushare"].datasets["trade_cal"].status == "verified"


@pytest.mark.online
@pytest.mark.skipif(
    os.environ.get("QW_RUN_ONLINE_TESTS") != "1",
    reason="online AKShare test requires QW_RUN_ONLINE_TESTS=1",
)
def test_online_akshare_probe_smoke(tmp_path: Path) -> None:
    from qw.data.sources.akshare import AKShareSource
    from qw.data.sources.probe import run_probe

    out_path = tmp_path / "capabilities.yaml"
    manifest = run_probe([AKShareSource()], output_path=out_path, preserve_existing=False)
    assert manifest.providers["akshare"].datasets["trade_cal"].status == "verified"
