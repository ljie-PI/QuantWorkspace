"""Offline unit tests for Tushare, AKShare data source adapters and capability probe (T1.2)."""

from __future__ import annotations

import json
import logging
import os
from datetime import date
from errno import ECONNRESET
from http.client import RemoteDisconnected
from pathlib import Path
from types import SimpleNamespace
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

    def __init__(
        self,
        *,
        denied_endpoints: set[str] | None = None,
        industry_current_only: bool = False,
    ) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.denied_endpoints: set[str] = set(denied_endpoints or ())
        self.industry_current_only = industry_current_only
        self._stock_basic = _load_fixture("tushare_stock_basic.json")
        self._namechange = _load_fixture("tushare_namechange.json")
        self._dividend_by_date = _load_fixture("tushare_dividend.json")["by_ex_date"]
        self._industry = _load_fixture("tushare_industry_map.json")

    def _record_and_check(self, name: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((name, dict(kwargs)))
        if name in self.denied_endpoints:
            raise RuntimeError(f"抱歉，您没有接口访问权限：{name} 需要更高积分")

    @staticmethod
    def _slice_rows(rows: list[dict[str, Any]], kwargs: dict[str, Any]) -> pd.DataFrame:
        limit = kwargs.get("limit")
        offset = int(kwargs.get("offset", 0))
        if limit is None:
            return pd.DataFrame(rows[offset:])
        lim = int(limit)
        return pd.DataFrame(rows[offset : offset + lim])

    def trade_cal(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("trade_cal", kwargs)
        return pd.DataFrame(_load_fixture("tushare_trade_cal.json"))

    def stock_basic(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_basic", kwargs)
        status = kwargs.get("list_status", "L")
        return pd.DataFrame(self._stock_basic.get(status, []))

    def namechange(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("namechange", kwargs)
        rows = list(self._namechange)
        ts_code = kwargs.get("ts_code")
        if ts_code:
            rows = [r for r in rows if r["ts_code"] == ts_code]
        return self._slice_rows(rows, kwargs)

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
        ex_date = kwargs.get("ex_date")
        if not ex_date:
            raise RuntimeError("参数无效：dividend 必须提供 ex_date/ts_code 等查询条件")
        pages = self._dividend_by_date.get(str(ex_date), [])
        limit = int(kwargs.get("limit", 2000))
        offset = int(kwargs.get("offset", 0))
        page_idx = offset // limit if limit > 0 else 0
        if page_idx < len(pages):
            return pd.DataFrame(pages[page_idx])
        return pd.DataFrame()

    def index_daily(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_daily", kwargs)
        return pd.DataFrame(_load_fixture("tushare_index_daily.json"))

    def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_member_all", kwargs)
        is_new = str(kwargs.get("is_new", "Y")).upper()
        if is_new == "N" and self.industry_current_only:
            return pd.DataFrame()
        rows = list(self._industry.get(is_new, []))
        return self._slice_rows(rows, kwargs)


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


def test_tushare_namechange_half_open_intervals_pagination_and_deterministic_sort() -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    source = TushareSource(client=client, namechange_page_size=2)
    df = source.fetch_namechange()

    # Paginated with limit=2 over 5 rows -> offsets 0, 2, 4
    nc_calls = [kw for name, kw in client.calls if name == "namechange"]
    assert [(kw["limit"], kw["offset"]) for kw in nc_calls] == [(2, 0), (2, 2), (2, 4)]

    assert list(df.columns) == ["instrument_id", "name", "start_date", "end_date", "is_st"]

    # Deterministic sort by (instrument_id, start_date)
    pairs = list(zip(df["instrument_id"], df["start_date"], strict=True))
    assert pairs == sorted(pairs)

    by_name = df.set_index("name")
    assert bool(by_name.loc["示例银行", "is_st"]) is False
    assert bool(by_name.loc["*ST示例", "is_st"]) is True
    assert bool(by_name.loc["退市示例", "is_st"]) is True
    assert bool(by_name.loc["ST制造", "is_st"]) is True
    assert bool(by_name.loc["示例制造", "is_st"]) is False

    # Half-open [start_date, end_date): no 1-day gap on 2024-04-30 or 2022-04-20
    assert by_name.loc["*ST示例", "start_date"] == date(2023, 5, 4)
    assert by_name.loc["*ST示例", "end_date"] == date(2024, 5, 1)
    assert by_name.loc["退市示例", "start_date"] == date(2024, 5, 1)
    assert by_name.loc["退市示例", "end_date"] == date(2024, 6, 21)
    assert by_name.loc["ST制造", "start_date"] == date(2021, 4, 20)
    assert by_name.loc["ST制造", "end_date"] == date(2022, 4, 21)
    assert by_name.loc["示例制造", "start_date"] == date(2022, 4, 21)
    assert by_name.loc["示例制造", "end_date"] is None

    # Verify half-open membership check start_date <= T < end_date has zero gap on boundary dates
    boundaries = [
        (date(2024, 4, 30), "XSHE:000018"),
        (date(2022, 4, 20), "XSHE:002594"),
    ]
    for boundary_d, inst in boundaries:
        matches = df[
            (df["instrument_id"] == inst)
            & (df["start_date"] <= boundary_d)
            & (df["end_date"].isna() | (boundary_d < df["end_date"]))
        ]
        assert len(matches) == 1
        assert bool(matches.iloc[0]["is_st"]) is True


def test_tushare_industry_map_pit_exact_vs_current_approx_and_pagination() -> None:
    from qw.data.sources.tushare import TushareSource

    # Case 1: Both historical (is_new="N") and current (is_new="Y") fetched with pagination
    client = FakeTushareClient()
    source = TushareSource(client=client, industry_page_size=1)
    df = source.fetch_industry_map()

    ind_calls = [kw for name, kw in client.calls if name == "index_member_all"]
    assert any(kw.get("is_new") == "N" for kw in ind_calls)
    assert any(kw.get("is_new") == "Y" for kw in ind_calls)
    assert all("limit" in kw and "offset" in kw for kw in ind_calls)

    assert list(df.columns) == [
        "instrument_id",
        "industry_l1",
        "effective_from",
        "effective_to",
        "pit_quality",
        "source",
    ]
    assert len(df) == 3
    assert set(df["pit_quality"]) == {"pit_exact"}

    # Half-open [effective_from, effective_to) for historical switch on 300750:
    # 2018-06-11..2020-06-30 -> [2018-06-11, 2020-07-01), followed by [2020-07-01, None)
    hist_300750 = df[(df["instrument_id"] == "XSHE:300750") & (df["industry_l1"] == "汽车")].iloc[0]
    curr_300750 = df[
        (df["instrument_id"] == "XSHE:300750") & (df["industry_l1"] == "电力设备")
    ].iloc[0]
    assert hist_300750["effective_from"] == date(2018, 6, 11)
    assert hist_300750["effective_to"] == date(2020, 7, 1)
    assert curr_300750["effective_from"] == date(2020, 7, 1)
    assert curr_300750["effective_to"] is None

    # Case 2: Current-only snapshot (no historical exits) must be marked current_snapshot_approx
    approx_client = FakeTushareClient(industry_current_only=True)
    approx_src = TushareSource(client=approx_client)
    approx_df = approx_src.fetch_industry_map()
    assert len(approx_df) == 2
    assert set(approx_df["pit_quality"]) == {"current_snapshot_approx"}


def test_tushare_industry_map_nan_safe_column_fallback() -> None:
    from qw.data.sources.tushare import TushareSource

    class NanFallbackClient:
        def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
            if kwargs.get("is_new") == "N" or int(kwargs.get("offset", 0)) > 0:
                return pd.DataFrame()
            return pd.DataFrame(
                [
                    {
                        "ts_code": "600000.SH",
                        "l1_name": float("nan"),
                        "index_name": "银行业",
                        "in_date": "20140221",
                        "out_date": None,
                    }
                ]
            )

    src = TushareSource(client=NanFallbackClient())
    df = src.fetch_industry_map()
    assert df.iloc[0]["industry_l1"] == "银行业"


def test_tushare_dividends_multiday_ex_date_slices_and_page_size_2_overlap_dedupe() -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    source = TushareSource(client=client, dividend_page_size=2)
    df = source.fetch_dividends(date(2026, 6, 11), date(2026, 6, 15))

    div_calls = [kw for name, kw in client.calls if name == "dividend"]
    # Every multi-day dividend call MUST carry an explicit ex_date filter
    assert len(div_calls) > 0
    assert all(kw.get("ex_date") for kw in div_calls)
    assert {kw["ex_date"] for kw in div_calls} == {
        "20260611",
        "20260612",
        "20260613",
        "20260614",
        "20260615",
    }

    # On 20260615, 4 pages fetched with page_size=2: offsets 0, 2, 4, 6
    calls_0615 = [kw for kw in div_calls if kw["ex_date"] == "20260615"]
    assert [(kw["limit"], kw["offset"]) for kw in calls_0615] == [(2, 0), (2, 2), (2, 4), (2, 6)]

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
    # Kept rows (deduped across pages AND across slices):
    # 1. XSHG:600000 end_date=2025-12-31 ex_date=2026-06-11 (deduped across slices 0611 & 0615)
    # 2. XSHE:000001 end_date=2025-12-31 ex_date=2026-06-15 (deduped across pages 0 & 1; bo+co=0.5)
    # 3. XSHG:688981 end_date=2025-12-31 ex_date=2026-06-15 (stk_div=0.4, div_listdate=2026-06-16)
    # 4. XSHG:600000 end_date=2026-06-30 ex_date=2026-06-15 (distinct end_date/ex_date -> kept)
    # Excluded: 300750 (div_proc='预案'), 002594 (ex_date=None)
    assert len(df) == 4
    assert "XSHE:300750" not in set(df["instrument_id"])
    assert "XSHE:002594" not in set(df["instrument_id"])

    row_600000 = df.loc[
        (df["instrument_id"] == "XSHG:600000") & (df["end_date"] == date(2025, 12, 31))
    ].iloc[0]
    assert row_600000["cash_div_per_share"] == pytest.approx(0.50)
    assert row_600000["bonus_ratio"] == pytest.approx(0.0)

    row_000001 = df.loc[df["instrument_id"] == "XSHE:000001"].iloc[0]
    assert row_000001["cash_div_per_share"] == pytest.approx(0.20)
    assert row_000001["bonus_ratio"] == pytest.approx(0.5)
    assert row_000001["div_listdate"] == date(2026, 6, 16)

    row_688981 = df.loc[df["instrument_id"] == "XSHG:688981"].iloc[0]
    assert row_688981["bonus_ratio"] == pytest.approx(0.4)
    assert row_688981["div_listdate"] == date(2026, 6, 16)


@pytest.mark.parametrize("bad_max_pages", [0, -1, -50])
def test_tushare_max_pages_validation(bad_max_pages: int) -> None:
    from qw.data.sources.tushare import TushareSource

    default_src = TushareSource(client=FakeTushareClient())
    assert default_src.max_pages == 200

    with pytest.raises(errors.QuantError) as exc_info:
        TushareSource(client=FakeTushareClient(), max_pages=bad_max_pages)
    assert exc_info.value.code == errors.CFG_INVALID
    assert "max_pages" in exc_info.value.message


@pytest.mark.parametrize(
    "method_name,endpoint,page_size_kw",
    [
        ("fetch_namechange", "namechange", "namechange_page_size"),
        ("fetch_industry_map", "index_member_all", "industry_page_size"),
        ("fetch_dividends", "dividend", "dividend_page_size"),
    ],
)
def test_tushare_pagination_duplicate_page_when_offset_ignored(
    method_name: str,
    endpoint: str,
    page_size_kw: str,
) -> None:
    from qw.data.sources.tushare import TushareSource

    page_size = 2

    class OffsetIgnoredClient:
        def __init__(self) -> None:
            self.calls = 0

        def _fixed_page(self, rows: list[dict[str, Any]]) -> pd.DataFrame:
            self.calls += 1
            if self.calls > 5:
                raise AssertionError("infinite pagination loop detected")
            return pd.DataFrame(rows)

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            return self._fixed_page(
                [
                    {
                        "ts_code": "600000.SH",
                        "name": "示例银行",
                        "start_date": "20200101",
                        "end_date": "20210101",
                    },
                    {
                        "ts_code": "000001.SZ",
                        "name": "平安示例",
                        "start_date": "20200101",
                        "end_date": None,
                    },
                ]
            )

        def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
            return self._fixed_page(
                [
                    {
                        "ts_code": "600000.SH",
                        "l1_name": "银行",
                        "in_date": "20180101",
                        "out_date": "20200101",
                    },
                    {
                        "ts_code": "000001.SZ",
                        "l1_name": "银行",
                        "in_date": "20180101",
                        "out_date": None,
                    },
                ]
            )

        def dividend(self, **kwargs: Any) -> pd.DataFrame:
            return self._fixed_page(
                [
                    {
                        "ts_code": "600000.SH",
                        "end_date": "20251231",
                        "ann_date": "20260401",
                        "div_proc": "实施",
                        "stk_div": 0.0,
                        "stk_bo_rate": 0.0,
                        "stk_co_rate": 0.0,
                        "cash_div": 0.5,
                        "cash_div_tax": 0.5,
                        "record_date": "20260610",
                        "ex_date": "20260611",
                        "pay_date": "20260611",
                        "div_listdate": None,
                    },
                    {
                        "ts_code": "000001.SZ",
                        "end_date": "20251231",
                        "ann_date": "20260401",
                        "div_proc": "实施",
                        "stk_div": 0.0,
                        "stk_bo_rate": 0.0,
                        "stk_co_rate": 0.0,
                        "cash_div": 0.2,
                        "cash_div_tax": 0.2,
                        "record_date": "20260610",
                        "ex_date": "20260611",
                        "pay_date": "20260611",
                        "div_listdate": None,
                    },
                ]
            )

    client = OffsetIgnoredClient()
    src = TushareSource(client=client, **{page_size_kw: page_size})

    with pytest.raises(errors.QuantError) as exc_info:
        if method_name == "fetch_dividends":
            src.fetch_dividends(date(2026, 6, 11), date(2026, 6, 11))
        else:
            getattr(src, method_name)()

    assert client.calls == 2
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED
    details = exc_info.value.details
    assert details["provider"] == "tushare"
    assert details["endpoint"] == endpoint
    assert details["reason"] == "pagination_duplicate_page"
    assert details["page_size"] == page_size
    assert details["offset"] == page_size
    assert details["pages_fetched"] == 2
    assert details["max_pages"] == 200
    assert "limit/offset" in details["hint"]


def test_tushare_pagination_duplicate_page_when_limit_and_offset_ignored_with_nans() -> None:
    from qw.data.sources.tushare import TushareSource

    class LimitAndOffsetIgnoredClient:
        def __init__(self) -> None:
            self.calls = 0

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            if self.calls > 5:
                raise AssertionError("infinite pagination loop detected")
            # Returns 3 rows (> page_size=2) with both None and NaN values on every call
            return pd.DataFrame(
                [
                    {
                        "ts_code": "600000.SH",
                        "name": "示例银行",
                        "start_date": "20200101",
                        "end_date": None,
                        "extra_score": float("nan"),
                    },
                    {
                        "ts_code": "000001.SZ",
                        "name": "平安示例",
                        "start_date": "20200201",
                        "end_date": float("nan"),
                        "extra_score": 1.5,
                    },
                    {
                        "ts_code": "300750.SZ",
                        "name": "宁德示例",
                        "start_date": "20200301",
                        "end_date": None,
                        "extra_score": float("nan"),
                    },
                ]
            )

    client = LimitAndOffsetIgnoredClient()
    src = TushareSource(client=client, namechange_page_size=2)

    with pytest.raises(errors.QuantError) as exc_info:
        src.fetch_namechange()

    assert client.calls == 2
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED
    assert exc_info.value.details["reason"] == "pagination_duplicate_page"
    assert exc_info.value.details["pages_fetched"] == 2
    assert exc_info.value.details["offset"] == 2


def test_tushare_pagination_max_pages_exceeded() -> None:
    from qw.data.sources.tushare import TushareSource

    class EndlessDistinctPagesClient:
        def __init__(self) -> None:
            self.calls = 0

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            if self.calls > 6:
                raise AssertionError("max_pages ceiling did not stop pagination")
            limit = int(kwargs["limit"])
            offset = int(kwargs["offset"])
            rows = [
                {
                    "ts_code": f"60{offset + i:04d}.SH",
                    "name": f"示例{offset + i}",
                    "start_date": "20200101",
                    "end_date": None,
                }
                for i in range(limit)
            ]
            return pd.DataFrame(rows)

    client = EndlessDistinctPagesClient()
    src = TushareSource(client=client, namechange_page_size=2, max_pages=3)

    with pytest.raises(errors.QuantError) as exc_info:
        src.fetch_namechange()

    assert client.calls == 3
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED
    details = exc_info.value.details
    assert details["provider"] == "tushare"
    assert details["endpoint"] == "namechange"
    assert details["reason"] == "pagination_max_pages_exceeded"
    assert details["page_size"] == 2
    assert details["offset"] == 4
    assert details["pages_fetched"] == 3
    assert details["max_pages"] == 3
    assert "limit/offset" in details["hint"]


def test_tushare_pagination_normal_partial_and_exact_multiple_within_max_pages() -> None:
    from qw.data.sources.tushare import TushareSource

    class PaginatedNamechangeClient:
        def __init__(self, total_rows: int) -> None:
            self.calls: list[tuple[int, int]] = []
            self._rows = [
                {
                    "ts_code": f"60{i:04d}.SH",
                    "name": f"示例{i}",
                    "start_date": "20200101",
                    "end_date": None,
                }
                for i in range(total_rows)
            ]

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            limit = int(kwargs["limit"])
            offset = int(kwargs["offset"])
            self.calls.append((limit, offset))
            return pd.DataFrame(self._rows[offset : offset + limit])

    # Case 1: 5 rows with page_size=2 -> 2 full pages + 1 partial page (len=1)
    partial_client = PaginatedNamechangeClient(total_rows=5)
    partial_src = TushareSource(client=partial_client, namechange_page_size=2, max_pages=3)
    partial_df = partial_src.fetch_namechange()
    assert partial_client.calls == [(2, 0), (2, 2), (2, 4)]
    assert len(partial_df) == 5

    # Case 2: 4 rows (exact multiple of page_size=2) -> 2 full pages + 1 empty final page
    # within max_pages=3 succeeds cleanly
    exact_client = PaginatedNamechangeClient(total_rows=4)
    exact_src = TushareSource(client=exact_client, namechange_page_size=2, max_pages=3)
    exact_df = exact_src.fetch_namechange()
    assert exact_client.calls == [(2, 0), (2, 2), (2, 4)]
    assert len(exact_df) == 4


def test_tushare_pagination_duplicate_page_with_reordered_columns() -> None:
    from qw.data.sources.tushare import TushareSource

    class ReorderedColumnsClient:
        def __init__(self) -> None:
            self.calls = 0

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            if self.calls > 5:
                raise AssertionError("infinite pagination loop detected")
            rows = [
                {
                    "ts_code": "600000.SH",
                    "name": "示例银行",
                    "start_date": "20200101",
                    "end_date": "20210101",
                },
                {
                    "ts_code": "000001.SZ",
                    "name": "平安示例",
                    "start_date": "20200101",
                    "end_date": None,
                },
            ]
            cols = (
                ["ts_code", "name", "start_date", "end_date"]
                if self.calls == 1
                else ["end_date", "start_date", "name", "ts_code"]
            )
            return pd.DataFrame(rows, columns=cols)

    client = ReorderedColumnsClient()
    src = TushareSource(client=client, namechange_page_size=2)

    with pytest.raises(errors.QuantError) as exc_info:
        src.fetch_namechange()

    assert client.calls == 2
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED
    assert exc_info.value.details["reason"] == "pagination_duplicate_page"


def test_tushare_pagination_duplicate_page_with_differing_dtypes() -> None:
    from qw.data.sources.tushare import TushareSource

    class DifferingDtypeClient:
        def __init__(self) -> None:
            self.calls = 0

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            if self.calls > 5:
                raise AssertionError("infinite pagination loop detected")
            if self.calls == 1:
                return pd.DataFrame(
                    {
                        "ts_code": pd.Series(["600000.SH", "000001.SZ"], dtype="object"),
                        "name": pd.Series(["示例银行", "平安示例"], dtype="object"),
                        "start_date": pd.Series(["20200101", "20200201"], dtype="object"),
                        "end_date": pd.Series([None, None], dtype="object"),
                        "extra_num": pd.Series([1, 2], dtype="int64"),
                    }
                )
            return pd.DataFrame(
                {
                    "ts_code": pd.Series(["600000.SH", "000001.SZ"], dtype="string"),
                    "name": pd.Series(["示例银行", "平安示例"], dtype="string"),
                    "start_date": pd.Series(["20200101", "20200201"], dtype="string"),
                    "end_date": pd.Series([float("nan"), float("nan")], dtype="float64"),
                    "extra_num": pd.Series([1.0, 2.0], dtype="float64"),
                }
            )

    client = DifferingDtypeClient()
    src = TushareSource(client=client, namechange_page_size=2)

    with pytest.raises(errors.QuantError) as exc_info:
        src.fetch_namechange()

    assert client.calls == 2
    assert exc_info.value.code == errors.SOURCE_UNSUPPORTED
    assert exc_info.value.details["reason"] == "pagination_duplicate_page"


def test_tushare_pagination_bool_vs_int_pages_are_not_treated_as_duplicate() -> None:
    from qw.data.sources.tushare import TushareSource

    class BoolVsIntClient:
        def __init__(self) -> None:
            self.calls = 0

        def namechange(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            if self.calls == 1:
                return pd.DataFrame(
                    {
                        "ts_code": ["600000.SH", "000001.SZ"],
                        "name": ["示例银行", "平安示例"],
                        "start_date": ["20200101", "20200201"],
                        "end_date": [None, None],
                        "flag": pd.Series([True, False], dtype="bool"),
                    }
                )
            if self.calls == 2:
                return pd.DataFrame(
                    {
                        "ts_code": ["600000.SH", "000001.SZ"],
                        "name": ["示例银行", "平安示例"],
                        "start_date": ["20200101", "20200201"],
                        "end_date": [None, None],
                        "flag": pd.Series([1, 0], dtype="int64"),
                    }
                )
            return pd.DataFrame()

    client = BoolVsIntClient()
    src = TushareSource(client=client, namechange_page_size=2, max_pages=3)
    df = src.fetch_namechange()
    assert client.calls == 3
    assert len(df) == 2


@pytest.mark.parametrize("bad_page_size", [0, -1])
def test_tushare_pagination_invalid_page_size_fails_fast_without_api_calls(
    bad_page_size: int,
) -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    src = TushareSource(client=client)
    src.namechange_page_size = bad_page_size

    with pytest.raises(errors.QuantError) as exc_info:
        src.fetch_namechange()

    assert exc_info.value.code == errors.CFG_INVALID
    assert "page_size" in exc_info.value.message
    assert client.calls == []


def test_tushare_rate_limit_backoff_error_classification_and_token_redaction(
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
                    f'抱歉，您每分钟最多访问该接口200次 (token="{secret}")'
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

    # Case 2: retries exhausted -> SOURCE_RATE_LIMITED with reason=rate_limit_exhausted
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
    assert exc_info.value.details["reason"] == "rate_limit_exhausted"
    assert sleeps == [0.5, 1.0]
    assert secret not in str(exc_info.value)
    assert secret not in json.dumps(exc_info.value.details)

    # Case 3: auth error containing "20260429" is NOT misclassified as HTTP 429 rate-limit
    sleeps.clear()

    class AuthWithDate429Client:
        def __init__(self) -> None:
            self.calls = 0

        def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            raise RuntimeError(f"没有接口访问权限 trade_date=20260429 token='{secret}'")

    auth_client = AuthWithDate429Client()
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
    assert auth_exc.value.details["reason"] == "auth_failed"
    assert auth_client.calls == 1
    assert sleeps == []
    assert secret not in str(auth_exc.value)

    # Case 4: "参数无效" is NOT misclassified as SOURCE_AUTH_FAILED and has reason=upstream_error
    class BadParamClient:
        def __init__(self) -> None:
            self.calls = 0

        def daily(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            raise RuntimeError("参数无效：trade_date 格式错误 600401.SH")

    bad_param_client = BadParamClient()
    src_bad = TushareSource(
        client=bad_param_client,
        retry_times=2,
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    with pytest.raises(errors.QuantError) as bad_exc:
        src_bad.fetch_daily_by_date(date(2026, 7, 6))
    assert bad_exc.value.code != errors.SOURCE_AUTH_FAILED
    assert bad_exc.value.details["reason"] == "upstream_error"
    assert bad_param_client.calls == 1

    # Case 5: max_calls_per_min throttling sleeps until 60s window passes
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


def test_tushare_injected_client_does_not_read_env_token_and_get_client_redacts_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib
    import types

    from qw.data.sources import tushare as tushare_mod
    from qw.data.sources.tushare import TushareSource

    # HV-6: injected client must never read TUSHARE_TOKEN from environment
    class ForbiddenEnv:
        def get(self, key: str, default: str = "") -> str:
            if key == "TUSHARE_TOKEN":
                raise AssertionError("TushareSource(client=...) must not read TUSHARE_TOKEN")
            return default

    monkeypatch.setattr(tushare_mod.os, "environ", ForbiddenEnv())
    injected_src = TushareSource(client=FakeTushareClient())
    assert len(injected_src.fetch_adj_factor_by_date(date(2026, 7, 6))) == 2
    monkeypatch.undo()

    # Missing token when no client injected -> SOURCE_AUTH_FAILED
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    no_tok_src = TushareSource()
    with pytest.raises(errors.QuantError) as exc_info:
        no_tok_src.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_info.value.code == errors.SOURCE_AUTH_FAILED

    # HV-3: initializing the transport must redact any failure containing the token.
    secret = "INIT_FAILURE_SECRET_TOKEN_12345"
    fake_ts = types.SimpleNamespace(__version__="1.4.0")

    def boom_client(tok: str) -> Any:
        raise RuntimeError(f"client initialization failed for token={tok}")

    monkeypatch.setattr(tushare_mod, "_TushareHttpsClient", boom_client)
    real_import = importlib.import_module
    monkeypatch.setattr(
        importlib,
        "import_module",
        lambda name, package=None: fake_ts if name == "tushare" else real_import(name, package),
    )

    init_fail_src = TushareSource(token=secret)
    with pytest.raises(errors.QuantError) as init_exc:
        init_fail_src.fetch_daily_by_date(date(2026, 7, 6))
    assert init_exc.value.code == errors.SOURCE_AUTH_FAILED
    assert secret not in str(init_exc.value)
    assert "***REDACTED***" in str(init_exc.value)


class FakeAKShareClient:
    """Recorded/fixture-backed AKShare fake for offline tests."""

    def __init__(
        self,
        *,
        failing_endpoints: set[str] | None = None,
        empty_trade_cal: bool = False,
    ) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.failing_endpoints: set[str] = set(failing_endpoints or ())
        self.empty_trade_cal = empty_trade_cal
        self._industry = _load_fixture("akshare_industry.json")

    def _record_and_check(self, name: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((name, dict(kwargs)))
        if name in self.failing_endpoints:
            raise ConnectionError(f"upstream error on {name}")

    def stock_zh_a_spot_em(self) -> pd.DataFrame:
        self._record_and_check("stock_zh_a_spot_em", {})
        return pd.DataFrame(_load_fixture("akshare_market_spot.json"))

    def stock_zh_a_hist_em(
        self, *, symbol: str, period: str, start_date: str, end_date: str, adjust: str
    ) -> pd.DataFrame:
        self._record_and_check(
            "stock_zh_a_hist_em",
            dict(
                symbol=symbol,
                period=period,
                start_date=start_date,
                end_date=end_date,
                adjust=adjust,
            ),
        )
        return pd.DataFrame(_load_fixture("akshare_stock_hist.json")).iloc[::-1]

    def stock_fhps_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_fhps_em", kwargs)
        if kwargs.get("date") == "20251231":
            return pd.DataFrame(_load_fixture("akshare_dividend.json"))
        return pd.DataFrame()

    def calendar_trade_date_hist_sina(self) -> pd.DataFrame:
        self._record_and_check("calendar_trade_date_hist_sina", {})
        if self.empty_trade_cal:
            return pd.DataFrame()
        raw = _load_fixture("akshare_trade_cal.json")
        return pd.DataFrame({"trade_date": [date.fromisoformat(row["trade_date"]) for row in raw]})

    def index_zh_daily_sina(self, *, symbol: str) -> pd.DataFrame:
        self._record_and_check("index_zh_daily_sina", {"symbol": symbol})
        raw = pd.DataFrame(_load_fixture("akshare_index_daily.json")).iloc[::-1]
        raw["date"] = pd.to_datetime(raw["date"]).dt.date
        raw["open"] = raw["open"].astype(str)
        return raw

    def stock_board_industry_name_em(self) -> pd.DataFrame:
        self._record_and_check("stock_board_industry_name_em", {})
        return pd.DataFrame(self._industry["boards"])

    def stock_board_industry_cons_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_board_industry_cons_em", kwargs)
        symbol = kwargs.get("symbol", "")
        return pd.DataFrame(self._industry["constituents"].get(symbol, []))


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("302132", "XSHE:302132"),
        ("302132.SZ", "XSHE:302132"),
        ("004000", "XSHE:004000"),
        ("004000.SZ", "XSHE:004000"),
        ("309799", "XSHE:309799"),
        ("309800", None),
        ("309800.SZ", None),
        ("309999.SZ", None),
        ("310000.SZ", None),
        ("005000.SZ", None),
        ("302132.SH", None),
        ("000300.SH", None),
        ("３０２１３２", None),
        ("300114", "XSHE:300114"),
        ("689009", "XSHG:689009"),
        ("920001", "XBSE:920001"),
        ("92001", None),
    ],
)
def test_akshare_spot_applies_stock_ranges_to_bare_and_qualified_codes(
    raw: str, expected: str | None
) -> None:
    from qw.data.sources.akshare import AKShareSource

    class SpotClient:
        def stock_zh_a_spot_em(self) -> pd.DataFrame:
            return pd.DataFrame([{"代码": raw, "最新价": 10.0}])

    spot = AKShareSource(client=SpotClient()).fetch_market_spot_snapshot()
    assert spot["instrument_id"].tolist() == ([expected] if expected else [])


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
    hist_call = [kw for name, kw in client.calls if name == "stock_zh_a_hist_em"][-1]
    assert hist_call == {
        "symbol": "600000",
        "period": "daily",
        "start_date": "20260706",
        "end_date": "20260707",
        "adjust": "",
    }
    assert len(hist_df) == 2
    assert hist_df.iloc[0]["instrument_id"] == "XSHG:600000"
    assert hist_df.iloc[0]["volume_shares"] == 1_234_500
    assert hist_df.iloc[0]["turnover_cny"] == pytest.approx(12_530_175.0)
    assert hist_df["pre_close"].isna().all()

    # fetch_daily_by_date: today uses spot snapshot; historical without symbols -> UNSUPPORTED;
    # targeted historical with explicit symbols also uses raw daily bars
    today_df = source.fetch_daily_by_date(date(2026, 7, 6))
    assert len(today_df) == 3
    targeted_df = source.fetch_daily_by_date(date(2026, 7, 7), symbols=["XSHG:600000"])
    assert len(targeted_df) == 1
    assert targeted_df.iloc[0]["trade_date"] == date(2026, 7, 7)
    with pytest.raises(errors.QuantError) as hist_exc:
        source.fetch_daily_by_date(date(2026, 7, 1))
    assert hist_exc.value.code == errors.SOURCE_UNSUPPORTED

    # 3. Dividends: per-10-share divided by 10, filters proposals, NEVER requests future periods
    div_df = source.fetch_dividends(date(2026, 6, 1), date(2026, 6, 30))
    fhps_periods = [kw["date"] for name, kw in client.calls if name == "stock_fhps_em"]
    assert fhps_periods == [
        "20250331",
        "20250630",
        "20250930",
        "20251231",
        "20260331",
        "20260630",
    ]
    assert all(p <= "20260630" for p in fhps_periods)

    # Even if caller passes end > today_fn() (2026-07-06), future report periods are NOT queried
    prev_call_count = len(client.calls)
    source.fetch_dividends(date(2026, 6, 1), date(2026, 12, 31))
    later_periods = [
        kw["date"] for name, kw in client.calls[prev_call_count:] if name == "stock_fhps_em"
    ]
    assert all(p <= "20260706" for p in later_periods)
    assert "20260930" not in later_periods
    assert "20261231" not in later_periods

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
    assert d_600000["cash_div_per_share"] == pytest.approx(0.5)
    assert d_600000["bonus_ratio"] == pytest.approx(0.0)
    assert d_600000["source"] == "akshare"
    d_000001 = div_df.loc[div_df["instrument_id"] == "XSHE:000001"].iloc[0]
    assert d_000001["cash_div_per_share"] == pytest.approx(0.2)
    assert d_000001["bonus_ratio"] == pytest.approx(0.5)

    # 4. Trade calendar
    cal_df = source.fetch_trade_cal(date(2026, 7, 2), date(2026, 7, 8))
    assert list(cal_df.columns) == ["exchange", "trade_date", "is_open"]
    assert cal_df["trade_date"].tolist() == [date(2026, 7, day) for day in range(3, 8)]
    assert list(cal_df["is_open"]) == [True, False, False, True, True]

    # 5. Index daily
    idx_df = source.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))
    idx_call = [kw for name, kw in client.calls if name == "index_zh_daily_sina"][-1]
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
    assert idx_df["trade_date"].tolist() == [date(2026, 7, 6), date(2026, 7, 7)]
    assert idx_df["open"].tolist() == [3800.0, 3845.0]
    assert source.fetch_index_daily("XSHG:000300", date(2026, 7, 7), date(2026, 7, 7))[
        "close"
    ].tolist() == [3855.0]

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


def test_akshare_empty_trade_cal_and_incomplete_ohlc_and_nan_fallback() -> None:
    from qw.data.sources.akshare import AKShareSource

    # HV-2 / C5: empty upstream trade_cal returns empty DF (never fabricates is_open=False)
    empty_cal_client = FakeAKShareClient(empty_trade_cal=True)
    empty_cal_src = AKShareSource(
        client=empty_cal_client,
        retry_times=0,
        today_fn=lambda: date(2026, 7, 7),
        probe_sample_date=date(2026, 7, 7),
    )
    cal = empty_cal_src.fetch_trade_cal(date(2026, 7, 3), date(2026, 7, 7))
    assert cal.empty
    assert list(cal.columns) == ["exchange", "trade_date", "is_open"]
    # And probe marks empty trade_cal as unavailable (not verified)
    probe_res = empty_cal_src.probe()
    assert probe_res["trade_cal"].status == "unavailable"

    # JC-3 & JC-2: incomplete OHLC in spot keeps row with NaN O/H/L in snapshot,
    # drops incomplete OHLC row in fetch_daily_by_date, and handles NaN primary alias columns
    class PartialSpotAndNanClient:
        def stock_zh_a_spot_em(self) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {
                        "代码": "600000",
                        "最新价": 10.2,
                        "今开": 10.0,
                        "最高": 10.5,
                        "最低": 9.8,
                        "昨收": 9.9,
                        "成交量": 100.0,
                        "成交额": 102000.0,
                    },
                    {
                        "代码": "000001",
                        "最新价": 12.3,
                        "今开": None,
                        "最高": None,
                        "最低": None,
                        "昨收": 12.1,
                        "成交量": 50.0,
                        "成交额": 61500.0,
                    },
                ]
            )

        def stock_zh_a_hist_em(
            self, *, symbol: str, period: str, start_date: str, end_date: str, adjust: str
        ) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {
                        "日期": float("nan"),
                        "date": "2026-07-06",
                        "开盘": float("nan"),
                        "open": 10.0,
                        "最高": 10.5,
                        "最低": 9.8,
                        "收盘": 10.2,
                        "成交量": float("nan"),
                        "volume": 200.0,
                        "成交额": float("nan"),
                        "amount": 204000.0,
                    }
                ]
            )

    partial_src = AKShareSource(
        client=PartialSpotAndNanClient(),
        today_fn=lambda: date(2026, 7, 6),
    )
    spot = partial_src.fetch_market_spot_snapshot()
    assert len(spot) == 2
    row_000001 = spot.loc[spot["instrument_id"] == "XSHE:000001"].iloc[0]
    assert row_000001["close"] == pytest.approx(12.3)
    assert pd.isna(row_000001["open"])
    assert pd.isna(row_000001["high"])
    assert pd.isna(row_000001["low"])

    daily_today = partial_src.fetch_daily_by_date(date(2026, 7, 6))
    assert list(daily_today["instrument_id"]) == ["XSHG:600000"]

    hist = partial_src.fetch_daily_by_symbol("XSHG:600000", date(2026, 7, 6), date(2026, 7, 6))
    assert len(hist) == 1
    assert hist.iloc[0]["open"] == pytest.approx(10.0)
    assert hist.iloc[0]["volume_shares"] == 20_000
    assert hist.iloc[0]["turnover_cny"] == pytest.approx(204_000.0)


@pytest.mark.parametrize(
    ("calendar", "index"),
    [
        (pd.DataFrame({"trade_date": [date(2025, 1, 1)]}), pd.DataFrame()),
        (pd.DataFrame({"trade_date": [date(2026, 7, 7), None]}), TimeoutError()),
    ],
)
def test_akshare_probe_needs_covered_samples_and_never_uses_em_index(
    calendar: pd.DataFrame, index: pd.DataFrame | TimeoutError
) -> None:
    from qw.data.sources.akshare import AKShareSource

    class Client(FakeAKShareClient):
        def calendar_trade_date_hist_sina(self) -> pd.DataFrame:
            return calendar

        def stock_zh_a_hist_em(
            self, *, symbol: str, period: str, start_date: str, end_date: str, adjust: str
        ) -> pd.DataFrame:
            self.calls.append(("stock", {}))
            return pd.DataFrame()

        def index_zh_daily_sina(self, *, symbol: str) -> pd.DataFrame:
            self.calls.append(("sina", {"symbol": symbol}))
            if isinstance(index, TimeoutError):
                raise index
            return index

        def index_zh_daily_em(self, *, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
            pytest.fail("A probe must not call Eastmoney index daily")

    client = Client()
    src = AKShareSource(client=client, probe_sample_date=date(2026, 7, 7))
    result = src.probe()
    assert [result[ds].status for ds in ("trade_cal", "daily", "index_daily")] == [
        "unavailable",
        "unavailable",
        "unavailable",
    ]
    assert [name for name, _ in client.calls if name in {"stock", "sina"}] == ["stock", "sina"]


@pytest.mark.parametrize(
    "raw",
    [
        None,
        pd.DataFrame({"unexpected": []}),
        pd.DataFrame(_load_fixture("akshare_stock_hist.json")).assign(日期="2026-07-06-invalid"),
    ],
    ids=["not-a-table", "invalid-empty-schema", "invalid-date"],
)
def test_akshare_stock_rejects_malformed_kline_samples(raw: Any) -> None:
    from qw.data.sources.akshare import AKShareSource

    class Client:
        def stock_zh_a_hist_em(
            self, *, symbol: str, period: str, start_date: str, end_date: str, adjust: str
        ) -> pd.DataFrame:
            return raw

    with pytest.raises(errors.QuantError, match="invalid akshare stock_zh_a_hist_em"):
        AKShareSource(client=Client()).fetch_daily_by_symbol(
            "XSHG:600000", date(2026, 7, 6), date(2026, 7, 6)
        )


@pytest.mark.parametrize(
    ("case", "error"),
    [
        ("empty", None),
        ("gap", None),
        ("columns", errors.QuantError),
        ("date", errors.QuantError),
        ("prices", errors.QuantError),
        ("conflict", errors.QuantError),
        ("runtime", RuntimeError),
        ("unmapped", errors.QuantError),
        ("bad-id", ValueError),
    ],
)
def test_akshare_index_only_falls_back_on_confirmed_endpoint_failure(
    case: str, error: type[Exception] | None
) -> None:
    from qw.data.sources.akshare import AKShareSource

    class Client(FakeAKShareClient):
        def index_zh_daily_sina(self, *, symbol: str) -> pd.DataFrame:
            raw = super().index_zh_daily_sina(symbol=symbol)
            if case == "empty":
                return pd.DataFrame()
            if case == "gap":
                return raw.iloc[:1]
            if case == "columns":
                return raw.drop(columns=["date"])
            if case == "date":
                return raw.assign(date="bad date")
            if case == "prices":
                return raw.assign(high=0)
            if case == "conflict":
                return pd.concat([raw, raw.assign(high=9999)])
            if case == "unmapped":
                raise TimeoutError("Sina unavailable")
            raise RuntimeError("unclassified SDK failure")

        def index_zh_daily_em(self, *, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
            pytest.fail(f"{case} must not use Eastmoney")

    client = Client()
    src = AKShareSource(client=client)
    index = {"bad-id": "not-an-index", "unmapped": "XSHE:399001"}.get(case, "XSHG:000300")
    start, end = date(2026, 7, 6), date(2026, 7, 7)
    if error is not None:
        with pytest.raises(error):
            src.fetch_index_daily(index, start, end)
    else:
        assert src.fetch_index_daily(index, start, end)["trade_date"].tolist() == (
            [end] if case == "gap" else []
        )
    assert [name for name, _ in client.calls] == (
        [] if case == "bad-id" else ["index_zh_daily_sina"]
    )


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (
            {
                "klines": [
                    "2026-07-08,3800,3840,3850,3790,200,60000,0",
                    "2026-07-07,3840,3850,3900,3800,100,31000,0",
                    "2026-07-06,3800,3840,3850,3790,200,60000,0",
                ]
            },
            [3840.0, 3850.0],
        ),
        ({"klines": []}, []),
        ({"wrong": []}, None),
        (None, None),
    ],
    ids=["sorted-and-cropped", "no-bars", "malformed", "ambiguous-null-data"],
)
def test_akshare_index_fallback_uses_locked_sdk_with_strict_http_fake(
    monkeypatch: pytest.MonkeyPatch, data: Any, expected: list[float] | None
) -> None:
    pytest.importorskip("akshare")
    transport = pytest.importorskip("curl_cffi.requests")
    from qw.data.sources.akshare import AKShareSource

    calls: list[tuple[str, dict[str, Any]]] = []

    def get(
        _session: Any,
        url: str,
        *,
        params: dict[str, Any],
        timeout: float,
        allow_redirects: bool,
        http_version: Any,
        content_callback: Any,
    ) -> Any:
        calls.append((url, params))
        response = transport.Response()
        if len(calls) == 1:
            assert url == "https://finance.sina.com.cn/realstock/company/sh000300/hisdata/klc_kl.js"
            response.status_code = 429
        else:
            assert len(calls) == 2
            assert url == "https://push2his.eastmoney.com/api/qt/stock/kline/get"
            response.status_code = 200
            content_callback(json.dumps({"data": data}).encode())
        return response

    monkeypatch.setattr(transport.Session, "get", get)
    src = AKShareSource(sleep_fn=lambda _: pytest.fail("K-lines must not back off and retry"))
    if expected is None:
        with pytest.raises(errors.QuantError, match="invalid akshare index_zh_daily_em"):
            src.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))
    else:
        result = src.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))
        assert result["close"].tolist() == expected

    assert len(calls) == 2
    _, params = calls[-1]
    assert {key: params[key] for key in ("secid", "klt", "fqt", "beg", "end")} == {
        "secid": "1.000300",
        "klt": "101",
        "fqt": "0",
        "beg": "20260706",
        "end": "20260707",
    }


@pytest.mark.parametrize(
    ("status", "data", "error"),
    [
        (200, None, None),
        (200, {"klines": ""}, errors.CFG_INVALID),
        (429, None, errors.SOURCE_RATE_LIMITED),
    ],
    ids=["sdk-empty", "malformed", "rate-limited"],
)
def test_akshare_stock_distinguishes_empty_k_lines_from_bad_em_responses(
    monkeypatch: pytest.MonkeyPatch, status: int, data: Any, error: str | None
) -> None:
    pytest.importorskip("akshare")
    transport = pytest.importorskip("curl_cffi.requests")
    from qw.data.sources.akshare import AKShareSource

    calls = 0

    def get(
        _session: Any,
        url: str,
        *,
        params: dict[str, Any],
        timeout: float,
        allow_redirects: bool,
        http_version: Any,
        content_callback: Any,
    ) -> Any:
        nonlocal calls
        calls += 1
        assert url == "https://push2his.eastmoney.com/api/qt/stock/kline/get"
        assert params["secid"] == "1.600000"
        response = transport.Response()
        response.status_code = status
        content_callback(json.dumps({"rc": 0, "data": data}).encode())
        return response

    monkeypatch.setattr(transport.Session, "get", get)
    src = AKShareSource(sleep_fn=lambda _: pytest.fail("K-lines must not back off and retry"))
    sample = date(2026, 7, 6)
    if error is None:
        assert src.fetch_daily_by_symbol("XSHG:600000", sample, sample).empty
    else:
        with pytest.raises(errors.QuantError) as failure:
            src.fetch_daily_by_symbol("XSHG:600000", sample, sample)
        assert failure.value.code == error
        if status == 429:
            with pytest.raises(errors.QuantError, match="push2 halted"):
                src.fetch_daily_by_symbol("XSHG:600000", sample, sample)
    assert calls == 1


@pytest.mark.parametrize(
    ("entrypoint", "hosts"),
    [
        ("index", [b"finance.sina.com.cn", b"push2his.eastmoney.com"]),
        ("stock", [b"push2his.eastmoney.com"]),
    ],
)
def test_akshare_kline_disconnect_stops_after_one_bounded_em_get(
    monkeypatch: pytest.MonkeyPatch, entrypoint: str, hosts: list[bytes]
) -> None:
    pytest.importorskip("akshare")
    curl = pytest.importorskip("curl_cffi")
    transport = pytest.importorskip("curl_cffi.requests")
    from qw.data.sources.akshare import AKShareSource

    calls: list[bytes] = []

    def get(session: Any, url: str, **options: Any) -> Any:
        assert options["timeout"] == 10.0
        assert options["allow_redirects"] is False
        assert callable(options["content_callback"])
        assert session.trust_env is False
        assert options["http_version"] == curl.CurlHttpVersion.V1_1
        calls.append(url.encode())
        if url.startswith("https://finance.sina.com.cn/"):
            raise curl.CurlError("timed out", curl.CurlECode.OPERATION_TIMEDOUT)
        if entrypoint == "stock":
            exc = curl.CurlError("receive failed", curl.CurlECode.RECV_ERROR)
            exc.response = SimpleNamespace(infos={curl.CurlInfo.OS_ERRNO: ECONNRESET})
            raise exc
        raise curl.CurlError("server disconnected without response", curl.CurlECode.GOT_NOTHING)

    monkeypatch.setattr(transport.Session, "get", get)
    sample = date(2026, 7, 6)
    src = AKShareSource(sleep_fn=lambda _: pytest.fail("K-lines must not back off and retry"))
    with pytest.raises(errors.QuantError, match="upstream disconnect") as failure:
        if entrypoint == "index":
            src.fetch_index_daily("XSHG:000300", sample, sample)
        else:
            src.fetch_daily_by_date(sample, symbols=["XSHG:600000", "XSHE:000001"])
    assert failure.value.code == errors.SOURCE_RATE_LIMITED
    with pytest.raises(errors.QuantError, match="push2 halted"):
        src.fetch_daily_by_symbol("XSHE:000001", sample, sample)
    assert [url.split(b"/")[2] for url in calls] == hosts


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


@pytest.mark.parametrize("unknown_code", [False, True])
def test_stock_basic_probe_and_sync_keep_ldp_or_reject_the_whole_batch(
    tmp_path: Path, unknown_code: bool
) -> None:
    from qw.__main__ import main
    from qw.data.sources.tushare import TushareSource
    from qw.data.store import DataStore

    batches = {
        "L": [("302132.SZ", "CNY", "创业板"), ("920001.BJ", "CNY", "北交所")],
        "D": [("300114.SZ", "CNY", "创业板"), ("900901.SH", "USD", "")],
        "P": [("004000.SZ", "CNY", "主板"), ("689009.SH", "CNY", "CDR")],
    }
    if unknown_code:
        batches["P"].append(("309800.SZ", "CNY", "创业板"))

    class StockClient(FakeTushareClient):
        def stock_basic(self, *, list_status: str, fields: str) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {
                        "ts_code": code,
                        "symbol": code.split(".")[0],
                        "curr_type": currency,
                        "market": market,
                        "list_status": list_status,
                        "list_date": "20230101",
                    }
                    for code, currency, market in batches[list_status]
                ]
            )

    source = TushareSource(client=StockClient(), probe_sample_date=date(2026, 7, 7))

    def factory(*_: Any) -> dict[str, DataSource]:
        return {"tushare": source}

    capabilities = tmp_path / "capabilities.yaml"
    runs = tmp_path / "runs"
    data = tmp_path / "data"
    assert (
        main(
            ["data", "probe", "--output", str(capabilities), "--runs-dir", str(runs)],
            source_factory=factory,
        )
        == 0
    )
    stock = load_capabilities_manifest(capabilities).providers["tushare"].datasets["stock_basic"]
    rc = main(
        [
            "data",
            "sync",
            "--datasets",
            "stock_basic",
            "--start",
            "2026-07-06",
            "--end",
            "2026-07-07",
            "--data-dir",
            str(data),
            "--runs-dir",
            str(runs),
        ],
        source_factory=factory,
    )
    store = DataStore(data)
    if unknown_code:
        assert stock.status == "unavailable" and "unapproved stock code" in stock.note
        assert rc == 1
        assert not store.canonical_path("stock_basic").exists()
        assert not (data / "raw/tushare/stock_basic").exists()
        sync_meta = next(
            log
            for path in runs.glob("*/run_meta.json")
            if (log := json.loads(path.read_text(encoding="utf-8")))["command"] == "qw data sync"
        )
        assert sync_meta["status"] == "failed" and sync_meta["error_code"] == errors.CFG_INVALID
    else:
        assert stock.status == "verified" and "rows=5, filtered_b_shares=1" in stock.note
        assert rc == 0
        frame = store.read_canonical("stock_basic")
        observed = list(
            frame[["instrument_id", "board", "list_status"]].itertuples(index=False, name=None)
        )
        assert set(observed) == {
            ("XSHE:302132", "chinext", "L"),
            ("XBSE:920001", "bse", "L"),
            ("XSHE:300114", "chinext", "D"),
            ("XSHE:004000", "main", "P"),
            ("XSHG:689009", "star", "P"),
        }
        assert len(observed) == 5


def _write_stock_identity_scope(root: Path) -> None:
    from qw._phase1_identity import SCOPE_FILE, scope_intent

    (root / SCOPE_FILE).write_text(
        json.dumps(scope_intent(date(2026, 12, 16), date(2026, 12, 30))), encoding="utf-8"
    )


def _identity_stock_row(code: str, status: str, **fields: Any) -> dict[str, Any]:
    return {
        "ts_code": code,
        "symbol": code.split(".")[0],
        "name": None,
        "market": None,
        "exchange": "SSE",
        "curr_type": "CNY",
        "list_status": status,
        "list_date": "20061026",
        "delist_date": None,
        **fields,
    }


class IdentityStockClient(FakeTushareClient):
    def __init__(self) -> None:
        super().__init__()
        self.old = _identity_stock_row(
            "T600018.SH", "D", name="上港集箱", list_date="20000719", delist_date="20061020"
        )
        self.current = _identity_stock_row("600018.SH", "L", name="上港集团")
        self.rows = {
            "L": [self.current, _identity_stock_row("900901.SH", "L", curr_type="USD")],
            "D": [self.old, _identity_stock_row("300114.SZ", "D")],
            "P": [_identity_stock_row("302132.SZ", "P")],
        }

    def stock_basic(self, *, list_status: str, fields: str) -> pd.DataFrame:
        return pd.DataFrame(self.rows[list_status])

    def trade_cal(self, **kwargs: Any) -> pd.DataFrame:
        days = pd.date_range(kwargs["start_date"], kwargs["end_date"])
        return pd.DataFrame(
            {
                "exchange": "SSE",
                "cal_date": days.strftime("%Y%m%d"),
                "is_open": days.day_of_week < 5,
            }
        )


def test_modern_identity_filters_by_endpoint_axis_and_preserves_audit(tmp_path: Path) -> None:
    from qw._phase1_identity import SCOPE_FILE, scope_intent
    from qw.data._stock_identity import modern_source_rows

    start, target = date(2026, 12, 16), date(2026, 12, 30)
    (tmp_path / SCOPE_FILE).write_text(
        json.dumps(scope_intent(start, target, warmup_start=date(2026, 9, 14))),
        encoding="utf-8",
    )
    bars = pd.DataFrame(
        [
            {"ts_code": "600018.SH", "trade_date": "20060925", "close": 16.37},
            {"ts_code": "600018.SH", "trade_date": "20061026", "close": 3.79},
        ]
    )
    assert modern_source_rows(tmp_path, "daily", bars)["close"].tolist() == [3.79]

    factors = pd.DataFrame(
        [{"ts_code": "600018.SH", "end_date": "20060930", "ann_date": "20061030"}]
    )
    assert modern_source_rows(tmp_path, "income", factors).empty

    memberships = pd.DataFrame(
        [
            {"ts_code": "600018.SH", "name": "上港集团", "in_date": "20000719", "out_date": None},
            {
                "ts_code": "600018.SH",
                "name": "上港集箱",
                "in_date": "20000719",
                "out_date": "20061025",
            },
            {
                "ts_code": "T00018.SH",
                "name": "上港集箱(退市)",
                "in_date": "20000719",
                "out_date": None,
            },
        ]
    )
    result = modern_source_rows(tmp_path, "index_member_all", memberships)
    assert result[["ts_code", "in_date"]].values.tolist() == [["600018.SH", "20061026"]]
    with pytest.raises(errors.QuantError, match="unapproved"):
        modern_source_rows(tmp_path, "daily", pd.DataFrame([{"ts_code": "T00018.SH"}]))
    reports = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in (tmp_path / "stock_identity_audit" / "rows").glob("*.json")
    ]
    by_endpoint = {r["endpoint"]: r["events"] for r in reports}
    assert by_endpoint["daily"][0]["raw_row"] == bars.iloc[0].to_dict()
    assert by_endpoint["income"][0]["raw_row"]["ann_date"] == "20061030"
    assert {e["disposition"] for e in by_endpoint["index_member_all"]} == {
        "clipped",
        "excluded",
        "quarantined",
    }


def _write_modern_scope(root: Path) -> None:
    from qw._phase1_identity import SCOPE_FILE, scope_intent

    marker = scope_intent(date(2026, 12, 16), date(2026, 12, 30), warmup_start=date(2026, 9, 11))
    (root / SCOPE_FILE).write_text(json.dumps(marker), encoding="utf-8")


def test_namechange_exact_exclusion_uses_real_announcement_and_raw_page_size(
    tmp_path: Path,
) -> None:
    from qw.data.sources.tushare import TushareSource

    _write_modern_scope(tmp_path)
    observed = {
        "ts_code": "X19363.SH",
        "name": "万联证券",
        "ann_date": "20190820",
        "start_date": "20190821",
        "end_date": None,
    }

    class Client:
        def __init__(self) -> None:
            self.offsets: list[int] = []
            self.fields: list[str] = []

        def namechange(self, *, limit: int, offset: int, fields: str) -> pd.DataFrame:
            self.offsets.append(offset)
            self.fields.append(fields)
            return pd.DataFrame(
                [
                    observed,
                    {**observed, "ts_code": "600000.SH", "name": "浦发银行"},
                    {**observed, "ts_code": "302132.SZ", "name": "中航成飞"},
                ][offset : offset + limit]
            )

    with pytest.raises(errors.QuantError, match="unapproved stock code"):
        TushareSource(client=Client(), namechange_page_size=2).fetch_namechange()

    client = Client()
    result = TushareSource(
        client=client, namechange_page_size=2, stock_identity_root=tmp_path
    ).fetch_namechange()
    assert client.offsets == [0, 2]
    assert all("ann_date" in fields.split(",") for fields in client.fields)
    assert set(result["instrument_id"]) == {"XSHG:600000", "XSHE:302132"}
    (path,) = (tmp_path / "stock_identity_audit" / "rows").glob("*.json")
    audit = json.loads(path.read_text(encoding="utf-8"))
    assert audit["endpoint"] == "namechange" and audit["page_offset"] == 0
    assert audit["events"][0]["raw_row"] == observed


def test_modern_namechange_blocker_links_bounded_sanitized_evidence_without_partial_writes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from qw.__main__ import main
    from qw.data.sources.tushare import TushareSource

    data = tmp_path / "data"
    data.mkdir()
    _write_modern_scope(data)
    token = "synthetic-token-must-not-leak"
    bad_codes: list[str | None] = [
        "X19364.SH",
        None,
        "control\ncode",
        token,
        "A" * 100,
        *(f"X{i:05}.SH" for i in range(20)),
    ]

    class Client(IdentityStockClient):
        def namechange(self, *, limit: int, offset: int, fields: str) -> pd.DataFrame:
            codes = ["600000.SH", *bad_codes]
            return pd.DataFrame(
                [
                    {"ts_code": code, "name": "样本", "start_date": "20190821"}
                    for code in codes[offset : offset + limit]
                ]
            )

    src = TushareSource(client=Client(), token=token, stock_identity_root=data)
    runs = tmp_path / "runs"
    rc = main(
        [
            "data",
            "sync",
            "--start",
            "2026-09-11",
            "--end",
            "2026-12-29",
            "--index-ids",
            "XSHG:000300",
            "--data-dir",
            str(data),
            "--runs-dir",
            str(runs),
        ],
        source_factory=lambda *_: {"tushare": src},
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert "[CFG_INVALID]" in err and "X19364.SH" in err
    (meta_path,) = runs.glob("*/run_meta.json")
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    evidence_path = next(Path(uri) for uri in meta["artifacts"] if "/rejections/" in uri)
    assert str(evidence_path) in err
    text = evidence_path.read_text(encoding="utf-8")
    evidence = json.loads(text)
    assert evidence["page_offset"] == 0 and evidence["total_rejected"] == len(bad_codes)
    assert evidence["truncated"] and len(evidence["samples"]) < len(bad_codes)
    assert any(sample["raw_code"] == "X19364.SH" for sample in evidence["samples"])
    assert token not in err + text and "control\\ncode" not in text and "A" * 100 not in text
    assert not (data / "canonical/namechange.parquet").exists()
    assert not (data / "raw/tushare/namechange").exists()
    from qw.data.store import DataStore

    checkpoint = DataStore(data).get_checkpoint("namechange", "2026-09-11_2026-12-29")
    assert checkpoint is not None and str(evidence_path) in (checkpoint.note or "")


def test_namechange_exception_requires_announcement_and_cannot_escape_endpoint(
    tmp_path: Path,
) -> None:
    from qw.data._stock_identity import modern_source_rows

    _write_modern_scope(tmp_path)
    sample = pd.DataFrame([{"ts_code": "X19363.SH", "name": "万联证券", "start_date": "20190821"}])
    with pytest.raises(errors.QuantError, match="missing X19363.SH namechange announcement") as exc:
        modern_source_rows(tmp_path, "namechange", sample)
    assert exc.value.code == errors.DATA_QUALITY_BLOCKER
    with pytest.raises(errors.QuantError, match="unapproved stock code") as off_endpoint:
        modern_source_rows(tmp_path, "daily", sample)
    assert off_endpoint.value.code == errors.CFG_INVALID
    (tmp_path / "stock_identity_audit" / "rows").touch()
    with pytest.raises(errors.QuantError, match="cannot persist required") as no_archive:
        modern_source_rows(tmp_path, "namechange", sample.assign(ann_date="20190821"))
    assert no_archive.value.code == errors.DATA_QUALITY_BLOCKER


@pytest.mark.parametrize("scoped", [False, True])
def test_tushare_limit_and_dividend_filter_only_confirmed_b_shares(
    tmp_path: Path, scoped: bool
) -> None:
    from qw.data.sources.tushare import TushareSource

    if scoped:
        _write_modern_scope(tmp_path)
    codes = ["900901.SH", "200581.SZ", "201872.SZ", "201873.SZ", "900901.SZ", "600000.SH"]

    class Client(FakeTushareClient):
        def stk_limit(self, **kwargs: Any) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {"ts_code": c, "trade_date": "20261229", "up_limit": 11.0, "down_limit": 9.0}
                    for c in codes
                ]
            )

        def dividend(self, **kwargs: Any) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {
                        "ts_code": c,
                        "div_proc": "实施",
                        "ex_date": "20261229",
                        "end_date": "20260930",
                    }
                    for c in codes
                ]
            )

    source = TushareSource(client=Client(), stock_identity_root=tmp_path)
    day = date(2026, 12, 29)
    for read in (source.fetch_stk_limit_by_date, lambda td: source.fetch_dividends(td, td)):
        with pytest.raises(errors.QuantError, match="unapproved stock code") as blocked:
            read(day)
        evidence = json.loads(Path(blocked.value.details["report_uri"]).read_text())
        assert {x["raw_code"] for x in evidence["samples"]} == {"201873.SZ", "900901.SZ"}
    code = codes.pop(3)
    assert code == "201873.SZ"
    codes.remove("900901.SZ")
    for frame in (source.fetch_stk_limit_by_date(day), source.fetch_dividends(day, day)):
        assert set(frame["instrument_id"]) == {"XSHG:600000"}
    assert set(
        source.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))["index_id"]
    ) == {"XSHG:000300"}
    if scoped:
        reports = [
            json.loads(p.read_text(encoding="utf-8"))
            for p in (tmp_path / "stock_identity_audit" / "rows").glob("*.json")
        ]
        assert {r["endpoint"] for r in reports} == {"stk_limit", "dividend"}
        for report in reports:
            assert {event["raw_row"]["ts_code"] for event in report["events"]} == set(codes[:3])
            assert {event["disposition"] for event in report["events"]} == {"excluded_b_share"}


def test_modern_mode_keeps_current_l_and_archives_old_d_instead_of_merging(tmp_path: Path) -> None:
    from qw._phase1_identity import SCOPE_FILE, scope_intent
    from qw.data.sources.tushare import TushareSource

    marker = scope_intent(date(2026, 12, 16), date(2026, 12, 30), warmup_start=date(2026, 9, 14))
    (tmp_path / SCOPE_FILE).write_text(json.dumps(marker), encoding="utf-8")
    client = IdentityStockClient()
    result = TushareSource(client=client, stock_identity_root=tmp_path).fetch_stock_basic()
    current = result.loc[result["instrument_id"].eq("XSHG:600018")]
    assert current[["list_status", "list_date"]].to_dict("records") == [
        {"list_status": "L", "list_date": date(2006, 10, 26)}
    ]
    assert not result["instrument_id"].str.contains("T600018").any()
    (path,) = (tmp_path / "stock_identity_audit").glob("*.json")
    audit = json.loads(path.read_text(encoding="utf-8"))
    assert audit["status"] == "ready" and audit["quarantine"][0]["raw_row"] == client.old


@pytest.mark.parametrize("out", ["not-a-date", "20261229"])
def test_modern_industry_rejects_malformed_or_conflicting_exit_after_clipping(
    tmp_path: Path,
    out: str,
) -> None:
    from qw.data.sources.tushare import TushareSource

    _write_modern_scope(tmp_path)

    def industry(*, is_new: str, **_kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "ts_code": "600018.SH",
                    "name": "上港集团",
                    "l1_name": "交通运输",
                    "in_date": "20000719" if is_new == "N" else "20061026",
                    "out_date": None if is_new == "N" else out,
                }
            ]
        )

    src = TushareSource(
        client=SimpleNamespace(index_member_all=industry),
        stock_identity_root=tmp_path,
    )
    with pytest.raises(errors.QuantError, match="industry out_date"):
        src.fetch_industry_map()


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        ("short", "snapshot_truncated"),
        ("drift", "snapshot_truncated"),
        ("repeat", "invalid_snapshot"),
        ("bad_schema", "invalid_snapshot"),
        ("redirect", "invalid_snapshot"),
        ("429", "stopped"),
        ("disconnect", "stopped"),
        ("market", "ok"),
        ("mismatch", "spot_mismatch"),
    ],
)
def test_locked_sdk_snapshot_raw_page_contract(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    reason: str,
) -> None:
    import akshare

    from qw.core.errors import QuantError
    from qw.data.quality import run_layer2
    from qw.data.sources.akshare import AKShareSource
    from qw.data.store import DataStore

    assert akshare.__version__ == "1.20.98"
    spot = akshare.stock_zh_a_spot_em
    sdk_fetch = spot.__globals__["fetch_paginated_data"]
    http = sdk_fetch.__globals__["http"]
    calls: list[int] = []
    today = date(2026, 12, 30)

    def row(code: str, market: int = 1) -> dict[str, Any]:
        keys = [*range(1, 19), *range(20, 26), 62, 115, 128, 136, 152, 1000, 1001]
        result = {f"f{k}": 0 for k in keys}
        result.update(
            f12=code,
            f13=market,
            f14="fixture",
            f2=11.0 if failure == "mismatch" else 10.0,
            f5=10,
            f6=10_000.0,
            f15=10.1,
            f16=9.9,
            f17=10.0,
            f18=10.0,
        )
        return result

    def http_page(_method: str, _url: str, *, params: dict[str, Any], **kwargs: Any) -> Any:
        page = int(params["pn"])
        calls.append(page)
        assert params["fid"] == "f12" and params["po"] == "0"
        assert kwargs["max_retries"] == 1
        if page == 1:
            return SimpleNamespace(
                status_code=200,
                json=lambda: {"data": {"total": 4, "diff": [row("600000"), row("600001")]}},
            )
        if failure == "disconnect":
            raise RemoteDisconnected("fixture")
        status = {"redirect": 302, "429": 429}.get(failure, 200)
        second = [row("600002"), row("600003")]
        if failure == "short":
            second.pop()
        if failure == "repeat":
            second = [row("600001"), row("600003")]
        if failure == "market":
            second = [row("600001", 0), row("600003")]
        payload = (
            {}
            if failure == "bad_schema"
            else {"data": {"total": 5 if failure == "drift" else 4, "diff": second}}
        )
        return SimpleNamespace(status_code=status, json=lambda: payload)

    monkeypatch.setattr(http, "request_with_retry", http_page)
    adapter = AKShareSource(client=akshare, today_fn=lambda: today, push2_run_root=tmp_path)
    store = DataStore(tmp_path / "store")
    store.write_canonical(
        "daily",
        pd.DataFrame(
            [
                {
                    "trade_date": today,
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.1,
                    "low": 9.9,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10_000.0,
                    "source": "fixture",
                }
            ]
        ),
    )
    if reason in {"invalid_snapshot", "spot_mismatch"}:
        with pytest.raises(QuantError) as raised:
            run_layer2(store, today, sources={"akshare": adapter}, raise_on_mismatch=True)
        code = (
            errors.DATA_QUALITY_BLOCKER
            if reason == "invalid_snapshot"
            else errors.DATA_SPOT_MISMATCH
        )
        assert raised.value.code == code
    else:
        report = run_layer2(store, today, sources={"akshare": adapter})
        if reason == "ok":
            assert report.status == "pass" and report.verified
        else:
            assert report.status == "warning" and report.verified is False
            if reason == "snapshot_truncated":
                assert [c.check_id for c in report.checks] == ["snapshot_truncated"]
    assert calls == [1, 2]
    assert spot.__globals__["fetch_paginated_data"] is sdk_fetch
    if reason == "stopped":
        restarted = AKShareSource(client=akshare, push2_run_root=tmp_path)
        with pytest.raises(QuantError, match="halted"):
            restarted.fetch_market_spot_snapshot()
        assert calls == [1, 2]
        independent = AKShareSource(client=akshare, push2_run_root=tmp_path / "second-run")
        with pytest.raises(QuantError, match="halted"):
            independent.fetch_market_spot_snapshot()
        assert calls == [1, 2, 1, 2]
    if reason in {"snapshot_truncated", "invalid_snapshot"}:
        from qw.core.config import DatasetRouteConfig, SourcesConfig
        from qw.data.sync import DataSyncer

        class DeniedDaily:
            name = "tushare"

            def fetch_daily_by_date(self, _day: date) -> pd.DataFrame:
                raise QuantError(errors.SOURCE_AUTH_FAILED, "fixture primary denial")

        calls.clear()
        backup_store = DataStore(tmp_path / "backup")
        backup_store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [
                    {
                        "trade_date": today,
                        "exchange": "XSHG",
                        "is_open": True,
                    }
                ]
            ),
        )
        config = SourcesConfig(
            datasets={"daily": DatasetRouteConfig(primary="tushare", fallback=["akshare"])}
        )
        with pytest.raises(QuantError) as backup_error:
            DataSyncer(
                backup_store,
                {"tushare": DeniedDaily(), "akshare": adapter},
                config,
            ).sync(today, today, datasets=["daily"])
        assert backup_error.value.code == errors.DATA_QUALITY_BLOCKER
        assert backup_store.read_canonical("daily").empty
        checkpoint = backup_store.get_checkpoint("daily", today.isoformat())
        assert checkpoint is not None and checkpoint.status == "failed"
        assert calls == [1, 2]


@pytest.mark.parametrize("bad_code", ["309800.SZ", "900901.SZ", "990018.SH"])
def test_tushare_stock_ranges_reject_market_batch_with_bounded_evidence(
    tmp_path: Path,
    bad_code: str,
) -> None:
    from qw.core.errors import QuantError
    from qw.data.sources.tushare import TushareSource

    def stk_limit(**_kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {"ts_code": code, "trade_date": "20261229", "up_limit": 11.0, "down_limit": 9.0}
                for code in ("600000.SH", "900901.SH", bad_code)
            ]
        )

    src = TushareSource(client=SimpleNamespace(stk_limit=stk_limit), stock_identity_root=tmp_path)
    with pytest.raises(QuantError) as raised:
        src.fetch_stk_limit_by_date(date(2026, 12, 29))
    assert raised.value.code == errors.CFG_INVALID
    evidence = json.loads(Path(raised.value.details["report_uri"]).read_text())
    assert evidence["total_rejected"] == 1
    assert evidence["samples"][0]["raw_code"] == bad_code


def test_akshare_sina_missing_known_open_session_never_uses_eastmoney(tmp_path: Path) -> None:
    from qw.core.errors import QuantError
    from qw.data.sources.akshare import AKShareSource
    from qw.data.store import DataStore

    first, missing, last = date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 8)
    store = DataStore(tmp_path)
    store.write_canonical(
        "trade_cal",
        pd.DataFrame(
            {
                "trade_date": [first, missing, last],
                "exchange": "XSHG",
                "is_open": True,
            }
        ),
    )

    def sina(**_kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "date": [first, last],
                "open": 20.0,
                "high": 21.0,
                "low": 19.0,
                "close": 20.0,
            }
        )

    def fallback(**_kwargs: Any) -> pd.DataFrame:
        pytest.fail("A structural calendar gap must not invoke Eastmoney")

    src = AKShareSource(
        stock_identity_root=tmp_path,
        client=SimpleNamespace(
            index_zh_daily_sina=sina,
            index_zh_daily_em=fallback,
        ),
    )
    with pytest.raises(QuantError, match="missing canonical open index sessions"):
        src.fetch_index_daily("XSHG:000300", first, last)


@pytest.mark.parametrize("rate_limited", [False, True])
def test_locked_sdk_industry_uses_validated_codes_without_cold_name_lookup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    rate_limited: bool,
) -> None:
    import akshare

    from qw.data.sources.akshare import AKShareSource

    sdk_fetch = akshare.stock_board_industry_name_em.__globals__["fetch_paginated_data"]
    http = sdk_fetch.__globals__["http"]
    calls = []

    def request(_method: str, _url: str, *, params: dict[str, Any], **kwargs: Any) -> Any:
        calls.append(params["fs"])
        assert kwargs["max_retries"] == 1
        if rate_limited:
            return SimpleNamespace(status_code=429)
        if len(calls) == 1:
            row = {f"f{n}": 1 for n in (2, 3, 4, 8, 12, 13, 14, 20, 104, 105, 128, 136, 140)}
            row.update(f12="BK1001", f13=90, f14="板块夹具")
        else:
            assert "b:BK1001" in params["fs"]
            keys = [*range(1, 19), *range(20, 26), 45, 62, 115, 128, 136, 152, 1000, 1001]
            row = {f"f{n}": 1 for n in keys}
            row.update(f12="600000", f13=1, f14="股票夹具")
        return SimpleNamespace(
            status_code=200,
            json=lambda: {"data": {"total": 1, "diff": [row]}},
        )

    monkeypatch.setattr(http, "request_with_retry", request)
    adapter = AKShareSource(client=akshare, push2_run_root=tmp_path)
    if rate_limited:
        with pytest.raises(errors.QuantError, match="halted"):
            adapter.fetch_industry_map()
        assert len(calls) == 1
    else:
        assert adapter.fetch_industry_map()["industry_l1"].tolist() == ["板块夹具"]
        assert len(calls) == 2


def test_akshare_curl_limits_body_after_stream_decoding(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("akshare")
    transport = pytest.importorskip("curl_cffi.requests")
    from qw.data.sources.akshare import AKShareSource

    calls = []

    def get(_session: Any, _url: str, **opts: Any) -> Any:
        calls.append(1)
        chunk = b"x" * (5 * 1024 * 1024)
        receive = opts["content_callback"]
        assert receive(chunk) == len(chunk)
        receive(chunk)
        pytest.fail("The decoded body limit must terminate the callback")

    monkeypatch.setattr(transport.Session, "get", get)
    with pytest.raises(errors.QuantError, match="response body exceeds size limit"):
        AKShareSource().fetch_daily_by_symbol("XSHG:600000", date(2026, 7, 6), date(2026, 7, 6))
    assert calls == [1]


def test_modern_eastmoney_stop_survives_a_new_adapter(tmp_path: Path) -> None:
    from http.client import RemoteDisconnected

    from qw._phase1_identity import SCOPE_FILE, scope_intent
    from qw.data.sources.akshare import AKShareSource

    marker = scope_intent(date(2026, 12, 16), date(2026, 12, 30), warmup_start=date(2026, 9, 14))
    (tmp_path / SCOPE_FILE).write_text(json.dumps(marker), encoding="utf-8")

    class Client:
        calls = 0

        def stock_zh_a_spot_em(self) -> pd.DataFrame:
            self.calls += 1
            raise RemoteDisconnected("server closed without response")

    client = Client()
    for _ in range(2):
        source = AKShareSource(client=client, stock_identity_root=tmp_path)
        with pytest.raises(errors.QuantError, match="push2 halted"):
            source.fetch_market_spot_snapshot()
    assert client.calls == 1
    assert (tmp_path / "eastmoney-push2-stop.json").is_file()


def test_scoped_stock_basic_preserves_exact_d_row_before_identity_gate(tmp_path: Path) -> None:
    from qw.data.sources.tushare import TushareSource

    client = IdentityStockClient()
    _write_stock_identity_scope(tmp_path)
    source = TushareSource(client=client, stock_identity_root=tmp_path)
    with pytest.raises(errors.QuantError, match="identity coverage is unproven") as exc:
        source.fetch_stock_basic()
    assert exc.value.code == errors.DATA_QUALITY_BLOCKER
    audit = json.loads(Path(exc.value.details["report_uri"]).read_text(encoding="utf-8"))
    assert audit["quarantine"][0]["raw_row"] == client.old
    assert audit["quarantine"][0]["request_status"] == "D"
    assert audit["counts"]["D"]["quarantined"] == 1
    assert [audit["counts"][key]["passed"] for key in ("L", "D", "P")] == [1, 1, 1]
    assert audit["counts"]["L"]["filtered"] == 1
    assert audit["status"] == "blocked"
    assert not (tmp_path / "canonical/stock_basic.parquet").exists()


def test_stock_identity_audit_replays_identical_rows_without_replacing_current(
    tmp_path: Path,
) -> None:
    from qw.data.sources.tushare import TushareSource

    client = IdentityStockClient()
    _write_stock_identity_scope(tmp_path)
    source = TushareSource(client=client, stock_identity_root=tmp_path)
    with pytest.raises(errors.QuantError, match="identity coverage is unproven") as exc:
        source.fetch_stock_basic()
    first = Path(exc.value.details["report_uri"])
    first_bytes = first.read_bytes()
    for batch in client.rows.values():
        batch.reverse()
    client.rows["L"].append(client.current.copy())
    with pytest.raises(errors.QuantError, match="identity coverage is unproven") as replay:
        source.fetch_stock_basic()
    assert first.read_bytes() == first_bytes
    new = json.loads(Path(replay.value.details["report_uri"]).read_text(encoding="utf-8"))
    assert new["quarantine"][0]["disposition"] == "duplicate"
    assert new["counts"]["L"]["duplicate"] == 1
    assert new["current"][0]["raw_row"] == client.current

    client.rows["D"].append(_identity_stock_row("600018.SH", "D", list_date="20000719"))
    with pytest.raises(errors.QuantError, match="conflicting 600018") as conflict:
        source.fetch_stock_basic()
    assert conflict.value.code == errors.CFG_INVALID
    rejected = json.loads(Path(conflict.value.details["report_uri"]).read_text(encoding="utf-8"))
    assert rejected["current"][-1]["disposition"] == "conflict"
    assert rejected["quarantine"][0]["raw_row"] == client.old


@pytest.mark.parametrize(
    ("query_status", "code", "returned"),
    [
        ("L", "T600018.SH", "L"),
        ("P", "T600018.SH", "P"),
        ("P", "T600018.SH", "D"),
        ("D", "T00018.SH", "D"),
        ("L", "299999.SZ", "L"),
        ("D", "309800.SZ", "D"),
    ],
)
def test_stock_identity_audit_rejects_all_unapproved_rows(
    tmp_path: Path, query_status: str, code: str, returned: str
) -> None:
    from qw.data.sources.tushare import TushareSource

    _write_stock_identity_scope(tmp_path)
    client = IdentityStockClient()
    client.rows[query_status].append(_identity_stock_row(code, returned))
    with pytest.raises(errors.QuantError, match="scoped stock_basic rejected") as exc:
        TushareSource(client=client, stock_identity_root=tmp_path).fetch_stock_basic()
    assert exc.value.code == errors.CFG_INVALID
    audit = json.loads(Path(exc.value.details["report_uri"]).read_text(encoding="utf-8"))
    assert [record["raw_row"] for record in audit["quarantine"]] == [client.old]
    assert audit["counts"][query_status]["rejected"] == 1
    assert audit["status"] == "rejected"


def test_stock_identity_audit_fails_closed_when_write_is_impossible(tmp_path: Path) -> None:
    from qw.data.sources.tushare import TushareSource

    _write_stock_identity_scope(tmp_path)
    (tmp_path / "stock_identity_audit").touch()
    source = TushareSource(client=IdentityStockClient(), stock_identity_root=tmp_path)
    with pytest.raises(errors.QuantError, match="cannot persist required") as exc:
        source.fetch_stock_basic()
    assert exc.value.code == errors.DATA_QUALITY_BLOCKER
    assert not (tmp_path / "canonical/stock_basic.parquet").exists()


def test_scoped_cli_probe_and_sync_keep_evidence_but_block_all_market_writes_after_calendar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.__main__ import main
    from qw.data import cli
    from qw.data.sources.tushare import TushareSource

    data = tmp_path / "data"
    data.mkdir()
    _write_stock_identity_scope(data)
    monkeypatch.setenv("QUANT_DATA_DIR", str(data))
    client = IdentityStockClient()
    monkeypatch.setattr(cli, "TushareSource", lambda **kw: TushareSource(client=client, **kw))
    monkeypatch.setattr(cli, "AKShareSource", lambda **_: FakeAKShareClient())
    runs = ["--runs-dir", str(tmp_path / "runs")]
    capabilities = tmp_path / "capabilities.yaml"
    assert main(["data", "probe", "--output", str(capabilities), *runs]) == 0
    cap = load_capabilities_manifest(capabilities).providers["tushare"].datasets["stock_basic"]
    assert cap.status == "unavailable" and "identity coverage is unproven" in cap.note

    sync = ["data", "sync", "--start", "2026-12-16", "--end", "2026-12-29", *runs]
    assert main([*sync, "--index-ids", "XSHG:000300"]) == 2
    assert (data / "canonical/trade_cal.parquet").exists()
    assert not (data / "canonical/stock_basic.parquet").exists()
    assert not (data / "canonical/daily").exists()
    reports = sorted((data / "stock_identity_audit").glob("*.json"))
    assert len(reports) == 2  # independent probe and sync captures
    meta = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (tmp_path / "runs").glob("*/run_meta.json")
    ]
    assert {row["status"] for row in meta} == {"success", "blocked"}
    assert all(any(str(p) in row["artifacts"] for p in reports) for row in meta)

    before = len(client.calls)
    assert main([*sync, "--datasets", "daily,adj_factor,industry_map,dividend,financial_pit"]) == 2
    assert len(client.calls) == before


@pytest.mark.parametrize("unapproved", [False, True])
def test_scoped_probe_exits_nonzero_for_missing_or_rejected_identity_capture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unapproved: bool
) -> None:
    from qw.__main__ import main
    from qw.data import cli
    from qw.data.sources.tushare import TushareSource

    data = tmp_path / "data"
    data.mkdir()
    _write_stock_identity_scope(data)
    monkeypatch.setenv("QUANT_DATA_DIR", str(data))
    client = IdentityStockClient()
    if unapproved:
        client.rows["D"].append(_identity_stock_row("T00018.SH", "D"))
    else:
        client.rows["D"].remove(client.old)
    monkeypatch.setattr(cli, "TushareSource", lambda **kw: TushareSource(client=client, **kw))
    monkeypatch.setattr(cli, "AKShareSource", lambda **_: FakeAKShareClient())
    output = tmp_path / "capabilities.yaml"
    rc = main(["data", "probe", "--output", str(output), "--runs-dir", str(tmp_path / "runs")])
    assert rc == (1 if unapproved else 2)
    assert (
        load_capabilities_manifest(output).providers["tushare"].datasets["stock_basic"].status
        == "unavailable"
    )


def test_probe_handles_tushare_denied_b_share_note_minimal_samples_and_redaction(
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
        today_fn=lambda: date(2026, 7, 7),
        sdk_version="1.4.0-test",
    )
    ak_src = AKShareSource(
        client=ak_client,
        retry_times=0,
        today_fn=lambda: date(2026, 7, 7),
        probe_sample_date=date(2026, 7, 7),
        sdk_version="1.15.0-test",
    )

    out_path = tmp_path / "capabilities.yaml"
    out_path.write_text(
        Path("config/capabilities.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    manifest = run_probe([ts_src, ak_src], output_path=out_path, preserve_existing=True)

    # A1: probe uses minimal sample params for namechange & index_member_all
    nc_probe_calls = [kw for name, kw in ts_client.calls if name == "namechange"]
    assert nc_probe_calls and nc_probe_calls[-1].get("limit") == 5
    assert nc_probe_calls[-1].get("ts_code") == "600000.SH"
    ind_probe_calls = [kw for name, kw in ts_client.calls if name == "index_member_all"]
    assert ind_probe_calls and ind_probe_calls[-1].get("limit") == 5

    # No leftover temporary files
    assert [p.name for p in tmp_path.iterdir()] == ["capabilities.yaml"]

    raw_yaml = out_path.read_text(encoding="utf-8")
    assert secret not in raw_yaml

    reloaded = load_capabilities_manifest(out_path)
    assert reloaded.updated_at is not None
    assert reloaded.updated_at.tzinfo is not None

    ts_caps = reloaded.providers["tushare"]
    assert ts_caps.sdk_version == "1.4.0-test"
    assert ts_caps.datasets["industry_map"].status == "denied"
    assert ts_caps.datasets["stk_limit"].status == "denied"
    assert ts_caps.datasets["daily"].status == "verified"
    assert ts_caps.datasets["stock_basic"].status == "verified"
    assert "filtered_b_shares=3" in ts_caps.datasets["stock_basic"].note

    ak_caps = reloaded.providers["akshare"]
    assert ak_caps.sdk_version == "1.15.0-test"
    assert ak_caps.datasets["market_spot"].status == "unavailable"
    assert ak_caps.datasets["industry_map"].status == "verified"
    assert ak_caps.datasets["daily"].status == "verified"

    assert "qmt_export" not in reloaded.providers

    # Defense-in-depth in probe.py: custom source returning token=... in note is redacted
    class LeakyNoteSource:
        name = "leaky_fake"
        sdk_version = "fake-1.0"

        def probe(self) -> dict[str, EndpointCapability]:
            return {
                "daily": EndpointCapability(
                    status="verified",
                    note='fin ok token="SHOULD_NOT_LEAK"',
                )
            }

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
        {"tushare": ts_src, "akshare": ak_src, "leaky_fake": LeakyNoteSource()}
    )
    assert set(mapping_manifest.providers.keys()) == {"tushare", "akshare", "leaky_fake"}
    leaky_note = mapping_manifest.providers["leaky_fake"].datasets["daily"].note
    assert "SHOULD_NOT_LEAK" not in leaky_note
    assert "***REDACTED***" in leaky_note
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
