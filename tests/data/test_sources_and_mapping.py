"""Offline unit tests for Tushare, AKShare data source adapters and capability probe (T1.2)."""

from __future__ import annotations

import json
import logging
import os
from datetime import date
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pandas as pd
import pytest

from qw.core import errors
from qw.core.config import TushareSourceConfig, load_capabilities_manifest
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
        return self._slice_rows(_load_fixture("tushare_daily.json"), kwargs)

    def adj_factor(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("adj_factor", kwargs)
        return self._slice_rows(_load_fixture("tushare_adj_factor.json"), kwargs)

    def daily_basic(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("daily_basic", kwargs)
        return self._slice_rows(_load_fixture("tushare_daily_basic.json"), kwargs)

    def stk_limit(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stk_limit", kwargs)
        return self._slice_rows(_load_fixture("tushare_stk_limit.json"), kwargs)

    def suspend_d(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("suspend_d", kwargs)
        return self._slice_rows(_load_fixture("tushare_suspend_d.json"), kwargs)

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
        return self._slice_rows(_load_fixture("tushare_index_daily.json"), kwargs)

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
    assert client.calls[-1] == ("daily", {"trade_date": "20260706", "limit": 5000, "offset": 0})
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
    assert list(susp_df.columns) == [
        "trade_date",
        "instrument_id",
        "suspend_type",
        "suspend_timing",
        "source",
    ]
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


@pytest.mark.parametrize("reverse", [False, True])
def test_tushare_suspend_merges_duplicate_rows_across_pages_independent_of_order(
    reverse: bool,
) -> None:
    from qw.data.sources.tushare import TushareSource

    rows = _load_fixture("tushare_suspend_d.json")
    if reverse:
        rows.reverse()
    client = SimpleNamespace(suspend_d=lambda **kwargs: FakeTushareClient._slice_rows(rows, kwargs))
    result = TushareSource(client=client, daily_page_size=2).fetch_suspend_by_date(date(2026, 7, 6))
    states = result[["instrument_id", "suspend_type", "suspend_timing"]]
    assert list(states.itertuples(index=False, name=None)) == [
        ("XSHG:600111", "S", None),
        ("XSHG:600112", "S", "09:30-10:00,14:00-14:30"),
        ("XSHG:600113", "R", None),
        ("XSHG:600114", "S", None),
        ("XSHG:600115", "S", None),
    ]


def test_tushare_stock_basic_admission_and_duplicate_rows(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    secret = "synthetic_do_not_log"
    extra_codes = [
        f"token={secret}",
        "201872.SZ",
        "T600018.SH",
        "T00018.SH",
        "X19363.SH",
        "309800.SZ",
        "302132.SH",
    ]
    listed = client._stock_basic["L"]
    listed.append(listed[0].copy())
    listed.extend({"ts_code": code, "list_status": "L"} for code in extra_codes)
    listed.append({"ts_code": "004000.SZ", "curr_type": "HKD", "list_status": "L"})
    source = TushareSource(client=client)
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

    assert df["instrument_id"].is_unique and len(df) == 8
    assert source.last_stock_basic_filtered_b_shares == 5
    (warning,) = caplog.records
    assert warning.levelno == logging.WARNING
    assert (warning.provider, warning.dataset, warning.reason) == (
        "tushare",
        "stock_basic",
        "mixed",
    )
    assert (warning.excluded_count, warning.total_count) == (11, 20)
    assert warning.reason_counts == {
        "b_share": 4,
        "invalid_instrument": 5,
        "mic_mismatch": 1,
        "non_cny": 1,
    }
    assert 0 < len(warning.samples) <= 5
    assert "<unrecognized>" in warning.samples
    assert secret not in caplog.text and all(code not in caplog.text for code in extra_codes)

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


@pytest.mark.parametrize(("field", "value"), [("list_status", "D"), ("list_date", "20000101")])
def test_tushare_stock_basic_rejects_conflicting_identity(field: str, value: str) -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    row = client._stock_basic["L"][0]
    client._stock_basic["D"].append({**row, "ts_code": "XSHG:600000", field: value})
    with pytest.raises(errors.QuantError, match="conflicting stock_basic identity") as exc:
        TushareSource(client=client).fetch_stock_basic()
    assert exc.value.code == errors.CFG_INVALID


def test_tushare_namechange_half_open_intervals_pagination_and_deterministic_sort(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    client._namechange.insert(1, {"ts_code": "201872.SZ"})
    source = TushareSource(client=client, namechange_page_size=2)
    df = source.fetch_namechange()

    # Page 1 is full even though one of its rows is excluded.
    nc_calls = [kw for name, kw in client.calls if name == "namechange"]
    assert [(kw["limit"], kw["offset"]) for kw in nc_calls] == [(2, 0), (2, 2), (2, 4), (2, 6)]
    (warning,) = caplog.records
    assert (warning.reason, warning.excluded_count, warning.total_count) == ("b_share", 1, 6)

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


def test_sync_excludes_prelisting_rows_without_rewriting_dates(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from qw.core.config import DatasetRouteConfig, SourcesConfig
    from qw.data.sources.tushare import TushareSource
    from qw.data.store import DataStore
    from qw.data.sync import DataSyncer

    client = FakeTushareClient()
    listing_dates = {"600000.SH": "20260707", "300750.SZ": "20180612"}
    for stock in client._stock_basic["L"]:
        if stock["ts_code"] in listing_dates:
            stock["list_date"] = listing_dates[stock["ts_code"]]
    client._stock_basic["L"].append(
        {"ts_code": "000001.SZ", "list_status": "L", "list_date": "20260706"}
    )
    # Inclusive vendor end dates become 2020-07-15 and the listing day (2020-07-16).
    client._industry["N"].extend(
        [
            {
                "ts_code": "688981.SH", "l1_name": "early",
                "in_date": "20200713", "out_date": "20200714",
            },
            {
                "ts_code": "688981.SH", "l1_name": "boundary",
                "in_date": "20200715", "out_date": "20200715",
            },
        ]
    )
    client._industry["Y"].append({"ts_code": "002594.SZ", "l1_name": "snapshot"})
    store = DataStore(tmp_path)
    datasets = ["trade_cal", "stock_basic", "industry_map", "daily"]
    route = DatasetRouteConfig(primary="tushare")
    config = SourcesConfig(datasets=dict.fromkeys(datasets, route))
    day = date(2026, 7, 6)
    DataSyncer(store, {"tushare": TushareSource(client=client)}, config).sync(
        day, day, datasets=datasets
    )

    ids = set(store.read_canonical("stock_basic")["instrument_id"])
    assert ids.isdisjoint({"XSHG:900901", "XSHE:200002", "XSHG:900999"})
    daily = store.read_canonical("daily")
    assert daily[["instrument_id", "trade_date"]].values.tolist() == [["XSHE:000001", day]]
    industry = store.read_canonical("industry_map")
    assert "XSHG:688981" not in set(industry["instrument_id"])
    by_industry = industry.set_index(["instrument_id", "industry_l1"])
    current = by_industry.loc[("XSHG:600000", "银行")]
    assert current["effective_from"] == date(2014, 2, 21)
    assert pd.isna(current["effective_to"])
    assert current["pit_quality"] == "pit_exact"
    historical = by_industry.loc[("XSHE:300750", "汽车")]
    assert historical["effective_from"] == date(2018, 6, 11)
    assert historical["effective_to"] == date(2020, 7, 1)
    assert historical["pit_quality"] == "pit_exact"
    snapshot = by_industry.loc[("XSHE:002594", "snapshot")]
    assert pd.isna(snapshot["effective_from"])
    assert pd.isna(snapshot["effective_to"])
    assert snapshot["pit_quality"] == "current_snapshot_approx"
    assert by_industry.loc[("XSHE:300750", "电力设备"), "effective_from"] == date(2020, 7, 1)
    warnings = [rec for rec in caplog.records if getattr(rec, "reason", None) == "prelisting"]
    assert [(w.dataset, w.excluded_count, w.total_count, w.samples) for w in warnings] == [
        ("industry_map", 2, 6, ["******", "******"]),
        ("daily", 1, 2, ["******"]),
    ]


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


@pytest.mark.parametrize("second_page", ["missing", "duplicate", "null"])
def test_tushare_dividend_checks_required_columns_before_combining_pages(
    second_page: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources.tushare import TushareSource

    client = FakeTushareClient()
    day = date(2026, 6, 11)
    base = {"ex_date": "20260611", "div_proc": "实施"}
    middle = pd.DataFrame([{**base, "ts_code": "000002.SZ", "ex_date": None}])
    if second_page == "missing":
        middle = middle.drop(columns="ex_date")
    elif second_page == "duplicate":
        middle = middle[["ex_date", "ex_date", "ts_code", "div_proc"]]
    pages = [
        pd.DataFrame([{**base, "ts_code": "000001.SZ"}]),
        middle,
        pd.DataFrame([{**base, "ts_code": "000003.SZ"}]),
        pd.DataFrame(),
    ]
    offsets: list[int] = []

    def dividend(*, offset: int, **_: Any) -> pd.DataFrame:
        offsets.append(offset)
        return pages[offset]

    monkeypatch.setattr(client, "dividend", dividend)
    source = TushareSource(client=client, dividend_page_size=1)
    if second_page == "null":
        assert source.fetch_dividends(day, day)["instrument_id"].tolist() == [
            "XSHE:000001",
            "XSHE:000003",
        ]
        assert offsets == [0, 1, 2, 3]
    else:
        with pytest.raises(errors.QuantError, match=r"tushare dividend: .*ex_date") as exc:
            source.fetch_dividends(day, day)
        assert exc.value.code == errors.CFG_INVALID
        assert offsets == [0, 1]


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
    assert exc_info.value.details["offset"] == 3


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


@pytest.mark.parametrize(
    ("endpoint", "method", "size_arg", "conflict_field"),
    [
        ("daily", "fetch_daily_by_date", "daily_page_size", "close"),
        ("adj_factor", "fetch_adj_factor_by_date", "daily_page_size", "adj_factor"),
        ("daily_basic", "fetch_daily_basic_by_date", "daily_page_size", "pb"),
        ("stk_limit", "fetch_stk_limit_by_date", "stk_limit_page_size", "up_limit"),
        ("suspend_d", "fetch_suspend_by_date", "daily_page_size", None),
        ("index_daily", "fetch_index_daily", "index_daily_page_size", "close"),
    ],
)
def test_tushare_market_pagination_dedupes_and_rejects_bad_pages(
    endpoint: str, method: str, size_arg: str, conflict_field: str | None
) -> None:
    from qw.data.sources.tushare import TushareSource

    template = _load_fixture(f"tushare_{endpoint}.json")[0]
    dates = [date(2026, 7, day) for day in (6, 7, 8, 9)]
    codes = ["600000.SH", "600001.SH", "600002.SH", "600003.SH"]
    is_index = endpoint == "index_daily"
    if is_index:
        template.pop("ts_code", None)
        rows = [dict(template, trade_date=day.strftime("%Y%m%d")) for day in dates]
    else:
        rows = [dict(template, ts_code=code, trade_date="20260706") for code in codes]

    api = Mock()
    source = TushareSource(client=SimpleNamespace(**{endpoint: api}), **{size_arg: 3})
    fetch = getattr(source, method)
    args = ("XSHG:000300", dates[0], dates[-1]) if is_index else (dates[0],)
    first_page = pd.DataFrame([rows[1], rows[0], rows[2]])
    api.side_effect = [first_page, pd.DataFrame(rows[2:])]
    result = fetch(*args)
    if is_index:
        assert result["trade_date"].tolist() == dates
        assert result["index_id"].tolist() == ["XSHG:000300"] * len(dates)
    else:
        assert result["instrument_id"].tolist() == [f"XSHG:{code[:6]}" for code in codes]
    assert [(call.kwargs["limit"], call.kwargs["offset"]) for call in api.call_args_list] == [
        (3, 0), (3, 3)
    ]

    api.reset_mock()
    api.side_effect = [first_page, first_page.copy()]
    with pytest.raises(errors.QuantError) as duplicate:
        fetch(*args)
    assert duplicate.value.code == errors.SOURCE_UNSUPPORTED
    assert duplicate.value.details["reason"] == "pagination_duplicate_page"
    assert duplicate.value.details["offset"] == 3
    assert api.call_count == 2

    if conflict_field is not None:
        api.side_effect = [first_page, pd.DataFrame([dict(rows[2], **{conflict_field: 999.0})])]
        with pytest.raises(errors.QuantError) as conflict:
            fetch(*args)
        assert conflict.value.code == errors.DATA_QUALITY_BLOCKER
        assert conflict.value.details["field"] == conflict_field
        assert conflict.value.details["endpoint"] == endpoint


def test_tushare_market_pagination_keeps_the_only_finite_values_in_overlapping_rows() -> None:
    from qw.data.sources.tushare import TushareSource

    first = _load_fixture("tushare_daily.json")[0]
    other = dict(first, ts_code="600001.SH")
    api = Mock(
        side_effect=[
            pd.DataFrame([dict(first, vol=None, pre_close=None), other]),
            pd.DataFrame([first]),
        ]
    )
    source = TushareSource(client=SimpleNamespace(daily=api), daily_page_size=2)
    result = source.fetch_daily_by_date(date(2026, 7, 6)).set_index("instrument_id")
    assert len(result) == 2
    assert result.loc["XSHG:600000", "volume_shares"] == 1_234_500
    assert result.loc["XSHG:600000", "pre_close"] == pytest.approx(9.9)


@pytest.mark.parametrize(
    "size_arg", ["stk_limit_page_size", "daily_page_size", "index_daily_page_size"]
)
@pytest.mark.parametrize("bad_page_size", [0, -1])
def test_tushare_rejects_nonpositive_market_page_sizes(size_arg: str, bad_page_size: int) -> None:
    from qw.data.sources.tushare import TushareSource

    with pytest.raises(errors.QuantError, match=size_arg) as exc_info:
        TushareSource(client=FakeTushareClient(), **{size_arg: bad_page_size})
    assert exc_info.value.code == errors.CFG_INVALID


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


@pytest.mark.parametrize("network_error", [TimeoutError, ConnectionError])
def test_tushare_network_retries_keep_short_exponential_backoff(
    network_error: type[Exception],
) -> None:
    from qw.data.sources.tushare import TushareSource

    frame = pd.DataFrame(_load_fixture("tushare_adj_factor.json"))
    api = Mock(side_effect=[network_error("offline transient")] * 3 + [frame])
    sleeps: list[float] = []
    source = TushareSource(
        client=SimpleNamespace(adj_factor=api),
        backoff_base_sec=0.25,
        rate_limit_backoff_secs=(12.0,),
        sleep_fn=sleeps.append,
    )
    assert len(source.fetch_adj_factor_by_date(date(2026, 7, 6))) == len(frame)
    assert sleeps == [0.25, 0.5, 1.0]
    assert api.call_count == 4


@pytest.mark.parametrize("delays", [(), (-1.0,), (float("nan"),), (float("inf"),)])
def test_tushare_rejects_invalid_explicit_rate_limit_backoff(delays: tuple[float, ...]) -> None:
    from qw.data.sources.tushare import TushareSource

    with pytest.raises(errors.QuantError, match="rate_limit_backoff_secs") as exc:
        TushareSource(client=FakeTushareClient(), rate_limit_backoff_secs=delays)
    assert exc.value.code == errors.CFG_INVALID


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
                    f'抱歉，该接口每分钟限额为200次 (token="{secret}")'
                )
            return pd.DataFrame(_load_fixture("tushare_adj_factor.json"))

    # Case 1: succeeds after crossing the minute window and never leaks the token.
    flaky = FlakyRateLimitClient(fail_times=3)
    src = TushareSource(
        token=secret,
        client=flaky,
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    assert secret not in repr(src)
    with caplog.at_level(logging.WARNING):
        df = src.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert len(df) == 2
    assert sleeps == [5.0, 20.0, 40.0]
    assert secret not in caplog.text
    assert "***REDACTED***" in caplog.text

    # Case 2: retries exhausted -> SOURCE_RATE_LIMITED with reason=rate_limit_exhausted
    sleeps.clear()
    always_limited = FlakyRateLimitClient(fail_times=10)
    src_limited = TushareSource(
        token=secret,
        client=always_limited,
        config=TushareSourceConfig(rate_limit_backoff_secs=(0.5, 1.5)),
        sleep_fn=fake_sleep,
        clock_fn=fake_clock,
    )
    with pytest.raises(errors.QuantError) as exc_info:
        src_limited.fetch_adj_factor_by_date(date(2026, 7, 6))
    assert exc_info.value.code == errors.SOURCE_RATE_LIMITED
    assert exc_info.value.details["reason"] == "rate_limit_exhausted"
    assert sleeps == [0.5, 1.5, 1.5]
    assert secret not in str(exc_info.value)
    assert secret not in json.dumps(exc_info.value.details)

    # Case 3: auth error containing "20260429" is NOT misclassified as HTTP 429 rate-limit
    sleeps.clear()

    class AuthWithDate429Client:
        def __init__(self) -> None:
            self.calls = 0

        def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
            self.calls += 1
            raise RuntimeError(f"抱歉，您没有访问该接口的权限 trade_date=20260429 token='{secret}'")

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


def test_tushare_injected_client_does_not_resolve_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from qw.data.sources import tushare as tushare_mod
    from qw.data.sources.tushare import TushareSource

    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("TUSHARE_TOKEN=synthetic_unused_token\n", encoding="utf-8")

    def forbid_resolution(explicit: str | None) -> str:
        pytest.fail("an injected client must not resolve Tushare credentials")

    monkeypatch.setattr(tushare_mod, "resolve_tushare_token", forbid_resolution)
    injected_src = TushareSource(client=FakeTushareClient())
    assert len(injected_src.fetch_adj_factor_by_date(date(2026, 7, 6))) == 2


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

    def stock_zh_a_hist_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_zh_a_hist_em", kwargs)
        return pd.DataFrame(_load_fixture("akshare_stock_hist.json")[::-1])

    def stock_fhps_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_fhps_em", kwargs)
        if kwargs.get("date") == "20251231":
            return pd.DataFrame(_load_fixture("akshare_dividend.json"))
        return pd.DataFrame()

    def calendar_trade_date_hist_sina(self) -> pd.DataFrame:
        self._record_and_check("calendar_trade_date_hist_sina", {})
        if self.empty_trade_cal:
            return pd.DataFrame()
        raw = pd.DataFrame(_load_fixture("akshare_trade_cal.json"))
        return raw.assign(trade_date=raw["trade_date"].map(date.fromisoformat))

    def index_zh_daily_sina(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_zh_daily_sina", kwargs)
        return pd.DataFrame(_load_fixture("akshare_index_daily.json")[::-1]).astype(
            {"open": "str", "close": "str"}
        )[["close", "date", "low", "open", "high"]]

    def stock_board_industry_name_em(self) -> pd.DataFrame:
        self._record_and_check("stock_board_industry_name_em", {})
        return pd.DataFrame(self._industry["boards"])

    def stock_board_industry_cons_em(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_board_industry_cons_em", kwargs)
        symbol = kwargs.get("symbol", "")
        return pd.DataFrame(self._industry["constituents"].get(symbol, []))


def test_akshare_spot_uses_same_rules_for_bare_and_mic_codes(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources.akshare import AKShareSource

    client = FakeAKShareClient()
    codes = ["302132", "302132.SZ", "004000", "004000.SZ", "302132.SH", "309800", "201872.SZ"]
    raw = pd.DataFrame({"代码": codes, "最新价": list(range(1, len(codes) + 1)), "成交额": 100.0})
    monkeypatch.setattr(client, "stock_zh_a_spot_em", lambda: raw)
    source = AKShareSource(client=client)
    snapshot = source.fetch_market_spot_snapshot()
    assert snapshot["close"].tolist() == [3.0, 4.0, 1.0, 2.0]
    assert snapshot["instrument_id"].duplicated(keep=False).all()
    monkeypatch.setattr(client, "stock_zh_a_spot_em", lambda: raw.iloc[[0, 2]])
    bare = source.fetch_market_spot_snapshot()
    monkeypatch.setattr(client, "stock_zh_a_spot_em", lambda: raw.iloc[[1, 3]])
    suffixed = source.fetch_market_spot_snapshot()
    expected_ids = ["XSHE:004000", "XSHE:302132"]
    assert bare["instrument_id"].tolist() == suffixed["instrument_id"].tolist() == expected_ids
    (warning,) = caplog.records
    assert (warning.provider, warning.dataset, warning.excluded_count, warning.total_count) == (
        "akshare",
        "market_spot",
        3,
        7,
    )


@pytest.mark.parametrize("provider", ["tushare", "akshare"])
@pytest.mark.parametrize("tabular", [False, True])
def test_stock_ingress_rejects_malformed_response(
    provider: str, tabular: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources.akshare import AKShareSource
    from qw.data.sources.tushare import TushareSource

    payload = pd.DataFrame({"wrong_code_column": ["000001"]}) if tabular else "not a table"
    if provider == "tushare":
        fake = FakeTushareClient()
        monkeypatch.setattr(fake, "daily", lambda **_: payload)
        fetch = partial(TushareSource(client=fake).fetch_daily_by_date, date(2026, 7, 6))
    else:
        fake = FakeAKShareClient()
        monkeypatch.setattr(fake, "stock_zh_a_spot_em", lambda: payload)
        fetch = AKShareSource(client=fake).fetch_market_spot_snapshot
    with pytest.raises(errors.QuantError) as exc:
        fetch()
    assert exc.value.code == errors.CFG_INVALID


def test_akshare_spot_hist_dividends_calendar_index_and_industry() -> None:
    from qw.data.sources.akshare import AKShareSource

    client = FakeAKShareClient()
    source = AKShareSource(client=client, today_fn=lambda: date(2026, 7, 6))
    assert isinstance(source, DataSource)
    assert source.name == "akshare"

    # 1. Full-market post-close spot snapshot (lots x100, skips B shares, preserves missing prices)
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
    assert set(spot_df["instrument_id"]) == {
        "XSHG:600000",
        "XSHE:000001",
        "XBSE:430047",
        "XSHG:600111",
    }
    assert spot_df.loc[spot_df["instrument_id"] == "XSHG:600111", "close"].isna().all()
    s0 = spot_df.loc[spot_df["instrument_id"] == "XSHG:600000"].iloc[0]
    assert s0["trade_date"] == date(2026, 7, 6)
    assert s0["close"] == pytest.approx(10.2)
    assert s0["volume_shares"] == 1_234_500
    assert s0["turnover_cny"] == pytest.approx(12_530_175.0)
    assert s0["source"] == "akshare"

    # 2. Targeted single-stock raw daily verification (MUST pass adjust="")
    hist_df = source.fetch_daily_by_symbol("XSHG:600000", date(2026, 7, 6), date(2026, 7, 7))
    assert client.calls[-1] == (
        "stock_zh_a_hist_em",
        {
            "symbol": "600000",
            "period": "daily",
            "start_date": "20260706",
            "end_date": "20260707",
            "adjust": "",
        },
    )
    assert hist_df["trade_date"].tolist() == [date(2026, 7, 6), date(2026, 7, 7)]
    assert hist_df.iloc[0]["instrument_id"] == "XSHG:600000"
    assert hist_df.iloc[0]["volume_shares"] == 1_234_500
    assert hist_df.iloc[0]["turnover_cny"] == pytest.approx(12_530_175.0)
    assert hist_df["pre_close"].isna().all()

    # fetch_daily_by_date: today uses spot snapshot; historical without symbols -> UNSUPPORTED;
    # targeted historical with explicit symbols uses stock_zh_a_hist_em(..., adjust="")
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
    cal_df = source.fetch_trade_cal(date(2026, 7, 1), date(2026, 7, 9))
    assert client.calls[-1] == ("calendar_trade_date_hist_sina", {})
    assert list(cal_df.columns) == ["exchange", "trade_date", "is_open"]
    assert cal_df["trade_date"].iloc[[0, -1]].tolist() == [date(2026, 7, 3), date(2026, 7, 7)]
    assert list(cal_df["is_open"]) == [True, False, False, True, True]

    # 5. Index daily
    idx_df = source.fetch_index_daily("XSHG:000300", date(2026, 7, 6), date(2026, 7, 7))
    assert client.calls[-1] == ("index_zh_daily_sina", {"symbol": "sh000300"})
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
    assert idx_df["close"].tolist() == [3842.25, 3855.0]
    same_day = source.fetch_index_daily("XSHG:000300", date(2026, 7, 7), date(2026, 7, 7))
    assert same_day["close"].tolist() == [3855.0]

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
    assert client.calls[-3:] == [
        ("stock_board_industry_name_em", {}),
        ("stock_board_industry_cons_em", {"symbol": "BK0475"}),
        ("stock_board_industry_cons_em", {"symbol": "BK1031"}),
    ]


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

        def stock_zh_a_hist_em(self, **kwargs: Any) -> pd.DataFrame:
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


@pytest.mark.parametrize("calendar_case", ["out_of_range", "bad_column", "bad_date"])
def test_akshare_probe_rejects_bad_or_uncovered_calendar_and_empty_bars(
    calendar_case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources.akshare import AKShareSource

    client = FakeAKShareClient()
    if calendar_case == "bad_column":
        monkeypatch.setattr(
            client, "calendar_trade_date_hist_sina", lambda: pd.DataFrame({"d": [1]})
        )
    elif calendar_case == "bad_date":
        monkeypatch.setattr(
            client,
            "calendar_trade_date_hist_sina",
            lambda: pd.DataFrame({"trade_date": [date(2026, 7, 7), "bad date"]}),
        )
    monkeypatch.setattr(client, "stock_zh_a_hist_em", lambda **_: pd.DataFrame())
    monkeypatch.setattr(client, "index_zh_daily_sina", lambda **_: pd.DataFrame())
    sample = date(2026, 8, 1) if calendar_case == "out_of_range" else date(2026, 7, 7)
    source = AKShareSource(client=client, today_fn=lambda: sample)

    results = source.probe()
    assert {results[key].status for key in ("trade_cal", "daily", "index_daily")} == {"unavailable"}
    assert source.fetch_daily_by_symbol("XSHG:600000", sample, sample).empty
    assert source.fetch_index_daily("XSHG:000300", sample, sample).empty
    if calendar_case != "out_of_range":
        with pytest.raises(errors.QuantError, match="trade_date"):
            source.fetch_trade_cal(sample, sample)
    else:
        assert source.fetch_trade_cal(sample, sample).empty


@pytest.mark.parametrize("endpoint", ["stock_zh_a_hist_em", "index_zh_daily_sina"])
def test_akshare_distinguishes_malformed_bars_from_empty(
    endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources.akshare import AKShareSource

    client = FakeAKShareClient()
    monkeypatch.setattr(client, endpoint, lambda **_: pd.DataFrame({"wrong": [1]}))
    td = date(2026, 7, 7)
    source = AKShareSource(client=client)
    fetch = (
        partial(source.fetch_daily_by_symbol, "XSHG:600000", td, td)
        if endpoint == "stock_zh_a_hist_em"
        else partial(source.fetch_index_daily, "XSHG:000300", td, td)
    )
    with pytest.raises(errors.QuantError) as exc_info:
        fetch()
    assert exc_info.value.code == errors.CFG_INVALID


@pytest.mark.parametrize("failure", ["429", "disconnect", "timeout"])
def test_akshare_eastmoney_circuit_is_single_attempt_and_instance_local(
    failure: str, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from qw.data.sources.akshare import AKShareSource

    class HttpError(Exception):
        response = SimpleNamespace(status_code=429)

    error = {
        "429": HttpError("too many requests"),
        "disconnect": ConnectionResetError("reset"),
        "timeout": TimeoutError("timed out"),
    }[failure]
    client = FakeAKShareClient()
    spot = client.stock_zh_a_spot_em

    def failed_spot() -> pd.DataFrame:
        client.calls.append(("stock_zh_a_spot_em", {}))
        raise error

    monkeypatch.setattr(client, "stock_zh_a_spot_em", failed_spot)
    sleeps: list[float] = []
    td = date(2026, 7, 7)
    source = AKShareSource(client=client, today_fn=lambda: td, sleep_fn=sleeps.append)
    with pytest.raises(errors.QuantError) as first:
        source.fetch_market_spot_snapshot()
    assert first.value.code == errors.SOURCE_RATE_LIMITED
    for fetch in (source.fetch_market_spot_snapshot, source.fetch_industry_map):
        with pytest.raises(errors.QuantError, match="circuit is open") as subsequent:
            fetch()
        assert subsequent.value.code == errors.SOURCE_RATE_LIMITED
    assert client.calls == [("stock_zh_a_spot_em", {})]
    assert sleeps == []
    assert sum("Eastmoney circuit opened" in record.message for record in caplog.records) == 1

    assert not source.fetch_trade_cal(td, td).empty
    assert not source.fetch_index_daily("XSHG:000300", td, td).empty
    monkeypatch.setattr(client, "stock_zh_a_spot_em", spot)
    assert not AKShareSource(client=client, today_fn=lambda: td).fetch_market_spot_snapshot().empty

    client.failing_endpoints.add("index_zh_daily_sina")
    client.calls.clear()
    assert source.probe()["index_daily"].status == "unavailable"
    assert [call for call in client.calls if call[0].startswith("index_")] == [
        ("index_zh_daily_sina", {"symbol": "sh000300"}),
    ]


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
        sdk_version="1.20.98-test",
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
    assert ak_caps.sdk_version == "1.20.98-test"
    assert ak_caps.datasets["market_spot"].status == "unavailable"
    assert ak_caps.datasets["industry_map"].status == "verified"
    assert ak_caps.datasets["daily"].status == "verified"
    assert ("stock_board_industry_cons_em", {"symbol": "BK0475"}) in ak_client.calls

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


def test_lazy_akshare_sdk_import_raises_cfg_invalid_when_optional_extra_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib

    from qw.data.sources.akshare import AKShareSource

    real_import = importlib.import_module

    def fake_import(name: str, package: str | None = None) -> Any:
        if name == "akshare":
            raise ImportError(f"simulated missing optional package: {name}")
        return real_import(name, package)

    monkeypatch.setattr(importlib, "import_module", fake_import)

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
