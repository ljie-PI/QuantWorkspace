"""Offline TDD tests for Tushare Financial PIT collection & adaptive sync (T1.5.3 / #64)."""

from __future__ import annotations

import json
import logging
import math
from collections import Counter
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from qw.__main__ import main
from qw.core.config import (
    DatasetRouteConfig,
    RuntimePathsConfig,
    SourcesConfig,
    load_capabilities_manifest,
    load_sources_config,
)
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    FROZEN_ERROR_CODES,
    SOURCE_AUTH_FAILED,
    SOURCE_DATA_NOT_READY,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import RunMeta
from qw.data.cli import EXIT_BLOCKED, EXIT_OK
from qw.data.sources._common import FINANCIAL_PIT_COLS
from qw.data.sources.akshare import AKShareSource
from qw.data.sources.tushare import FINANCIAL_PIT_FIELD_MAPPINGS, TushareSource
from qw.data.store import DataStore
from qw.data.sync import sync, update

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "data"

_FINANCIAL_ENDPOINT_ALLOWED_KWARGS: dict[str, frozenset[str]] = {
    "income": frozenset(
        {
            "ts_code",
            "ann_date",
            "f_ann_date",
            "period",
            "report_type",
            "limit",
            "offset",
            "fields",
        }
    ),
    "balancesheet": frozenset(
        {
            "ts_code",
            "ann_date",
            "period",
            "report_type",
            "limit",
            "offset",
            "fields",
        }
    ),
    "cashflow": frozenset(
        {
            "ts_code",
            "ann_date",
            "f_ann_date",
            "period",
            "report_type",
            "limit",
            "offset",
            "fields",
        }
    ),
    "fina_indicator": frozenset(
        {"ts_code", "ann_date", "period", "limit", "offset", "fields"}
    ),
}


_FINANCIAL_ENDPOINT_NAMES = frozenset(
    set(_FINANCIAL_ENDPOINT_ALLOWED_KWARGS)
    | {f"{base}_vip" for base in _FINANCIAL_ENDPOINT_ALLOWED_KWARGS}
)


def _load_financial_fixture() -> dict[str, list[dict[str, Any]]]:
    data: dict[str, list[dict[str, Any]]] = json.loads(
        (FIXTURES_DIR / "tushare_financial_pit.json").read_text(encoding="utf-8")
    )
    return data


class FakeFinancialTushareClient:
    """Offline fake Tushare client with financial fixtures and 100-row page cap."""

    def __init__(
        self,
        *,
        denied_endpoints: set[str] | None = None,
        page_cap: int | None = 100,
        overlap: int = 0,
        data: dict[str, list[dict[str, Any]]] | None = None,
        endpoint_errors: dict[str, Exception] | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.denied_endpoints = set(denied_endpoints or ())
        self.page_cap = page_cap
        self.overlap = overlap
        self._data = _load_financial_fixture() if data is None else data
        self.endpoint_errors = dict(endpoint_errors or {})
        self.raise_once: dict[tuple[str, str | None], str] = {}
        self.trade_cal_rows: list[dict[str, Any]] = []
        self.stock_basic_by_status: dict[str, list[dict[str, Any]]] = {}

    def add_financial_row(self, statement: str, row: dict[str, Any]) -> None:
        self._data.setdefault(statement, []).append(dict(row))

    def _record_and_check(self, endpoint: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((endpoint, dict(kwargs)))
        base = endpoint[:-4] if endpoint.endswith("_vip") else endpoint
        allowed = _FINANCIAL_ENDPOINT_ALLOWED_KWARGS.get(base)
        if allowed is not None:
            unexpected = sorted(set(kwargs) - allowed)
            if unexpected:
                raise TypeError(
                    f"unexpected keyword argument(s) {unexpected} for endpoint {endpoint!r}"
                )
        exc = self.endpoint_errors.get(endpoint)
        if exc is not None:
            raise exc
        if endpoint in self.denied_endpoints:
            raise RuntimeError(f"抱歉，您没有接口({endpoint})访问权限，需要更高积分")
        filter_val = kwargs.get("ts_code") or kwargs.get("period") or kwargs.get("ann_date")
        key = (endpoint, str(filter_val) if filter_val is not None else None)
        if key in self.raise_once:
            raise RuntimeError(self.raise_once.pop(key))

    def _financial_rows(self, endpoint: str, kwargs: dict[str, Any]) -> pd.DataFrame:
        self._record_and_check(endpoint, kwargs)
        base = endpoint[:-4] if endpoint.endswith("_vip") else endpoint
        if base not in self._data:
            return pd.DataFrame()
        rows = [dict(r) for r in self._data[base]]
        ts_code = kwargs.get("ts_code")
        if ts_code:
            rows = [r for r in rows if r.get("ts_code") == ts_code]
        report_type = kwargs.get("report_type")
        if report_type is not None:
            rows = [r for r in rows if str(r.get("report_type")) == str(report_type)]
        period = kwargs.get("period")
        if period:
            rows = [r for r in rows if str(r.get("end_date")) == str(period)]
        ann_date = kwargs.get("ann_date")
        if ann_date:
            rows = [r for r in rows if str(r.get("ann_date")) == str(ann_date)]
        f_ann_date = kwargs.get("f_ann_date")
        if f_ann_date:
            rows = [r for r in rows if str(r.get("f_ann_date")) == str(f_ann_date)]
        if "limit" in kwargs:
            limit = int(kwargs.get("limit"))
            offset = int(kwargs.get("offset", 0))
            cap = min(limit, self.page_cap) if self.page_cap is not None else limit
            start = max(0, offset - self.overlap) if (self.overlap and offset > 0) else offset
            rows = rows[start : start + cap]
        return pd.DataFrame(rows)

    # Financial endpoints (normal + VIP)
    def income(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("income", kwargs)

    def income_vip(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("income_vip", kwargs)

    def balancesheet(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("balancesheet", kwargs)

    def balancesheet_vip(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("balancesheet_vip", kwargs)

    def cashflow(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("cashflow", kwargs)

    def cashflow_vip(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("cashflow_vip", kwargs)

    def fina_indicator(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("fina_indicator", kwargs)

    def fina_indicator_vip(self, **kwargs: Any) -> pd.DataFrame:
        return self._financial_rows("fina_indicator_vip", kwargs)

    # Minimal market endpoints so probe / default update can run offline
    def trade_cal(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("trade_cal", kwargs)
        return pd.DataFrame(self.trade_cal_rows)

    def stock_basic(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stock_basic", kwargs)
        status = str(kwargs.get("list_status", "L"))
        return pd.DataFrame(self.stock_basic_by_status.get(status, []))

    def namechange(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("namechange", kwargs)
        return pd.DataFrame()

    def daily(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("daily", kwargs)
        return pd.DataFrame()

    def adj_factor(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("adj_factor", kwargs)
        return pd.DataFrame()

    def daily_basic(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("daily_basic", kwargs)
        return pd.DataFrame()

    def stk_limit(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("stk_limit", kwargs)
        return pd.DataFrame()

    def suspend_d(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("suspend_d", kwargs)
        return pd.DataFrame()

    def dividend(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("dividend", kwargs)
        return pd.DataFrame()

    def index_daily(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_daily", kwargs)
        return pd.DataFrame()

    def index_member_all(self, **kwargs: Any) -> pd.DataFrame:
        self._record_and_check("index_member_all", kwargs)
        return pd.DataFrame()


@pytest.mark.parametrize("vip", [False, True])
def test_financial_requests_explicit_fields_and_persists_both_revision_flags(
    vip: bool, tmp_path: Path
) -> None:
    class ExplicitUpdateFlagClient(FakeFinancialTushareClient):
        def _financial_rows(self, endpoint: str, kwargs: dict[str, Any]) -> pd.DataFrame:
            frame = super()._financial_rows(endpoint, kwargs)
            if "update_flag" not in kwargs.get("fields", "").split(","):
                return frame.drop(columns=["update_flag"], errors="ignore")
            return frame

    original = {
        "ts_code": "600000.SH",
        "end_date": "20240331",
        "ann_date": "20240425",
        "update_flag": 0,
        "roe_waa": 10.0,
    }
    client = ExplicitUpdateFlagClient(
        data={"fina_indicator": [original, dict(original, update_flag=1, roe_waa=12.0)]}
    )
    source = TushareSource(client=client, financial_batch_mode="vip" if vip else "by_symbol")
    period_end = date(2024, 3, 31)
    if vip:
        rows = source.fetch_financial_pit_by_period(period_end)
    else:
        rows = source.fetch_financial_pit_by_symbol("XSHG:600000")

    suffix = "_vip" if vip else ""
    assert {endpoint for endpoint, _ in client.calls} == {
        f"{statement}{suffix}" for statement in _FINANCIAL_ENDPOINT_ALLOWED_KWARGS
    }
    for endpoint, kwargs in client.calls:
        statement = endpoint.removesuffix("_vip")
        requested = kwargs["fields"].split(",")
        expected = {"ts_code", "ann_date", "end_date", "update_flag"} | {
            mapping.source_field
            for mapping in FINANCIAL_PIT_FIELD_MAPPINGS
            if mapping.statement == statement
        }
        if statement != "fina_indicator":
            expected.update(("f_ann_date", "report_type"))
        assert set(requested) == expected
        assert len(requested) == len(expected)

    store = DataStore(tmp_path / "store")
    store.write_canonical("financial_pit", rows, source="tushare")
    stored = store.read_canonical("financial_pit").sort_values("update_flag")
    assert stored["instrument_id"].tolist() == ["XSHG:600000"] * 2
    assert stored["report_period_end"].tolist() == [period_end] * 2
    assert stored["ann_date"].tolist() == [date(2024, 4, 25)] * 2
    assert stored["field"].tolist() == ["roe_wa"] * 2
    assert stored["update_flag"].tolist() == [0, 1]
    assert stored["value"].tolist() == pytest.approx([0.10, 0.12])


def _row(
    df: pd.DataFrame,
    *,
    instrument_id: str,
    report_period_end: date,
    field: str,
    update_flag: int = 0,
    ann_date: date | None = None,
    report_type: str | None = None,
) -> pd.Series:
    mask = (
        (df["instrument_id"] == instrument_id)
        & (df["report_period_end"] == report_period_end)
        & (df["field"] == field)
        & (df["update_flag"] == update_flag)
    )
    if ann_date is not None:
        mask &= df["ann_date"] == ann_date
    if report_type is not None:
        mask &= df["report_type"] == report_type
    sub = df.loc[mask]
    assert len(sub) == 1, (
        f"expected 1 row for {instrument_id}/{report_period_end}/{field}, got {len(sub)}"
    )
    return sub.iloc[0]


def _trade_cal_df(rows: list[tuple[date, bool]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "exchange": ["XSHG"] * len(rows),
            "trade_date": [d for d, _ in rows],
            "is_open": [flag for _, flag in rows],
        }
    )


def _vip_cal_rows_full_week() -> list[tuple[date, bool]]:
    return [
        (date(2024, 4, 22), True),
        (date(2024, 4, 23), True),
        (date(2024, 4, 24), True),
        (date(2024, 4, 25), True),
        (date(2024, 4, 26), True),
        (date(2024, 4, 27), False),
        (date(2024, 4, 28), False),
        (date(2024, 4, 29), True),
        (date(2024, 4, 30), True),
    ]


def _late_income_row(
    ts_code: str, ann_date: str, revenue: float
) -> dict[str, Any]:
    return {
        "ts_code": ts_code,
        "ann_date": ann_date,
        "f_ann_date": ann_date,
        "end_date": "20240331",
        "report_type": "1",
        "update_flag": "0",
        "revenue": revenue,
    }


def _ann_query_dates(calls: list[tuple[str, dict[str, Any]]]) -> set[str]:
    return {
        str(kw["ann_date"])
        for name, kw in calls
        if name == "income_vip" and "ann_date" in kw
    }


def _stock_basic_df(rows: list[tuple[str, str, str]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "instrument_id": [r[0] for r in rows],
            "symbol": [r[0].split(":")[1] for r in rows],
            "exchange": [r[0].split(":")[0] for r in rows],
            "board": ["main"] * len(rows),
            "list_status": [r[1] for r in rows],
            "list_date": [date(1999, 1, 1)] * len(rows),
            "delist_date": [r[2] for r in rows],  # type: ignore[list-item]
        }
    )


def _load_all_run_metas(runs_dir: Path) -> list[RunMeta]:
    metas = [
        RunMeta.model_validate_json(p.read_text(encoding="utf-8"))
        for p in runs_dir.glob("*/run_meta.json")
    ]
    return sorted(metas, key=lambda m: (m.started_at, m.finished_at, m.run_id))


# ---------------------------------------------------------------------------
# Adapter normalization tests
# ---------------------------------------------------------------------------


def test_all_21_field_mappings_units_and_canonical_columns() -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="by_symbol")

    df_600000 = source.fetch_financial_pit_by_symbol("XSHG:600000")
    df_600518 = source.fetch_financial_pit_by_symbol("600518.SH")
    assert list(df_600000.columns) == FINANCIAL_PIT_COLS
    assert list(df_600518.columns) == FINANCIAL_PIT_COLS
    combined = pd.concat([df_600000, df_600518], ignore_index=True)
    assert combined["value"].map(lambda v: isinstance(v, float)).all()
    assert combined["value"].notna().all()
    assert combined["report_period"].dtype.kind in "iu"
    assert all(int(p) % 100 in (1, 2, 3, 4) for p in combined["report_period"])

    # income: 600000 2024Q1 only non-null leaves; 600518 2018A has all 5 income fields
    revenue = _row(
        df_600000,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
    )
    assert revenue["value"] == pytest.approx(12_000_000_000.0)
    assert revenue["metric_kind"] == "flow_ytd"
    assert revenue["statement"] == "income"
    assert revenue["report_type"] == "1"
    assert revenue["report_period"] == 202401
    assert revenue["ann_date"] == date(2024, 4, 30)
    assert revenue["source"] == "tushare"
    for missing in ("oper_cost", "oper_profit"):
        subset = df_600000.loc[
            (df_600000["statement"] == "income")
            & (df_600000["report_period_end"] == date(2024, 3, 31))
            & (df_600000["field"] == missing)
        ]
        assert subset.empty

    income_2018 = df_600518.loc[
        (df_600518["statement"] == "income")
        & (df_600518["report_period_end"] == date(2018, 12, 31))
        & (df_600518["report_type"] == "1")
    ].set_index("field")
    assert set(income_2018.index) == {
        "revenue",
        "oper_cost",
        "oper_profit",
        "net_profit",
        "net_profit_attr",
    }
    assert income_2018.loc["revenue", "value"] == pytest.approx(17_065_000_000.0)
    assert income_2018.loc["oper_cost", "value"] == pytest.approx(10_000_000_000.0)
    assert income_2018.loc["oper_profit", "value"] == pytest.approx(-500_000_000.0)
    assert income_2018.loc["net_profit", "value"] == pytest.approx(-1_000_000_000.0)
    assert income_2018.loc["net_profit_attr", "value"] == pytest.approx(-1_000_000_000.0)
    assert set(income_2018["metric_kind"]) == {"flow_ytd"}

    # balancesheet: all 7 fields
    bs = df_600000.loc[
        (df_600000["statement"] == "balancesheet")
        & (df_600000["report_period_end"] == date(2024, 3, 31))
    ].set_index("field")
    expected_bs = {
        "total_assets": 7_000_000_000.0,
        "total_liab": 3_000_000_000.0,
        "total_equity": 3_500_000_000.0,
        "total_equity_incl_min_int": 4_000_000_000.0,
        "total_cur_assets": 2_000_000_000.0,
        "total_cur_liab": 1_500_000_000.0,
        "money_cap": 800_000_000.0,
    }
    assert set(bs.index) == set(expected_bs)
    for field, expected in expected_bs.items():
        assert bs.loc[field, "value"] == pytest.approx(expected)
        assert bs.loc[field, "metric_kind"] == "stock_point"

    # cashflow: all 3 fields
    cf = df_600000.loc[
        (df_600000["statement"] == "cashflow")
        & (df_600000["report_period_end"] == date(2024, 3, 31))
    ].set_index("field")
    assert set(cf.index) == {"ocf", "icf", "capex"}
    assert cf.loc["ocf", "value"] == pytest.approx(1_500_000_000.0)
    assert cf.loc["icf", "value"] == pytest.approx(-800_000_000.0)
    assert cf.loc["capex", "value"] == pytest.approx(600_000_000.0)
    assert set(cf["metric_kind"]) == {"flow_ytd"}

    # fina_indicator: all 6 mapped fields with ratio * 0.01 (and ignore gross_margin trap)
    fina = df_600000.loc[
        (df_600000["statement"] == "fina_indicator")
        & (df_600000["report_period_end"] == date(2024, 3, 31))
    ].set_index("field")
    assert set(fina.index) == {
        "roe_wa",
        "roa",
        "gross_margin",
        "net_margin",
        "debt_to_assets",
        "net_profit_dedt",
    }
    assert fina.loc["roe_wa", "value"] == pytest.approx(0.105)
    assert fina.loc["roa", "value"] == pytest.approx(0.052)
    assert fina.loc["gross_margin", "value"] == pytest.approx(0.30)
    assert fina.loc["net_margin", "value"] == pytest.approx(0.15)
    assert fina.loc["debt_to_assets", "value"] == pytest.approx(0.40)
    assert fina.loc["net_profit_dedt", "value"] == pytest.approx(2_500_000_000.0)
    assert fina.loc["roe_wa", "metric_kind"] == "ratio"
    assert fina.loc["gross_margin", "value"] != pytest.approx(123_456_789.0)
    assert fina.loc["net_profit_dedt", "metric_kind"] == "flow_ytd"

    # Report period format and standard quarter-ends only
    assert combined["ann_date"].ge(combined["report_period_end"]).all()
    assert set(combined["report_period_end"].map(lambda d: (d.month, d.day))) <= {
        (3, 31),
        (6, 30),
        (9, 30),
        (12, 31),
    }


def test_report_type_priority_update_flag_and_conservative_disclosure_dates() -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    df = pd.concat(
        [
            source.fetch_financial_pit_by_symbol("XSHG:600518"),
            source.fetch_financial_pit_by_symbol("XSHE:002450"),
        ],
        ignore_index=True,
    )

    # 600518 2018A report_type 1/4/5 preserved with distinct disclosure dates
    rt1 = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2018, 12, 31),
        field="revenue",
        report_type="1",
    )
    assert rt1["value"] == pytest.approx(17_065_000_000.0)
    assert rt1["ann_date"] == date(2020, 6, 18)  # max(2019-04-30, 2020-06-18)
    rt4 = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2018, 12, 31),
        field="revenue",
        report_type="4",
    )
    assert rt4["value"] == pytest.approx(17_500_000_000.0)
    assert rt4["ann_date"] == date(2020, 4, 30)
    rt5 = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2018, 12, 31),
        field="revenue",
        report_type="5",
    )
    assert rt5["value"] == pytest.approx(19_356_000_000.0)
    assert rt5["ann_date"] == date(2019, 4, 30)
    assert (
        _row(
            df,
            instrument_id="XSHG:600518",
            report_period_end=date(2018, 12, 31),
            field="oper_profit",
            report_type="5",
        )["value"]
        == pytest.approx(1_358_800_000.0)
    )

    # f_ann_date > ann_date -> max (600518 2020A restatement)
    restated = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2020, 12, 31),
        field="revenue",
        update_flag=1,
    )
    assert restated["ann_date"] == date(2022, 4, 29)
    assert restated["report_type"] == "1"

    # f_ann_date < ann_date -> max still picks later ann_date (no lookahead)
    old = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2006, 12, 31),
        field="revenue",
    )
    assert old["ann_date"] == date(2008, 2, 1)

    # update_flag=0 and update_flag=1 both kept with distinct effective ann_date
    bs0 = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2021, 3, 31),
        field="total_assets",
        update_flag=0,
    )
    assert bs0["value"] == pytest.approx(36_120_000_000.0)
    assert bs0["ann_date"] == date(2021, 4, 30)
    bs1 = _row(
        df,
        instrument_id="XSHG:600518",
        report_period_end=date(2021, 3, 31),
        field="total_assets",
        update_flag=1,
    )
    assert bs1["value"] == pytest.approx(32_789_000_000.0)
    assert bs1["ann_date"] == date(2021, 10, 30)

    # 002450 2018A: rt1 update_flag=1 ann=2019-04-30 f_ann=2021-02-28 -> max 2021-02-28
    z1 = _row(
        df,
        instrument_id="XSHE:002450",
        report_period_end=date(2018, 12, 31),
        field="revenue",
        update_flag=1,
        report_type="1",
    )
    assert z1["value"] == pytest.approx(2_725_300_000.0)
    assert z1["ann_date"] == date(2021, 2, 28)
    assert (
        _row(
            df,
            instrument_id="XSHE:002450",
            report_period_end=date(2018, 12, 31),
            field="revenue",
            report_type="5",
        )["value"]
        == pytest.approx(9_150_300_000.0)
    )
    assert (
        _row(
            df,
            instrument_id="XSHE:002450",
            report_period_end=date(2018, 12, 31),
            field="revenue",
            report_type="4",
        )["ann_date"]
        == date(2021, 2, 28)
    )

    # 002450 2015A: rt=1 vs rt=4 collapse to the same key/effective date -> 4 > 1
    collision = df.loc[
        (df["instrument_id"] == "XSHE:002450")
        & (df["report_period_end"] == date(2015, 12, 31))
        & (df["field"] == "revenue")
        & (df["ann_date"] == date(2021, 2, 28))
        & (df["update_flag"] == 0)
    ]
    assert len(collision) == 1
    assert collision.iloc[0]["report_type"] == "4"
    assert collision.iloc[0]["value"] == pytest.approx(2_479_200_000.0)
    rt5_2015 = _row(
        df,
        instrument_id="XSHE:002450",
        report_period_end=date(2015, 12, 31),
        field="revenue",
        report_type="5",
    )
    assert rt5_2015["value"] == pytest.approx(7_459_400_000.0)
    assert rt5_2015["ann_date"] == date(2016, 4, 25)

    # Canonical PK uniqueness for all emitted rows
    pk_cols = ["instrument_id", "field", "report_period", "ann_date", "update_flag"]
    assert not df.duplicated(subset=pk_cols).any()


def test_same_batch_report_type_collisions_obey_4_1_5_priority() -> None:
    def _income_row(
        *, end_date: str, ann_date: str, report_type: str, revenue: float
    ) -> dict[str, Any]:
        return {
            "ts_code": "600000.SH",
            "ann_date": ann_date,
            "f_ann_date": ann_date,
            "end_date": end_date,
            "report_type": report_type,
            "update_flag": "0",
            "revenue": revenue,
        }

    client = FakeFinancialTushareClient(
        data={
            "income": [
                _income_row(
                    end_date="20240331",
                    ann_date="20240430",
                    report_type="1",
                    revenue=100.0,
                ),
                _income_row(
                    end_date="20240331",
                    ann_date="20240430",
                    report_type="4",
                    revenue=200.0,
                ),
                _income_row(
                    end_date="20240630",
                    ann_date="20240830",
                    report_type="4",
                    revenue=300.0,
                ),
                _income_row(
                    end_date="20240630",
                    ann_date="20240830",
                    report_type="5",
                    revenue=400.0,
                ),
                _income_row(
                    end_date="20240930",
                    ann_date="20241030",
                    report_type="1",
                    revenue=500.0,
                ),
                _income_row(
                    end_date="20240930",
                    ann_date="20241030",
                    report_type="5",
                    revenue=600.0,
                ),
                _income_row(
                    end_date="20241231",
                    ann_date="20250430",
                    report_type="1",
                    revenue=700.0,
                ),
                _income_row(
                    end_date="20241231",
                    ann_date="20250430",
                    report_type="4",
                    revenue=800.0,
                ),
                _income_row(
                    end_date="20241231",
                    ann_date="20250430",
                    report_type="5",
                    revenue=900.0,
                ),
            ]
        }
    )
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    df = source.fetch_financial_pit_by_symbol("XSHG:600000")

    revenue = df.loc[df["field"] == "revenue"]
    assert len(revenue) == 4
    assert not df.duplicated(
        subset=["instrument_id", "field", "report_period", "ann_date", "update_flag"]
    ).any()
    expected = {
        date(2024, 3, 31): ("4", 200.0),
        date(2024, 6, 30): ("4", 300.0),
        date(2024, 9, 30): ("1", 500.0),
        date(2024, 12, 31): ("4", 800.0),
    }
    for period_end, (report_type, value) in expected.items():
        row = revenue.loc[revenue["report_period_end"] == period_end].iloc[0]
        assert row["report_type"] == report_type
        assert row["value"] == pytest.approx(value)


def test_dirty_rows_are_dropped_and_warned_never_fabricated(
    caplog: pytest.LogCaptureFixture,
) -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    with caplog.at_level(logging.WARNING, logger="qw.data.sources.tushare"):
        df = source.fetch_financial_pit_by_symbol("XSHG:600000")

    counts = source.last_financial_pit_dropped_counts
    assert counts["missing_ann_date"] == 2
    assert counts["ann_date_before_period_end"] == 2
    assert counts["non_standard_period"] == 1
    assert counts["b_share"] == 0
    assert counts["invalid_instrument"] == 0
    warning_text = "\n".join(rec.message for rec in caplog.records)
    assert "missing_ann_date=2" in warning_text
    assert "ann_date_before_period_end=2" in warning_text
    assert "non_standard_period=1" in warning_text

    assert not df.loc[df["report_period_end"] == date(2024, 3, 15)].shape[0]
    assert df["ann_date"].notna().all()
    assert df["ann_date"].ge(df["report_period_end"]).all()
    assert df["ann_date"].ne(date(2023, 12, 30)).all()

    # B-share rows are filtered consistently with fetch_stock_basic
    client2 = FakeFinancialTushareClient()
    source2 = TushareSource(client=client2, financial_batch_mode="by_symbol")
    with caplog.at_level(logging.WARNING, logger="qw.data.sources.tushare"):
        b_df = source2.fetch_financial_pit_by_symbol("XSHG:900901")
    assert b_df.empty
    assert list(b_df.columns) == FINANCIAL_PIT_COLS
    assert source2.last_financial_pit_dropped_counts["b_share"] == 1


def test_fina_indicator_duplicate_row_selection_and_nan_skipping() -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    df = source.fetch_financial_pit_by_symbol("XSHG:600518")
    fina = df.loc[
        (df["statement"] == "fina_indicator")
        & (df["report_period_end"] == date(2023, 9, 30))
    ]
    assert fina["update_flag"].tolist() == [0, 0, 0, 0, 0, 0]
    assert set(fina["report_type"]) == {"1"}
    assert set(fina["ann_date"]) == {date(2023, 10, 28)}
    by_field = fina.set_index("field")
    assert by_field.loc["roe_wa", "value"] == pytest.approx(-0.0215)
    assert by_field.loc["roa", "value"] == pytest.approx(0.005)
    assert by_field.loc["gross_margin", "value"] == pytest.approx(0.125)
    assert by_field.loc["net_margin", "value"] == pytest.approx(-0.03)
    assert by_field.loc["debt_to_assets", "value"] == pytest.approx(0.45)
    assert by_field.loc["net_profit_dedt", "value"] == pytest.approx(-313_853_081.39)
    assert len(fina) == 6
    assert df["value"].notna().all()


def test_pagination_limit_100_offset_overlap_dedupe() -> None:
    rows: list[dict[str, Any]] = []
    year = 1930
    sequence = 0
    while sequence < 235:
        for month, day in ((3, 31), (6, 30), (9, 30), (12, 31)):
            if sequence >= 235:
                break
            end = date(year, month, day)
            ann = end + timedelta(days=30)
            rows.append(
                {
                    "ts_code": "600000.SH",
                    "ann_date": ann.strftime("%Y%m%d"),
                    "f_ann_date": ann.strftime("%Y%m%d"),
                    "end_date": end.strftime("%Y%m%d"),
                    "report_type": "1",
                    "update_flag": "0",
                    "revenue": float(sequence),
                }
            )
            sequence += 1
        year += 1

    client = FakeFinancialTushareClient(
        page_cap=100,
        overlap=1,
        data={"income": rows, "balancesheet": [], "cashflow": [], "fina_indicator": []},
    )
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    df = source.fetch_financial_pit_by_symbol("XSHG:600000")
    assert len(df) == 235
    assert df["report_period"].nunique() == 235
    income_calls = [
        kw for name, kw in client.calls if name == "income" and kw.get("report_type") == "1"
    ]
    assert [kw["limit"] for kw in income_calls] == [100, 100, 100]
    assert [kw["offset"] for kw in income_calls] == [0, 100, 200]


def test_resolve_financial_batch_mode_auto_fallback_caching_and_probe() -> None:
    denied_client = FakeFinancialTushareClient(denied_endpoints={"income_vip"})
    auto_source = TushareSource(client=denied_client, financial_batch_mode="auto")
    assert auto_source.resolve_financial_batch_mode() == "by_symbol"
    vip_calls = [c for c in denied_client.calls if c[0] == "income_vip"]
    assert len(vip_calls) == 1
    assert vip_calls[0][1].get("limit") == 1
    # Cached: no additional probe call
    assert auto_source.resolve_financial_batch_mode() == "by_symbol"
    assert len([c for c in denied_client.calls if c[0] == "income_vip"]) == 1

    # probe() notes resolved by_symbol mode and verifies single-stock endpoint
    probe_client = FakeFinancialTushareClient(denied_endpoints={"income_vip"})
    probe_source = TushareSource(
        client=probe_client,
        financial_batch_mode="auto",
        today_fn=lambda: date(2024, 4, 30),
        probe_sample_date=date(2024, 4, 30),
    )
    caps = probe_source.probe()
    assert caps["financial_pit"].status == "verified"
    assert "mode=by_symbol" in caps["financial_pit"].note
    assert len([c for c in probe_client.calls if c[0] == "income_vip"]) == 1
    income_probe = [c for c in probe_client.calls if c[0] == "income"]
    assert income_probe and income_probe[-1][1].get("ts_code") == "600000.SH"

    # VIP allowed via auto: probe notes mode=vip without duplicate VIP probe call
    vip_client = FakeFinancialTushareClient()
    vip_source = TushareSource(
        client=vip_client,
        financial_batch_mode="auto",
        today_fn=lambda: date(2024, 4, 30),
        probe_sample_date=date(2024, 4, 30),
    )
    vip_caps = vip_source.probe()
    assert vip_caps["financial_pit"].status == "verified"
    assert "mode=vip" in vip_caps["financial_pit"].note
    assert len([c for c in vip_client.calls if c[0] == "income_vip"]) == 1

    # Explicit modes are honored without network probing
    explicit_vip_client = FakeFinancialTushareClient()
    explicit_vip = TushareSource(
        client=explicit_vip_client, financial_batch_mode="vip"
    )
    assert explicit_vip.resolve_financial_batch_mode() == "vip"
    assert explicit_vip_client.calls == []
    explicit_sym_client = FakeFinancialTushareClient()
    explicit_sym = TushareSource(
        client=explicit_sym_client, financial_batch_mode="by_symbol"
    )
    assert explicit_sym.resolve_financial_batch_mode() == "by_symbol"
    assert explicit_sym_client.calls == []

    # Transient errors propagate instead of falling back
    error_client = FakeFinancialTushareClient(
        endpoint_errors={"income_vip": ConnectionError("network down")}
    )
    error_source = TushareSource(
        client=error_client,
        financial_batch_mode="auto",
        retry_times=0,
        sleep_fn=lambda _sec: None,
    )
    with pytest.raises(QuantError) as exc_info:
        error_source.resolve_financial_batch_mode()
    assert exc_info.value.code == SOURCE_RATE_LIMITED


# ---------------------------------------------------------------------------
# Sync / update orchestration tests
# ---------------------------------------------------------------------------


def _vip_client_weekend_cal_rows() -> list[tuple[date, bool]]:
    return [
        (date(2024, 4, 25), True),
        (date(2024, 4, 26), True),
        (date(2024, 4, 27), False),
        (date(2024, 4, 28), False),
        (date(2024, 4, 29), True),
    ]


def test_sync_vip_prerolls_two_years_checkpoints_canonical_and_resume(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    report = sync(
        store,
        {"tushare": source},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
    )
    period_keys = [step.checkpoint_key for step in report.steps]
    assert period_keys[0] == "2022-03-31"
    assert "2022-06-30" in period_keys
    assert period_keys[-1] == "2024-03-31"
    assert len(period_keys) == 9  # 2022Q1..Q4 + 2023Q1..Q4 + 2024Q1
    assert store.is_checkpoint_completed("financial_pit", "2022-03-31")
    assert store.is_checkpoint_completed("financial_pit", "2024-03-31")
    assert any(
        name == "income_vip" and kw.get("period") == "20220331"
        for name, kw in client.calls
    )
    canonical = store.read_canonical("financial_pit")
    assert len(canonical) > 0
    assert {
        "XSHG:600000",
        "XSHE:000018",
    } <= set(canonical["instrument_id"])

    # Resume skips every completed period without any additional API calls
    calls_before = len(client.calls)
    report_resume = sync(
        store,
        {"tushare": source},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        resume=True,
    )
    assert len(client.calls) == calls_before
    assert report_resume.resumed_count == 9
    assert report_resume.completed_count == 0


def test_sync_by_symbol_covers_delisted_instruments_subset_and_resume(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()

    # 1. Full stock_basic list (L + delisted D)
    store_full = DataStore(tmp_path / "full", sources_config=cfg)
    store_full.write_canonical(
        "stock_basic",
        _stock_basic_df(
            [
                ("XSHG:600000", "L", None),
                ("XSHG:600111", "D", date(2024, 6, 20)),
            ]
        ),
    )
    client_full = FakeFinancialTushareClient()
    source_full = TushareSource(client=client_full, financial_batch_mode="by_symbol")
    report_full = sync(
        store_full,
        {"tushare": source_full},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
    )
    assert [step.checkpoint_key for step in report_full.steps] == [
        "XSHG:600000:2024-01-01_2024-03-31",
        "XSHG:600111:2024-01-01_2024-03-31",
    ]
    called_codes = {
        kw.get("ts_code") for name, kw in client_full.calls if name == "income"
    }
    assert called_codes == {"600000.SH", "600111.SH"}
    canonical = store_full.read_canonical("financial_pit")
    assert {"XSHG:600000", "XSHG:600111"} <= set(canonical["instrument_id"])

    # 2. --instruments subset
    store_subset = DataStore(tmp_path / "subset", sources_config=cfg)
    client_subset = FakeFinancialTushareClient()
    source_subset = TushareSource(
        client=client_subset, financial_batch_mode="by_symbol"
    )
    report_subset = sync(
        store_subset,
        {"tushare": source_subset},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        instruments=["600000.SH"],
    )
    assert [step.checkpoint_key for step in report_subset.steps] == [
        "XSHG:600000:2024-01-01_2024-03-31"
    ]
    subset_codes = {
        kw.get("ts_code") for name, kw in client_subset.calls if name == "income"
    }
    assert subset_codes == {"600000.SH"}

    # 3. Mid-symbol error then resume skips completed symbols without refetch
    store_resume = DataStore(tmp_path / "resume", sources_config=cfg)
    store_resume.write_canonical(
        "stock_basic",
        _stock_basic_df(
            [
                ("XSHG:600000", "L", None),
                ("XSHG:600111", "D", date(2024, 6, 20)),
            ]
        ),
    )
    client_resume = FakeFinancialTushareClient()
    client_resume.raise_once[("income", "600111.SH")] = "network down"
    source_resume = TushareSource(
        client=client_resume,
        financial_batch_mode="by_symbol",
        retry_times=0,
        sleep_fn=lambda _sec: None,
    )
    with pytest.raises(QuantError):
        sync(
            store_resume,
            {"tushare": source_resume},
            cfg,
            date(2024, 1, 1),
            date(2024, 3, 31),
            datasets=["financial_pit"],
        )
    range_key = "2024-01-01_2024-03-31"
    assert store_resume.is_checkpoint_completed(
        "financial_pit", f"XSHG:600000:{range_key}"
    )
    cp_failed = store_resume.get_checkpoint(
        "financial_pit", f"XSHG:600111:{range_key}"
    )
    assert cp_failed is not None and cp_failed.status == "failed"

    client_resume.calls.clear()
    report_retry = sync(
        store_resume,
        {"tushare": source_resume},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        resume=True,
    )
    retry_codes = {
        kw.get("ts_code") for name, kw in client_resume.calls if name == "income"
    }
    assert "600000.SH" not in retry_codes
    assert "600111.SH" in retry_codes
    statuses = {step.checkpoint_key: step.status for step in report_retry.steps}
    assert statuses[f"XSHG:600000:{range_key}"] == "resumed"
    assert statuses[f"XSHG:600111:{range_key}"] == "completed"


def test_update_vip_weekend_watermark_and_closed_day_explicit(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_client_weekend_cal_rows()))
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    # Friday update fetches previous-open/Friday overlap and sets watermark
    report_fri = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 26),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {"20240425", "20240426"}
    assert report_fri.completed_count == 2
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None
    assert watermark.status == "completed"
    assert watermark.note == "2024-04-26"
    assert store.is_checkpoint_completed("financial_pit", "ann:2024-04-26")
    canonical_fri = store.read_canonical("financial_pit")
    assert "XSHG:600333" in set(canonical_fri["instrument_id"])
    assert "XSHG:600111" not in set(canonical_fri["instrument_id"])

    # Monday update re-fetches the forced Friday-overlap plus uncovered weekend days
    calls_before_monday = len(client.calls)
    report_mon = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    monday_ann_dates = {
        kw["ann_date"]
        for name, kw in client.calls[calls_before_monday:]
        if name == "income_vip" and "ann_date" in kw
    }
    assert monday_ann_dates == {"20240426", "20240427", "20240428", "20240429"}
    monday_statuses = {step.checkpoint_key: step.status for step in report_mon.steps}
    assert monday_statuses == {
        "ann:2024-04-26": "completed",
        "ann:2024-04-27": "completed",
        "ann:2024-04-28": "completed",
        "ann:2024-04-29": "completed",
    }
    assert store.is_checkpoint_completed("financial_pit", "ann:2024-04-27")
    assert store.is_checkpoint_completed("financial_pit", "ann:2024-04-28")
    assert store.is_checkpoint_completed("financial_pit", "ann:2024-04-29")
    watermark_mon = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_mon is not None and watermark_mon.note == "2024-04-29"
    canonical_mon = store.read_canonical("financial_pit")
    assert {"XSHG:600111", "XSHG:600222"} <= set(canonical_mon["instrument_id"])
    assert report_mon.completed_count == 4

    # Closed-day explicit datasets=["financial_pit"] still executes
    store_closed = DataStore(tmp_path / "closed", sources_config=cfg)
    store_closed.write_canonical(
        "trade_cal", _trade_cal_df(_vip_client_weekend_cal_rows())
    )
    source_closed = TushareSource(
        client=FakeFinancialTushareClient(), financial_batch_mode="vip"
    )
    report_closed = update(
        store_closed,
        {"tushare": source_closed},
        cfg,
        date(2024, 4, 27),
        datasets=["financial_pit"],
    )
    assert report_closed.is_trading_day is False
    assert report_closed.completed_count == 2
    assert [step.checkpoint_key for step in report_closed.steps] == [
        "ann:2024-04-26",
        "ann:2024-04-27",
    ]
    assert "XSHG:600111" in set(
        store_closed.read_canonical("financial_pit")["instrument_id"]
    )

    # Financial-only weekend update with no trade_cal and no route raises CFG_INVALID
    no_cal_cfg = SourcesConfig(
        datasets={
            "financial_pit": DatasetRouteConfig(
                primary="tushare", fallback=[], forbid_cross_source_mix=True
            )
        }
    )
    store_nocal = DataStore(tmp_path / "nocal", sources_config=no_cal_cfg)
    source_nocal = TushareSource(
        client=FakeFinancialTushareClient(), financial_batch_mode="vip"
    )
    with pytest.raises(QuantError) as exc_nocal:
        update(
            store_nocal,
            {"tushare": source_nocal},
            no_cal_cfg,
            date(2024, 4, 27),
            datasets=["financial_pit"],
        )
    assert exc_nocal.value.code == CFG_INVALID


def test_update_default_vip_includes_financial_and_by_symbol_skips(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = load_sources_config()
    cal_rows = _vip_client_weekend_cal_rows()

    # VIP default update includes financial_pit automatically
    store_vip = DataStore(tmp_path / "vip", sources_config=cfg)
    store_vip.write_canonical("trade_cal", _trade_cal_df(cal_rows))
    source_vip = TushareSource(
        client=FakeFinancialTushareClient(), financial_batch_mode="vip"
    )
    report_vip = update(
        store_vip,
        {"tushare": source_vip},
        cfg,
        date(2024, 4, 29),
    )
    assert any(step.dataset == "financial_pit" for step in report_vip.steps)
    assert {"XSHG:600111", "XSHG:600222"} <= set(
        store_vip.read_canonical("financial_pit")["instrument_id"]
    )

    # by_symbol default update skips financial_pit with a clear log and no financial calls
    store_sym = DataStore(tmp_path / "sym", sources_config=cfg)
    store_sym.write_canonical("trade_cal", _trade_cal_df(cal_rows))
    client_sym = FakeFinancialTushareClient()
    source_sym = TushareSource(client=client_sym, financial_batch_mode="by_symbol")
    with caplog.at_level(logging.WARNING, logger="qw.data.sync"):
        report_sym = update(
            store_sym,
            {"tushare": source_sym},
            cfg,
            date(2024, 4, 29),
        )
    assert not any(step.dataset == "financial_pit" for step in report_sym.steps)
    financial_endpoints = {
        "income",
        "balancesheet",
        "cashflow",
        "fina_indicator",
    }
    assert not any(name in financial_endpoints for name, _ in client_sym.calls)
    assert store_sym.read_canonical("financial_pit").empty
    log_text = "\n".join(rec.message for rec in caplog.records)
    assert "financial_pit" in log_text
    assert "by_symbol" in log_text

    # Explicit datasets=["financial_pit"] in by_symbol mode fetches only requested subset
    store_explicit = DataStore(tmp_path / "explicit", sources_config=cfg)
    store_explicit.write_canonical("trade_cal", _trade_cal_df(cal_rows))
    client_explicit = FakeFinancialTushareClient()
    source_explicit = TushareSource(
        client=client_explicit, financial_batch_mode="by_symbol"
    )
    report_explicit = update(
        store_explicit,
        {"tushare": source_explicit},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
        instruments=["600000.SH"],
    )
    assert [step.checkpoint_key for step in report_explicit.steps] == ["XSHG:600000"]
    assert "XSHG:600000" in set(
        store_explicit.read_canonical("financial_pit")["instrument_id"]
    )


class _StructuredFinancialSource:
    def __init__(
        self,
        *,
        name: str = "tushare",
        mode: str = "vip",
        on_resolve: Callable[[], None] | None = None,
    ) -> None:
        self.name = name
        self.mode = mode
        self.on_resolve = on_resolve
        self.resolve_calls = 0
        self.period_calls: list[date] = []
        self.ann_calls: list[date] = []
        self.symbol_calls: list[str] = []

    def resolve_financial_batch_mode(self) -> str:
        self.resolve_calls += 1
        if self.on_resolve is not None:
            self.on_resolve()
        return self.mode

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        self.period_calls.append(period)
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        self.ann_calls.append(ann_date)
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        self.symbol_calls.append(instrument_id)
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)


def _financial_only_config() -> SourcesConfig:
    return SourcesConfig(
        datasets={
            "financial_pit": DatasetRouteConfig(
                primary="tushare", fallback=[], forbid_cross_source_mix=True
            )
        }
    )


def test_financial_sync_revalidates_adapter_name_before_resume(
    tmp_path: Path,
) -> None:
    cfg = _financial_only_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    checkpoint_key = "XSHG:600000:2024-01-01_2024-03-31"
    store.record_checkpoint(
        "financial_pit",
        checkpoint_key,
        status="completed",
        source="tushare",
        row_count=0,
    )
    source = _StructuredFinancialSource(name="not_tushare", mode="by_symbol")

    with pytest.raises(QuantError) as exc_info:
        sync(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            date(2024, 1, 1),
            date(2024, 3, 31),
            datasets=["financial_pit"],
            instruments=["600000.SH"],
        )

    assert exc_info.value.code == SOURCE_UNSUPPORTED
    assert source.resolve_calls == 0
    assert source.symbol_calls == []
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()


def test_financial_sync_revalidates_mutated_route_before_resume(
    tmp_path: Path,
) -> None:
    cfg = _financial_only_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    checkpoint_key = "XSHG:600000:2024-01-01_2024-03-31"
    store.record_checkpoint(
        "financial_pit",
        checkpoint_key,
        status="completed",
        source="tushare",
        row_count=0,
    )
    cfg.datasets["financial_pit"].fallback.append("akshare")
    source = _StructuredFinancialSource(mode="by_symbol")

    with pytest.raises(QuantError) as exc_info:
        sync(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            date(2024, 1, 1),
            date(2024, 3, 31),
            datasets=["financial_pit"],
            instruments=["600000.SH"],
        )

    assert exc_info.value.code == CFG_INVALID
    assert source.resolve_calls == 0
    assert source.symbol_calls == []
    assert not list(store.raw_dir.rglob("*.parquet"))


@pytest.mark.parametrize("mode", ["vip", "by_symbol"])
def test_structured_financial_fake_completes_and_resumes(
    tmp_path: Path,
    mode: str,
) -> None:
    cfg = _financial_only_config()
    store = DataStore(tmp_path / mode, sources_config=cfg)
    source = _StructuredFinancialSource(mode=mode)

    report = sync(
        store,
        {"tushare": source},  # type: ignore[dict-item]
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        instruments=["600000.SH"] if mode == "by_symbol" else None,
    )

    assert source.resolve_calls == 1
    if mode == "vip":
        assert len(source.period_calls) == 9
        assert report.completed_count == 9
        assert report.steps[0].status == "completed"
    else:
        assert source.symbol_calls == ["XSHG:600000"]
        assert [step.status for step in report.steps] == ["completed"]
    assert not store.canonical_path("financial_pit").exists()
    assert list(store.raw_dir.rglob("*.parquet"))

    resumed = sync(
        store,
        {"tushare": source},  # type: ignore[dict-item]
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        instruments=["600000.SH"] if mode == "by_symbol" else None,
    )
    assert source.resolve_calls == 2
    assert resumed.resumed_count == len(report.steps)
    assert all(step.status == "resumed" for step in resumed.steps)


@pytest.mark.parametrize("mode", ["vip", "by_symbol"])
def test_structured_financial_fake_update_paths_resolve_mode_once(
    tmp_path: Path,
    mode: str,
) -> None:
    cfg = _financial_only_config()
    store = DataStore(tmp_path / mode, sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    source = _StructuredFinancialSource(mode=mode)

    report = update(
        store,
        {"tushare": source},  # type: ignore[dict-item]
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
        instruments=["600000.SH"] if mode == "by_symbol" else None,
    )

    assert source.resolve_calls == 1
    if mode == "vip":
        assert source.ann_calls == [
            date(2024, 4, 26),
            date(2024, 4, 27),
            date(2024, 4, 28),
            date(2024, 4, 29),
        ]
        assert report.completed_count == 4
    else:
        assert source.symbol_calls == ["XSHG:600000"]
        assert report.completed_count == 1


def test_financial_update_revalidates_config_mutated_during_mode_resolution(
    tmp_path: Path,
) -> None:
    cfg = _financial_only_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    source = _StructuredFinancialSource(
        on_resolve=lambda: cfg.datasets["financial_pit"].fallback.append("akshare")
    )

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )

    assert exc_info.value.code == CFG_INVALID
    assert source.resolve_calls == 1
    assert source.ann_calls == []
    assert not list((store.raw_dir / "tushare" / "financial_pit").rglob("*.parquet"))


def test_financial_sync_wraps_config_model_dump_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _financial_only_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    source = _StructuredFinancialSource()

    def _fail_dump(self: SourcesConfig) -> dict[str, Any]:
        raise RuntimeError("dump failed")

    monkeypatch.setattr(SourcesConfig, "model_dump", _fail_dump)
    with pytest.raises(QuantError) as exc_info:
        sync(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            date(2024, 1, 1),
            date(2024, 3, 31),
            datasets=["financial_pit"],
        )

    assert exc_info.value.code == CFG_INVALID
    assert "dump failed" in exc_info.value.message
    assert source.resolve_calls == 0


@pytest.mark.parametrize("operation", ["default", "sync", "update"])
def test_invalid_resolved_financial_mode_fails_without_writes(
    tmp_path: Path,
    operation: str,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / operation, sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    source = _StructuredFinancialSource(mode="bogus")

    with pytest.raises(QuantError) as exc_info:
        if operation == "sync":
            sync(
                store,
                {"tushare": source},  # type: ignore[dict-item]
                cfg,
                target,
                target,
                datasets=["financial_pit"],
            )
        else:
            update(
                store,
                {"tushare": source},  # type: ignore[dict-item]
                cfg,
                target,
                datasets=None if operation == "default" else ["financial_pit"],
            )

    assert exc_info.value.code == CFG_INVALID
    assert source.resolve_calls == 1
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()


def test_financial_sync_on_single_closed_natural_day_still_fetches(
    tmp_path: Path,
) -> None:
    closed_sunday = date(2024, 3, 31)
    assert closed_sunday.weekday() == 6
    cfg = _financial_only_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    source = _StructuredFinancialSource()

    report = sync(
        store,
        {"tushare": source},  # type: ignore[dict-item]
        cfg,
        closed_sunday,
        closed_sunday,
        datasets=["financial_pit"],
    )

    assert source.resolve_calls == 1
    assert len(source.period_calls) == 9
    assert source.period_calls[-1] == closed_sunday
    assert report.completed_count == 9


class _MarketCalendarSource:
    name = "tushare"

    def __init__(self, trade_date: date) -> None:
        self.trade_date = trade_date
        self.daily_calls = 0

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        return _trade_cal_df([(self.trade_date, True)])

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        self.daily_calls += 1
        return pd.DataFrame(
            {
                "trade_date": [trade_date],
                "instrument_id": ["XSHG:600000"],
                "open": [10.0],
                "high": [10.0],
                "low": [10.0],
                "close": [10.0],
                "pre_close": [10.0],
                "volume_shares": [100],
                "turnover_cny": [1000.0],
            }
        )


class _ProbeFailureSource(_MarketCalendarSource):
    def __init__(self, trade_date: date, error: Exception) -> None:
        super().__init__(trade_date)
        self.error = error

    def resolve_financial_batch_mode(self) -> str:
        raise self.error

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame(columns=FINANCIAL_PIT_COLS)


def _market_and_financial_config() -> SourcesConfig:
    return SourcesConfig(
        datasets={
            "trade_cal": DatasetRouteConfig(primary="tushare"),
            "daily": DatasetRouteConfig(primary="tushare"),
            "financial_pit": DatasetRouteConfig(
                primary="tushare", fallback=[], forbid_cross_source_mix=True
            ),
        }
    )


def test_default_update_calendar_write_is_the_only_identity_failure_exception(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    default_store = DataStore(tmp_path / "default", sources_config=cfg)
    default_source = _MarketCalendarSource(target)

    with pytest.raises(QuantError) as default_exc:
        update(
            default_store,
            {"tushare": default_source},  # type: ignore[dict-item]
            cfg,
            target,
        )

    assert default_exc.value.code == SOURCE_UNSUPPORTED
    assert default_store.read_canonical("trade_cal")["trade_date"].tolist() == [target]
    assert {
        path.relative_to(default_store.raw_dir).parts[1]
        for path in default_store.raw_dir.rglob("*.parquet")
    } == {"trade_cal"}
    assert {
        path.relative_to(default_store.canonical_dir).parts[0]
        for path in default_store.canonical_dir.rglob("*.parquet")
    } == {"trade_cal.parquet", "canonical_generations.parquet"}
    assert not default_store.canonical_path("daily").exists()
    assert not default_store.canonical_path("financial_pit").exists()
    assert default_source.daily_calls == 0

    explicit_store = DataStore(tmp_path / "explicit", sources_config=cfg)
    explicit_source = _MarketCalendarSource(target)
    with pytest.raises(QuantError) as explicit_exc:
        update(
            explicit_store,
            {"tushare": explicit_source},  # type: ignore[dict-item]
            cfg,
            target,
            datasets=["trade_cal", "daily", "financial_pit"],
        )

    assert explicit_exc.value.code == SOURCE_UNSUPPORTED
    assert not list(explicit_store.canonical_dir.rglob("*.parquet"))
    assert not explicit_store.canonical_path("trade_cal").exists()
    assert not explicit_store.canonical_path("daily").exists()
    assert not explicit_store.canonical_path("financial_pit").exists()
    assert not list(explicit_store.raw_dir.rglob("*.parquet"))
    assert explicit_source.daily_calls == 0


def test_default_update_metadata_refresh_does_not_widen_calendar_exception(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    source = _MarketCalendarSource(target)
    raw_before = set(store.raw_dir.rglob("*.parquet"))

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            target,
            refresh_metadata=True,
        )

    assert exc_info.value.code == SOURCE_UNSUPPORTED
    assert set(store.raw_dir.rglob("*.parquet")) == raw_before
    assert source.daily_calls == 0


@pytest.mark.parametrize(
    "error",
    [
        QuantError(SOURCE_RATE_LIMITED, "probe rate limited"),
        QuantError(SOURCE_UNSUPPORTED, "structured probe unsupported"),
        QuantError(DATA_QUALITY_BLOCKER, "probe data integrity failure"),
        QuantError(CFG_INVALID, "probe config failure"),
        RuntimeError("offline probe failure"),
    ],
)
def test_default_update_financial_probe_errors_precede_market_writes(
    tmp_path: Path,
    error: Exception,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    source = _ProbeFailureSource(target, error)

    with pytest.raises(type(error)) as exc_info:
        update(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            target,
        )

    assert exc_info.value is error
    assert source.daily_calls == 0
    assert not store.canonical_path("daily").exists()
    assert not store.canonical_path("financial_pit").exists()


@pytest.mark.parametrize("operation", ["sync", "update"])
@pytest.mark.parametrize(
    "error",
    [
        QuantError(SOURCE_RATE_LIMITED, "explicit probe rate limited"),
        QuantError(DATA_QUALITY_BLOCKER, "explicit probe integrity failure"),
        QuantError(CFG_INVALID, "explicit probe config failure"),
    ],
)
def test_explicit_financial_probe_errors_ignore_missing_policy(
    tmp_path: Path,
    operation: str,
    error: QuantError,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    cfg.datasets["financial_pit"].missing_policy = "derive_in_backtest"
    store = DataStore(tmp_path / operation, sources_config=cfg)
    source = _ProbeFailureSource(target, error)

    with pytest.raises(QuantError) as exc_info:
        if operation == "sync":
            sync(
                store,
                {"tushare": source},  # type: ignore[dict-item]
                cfg,
                target,
                target,
                datasets=["financial_pit"],
            )
        else:
            update(
                store,
                {"tushare": source},  # type: ignore[dict-item]
                cfg,
                target,
                datasets=["financial_pit"],
            )

    assert exc_info.value is error
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not list(store.canonical_dir.rglob("*.parquet"))


def test_financial_only_probe_failure_with_missing_calendar_has_zero_writes(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    error = QuantError(SOURCE_RATE_LIMITED, "probe rate limited")
    source = _ProbeFailureSource(target, error)

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            target,
            datasets=["financial_pit"],
        )

    assert exc_info.value is error
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("trade_cal").exists()
    assert not store.canonical_path("financial_pit").exists()


def test_closed_updates_do_not_probe_or_require_default_financial_adapter(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 27)
    cfg = _market_and_financial_config()

    default_store = DataStore(tmp_path / "default", sources_config=cfg)
    default_store.write_canonical("trade_cal", _trade_cal_df([(target, False)]))
    default_source = _MarketCalendarSource(target)
    default_report = update(
        default_store,
        {"tushare": default_source},  # type: ignore[dict-item]
        cfg,
        target,
    )
    assert default_report.steps == []
    assert default_source.daily_calls == 0

    explicit_store = DataStore(tmp_path / "explicit", sources_config=cfg)
    explicit_store.write_canonical("trade_cal", _trade_cal_df([(target, False)]))
    explicit_source = _StructuredFinancialSource()
    explicit_report = update(
        explicit_store,
        {"tushare": explicit_source},  # type: ignore[dict-item]
        cfg,
        target,
        datasets=["daily", "financial_pit"],
    )
    assert explicit_report.steps == []
    assert explicit_source.resolve_calls == 0
    assert not explicit_store.canonical_path("daily").exists()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("primary", "akshare"),
        ("primary", "unknown"),
        ("primary", {"name": "tushare"}),
        ("fallback", ["akshare"]),
        ("forbid_cross_source_mix", False),
        ("financial_batch_mode", "bogus"),
    ],
)
def test_default_closed_update_rejects_mutated_financial_config(
    tmp_path: Path,
    field: str,
    value: Any,
) -> None:
    target = date(2024, 4, 27)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, False)]))
    if field == "financial_batch_mode":
        setattr(cfg.tushare, field, value)
    else:
        setattr(cfg.datasets["financial_pit"], field, value)
    source = _StructuredFinancialSource()

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            target,
        )

    assert exc_info.value.code == CFG_INVALID
    assert source.resolve_calls == 0
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()


def _market_only_config() -> SourcesConfig:
    return SourcesConfig(
        datasets={
            "trade_cal": DatasetRouteConfig(primary="tushare"),
            "daily": DatasetRouteConfig(primary="tushare"),
        }
    )


def test_omitted_financial_route_default_update_runs_market_without_probe(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_only_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    source = _ProbeFailureSource(
        target, QuantError(SOURCE_RATE_LIMITED, "must not probe")
    )

    report = update(
        store,
        {"tushare": source},  # type: ignore[dict-item]
        cfg,
        target,
    )

    assert [step.dataset for step in report.steps] == ["daily"]
    assert report.steps[0].status == "completed"
    assert not store.canonical_path("financial_pit").exists()


@pytest.mark.parametrize("operation", ["sync", "update"])
def test_omitted_financial_route_explicit_request_fails_without_writes(
    tmp_path: Path,
    operation: str,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_only_config()
    store = DataStore(tmp_path / operation, sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    source = _StructuredFinancialSource()

    with pytest.raises(QuantError) as exc_info:
        if operation == "sync":
            sync(
                store,
                {"tushare": source},  # type: ignore[dict-item]
                cfg,
                target,
                target,
                datasets=["financial_pit"],
            )
        else:
            update(
                store,
                {"tushare": source},  # type: ignore[dict-item]
                cfg,
                target,
                datasets=["financial_pit"],
            )

    assert exc_info.value.code == CFG_INVALID
    assert source.resolve_calls == 0
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()


@pytest.mark.parametrize("operation", ["default", "sync", "update"])
def test_missing_financial_adapter_is_source_unsupported_before_writes(
    tmp_path: Path,
    operation: str,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / operation, sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))

    with pytest.raises(QuantError) as exc_info:
        if operation == "sync":
            sync(
                store,
                {},
                cfg,
                target,
                target,
                datasets=["financial_pit"],
            )
        else:
            update(
                store,
                {},
                cfg,
                target,
                datasets=None if operation == "default" else ["financial_pit"],
            )

    assert exc_info.value.code == SOURCE_UNSUPPORTED
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("daily").exists()
    assert not store.canonical_path("financial_pit").exists()


def test_explicit_mixed_closed_update_rejects_wrong_adapter_before_skip(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 27)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, False)]))
    source = _StructuredFinancialSource(name="wrong")

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},  # type: ignore[dict-item]
            cfg,
            target,
            datasets=["daily", "financial_pit"],
        )

    assert exc_info.value.code == SOURCE_UNSUPPORTED
    assert source.resolve_calls == 0
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()


def test_explicit_market_only_update_never_checks_financial_adapter(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    source = _MarketCalendarSource(target)

    report = update(
        store,
        {"tushare": source},  # type: ignore[dict-item]
        cfg,
        target,
        datasets=["daily"],
    )

    assert [step.dataset for step in report.steps] == ["daily"]
    assert source.daily_calls == 1
    assert not list((store.raw_dir / "tushare" / "financial_pit").rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()


@pytest.mark.parametrize(
    "probe_error",
    [
        RuntimeError("permission denied: no access"),
        QuantError(SOURCE_UNSUPPORTED, "VIP endpoint unsupported"),
    ],
)
def test_auto_probe_fallback_runs_default_and_explicit_by_symbol_paths(
    tmp_path: Path,
    probe_error: Exception,
) -> None:
    target = date(2024, 4, 29)
    cfg = _market_and_financial_config()

    default_store = DataStore(tmp_path / "default", sources_config=cfg)
    default_store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    default_client = FakeFinancialTushareClient(
        endpoint_errors={"income_vip": probe_error}
    )
    default_source = TushareSource(
        client=default_client, financial_batch_mode="auto", retry_times=0
    )
    default_report = update(
        default_store,
        {"tushare": default_source},
        cfg,
        target,
    )
    assert [step.dataset for step in default_report.steps] == ["daily"]
    assert len([c for c in default_client.calls if c[0] == "income_vip"]) == 1
    assert not any(
        name in _FINANCIAL_ENDPOINT_NAMES and name != "income_vip"
        for name, _ in default_client.calls
    )
    assert not default_store.canonical_path("financial_pit").exists()

    explicit_store = DataStore(tmp_path / "explicit", sources_config=cfg)
    explicit_store.write_canonical("trade_cal", _trade_cal_df([(target, True)]))
    explicit_client = FakeFinancialTushareClient(
        endpoint_errors={"income_vip": probe_error}
    )
    explicit_source = TushareSource(
        client=explicit_client, financial_batch_mode="auto", retry_times=0
    )
    explicit_report = update(
        explicit_store,
        {"tushare": explicit_source},
        cfg,
        target,
        datasets=["financial_pit"],
        instruments=["600000.SH"],
    )
    assert [step.status for step in explicit_report.steps] == ["completed"]
    assert explicit_report.steps[0].checkpoint_key == "XSHG:600000"
    assert len([c for c in explicit_client.calls if c[0] == "income_vip"]) == 1
    assert any(name == "income" for name, _ in explicit_client.calls)
    assert "XSHG:600000" in set(
        explicit_store.read_canonical("financial_pit")["instrument_id"]
    )


def test_akshare_and_market_only_source_financial_pit_raise_source_unsupported(
    tmp_path: Path,
) -> None:
    ak = AKShareSource()
    with pytest.raises(QuantError) as exc_resolve:
        ak.resolve_financial_batch_mode()
    assert exc_resolve.value.code == SOURCE_UNSUPPORTED
    with pytest.raises(QuantError) as exc_period:
        ak.fetch_financial_pit_by_period(date(2024, 3, 31))
    assert exc_period.value.code == SOURCE_UNSUPPORTED
    with pytest.raises(QuantError) as exc_ann:
        ak.fetch_financial_pit_by_ann_date(date(2024, 4, 30))
    assert exc_ann.value.code == SOURCE_UNSUPPORTED
    with pytest.raises(QuantError) as exc_symbol:
        ak.fetch_financial_pit_by_symbol("XSHG:600000")
    assert exc_symbol.value.code == SOURCE_UNSUPPORTED

    class _MarketOnlySource:
        name = "tushare"

    cfg = _financial_only_config()
    store = DataStore(tmp_path / "market_only", sources_config=cfg)
    with pytest.raises(QuantError) as exc_market_only:
        sync(
            store,
            {"tushare": _MarketOnlySource()},  # type: ignore[dict-item]
            cfg,
            date(2024, 1, 1),
            date(2024, 3, 31),
            datasets=["financial_pit"],
        )
    assert exc_market_only.value.code == SOURCE_UNSUPPORTED


def test_vip_pagination_overlap_dedupe_and_duplicate_page_guard() -> None:
    rows: list[dict[str, Any]] = []
    for idx in range(235):
        rows.append(
            {
                "ts_code": f"{600000 + idx}.SH",
                "ann_date": "20240430",
                "f_ann_date": "20240430",
                "end_date": "20240331",
                "report_type": "1",
                "update_flag": "0",
                "revenue": float(idx),
            }
        )
    client = FakeFinancialTushareClient(
        page_cap=100,
        overlap=1,
        data={"income": rows, "balancesheet": [], "cashflow": [], "fina_indicator": []},
    )
    source = TushareSource(client=client, financial_batch_mode="vip")
    df = source.fetch_financial_pit_by_period(date(2024, 3, 31))
    assert len(df) == 235
    assert df["instrument_id"].nunique() == 235
    vip_calls = [
        kw
        for name, kw in client.calls
        if name == "income_vip" and kw.get("report_type") == "1"
    ]
    assert [kw["limit"] for kw in vip_calls] == [100, 100, 100]
    assert [kw["offset"] for kw in vip_calls] == [0, 100, 200]

    class OffsetIgnoredVipClient(FakeFinancialTushareClient):
        def income_vip(self, **kwargs: Any) -> pd.DataFrame:
            self.calls.append(("income_vip", dict(kwargs)))
            if str(kwargs.get("report_type")) != "1":
                return pd.DataFrame()
            return pd.DataFrame(rows[:100])

    guard_client = OffsetIgnoredVipClient(
        data={"income": [], "balancesheet": [], "cashflow": [], "fina_indicator": []}
    )
    guard_source = TushareSource(client=guard_client, financial_batch_mode="vip")
    with pytest.raises(QuantError) as exc_guard:
        guard_source.fetch_financial_pit_by_period(date(2024, 3, 31))
    assert exc_guard.value.code == SOURCE_UNSUPPORTED


def test_fina_update_flag_presence_and_order_independent_dedupe() -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    absent_df = source.fetch_financial_pit_by_symbol("XSHG:600518")
    fina_absent = absent_df.loc[absent_df["statement"] == "fina_indicator"]
    assert set(fina_absent["update_flag"]) == {0}

    present_df = source.fetch_financial_pit_by_symbol("XSHG:600222")
    fina_present = present_df.loc[present_df["statement"] == "fina_indicator"]
    assert set(fina_present["update_flag"]) == {0, 1}
    by_key = fina_present.set_index(["update_flag", "field"])
    assert by_key.loc[(0, "roe_wa"), "value"] == pytest.approx(0.05)
    assert by_key.loc[(1, "roe_wa"), "value"] == pytest.approx(0.06)
    assert len(fina_present) == 12  # both full PK revisions preserved

    def _fina_row(roe: float) -> dict[str, Any]:
        return {
            "ts_code": "600000.SH",
            "ann_date": "20240430",
            "end_date": "20240331",
            "roe_waa": roe,
            "roa": 1.0,
            "grossprofit_margin": 1.0,
            "netprofit_margin": 1.0,
            "debt_to_assets": 1.0,
            "profit_dedt": 1.0,
        }

    expected_details = {
        "instrument_id": "XSHG:600000",
        "field": "roe_wa",
        "report_period": 202401,
        "ann_date": "2024-04-30",
        "update_flag": 0,
        "report_type": "1",
        "conflicting_values": [0.01, 0.02],
    }
    for order in ([_fina_row(1.0), _fina_row(2.0)], [_fina_row(2.0), _fina_row(1.0)]):
        tie_client = FakeFinancialTushareClient(
            data={
                "income": [],
                "balancesheet": [],
                "cashflow": [],
                "fina_indicator": order,
            }
        )
        tie_source = TushareSource(client=tie_client, financial_batch_mode="by_symbol")
        with pytest.raises(QuantError) as exc_info:
            tie_source.fetch_financial_pit_by_symbol("XSHG:600000")
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details == expected_details


def test_store_cross_batch_report_type_priority_never_downgrades(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()

    def _fin_row(report_type: str, value: float) -> dict[str, Any]:
        return {
            "instrument_id": "XSHG:600000",
            "report_period_end": date(2024, 3, 31),
            "report_period": 202401,
            "ann_date": date(2024, 4, 30),
            "update_flag": 0,
            "report_type": report_type,
            "statement": "income",
            "field": "revenue",
            "metric_kind": "flow_ytd",
            "value": value,
            "source": "tushare",
        }

    store_down = DataStore(tmp_path / "downgrade", sources_config=cfg)
    res_first = store_down.write_canonical(
        "financial_pit", pd.DataFrame([_fin_row("4", 100.0)])
    )
    assert res_first.inserted_rows == 1
    res_lower = store_down.write_canonical(
        "financial_pit", pd.DataFrame([_fin_row("1", 200.0)])
    )
    assert res_lower.inserted_rows == 0
    assert res_lower.updated_rows == 0
    assert res_lower.skipped_existing_rows == 1
    out_down = store_down.read_canonical("financial_pit")
    assert len(out_down) == 1
    assert out_down.iloc[0]["report_type"] == "4"
    assert out_down.iloc[0]["value"] == pytest.approx(100.0)
    assert store_down.read_revisions_log(dataset="financial_pit").empty

    store_up = DataStore(tmp_path / "upgrade", sources_config=cfg)
    store_up.write_canonical("financial_pit", pd.DataFrame([_fin_row("1", 100.0)]))
    res_higher = store_up.write_canonical(
        "financial_pit", pd.DataFrame([_fin_row("4", 200.0)])
    )
    assert res_higher.updated_rows == 1
    out_up = store_up.read_canonical("financial_pit")
    assert out_up.iloc[0]["report_type"] == "4"
    assert out_up.iloc[0]["value"] == pytest.approx(200.0)
    assert not store_up.read_revisions_log(dataset="financial_pit").empty


def test_sync_by_symbol_range_scoping_and_update_bounds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "range", sources_config=cfg)
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    calls: list[tuple[str, date | None, date | None]] = []
    original = source.fetch_financial_pit_by_symbol

    def _spy(
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        calls.append((instrument_id, start, end))
        return original(instrument_id, start=start, end=end)

    monkeypatch.setattr(source, "fetch_financial_pit_by_symbol", _spy)
    report1 = sync(
        store,
        {"tushare": source},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        instruments=["XSHG:600000"],
    )
    assert calls == [("XSHG:600000", date(2024, 1, 1), date(2024, 3, 31))]
    assert report1.completed_count == 1

    calls.clear()
    report2 = sync(
        store,
        {"tushare": source},
        cfg,
        date(2024, 1, 1),
        date(2024, 6, 30),
        datasets=["financial_pit"],
        instruments=["XSHG:600000"],
        resume=True,
    )
    assert calls == [("XSHG:600000", date(2024, 1, 1), date(2024, 6, 30))]
    assert report2.resumed_count == 0
    assert report2.completed_count == 1
    assert report2.steps[0].checkpoint_key == "XSHG:600000:2024-01-01_2024-06-30"

    store.write_canonical("trade_cal", _trade_cal_df(_vip_client_weekend_cal_rows()))
    calls.clear()
    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
        instruments=["XSHG:600000"],
    )
    assert calls == [("XSHG:600000", None, date(2024, 4, 29))]


def test_update_vip_cold_start_lookback_refreshes_trade_cal(tmp_path: Path) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "cold", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(date(2024, 4, 29), True)]))
    client = FakeFinancialTushareClient()
    client.trade_cal_rows = [
        {"exchange": "SSE", "cal_date": "20240426", "is_open": 1},
        {"exchange": "SSE", "cal_date": "20240427", "is_open": 0},
        {"exchange": "SSE", "cal_date": "20240428", "is_open": 0},
        {"exchange": "SSE", "cal_date": "20240429", "is_open": 1},
    ]
    source = TushareSource(client=client, financial_batch_mode="vip")
    report = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert report.is_trading_day is True
    lookback_calls = [kw for name, kw in client.calls if name == "trade_cal"]
    assert lookback_calls
    assert lookback_calls[0]["start_date"] == "20240315"
    assert lookback_calls[0]["end_date"] == "20240429"
    ann_dates = {
        kw["ann_date"]
        for name, kw in client.calls
        if name == "income_vip" and "ann_date" in kw
    }
    assert ann_dates == {"20240426", "20240427", "20240428", "20240429"}
    canonical = store.read_canonical("financial_pit")
    assert {"XSHG:600111", "XSHG:600222", "XSHG:600333"} <= set(
        canonical["instrument_id"]
    )
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None and watermark.note == "2024-04-29"


def test_update_vip_first_monday_after_period_sync_fetches_friday_overlap_late_row(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    # Historical period sync writes completed period checkpoints but no watermark.
    sync(
        store,
        {"tushare": source},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
    )
    assert store.is_checkpoint_completed("financial_pit", "2024-03-31")
    assert store.get_checkpoint("financial_pit", "vip_ann_watermark") is None
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))

    client.add_financial_row(
        "income", _late_income_row("601999.SH", "20240426", 777000.0)
    )
    client.calls.clear()

    report = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }
    assert [step.checkpoint_key for step in report.steps] == [
        "ann:2024-04-26",
        "ann:2024-04-27",
        "ann:2024-04-28",
        "ann:2024-04-29",
    ]
    assert all(step.status == "completed" for step in report.steps)
    canonical = store.read_canonical("financial_pit")
    late = canonical.loc[
        (canonical["instrument_id"] == "XSHG:601999")
        & (canonical["field"] == "revenue")
    ]
    assert len(late) == 1
    assert late.iloc[0]["ann_date"] == date(2024, 4, 26)
    assert late.iloc[0]["value"] == pytest.approx(777000.0)
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None and watermark.note == "2024-04-29"


def test_update_vip_saturday_watermark_still_refetches_friday_late_row(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 26),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {"20240425", "20240426"}
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None and watermark.note == "2024-04-26"

    client.calls.clear()
    report_sat = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 27),
        datasets=["financial_pit"],
    )
    assert report_sat.is_trading_day is False
    assert _ann_query_dates(client.calls) == {"20240426", "20240427"}
    watermark_sat = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_sat is not None and watermark_sat.note == "2024-04-27"

    # Late Friday announcement appears only after Saturday's closed-day update.
    client.add_financial_row(
        "income", _late_income_row("601998.SH", "20240426", 888000.0)
    )
    client.calls.clear()
    report_mon = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }
    statuses = {step.checkpoint_key: step.status for step in report_mon.steps}
    assert statuses == {
        "ann:2024-04-26": "completed",
        "ann:2024-04-27": "completed",
        "ann:2024-04-28": "completed",
        "ann:2024-04-29": "completed",
    }
    canonical = store.read_canonical("financial_pit")
    late = canonical.loc[
        (canonical["instrument_id"] == "XSHG:601998")
        & (canonical["field"] == "revenue")
    ]
    assert len(late) == 1
    assert late.iloc[0]["ann_date"] == date(2024, 4, 26)
    assert late.iloc[0]["value"] == pytest.approx(888000.0)
    watermark_mon = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_mon is not None and watermark_mon.note == "2024-04-29"


def test_update_vip_same_day_repeat_refetches_overlap_without_duplicate_pks(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    canonical_before = store.read_canonical("financial_pit")
    assert _ann_query_dates(client.calls) == {
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }

    client.calls.clear()
    report_repeat = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }
    assert [step.checkpoint_key for step in report_repeat.steps] == [
        "ann:2024-04-26",
        "ann:2024-04-27",
        "ann:2024-04-28",
        "ann:2024-04-29",
    ]
    assert all(step.status == "completed" for step in report_repeat.steps)
    canonical_after = store.read_canonical("financial_pit")
    pk_cols = ["instrument_id", "field", "report_period", "ann_date", "update_flag"]
    assert not canonical_after.duplicated(subset=pk_cols).any()
    assert len(canonical_after) == len(canonical_before)


def test_update_vip_failed_required_day_keeps_watermark_then_retry_succeeds(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient()
    source = TushareSource(
        client=client,
        financial_batch_mode="vip",
        retry_times=0,
        sleep_fn=lambda _sec: None,
    )
    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 26),
        datasets=["financial_pit"],
    )
    watermark_before = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_before is not None and watermark_before.note == "2024-04-26"

    client.raise_once[("income_vip", "20240428")] = "network down"
    client.calls.clear()
    with pytest.raises(QuantError):
        update(
            store,
            {"tushare": source},
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )
    watermark_failed = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_failed is not None and watermark_failed.note == "2024-04-26"
    assert not store.is_checkpoint_completed("financial_pit", "ann:2024-04-28")

    client.calls.clear()
    report_retry = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }
    assert all(step.status == "completed" for step in report_retry.steps)
    watermark_retry = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_retry is not None and watermark_retry.note == "2024-04-29"


def test_update_vip_backward_target_refreshes_without_regressing_watermark(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 26),
        datasets=["financial_pit"],
    )
    client.add_financial_row(
        "income", _late_income_row("601997.SH", "20240425", 555000.0)
    )
    client.calls.clear()
    report = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 25),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {"20240424", "20240425"}
    assert [step.checkpoint_key for step in report.steps] == [
        "ann:2024-04-24",
        "ann:2024-04-25",
    ]
    canonical = store.read_canonical("financial_pit")
    late = canonical.loc[
        (canonical["instrument_id"] == "XSHG:601997")
        & (canonical["field"] == "revenue")
    ]
    assert len(late) == 1
    assert late.iloc[0]["ann_date"] == date(2024, 4, 25)
    assert late.iloc[0]["value"] == pytest.approx(555000.0)
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None and watermark.note == "2024-04-26"


def test_update_vip_normal_tuesday_overlap_is_bounded(tmp_path: Path) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert store.get_checkpoint("financial_pit", "vip_ann_watermark").note == "2024-04-29"  # type: ignore[union-attr]
    client.calls.clear()
    report = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 30),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {"20240429", "20240430"}
    assert [step.checkpoint_key for step in report.steps] == [
        "ann:2024-04-29",
        "ann:2024-04-30",
    ]
    assert all(step.status == "completed" for step in report.steps)


@pytest.mark.parametrize(
    ("status", "note"),
    [
        ("completed", None),
        ("completed", ""),
        ("completed", "2024-04-26 "),
        ("completed", "2024-04-26T00:00:00"),
        ("completed", "not-a-date"),
        ("completed", "20240426"),
        ("failed", "2024-04-26"),
    ],
)
def test_update_vip_invalid_watermark_fails_before_announcement_io(
    tmp_path: Path,
    status: str,
    note: str | None,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    store.record_checkpoint(
        "financial_pit",
        "vip_ann_watermark",
        status=status,  # type: ignore[arg-type]
        source="tushare",
        row_count=17,
        note=note,
    )
    before = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert before is not None
    before_fields = (
        before.status,
        before.source,
        before.row_count,
        before.note,
        before.updated_at,
    )
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )

    error = exc_info.value
    assert error.code == CFG_INVALID
    assert error.details["key"] == "vip_ann_watermark"
    assert error.details["status"] == status
    assert error.details["note"] == note
    assert "--no-resume" in error.details["repair_guidance"]
    assert "continuous coverage" in error.details["repair_guidance"]
    after = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert after is not None
    assert (
        after.status,
        after.source,
        after.row_count,
        after.note,
        after.updated_at,
    ) == before_fields
    assert _ann_query_dates(client.calls) == set()
    assert not list((store.raw_dir / "tushare" / "financial_pit").rglob("*.parquet"))
    assert not store.canonical_path("financial_pit").exists()
    assert store.get_checkpoint("financial_pit", "ann:2024-04-26") is None


def test_invalid_watermark_backfill_and_trusted_retry_close_coverage_gap(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    store.record_checkpoint(
        "financial_pit",
        "vip_ann_watermark",
        status="completed",
        source="tushare",
        row_count=0,
        note="2024-04-23 ",
    )
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )
    assert exc_info.value.code == CFG_INVALID
    assert _ann_query_dates(client.calls) == set()

    repaired = sync(
        store,
        {"tushare": source},
        cfg,
        date(2024, 1, 1),
        date(2024, 3, 31),
        datasets=["financial_pit"],
        resume=False,
    )
    assert repaired.completed_count == 9
    assert all(step.status == "completed" for step in repaired.steps)
    assert not store.read_canonical("financial_pit").empty

    store.record_checkpoint(
        "financial_pit",
        "vip_ann_watermark",
        status="completed",
        source="tushare",
        row_count=0,
        note="2024-04-23",
    )
    client.calls.clear()
    retried = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )

    expected_days = {
        f"202404{day:02d}" for day in range(24, 30)
    }
    assert _ann_query_dates(client.calls) == expected_days
    assert all(step.status == "completed" for step in retried.steps)
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None
    assert watermark.status == "completed"
    assert watermark.note == "2024-04-29"
    assert {"XSHG:600111", "XSHG:600222"} <= set(
        store.read_canonical("financial_pit")["instrument_id"]
    )


@pytest.mark.parametrize(
    ("mode", "endpoint"),
    [("vip", "income_vip"), ("by_symbol", "income")],
)
def test_financial_period_and_by_symbol_ignore_missing_policy(
    tmp_path: Path,
    mode: str,
    endpoint: str,
) -> None:
    cfg = SourcesConfig(
        datasets={
            "financial_pit": DatasetRouteConfig(
                primary="tushare",
                fallback=[],
                forbid_cross_source_mix=True,
                missing_policy="derive_in_backtest",
            )
        }
    )
    store = DataStore(tmp_path / mode, sources_config=cfg)
    client = FakeFinancialTushareClient()
    client.endpoint_errors[endpoint] = RuntimeError("permission denied: no access")
    source = TushareSource(client=client, financial_batch_mode=mode)  # type: ignore[arg-type]

    with pytest.raises(QuantError) as exc_info:
        sync(
            store,
            {"tushare": source},
            cfg,
            date(2024, 3, 31),
            date(2024, 3, 31),
            datasets=["financial_pit"],
            instruments=["600000.SH"] if mode == "by_symbol" else None,
        )

    assert exc_info.value.code == SOURCE_AUTH_FAILED
    checkpoint_key = (
        "2022-03-31"
        if mode == "vip"
        else "XSHG:600000:2024-03-31_2024-03-31"
    )
    checkpoint = store.get_checkpoint("financial_pit", checkpoint_key)
    assert checkpoint is not None
    assert checkpoint.status == "failed"
    assert not store.canonical_path("financial_pit").exists()


def test_bad_watermark_does_not_roll_back_completed_market_steps(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    target = date(2024, 4, 29)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    store.record_checkpoint(
        "financial_pit",
        "vip_ann_watermark",
        status="completed",
        source="tushare",
        row_count=0,
        note="2024-04-26 ",
    )
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    with pytest.raises(QuantError) as exc_info:
        update(store, {"tushare": source}, cfg, target)

    assert exc_info.value.code == CFG_INVALID
    market_checkpoint = store.get_checkpoint("daily", target.isoformat())
    assert market_checkpoint is not None
    assert market_checkpoint.status == "completed"
    assert list((store.raw_dir / "tushare" / "daily").rglob("*.parquet"))
    assert _ann_query_dates(client.calls) == set()


def test_update_vip_missing_policy_skipped_day_fails_closed_without_advancing_watermark(
    tmp_path: Path,
) -> None:
    cfg = SourcesConfig(
        datasets={
            "financial_pit": DatasetRouteConfig(
                primary="tushare",
                fallback=[],
                forbid_cross_source_mix=True,
                missing_policy="derive_in_backtest",
            )
        }
    )
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 26),
        datasets=["financial_pit"],
    )
    watermark_before = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_before is not None and watermark_before.note == "2024-04-26"

    client.endpoint_errors["income_vip"] = RuntimeError("permission denied: no access")
    client.calls.clear()
    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )
    assert exc_info.value.code == SOURCE_DATA_NOT_READY
    assert exc_info.value.code in FROZEN_ERROR_CODES
    watermark_after = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_after is not None and watermark_after.note == "2024-04-26"
    assert watermark_after.status == "completed"
    skipped_cp = store.get_checkpoint("financial_pit", "ann:2024-04-26")
    assert skipped_cp is not None and skipped_cp.status == "skipped"

    # Restoring the source lets the retry complete and only then advance the watermark.
    client.endpoint_errors.clear()
    client.calls.clear()
    report_retry = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    assert _ann_query_dates(client.calls) == {
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }
    assert all(step.status == "completed" for step in report_retry.steps)
    watermark_retry = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark_retry is not None and watermark_retry.note == "2024-04-29"


@pytest.mark.parametrize(
    "error",
    [
        QuantError(SOURCE_RATE_LIMITED, "announcement rate limited"),
        QuantError(DATA_QUALITY_BLOCKER, "announcement integrity failure"),
    ],
)
def test_vip_ann_missing_policy_never_swallows_hard_source_errors(
    tmp_path: Path,
    error: QuantError,
) -> None:
    cfg = SourcesConfig(
        datasets={
            "financial_pit": DatasetRouteConfig(
                primary="tushare",
                fallback=[],
                forbid_cross_source_mix=True,
                missing_policy="derive_in_backtest",
            )
        }
    )
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    client = FakeFinancialTushareClient(endpoint_errors={"income_vip": error})
    source = TushareSource(client=client, financial_batch_mode="vip")

    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )

    assert exc_info.value.code == error.code
    checkpoint = store.get_checkpoint("financial_pit", "ann:2024-04-26")
    assert checkpoint is not None
    assert checkpoint.status == "failed"
    assert store.get_checkpoint("financial_pit", "vip_ann_watermark") is None
    assert not store.canonical_path("financial_pit").exists()


def test_update_vip_allows_resumed_non_overlap_uncovered_day_and_advances_watermark(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    store.record_checkpoint(
        "financial_pit",
        "vip_ann_watermark",
        status="completed",
        source="tushare",
        row_count=0,
        note="2024-04-22",
    )
    store.record_checkpoint(
        "financial_pit",
        "ann:2024-04-23",
        status="completed",
        source="tushare",
        row_count=0,
    )
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    report = update(
        store,
        {"tushare": source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    statuses = {step.checkpoint_key: step.status for step in report.steps}
    assert statuses == {
        "ann:2024-04-23": "resumed",
        "ann:2024-04-24": "completed",
        "ann:2024-04-25": "completed",
        "ann:2024-04-26": "completed",
        "ann:2024-04-27": "completed",
        "ann:2024-04-28": "completed",
        "ann:2024-04-29": "completed",
    }
    assert _ann_query_dates(client.calls) == {
        "20240424",
        "20240425",
        "20240426",
        "20240427",
        "20240428",
        "20240429",
    }
    watermark = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert watermark is not None and watermark.note == "2024-04-29"


def test_update_vip_fails_closed_when_no_previous_open_session_exists(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df([(date(2024, 4, 29), True)]))
    client = FakeFinancialTushareClient()
    client.trade_cal_rows = [{"exchange": "SSE", "cal_date": "20240429", "is_open": 1}]
    source = TushareSource(client=client, financial_batch_mode="vip")
    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {"tushare": source},
            cfg,
            date(2024, 4, 29),
            datasets=["financial_pit"],
        )
    assert exc_info.value.code == CFG_INVALID
    assert not any(name.startswith("income") for name, _ in client.calls)
    assert store.get_checkpoint("financial_pit", "vip_ann_watermark") is None


def test_malformed_flags_non_finite_and_stock_basic_ids_warn(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = load_sources_config()
    data: dict[str, list[dict[str, Any]]] = {
        "income": [
            {
                "ts_code": "600000.SH",
                "ann_date": "20240430",
                "f_ann_date": "20240430",
                "end_date": "20240331",
                "report_type": "1",
                "update_flag": "2",
                "revenue": 100.0,
            },
            {
                "ts_code": "600000.SH",
                "ann_date": "20240430",
                "f_ann_date": "20240430",
                "end_date": "20240331",
                "report_type": "1",
                "update_flag": "0",
                "revenue": float("inf"),
                "n_income": 200.0,
            },
        ],
        "balancesheet": [],
        "cashflow": [],
        "fina_indicator": [
            {
                "ts_code": "600000.SH",
                "ann_date": "20240430",
                "end_date": "20240331",
                "update_flag": "Y",
                "roe_waa": 1.0,
            }
        ],
    }
    client = FakeFinancialTushareClient(data=data)
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    with caplog.at_level(logging.WARNING, logger="qw.data.sources.tushare"):
        df = source.fetch_financial_pit_by_symbol("XSHG:600000")
    counts = source.last_financial_pit_dropped_counts
    assert counts["malformed_update_flag"] == 2
    assert counts["non_finite_value"] == 1
    assert set(df["field"]) == {"net_profit"}
    assert df.iloc[0]["value"] == pytest.approx(200.0)
    warning_text = "\n".join(rec.message for rec in caplog.records)
    assert "malformed_update_flag=2" in warning_text
    assert "non_finite_value=1" in warning_text

    store = DataStore(tmp_path / "bad_sb", sources_config=cfg)
    store.write_canonical(
        "stock_basic",
        pd.DataFrame(
            {
                "instrument_id": ["BAD_CODE", "XSHG:600000"],
                "symbol": ["BAD_CODE", "600000"],
                "exchange": ["XSHG", "XSHG"],
                "board": ["main", "main"],
                "list_status": ["L", "L"],
                "list_date": [date(1999, 1, 1), date(1999, 1, 1)],
                "delist_date": [None, None],
            }
        ),
    )
    source2 = TushareSource(
        client=FakeFinancialTushareClient(), financial_batch_mode="by_symbol"
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="qw.data.sync"):
        report = sync(
            store,
            {"tushare": source2},
            cfg,
            date(2024, 1, 1),
            date(2024, 3, 31),
            datasets=["financial_pit"],
        )
    assert [step.checkpoint_key for step in report.steps] == [
        "XSHG:600000:2024-01-01_2024-03-31"
    ]
    assert "malformed" in "\n".join(rec.message for rec in caplog.records)


def test_by_ann_date_query_matrix_is_endpoint_safe_and_bounded() -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")
    df = source.fetch_financial_pit_by_ann_date(date(2020, 6, 18))

    financial_calls = [
        (name, kw) for name, kw in client.calls if name in _FINANCIAL_ENDPOINT_NAMES
    ]
    assert len(financial_calls) == 14
    counts = Counter(name for name, _ in financial_calls)
    assert counts == {
        "income_vip": 5,
        "cashflow_vip": 5,
        "balancesheet_vip": 3,
        "fina_indicator_vip": 1,
    }
    for _name, kw in financial_calls:
        assert "period" not in kw
        assert "ts_code" not in kw
        assert kw.get("ann_date") == "20200618" or kw.get("f_ann_date") == "20200618"
        assert not ("ann_date" in kw and "f_ann_date" in kw)
        assert kw.get("limit") == 100
        assert kw.get("offset") == 0

    income_calls = [kw for name, kw in financial_calls if name == "income_vip"]
    assert {kw["report_type"] for kw in income_calls if "ann_date" in kw} == {
        "1",
        "4",
        "5",
    }
    assert {kw["report_type"] for kw in income_calls if "f_ann_date" in kw} == {
        "1",
        "4",
    }
    cashflow_calls = [kw for name, kw in financial_calls if name == "cashflow_vip"]
    assert {kw["report_type"] for kw in cashflow_calls if "ann_date" in kw} == {
        "1",
        "4",
        "5",
    }
    assert {kw["report_type"] for kw in cashflow_calls if "f_ann_date" in kw} == {
        "1",
        "4",
    }
    balancesheet_calls = [
        kw for name, kw in financial_calls if name == "balancesheet_vip"
    ]
    assert balancesheet_calls
    assert all("f_ann_date" not in kw for kw in balancesheet_calls)
    assert {kw["report_type"] for kw in balancesheet_calls} == {"1", "4", "5"}
    fina_calls = [
        kw for name, kw in financial_calls if name == "fina_indicator_vip"
    ]
    assert len(fina_calls) == 1
    assert "f_ann_date" not in fina_calls[0]
    assert "report_type" not in fina_calls[0]
    assert fina_calls[0]["ann_date"] == "20200618"

    late = df.loc[
        (df["instrument_id"] == "XSHG:600518")
        & (df["report_period_end"] == date(2018, 12, 31))
    ]
    income_rev = late.loc[
        (late["statement"] == "income")
        & (late["field"] == "revenue")
        & (late["report_type"] == "1")
    ]
    assert len(income_rev) == 1
    assert income_rev.iloc[0]["ann_date"] == date(2020, 6, 18)
    assert income_rev.iloc[0]["value"] == pytest.approx(17_065_000_000.0)
    cashflow_ocf = late.loc[
        (late["statement"] == "cashflow")
        & (late["field"] == "ocf")
        & (late["report_type"] == "1")
    ]
    assert len(cashflow_ocf) == 1
    assert cashflow_ocf.iloc[0]["ann_date"] == date(2020, 6, 18)
    assert cashflow_ocf.iloc[0]["value"] == pytest.approx(123_000_000.0)


def test_financial_query_validator_rejects_rt5_f_ann_before_client_call() -> None:
    from qw.data.sources.tushare import FINANCIAL_STATEMENT_CAPABILITIES

    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")
    for statement in ("income", "cashflow"):
        capability = next(
            cap
            for cap in FINANCIAL_STATEMENT_CAPABILITIES
            if cap.statement == statement
        )
        with pytest.raises(QuantError) as exc_info:
            source._fetch_financial_statement_records(
                capability,
                vip=True,
                report_type="5",
                filters={"f_ann_date": "20240430"},
            )
        assert exc_info.value.code == CFG_INVALID
    assert client.calls == []


def test_f_ann_only_income_and_cashflow_enter_canonical_without_duplicate_pks(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical(
        "trade_cal",
        _trade_cal_df([(date(2020, 6, 17), True), (date(2020, 6, 18), True)]),
    )
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    update(
        store,
        {"tushare": source},
        cfg,
        date(2020, 6, 18),
        datasets=["financial_pit"],
    )
    canonical = store.read_canonical("financial_pit")
    late = canonical.loc[
        (canonical["instrument_id"] == "XSHG:600518")
        & (canonical["report_period_end"] == date(2018, 12, 31))
        & (canonical["ann_date"] == date(2020, 6, 18))
    ]
    income_rev = late.loc[
        (late["statement"] == "income")
        & (late["field"] == "revenue")
        & (late["report_type"] == "1")
    ]
    assert len(income_rev) == 1
    assert income_rev.iloc[0]["value"] == pytest.approx(17_065_000_000.0)
    cashflow_ocf = late.loc[
        (late["statement"] == "cashflow")
        & (late["field"] == "ocf")
        & (late["report_type"] == "1")
    ]
    assert len(cashflow_ocf) == 1
    assert cashflow_ocf.iloc[0]["value"] == pytest.approx(123_000_000.0)
    pk_cols = ["instrument_id", "field", "report_period", "ann_date", "update_flag"]
    assert not canonical.duplicated(subset=pk_cols).any()


def test_balancesheet_f_ann_only_restatement_recovered_via_period_and_symbol_sync(
    tmp_path: Path,
) -> None:
    cfg = load_sources_config()
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")

    # Daily ann-date filtering cannot reach balancesheet f_ann-only restatements.
    day_df = source.fetch_financial_pit_by_ann_date(date(2021, 10, 30))
    bs_calls = [kw for name, kw in client.calls if name == "balancesheet_vip"]
    assert bs_calls and all("f_ann_date" not in kw for kw in bs_calls)
    assert day_df.loc[
        (day_df["statement"] == "balancesheet")
        & (day_df["instrument_id"] == "XSHG:600518")
    ].empty

    # VIP period sync safely repairs it without sending f_ann_date to balancesheet.
    store_period = DataStore(tmp_path / "period", sources_config=cfg)
    client.calls.clear()
    sync(
        store_period,
        {"tushare": source},
        cfg,
        date(2021, 1, 1),
        date(2021, 3, 31),
        datasets=["financial_pit"],
    )
    canonical_period = store_period.read_canonical("financial_pit")
    repaired = canonical_period.loc[
        (canonical_period["instrument_id"] == "XSHG:600518")
        & (canonical_period["statement"] == "balancesheet")
        & (canonical_period["report_period_end"] == date(2021, 3, 31))
        & (canonical_period["update_flag"] == 1)
        & (canonical_period["field"] == "total_assets")
    ]
    assert len(repaired) == 1
    assert repaired.iloc[0]["ann_date"] == date(2021, 10, 30)
    assert repaired.iloc[0]["value"] == pytest.approx(32_789_000_000.0)
    period_calls = [
        (name, kw) for name, kw in client.calls if name in _FINANCIAL_ENDPOINT_NAMES
    ]
    assert period_calls
    assert all(
        "f_ann_date" not in kw
        for name, kw in period_calls
        if name.startswith("balancesheet")
    )
    assert all(
        kw.get("limit") == 100
        and (
            "period" in kw
            or "ann_date" in kw
            or "f_ann_date" in kw
            or "ts_code" in kw
        )
        for _, kw in period_calls
    )

    # by_symbol sync also repairs the same row with a ts_code-filtered query.
    store_symbol = DataStore(tmp_path / "symbol", sources_config=cfg)
    client_symbol = FakeFinancialTushareClient()
    source_symbol = TushareSource(client=client_symbol, financial_batch_mode="by_symbol")
    sync(
        store_symbol,
        {"tushare": source_symbol},
        cfg,
        date(2021, 1, 1),
        date(2021, 3, 31),
        datasets=["financial_pit"],
        instruments=["600518.SH"],
    )
    canonical_symbol = store_symbol.read_canonical("financial_pit")
    repaired_symbol = canonical_symbol.loc[
        (canonical_symbol["instrument_id"] == "XSHG:600518")
        & (canonical_symbol["statement"] == "balancesheet")
        & (canonical_symbol["report_period_end"] == date(2021, 3, 31))
        & (canonical_symbol["update_flag"] == 1)
        & (canonical_symbol["field"] == "total_assets")
    ]
    assert len(repaired_symbol) == 1
    assert repaired_symbol.iloc[0]["ann_date"] == date(2021, 10, 30)
    symbol_calls = [
        (name, kw) for name, kw in client_symbol.calls if name in _FINANCIAL_ENDPOINT_NAMES
    ]
    assert symbol_calls
    assert all(
        "f_ann_date" not in kw
        for name, kw in symbol_calls
        if name.startswith("balancesheet")
    )
    assert all("ts_code" in kw and kw.get("limit") == 100 for _, kw in symbol_calls)


def test_vip_update_query_counts_are_bounded_for_single_day_and_overlap(
    tmp_path: Path,
) -> None:
    client = FakeFinancialTushareClient()
    source = TushareSource(client=client, financial_batch_mode="vip")
    source.fetch_financial_pit_by_ann_date(date(2024, 4, 30))
    single_counts = Counter(
        name for name, _ in client.calls if name in _FINANCIAL_ENDPOINT_NAMES
    )
    assert single_counts == {
        "income_vip": 5,
        "cashflow_vip": 5,
        "balancesheet_vip": 3,
        "fina_indicator_vip": 1,
    }
    assert sum(single_counts.values()) == 14

    cfg = load_sources_config()
    store = DataStore(tmp_path / "store", sources_config=cfg)
    store.write_canonical("trade_cal", _trade_cal_df(_vip_cal_rows_full_week()))
    overlap_client = FakeFinancialTushareClient()
    overlap_source = TushareSource(client=overlap_client, financial_batch_mode="vip")
    update(
        store,
        {"tushare": overlap_source},
        cfg,
        date(2024, 4, 26),
        datasets=["financial_pit"],
    )
    overlap_client.calls.clear()
    update(
        store,
        {"tushare": overlap_source},
        cfg,
        date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    overlap_counts = Counter(
        name for name, _ in overlap_client.calls if name in _FINANCIAL_ENDPOINT_NAMES
    )
    assert overlap_counts == {
        "income_vip": 20,
        "cashflow_vip": 20,
        "balancesheet_vip": 12,
        "fina_indicator_vip": 4,
    }
    assert sum(overlap_counts.values()) == 56


# ---------------------------------------------------------------------------
# CLI wiring tests
# ---------------------------------------------------------------------------


def test_cli_sync_and_update_instruments_wiring_and_run_meta(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    client = FakeFinancialTushareClient()

    def _factory(
        cfg: SourcesConfig, paths: RuntimePathsConfig
    ) -> dict[str, Any]:
        return {
            "tushare": TushareSource(
                client=client, financial_batch_mode="by_symbol"
            )
        }

    rc_sync = main(
        [
            "data",
            "sync",
            "--start",
            "2024-01-01",
            "--end",
            "2024-03-31",
            "--datasets",
            "financial_pit",
            "--instruments",
            "XSHG:600000",
            "--data-dir",
            str(data_dir),
            "--runs-dir",
            str(runs_dir),
            "--skip-quality",
        ],
        source_factory=_factory,
    )
    assert rc_sync == EXIT_OK
    store = DataStore(data_dir)
    assert "XSHG:600000" in set(
        store.read_canonical("financial_pit")["instrument_id"]
    )
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].params["datasets"] == ["financial_pit"]
    assert metas[0].params["instruments"] == ["XSHG:600000"]

    # Closed natural day explicit financial_pit-only update via CLI
    store.write_canonical("trade_cal", _trade_cal_df(_vip_client_weekend_cal_rows()))
    runs_dir2 = tmp_path / "runs2"
    rc_update = main(
        [
            "data",
            "update",
            "--date",
            "2024-04-27",
            "--datasets",
            "financial_pit",
            "--instruments",
            "XSHG:600000",
            "--data-dir",
            str(data_dir),
            "--runs-dir",
            str(runs_dir2),
            "--skip-quality",
        ],
        source_factory=_factory,
    )
    assert rc_update == EXIT_OK
    metas2 = _load_all_run_metas(runs_dir2)
    assert len(metas2) == 1
    assert metas2[0].params["date"] == "2024-04-27"
    assert metas2[0].params["datasets"] == ["financial_pit"]
    assert metas2[0].params["instruments"] == ["XSHG:600000"]


def test_cli_financial_probe_failure_preserves_exit_code_and_run_meta(
    tmp_path: Path,
) -> None:
    target = date(2024, 4, 29)
    data_dir = tmp_path / "data_store"
    runs_dir = tmp_path / "runs"
    error = QuantError(SOURCE_RATE_LIMITED, "CLI probe rate limited")
    source = _ProbeFailureSource(target, error)

    def _factory(
        cfg: SourcesConfig, paths: RuntimePathsConfig
    ) -> dict[str, Any]:
        return {"tushare": source}

    rc = main(
        [
            "data",
            "update",
            "--date",
            target.isoformat(),
            "--datasets",
            "financial_pit",
            "--data-dir",
            str(data_dir),
            "--runs-dir",
            str(runs_dir),
            "--skip-quality",
        ],
        source_factory=_factory,
    )

    assert rc == 1
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "failed"
    assert metas[0].error_code == SOURCE_RATE_LIMITED
    assert metas[0].params["datasets"] == ["financial_pit"]
    store = DataStore(data_dir)
    assert not list(store.raw_dir.rglob("*.parquet"))
    assert not list(store.canonical_dir.rglob("*.parquet"))


def test_cli_probe_writes_financial_pit_mode_note(tmp_path: Path) -> None:
    runs_dir = tmp_path / "runs"
    cap_out = tmp_path / "capabilities.yaml"
    client = FakeFinancialTushareClient()
    source = TushareSource(
        client=client,
        financial_batch_mode="by_symbol",
        today_fn=lambda: date(2024, 4, 30),
        probe_sample_date=date(2024, 4, 30),
    )

    def _factory(
        cfg: SourcesConfig, paths: RuntimePathsConfig
    ) -> dict[str, Any]:
        return {"tushare": source}

    rc = main(
        [
            "data",
            "probe",
            "--output",
            str(cap_out),
            "--runs-dir",
            str(runs_dir),
        ],
        source_factory=_factory,
    )
    assert rc == EXIT_OK
    manifest = load_capabilities_manifest(cap_out)
    cap = manifest.providers["tushare"].datasets["financial_pit"]
    assert cap.status == "verified"
    assert "mode=by_symbol" in cap.note


# === T1.6.3 (#84): Deterministic financial incremental parsing ===


class _UnstrictFinancialTushareClient(FakeFinancialTushareClient):
    """Fake Tushare client that skips server-side date/symbol filtering."""

    def __init__(
        self,
        *,
        data: dict[str, list[dict[str, Any]]] | None = None,
        page_cap: int | None = 100,
        overlap: int = 0,
        filter_ts_code: bool = False,
        filter_period: bool = False,
        filter_ann_date: bool = False,
        filter_f_ann_date: bool = False,
        filter_report_type: bool = True,
        branch_rows: dict[tuple[str, str | None, str], list[dict[str, Any]]]
        | None = None,
    ) -> None:
        super().__init__(data=data or {}, page_cap=page_cap, overlap=overlap)
        self.filter_ts_code = filter_ts_code
        self.filter_period = filter_period
        self.filter_ann_date = filter_ann_date
        self.filter_f_ann_date = filter_f_ann_date
        self.filter_report_type = filter_report_type
        self.branch_rows = branch_rows or {}

    def _financial_rows(self, endpoint: str, kwargs: dict[str, Any]) -> pd.DataFrame:
        self._record_and_check(endpoint, kwargs)
        base = endpoint[:-4] if endpoint.endswith("_vip") else endpoint
        report_type = kwargs.get("report_type")
        rt_key = str(report_type) if report_type is not None else None
        branch_kind = (
            "f_ann_date"
            if "f_ann_date" in kwargs
            else "ann_date"
            if "ann_date" in kwargs
            else "period"
            if "period" in kwargs
            else "ts_code"
        )
        if (base, rt_key, branch_kind) in self.branch_rows:
            rows = [dict(r) for r in self.branch_rows[(base, rt_key, branch_kind)]]
        else:
            if base not in self._data:
                return pd.DataFrame()
            rows = [dict(r) for r in self._data[base]]
            if self.filter_ts_code and kwargs.get("ts_code"):
                rows = [r for r in rows if r.get("ts_code") == kwargs["ts_code"]]
            if self.filter_report_type and report_type is not None:
                rows = [
                    r for r in rows if str(r.get("report_type")) == str(report_type)
                ]
            if self.filter_period and kwargs.get("period"):
                rows = [
                    r for r in rows if str(r.get("end_date")) == str(kwargs["period"])
                ]
            if self.filter_ann_date and kwargs.get("ann_date"):
                rows = [
                    r
                    for r in rows
                    if str(r.get("ann_date")) == str(kwargs["ann_date"])
                ]
            if self.filter_f_ann_date and kwargs.get("f_ann_date"):
                rows = [
                    r
                    for r in rows
                    if str(r.get("f_ann_date")) == str(kwargs["f_ann_date"])
                ]
        if "limit" in kwargs:
            limit = int(kwargs["limit"])
            offset = int(kwargs.get("offset", 0))
            cap = min(limit, self.page_cap) if self.page_cap is not None else limit
            start = (
                max(0, offset - self.overlap)
                if (self.overlap and offset > 0)
                else offset
            )
            rows = rows[start : start + cap]
        return pd.DataFrame(rows)


def _t163_income_row(
    *,
    ts_code: str = "600000.SH",
    ann_date: str | None = "20240430",
    f_ann_date: str | None = "20240430",
    end_date: str | None = "20240331",
    report_type: str = "1",
    update_flag: Any = "0",
    revenue: Any = None,
    n_income: Any = None,
) -> dict[str, Any]:
    return {
        "ts_code": ts_code,
        "ann_date": ann_date,
        "f_ann_date": f_ann_date,
        "end_date": end_date,
        "report_type": report_type,
        "update_flag": update_flag,
        "revenue": revenue,
        "oper_cost": None,
        "operate_profit": None,
        "n_income": n_income,
        "n_income_attr_p": None,
    }


def test_t163_same_batch_conflict_order_invariance_across_pages_rows_and_branches() -> (
    None
):
    expected_details = {
        "instrument_id": "XSHG:600000",
        "field": "net_profit",
        "report_period": 202401,
        "ann_date": "2024-04-30",
        "update_flag": 0,
        "report_type": "1",
        "conflicting_values": [100.0, 200.0, 300.0],
    }

    # Two conflicting keys in one batch:
    # 1) net_profit (lexicographically first) with 3 out-of-order values [300, 100, 200]
    # 2) revenue (lexicographically second) with [900, 800]
    # Plus a clean higher-priority report_type="4" row that must NOT mask rt="1" conflict.
    np_300 = _t163_income_row(n_income=300.0)
    np_100 = _t163_income_row(n_income=100.0)
    np_200 = _t163_income_row(n_income=200.0)
    rev_900 = _t163_income_row(revenue=900.0)
    rev_800 = _t163_income_row(revenue=800.0)
    rt4_clean = _t163_income_row(report_type="4", n_income=400.0, revenue=999.0)

    # 1) Permute row/response order (by_symbol)
    for perm in (
        [rev_900, np_300, np_100, rev_800, np_200],
        [np_200, rev_800, np_300, rev_900, np_100],
        [np_100, np_200, np_300, rev_800, rev_900],
    ):
        client = FakeFinancialTushareClient(
            data={
                "income": [*perm, rt4_clean],
                "balancesheet": [],
                "cashflow": [],
                "fina_indicator": [],
            }
        )
        source = TushareSource(client=client, financial_batch_mode="by_symbol")
        with pytest.raises(QuantError) as exc_info:
            source.fetch_financial_pit_by_symbol("XSHG:600000")
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details == expected_details
        assert set(exc_info.value.details.keys()) == set(expected_details.keys())

    # 2) Swap multi-page order (>100 rows so pagination fetches 2 pages)
    filler_page = [
        _t163_income_row(
            ts_code=f"{600001 + i:06d}.SH",
            ann_date="20240430",
            f_ann_date="20240430",
            end_date="20240331",
            revenue=float(1000 + i),
        )
        for i in range(98)
    ]
    page_a = [np_300, rev_900, *filler_page]
    page_b = [np_100, np_200, rev_800]
    assert len(page_a) == 100
    for paged_rows in (
        [*page_a, *page_b],
        [*page_b, *filler_page[:97], np_300, rev_900],
    ):
        client = FakeFinancialTushareClient(
            data={
                "income": [*paged_rows, rt4_clean],
                "balancesheet": [],
                "cashflow": [],
                "fina_indicator": [],
            },
            page_cap=100,
        )
        source = TushareSource(client=client, financial_batch_mode="vip")
        with pytest.raises(QuantError) as exc_info:
            source.fetch_financial_pit_by_period(date(2024, 3, 31))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details == expected_details
        assert any(
            ep == "income_vip" and int(kw.get("offset", 0)) == 100
            for ep, kw in client.calls
        )

    # 3) Swap ann_date vs f_ann_date branch responses in fetch_financial_pit_by_ann_date
    branch_x = [rev_900, np_300]
    branch_y = [np_200, rev_800, np_100]
    for ann_branch, f_ann_branch in ((branch_x, branch_y), (branch_y, branch_x)):
        client = _UnstrictFinancialTushareClient(
            branch_rows={
                ("income", "1", "ann_date"): ann_branch,
                ("income", "1", "f_ann_date"): f_ann_branch,
                ("income", "4", "ann_date"): [rt4_clean],
            }
        )
        source = TushareSource(client=client, financial_batch_mode="vip")
        with pytest.raises(QuantError) as exc_info:
            source.fetch_financial_pit_by_ann_date(date(2024, 4, 30))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details == expected_details


def test_t163_non_conflicting_cases_signed_zero_revisions_fina_and_cross_batch(
    tmp_path: Path,
) -> None:
    # Signed zero (+0.0 vs -0.0) across rows and branches is idempotent,
    # different report_type obeys 4 > 1 > 5, different ann_date/update_flag preserved.
    branch_client = _UnstrictFinancialTushareClient(
        branch_rows={
            ("income", "1", "ann_date"): [
                _t163_income_row(revenue=0.0, n_income=100.0),
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    update_flag="1",
                    revenue=10.0,
                    n_income=150.0,
                ),
            ],
            ("income", "1", "f_ann_date"): [
                _t163_income_row(revenue=-0.0, n_income=100.0),
            ],
            ("income", "4", "ann_date"): [
                _t163_income_row(report_type="4", revenue=555.0, n_income=500.0),
            ],
            ("income", "5", "ann_date"): [
                _t163_income_row(report_type="5", revenue=444.0, n_income=400.0),
            ],
        }
    )
    source = TushareSource(client=branch_client, financial_batch_mode="vip")
    df = source.fetch_financial_pit_by_ann_date(date(2024, 4, 30))
    # report_type 4 beats 1 and 5 on update_flag=0; update_flag=1 revision preserved
    rev_flag0 = _row(
        df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
        update_flag=0,
    )
    assert rev_flag0["report_type"] == "4"
    assert rev_flag0["value"] == pytest.approx(555.0)
    rev_flag1 = _row(
        df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
        update_flag=1,
    )
    assert rev_flag1["report_type"] == "1"
    assert rev_flag1["value"] == pytest.approx(10.0)

    # Distinct ann_date and update_flag revisions on the same report_period are preserved
    rev_client = FakeFinancialTushareClient(
        data={
            "income": [
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    update_flag="0",
                    revenue=100.0,
                ),
                _t163_income_row(
                    ann_date="20240505",
                    f_ann_date="20240505",
                    update_flag="0",
                    revenue=115.0,
                ),
                _t163_income_row(
                    ann_date="20240505",
                    f_ann_date="20240505",
                    update_flag="1",
                    revenue=125.0,
                ),
            ],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    rev_df = TushareSource(
        client=rev_client, financial_batch_mode="by_symbol"
    ).fetch_financial_pit_by_symbol("XSHG:600000")
    assert len(rev_df) == 3
    assert _row(
        rev_df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
        ann_date=date(2024, 4, 30),
        update_flag=0,
    )["value"] == pytest.approx(100.0)
    assert _row(
        rev_df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
        ann_date=date(2024, 5, 5),
        update_flag=0,
    )["value"] == pytest.approx(115.0)
    assert _row(
        rev_df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
        ann_date=date(2024, 5, 5),
        update_flag=1,
    )["value"] == pytest.approx(125.0)

    # Pure +0.0 vs -0.0 canonicalizes to +0.0 without conflict
    zero_client = FakeFinancialTushareClient(
        data={
            "income": [
                _t163_income_row(revenue=-0.0, n_income=0.0),
                _t163_income_row(revenue=0.0, n_income=-0.0),
            ],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    zero_df = TushareSource(
        client=zero_client, financial_batch_mode="by_symbol"
    ).fetch_financial_pit_by_symbol("XSHG:600000")
    for val in zero_df["value"].tolist():
        assert val == 0.0
        assert math.copysign(1.0, val) > 0.0

    # Complementary fina_indicator rows (overlapping finite equal, non-overlapping nulls)
    # still pick the more complete row regardless of input order.
    sparse_ok = {
        "ts_code": "600000.SH",
        "ann_date": "20240430",
        "end_date": "20240331",
        "roe_waa": None,
        "roa": None,
        "grossprofit_margin": 12.5,
        "netprofit_margin": None,
        "debt_to_assets": None,
        "profit_dedt": None,
    }
    full_ok = {
        "ts_code": "600000.SH",
        "ann_date": "20240430",
        "end_date": "20240331",
        "roe_waa": 5.0,
        "roa": 2.0,
        "grossprofit_margin": 12.5,
        "netprofit_margin": 8.0,
        "debt_to_assets": 40.0,
        "profit_dedt": 1000.0,
    }
    for order in ([sparse_ok, full_ok], [full_ok, sparse_ok]):
        fina_df = TushareSource(
            client=FakeFinancialTushareClient(
                data={
                    "income": [],
                    "balancesheet": [],
                    "cashflow": [],
                    "fina_indicator": order,
                }
            ),
            financial_batch_mode="by_symbol",
        ).fetch_financial_pit_by_symbol("XSHG:600000")
        assert len(fina_df) == 6
        assert _row(
            fina_df,
            instrument_id="XSHG:600000",
            report_period_end=date(2024, 3, 31),
            field="gross_margin",
        )["value"] == pytest.approx(0.125)
        assert _row(
            fina_df,
            instrument_id="XSHG:600000",
            report_period_end=date(2024, 3, 31),
            field="roe_wa",
        )["value"] == pytest.approx(0.05)

    # Overlapping conflicting fina_indicator metric fails closed BEFORE completeness selection
    sparse_conflict = {**sparse_ok, "grossprofit_margin": 10.0}
    for order in ([sparse_conflict, full_ok], [full_ok, sparse_conflict]):
        with pytest.raises(QuantError) as exc_info:
            TushareSource(
                client=FakeFinancialTushareClient(
                    data={
                        "income": [],
                        "balancesheet": [],
                        "cashflow": [],
                        "fina_indicator": order,
                    }
                ),
                financial_batch_mode="by_symbol",
            ).fetch_financial_pit_by_symbol("XSHG:600000")
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details == {
            "instrument_id": "XSHG:600000",
            "field": "gross_margin",
            "report_period": 202401,
            "ann_date": "2024-04-30",
            "update_flag": 0,
            "report_type": "1",
            "conflicting_values": [0.1, 0.125],
        }

    # Cross-batch genuine revision in DataStore still succeeds
    store = DataStore(tmp_path / "data")
    batch1 = TushareSource(
        client=FakeFinancialTushareClient(
            data={
                "income": [_t163_income_row(revenue=100.0)],
                "balancesheet": [],
                "cashflow": [],
                "fina_indicator": [],
            }
        ),
        financial_batch_mode="by_symbol",
    ).fetch_financial_pit_by_symbol("XSHG:600000")
    batch2 = TushareSource(
        client=FakeFinancialTushareClient(
            data={
                "income": [_t163_income_row(revenue=120.0)],
                "balancesheet": [],
                "cashflow": [],
                "fina_indicator": [],
            }
        ),
        financial_batch_mode="by_symbol",
    ).fetch_financial_pit_by_symbol("XSHG:600000")
    store.write_canonical("financial_pit", batch1)
    store.write_canonical("financial_pit", batch2)
    canonical = store.read_canonical("financial_pit")
    assert _row(
        canonical,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
    )["value"] == pytest.approx(120.0)


def test_t163_request_ownership_excludes_out_of_scope_conflicts() -> None:
    unstrict_rows = [
        # In-scope valid row
        _t163_income_row(
            ts_code="600000.SH",
            end_date="20240331",
            ann_date="20240430",
            f_ann_date="20240430",
            revenue=500.0,
        ),
        # Out-of-range before start: conflicting!
        _t163_income_row(
            ts_code="600000.SH",
            end_date="20231231",
            ann_date="20240330",
            f_ann_date="20240330",
            revenue=100.0,
        ),
        _t163_income_row(
            ts_code="600000.SH",
            end_date="20231231",
            ann_date="20240330",
            f_ann_date="20240330",
            revenue=200.0,
        ),
        # Out-of-range after end: conflicting!
        _t163_income_row(
            ts_code="600000.SH",
            end_date="20240630",
            ann_date="20240830",
            f_ann_date="20240830",
            revenue=300.0,
        ),
        _t163_income_row(
            ts_code="600000.SH",
            end_date="20240630",
            ann_date="20240830",
            f_ann_date="20240830",
            revenue=400.0,
        ),
        # Other instrument on same period: conflicting!
        _t163_income_row(
            ts_code="000001.SZ",
            end_date="20240331",
            ann_date="20240430",
            f_ann_date="20240430",
            revenue=700.0,
        ),
        _t163_income_row(
            ts_code="000001.SZ",
            end_date="20240331",
            ann_date="20240430",
            f_ann_date="20240430",
            revenue=800.0,
        ),
    ]
    client = _UnstrictFinancialTushareClient(
        data={
            "income": unstrict_rows,
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    source = TushareSource(client=client, financial_batch_mode="by_symbol")
    sym_df = source.fetch_financial_pit_by_symbol(
        "XSHG:600000", start=date(2024, 1, 1), end=date(2024, 3, 31)
    )
    assert len(sym_df) == 1
    assert sym_df.iloc[0]["instrument_id"] == "XSHG:600000"
    assert sym_df.iloc[0]["report_period_end"] == date(2024, 3, 31)
    assert sym_df.iloc[0]["value"] == pytest.approx(500.0)

    # by_period excludes conflicting rows from non-target periods
    period_client = _UnstrictFinancialTushareClient(
        data={
            "income": [
                unstrict_rows[0],
                unstrict_rows[1],
                unstrict_rows[2],
            ],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    period_df = TushareSource(
        client=period_client, financial_batch_mode="vip"
    ).fetch_financial_pit_by_period(date(2024, 3, 31))
    assert len(period_df) == 1
    assert period_df.iloc[0]["value"] == pytest.approx(500.0)


def test_t163_failed_vip_update_conflict_writes_no_canonical_and_holds_watermark(
    tmp_path: Path,
) -> None:
    store = DataStore(tmp_path / "data")
    store.write_canonical(
        "trade_cal",
        _trade_cal_df(
            [
                (date(2024, 4, 26), True),
                (date(2024, 4, 29), True),
                (date(2024, 4, 30), True),
            ]
        ),
    )
    d0_row = _t163_income_row(
        ann_date="20240429",
        f_ann_date="20240429",
        end_date="20240331",
        revenue=100.0,
    )
    # Day 0 clean update establishes watermark at 2024-04-29
    clean_client = FakeFinancialTushareClient(
        data={
            "income": [d0_row],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    cfg = _financial_only_config()
    update(
        store,
        {"tushare": TushareSource(client=clean_client, financial_batch_mode="vip")},
        cfg,
        trade_date=date(2024, 4, 29),
        datasets=["financial_pit"],
    )
    wm_before = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert wm_before is not None
    assert wm_before.note == "2024-04-29"

    # Day 1 has same-batch conflict on 2024-04-30 -> fail closed, no write, watermark unchanged
    conflict_client = FakeFinancialTushareClient(
        data={
            "income": [
                d0_row,
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    end_date="20240331",
                    revenue=200.0,
                ),
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    end_date="20240331",
                    revenue=250.0,
                ),
            ],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    with pytest.raises(QuantError) as exc_info:
        update(
            store,
            {
                "tushare": TushareSource(
                    client=conflict_client, financial_batch_mode="vip"
                )
            },
            cfg,
            trade_date=date(2024, 4, 30),
            datasets=["financial_pit"],
        )
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    wm_after_fail = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert wm_after_fail is not None
    assert wm_after_fail.note == "2024-04-29"
    d1_cp = store.get_checkpoint("financial_pit", "ann:2024-04-30")
    assert d1_cp is not None
    assert d1_cp.status == "failed"
    canonical_after_fail = store.read_canonical("financial_pit")
    assert set(canonical_after_fail["ann_date"]) == {date(2024, 4, 29)}

    # Once conflict is resolved, retry writes 2024-04-30 and advances watermark
    fixed_client = FakeFinancialTushareClient(
        data={
            "income": [
                d0_row,
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    end_date="20240331",
                    revenue=250.0,
                ),
            ],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    update(
        store,
        {"tushare": TushareSource(client=fixed_client, financial_batch_mode="vip")},
        cfg,
        trade_date=date(2024, 4, 30),
        datasets=["financial_pit"],
    )
    wm_after_retry = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert wm_after_retry is not None
    assert wm_after_retry.note == "2024-04-30"
    canonical_after_retry = store.read_canonical("financial_pit")
    assert set(canonical_after_retry["ann_date"]) == {
        date(2024, 4, 29),
        date(2024, 4, 30),
    }


def test_t163_vip_by_ann_date_unstrict_dirty_counting_raw_ownership_and_14_requests(
    caplog: pytest.LogCaptureFixture,
) -> None:
    target = date(2024, 4, 30)
    dual_bad_income = {
        "ts_code": "NOT_A_CODE",
        "ann_date": "",
        "f_ann_date": "INVALID_DATE",
        "end_date": "20240315",
        "report_type": "1",
        "update_flag": "9",
        "revenue": float("inf"),
        "oper_cost": None,
        "operate_profit": None,
        "n_income": "nan",
        "n_income_attr_p": None,
    }
    client = _UnstrictFinancialTushareClient(
        data={
            "income": [
                # Duplicated within one query -> single-query dedupe keeps 1 per branch;
                # cross-branch (ann_date + f_ann_date) counts 2 and stops before bad fields.
                dual_bad_income,
                dict(dual_bad_income),
                # Valid non-target-date conflicting rows are excluded cleanly (no conflict/count)
                _t163_income_row(
                    ts_code="600001.SH",
                    ann_date="20240429",
                    f_ann_date="20240429",
                    revenue=10.0,
                ),
                _t163_income_row(
                    ts_code="600001.SH",
                    ann_date="20240429",
                    f_ann_date="20240429",
                    revenue=20.0,
                ),
                # Supported f_ann-only paths on rt=1 and rt=4
                _t163_income_row(
                    ts_code="600000.SH",
                    ann_date="20240415",
                    f_ann_date="20240430",
                    report_type="1",
                    revenue=111.0,
                ),
                _t163_income_row(
                    ts_code="600002.SH",
                    ann_date=None,
                    f_ann_date="20240430",
                    report_type="4",
                    revenue=222.0,
                ),
                # Raw hit (f_ann_raw == D) with different canonical ann_date (rt=5 keeps 2024-04-20)
                _t163_income_row(
                    ts_code="600003.SH",
                    ann_date="20240420",
                    f_ann_date="20240430",
                    report_type="5",
                    revenue=333.0,
                ),
            ],
            "balancesheet": [
                # Raw hit (ann_raw == D) whose canonical ann_date is later (max -> 2024-05-15)
                {
                    "ts_code": "600000.SH",
                    "ann_date": "20240430",
                    "f_ann_date": "20240515",
                    "end_date": "20240331",
                    "report_type": "1",
                    "update_flag": "0",
                    "total_assets": 7000.0,
                },
                # Dual-bad announcement row on balancesheet (1 branch only)
                {
                    "ts_code": "BAD",
                    "ann_date": None,
                    "f_ann_date": "",
                    "end_date": "20240315",
                    "report_type": "1",
                    "update_flag": "bad",
                    "total_assets": float("inf"),
                },
            ],
            "cashflow": [
                # Supported f_ann-only path on cashflow rt=1
                {
                    "ts_code": "600000.SH",
                    "ann_date": "20240410",
                    "f_ann_date": "20240430",
                    "end_date": "20240331",
                    "report_type": "1",
                    "update_flag": "0",
                    "n_cashflow_act": 444.0,
                },
            ],
            "fina_indicator": [
                # fina_indicator ignores f_ann_date: missing ann_date counts missing_ann_date once
                {
                    "ts_code": "600000.SH",
                    "ann_date": "",
                    "f_ann_date": "20240430",
                    "end_date": "20240331",
                    "roe_waa": 5.0,
                },
                # Non-target ann_date with f_ann_date == D must be excluded cleanly
                {
                    "ts_code": "600001.SH",
                    "ann_date": "20240429",
                    "f_ann_date": "20240430",
                    "end_date": "20240331",
                    "roe_waa": 6.0,
                },
            ],
        }
    )
    source = TushareSource(client=client, financial_batch_mode="vip")
    with caplog.at_level(logging.WARNING, logger="qw.data.sources.tushare"):
        df = source.fetch_financial_pit_by_ann_date(target)

    # Exact 14 first-page requests preserved
    first_page_calls = [
        (ep, kw) for ep, kw in client.calls if int(kw.get("offset", 0)) == 0
    ]
    assert len(first_page_calls) == 14
    counts_by_ep = Counter(ep for ep, _ in first_page_calls)
    assert counts_by_ep == {
        "income_vip": 5,
        "cashflow_vip": 5,
        "balancesheet_vip": 3,
        "fina_indicator_vip": 1,
    }
    assert all(
        "f_ann_date" not in kw
        for ep, kw in first_page_calls
        if ep in {"balancesheet_vip", "fina_indicator_vip"}
    )

    # Expected retained rows (non-target 600001 excluded; raw hits retained with canonical ann_date)
    assert "XSHG:600001" not in set(df["instrument_id"])
    assert _row(
        df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="revenue",
    )["ann_date"] == date(2024, 4, 30)
    assert _row(
        df,
        instrument_id="XSHG:600002",
        report_period_end=date(2024, 3, 31),
        field="revenue",
    )["value"] == pytest.approx(222.0)
    rt5_row = _row(
        df,
        instrument_id="XSHG:600003",
        report_period_end=date(2024, 3, 31),
        field="revenue",
    )
    assert rt5_row["ann_date"] == date(2024, 4, 20)
    assert rt5_row["value"] == pytest.approx(333.0)
    bs_row = _row(
        df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="total_assets",
    )
    assert bs_row["ann_date"] == date(2024, 5, 15)
    assert bs_row["value"] == pytest.approx(7000.0)
    cf_row = _row(
        df,
        instrument_id="XSHG:600000",
        report_period_end=date(2024, 3, 31),
        field="ocf",
    )
    assert cf_row["ann_date"] == date(2024, 4, 30)
    assert cf_row["value"] == pytest.approx(444.0)
    assert df.loc[df["statement"] == "fina_indicator"].empty

    # Dual-bad dates counted per branch (2 income + 1 balancesheet + 1 fina_indicator = 4),
    # and stopped early without incrementing any other dirty-field counter.
    assert source.last_financial_pit_dropped_counts == {
        "non_standard_period": 0,
        "b_share": 0,
        "invalid_instrument": 0,
        "missing_ann_date": 4,
        "ann_date_before_period_end": 0,
        "unknown_report_type": 0,
        "malformed_update_flag": 0,
        "non_finite_value": 0,
    }
    assert any(
        "tushare financial_pit dropped dirty rows:" in rec.message
        and "missing_ann_date=4" in rec.message
        and "invalid_instrument=0" in rec.message
        and "non_finite_value=0" in rec.message
        for rec in caplog.records
    )


def test_t163_vip_by_ann_date_diagnostics_visible_when_conflict_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    dual_bad_row = {
        "ts_code": "INVALID",
        "ann_date": None,
        "f_ann_date": "BAD",
        "end_date": "20240315",
        "report_type": "1",
        "update_flag": "9",
        "revenue": float("inf"),
        "oper_cost": None,
        "operate_profit": None,
        "n_income": "nan",
        "n_income_attr_p": None,
    }
    # Place conflicting rows BEFORE dirty rows to prove full-batch scan runs before raising.
    client = _UnstrictFinancialTushareClient(
        branch_rows={
            ("income", "1", "ann_date"): [
                _t163_income_row(revenue=100.0),
                dual_bad_row,
                _t163_income_row(
                    ts_code="600001.SH",
                    update_flag="9",
                    revenue=float("inf"),
                ),
            ],
            ("income", "1", "f_ann_date"): [
                _t163_income_row(revenue=200.0),
                dict(dual_bad_row),
                _t163_income_row(
                    ts_code="600002.SH",
                    revenue=float("inf"),
                    n_income="nan",
                ),
            ],
        }
    )
    source = TushareSource(client=client, financial_batch_mode="vip")
    with (
        caplog.at_level(logging.WARNING, logger="qw.data.sources.tushare"),
        pytest.raises(QuantError) as exc_info,
    ):
        source.fetch_financial_pit_by_ann_date(date(2024, 4, 30))

    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert exc_info.value.details == {
        "instrument_id": "XSHG:600000",
        "field": "revenue",
        "report_period": 202401,
        "ann_date": "2024-04-30",
        "update_flag": 0,
        "report_type": "1",
        "conflicting_values": [100.0, 200.0],
    }
    assert source.last_financial_pit_dropped_counts == {
        "non_standard_period": 0,
        "b_share": 0,
        "invalid_instrument": 0,
        "missing_ann_date": 2,
        "ann_date_before_period_end": 0,
        "unknown_report_type": 0,
        "malformed_update_flag": 1,
        "non_finite_value": 2,
    }
    assert any(
        "tushare financial_pit dropped dirty rows:" in rec.message
        and "missing_ann_date=2" in rec.message
        and "malformed_update_flag=1" in rec.message
        and "non_finite_value=2" in rec.message
        for rec in caplog.records
    )


def test_t163_cli_financial_update_conflict_exits_blocked_and_writes_run_meta(
    tmp_path: Path,
) -> None:
    assert DATA_QUALITY_BLOCKER in FROZEN_ERROR_CODES
    data_dir = tmp_path / "data"
    runs_dir = tmp_path / "runs"
    store = DataStore(data_dir)
    store.write_canonical(
        "trade_cal",
        _trade_cal_df(
            [
                (date(2024, 4, 26), True),
                (date(2024, 4, 29), True),
                (date(2024, 4, 30), True),
            ]
        ),
    )
    d0_row = _t163_income_row(
        ann_date="20240429",
        f_ann_date="20240429",
        end_date="20240331",
        revenue=100.0,
    )
    # Seed prior day clean update so watermark & canonical exist prior to failing CLI run
    update(
        store,
        {
            "tushare": TushareSource(
                client=FakeFinancialTushareClient(
                    data={
                        "income": [d0_row],
                        "balancesheet": [],
                        "cashflow": [],
                        "fina_indicator": [],
                    }
                ),
                financial_batch_mode="vip",
            )
        },
        _financial_only_config(),
        trade_date=date(2024, 4, 29),
        datasets=["financial_pit"],
    )

    conflict_client = FakeFinancialTushareClient(
        data={
            "income": [
                d0_row,
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    end_date="20240331",
                    revenue=100.0,
                ),
                _t163_income_row(
                    ann_date="20240430",
                    f_ann_date="20240430",
                    end_date="20240331",
                    revenue=200.0,
                ),
            ],
            "balancesheet": [],
            "cashflow": [],
            "fina_indicator": [],
        }
    )
    conflict_source = TushareSource(client=conflict_client, financial_batch_mode="vip")

    def _factory(cfg: SourcesConfig, paths: RuntimePathsConfig) -> dict[str, Any]:
        return {"tushare": conflict_source}

    rc = main(
        [
            "data",
            "update",
            "--date",
            "2024-04-30",
            "--datasets",
            "financial_pit",
            "--data-dir",
            str(data_dir),
            "--runs-dir",
            str(runs_dir),
            "--skip-quality",
        ],
        source_factory=_factory,
    )

    assert rc == EXIT_BLOCKED
    metas = _load_all_run_metas(runs_dir)
    assert len(metas) == 1
    assert metas[0].status == "blocked"
    assert metas[0].error_code == DATA_QUALITY_BLOCKER
    assert metas[0].params["datasets"] == ["financial_pit"]
    assert metas[0].finished_at is not None

    wm = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert wm is not None
    assert wm.note == "2024-04-29"
    d1_cp = store.get_checkpoint("financial_pit", "ann:2024-04-30")
    assert d1_cp is not None
    assert d1_cp.status == "failed"
    canonical = store.read_canonical("financial_pit")
    assert set(canonical["ann_date"]) == {date(2024, 4, 29)}
