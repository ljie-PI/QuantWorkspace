"""Offline E2E, regression, and concurrency tests for DataReadiness (Issue #86 / T1.6.7)."""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import logging
import os
import struct
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from conftest import seed_layer1_qa_records

from qw.core.calendar import TradingCalendar
from qw.core.config import (
    DatasetRouteConfig,
    QualityThresholdsConfig,
    RuntimePathsConfig,
    SourcesConfig,
)
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import (
    EndpointCapability,
    QualityCheckItem,
    QualityReport,
    QualityScope,
)
from qw.core.run_log import SHANGHAI_TZ
from qw.data._canonical_io import lock_test_options
from qw.data.cli import (
    EXIT_BLOCKED,
    EXIT_FAILED,
    EXIT_OK,
    SourceFactory,
    register_data_subcommands,
)
from qw.data.qlib_export import export_qlib
from qw.data.qlib_financial_export import (
    QLIB_PIT_DATA_FORMAT,
    QLIB_PIT_RECORD_SIZE,
    export_qlib_financial,
)
from qw.data.quality_evidence import policy_fingerprint
from qw.data.readiness import (
    DataReadiness,
    ExportReadiness,
    _build_layer1_blocking_error,
    _select_blocking_report_uri,
)
from qw.data.store import CANONICAL_SPECS, DataStore
from qw.data.sync import DataSyncer
from qw.data.universe import UniversePolicy


def _empty_canonical(dataset: str) -> pd.DataFrame:
    return pd.DataFrame(columns=list(CANONICAL_SPECS[dataset].columns))


def run_data_cli(
    argv: Sequence[str],
    *,
    source_factory: SourceFactory | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> int:
    parser = argparse.ArgumentParser(prog="qw")
    subparsers = parser.add_subparsers(dest="command")
    register_data_subcommands(
        subparsers,
        source_factory=source_factory,
        now_fn=now_fn,
    )
    args = parser.parse_args(["data", *argv])
    handler = getattr(args, "handler", None)
    assert callable(handler)
    return int(handler(args))

# ---------------------------------------------------------------------------
# Reusable offline fixture builders & fake adapters
# ---------------------------------------------------------------------------

_DEFAULT_NOW = datetime(2026, 6, 30, 16, 0, tzinfo=SHANGHAI_TZ)


def _fixed_now(dt: datetime = _DEFAULT_NOW):
    return lambda: dt


def _make_trade_cal_df(
    start: date,
    end: date,
    *,
    closed_dates: set[date] | None = None,
    open_overrides: set[date] | None = None,
) -> pd.DataFrame:
    closed = closed_dates or set()
    forced_open = open_overrides or set()
    rows: list[dict[str, Any]] = []
    cur = start
    while cur <= end:
        is_open = (cur.weekday() < 5 and cur not in closed) or (cur in forced_open)
        for exch in ("XSHG", "XSHE"):
            rows.append(
                {
                    "exchange": exch,
                    "trade_date": cur,
                    "is_open": is_open,
                }
            )
        cur += timedelta(days=1)
    return pd.DataFrame(rows)


def _make_stock_basic_df(
    instruments: Sequence[str],
    *,
    list_date: date = date(2020, 1, 2),
) -> pd.DataFrame:
    rows = []
    for inst in instruments:
        exch, code = inst.split(":")
        rows.append(
            {
                "instrument_id": inst,
                "symbol": code,
                "exchange": exch,
                "board": "main",
                "list_status": "L",
                "list_date": list_date,
                "delist_date": None,
            }
        )
    return pd.DataFrame(rows)


def _make_daily_df(
    trade_date: date,
    instruments: Sequence[str],
    *,
    close: float = 10.0,
    close_by_inst: Mapping[str, float] | None = None,
    volume: int = 100_000,
    turnover_cny: float | None = None,
    source: str = "tushare",
    invalid_ohlc: bool = False,
) -> pd.DataFrame:
    rows = []
    for inst in instruments:
        px = float(close_by_inst[inst]) if close_by_inst and inst in close_by_inst else float(close)
        open_px = px
        high_px = px * 0.5 if invalid_ohlc else px * 1.02
        low_px = px * 1.5 if invalid_ohlc else px * 0.98
        t_cny = float(turnover_cny) if turnover_cny is not None else float(px * volume)
        rows.append(
            {
                "trade_date": trade_date,
                "instrument_id": inst,
                "open": open_px,
                "high": high_px,
                "low": low_px,
                "close": px,
                "pre_close": px,
                "volume_shares": int(volume),
                "turnover_cny": t_cny,
                "source": source,
            }
        )
    return pd.DataFrame(rows)


def _make_adj_df(
    trade_date: date,
    instruments: Sequence[str],
    *,
    factor: float = 1.0,
    source: str = "tushare",
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "trade_date": trade_date,
                "instrument_id": inst,
                "adj_factor": float(factor),
                "source": source,
            }
            for inst in instruments
        ]
    )


def _make_daily_basic_df(
    trade_date: date,
    instruments: Sequence[str],
    *,
    turnover_rate: float = 1.5,
    source: str = "tushare",
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "trade_date": trade_date,
                "instrument_id": inst,
                "turnover_rate": float(turnover_rate),
                "circ_mv_cny": 1e10,
                "total_mv_cny": 1.2e10,
                "pe_ttm": 12.5,
                "pb": 1.4,
                "source": source,
            }
            for inst in instruments
        ]
    )


def _make_stk_limit_df(
    trade_date: date,
    instruments: Sequence[str],
    *,
    up_limit: float = 11.0,
    down_limit: float = 9.0,
    source: str = "tushare",
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "trade_date": trade_date,
                "instrument_id": inst,
                "up_limit": float(up_limit),
                "down_limit": float(down_limit),
                "source": source,
            }
            for inst in instruments
        ]
    )


def _make_suspend_df(
    trade_date: date,
    instruments: Sequence[str],
    *,
    suspend_type: str = "S",
    source: str = "tushare",
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "trade_date": trade_date,
                "instrument_id": inst,
                "suspend_type": suspend_type,
                "source": source,
            }
            for inst in instruments
        ]
    )


def _make_index_daily_df(
    trade_date: date,
    index_id: str = "XSHG:000300",
    *,
    close: float = 3500.0,
    source: str = "tushare",
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "trade_date": trade_date,
                "index_id": index_id,
                "open": float(close),
                "high": float(close * 1.01),
                "low": float(close * 0.99),
                "close": float(close),
                "source": source,
            }
        ]
    )


def _make_dividend_df(
    instrument_id: str,
    ex_date: date,
    *,
    cash_div: float = 0.5,
    share_div: float = 0.0,
    source: str = "tushare",
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "instrument_id": instrument_id,
                "end_date": date(ex_date.year - 1, 12, 31),
                "ann_date": ex_date - timedelta(days=10),
                "record_date": ex_date - timedelta(days=1),
                "ex_date": ex_date,
                "pay_date": ex_date + timedelta(days=2),
                "div_listdate": None,
                "cash_div_per_share": float(cash_div),
                "bonus_ratio": float(share_div),
                "source": source,
            }
        ]
    )


def _period_int_from_end(period_end: date) -> int:
    quarter = (period_end.month - 1) // 3 + 1
    return period_end.year * 100 + quarter


def _make_financial_pit_df(
    rows_spec: Sequence[tuple[str, date, date | None, str, float, int]],
    *,
    source: str = "tushare",
) -> pd.DataFrame:
    """Build financial_pit DataFrame from (inst, period_end, ann_date, field, value, flag)."""
    rows = []
    for inst, period_end, ann_date, field_name, value, uflag in rows_spec:
        rows.append(
            {
                "instrument_id": inst,
                "report_period_end": period_end,
                "report_period": _period_int_from_end(period_end),
                "ann_date": ann_date,
                "update_flag": int(uflag),
                "report_type": "1",
                "statement": "income",
                "field": field_name,
                "metric_kind": "flow_ytd",
                "value": float(value),
                "source": source,
            }
        )
    return pd.DataFrame(rows)


def _make_sources_config(
    *,
    quality: QualityThresholdsConfig | None = None,
    daily_verify: list[str] | None = None,
    daily_fallback: list[str] | None = None,
    include_financial: bool = True,
) -> SourcesConfig:
    datasets: dict[str, DatasetRouteConfig] = {
        "trade_cal": DatasetRouteConfig(primary="tushare"),
        "stock_basic": DatasetRouteConfig(primary="tushare"),
        "namechange": DatasetRouteConfig(primary="tushare"),
        "industry_map": DatasetRouteConfig(primary="tushare"),
        "daily": DatasetRouteConfig(
            primary="tushare",
            fallback=list(daily_fallback or []),
            daily_verify=list(daily_verify or []),
        ),
        "adj_factor": DatasetRouteConfig(
            primary="tushare",
            fallback=list(daily_fallback or []),
        ),
        "dividend": DatasetRouteConfig(primary="tushare"),
        "daily_basic": DatasetRouteConfig(primary="tushare"),
        "index_daily": DatasetRouteConfig(primary="tushare"),
        "stk_limit": DatasetRouteConfig(primary="tushare"),
        "suspend": DatasetRouteConfig(primary="tushare"),
    }
    if include_financial:
        datasets["financial_pit"] = DatasetRouteConfig(
            primary="tushare",
            fallback=[],
            forbid_cross_source_mix=True,
        )
    return SourcesConfig(
        datasets=datasets,
        quality=quality or QualityThresholdsConfig(),
    )


def _write_sources_yaml(path: Path, cfg: SourcesConfig) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = cfg.model_dump(mode="json")
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return path


def _snapshot_tree(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        str(p.relative_to(root)): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _latest_run_meta(runs_dir: Path) -> dict[str, Any]:
    metas = sorted(runs_dir.glob("*/run_meta.json"))
    assert metas, f"expected at least one run_meta.json under {runs_dir}"
    return json.loads(metas[-1].read_text(encoding="utf-8"))


class _FakeSource:
    """Configurable offline DataSource + FinancialPitDataSource fake."""

    def __init__(
        self,
        name: str = "tushare",
        *,
        trade_cal: pd.DataFrame | None = None,
        stock_basic: pd.DataFrame | None = None,
        daily_by_date: Mapping[date, pd.DataFrame] | None = None,
        adj_by_date: Mapping[date, pd.DataFrame] | None = None,
        daily_basic_by_date: Mapping[date, pd.DataFrame] | None = None,
        stk_limit_by_date: Mapping[date, pd.DataFrame] | None = None,
        suspend_by_date: Mapping[date, pd.DataFrame] | None = None,
        index_daily_by_id: Mapping[str, pd.DataFrame] | None = None,
        dividends: pd.DataFrame | None = None,
        financial_by_ann: Mapping[date, pd.DataFrame] | None = None,
        financial_by_period: Mapping[date, pd.DataFrame] | None = None,
        spot_snapshot: pd.DataFrame | None = None,
        spot_error: Exception | None = None,
    ) -> None:
        self.name = name
        self.trade_cal = trade_cal if trade_cal is not None else pd.DataFrame()
        self.stock_basic = stock_basic if stock_basic is not None else pd.DataFrame()
        self.daily_by_date: dict[date, pd.DataFrame] = dict(daily_by_date or {})
        self.adj_by_date: dict[date, pd.DataFrame] = dict(adj_by_date or {})
        self.daily_basic_by_date: dict[date, pd.DataFrame] = dict(daily_basic_by_date or {})
        self.stk_limit_by_date: dict[date, pd.DataFrame] = dict(stk_limit_by_date or {})
        self.suspend_by_date: dict[date, pd.DataFrame] = dict(suspend_by_date or {})
        self.index_daily_by_id: dict[str, pd.DataFrame] = dict(index_daily_by_id or {})
        self.dividends = dividends if dividends is not None else pd.DataFrame()
        self.financial_by_ann: dict[date, pd.DataFrame] = dict(financial_by_ann or {})
        self.financial_by_period: dict[date, pd.DataFrame] = dict(financial_by_period or {})
        self.spot_snapshot = spot_snapshot
        self.spot_error = spot_error
        self.calls: list[tuple[str, Any]] = []

    def probe(self) -> dict[str, EndpointCapability]:
        return {}

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        self.calls.append(("fetch_trade_cal", (start, end)))
        if self.trade_cal.empty:
            return _empty_canonical("trade_cal")
        mask = (self.trade_cal["trade_date"] >= start) & (self.trade_cal["trade_date"] <= end)
        return self.trade_cal.loc[mask].copy()

    def fetch_stock_basic(self) -> pd.DataFrame:
        self.calls.append(("fetch_stock_basic", None))
        if self.stock_basic.empty:
            return _empty_canonical("stock_basic")
        return self.stock_basic.copy()

    def fetch_namechange(self) -> pd.DataFrame:
        self.calls.append(("fetch_namechange", None))
        return _empty_canonical("namechange")

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        self.calls.append(("fetch_daily_by_date", trade_date))
        df = self.daily_by_date.get(trade_date)
        return df.copy() if df is not None and not df.empty else _empty_canonical("daily")

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        self.calls.append(("fetch_adj_factor_by_date", trade_date))
        df = self.adj_by_date.get(trade_date)
        return df.copy() if df is not None and not df.empty else _empty_canonical("adj_factor")

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        self.calls.append(("fetch_daily_basic_by_date", trade_date))
        df = self.daily_basic_by_date.get(trade_date)
        return df.copy() if df is not None and not df.empty else _empty_canonical("daily_basic")

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        self.calls.append(("fetch_stk_limit_by_date", trade_date))
        df = self.stk_limit_by_date.get(trade_date)
        return df.copy() if df is not None and not df.empty else _empty_canonical("stk_limit")

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        self.calls.append(("fetch_suspend_by_date", trade_date))
        df = self.suspend_by_date.get(trade_date)
        return df.copy() if df is not None and not df.empty else _empty_canonical("suspend")

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        self.calls.append(("fetch_dividends", (start, end)))
        if self.dividends.empty:
            return _empty_canonical("dividend")
        mask = (self.dividends["ex_date"] >= start) & (self.dividends["ex_date"] <= end)
        out = self.dividends.loc[mask].copy()
        return out if not out.empty else _empty_canonical("dividend")

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        self.calls.append(("fetch_index_daily", (index_id, start, end)))
        df = self.index_daily_by_id.get(index_id)
        if df is None or df.empty:
            return _empty_canonical("index_daily")
        mask = (df["trade_date"] >= start) & (df["trade_date"] <= end)
        out = df.loc[mask].copy()
        return out if not out.empty else _empty_canonical("index_daily")

    def fetch_industry_map(self) -> pd.DataFrame:
        self.calls.append(("fetch_industry_map", None))
        return _empty_canonical("industry_map")

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        self.calls.append(("fetch_market_spot_snapshot", None))
        if self.spot_error is not None:
            raise self.spot_error
        if self.spot_snapshot is None:
            raise QuantError(code=SOURCE_UNSUPPORTED, message=f"{self.name} spot unsupported")
        return self.spot_snapshot.copy()

    # FinancialPitDataSource protocol
    def resolve_financial_batch_mode(self) -> Literal["vip", "by_symbol"]:
        return "vip"

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        self.calls.append(("fetch_financial_pit_by_period", period))
        df = self.financial_by_period.get(period)
        return df.copy() if df is not None and not df.empty else _empty_canonical("financial_pit")

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        self.calls.append(("fetch_financial_pit_by_ann_date", ann_date))
        df = self.financial_by_ann.get(ann_date)
        return df.copy() if df is not None and not df.empty else _empty_canonical("financial_pit")

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        self.calls.append(("fetch_financial_pit_by_symbol", (instrument_id, start, end)))
        return _empty_canonical("financial_pit")


def _seed_minimal_store(
    root: Path,
    dates: Sequence[date],
    *,
    instruments: Sequence[str] = ("XSHG:600000", "XSHE:000001"),
    financial_rows: Sequence[tuple[str, date, date | None, str, float, int]] = (),
    cal_start: date | None = None,
    cal_end: date | None = None,
    closed_dates: set[date] | None = None,
) -> DataStore:
    store = DataStore(root)
    c_start = cal_start or min(dates)
    c_end = cal_end or max(dates)
    store.write_canonical(
        "trade_cal", _make_trade_cal_df(c_start, c_end, closed_dates=closed_dates)
    )
    store.write_canonical("stock_basic", _make_stock_basic_df(instruments))
    for td in dates:
        store.write_canonical("daily", _make_daily_df(td, instruments))
        store.write_canonical("adj_factor", _make_adj_df(td, instruments))
    if financial_rows:
        store.write_canonical("financial_pit", _make_financial_pit_df(financial_rows))
    return store


# ---------------------------------------------------------------------------
# Section A: Q9 Seed Unification & Legacy Schema Contract
# ---------------------------------------------------------------------------


def test_modern_identity_keeps_old_windows_and_pre_policy_qa_blocked(
    tmp_path: Path, seed_layer1_qa: Any
) -> None:
    from qw._phase1_identity import SCOPE_FILE, scope_intent
    from qw.data._stock_identity import AUDIT_DIR
    from qw.data.adjust import compute_pit_adjusted_bars
    from qw.data.universe import build_universe

    start = date(2026, 12, 16)
    target = date(2026, 12, 30)
    scope = scope_intent(start, target, warmup_start=date(2026, 9, 14))
    store = _seed_minimal_store(tmp_path / "store", [start], instruments=["XSHG:600018"])
    store.write_canonical(
        "stock_basic", _make_stock_basic_df(("XSHG:600018",), list_date=date(2006, 10, 26))
    )
    seed_layer1_qa(store, [start], scope="market")
    (store.root / SCOPE_FILE).write_text(json.dumps(scope), encoding="utf-8")
    audit = store.root / AUDIT_DIR
    audit.mkdir()
    (audit / "fixture.json").write_text(
        json.dumps(
            {
                "scope": scope,
                "finalized": True,
                "status": "ready",
                "quarantine": [
                    {"request_status": "D", "returned_status": "D", "raw_code": "T600018.SH"}
                ],
                "current": [
                    {
                        "request_status": "L",
                        "returned_status": "L",
                        "raw_code": "600018.SH",
                        "raw_row": {"name": "上港集团", "exchange": "SSE", "list_date": "20061026"},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(QuantError, match="precedes the 600018 modern listing"):
        compute_pit_adjusted_bars(store, start, start_date=date(2006, 9, 25))
    with pytest.raises(QuantError, match="daily.trade_date crosses modern listing"):
        store.write_canonical("daily", _make_daily_df(date(2006, 9, 25), ["XSHG:600018"]))
    store.write_canonical("daily", _make_daily_df(date(2006, 10, 26), ["XSHG:600018"]))
    with pytest.raises(QuantError, match="stale"):
        DataReadiness(store).require_export(ExportReadiness(market_dates=(start,)))
    with pytest.raises(QuantError, match="predecessor|calendar"):
        DataReadiness(store).check(start, layer="1")

    warmup = date(2026, 9, 14)
    weekdays = list(pd.bdate_range(warmup, start).date)
    store.write_canonical(
        "trade_cal",
        _make_trade_cal_df(
            warmup,
            start,
            closed_dates={day.date() for day in pd.date_range(warmup, start) if day.weekday() >= 5},
        ),
    )
    store.write_canonical(
        "daily",
        pd.concat([_make_daily_df(day, ["XSHG:600018"]) for day in weekdays[-21:]]),
        source="tushare",
    )
    store.write_canonical(
        "adj_factor",
        pd.concat([_make_adj_df(day, ["XSHG:600018"]) for day in weekdays[-21:]]),
        source="tushare",
    )
    assert build_universe(store, start)["instrument_id"].tolist() == ["XSHG:600018"]
    assert compute_pit_adjusted_bars(store, start, start_date=start)["tr_close"].tolist() == [10.0]
    assert compute_pit_adjusted_bars(store, start)["trade_date"].tolist() == [start]
    scoped_bar = _make_daily_df(start, ["XSHG:600018"])
    store.write_canonical("daily", scoped_bar.assign(pre_close=9.99))
    assert not compute_pit_adjusted_bars(store, start).empty
    store.write_canonical("daily", scoped_bar.assign(pre_close=9.9899))
    with pytest.raises(QuantError, match="unexplained 600018 transition"):
        compute_pit_adjusted_bars(store, start)
    store.write_canonical("daily", scoped_bar)
    readiness = DataReadiness(store)
    readiness.check(start, layer="1").require_ready()
    out = tmp_path / "scoped-qlib"

    def reject(message: str) -> None:
        with pytest.raises(QuantError, match=message):
            export_qlib(store, out, end=start)
        assert not out.exists()

    reject("visible financial PIT")
    store.write_canonical(
        "financial_pit",
        _make_financial_pit_df([("XSHG:600000", date(2026, 9, 30), start, "revenue", 120.0, 0)]),
    )
    reject("visible financial PIT")
    store.write_canonical(
        "financial_pit",
        _make_financial_pit_df(
            [("XSHG:600000", date(2025, 12, 31), date(2026, 3, 31), "revenue", 100.0, 0)]
        ),
    )
    reject("financial_pit")
    readiness.check(start, scope="financial_pit", layer="1").require_ready()
    store.write_canonical(
        "financial_pit",
        _make_financial_pit_df(
            [("XSHG:600000", date(2025, 12, 31), date(2026, 3, 31), "revenue", 101.0, 0)]
        ),
    )
    reject("stale")
    readiness.check(start, scope="financial_pit", layer="1").require_ready()
    reject("benchmark XSHG:000300")
    store.write_canonical(
        "index_daily",
        pd.DataFrame(
            [
                {
                    "trade_date": start,
                    "index_id": "XSHG:000300",
                    "open": 3900.0,
                    "high": 4000.0,
                    "low": 3890.0,
                    "close": 3950.0,
                    "source": "tushare",
                }
            ]
        ),
    )
    readiness.check(start, layer="1").require_ready()
    from types import SimpleNamespace

    from qw.data.sources.akshare import AKShareSource

    queried: list[str] = []

    def components(*, symbol: str) -> pd.DataFrame:
        queried.append(symbol)
        return pd.DataFrame({"代码": ["T00018.SH", "000001"]})

    akshare = AKShareSource(
        stock_identity_root=store.root,
        client=SimpleNamespace(
            stock_board_industry_name_em=lambda: pd.DataFrame(
                {
                    "板块名称": ["测试行业"],
                    "板块代码": ["BK1234"],
                }
            ),
            stock_board_industry_cons_em=components,
        ),
    )
    for _ in range(2):
        assert akshare.fetch_industry_map()["industry_l1"].tolist() == ["测试行业"]
    assert queried == ["BK1234", "BK1234"]
    assert len(list((audit / "rows").glob("*.json"))) == 1
    result = export_qlib(store, out, end=start)
    assert result.manifest.start_date == result.manifest.end_date == start
    assert result.manifest.financial_exported
    assert result.manifest.benchmarks == ["SH000300"]
    assert result.manifest.identity_scope is not None
    assert (
        result.manifest.identity_scope["quarantine_observations_including_replays"]["T00018.SH"]
        == 2
    )

    calls: list[tuple[str, date | None, date | None]] = []

    class ScopedFinancialSource(_FakeSource):
        def resolve_financial_batch_mode(self):
            pytest.fail("A scoped DataSyncer must not resolve VIP permissions")

        def fetch_financial_pit_by_symbol(self, instrument_id, start=None, end=None):
            calls.append((instrument_id, start, end))
            return _make_financial_pit_df(
                [("XSHG:600000", date(2025, 12, 31), date(2026, 3, 31), "revenue", 101.0, 0)]
            )

    window_start = date(2022, 1, 1)
    store.record_checkpoint(
        "financial_pit",
        "XSHG:600000:2022-01-01_2026-12-30",
        status="completed",
        source="tushare",
        row_count=1,
    )
    scoped_syncer = DataSyncer(
        store,
        {"tushare": ScopedFinancialSource("tushare")},
        _make_sources_config(),
    )
    for _ in range(2):
        scoped_syncer.sync(
            window_start,
            target,
            datasets=["financial_pit"],
            instruments=["XSHG:600000"],
        )
    assert calls == [("XSHG:600000", window_start, target)]
    with pytest.raises(QuantError, match="requires approved instrument"):
        scoped_syncer.update(target, datasets=["financial_pit"], instruments=["XSHE:000001"])


def test_unproven_stock_identity_cannot_publish_even_with_existing_market_qa(
    tmp_path: Path, seed_layer1_qa: Any
) -> None:
    from qw._phase1_identity import SCOPE_FILE, scope_intent
    from qw.data.adjust import compute_pit_adjusted_bars
    from qw.data.universe import build_universe

    old = date(2006, 9, 25)
    boundary = date(2006, 10, 26)
    target = date(2026, 12, 30)
    store = _seed_minimal_store(
        tmp_path / "store",
        [old, boundary, target],
        instruments=["XSHG:600018"],
        financial_rows=[("XSHG:600018", date(2023, 3, 31), date(2023, 4, 28), "revenue", 100, 0)],
    )
    seed_layer1_qa(store, [target], scope="market")
    (store.root / SCOPE_FILE).write_text(
        json.dumps(scope_intent(date(2026, 12, 16), target)), encoding="utf-8"
    )

    with pytest.raises(QuantError, match="identity coverage is unproven") as exc:
        DataReadiness(store).check(target, layer="1")
    assert exc.value.code == DATA_QUALITY_BLOCKER

    with pytest.raises(QuantError, match="identity coverage is unproven"):
        compute_pit_adjusted_bars(store, target, start_date=old)
    with pytest.raises(QuantError, match="identity coverage is unproven"):
        build_universe(store, target)

    unified = tmp_path / "unified"
    with pytest.raises(QuantError, match="identity coverage is unproven"):
        export_qlib(store, unified, start=target, end=target)
    assert not unified.exists()

    financial = tmp_path / "financial"
    with pytest.raises(QuantError, match="identity coverage is unproven"):
        export_qlib_financial(store, financial, as_of_date=target)
    assert not financial.exists()


def test_q9_seed_helper_defaults_overrides_explicit_null_and_custom_policy(
    tmp_path: Path,
    seed_layer1_qa: Any,
) -> None:
    d1 = date(2026, 6, 1)
    d2 = date(2026, 6, 2)
    store = _seed_minimal_store(tmp_path / "store", [d1, d2])
    expected_gen_d1 = store.current_generation("market", d1)
    assert expected_gen_d1 > 0

    # 1. Default omitted args resolve current generation and built-in policy_fingerprint
    seed_layer1_qa(store, [d1], scope="market")
    df1 = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    row1 = df1.loc[df1["trade_date"] == d1].iloc[0]
    assert int(row1["data_generation"]) == expected_gen_d1
    assert row1["policy_fingerprint"] == policy_fingerprint("market", None)

    # 2. Custom sources_config computes matching custom policy_fingerprint
    custom_cfg = _make_sources_config(
        quality=QualityThresholdsConfig(coverage_drop_threshold=0.20)
    )
    seed_layer1_qa(store, [d2], scope="market", sources_config=custom_cfg)
    df2 = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    row2 = df2.loc[df2["trade_date"] == d2].iloc[0]
    assert row2["policy_fingerprint"] == policy_fingerprint("market", custom_cfg)
    assert row2["policy_fingerprint"] != policy_fingerprint("market", None)

    # 3. Explicit None persists Arrow NULL (not defaulted)
    seed_layer1_qa(store, [d1], scope="market", data_generation=None, policy_fingerprint=None)
    df3 = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    row3 = df3.loc[df3["trade_date"] == d1].iloc[0]
    assert pd.isna(row3["data_generation"])
    assert pd.isna(row3["policy_fingerprint"])

    # 4. Explicit valid-format mismatching overrides persist verbatim
    other_fp = "market-layer1-v99:" + ("0" * 64)
    seed_layer1_qa(store, [d2], scope="market", data_generation=999, policy_fingerprint=other_fp)
    df4 = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    row4 = df4.loc[df4["trade_date"] == d2].iloc[0]
    assert int(row4["data_generation"]) == 999
    assert row4["policy_fingerprint"] == other_fp


@pytest.mark.parametrize("old_version", (1, 2, 3))
def test_old_market_evidence_requires_a_fresh_layer1_check(
    tmp_path: Path, old_version: int
) -> None:
    td = date(2026, 6, 1)
    store = _seed_minimal_store(tmp_path / "store", [td], cal_start=td, cal_end=td)
    readiness = DataReadiness(store, now_fn=_fixed_now())
    current = readiness.check(td, scope="market", layer="1").reports[0]
    assert current.status == "pass"
    previous = store.read_quality_log_records(trade_date=td, layer="layer1")[-1]
    digest = (previous.policy_fingerprint or "").split(":")[-1]
    store.append_quality_log(
        previous.model_copy(update={"policy_fingerprint": f"market-layer1-v{old_version}:{digest}"})
    )
    request = ExportReadiness(market_dates=(td,), require_qa_passed=True)
    with pytest.raises(QuantError) as old:
        readiness.require_export(request)
    assert old.value.code == DATA_QUALITY_BLOCKER
    assert old.value.details["stale_reasons"] == ["policy_mismatch"]

    readiness.check(td, scope="market", layer="1")
    readiness.require_export(request)


def test_suspension_gap_revision_invalidates_ordinary_day_export_evidence(tmp_path: Path) -> None:
    sessions = [date(2026, 6, d) for d in (1, 2, 3, 4, 5, 8, 9, 10, 11)]
    inst = "XSHG:600000"
    store = _seed_minimal_store(
        tmp_path / "store",
        sessions,
        instruments=("XSHE:000001",),
        cal_start=sessions[0],
        cal_end=sessions[-1],
    )
    for td in sessions:
        store.write_canonical("adj_factor", _make_adj_df(td, (inst,)))
    for td in (sessions[0], sessions[-1]):
        store.write_canonical("daily", _make_daily_df(td, (inst,)))

    last = sessions[-1]
    request = ExportReadiness(market_dates=(last,))
    readiness = DataReadiness(store, now_fn=_fixed_now())
    readiness.check(last, scope="market", layer="1").require_ready()
    readiness.require_export(request)

    store.write_canonical("adj_factor", _make_adj_df(sessions[1], (inst,), factor=1.1))
    with pytest.raises(QuantError) as old:
        readiness.require_export(request)
    assert old.value.details["stale_reasons"] == ["generation_mismatch"]
    result = readiness.check(last, scope="market", layer="1")
    assert result.reports[0].status == "blocked"
    with pytest.raises(QuantError) as blocked:
        readiness.require_export(ExportReadiness(market_dates=(last,), require_qa_passed=False))
    assert blocked.value.details["blocked_count"] == 1


def test_calendar_change_invalidates_actual_suspension_gap_but_not_unrelated_future(
    tmp_path: Path,
) -> None:
    gap = date(2026, 6, 2)
    resumed = date(2026, 6, 16)
    distant = date(2026, 6, 26)
    continuous = "XSHE:000001"
    suspended = "XSHG:600000"
    sessions = [d.date() for d in pd.bdate_range(date(2026, 6, 1), distant) if d.date() != gap]
    store = _seed_minimal_store(
        tmp_path,
        sessions,
        instruments=(continuous,),
        cal_start=sessions[0],
        cal_end=distant,
        closed_dates={gap},
    )
    store.write_canonical(
        "stock_basic",
        _make_stock_basic_df([continuous, suspended]),
    )
    for td in sessions:
        store.write_canonical("adj_factor", _make_adj_df(td, [suspended]))
    for td in (sessions[0], resumed):
        store.write_canonical("daily", _make_daily_df(td, [suspended]))
    readiness = DataReadiness(store, now_fn=_fixed_now())
    readiness.check(resumed, scope="market", layer="1").require_ready()
    readiness.check(distant, scope="market", layer="1").require_ready()
    before = store.current_generation("market", resumed)
    unaffected = store.current_generation("market", distant)
    store.write_canonical("trade_cal", _make_trade_cal_df(gap, gap))
    assert store.current_generation("market", resumed) == before + 1
    assert store.current_generation("market", distant) == unaffected


def test_check_passes_the_explicit_data_dir_to_the_provider_factory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    td = date(2026, 6, 1)
    store = _seed_minimal_store(tmp_path / "actual", [td], cal_start=td, cal_end=td)
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "unused"))
    seen: list[Path] = []

    def factory(_config: SourcesConfig, runtime: RuntimePathsConfig) -> dict[str, _FakeSource]:
        seen.append(runtime.data_dir)
        return {}

    assert (
        run_data_cli(
            [
                "check",
                "--date",
                td.isoformat(),
                "--layer",
                "2",
                "--data-dir",
                str(store.root),
                "--runs-dir",
                str(tmp_path / "runs"),
            ],
            source_factory=factory,
            now_fn=_fixed_now(),
        )
        == EXIT_OK
    )
    assert seen == [store.root]


def test_legacy_quality_log_without_new_columns_is_stale_for_g0_and_g1_and_blocked_not_bypassable(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    d_written = date(2026, 6, 1)  # G > 0
    d_zero = date(2026, 6, 2)     # unwritten date (outside trade_cal too) -> G == 0
    d_blocked = date(2026, 6, 3)  # legacy blocked row
    store = _seed_minimal_store(
        tmp_path / "store",
        [d_written],
        cal_start=d_written,
        cal_end=d_written,
    )
    assert store.current_generation("market", d_written) > 0
    assert store.current_generation("market", d_zero) == 0

    # Write an actual legacy Parquet physically missing scope, data_generation,
    # policy_fingerprint, and evidence_seq.
    legacy_table = pa.table(
        {
            "trade_date": pa.array([d_written, d_zero, d_blocked], type=pa.date32()),
            "layer": pa.array(["layer1", "layer1", "layer1"], type=pa.string()),
            "status": pa.array(["pass", "pass", "blocked"], type=pa.string()),
            "blocker_count": pa.array([0, 0, 1], type=pa.int64()),
            "warning_count": pa.array([0, 0, 0], type=pa.int64()),
            "checked_at": pa.array([_DEFAULT_NOW] * 3, type=pa.timestamp("us", tz="UTC")),
            "available_at": pa.array([_DEFAULT_NOW] * 3, type=pa.timestamp("us", tz="UTC")),
            "availability_basis": pa.array(["observed"] * 3, type=pa.string()),
            "report_uri": pa.array([None, None, None], type=pa.string()),
        }
    )
    qlog_path = store.canonical_path("quality_log")
    qlog_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(legacy_table, qlog_path)

    readiness = DataReadiness(store, now_fn=_fixed_now())

    # Both G>0 and G=0 legacy 'pass' rows are rejected as stale by default
    for td in (d_written, d_zero):
        with pytest.raises(QuantError) as exc_info:
            readiness.require_export(ExportReadiness(market_dates=(td,), require_qa_passed=True))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["stale_count"] == 1
        assert exc_info.value.details["sample_stale_dates"] == [td.isoformat()]

    # Both G>0 and G=0 stale legacy rows are bypassable with require_qa_passed=False + warning
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        readiness.require_export(
            ExportReadiness(market_dates=(d_written, d_zero), require_qa_passed=False)
        )
    assert any("--allow-unverified" in rec.message for rec in caplog.records)

    # Legacy 'blocked' status is evaluated BEFORE generation/policy and CANNOT be bypassed
    with pytest.raises(QuantError) as blk_exc:
        readiness.require_export(
            ExportReadiness(market_dates=(d_blocked,), require_qa_passed=False)
        )
    assert blk_exc.value.code == DATA_QUALITY_BLOCKER
    assert blk_exc.value.details["blocked_count"] == 1
    assert blk_exc.value.details["sample_blocked_dates"] == [d_blocked.isoformat()]


# ---------------------------------------------------------------------------
# Section B: All 6 Mandatory E2E Tests from p1.6 Testing Decisions
# ---------------------------------------------------------------------------


def test_e2e1_financial_same_gen_pass_becomes_stale_after_canonical_write_both_exports_and_recovery(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    d1, d2 = date(2026, 6, 1), date(2026, 6, 2)
    fin_initial = [
        ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 1000.0, 0),
        ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "net_profit_attr", 100.0, 0),
    ]
    store = _seed_minimal_store(tmp_path / "store", [d1, d2], financial_rows=fin_initial)
    runs_dir = tmp_path / "runs"

    # Run Layer 1 QA for both market dates and financial_pit via DataReadiness.check
    readiness = DataReadiness(store, now_fn=_fixed_now())
    readiness.check(d1, scope="market", layer="1").require_ready()
    readiness.check(d2, scope="all", layer="1").require_ready()

    # Initial unified & standalone exports both pass by default
    unified_out = tmp_path / "qlib_unified"
    standalone_out = tmp_path / "qlib_fin"
    export_qlib(store, unified_out, start=d1, end=d2, now_fn=_fixed_now())
    export_qlib_financial(store, standalone_out, as_of_date=d2, now_fn=_fixed_now())
    unified_before = _snapshot_tree(unified_out)
    standalone_before = _snapshot_tree(standalone_out)
    assert unified_before and standalone_before

    # New canonical financial_pit write bumps financial generation -> old pass is stale
    store.write_canonical(
        "financial_pit",
        _make_financial_pit_df(
            [("XSHE:000001", date(2026, 3, 31), date(2026, 4, 25), "revenue", 500.0, 0)]
        ),
    )

    # Both unified & standalone default exports fail with DATA_QUALITY_BLOCKER and ZERO mutations
    with pytest.raises(QuantError) as u_exc:
        export_qlib(store, unified_out, start=d1, end=d2, now_fn=_fixed_now())
    assert u_exc.value.code == DATA_QUALITY_BLOCKER
    assert u_exc.value.details["scope"] == "financial_pit"
    assert u_exc.value.details["reason"] == "generation_mismatch"
    assert _snapshot_tree(unified_out) == unified_before

    with pytest.raises(QuantError) as s_exc:
        export_qlib_financial(store, standalone_out, as_of_date=d2, now_fn=_fixed_now())
    assert s_exc.value.code == DATA_QUALITY_BLOCKER
    assert s_exc.value.details["scope"] == "financial_pit"
    assert s_exc.value.details["reason"] == "generation_mismatch"
    assert _snapshot_tree(standalone_out) == standalone_before

    # CLI unified export also blocks (exit 2) with ZERO mutations
    rc_block = run_data_cli(
        [
            "export-qlib",
            "--output",
            str(unified_out),
            "--start",
            d1.isoformat(),
            "--end",
            d2.isoformat(),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(runs_dir),
        ],
        now_fn=_fixed_now(),
    )
    assert rc_block == EXIT_BLOCKED
    assert _snapshot_tree(unified_out) == unified_before

    # --allow-unverified / require_qa_passed=False passes both with explicit warning
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        rc_allow = run_data_cli(
            [
                "export-qlib",
                "--output",
                str(unified_out),
                "--start",
                d1.isoformat(),
                "--end",
                d2.isoformat(),
                "--allow-unverified",
                "--data-dir",
                str(store.root),
                "--runs-dir",
                str(runs_dir),
            ],
            now_fn=_fixed_now(),
        )
        export_qlib_financial(
            store, standalone_out, as_of_date=d2, require_qa_passed=False, now_fn=_fixed_now()
        )
    assert rc_allow == EXIT_OK
    assert sum("--allow-unverified" in rec.message for rec in caplog.records) >= 2

    # Exact-date CLI financial check restores default export on both exits
    rc_chk = run_data_cli(
        [
            "check",
            "--date",
            d2.isoformat(),
            "--scope",
            "financial_pit",
            "--layer",
            "1",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(runs_dir),
        ],
        now_fn=_fixed_now(),
    )
    assert rc_chk == EXIT_OK
    export_qlib(store, unified_out, start=d1, end=d2, now_fn=_fixed_now())
    export_qlib_financial(store, standalone_out, as_of_date=d2, now_fn=_fixed_now())


def test_e2e2_market_unaffected_date_preservation_rewrite_fanout_and_zero_bar_session(
    tmp_path: Path,
) -> None:
    # 9 open sessions D0..D8 (2026-06-01..05, 08..11) + 1 zero-bar open session D9 (2026-06-12)
    sessions = [
        date(2026, 6, 1),
        date(2026, 6, 2),
        date(2026, 6, 3),
        date(2026, 6, 4),
        date(2026, 6, 5),
        date(2026, 6, 8),
        date(2026, 6, 9),
        date(2026, 6, 10),
        date(2026, 6, 11),
    ]
    d_zero = date(2026, 6, 12)
    instruments = ("XSHG:600000", "XSHE:000001")
    store = _seed_minimal_store(
        tmp_path / "store",
        sessions[:8],  # D0..D7 initially
        instruments=instruments,
        cal_start=sessions[0],
        cal_end=d_zero,
    )
    readiness = DataReadiness(store, now_fn=_fixed_now())
    for td in sessions[:8]:
        readiness.check(td, scope="market", layer="1").require_ready()

    # 1. Appending latest session D8 does NOT invalidate D0..D7
    store.write_canonical("daily", _make_daily_df(sessions[8], instruments))
    store.write_canonical("adj_factor", _make_adj_df(sessions[8], instruments))
    readiness.require_export(ExportReadiness(market_dates=tuple(sessions[:8])))
    readiness.check(sessions[8], scope="market", layer="1").require_ready()

    # 2. Rewriting D2 invalidates D2 and dependent D3..D7 (next 5 open sessions),
    #    preserving earlier D0..D1 AND unrelated later D8 (T+6)!
    store.write_canonical("daily", _make_daily_df(sessions[2], instruments, close=10.5))
    # D0, D1, and D8 remain valid
    readiness.require_export(ExportReadiness(market_dates=(sessions[0], sessions[1], sessions[8])))
    # D2..D7 are all stale
    with pytest.raises(QuantError) as exc_info:
        readiness.require_export(ExportReadiness(market_dates=tuple(sessions)))
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert exc_info.value.details["stale_count"] == 6
    assert exc_info.value.details["sample_stale_dates"] == [
        d.isoformat() for d in sessions[2:8]
    ]

    # 3. 0-bar open session D_zero is still gated by export_qlib
    with pytest.raises(QuantError) as zero_exc:
        readiness.require_export(ExportReadiness(market_dates=(sessions[0], d_zero)))
    assert zero_exc.value.code == DATA_QUALITY_BLOCKER
    assert d_zero.isoformat() in zero_exc.value.details["sample_missing_dates"]

    # 4. Syncing D8 (valid) + D_zero (empty response from source): D8 passes,
    #    D_zero blocks (exit 2) WITHOUT faking a generation bump on D_zero.
    cfg = _make_sources_config(include_financial=False)
    cfg_path = _write_sources_yaml(tmp_path / "sources.yaml", cfg)
    fake_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(sessions[0], d_zero),
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={sessions[8]: _make_daily_df(sessions[8], instruments)},
        adj_by_date={sessions[8]: _make_adj_df(sessions[8], instruments)},
    )
    gen_zero_before = store.current_generation("market", d_zero)

    rc = run_data_cli(
        [
            "sync",
            "--start",
            sessions[8].isoformat(),
            "--end",
            d_zero.isoformat(),
            "--datasets",
            "daily",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs"),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_src},
        now_fn=_fixed_now(),
    )
    assert rc == EXIT_BLOCKED
    # 0-bar daily sync must NOT fake a generation bump on d_zero
    assert store.current_generation("market", d_zero) == gen_zero_before
    qlog = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    status_by_date = dict(zip(qlog["trade_date"], qlog["status"], strict=True))
    assert status_by_date[d_zero] == "blocked"
    assert status_by_date[sessions[8]] == "pass"


def test_e2e3_closed_day_financial_only_update_vs_default_and_mixed_closed_skip(
    tmp_path: Path,
) -> None:
    fri = date(2026, 6, 5)
    sat = date(2026, 6, 6)  # closed weekend day
    store = _seed_minimal_store(
        tmp_path / "store",
        [fri],
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 8),
    )
    cfg = _make_sources_config()
    cfg_path = _write_sources_yaml(tmp_path / "sources.yaml", cfg)
    fin_sat = _make_financial_pit_df(
        [
            ("XSHG:600000", date(2026, 3, 31), sat, "revenue", 2000.0, 0),
            ("XSHG:600000", date(2026, 3, 31), sat, "net_profit_attr", 200.0, 0),
        ]
    )
    fake_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 6, 1), date(2026, 6, 8)),
        stock_basic=_make_stock_basic_df(("XSHG:600000", "XSHE:000001")),
        financial_by_ann={sat: fin_sat},
    )

    # 1. Explicit closed-day financial_pit-only update runs financial Layer 1 at natural date
    runs_fin = tmp_path / "runs_fin"
    rc_fin = run_data_cli(
        [
            "update",
            "--date",
            sat.isoformat(),
            "--datasets",
            "financial_pit",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(runs_fin),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_src},
        now_fn=_fixed_now(),
    )
    assert rc_fin == EXIT_OK
    meta_fin = _latest_run_meta(runs_fin)
    assert meta_fin["params"]["layer1_quality"] == {}
    assert meta_fin["params"]["market_quality_skip_reason"] == "no_market_candidates"
    by_scope = meta_fin["params"]["layer1_quality_by_scope"]
    assert list(by_scope.keys()) == ["financial_pit"]
    assert by_scope["financial_pit"][0]["trade_date"] == sat.isoformat()
    assert by_scope["financial_pit"][0]["status"] == "pass"
    # Option (b): successful update registers store + quality_log only
    assert meta_fin["artifacts"] == [
        str(store.root),
        str(store.canonical_path("quality_log")),
    ]

    qlog_after_fin = store.read_quality_log(layer="layer1", scope=None, latest_only=False)
    assert len(qlog_after_fin) == 1
    assert qlog_after_fin.iloc[0]["scope"] == "financial_pit"
    assert qlog_after_fin.iloc[0]["trade_date"] == sat

    # 2. Default closed-day update & mixed closed-day update return early with ZERO auto-QA
    for label, extra_args in (
        ("default", []),
        ("mixed", ["--datasets", "daily,financial_pit"]),
    ):
        runs_skip = tmp_path / f"runs_{label}"
        rc_skip = run_data_cli(
            [
                "update",
                "--date",
                sat.isoformat(),
                *extra_args,
                "--sources-config",
                str(cfg_path),
                "--data-dir",
                str(store.root),
                "--runs-dir",
                str(runs_skip),
            ],
            source_factory=lambda _c, _p: {"tushare": fake_src},
            now_fn=_fixed_now(),
        )
        assert rc_skip == EXIT_OK
        meta_skip = _latest_run_meta(runs_skip)
        assert meta_skip["params"]["layer1_quality"] == {}
        assert meta_skip["params"]["layer1_quality_by_scope"] == {}
        assert "market_quality_skip_reason" not in meta_skip["params"]
        assert meta_skip["artifacts"] == [str(store.root)]
        assert len(store.read_quality_log(layer="layer1", scope=None, latest_only=False)) == 1


def test_e2e4_dual_scope_one_pass_one_blocked_persists_both_skips_layer23_and_warning_exits_zero(
    tmp_path: Path,
) -> None:
    d1 = date(2026, 6, 1)
    instruments = ("XSHG:600000", "XSHE:000001")

    # Case A: market PASS + financial_pit BLOCKED (ann_date < period_end -> lookahead blocker)
    store_a = _seed_minimal_store(
        tmp_path / "store_a",
        [d1],
        instruments=instruments,
        financial_rows=[
            # ann_date before period_end triggers layer1_financial_pit_ann_before_period blocker
            ("XSHG:600000", date(2026, 6, 30), date(2026, 5, 1), "revenue", 100.0, 0),
        ],
    )
    ext_calls: list[str] = []

    def _forbid_ext(_cfg: SourcesConfig, _paths: RuntimePathsConfig):
        ext_calls.append("called")
        raise AssertionError("Layer 2/3 external context must never be resolved when L1 blocks")

    runs_a = tmp_path / "runs_a"
    rc_a = run_data_cli(
        [
            "check",
            "--date",
            d1.isoformat(),
            "--scope",
            "all",
            "--layer",
            "all",
            "--data-dir",
            str(store_a.root),
            "--runs-dir",
            str(runs_a),
        ],
        source_factory=_forbid_ext,
        now_fn=_fixed_now(),
    )
    assert rc_a == EXIT_BLOCKED
    assert ext_calls == []
    qlog_a = store_a.read_quality_log(layer="layer1", scope=None, latest_only=True)
    assert set(qlog_a["scope"]) == {"market", "financial_pit"}
    statuses_a = dict(zip(qlog_a["scope"], qlog_a["status"], strict=True))
    assert statuses_a == {"market": "pass", "financial_pit": "blocked"}
    meta_a = _latest_run_meta(runs_a)
    assert meta_a["status"] == "blocked"
    assert str(store_a.canonical_path("quality_log")) in meta_a["artifacts"]
    assert any(uri.endswith(".csv") for uri in meta_a["artifacts"])

    # Case B: reverse — market BLOCKED (invalid OHLC) + financial_pit PASS via sync after_sync
    store_b = DataStore(tmp_path / "store_b")
    cfg = _make_sources_config()
    cfg_path = _write_sources_yaml(tmp_path / "sources_b.yaml", cfg)
    fake_b = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(d1, d1),
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={d1: _make_daily_df(d1, instruments, invalid_ohlc=True)},
        adj_by_date={d1: _make_adj_df(d1, instruments)},
        financial_by_ann={
            d1: _make_financial_pit_df(
                [("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 100.0, 0)]
            )
        },
    )
    runs_b = tmp_path / "runs_b"
    rc_b = run_data_cli(
        [
            "sync",
            "--start",
            d1.isoformat(),
            "--end",
            d1.isoformat(),
            "--datasets",
            "trade_cal,stock_basic,daily,adj_factor,financial_pit",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store_b.root),
            "--runs-dir",
            str(runs_b),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_b},
        now_fn=_fixed_now(),
    )
    assert rc_b == EXIT_BLOCKED
    qlog_b = store_b.read_quality_log(layer="layer1", scope=None, latest_only=True)
    statuses_b = dict(zip(qlog_b["scope"], qlog_b["status"], strict=True))
    assert statuses_b == {"market": "blocked", "financial_pit": "pass"}

    # Case C: one PASS + one WARNING exits 0 (and update Option (b) keeps only store + qlog)
    store_c = _seed_minimal_store(
        tmp_path / "store_c",
        [d1],
        instruments=instruments,
        cal_start=date(2026, 5, 25),
        cal_end=date(2026, 6, 5),
        financial_rows=[
            # Orphan restatement (update_flag=1 without update_flag=0) -> warning, not blocker
            ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 120.0, 1),
        ],
    )
    runs_c_chk = tmp_path / "runs_c_chk"
    rc_c_chk = run_data_cli(
        [
            "check",
            "--date",
            d1.isoformat(),
            "--scope",
            "all",
            "--layer",
            "1",
            "--data-dir",
            str(store_c.root),
            "--runs-dir",
            str(runs_c_chk),
        ],
        source_factory=_forbid_ext,
        now_fn=_fixed_now(),
    )
    assert rc_c_chk == EXIT_OK
    qlog_c = store_c.read_quality_log(layer="layer1", scope=None, latest_only=True)
    assert dict(zip(qlog_c["scope"], qlog_c["status"], strict=True)) == {
        "market": "pass",
        "financial_pit": "warning",
    }

    # Update with warning still respects Option (b) (store + quality_log only, exit 0)
    fake_c = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 5, 25), date(2026, 6, 5)),
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={d1: _make_daily_df(d1, instruments)},
        adj_by_date={d1: _make_adj_df(d1, instruments)},
        financial_by_ann={
            d1: _make_financial_pit_df(
                [("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 125.0, 1)]
            )
        },
    )
    runs_c_upd = tmp_path / "runs_c_upd"
    rc_c_upd = run_data_cli(
        [
            "update",
            "--date",
            d1.isoformat(),
            "--datasets",
            "daily,financial_pit",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store_c.root),
            "--runs-dir",
            str(runs_c_upd),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_c},
        now_fn=_fixed_now(),
    )
    assert rc_c_upd == EXIT_OK
    meta_c_upd = _latest_run_meta(runs_c_upd)
    assert meta_c_upd["artifacts"] == [
        str(store_c.root),
        str(store_c.canonical_path("quality_log")),
    ]


def test_e2e5_cross_year_partial_failure_reopen_invalidation_and_resumed_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    d_2025_mod = date(2025, 1, 6)
    d_2025_untouched = date(2025, 6, 2)
    d_2026_mod = date(2026, 4, 20)
    instruments = ("XSHG:600000", "XSHE:000001")
    other_2025_instruments = ("XSHG:600001", "XSHE:000002")
    instruments_2026 = ("XSHG:600002", "XSHE:000003")

    store = _seed_minimal_store(
        tmp_path / "store",
        [d_2025_mod],
        instruments=instruments,
        cal_start=date(2025, 1, 1),
        cal_end=date(2026, 4, 25),
        financial_rows=[
            ("XSHG:600000", date(2025, 3, 31), date(2025, 4, 20), "revenue", 100.0, 0),
        ],
    )
    for td, ids in ((d_2025_untouched, other_2025_instruments), (d_2026_mod, instruments_2026)):
        store.write_canonical("daily", _make_daily_df(td, ids))
        store.write_canonical("adj_factor", _make_adj_df(td, ids))
    store.record_checkpoint(
        "financial_pit",
        "vip_ann_watermark",
        status="completed",
        source="tushare",
        row_count=1,
        note="2026-04-17",
    )

    readiness = DataReadiness(store, now_fn=_fixed_now())
    for td in (d_2025_mod, d_2025_untouched, d_2026_mod):
        readiness.check(td, scope="market", layer="1").require_ready()
    readiness.check(d_2026_mod, scope="financial_pit", layer="1").require_ready()
    qlog_rows_before = len(store.read_quality_log(layer="layer1", scope=None, latest_only=False))

    # 1. Write a 2-year daily batch touching 2025 (first) and 2026 (second) while failing
    #    os.replace on the 2026 partition ONLY.
    real_replace = os.replace
    fail_daily = {"armed": True}

    def _failing_daily_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        dst_str = str(dst)
        if fail_daily["armed"] and "daily" in dst_str and "year=2026" in dst_str:
            fail_daily["armed"] = False
            raise OSError("simulated crash on 2nd year partition")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _failing_daily_replace)

    combined_df = pd.concat(
        [
            _make_daily_df(d_2025_mod, instruments, close=11.0),
            _make_daily_df(d_2026_mod, instruments_2026, close=12.0),
        ],
        ignore_index=True,
    )
    with pytest.raises(OSError, match="simulated crash on 2nd year partition"):
        store.write_canonical("daily", combined_df)

    # 2. Also prove a failing CLI update (os.replace failure on 2nd financial partition) runs ZERO
    #    QA and does NOT advance vip_ann_watermark.
    cfg_fin_fail = _make_sources_config()
    cfg_fin_fail_path = _write_sources_yaml(tmp_path / "sources_fin_fail.yaml", cfg_fin_fail)
    fail_fin = {"armed": True}

    def _failing_fin_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        dst_str = str(dst)
        if fail_fin["armed"] and "financial_pit" in dst_str and "year=2026" in dst_str:
            fail_fin["armed"] = False
            raise OSError("simulated crash on 2nd financial partition")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _failing_fin_replace)
    fin_fail_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2025, 1, 1), date(2026, 4, 25)),
        stock_basic=_make_stock_basic_df(instruments),
        financial_by_ann={
            d_2026_mod: _make_financial_pit_df(
                [
                    ("XSHG:600000", date(2025, 6, 30), d_2026_mod, "revenue", 200.0, 0),
                    ("XSHG:600000", date(2026, 3, 31), d_2026_mod, "revenue", 300.0, 0),
                ]
            )
        },
    )
    rc_fin_fail = run_data_cli(
        [
            "update",
            "--date",
            d_2026_mod.isoformat(),
            "--datasets",
            "financial_pit",
            "--sources-config",
            str(cfg_fin_fail_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_fin_fail"),
        ],
        source_factory=lambda _c, _p: {"tushare": fin_fail_src},
        now_fn=_fixed_now(),
    )
    assert rc_fin_fail == EXIT_FAILED

    # Restore os.replace and verify zero QA ran & financial watermark untouched
    monkeypatch.setattr(os, "replace", real_replace)
    assert (
        len(store.read_quality_log(layer="layer1", scope=None, latest_only=False))
        == qlog_rows_before
    )
    wm = store.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert wm is not None and wm.note == "2026-04-17"

    # Delete qw.duckdb and reopen fresh DataStore to prove generation persists independently
    duckdb_path = store.root / "qw.duckdb"
    if duckdb_path.exists():
        duckdb_path.unlink()
    reopened = DataStore(store.root)
    reopened_readiness = DataReadiness(reopened, now_fn=_fixed_now())

    # 1st partition physically changed; both bumped market keys & financial scope are stale
    daily_2025 = reopened.read_canonical("daily", start_date=d_2025_mod, end_date=d_2025_mod)
    assert float(daily_2025["close"].iloc[0]) == pytest.approx(11.0)
    for stale_d in (d_2025_mod, d_2026_mod):
        with pytest.raises(QuantError) as exc_info:
            reopened_readiness.require_export(ExportReadiness(market_dates=(stale_d,)))
        assert exc_info.value.code == DATA_QUALITY_BLOCKER
        assert exc_info.value.details["stale_count"] == 1
        assert exc_info.value.details["sample_stale_dates"] == [stale_d.isoformat()]
    with pytest.raises(QuantError) as fin_stale_exc:
        reopened_readiness.require_export(ExportReadiness(financial_as_of=d_2026_mod))
    assert fin_stale_exc.value.code == DATA_QUALITY_BLOCKER
    assert fin_stale_exc.value.details["stale_count"] == 1

    # Untouched independent 2025 date remains valid!
    reopened_readiness.require_export(ExportReadiness(market_dates=(d_2025_untouched,)))

    # Subsequent retry sync/update of the affected dates recovers stale QA via auto-QA
    cfg = _make_sources_config()
    cfg_path = _write_sources_yaml(tmp_path / "sources_retry.yaml", cfg)
    fake_retry = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2025, 1, 1), date(2026, 4, 25)),
        stock_basic=_make_stock_basic_df(
            [*instruments, *other_2025_instruments, *instruments_2026]
        ),
        daily_by_date={
            d_2025_mod: _make_daily_df(d_2025_mod, instruments, close=11.0),
            d_2026_mod: _make_daily_df(d_2026_mod, instruments_2026, close=12.0),
        },
        adj_by_date={
            d_2025_mod: _make_adj_df(d_2025_mod, instruments),
            d_2026_mod: _make_adj_df(d_2026_mod, instruments_2026),
        },
        financial_by_ann=fin_fail_src.financial_by_ann,
    )
    for td in (d_2025_mod, d_2026_mod):
        rc = run_data_cli(
            [
                "sync",
                "--start",
                td.isoformat(),
                "--end",
                td.isoformat(),
                "--datasets",
                "daily",
                "--sources-config",
                str(cfg_path),
                "--data-dir",
                str(reopened.root),
                "--runs-dir",
                str(tmp_path / "runs_retry"),
            ],
            source_factory=lambda _c, _p: {"tushare": fake_retry},
            now_fn=_fixed_now(),
        )
        assert rc == EXIT_OK

    rc_fin_ok = run_data_cli(
        [
            "update",
            "--date",
            d_2026_mod.isoformat(),
            "--datasets",
            "financial_pit",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(reopened.root),
            "--runs-dir",
            str(tmp_path / "runs_retry_fin"),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_retry},
        now_fn=_fixed_now(),
    )
    assert rc_fin_ok == EXIT_OK
    wm_after = reopened.get_checkpoint("financial_pit", "vip_ann_watermark")
    assert wm_after is not None and wm_after.note == d_2026_mod.isoformat()

    reopened_readiness.require_export(
        ExportReadiness(
            market_dates=(d_2025_mod, d_2025_untouched, d_2026_mod),
            financial_as_of=d_2026_mod,
        )
    )


def test_e2e6_financial_refetch_reuses_valid_evidence_and_runs_when_missing_or_stale(
    tmp_path: Path,
) -> None:
    d1, d2 = date(2026, 6, 1), date(2026, 6, 2)
    fin_df = _make_financial_pit_df(
        [
            ("XSHG:600000", date(2026, 3, 31), d1, "revenue", 300.0, 0),
            ("XSHG:600000", date(2026, 3, 31), d1, "net_profit_attr", 30.0, 0),
        ]
    )
    store = _seed_minimal_store(tmp_path / "store", [d1, d2])
    cfg = _make_sources_config()
    src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(d1, d2),
        stock_basic=_make_stock_basic_df(("XSHG:600000", "XSHE:000001")),
        financial_by_period={date(2026, 3, 31): fin_df},
    )
    syncer = DataSyncer(store, {"tushare": src}, cfg)
    readiness = DataReadiness(store, sources_config=cfg, now_fn=_fixed_now())

    def _fin_qlog_count() -> int:
        return len(
            store.read_quality_log(layer="layer1", scope="financial_pit", latest_only=False)
        )

    # 1. Initial sync writes financial rows -> bumps generation & runs Layer 1 QA once
    rep1 = syncer.sync(d1, d1, datasets=["financial_pit"])
    assert rep1.financial_generation_changed is True
    res1 = readiness.after_sync(rep1)
    res1.require_ready()
    assert len(res1.reports) == 1
    gen1 = store.current_generation("financial_pit", d1)
    assert gen1 > 0
    assert _fin_qlog_count() == 1

    # 2. Refetch returning identical unchanged rows (--no-resume) reuses valid exact-date evidence
    rep2 = syncer.sync(d1, d1, datasets=["financial_pit"], resume=False)
    assert rep2.financial_attempted is True
    assert rep2.financial_generation_changed is False
    res2 = readiness.after_sync(rep2)
    res2.require_ready()
    assert res2.reports == ()
    assert store.current_generation("financial_pit", d1) == gen1
    assert _fin_qlog_count() == 1

    # 3. 0-row refetch on d1 also reuses valid exact-date evidence
    src_empty = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(d1, d2),
        stock_basic=_make_stock_basic_df(("XSHG:600000", "XSHE:000001")),
        financial_by_period={},
    )
    syncer_empty = DataSyncer(store, {"tushare": src_empty}, cfg)
    rep3 = syncer_empty.sync(d1, d1, datasets=["financial_pit"], resume=False)
    res3 = readiness.after_sync(rep3)
    res3.require_ready()
    assert res3.reports == ()
    assert _fin_qlog_count() == 1

    # 4. 0-row refetch on a date with MISSING exact-date evidence (d2) runs QA ONCE
    rep4 = syncer_empty.sync(d2, d2, datasets=["financial_pit"], resume=False)
    res4 = readiness.after_sync(rep4)
    res4.require_ready()
    assert len(res4.reports) == 1
    assert res4.reports[0].trade_date == d2
    assert _fin_qlog_count() == 2

    # 5. 0-row refetch when exact-date evidence is STALE runs QA ONCE to refresh
    #    Use the same checked_at as _fixed_now() so evidence_seq strictly orders:
    #    prior QA < stale seed < fresh recovery QA.
    seed_layer1_qa_records(
        store,
        [d2],
        scope="financial_pit",
        checked_at=_fixed_now()(),
        data_generation=0,
        policy_fingerprint=None,
    )
    rows_before_stale = len(
        store.read_quality_log(layer="layer1", scope="financial_pit", latest_only=False)
    )
    rep5 = syncer_empty.sync(d2, d2, datasets=["financial_pit"], resume=False)
    res5 = readiness.after_sync(rep5)
    res5.require_ready()
    assert len(res5.reports) == 1
    assert (
        len(store.read_quality_log(layer="layer1", scope="financial_pit", latest_only=False))
        == rows_before_stale + 1
    )
    latest_d2 = store.read_quality_log(layer="layer1", scope="financial_pit", latest_only=True)
    row_d2 = latest_d2.loc[latest_d2["trade_date"] == d2].iloc[0]
    assert int(row_d2["data_generation"]) == gen1
    assert row_d2["policy_fingerprint"] == policy_fingerprint("financial_pit")


# ---------------------------------------------------------------------------
# Section C: CLI Policy Symmetry & Lazy External Context
# ---------------------------------------------------------------------------


def test_cli_policy_symmetry_custom_cwd_yaml_builtin_layer1_vs_custom_external_routing_and_spot_tol(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 6 open sessions: prior 5 have 10 instruments; d_clean has all 10 with a 30% jump on one
    # symbol so Layer 3 actually calls fallback; d_drop has 9 instruments (10% drop: blocks
    # built-in 5%, passes custom 20%).
    sessions = [
        date(2026, 6, 1),
        date(2026, 6, 2),
        date(2026, 6, 3),
        date(2026, 6, 4),
        date(2026, 6, 5),
        date(2026, 6, 8),
        date(2026, 6, 9),
    ]
    d_clean = sessions[5]
    d_drop = sessions[6]
    instruments = tuple(f"XSHG:60000{i}" for i in range(10))

    store = DataStore(tmp_path / "store")
    store.write_canonical("trade_cal", _make_trade_cal_df(sessions[0], sessions[-1]))
    store.write_canonical("stock_basic", _make_stock_basic_df(instruments))
    for td in sessions[:5]:
        store.write_canonical("daily", _make_daily_df(td, instruments, close=10.0))
        store.write_canonical("adj_factor", _make_adj_df(td, instruments, factor=1.0))

    # d_clean: all 10 instruments, with SSE:600000 jumping +30% to trigger Layer 3 fallback check
    store.write_canonical(
        "daily",
        _make_daily_df(
            d_clean, instruments, close=10.0, close_by_inst={"XSHG:600000": 13.0}
        ).assign(pre_close=10.0),
    )
    store.write_canonical("adj_factor", _make_adj_df(d_clean, instruments, factor=1.0))

    # d_drop: 9 of 10 instruments -> 10% drop vs prior 5 sessions
    drop_bars = _make_daily_df(d_drop, instruments[:9], close=10.0)
    drop_bars.loc[drop_bars["instrument_id"] == "XSHG:600000", "pre_close"] = 13.0
    store.write_canonical("daily", drop_bars)
    store.write_canonical("adj_factor", _make_adj_df(d_drop, instruments[:9], factor=1.0))

    # Custom cwd config/sources.yaml with:
    # - non-default L1 coverage_drop_threshold=0.20 (vs built-in 0.05)
    # - custom spot_close_abs_tol_cny=0.50 (vs default 0.01)
    # - custom daily_verify=["custom_verify"] and fallback=["custom_l3"]
    cwd_dir = tmp_path / "work"
    custom_cfg = _make_sources_config(
        quality=QualityThresholdsConfig(
            coverage_drop_threshold=0.20,
            spot_close_abs_tol_cny=0.50,
            spot_turnover_rel_tol=0.10,
        ),
        daily_verify=["custom_verify"],
        daily_fallback=["custom_l3"],
        include_financial=False,
    )
    custom_yaml = _write_sources_yaml(cwd_dir / "config" / "sources.yaml", custom_cfg)
    monkeypatch.chdir(cwd_dir)

    # Spot snapshot has +0.20 CNY close diff: fails built-in 0.01 CNY, PASSES custom 0.50 CNY!
    spot_rows = [
        {
            "instrument_id": inst,
            "trade_date": d_clean,
            "close": (13.20 if inst == "XSHG:600000" else 10.20),
            "turnover_cny": (13.0 if inst == "XSHG:600000" else 10.0) * 100_000.0,
        }
        for inst in instruments
    ]
    custom_verify_src = _FakeSource("custom_verify", spot_snapshot=pd.DataFrame(spot_rows))
    custom_l3_src = _FakeSource(
        "custom_l3",
        daily_by_date={
            d_clean: _make_daily_df(
                d_clean,
                instruments,
                close=10.0,
                close_by_inst={"XSHG:600000": 13.0},
                source="custom_l3",
            )
        },
        adj_by_date={d_clean: _make_adj_df(d_clean, instruments, factor=1.0, source="custom_l3")},
    )
    akshare_unused = _FakeSource("akshare")

    factory_calls: list[SourcesConfig] = []

    def _source_factory(cfg: SourcesConfig, _paths: RuntimePathsConfig):
        factory_calls.append(cfg)
        return {
            "tushare": _FakeSource("tushare"),
            "akshare": akshare_unused,
            "custom_verify": custom_verify_src,
            "custom_l3": custom_l3_src,
        }

    # 1. Omitting --sources-config on d_clean with --layer all:
    #    - L1 signs built-in policy_fingerprint (ignoring cwd YAML's 0.20 threshold)
    #    - resolve_external_context invoked ONCE on entering L2/L3
    #    - L2 uses custom_verify + 0.50 CNY spot tolerance -> PASSES
    #    - L3 uses custom_l3 fallback
    rc_clean = run_data_cli(
        [
            "check",
            "--date",
            d_clean.isoformat(),
            "--layer",
            "all",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_clean"),
        ],
        source_factory=_source_factory,
        now_fn=_fixed_now(),
    )
    assert rc_clean == EXIT_OK
    assert len(factory_calls) == 1
    assert factory_calls[0].quality.spot_close_abs_tol_cny == pytest.approx(0.50)
    assert any(c[0] == "fetch_market_spot_snapshot" for c in custom_verify_src.calls)
    assert any(c[0] == "fetch_daily_by_date" for c in custom_l3_src.calls)
    assert akshare_unused.calls == []

    qlog_l1 = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    row_clean = qlog_l1.loc[qlog_l1["trade_date"] == d_clean].iloc[0]
    assert row_clean["policy_fingerprint"] == policy_fingerprint("market", None)
    assert row_clean["policy_fingerprint"] != policy_fingerprint("market", custom_cfg)

    # 2. On d_drop (10% coverage drop), omitting --sources-config STILL uses built-in 5% -> BLOCKS,
    #    and never calls source_factory!
    factory_calls.clear()
    rc_drop_default = run_data_cli(
        [
            "check",
            "--date",
            d_drop.isoformat(),
            "--layer",
            "all",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_drop_default"),
        ],
        source_factory=_source_factory,
        now_fn=_fixed_now(),
    )
    assert rc_drop_default == EXIT_BLOCKED
    assert factory_calls == []

    # 3. Missing cwd config/sources.yaml falls back to SourcesConfig(datasets={}) + default akshare
    empty_cwd = tmp_path / "empty_cwd"
    empty_cwd.mkdir()
    monkeypatch.chdir(empty_cwd)
    fallback_ak = _FakeSource(
        "akshare",
        spot_snapshot=pd.DataFrame(
            [
                {
                    "instrument_id": inst,
                    "trade_date": d_clean,
                    "close": (13.0 if inst == "XSHG:600000" else 10.0),
                    "turnover_cny": (13.0 if inst == "XSHG:600000" else 10.0) * 100_000.0,
                }
                for inst in instruments
            ]
        ),
    )
    missing_cwd_cfgs: list[SourcesConfig] = []

    def _missing_cwd_factory(cfg: SourcesConfig, _paths: RuntimePathsConfig):
        missing_cwd_cfgs.append(cfg)
        return {"akshare": fallback_ak}

    rc_no_cwd = run_data_cli(
        [
            "check",
            "--date",
            d_clean.isoformat(),
            "--layer",
            "2",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_no_cwd"),
        ],
        source_factory=_missing_cwd_factory,
        now_fn=_fixed_now(),
    )
    assert rc_no_cwd == EXIT_OK
    assert len(missing_cwd_cfgs) == 1
    assert missing_cwd_cfgs[0].datasets == {}
    assert any(c[0] == "fetch_market_spot_snapshot" for c in fallback_ak.calls)

    # 4. export-qlib symmetry & recheck guidance preserving/omitting --sources-config
    monkeypatch.chdir(cwd_dir)  # cwd STILL has custom 20% YAML!
    for td in sessions[:5]:
        DataReadiness(store, now_fn=_fixed_now()).check(td, scope="market", layer="1")

    # Omitting --sources-config on export-qlib uses built-in policy despite custom cwd YAML
    out_builtin = tmp_path / "out_builtin"
    rc_exp_builtin = run_data_cli(
        [
            "export-qlib",
            "--output",
            str(out_builtin),
            "--start",
            sessions[0].isoformat(),
            "--end",
            d_clean.isoformat(),
            "--skip-financial",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_exp_builtin"),
        ],
        now_fn=_fixed_now(),
    )
    assert rc_exp_builtin == EXIT_OK

    # Public export_qlib signature stays locked to p1.6 §2.4 (sources_config only, no path kwarg)
    assert "sources_config" in inspect.signature(export_qlib).parameters
    assert "sources_config_path" not in inspect.signature(export_qlib).parameters

    # Explicit --sources-config on export-qlib rejects built-in evidence AND guidance preserves PATH
    out_custom = tmp_path / "out_custom"
    with pytest.raises(QuantError) as custom_exp_exc:
        export_qlib(
            store,
            out_custom,
            start=sessions[0],
            end=d_clean,
            include_financial=False,
            sources_config=custom_cfg,
            now_fn=_fixed_now(),
        )
    assert custom_exp_exc.value.code == DATA_QUALITY_BLOCKER
    assert custom_exp_exc.value.details["stale_reasons"] == ["policy_mismatch"]

    capsys.readouterr()
    rc_custom_blocked = run_data_cli(
        [
            "export-qlib",
            "--output",
            str(out_custom),
            "--start",
            sessions[0].isoformat(),
            "--end",
            d_clean.isoformat(),
            "--skip-financial",
            "--sources-config",
            str(custom_yaml),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_exp_custom_blocked"),
        ],
        now_fn=_fixed_now(),
    )
    assert rc_custom_blocked == EXIT_BLOCKED
    assert f"--sources-config {custom_yaml}" in capsys.readouterr().err
    assert not out_custom.exists()

    # Built-in policy guidance omits --sources-config even if a path was passed alongside None cfg
    with pytest.raises(QuantError) as builtin_guard_exc:
        DataReadiness(
            store,
            sources_config=None,
            sources_config_path=str(custom_yaml),
            now_fn=_fixed_now(),
        ).require_export(ExportReadiness(market_dates=(d_drop,)))
    assert "--sources-config" not in builtin_guard_exc.value.details["recheck_command"]

    with pytest.raises(QuantError) as builtin_guide_exc:
        export_qlib(
            store,
            tmp_path / "out_guide",
            start=sessions[0],
            end=d_drop,
            include_financial=False,
            now_fn=_fixed_now(),
        )
    assert "--sources-config" not in builtin_guide_exc.value.details["recheck_command"]

    # Explicit --sources-config check + export-qlib succeed symmetrically (including d_drop!)
    for td in sessions:
        rc_chk = run_data_cli(
            [
                "check",
                "--date",
                td.isoformat(),
                "--layer",
                "1",
                "--sources-config",
                str(custom_yaml),
                "--data-dir",
                str(store.root),
                "--runs-dir",
                str(tmp_path / "runs_custom_chk"),
            ],
            now_fn=_fixed_now(),
        )
        assert rc_chk == EXIT_OK

    rc_exp_custom = run_data_cli(
        [
            "export-qlib",
            "--output",
            str(out_custom),
            "--start",
            sessions[0].isoformat(),
            "--end",
            d_drop.isoformat(),
            "--skip-financial",
            "--sources-config",
            str(custom_yaml),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_exp_custom"),
        ],
        now_fn=_fixed_now(),
    )
    assert rc_exp_custom == EXIT_OK


def test_policy_change_20pct_to_5pct_reblocks_without_mutating_parquet_or_generation(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sessions = [
        date(2026, 6, 1),
        date(2026, 6, 2),
        date(2026, 6, 3),
        date(2026, 6, 4),
        date(2026, 6, 5),
        date(2026, 6, 8),
    ]
    d_drop = sessions[-1]
    instruments = tuple(f"XSHG:60000{i}" for i in range(10))
    store = _seed_minimal_store(tmp_path / "store", sessions[:5], instruments=instruments,
                                cal_start=sessions[0], cal_end=d_drop)
    for td in sessions[:5]:
        DataReadiness(store, now_fn=_fixed_now()).check(td, scope="market", layer="1")

    loose_cfg = _make_sources_config(
        quality=QualityThresholdsConfig(coverage_drop_threshold=0.20),
        include_financial=False,
    )
    strict_cfg = _make_sources_config(
        quality=QualityThresholdsConfig(coverage_drop_threshold=0.05),
        include_financial=False,
    )
    loose_yaml = _write_sources_yaml(tmp_path / "loose_20.yaml", loose_cfg)
    strict_yaml = _write_sources_yaml(tmp_path / "strict_5.yaml", strict_cfg)

    fake_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(sessions[0], d_drop),
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={d_drop: _make_daily_df(d_drop, instruments[:9])},
        adj_by_date={d_drop: _make_adj_df(d_drop, instruments[:9])},
    )

    # 1. Update under 20% loose config passes (10% drop <= 20%)
    rc_loose = run_data_cli(
        [
            "update",
            "--date",
            d_drop.isoformat(),
            "--datasets",
            "daily,adj_factor",
            "--sources-config",
            str(loose_yaml),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_loose"),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_src},
        now_fn=_fixed_now(),
    )
    assert rc_loose == EXIT_OK
    gen_after_loose = store.current_generation("market", d_drop)
    daily_part = store.canonical_path("daily", year=2026)
    parquet_hash_before = hashlib.sha256(daily_part.read_bytes()).hexdigest()

    # 2. Loose 20% evidence passes export ONLY under matching 20% config, rejected by default 5%,
    #    bypassable with --allow-unverified warning
    DataReadiness(store, sources_config=loose_cfg, now_fn=_fixed_now()).require_export(
        ExportReadiness(market_dates=(d_drop,))
    )
    with pytest.raises(QuantError) as pol_exc:
        DataReadiness(store, now_fn=_fixed_now()).require_export(
            ExportReadiness(market_dates=(d_drop,))
        )
    assert pol_exc.value.code == DATA_QUALITY_BLOCKER
    assert pol_exc.value.details["stale_reasons"] == ["policy_mismatch"]

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        DataReadiness(store, now_fn=_fixed_now()).require_export(
            ExportReadiness(market_dates=(d_drop,), require_qa_passed=False)
        )
    assert any("--allow-unverified" in rec.message for rec in caplog.records)

    # 3. Re-running update under strict 5% config re-checks & BLOCKS without changing Parquet or gen
    rc_strict = run_data_cli(
        [
            "update",
            "--date",
            d_drop.isoformat(),
            "--datasets",
            "daily,adj_factor",
            "--sources-config",
            str(strict_yaml),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_strict"),
        ],
        source_factory=lambda _c, _p: {"tushare": fake_src},
        now_fn=_fixed_now(),
    )
    assert rc_strict == EXIT_BLOCKED
    assert store.current_generation("market", d_drop) == gen_after_loose
    assert hashlib.sha256(daily_part.read_bytes()).hexdigest() == parquet_hash_before


def test_lazy_external_context_skipped_when_unneeded_and_preserves_l1_artifacts_on_error(
    tmp_path: Path,
) -> None:
    d1 = date(2026, 6, 1)
    instruments = ("XSHG:600000", "XSHE:000001")
    # Seed store where d1 has a real Layer 1 warning WITH a real sample CSV
    # (ex-dividend on d1 without prior-day history -> layer1_ex_dividend_missing_history warning).
    store = _seed_minimal_store(
        tmp_path / "store",
        [d1],
        instruments=instruments,
        financial_rows=[
            ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 100.0, 0),
        ],
    )
    store.write_canonical("dividend", _make_dividend_df("XSHG:600000", d1))

    # Plant a pre-existing stale CSV in quality_reports/ that must NEVER be registered!
    stale_csv = store.root / "quality_reports" / "stale_unrelated_20260601.csv"
    stale_csv.parent.mkdir(parents=True, exist_ok=True)
    stale_csv.write_text("stale\n1\n", encoding="utf-8")

    # 1. Zero calls for Layer 1-only and financial_pit/all
    sentinel_calls: list[str] = []

    def _sentinel_factory(_cfg: SourcesConfig, _paths: RuntimePathsConfig):
        sentinel_calls.append("called")
        raise AssertionError("external context must not be invoked")

    for scope, layer in (("market", "1"), ("financial_pit", "all"), ("financial_pit", "1")):
        rc = run_data_cli(
            [
                "check",
                "--date",
                d1.isoformat(),
                "--scope",
                scope,
                "--layer",
                layer,
                "--data-dir",
                str(store.root),
                "--runs-dir",
                str(tmp_path / f"runs_{scope}_{layer}"),
            ],
            source_factory=_sentinel_factory,
            now_fn=_fixed_now(),
        )
        assert rc == EXIT_OK
    assert sentinel_calls == []

    # 2. When resolve_external_context raises CFG_INVALID or RuntimeError AFTER L1 warning writes
    #    real sample CSV -> CLI exits 1 (failed) AND run_meta.json already contains L1 qlog + sample
    #    (and never the pre-existing stale CSV).
    for label, err in (
        ("cfg_invalid", QuantError(code=CFG_INVALID, message="bad external config")),
        ("runtime_error", RuntimeError("external init crashed")),
    ):
        runs_err = tmp_path / f"runs_{label}"

        def _raising_factory(_cfg: SourcesConfig, _paths: RuntimePathsConfig, _e: Exception = err):
            raise _e

        rc = run_data_cli(
            [
                "check",
                "--date",
                d1.isoformat(),
                "--scope",
                "market",
                "--layer",
                "all",
                "--data-dir",
                str(store.root),
                "--runs-dir",
                str(runs_err),
            ],
            source_factory=_raising_factory,
            now_fn=_fixed_now(),
        )
        assert rc == EXIT_FAILED
        meta = _latest_run_meta(runs_err)
        assert meta["status"] == "failed"
        arts = meta["artifacts"]
        assert str(store.canonical_path("quality_log")) in arts
        assert any("layer1_ex_dividend_consistency_" in u and u.endswith(".csv") for u in arts)
        assert str(stale_csv) not in arts
        assert len(arts) == len(set(arts))

    # 3. External Layer 2 DATA_SPOT_MISMATCH exits 2 (blocked) and preserves L1 + L2 artifacts
    mismatch_spot = pd.DataFrame(
        [
            {
                "instrument_id": inst,
                "trade_date": d1,
                "close": 20.0,  # massive mismatch vs canonical 10.0
                "turnover_cny": 100_000.0 * 20.0,
            }
            for inst in instruments
        ]
    )
    runs_l2 = tmp_path / "runs_l2_mismatch"
    rc_l2 = run_data_cli(
        [
            "check",
            "--date",
            d1.isoformat(),
            "--scope",
            "market",
            "--layer",
            "all",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(runs_l2),
        ],
        source_factory=lambda _c, _p: {
            "akshare": _FakeSource("akshare", spot_snapshot=mismatch_spot)
        },
        now_fn=_fixed_now(),
    )
    assert rc_l2 == EXIT_BLOCKED
    meta_l2 = _latest_run_meta(runs_l2)
    assert meta_l2["status"] == "blocked"
    arts_l2 = meta_l2["artifacts"]
    assert str(store.canonical_path("quality_log")) in arts_l2
    assert any("layer1_ex_dividend_consistency_" in u for u in arts_l2)
    assert any("diff_report_20260601.csv" in u for u in arts_l2)
    assert str(stale_csv) not in arts_l2
    assert len(arts_l2) == len(set(arts_l2))

    # 4. External Layer 2 integrity DATA_QUALITY_BLOCKER (not DATA_SPOT_MISMATCH) exits 2
    #    (blocked) and preserves all Layer 1 URIs registered via on_artifacts_written.
    runs_l2_integrity = tmp_path / "runs_l2_integrity"
    integrity_err = QuantError(
        code=DATA_QUALITY_BLOCKER,
        message="external spot feed integrity violation",
    )
    rc_l2_int = run_data_cli(
        [
            "check",
            "--date",
            d1.isoformat(),
            "--scope",
            "market",
            "--layer",
            "all",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(runs_l2_integrity),
        ],
        source_factory=lambda _c, _p: {
            "akshare": _FakeSource("akshare", spot_error=integrity_err)
        },
        now_fn=_fixed_now(),
    )
    assert rc_l2_int == EXIT_BLOCKED
    meta_l2_int = _latest_run_meta(runs_l2_integrity)
    assert meta_l2_int["status"] == "blocked"
    assert meta_l2_int["error_code"] == DATA_QUALITY_BLOCKER
    arts_l2_int = meta_l2_int["artifacts"]
    assert str(store.canonical_path("quality_log")) in arts_l2_int
    assert any("layer1_ex_dividend_consistency_" in u for u in arts_l2_int)
    assert str(stale_csv) not in arts_l2_int
    assert len(arts_l2_int) == len(set(arts_l2_int))


# ---------------------------------------------------------------------------
# Section D: Artifact Handoff & Multi-Blocker report_uri Tie-Breaking
# ---------------------------------------------------------------------------


def test_on_artifacts_written_stage_order_single_uri_registrar_and_dedup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    d1 = date(2026, 6, 1)
    instruments = ("XSHG:600000", "XSHE:000001")
    store = _seed_minimal_store(
        tmp_path / "store",
        [d1],
        instruments=instruments,
        financial_rows=[
            # Warning with sample CSV on financial scope too
            ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 100.0, 1),
        ],
    )
    store.write_canonical("dividend", _make_dividend_df("XSHG:600000", d1))

    # Direct DataReadiness.check callback receives newly persisted non-empty URIs per stage
    batches: list[tuple[str, ...]] = []
    spot_ok = pd.DataFrame(
        [
            {
                "instrument_id": inst,
                "trade_date": d1,
                "close": 10.0,
                "turnover_cny": 1_000_000.0,
            }
            for inst in instruments
        ]
    )
    cfg = _make_sources_config(daily_verify=["akshare"])
    readiness = DataReadiness(
        store,
        resolve_external_context=lambda: (
            cfg,
            {"akshare": _FakeSource("akshare", spot_snapshot=spot_ok)},
        ),
        now_fn=_fixed_now(),
    )
    res = readiness.check(
        d1,
        scope="all",
        layer="all",
        on_artifacts_written=lambda uris: batches.append(tuple(uris)),
    )
    res.require_ready()
    # Stage 1 (market L1) emits qlog + market warning CSV; Stage 2 (financial L1) emits ONLY new
    # financial CSV (qlog already seen, never duplicated!).
    assert len(batches) >= 2
    assert batches[0][0] == str(store.canonical_path("quality_log"))
    assert any("layer1_ex_dividend_consistency_" in u for u in batches[0])
    assert str(store.canonical_path("quality_log")) not in batches[1]
    assert any("orphan_restatement" in u for u in batches[1])
    flattened = [u for b in batches for u in b]
    assert flattened == list(res.artifacts)
    assert len(flattened) == len(set(flattened))

    # CLI passes each first-seen URI one by one to RunLogger.add_artifact with shared dedup
    from qw.core.run_log import RunLogger

    registered: list[str] = []
    orig_add = RunLogger.add_artifact

    def _spy_add(self: RunLogger, uri: str) -> None:
        assert isinstance(uri, str) and uri
        registered.append(uri)
        orig_add(self, uri)

    monkeypatch.setattr(RunLogger, "add_artifact", _spy_add)
    rc = run_data_cli(
        [
            "check",
            "--date",
            d1.isoformat(),
            "--scope",
            "all",
            "--layer",
            "all",
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_dedup"),
        ],
        source_factory=lambda _c, _p: {
            "akshare": _FakeSource("akshare", spot_snapshot=spot_ok)
        },
        now_fn=_fixed_now(),
    )
    assert rc == EXIT_OK
    assert len(registered) == len(set(registered))
    assert registered[0] == str(store.canonical_path("quality_log"))


def test_multi_blocker_report_uri_tie_breaking_rules() -> None:
    def _mk_report(
        td: date,
        scope: QualityScope,
        status: Literal["pass", "warning", "blocked"],
        *,
        report_uri: str | None = None,
        sample_uris: Sequence[str | None] = (),
    ) -> QualityReport:
        checks = tuple(
            QualityCheckItem(
                check_id=f"chk_{idx}",
                layer="layer1",
                severity="blocker" if status == "blocked" else "warning",
                message="msg",
                affected_count=1,
                sample_uri=uri,
            )
            for idx, uri in enumerate(sample_uris)
        )
        return QualityReport(
            trade_date=td,
            layer="layer1",
            scope=scope,
            status=status,
            blocker_count=1 if status == "blocked" else 0,
            warning_count=1 if status == "warning" else 0,
            checks=checks,
            checked_at=_DEFAULT_NOW,
            available_at=_DEFAULT_NOW,
            availability_basis="observed",
            report_uri=report_uri,
        )

    # 1. Warning summary is NEVER chosen over a blocking sample
    warn_rep = _mk_report(date(2026, 6, 1), "market", "warning", report_uri="warn_summary.json")
    blk_rep = _mk_report(
        date(2026, 6, 2), "financial_pit", "blocked", sample_uris=("fin_sample.csv",)
    )
    assert _select_blocking_report_uri([warn_rep, blk_rep]) == "fin_sample.csv"

    # 2. Market dates ascending, then financial dates ascending for summaries
    m_d2 = _mk_report(date(2026, 6, 2), "market", "blocked", report_uri="m_d2_sum.json")
    m_d1 = _mk_report(date(2026, 6, 1), "market", "blocked", report_uri="m_d1_sum.json")
    f_d0 = _mk_report(date(2026, 5, 29), "financial_pit", "blocked", report_uri="f_d0_sum.json")
    assert _select_blocking_report_uri([f_d0, m_d2, m_d1]) == "m_d1_sum.json"

    # 3. Summary pass across ALL blocking reports beats sample pass (fin summary > mkt sample)
    m_sample_only = _mk_report(
        date(2026, 6, 1), "market", "blocked", sample_uris=("m_d1_sample.csv",)
    )
    assert _select_blocking_report_uri([m_sample_only, f_d0]) == "f_d0_sum.json"

    # 4. If no blocking report has a summary, pick first sample in market-asc -> fin-asc order
    m_d1_s = _mk_report(
        date(2026, 6, 1), "market", "blocked", sample_uris=(None, "m_d1_s1.csv", "m_d1_s2.csv")
    )
    m_d2_s = _mk_report(date(2026, 6, 2), "market", "blocked", sample_uris=("m_d2_s0.csv",))
    f_d0_s = _mk_report(date(2026, 5, 29), "financial_pit", "blocked", sample_uris=("f_d0_s0.csv",))
    assert _select_blocking_report_uri([f_d0_s, m_d2_s, m_d1_s]) == "m_d1_s1.csv"

    # 5. If no blocking report has summary or sample, report_uri is OMITTED from details
    bare_blk = _mk_report(date(2026, 6, 1), "market", "blocked")
    err = _build_layer1_blocking_error([bare_blk])
    assert err.code == DATA_QUALITY_BLOCKER
    assert "report_uri" not in err.details


# ---------------------------------------------------------------------------
# Section E: §2.3 after_sync Four Candidate Classes, Edge Cases & Future Cap
# ---------------------------------------------------------------------------


def test_after_sync_trade_cal_dividend_recovery_cold_cal_implicit_refresh_and_hist_rev(
    tmp_path: Path,
) -> None:
    cfg = _make_sources_config(include_financial=False)
    cfg_path = _write_sources_yaml(tmp_path / "sources.yaml", cfg)
    now_june10 = datetime(2026, 6, 10, 16, 0, tzinfo=SHANGHAI_TZ)
    instruments = ("XSHG:600000", "XSHE:000001")

    # 1. Empty-store cold trade_cal-only sync (past + future) -> exit 0, ZERO QA, ZERO guidance
    cold_store = DataStore(tmp_path / "cold_store")
    cold_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 6, 1), date(2026, 6, 20)),
        stock_basic=_make_stock_basic_df(instruments),
    )
    cold_syncer = DataSyncer(cold_store, {"tushare": cold_src}, cfg)
    cold_rep = cold_syncer.sync(date(2026, 6, 1), date(2026, 6, 20), datasets=["trade_cal"])
    cold_res = DataReadiness(
        cold_store, sources_config=cfg, now_fn=_fixed_now(now_june10)
    ).after_sync(cold_rep)
    cold_res.require_ready()
    assert cold_res.reports == ()
    assert cold_res.operator_guidance == ()
    assert cold_store.read_quality_log().empty

    # 2. stock_basic-only update when local trade_cal is MISSING target date T triggers
    #    update()'s implicit trade_cal refresh -> returns 0, ZERO QA, and does NOT trigger
    #    Class 4 recovery on existing stale observed dates!
    obs_dates = [date(2026, 6, 1), date(2026, 6, 2), date(2026, 6, 3)]
    imp_store = _seed_minimal_store(
        tmp_path / "imp_store",
        obs_dates,
        instruments=instruments,
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 3),  # intentionally missing 2026-06-04 and 2026-06-05!
    )
    imp_readiness = DataReadiness(
        imp_store, sources_config=cfg, now_fn=_fixed_now(now_june10)
    )
    for td in obs_dates:
        imp_readiness.check(td, scope="market", layer="1").require_ready()
    # Make obs_dates[1] stale on purpose so any erroneous Class 4 fanout would be caught.
    seed_layer1_qa_records(
        imp_store, [obs_dates[1]], scope="market", checked_at=now_june10, data_generation=0
    )
    rows_before_sb = len(imp_store.read_quality_log(layer="layer1", latest_only=False))

    t_missing_1 = date(2026, 6, 4)
    sb_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 6, 1), date(2026, 6, 20)),
        stock_basic=_make_stock_basic_df(instruments),
    )
    sb_rep = DataSyncer(imp_store, {"tushare": sb_src}, cfg).update(
        t_missing_1, datasets=["stock_basic"]
    )
    assert ("fetch_trade_cal", (t_missing_1, t_missing_1)) in sb_src.calls
    assert ("fetch_stock_basic", None) in sb_src.calls
    assert t_missing_1 in sb_rep.bumped_market_calendar_dates
    assert sb_rep.explicit_market_resumed_or_unchanged is False
    sb_res = imp_readiness.after_sync(sb_rep)
    sb_res.require_ready()
    assert sb_res.reports == ()
    assert sb_res.market_skip_reason == "no_market_candidates"
    assert len(imp_store.read_quality_log(layer="layer1", latest_only=False)) == rows_before_sb

    # Verify the same missing-target-date implicit refresh through CLI `qw data update`
    t_missing_2 = date(2026, 6, 5)
    sb_cli_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 6, 1), date(2026, 6, 20)),
        stock_basic=_make_stock_basic_df(instruments),
    )
    runs_sb_cli = tmp_path / "runs_sb_implicit_cal"
    rc_sb_cli = run_data_cli(
        [
            "update",
            "--date",
            t_missing_2.isoformat(),
            "--datasets",
            "stock_basic",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(imp_store.root),
            "--runs-dir",
            str(runs_sb_cli),
        ],
        source_factory=lambda _c, _p: {"tushare": sb_cli_src},
        now_fn=_fixed_now(now_june10),
    )
    assert rc_sb_cli == EXIT_OK
    assert ("fetch_trade_cal", (t_missing_2, t_missing_2)) in sb_cli_src.calls
    assert len(imp_store.read_quality_log(layer="layer1", latest_only=False)) == rows_before_sb
    meta_sb = _latest_run_meta(runs_sb_cli)
    assert meta_sb["status"] == "success"
    assert meta_sb["params"]["layer1_quality"] == {}
    assert meta_sb["params"]["layer1_quality_by_scope"] == {}
    assert meta_sb["params"]["market_quality_skip_reason"] == "no_market_candidates"
    assert meta_sb["artifacts"] == [str(imp_store.root)]

    # Seed main observed store (covering 2026-06-01..2026-06-20) for steps 3..7
    store = _seed_minimal_store(
        tmp_path / "obs_store",
        obs_dates,
        instruments=instruments,
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 20),
    )
    readiness = DataReadiness(store, sources_config=cfg, now_fn=_fixed_now(now_june10))
    for td in obs_dates:
        readiness.check(td, scope="market", layer="1").require_ready()

    # 3. Historical calendar revision on observed store -> bumps observed date & auto-rechecks!
    #    Flipping 2026-06-01 to closed while daily bars still exist triggers layer1_trade_cal_open.
    rev_cal = _make_trade_cal_df(
        date(2026, 6, 1), date(2026, 6, 20), closed_dates={date(2026, 6, 1)}
    )
    rev_src = _FakeSource(
        "tushare", trade_cal=rev_cal, stock_basic=_make_stock_basic_df(instruments)
    )
    rev_rep = DataSyncer(store, {"tushare": rev_src}, cfg).sync(
        date(2026, 6, 1), date(2026, 6, 3), datasets=["trade_cal"], resume=False
    )
    assert obs_dates[0] in rev_rep.bumped_market_calendar_dates
    rev_res = readiness.after_sync(rev_rep)
    assert any(r.trade_date == obs_dates[0] and r.status == "blocked" for r in rev_res.reports)
    with pytest.raises(QuantError) as rev_exc:
        rev_res.require_ready()
    assert rev_exc.value.code == DATA_QUALITY_BLOCKER

    # 4. Explicit trade_cal resumed & --no-resume unchanged recovery after --skip-quality flip
    flip_back_cal = _make_trade_cal_df(date(2026, 6, 1), date(2026, 6, 20))
    flip_src = _FakeSource(
        "tushare", trade_cal=flip_back_cal, stock_basic=_make_stock_basic_df(instruments)
    )
    # Flip back with --skip-quality leaving obs_dates[0] stale
    rc_skip = run_data_cli(
        [
            "sync",
            "--start",
            "2026-06-01",
            "--end",
            "2026-06-03",
            "--datasets",
            "trade_cal",
            "--no-resume",
            "--skip-quality",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_cal_skip"),
        ],
        source_factory=lambda _c, _p: {"tushare": flip_src},
        now_fn=_fixed_now(now_june10),
    )
    assert rc_skip == EXIT_OK
    with pytest.raises(QuantError):
        readiness.require_export(ExportReadiness(market_dates=(obs_dates[0],)))

    # Resumed explicit trade_cal sync auto-recovers stale obs_dates[0] via Class 4!
    rc_resumed = run_data_cli(
        [
            "sync",
            "--start",
            "2026-06-01",
            "--end",
            "2026-06-03",
            "--datasets",
            "trade_cal",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_cal_resumed"),
        ],
        source_factory=lambda _c, _p: {"tushare": flip_src},
        now_fn=_fixed_now(now_june10),
    )
    assert rc_resumed == EXIT_OK
    readiness.require_export(ExportReadiness(market_dates=(obs_dates[0],)))

    # Also verify --no-resume unchanged explicit trade_cal recovery
    seed_layer1_qa_records(
        store, [obs_dates[0]], scope="market", checked_at=now_june10, data_generation=0
    )
    rc_unchanged = run_data_cli(
        [
            "sync",
            "--start",
            "2026-06-01",
            "--end",
            "2026-06-03",
            "--datasets",
            "trade_cal",
            "--no-resume",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / "runs_cal_unchanged"),
        ],
        source_factory=lambda _c, _p: {"tushare": flip_src},
        now_fn=_fixed_now(now_june10),
    )
    assert rc_unchanged == EXIT_OK
    readiness.require_export(ExportReadiness(market_dates=(obs_dates[0],)))

    # 5. Explicit dividend-only interrupted before QA (--skip-quality) -> resumed recovery
    #    Use a cash dividend matching adj_factor ratio cleanly so L1 passes.
    for td in obs_dates[1:]:
        store.write_canonical("adj_factor", _make_adj_df(td, ("XSHG:600000",), factor=1.05263158))
    store.write_canonical(
        "daily", _make_daily_df(obs_dates[1], ("XSHG:600000",)).assign(pre_close=9.5)
    )
    div_src = _FakeSource(
        "tushare",
        trade_cal=flip_back_cal,
        stock_basic=_make_stock_basic_df(instruments),
        dividends=_make_dividend_df("XSHG:600000", obs_dates[1], cash_div=0.5),
    )
    div_rep_skip = DataSyncer(store, {"tushare": div_src}, cfg).sync(
        obs_dates[1], obs_dates[1], datasets=["dividend"], resume=False
    )
    readiness.after_sync(div_rep_skip, skip_quality=True)
    with pytest.raises(QuantError):
        readiness.require_export(ExportReadiness(market_dates=(obs_dates[1],)))

    div_rep_resume = DataSyncer(store, {"tushare": div_src}, cfg).sync(
        obs_dates[1], obs_dates[1], datasets=["dividend"], resume=True
    )
    assert div_rep_resume.explicit_market_resumed_or_unchanged is True
    div_res = readiness.after_sync(div_rep_resume)
    div_res.require_ready()
    assert any(r.trade_date == obs_dates[1] for r in div_res.reports)
    readiness.require_export(ExportReadiness(market_dates=(obs_dates[1],)))

    # 6. Affected non-future date OUTSIDE requested range is still checked!
    #    Rewrite obs_dates[0] while requesting only [obs_dates[0], obs_dates[0]];
    #    dependent obs_dates[1..2] outside [obs_dates[0], obs_dates[0]] are bumped & auto-checked!
    rewrite_src = _FakeSource(
        "tushare",
        trade_cal=flip_back_cal,
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={
            obs_dates[0]: _make_daily_df(obs_dates[0], instruments, turnover_cny=1_000_010.0)
        },
    )
    rw_rep = DataSyncer(store, {"tushare": rewrite_src}, cfg).sync(
        obs_dates[0], obs_dates[0], datasets=["daily"], resume=False
    )
    assert obs_dates[1] in rw_rep.bumped_market_non_calendar_dates
    assert obs_dates[2] in rw_rep.bumped_market_non_calendar_dates
    rw_res = readiness.after_sync(rw_rep)
    rw_res.require_ready()
    checked_dates = {r.trade_date for r in rw_res.reports}
    assert set(obs_dates).issubset(checked_dates)

    # 7. Out-of-window stale date & bumped future date guidance (future never hits checker)
    d_future = date(2026, 6, 15)  # > now_june10 (2026-06-10)
    seed_layer1_qa_records(
        store, [obs_dates[0]], scope="market", data_generation=0
    )  # stale outside [6/3, 6/3]
    out_of_win_rep = DataSyncer(store, {"tushare": flip_src}, cfg).sync(
        obs_dates[2], obs_dates[2], datasets=["trade_cal"], resume=False
    )
    out_of_win_res = readiness.after_sync(out_of_win_rep)
    assert obs_dates[0] not in {r.trade_date for r in out_of_win_res.reports}
    assert any(
        "qw data check --layer 1 --date <YYYY-MM-DD>" in g
        for g in out_of_win_res.operator_guidance
    )

    # Bumped future non-calendar date emits dated future guidance and never calls checker
    future_src = _FakeSource(
        "tushare",
        trade_cal=flip_back_cal,
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={d_future: _make_daily_df(d_future, instruments)},
    )
    fut_rep = DataSyncer(store, {"tushare": future_src}, cfg).sync(
        d_future, d_future, datasets=["daily"], resume=False
    )
    fut_res = readiness.after_sync(fut_rep)
    fut_res.require_ready()
    assert fut_res.reports == ()
    assert any(
        d_future.isoformat() in g and "future market date" in g and "qw data check" in g
        for g in fut_res.operator_guidance
    )


def test_explicit_financial_sync_with_future_end_date_caps_to_today_shanghai(
    tmp_path: Path,
) -> None:
    today_sh = date(2026, 6, 10)
    future_end = date(2026, 6, 20)
    now_sh = datetime(2026, 6, 10, 16, 0, tzinfo=SHANGHAI_TZ)
    store = _seed_minimal_store(
        tmp_path / "store",
        [date(2026, 6, 8)],
        cal_start=date(2026, 6, 1),
        cal_end=future_end,
    )
    cfg = _make_sources_config()
    cfg_path = _write_sources_yaml(tmp_path / "sources.yaml", cfg)
    fin_df = _make_financial_pit_df(
        [("XSHG:600000", date(2026, 3, 31), date(2026, 6, 8), "revenue", 500.0, 0)]
    )
    src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 6, 1), future_end),
        stock_basic=_make_stock_basic_df(("XSHG:600000", "XSHE:000001")),
        financial_by_ann={date(2026, 6, 8): fin_df},
    )
    runs_dir = tmp_path / "runs_fin_future"
    rc = run_data_cli(
        [
            "sync",
            "--start",
            "2026-06-01",
            "--end",
            future_end.isoformat(),
            "--datasets",
            "financial_pit",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(runs_dir),
        ],
        source_factory=lambda _c, _p: {"tushare": src},
        now_fn=_fixed_now(now_sh),
    )
    assert rc == EXIT_OK
    qlog = store.read_quality_log(layer="layer1", scope="financial_pit", latest_only=False)
    assert list(qlog["trade_date"]) == [today_sh]
    assert future_end not in set(qlog["trade_date"])

    # Verify sync keeps flat 6-field layer1_quality list
    meta = _latest_run_meta(runs_dir)
    l1_list = meta["params"]["layer1_quality"]
    assert isinstance(l1_list, list) and len(l1_list) == 1
    assert set(l1_list[0].keys()) == {
        "trade_date",
        "layer",
        "scope",
        "status",
        "warning_count",
        "blocker_count",
    }
    assert l1_list[0]["trade_date"] == today_sh.isoformat()
    assert l1_list[0]["scope"] == "financial_pit"


@pytest.mark.parametrize(
    "dataset",
    ["daily_basic", "index_daily", "stk_limit", "suspend"],
)
def test_extended_market_tables_single_dataset_update_bumps_and_auto_qa_without_fanout(
    tmp_path: Path,
    dataset: str,
) -> None:
    """Each of the 4 extended market tables bumps only its updated trade_date, triggers
    automatic Layer 1 market QA for that date only, and has zero cross-day fanout.
    """
    d1 = date(2026, 6, 1)
    d2 = date(2026, 6, 2)
    d3 = date(2026, 6, 3)
    instruments = ("XSHG:600000", "XSHE:000001")
    store = _seed_minimal_store(
        tmp_path / f"store_{dataset}",
        [d1, d2, d3],
        instruments=instruments,
    )
    cfg = _make_sources_config(include_financial=False)
    readiness = DataReadiness(store, sources_config=cfg, now_fn=_fixed_now())
    for td in (d1, d2, d3):
        readiness.check(td, scope="market", layer="1").require_ready()

    gen_before = {td: store.current_generation("market", td) for td in (d1, d2, d3)}
    qlog_rows_before = len(
        store.read_quality_log(layer="layer1", scope="market", latest_only=False)
    )

    src_kwargs: dict[str, Any] = {
        "trade_cal": _make_trade_cal_df(d1, d3),
        "stock_basic": _make_stock_basic_df(instruments),
    }
    index_ids: tuple[str, ...] = ()
    if dataset == "daily_basic":
        src_kwargs["daily_basic_by_date"] = {
            d2: _make_daily_basic_df(d2, instruments, turnover_rate=2.3)
        }
    elif dataset == "index_daily":
        index_ids = ("XSHG:000300",)
        src_kwargs["index_daily_by_id"] = {
            "XSHG:000300": _make_index_daily_df(d2, "XSHG:000300", close=3520.0)
        }
    elif dataset == "stk_limit":
        src_kwargs["stk_limit_by_date"] = {
            d2: _make_stk_limit_df(d2, instruments, up_limit=11.0, down_limit=9.0)
        }
    elif dataset == "suspend":
        src_kwargs["suspend_by_date"] = {
            d2: _make_suspend_df(d2, (instruments[0],), suspend_type="S")
        }

    src = _FakeSource("tushare", **src_kwargs)
    report = DataSyncer(store, {"tushare": src}, cfg).update(
        d2,
        datasets=[dataset],
        index_ids=index_ids,
    )
    assert report.bumped_market_non_calendar_dates == (d2,)
    assert report.bumped_market_calendar_dates == ()
    assert store.current_generation("market", d2) == gen_before[d2] + 1
    assert store.current_generation("market", d1) == gen_before[d1]
    assert store.current_generation("market", d3) == gen_before[d3]

    res = readiness.after_sync(report)
    res.require_ready()
    assert len(res.reports) == 1
    assert res.reports[0].trade_date == d2
    assert res.reports[0].scope == "market"
    assert res.reports[0].status == "pass"

    qlog_all = store.read_quality_log(layer="layer1", scope="market", latest_only=False)
    assert len(qlog_all) == qlog_rows_before + 1
    latest = store.read_quality_log(layer="layer1", scope="market", latest_only=True)
    latest_gen = {
        row["trade_date"]: int(row["data_generation"])
        for row in latest.to_dict(orient="records")
    }
    assert latest_gen[d2] == gen_before[d2] + 1
    assert latest_gen[d1] == gen_before[d1]
    assert latest_gen[d3] == gen_before[d3]
    readiness.require_export(ExportReadiness(market_dates=(d1, d2, d3)))

    # Repeating identical single-dataset update is idempotent: zero bump, zero QA
    report_again = DataSyncer(store, {"tushare": src}, cfg).update(
        d2,
        datasets=[dataset],
        index_ids=index_ids,
    )
    assert report_again.bumped_market_non_calendar_dates == ()
    res_again = readiness.after_sync(report_again)
    res_again.require_ready()
    assert res_again.reports == ()


# ---------------------------------------------------------------------------
# Section F: Dual Export Gates (require_export) Edge Cases
# ---------------------------------------------------------------------------


def test_export_gate_cross_scope_missing_registry_unbypassable_and_zero_side_effects(
    tmp_path: Path,
) -> None:
    d1 = date(2026, 6, 1)
    d2 = date(2026, 6, 2)  # unwritten date -> G == 0
    store = _seed_minimal_store(
        tmp_path / "store",
        [d1],
        cal_start=d1,
        cal_end=d1,
        financial_rows=[
            ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 100.0, 0),
        ],
    )
    assert store.current_generation("market", d2) == 0

    # 1. Cross-scope missing registry: seed ONLY market scope (including G=0 date!),
    #    delete canonical_generations.parquet, then request financial_pit (which has ZERO evidence!)
    #    WITH require_qa_passed=False -> MUST STILL raise DATA_QUALITY_BLOCKER with ZERO writes!
    seed_layer1_qa_records(store, [d2], scope="market")  # G == 0 generation-bearing row
    reg_path = store.canonical_path("canonical_generations")
    if reg_path.exists():
        reg_path.unlink()

    fin_out = tmp_path / "fin_out"
    fin_out.mkdir()
    sentinel_file = fin_out / "keep_me.txt"
    sentinel_file.write_text("do-not-touch", encoding="utf-8")
    before_fin = _snapshot_tree(fin_out)

    with pytest.raises(QuantError) as cross_exc:
        export_qlib_financial(
            store, fin_out, as_of_date=d1, require_qa_passed=False, now_fn=_fixed_now()
        )
    assert cross_exc.value.code == DATA_QUALITY_BLOCKER
    assert _snapshot_tree(fin_out) == before_fin

    # 2. Corrupt registry is unbypassable even with require_qa_passed=False
    reg_path.write_bytes(b"NOT_A_PARQUET_FILE")
    with pytest.raises(QuantError) as corrupt_reg_exc:
        export_qlib(
            store,
            tmp_path / "uni_corrupt",
            start=d1,
            end=d1,
            include_financial=False,
            require_qa_passed=False,
            now_fn=_fixed_now(),
        )
    assert corrupt_reg_exc.value.code == DATA_QUALITY_BLOCKER
    assert not (tmp_path / "uni_corrupt").exists()

    # 3. Corrupt evidence_seq (duplicate) and invalid policy_fingerprint format are unbypassable
    store_bad = _seed_minimal_store(tmp_path / "store_bad", [d1])
    qlog_bad = store_bad.canonical_path("quality_log")
    qlog_bad.parent.mkdir(parents=True, exist_ok=True)
    bad_fp_table = pa.table(
        {
            "trade_date": pa.array([d1], type=pa.date32()),
            "layer": pa.array(["layer1"], type=pa.string()),
            "scope": pa.array(["market"], type=pa.string()),
            "status": pa.array(["pass"], type=pa.string()),
            "blocker_count": pa.array([0], type=pa.int64()),
            "warning_count": pa.array([0], type=pa.int64()),
            "checked_at": pa.array([_DEFAULT_NOW], type=pa.timestamp("us", tz="UTC")),
            "available_at": pa.array([_DEFAULT_NOW], type=pa.timestamp("us", tz="UTC")),
            "availability_basis": pa.array(["observed"], type=pa.string()),
            "report_uri": pa.array([None], type=pa.string()),
            "data_generation": pa.array([1], type=pa.int64()),
            "policy_fingerprint": pa.array(["not-a-valid-fingerprint"], type=pa.string()),
            "evidence_seq": pa.array([1], type=pa.int64()),
        }
    )
    pq.write_table(bad_fp_table, qlog_bad)
    with pytest.raises(QuantError) as fp_exc:
        DataReadiness(store_bad, now_fn=_fixed_now()).require_export(
            ExportReadiness(market_dates=(d1,), require_qa_passed=False)
        )
    assert fp_exc.value.code == DATA_QUALITY_BLOCKER

    # 4. Standalone empty financial export cleans ONLY output_dir/financial, NEVER root siblings!
    store_empty_fin = _seed_minimal_store(tmp_path / "store_empty_fin", [d1])
    clean_root = tmp_path / "clean_root"
    (clean_root / "financial").mkdir(parents=True)
    (clean_root / "financial" / "stale.bin").write_bytes(b"old")
    (clean_root / "root_keep.txt").write_text("precious", encoding="utf-8")
    res_empty = export_qlib_financial(
        store_empty_fin, clean_root, as_of_date=d1, now_fn=_fixed_now()
    )
    assert res_empty.instrument_count == 0
    assert not (clean_root / "financial").exists()
    assert (clean_root / "root_keep.txt").read_text(encoding="utf-8") == "precious"

    # 5. Unified --skip-financial skips financial gate while STILL enforcing market gate
    with pytest.raises(QuantError) as mkt_gate_exc:
        export_qlib(
            store_empty_fin,
            tmp_path / "skip_fin_out",
            start=d1,
            end=d1,
            include_financial=False,
            now_fn=_fixed_now(),
        )
    assert mkt_gate_exc.value.code == DATA_QUALITY_BLOCKER
    assert mkt_gate_exc.value.details["missing_count"] == 1
    assert not (tmp_path / "skip_fin_out").exists()


def test_financial_window_coverage_rules_and_friday_vs_sunday_shift_behavior(
    tmp_path: Path,
) -> None:
    fri = date(2026, 6, 5)
    sun = date(2026, 6, 7)
    mon = date(2026, 6, 8)
    tue = date(2026, 6, 9)
    store = _seed_minimal_store(
        tmp_path / "store",
        [fri, mon, tue],
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 12),
        financial_rows=[
            ("XSHG:600000", date(2026, 3, 31), fri, "revenue", 100.0, 0),
        ],
    )
    readiness = DataReadiness(store, now_fn=_fixed_now())

    # 1. Earlier evidence on Friday satisfies Monday when NO new rows exist in (fri, mon]
    seed_layer1_qa_records(store, [fri], scope="financial_pit")
    readiness.require_export(ExportReadiness(financial_as_of=mon))

    # 2. New announcement on Monday AFTER Friday evidence (same current gen) -> uncovered window
    store.write_canonical(
        "financial_pit",
        _make_financial_pit_df([("XSHE:000001", date(2026, 3, 31), mon, "revenue", 200.0, 0)]),
    )
    seed_layer1_qa_records(store, [fri], scope="financial_pit")  # current gen, older date
    with pytest.raises(QuantError) as win_exc:
        readiness.require_export(ExportReadiness(financial_as_of=mon))
    assert win_exc.value.code == DATA_QUALITY_BLOCKER
    assert win_exc.value.details["reason"] == "uncovered_financial_window"

    # 3. NULL ann_date with current/past period_end <= effective_as_of -> uncovered window
    store_null = _seed_minimal_store(
        tmp_path / "store_null",
        [fri, mon],
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 12),
        financial_rows=[
            ("XSHG:600000", date(2026, 3, 31), None, "revenue", 100.0, 0),
        ],
    )
    seed_layer1_qa_records(store_null, [fri], scope="financial_pit")
    with pytest.raises(QuantError) as null_exc:
        DataReadiness(store_null, now_fn=_fixed_now()).require_export(
            ExportReadiness(financial_as_of=mon)
        )
    assert null_exc.value.details["reason"] == "uncovered_financial_window"

    # 4. NULL ann_date with strictly future period_end > effective_as_of -> passes!
    store_fut_null = _seed_minimal_store(
        tmp_path / "store_fut_null",
        [fri, mon],
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 12),
        financial_rows=[
            ("XSHG:600000", date(2026, 9, 30), None, "revenue", 100.0, 0),
        ],
    )
    seed_layer1_qa_records(store_fut_null, [fri], scope="financial_pit")
    DataReadiness(store_fut_null, now_fn=_fixed_now()).require_export(
        ExportReadiness(financial_as_of=mon)
    )

    # 5. Friday historical record + valid Friday announcement + Sunday-only financial evidence:
    #    - Unified export(end=Sunday) freezes financial_as_of to Friday -> has Friday-visible
    #      historical record, so Sunday-only evidence CANNOT satisfy Friday -> BLOCKS
    #      (missing_count=1, effective_as_of=Friday)!
    #    - Standalone export_qlib_financial(as_of_date=Sunday, ann_date_shift_sessions=0) PASSES
    #      with Sunday evidence and includes the Friday announcement (and weekend announcements)!
    #    - Standalone export_qlib_financial(as_of_date=Monday, ann_date_shift_sessions=1) verifies
    #      a valid Friday announcement with shift=1 first outputs on next open session Monday
    #      (20260608) and NOT on Friday/Sunday!
    store_sun = _seed_minimal_store(
        tmp_path / "store_sun",
        [fri, mon],
        cal_start=date(2026, 6, 1),
        cal_end=date(2026, 6, 12),
        financial_rows=[
            ("XSHG:600000", date(2025, 12, 31), date(2026, 4, 20), "revenue", 400.0, 0),
            ("XSHG:600000", date(2026, 3, 31), fri, "revenue", 555.0, 0),
        ],
    )
    seed_layer1_qa_records(store_sun, [fri, mon], scope="market")
    seed_layer1_qa_records(store_sun, [sun], scope="financial_pit")

    with pytest.raises(QuantError) as sun_uni_exc:
        export_qlib(
            store_sun,
            tmp_path / "sun_uni_out",
            start=fri,
            end=sun,
            now_fn=_fixed_now(),
        )
    assert sun_uni_exc.value.code == DATA_QUALITY_BLOCKER
    assert sun_uni_exc.value.details["scope"] == "financial_pit"
    assert sun_uni_exc.value.details["effective_as_of"] == fri.isoformat()
    assert sun_uni_exc.value.details["missing_count"] == 1

    def _unpack_pit_data(data_path: Path) -> list[tuple[int, int, float, int]]:
        raw = data_path.read_bytes()
        assert len(raw) % QLIB_PIT_RECORD_SIZE == 0
        return [
            struct.unpack_from(QLIB_PIT_DATA_FORMAT, raw, i * QLIB_PIT_RECORD_SIZE)
            for i in range(len(raw) // QLIB_PIT_RECORD_SIZE)
        ]

    # Standalone Sunday (shift=0) passes with Sunday-only evidence and includes Friday ann_date
    sun_fin_out_s0 = tmp_path / "sun_fin_out_s0"
    fin_res_s0 = export_qlib_financial(
        store_sun,
        sun_fin_out_s0,
        as_of_date=sun,
        ann_date_shift_sessions=0,
        now_fn=_fixed_now(),
    )
    assert fin_res_s0.instrument_count == 1
    pit_s0 = _unpack_pit_data(sun_fin_out_s0 / "financial" / "sh600000" / "revenue_ytd_q.data")
    assert [(rec[0], rec[1]) for rec in pit_s0] == [
        (20260420, 202504),
        (20260605, 202601),
    ]

    # Standalone Sunday (shift=1) passes with Sunday-only evidence; Friday announcement is NOT yet
    # visible on Sunday (shifted to Monday 20260608 > Sunday 20260607)
    sun_fin_out_s1 = tmp_path / "sun_fin_out_s1"
    export_qlib_financial(
        store_sun,
        sun_fin_out_s1,
        as_of_date=sun,
        ann_date_shift_sessions=1,
        now_fn=_fixed_now(),
    )
    pit_sun_s1 = _unpack_pit_data(
        sun_fin_out_s1 / "financial" / "sh600000" / "revenue_ytd_q.data"
    )
    assert [rec[1] for rec in pit_sun_s1] == [202504]

    # Next open session Monday (shift=1): Friday announcement FIRST outputs at Monday 20260608!
    mon_fin_out_s1 = tmp_path / "mon_fin_out_s1"
    export_qlib_financial(
        store_sun,
        mon_fin_out_s1,
        as_of_date=mon,
        ann_date_shift_sessions=1,
        now_fn=_fixed_now(),
    )
    pit_mon_s1 = _unpack_pit_data(
        mon_fin_out_s1 / "financial" / "sh600000" / "revenue_ytd_q.data"
    )
    assert pit_mon_s1[-1][0] == 20260608
    assert pit_mon_s1[-1][1] == 202601
    assert pit_mon_s1[-1][2] == pytest.approx(555.0)


def test_calendar_gap_external_trading_calendar_predecessor_1000_bar_flip_blocks_stale_export(
    tmp_path: Path,
) -> None:
    """When local trade_cal omits target date T, T has prior pass evidence, and an explicit
    external TradingCalendar includes T, flipping a closed predecessor day P with 1,000 real
    daily bars from closed -> open bumps market:<T> and default export refuses stale without
    modifying any pre-existing export files or mtimes.
    """
    p_day = date(2026, 6, 1)  # predecessor in trailing-5 window, initially closed w/ 1,000 bars
    d2 = date(2026, 6, 2)
    d3 = date(2026, 6, 3)
    d4 = date(2026, 6, 4)
    t_day = date(2026, 6, 5)  # target date MISSING from local trade_cal

    many_instruments = tuple(f"XSHG:{600000 + i:06d}" for i in range(1000))
    core_instruments = many_instruments[:2]

    store = DataStore(tmp_path / "store")
    # Local trade_cal covers p_day..d4 ONLY (omits t_day), with p_day initially closed!
    store.write_canonical(
        "trade_cal",
        _make_trade_cal_df(p_day, d4, closed_dates={p_day}),
    )
    store.write_canonical("stock_basic", _make_stock_basic_df(many_instruments))
    # 1,000 real daily bars on predecessor p_day
    store.write_canonical("daily", _make_daily_df(p_day, many_instruments, close=10.0))
    store.write_canonical("adj_factor", _make_adj_df(p_day, many_instruments, factor=1.0))
    for td in (d2, d3, d4, t_day):
        store.write_canonical("daily", _make_daily_df(td, core_instruments, close=10.0))
        store.write_canonical("adj_factor", _make_adj_df(td, core_instruments, factor=1.0))

    # Seed valid current-generation pass evidence for d2..d4 and t_day
    seed_layer1_qa_records(
        store,
        [d2, d3, d4, t_day],
        scope="market",
        checked_at=_DEFAULT_NOW,
    )

    external_cal = TradingCalendar([d2, d3, d4, t_day])
    uni_policy = UniversePolicy(
        min_listed_sessions=0,
        adv_window=1,
        min_adv_cny=0.0,
        require_full_adv_window=False,
    )
    out_dir = tmp_path / "qlib_out"
    export_qlib(
        store,
        out_dir,
        start=d2,
        end=t_day,
        universe_policy=uni_policy,
        calendar=external_cal,
        include_financial=False,
        now_fn=_fixed_now(),
    )
    bytes_before = _snapshot_tree(out_dir)
    mtimes_before = {
        str(p.relative_to(out_dir)): p.stat().st_mtime_ns
        for p in sorted(out_dir.rglob("*"))
        if p.is_file()
    }
    assert bytes_before

    gen_t_before = store.current_generation("market", t_day)

    # Flip 1,000-bar predecessor p_day from closed -> open; local trade_cal STILL omits t_day
    mr = store.write_canonical(
        "trade_cal",
        _make_trade_cal_df(p_day, p_day, open_overrides={p_day}),
    )
    assert t_day in mr.bumped_market_dates
    assert store.current_generation("market", t_day) == gen_t_before + 1
    assert t_day not in set(store.read_canonical("trade_cal")["trade_date"])

    # Default export_qlib with explicit external TradingCalendar rejects stale & preserves output
    with pytest.raises(QuantError) as exc_stale:
        export_qlib(
            store,
            out_dir,
            start=d2,
            end=t_day,
            universe_policy=uni_policy,
            calendar=external_cal,
            include_financial=False,
            now_fn=_fixed_now(),
        )
    assert exc_stale.value.code == DATA_QUALITY_BLOCKER
    assert t_day.isoformat() in exc_stale.value.details["sample_stale_dates"]
    assert "generation_mismatch" in exc_stale.value.details["stale_reasons"]
    assert _snapshot_tree(out_dir) == bytes_before
    mtimes_after = {
        str(p.relative_to(out_dir)): p.stat().st_mtime_ns
        for p in sorted(out_dir.rglob("*"))
        if p.is_file()
    }
    assert mtimes_after == mtimes_before

    # Even after re-verifying d2..d4 (leaving ONLY calendar-gap target T stale), export still blocks
    seed_layer1_qa_records(
        store,
        [d2, d3, d4],
        scope="market",
        checked_at=_DEFAULT_NOW + timedelta(minutes=5),
    )
    with pytest.raises(QuantError) as exc_t_only:
        export_qlib(
            store,
            out_dir,
            start=d2,
            end=t_day,
            universe_policy=uni_policy,
            calendar=external_cal,
            include_financial=False,
            now_fn=_fixed_now(),
        )
    assert exc_t_only.value.code == DATA_QUALITY_BLOCKER
    assert exc_t_only.value.details["stale_count"] == 1
    assert exc_t_only.value.details["sample_stale_dates"] == [t_day.isoformat()]
    assert exc_t_only.value.details["stale_reasons"] == ["generation_mismatch"]
    assert _snapshot_tree(out_dir) == bytes_before
    assert {
        str(p.relative_to(out_dir)): p.stat().st_mtime_ns
        for p in sorted(out_dir.rglob("*"))
        if p.is_file()
    } == mtimes_before


# ---------------------------------------------------------------------------
# Section G: Deterministic Concurrency Tests (ZERO time.sleep ordering!)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("cli_cmd", ["sync", "update"])
def test_deterministic_concurrency_cli_holds_workflow_latch_across_write_ahead_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cli_cmd: Literal["sync", "update"],
) -> None:
    """Prove CLI sync/update holds store_workflow across canonical write -> auto-QA so
    export_qlib, export_qlib_financial, and DataReadiness.check cannot cross the
    write-ahead window (0 time.sleep ordering, bounded waits/joins + finally cleanup).
    """
    d1 = date(2026, 6, 1)
    instruments = ("XSHG:600000", "XSHE:000001")
    store = _seed_minimal_store(
        tmp_path / f"store_{cli_cmd}",
        [d1],
        instruments=instruments,
        cal_start=date(2026, 5, 25),
        cal_end=date(2026, 6, 5),
        financial_rows=[
            ("XSHG:600000", date(2026, 3, 31), date(2026, 4, 20), "revenue", 100.0, 0),
        ],
    )
    DataReadiness(store, now_fn=_fixed_now()).check(d1, scope="all", layer="1").require_ready()

    cfg = _make_sources_config()
    cfg_path = _write_sources_yaml(tmp_path / f"sources_{cli_cmd}.yaml", cfg)
    # New modified close + new financial row so BOTH scopes bump generation in write-ahead window!
    fake_src = _FakeSource(
        "tushare",
        trade_cal=_make_trade_cal_df(date(2026, 5, 25), date(2026, 6, 5)),
        stock_basic=_make_stock_basic_df(instruments),
        daily_by_date={d1: _make_daily_df(d1, instruments, close=11.5)},
        adj_by_date={d1: _make_adj_df(d1, instruments)},
        financial_by_ann={
            d1: _make_financial_pit_df(
                [("XSHE:000001", date(2026, 3, 31), d1, "revenue", 400.0, 0)]
            )
        },
    )

    entered_write_ahead = threading.Event()
    release_write_ahead = threading.Event()
    orig_after_sync = DataReadiness.after_sync

    def _paused_after_sync(self: DataReadiness, report: Any, *, skip_quality: bool = False):
        entered_write_ahead.set()
        assert release_write_ahead.wait(timeout=10.0), "timed out waiting to release write-ahead"
        return orig_after_sync(self, report, skip_quality=skip_quality)

    monkeypatch.setattr(DataReadiness, "after_sync", _paused_after_sync)

    cli_args = (
        [
            "sync",
            "--start",
            d1.isoformat(),
            "--end",
            d1.isoformat(),
            "--datasets",
            "daily,financial_pit",
            "--no-resume",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / f"runs_{cli_cmd}"),
        ]
        if cli_cmd == "sync"
        else [
            "update",
            "--date",
            d1.isoformat(),
            "--datasets",
            "daily,financial_pit",
            "--sources-config",
            str(cfg_path),
            "--data-dir",
            str(store.root),
            "--runs-dir",
            str(tmp_path / f"runs_{cli_cmd}"),
        ]
    )

    cli_result: dict[str, Any] = {}

    def _run_cli_worker() -> None:
        try:
            cli_result["rc"] = run_data_cli(
                cli_args,
                source_factory=lambda _c, _p: {"tushare": fake_src},
                now_fn=_fixed_now(),
            )
        except BaseException as exc:  # pragma: no cover - surfaced in main thread
            cli_result["exc"] = exc

    contended_events: list[tuple[Path, str]] = []
    contention_lock = threading.Lock()
    all_three_contended = threading.Event()

    def _on_contention(root: Path, lock_name: str) -> None:
        if lock_name != "workflow":
            return
        with contention_lock:
            contended_events.append((root, lock_name))
            if len(contended_events) >= 3:
                all_three_contended.set()

    caller_errors: dict[str, BaseException] = {}
    caller_done: dict[str, bool] = {}

    def _make_caller(label: str, fn: Any):
        def _target() -> None:
            try:
                fn()
                caller_done[label] = True
            except BaseException as exc:
                caller_errors[label] = exc

        return _target

    t_cli = threading.Thread(target=_run_cli_worker, name=f"cli-{cli_cmd}")
    t_uni = threading.Thread(
        target=_make_caller(
            "export_qlib",
            lambda: export_qlib(
                store,
                tmp_path / f"out_uni_{cli_cmd}",
                start=d1,
                end=d1,
                now_fn=_fixed_now(),
            ),
        ),
        name="export-qlib",
    )
    t_fin = threading.Thread(
        target=_make_caller(
            "export_qlib_financial",
            lambda: export_qlib_financial(
                store,
                tmp_path / f"out_fin_{cli_cmd}",
                as_of_date=d1,
                now_fn=_fixed_now(),
            ),
        ),
        name="export-fin",
    )
    t_chk = threading.Thread(
        target=_make_caller(
            "check",
            lambda: DataReadiness(store, now_fn=_fixed_now())
            .check(d1, scope="all", layer="1")
            .require_ready(),
        ),
        name="readiness-check",
    )

    with lock_test_options(timeout_seconds=10.0, on_contention=_on_contention):
        t_cli.start()
        try:
            assert entered_write_ahead.wait(timeout=10.0), "CLI never reached write-ahead window"
            # Start all three concurrent public entrypoints while CLI holds outer workflow latch
            t_uni.start()
            t_fin.start()
            t_chk.start()

            # Deterministic proof: all 3 actually hit real workflow lock contention!
            assert all_three_contended.wait(timeout=10.0), (
                f"expected 3 workflow contentions, got {contended_events}"
            )
            assert not caller_done, "no concurrent caller may finish inside write-ahead window"
            assert not caller_errors, f"unexpected early errors: {caller_errors}"
        finally:
            release_write_ahead.set()
            for th in (t_cli, t_uni, t_fin, t_chk):
                if th.is_alive():
                    th.join(timeout=10.0)

    for th in (t_cli, t_uni, t_fin, t_chk):
        assert not th.is_alive(), f"thread {th.name} failed to terminate"

    assert "exc" not in cli_result, f"CLI worker raised: {cli_result.get('exc')}"
    assert cli_result["rc"] == EXIT_OK
    assert not caller_errors, f"concurrent callers failed: {caller_errors}"
    assert caller_done == {
        "export_qlib": True,
        "export_qlib_financial": True,
        "check": True,
    }
    expected_root = store.root.resolve()
    assert all(r == expected_root and name == "workflow" for r, name in contended_events)
