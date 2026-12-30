"""Offline Plotly figure contract tests (Issues #87 & #88).

When the optional ``[viz]`` dependencies (``plotly`` / ``marimo``) are installed,
every chart contract test runs without skipping and asserts concrete
``Figure.to_plotly_json()`` structure from real temporary Parquet fixtures.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.errors import DATA_QUALITY_BLOCKER
from qw.data.quality_evidence import policy_fingerprint
from qw.data.store import CANONICAL_SPECS
from qw.viz.queries import (
    query_financial_pit,
    query_health_inspection,
    query_industry_cross_section,
    query_industry_drilldown,
    query_stock_overview,
)

plotly = pytest.importorskip("plotly")


def _write_dataset(
    root: Path,
    dataset: str,
    rows: list[dict[str, object]],
    *,
    year: int | None = None,
) -> None:
    spec = CANONICAL_SPECS[dataset]
    canonical = root / "canonical"
    if spec.partitioned_by_year:
        assert year is not None
        path = canonical / dataset / f"year={year}" / "part.parquet"
    else:
        path = canonical / f"{dataset}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = {name: [r.get(name) for r in rows] for name in spec.schema.names}
    pq.write_table(pa.table(columns, schema=spec.schema), path)


def _populate_sample_store(root: Path) -> list[date]:
    days: list[date] = []
    cur = date(2026, 3, 2)
    while len(days) < 5:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    d0, d1, d2, d3, d4 = days

    _write_dataset(
        root,
        "trade_cal",
        [{"exchange": "SZSE", "trade_date": d, "is_open": True} for d in days],
    )
    _write_dataset(
        root,
        "stock_basic",
        [
            {
                "instrument_id": "000001.SZ",
                "symbol": "000001",
                "exchange": "SZSE",
                "board": "main",
                "list_status": "L",
                "list_date": date(1991, 4, 3),
                "delist_date": None,
            }
        ],
    )
    # d0 traded, d1 suspended, d2 resumption traded, d3 missing bar, d4 zero volume
    _write_dataset(
        root,
        "daily",
        [
            {
                "trade_date": d0,
                "instrument_id": "000001.SZ",
                "open": 10.0,
                "high": 10.8,
                "low": 9.9,
                "close": 10.5,
                "pre_close": 10.0,
                "volume_shares": 100_000,
                "turnover_cny": 1_050_000.0,
                "source": "tushare",
            },
            {
                "trade_date": d2,
                "instrument_id": "000001.SZ",
                "open": 10.6,
                "high": 11.0,
                "low": 10.4,
                "close": 10.9,
                "pre_close": 10.5,
                "volume_shares": 150_000,
                "turnover_cny": 1_635_000.0,
                "source": "tushare",
            },
            {
                "trade_date": d4,
                "instrument_id": "000001.SZ",
                "open": 10.9,
                "high": 10.9,
                "low": 10.9,
                "close": 10.9,
                "pre_close": 10.9,
                "volume_shares": 0,
                "turnover_cny": 0.0,
                "source": "tushare",
            },
        ],
        year=2026,
    )
    _write_dataset(
        root,
        "adj_factor",
        [
            {
                "trade_date": d0,
                "instrument_id": "000001.SZ",
                "adj_factor": 2.0,
                "source": "tushare",
            },
            {
                "trade_date": d2,
                "instrument_id": "000001.SZ",
                "adj_factor": 2.0,
                "source": "tushare",
            },
        ],
        year=2026,
    )
    _write_dataset(
        root,
        "stk_limit",
        [
            {
                "trade_date": d,
                "instrument_id": "000001.SZ",
                "up_limit": 11.5,
                "down_limit": 9.5,
                "source": "tushare",
            }
            for d in (d0, d2)
        ],
        year=2026,
    )
    _write_dataset(
        root,
        "suspend",
        [
            {
                "trade_date": d1,
                "instrument_id": "000001.SZ",
                "suspend_type": "S",
                "source": "tushare",
            },
            {
                "trade_date": d2,
                "instrument_id": "000001.SZ",
                "suspend_type": "R",
                "source": "tushare",
            },
        ],
        year=2026,
    )
    _write_dataset(
        root,
        "namechange",
        [
            {
                "instrument_id": "000001.SZ",
                "name": "*ST平安",
                "start_date": d0,
                "end_date": d2,
                "is_st": True,
            }
        ],
    )
    _write_dataset(
        root,
        "dividend",
        [
            {
                "instrument_id": "000001.SZ",
                "end_date": date(2025, 12, 31),
                "ann_date": d0,
                "record_date": d1,
                "ex_date": d2,
                "pay_date": d3,
                "div_listdate": None,
                "cash_div_per_share": 0.3,
                "bonus_ratio": 0.0,
                "source": "tushare",
            }
        ],
    )
    _write_dataset(
        root,
        "daily_basic",
        [
            {
                "trade_date": d0,
                "instrument_id": "000001.SZ",
                "pe_ttm": 6.2,
                "pb": 0.72,
                "total_mv_cny": 200e9,
                "circ_mv_cny": 180e9,
                "turnover_rate": 0.011,
                "source": "tushare",
            },
            {
                "trade_date": d2,
                "instrument_id": "000001.SZ",
                "pe_ttm": 6.5,
                "pb": 0.75,
                "total_mv_cny": 208e9,
                "circ_mv_cny": 185e9,
                "turnover_rate": 0.015,
                "source": "tushare",
            },
        ],
        year=2026,
    )
    _write_dataset(
        root,
        "financial_pit",
        [
            # Pre-calendar legacy point
            {
                "instrument_id": "000001.SZ",
                "report_period_end": date(2025, 9, 30),
                "report_period": 20250930,
                "ann_date": date(2025, 10, 25),
                "report_type": "1",
                "update_flag": 0,
                "statement": "income",
                "field": "revenue",
                "metric_kind": "flow_ytd",
                "value": 900.0,
                "source": "tushare",
            },
            # Verified point (ann d0 -> eff d1 <= d4)
            {
                "instrument_id": "000001.SZ",
                "report_period_end": date(2025, 12, 31),
                "report_period": 20251231,
                "ann_date": d0,
                "report_type": "1",
                "update_flag": 0,
                "statement": "income",
                "field": "revenue",
                "metric_kind": "flow_ytd",
                "value": 1200.0,
                "source": "tushare",
            },
        ],
        year=2026,
    )
    return days


class TestStockAndFinancialFigures:
    def test_stock_price_and_valuation_figures_plotly_json_contracts(self, tmp_path: Path) -> None:
        from qw.viz.figures import build_stock_price_figure, build_stock_valuation_figure

        days = _populate_sample_store(tmp_path)
        result = query_stock_overview(
            tmp_path,
            "000001.SZ",
            price_mode="adjusted",
            today=days[-1],
        )

        price_fig = build_stock_price_figure(result)
        pjson = price_fig.to_plotly_json()
        traces = pjson["data"]
        trace_by_name = {t["name"]: t for t in traces}

        # Candlestick exists and has NO candles on suspended (d1), missing (d3), zero_vol (d4)
        candle = trace_by_name["K线 (复权)"]
        assert candle["type"] == "candlestick"
        assert len(candle["x"]) == 5
        assert candle["open"][0] == pytest.approx(20.0)
        assert candle["open"][1] is None
        assert candle["open"][2] == pytest.approx(21.2)
        assert candle["open"][3] is None
        assert candle["open"][4] is None

        # Volume is in shares and NOT scaled by adj_factor=2.0
        vol = trace_by_name["成交量 (股)"]
        assert vol["type"] == "bar"
        assert vol["y"][0] == 100_000
        assert vol["y"][2] == 150_000
        assert vol["y"][4] == 0

        # Ex-dividend marker on d2, ST marker on d0..d1
        assert "除权日 (Ex-Div)" in trace_by_name
        assert trace_by_name["除权日 (Ex-Div)"]["x"] == [days[2].isoformat()]
        assert "历史 ST" in trace_by_name
        assert trace_by_name["历史 ST"]["x"] == [days[0].isoformat(), days[1].isoformat()]

        # Distinct reason traces for suspended / missing_bar / zero_volume
        assert "空白会话: 停牌" in trace_by_name
        assert "空白会话: 缺bar" in trace_by_name
        assert "空白会话: 零成交量" in trace_by_name

        # Valuation & turnover multi-axis figure (strictly daily_basic)
        val_fig = build_stock_valuation_figure(result)
        vjson = val_fig.to_plotly_json()
        vnames = {t["name"] for t in vjson["data"]}
        assert "PE (TTM)" in vnames
        assert "PB" in vnames
        assert "流通市值 (元)" in vnames
        assert "换手率 (%)" in vnames

    def test_financial_pit_figure_verified_legacy_and_no_calendar_omits_trend(
        self, tmp_path: Path
    ) -> None:
        from qw.viz.figures import build_financial_pit_figure

        days = _populate_sample_store(tmp_path)
        fin = query_financial_pit(
            tmp_path, "000001.SZ", field_group="盈利", today=days[-1]
        )
        fig = build_financial_pit_figure(fin)
        fjson = fig.to_plotly_json()
        names = [t["name"] for t in fjson["data"]]
        assert "revenue" in names
        assert "revenue (兼容回退·未核实)" in names

        # Remove trade_cal -> MUST NOT plot unverified trend!
        (tmp_path / "canonical" / "trade_cal.parquet").unlink()
        fin_no_cal = query_financial_pit(
            tmp_path, "000001.SZ", field_group="盈利", today=days[-1]
        )
        assert fin_no_cal.can_plot_trend is False
        fig_no_cal = build_financial_pit_figure(fin_no_cal)
        assert fig_no_cal.to_plotly_json()["data"] == []

    def test_marimo_data_app_runs_cleanly_on_populated_store(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pytest.importorskip("marimo")
        _populate_sample_store(tmp_path)
        monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path))

        from qw.viz.data_app import app

        outputs, defs = app.run()
        assert defs["overview"].state == "ready"
        assert defs["selected_inst"] == "000001.SZ"
        assert outputs is not None


class TestIndustryAndHealthFigures:
    def _populate_industry_and_health_store(self, root: Path) -> list[date]:
        days = _populate_sample_store(root)
        d0, d1, d2, d3, d4 = days
        ts = datetime(2026, 3, 6, 10, 0, 0, tzinfo=UTC)

        # Add industry_map, index_daily, quality_log, and financial_pit roe_wa
        _write_dataset(
            root,
            "industry_map",
            [
                {
                    "instrument_id": "000001.SZ",
                    "industry_l1": "I00",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                }
            ],
        )
        _write_dataset(
            root,
            "index_daily",
            [
                {
                    "trade_date": d0,
                    "index_id": "XSHG:000300",
                    "open": 4000.0,
                    "high": 4020.0,
                    "low": 3990.0,
                    "close": 4010.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d2,
                    "index_id": "XSHG:000300",
                    "open": 4010.0,
                    "high": 4030.0,
                    "low": 4000.0,
                    "close": 4025.0,
                    "source": "tushare",
                },
            ],
        )
        _write_dataset(
            root,
            "financial_pit",
            [
                {
                    "instrument_id": "000001.SZ",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d0,
                    "report_type": "1",
                    "update_flag": 0,
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.145,
                    "source": "tushare",
                }
            ],
            year=2025,
        )
        _write_dataset(
            root,
            "quality_log",
            [
                {
                    "trade_date": d0,
                    "layer": "layer1",
                    "scope": "market",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": "",
                    "data_generation": 1,
                    "policy_fingerprint": policy_fingerprint("market"),
                    "evidence_seq": 1,
                },
                {
                    "trade_date": d2,
                    "layer": "layer1",
                    "scope": "financial_pit",
                    "status": "warning",
                    "blocker_count": 0,
                    "warning_count": 1,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "calendar_day",
                    "report_uri": "",
                    "data_generation": 2,
                    "policy_fingerprint": policy_fingerprint("financial_pit"),
                    "evidence_seq": 2,
                },
            ],
        )
        return days

    def test_industry_summary_and_bubble_figures_plotly_json_contracts(
        self, tmp_path: Path
    ) -> None:
        from qw.viz.figures import (
            build_industry_bubble_figure,
            build_industry_summary_figure,
        )

        days = self._populate_industry_and_health_store(tmp_path)
        d2 = days[2]

        cs = query_industry_cross_section(tmp_path, trade_date=d2, today=days[-1])

        # Default metric bar chart
        mv_fig = build_industry_summary_figure(cs, metric="total_circ_mv_cny")
        mv_json = mv_fig.to_plotly_json()
        assert len(mv_json["data"]) == 1
        assert mv_json["data"][0]["type"] == "bar"
        assert mv_json["data"][0]["x"] == ["I00"]
        assert mv_json["data"][0]["meta"]["role"] == "industry_summary_bar"

        # Limit touches dual-trace bar chart
        lim_fig = build_industry_summary_figure(cs, metric="limit_touches")
        lim_json = lim_fig.to_plotly_json()
        assert len(lim_json["data"]) == 2
        roles = {t["meta"]["role"] for t in lim_json["data"]}
        assert roles == {"limit_up_touches", "limit_down_touches"}

        # Confirmed suspended count bar chart (populated vs missing suspend table)
        susp_fig = build_industry_summary_figure(cs, metric="confirmed_suspended_count")
        susp_json = susp_fig.to_plotly_json()
        assert len(susp_json["data"]) == 1
        assert susp_json["data"][0]["type"] == "bar"
        assert susp_json["data"][0]["meta"] == {
            "role": "industry_summary_bar",
            "metric": "confirmed_suspended_count",
        }
        assert susp_json["data"][0]["x"] == ["I00"]
        assert susp_json["data"][0]["y"] == [0]

        susp_path = tmp_path / "canonical" / "suspend" / "year=2026" / "part.parquet"
        susp_bytes = susp_path.read_bytes()
        susp_path.unlink()
        try:
            cs_no_susp = query_industry_cross_section(tmp_path, trade_date=d2, today=days[-1])
            no_susp_json = build_industry_summary_figure(
                cs_no_susp, metric="confirmed_suspended_count"
            ).to_plotly_json()
            assert no_susp_json["data"] == []
            assert any("suspend" in a["text"] for a in no_susp_json["layout"]["annotations"])
        finally:
            susp_path.write_bytes(susp_bytes)

        # Price mode bubble chart (color by board)
        price_drill = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d2,
            y_mode="price",
            x_metric="pe_ttm",
            color_by="board",
            today=days[-1],
        )
        p_fig = build_industry_bubble_figure(price_drill)
        p_json = p_fig.to_plotly_json()
        assert len(p_json["data"]) == 1
        assert p_json["data"][0]["type"] == "scatter"
        assert p_json["data"][0]["meta"]["role"] == "industry_bubble"
        assert p_json["data"][0]["meta"]["y_mode"] == "price"
        assert p_json["data"][0]["x"] == [pytest.approx(6.5)]
        assert p_json["data"][0]["y"] == [pytest.approx(10.9 / 10.5 - 1.0)]
        assert p_json["layout"]["yaxis"]["tickformat"] == ".2%"

        # ROE mode bubble chart (color by ST)
        roe_drill = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d2,
            y_mode="roe",
            x_metric="pb",
            color_by="st",
            today=days[-1],
        )
        r_fig = build_industry_bubble_figure(roe_drill)
        r_json = r_fig.to_plotly_json()
        assert len(r_json["data"]) == 1
        assert r_json["data"][0]["meta"]["y_mode"] == "roe"
        assert r_json["data"][0]["x"] == [pytest.approx(0.75)]
        assert r_json["data"][0]["y"] == [pytest.approx(0.145)]

    def test_health_coverage_benchmark_and_qa_heatmap_figures_plotly_json_contracts(
        self, tmp_path: Path
    ) -> None:
        from qw.viz.figures import (
            build_health_benchmark_figure,
            build_health_coverage_figure,
            build_health_qa_heatmap_figure,
        )

        days = self._populate_industry_and_health_store(tmp_path)
        health = query_health_inspection(tmp_path, today=days[-1])

        # Coverage + dedup suspend chart
        cov_fig = build_health_coverage_figure(health)
        cov_json = cov_fig.to_plotly_json()
        cov_roles = {t["meta"]["role"] for t in cov_json["data"]}
        assert cov_roles == {"daily_coverage", "confirmed_suspended"}

        # Missing suspend -> falls back explicitly to zero_volume_fallback trace
        (tmp_path / "canonical" / "suspend" / "year=2026" / "part.parquet").unlink()
        health_no_susp = query_health_inspection(tmp_path, today=days[-1])
        cov_no_susp_json = build_health_coverage_figure(health_no_susp).to_plotly_json()
        assert {t["meta"]["role"] for t in cov_no_susp_json["data"]} == {
            "daily_coverage",
            "zero_volume_fallback",
        }

        # Independent benchmark chart
        bm_fig = build_health_benchmark_figure(health)
        bm_json = bm_fig.to_plotly_json()
        assert len(bm_json["data"]) == 1
        assert bm_json["data"][0]["meta"]["role"] == "benchmark_coverage"
        assert bm_json["data"][0]["x"] == ["XSHG:000300"]
        assert bm_json["data"][0]["y"] == [2]

        # QA heatmap chart
        qa_fig = build_health_qa_heatmap_figure(health)
        qa_json = qa_fig.to_plotly_json()
        assert len(qa_json["data"]) == 1
        hmap = qa_json["data"][0]
        assert hmap["type"] == "heatmap"
        assert hmap["meta"]["role"] == "qa_heatmap"
        assert len(hmap["y"]) == 6  # 3 market layers + 3 financial_pit layers
        # financial_pit layer2 & layer3 MUST show N/A text
        flat_text = [cell for row in hmap["text"] for cell in row]
        assert "N/A" in flat_text
        assert "PASS" in flat_text
        assert "WARN" in flat_text
        assert "未检" in flat_text

        # Corrupt quality_log -> heatmap figure renders isolated DATA_QUALITY_BLOCKER placeholder
        _write_dataset(
            tmp_path,
            "quality_log",
            [
                {
                    "trade_date": days[0],
                    "layer": "layer1",
                    "scope": "market",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": datetime(2026, 3, 6, 10, 0, 0, tzinfo=UTC),
                    "available_at": datetime(2026, 3, 6, 10, 0, 0, tzinfo=UTC),
                    "availability_basis": "close",
                    "report_uri": "",
                    "data_generation": 1,
                    "policy_fingerprint": policy_fingerprint("market"),
                    "evidence_seq": 0,  # Invalid <= 0!
                }
            ],
        )
        corrupt_health = query_health_inspection(tmp_path, today=days[-1])
        assert corrupt_health.qa_error_code == DATA_QUALITY_BLOCKER
        err_fig = build_health_qa_heatmap_figure(corrupt_health)
        err_json = err_fig.to_plotly_json()
        assert err_json["data"] == []
        ann_texts = [a["text"] for a in err_json["layout"]["annotations"]]
        assert any(DATA_QUALITY_BLOCKER in t for t in ann_texts)

    def test_marimo_4tab_app_runs_cleanly_even_with_corrupt_quality_log(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pytest.importorskip("marimo")
        days = self._populate_industry_and_health_store(tmp_path)
        # Corrupt quality_log with NULL evidence_seq -> Tab 4 QA isolated, ALL 4 tabs still run!
        _write_dataset(
            tmp_path,
            "quality_log",
            [
                {
                    "trade_date": days[0],
                    "layer": "layer1",
                    "scope": "market",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": datetime(2026, 3, 6, 10, 0, 0, tzinfo=UTC),
                    "available_at": datetime(2026, 3, 6, 10, 0, 0, tzinfo=UTC),
                    "availability_basis": "close",
                    "report_uri": "",
                    "data_generation": 1,
                    "policy_fingerprint": policy_fingerprint("market"),
                    "evidence_seq": None,
                }
            ],
        )
        monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path))

        from qw.viz.data_app import app

        outputs, defs = app.run()
        assert defs["overview"].state == "ready"
        assert defs["ind_res"] is not None
        assert defs["ind_res"].total_listed_count == 1
        assert outputs is not None
        assert not (tmp_path / "qw.duckdb").exists()
        assert not (tmp_path / "run_meta.json").exists()
