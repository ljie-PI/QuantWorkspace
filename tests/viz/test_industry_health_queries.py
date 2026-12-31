"""Offline unit and contract tests for Issue #88 (Tabs 3 & 4 read-only viz queries).

Covers:
- Industry Cross-Section (default date & dual-exchange dedup, ``[list_date, delist_date)``
  universe base + suspended retention + empty/missing ``stock_basic`` fallback,
  6-level PIT industry tie-breaking + AKShare NULL-interval approx + ``未分类``,
  positive-finite PE/PB medians, intraday dual limit-up/down touches on raw extremes
  excluding suspended & invalid limits, missing-table non-zero fabrication).
- Industry Drilldown (strict ``raw_close / raw_pre_close - 1`` price mode, verified
  ``+1`` open-session ROE selection where newer period beats older restatement and
  same-day revision wins ties, bubble coordinate omission vs detail retention,
  whitelisted sort ``NULLS LAST`` + ``instrument_id`` tie-break, 50/100 pagination).
- Health Inspection (coverage & deduplicated suspended count + ``trade_cal`` fallback,
  independent ``index_daily`` benchmark coverage, QA heatmap N/A / unchecked / invalid /
  weekend financial dates / whitespace scope normalization, NULL-safe ``query_quality_log``
  polish, FULL 5-case bad ``evidence_seq`` isolation matrix, deterministic top-100
  ``revisions_log`` ordering with identical duplicates, isolated missing-table states).
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.data.quality_evidence import policy_fingerprint
from qw.data.store import CANONICAL_SPECS
from qw.viz.queries import (
    UNCLASSIFIED_INDUSTRY,
    query_financial_pit,
    query_health_inspection,
    query_industry_cross_section,
    query_industry_drilldown,
    query_quality_log,
    query_stock_overview,
)


def _write_dataset(
    root: Path,
    dataset: str,
    rows: list[dict[str, object]],
    *,
    year: int | None = None,
    schema: pa.Schema | None = None,
) -> Path:
    spec = CANONICAL_SPECS[dataset]
    target_schema = schema if schema is not None else spec.schema
    canonical = root / "canonical"
    if spec.partitioned_by_year:
        assert year is not None, f"year required for partitioned dataset {dataset}"
        path = canonical / dataset / f"year={year}" / "part.parquet"
    else:
        path = canonical / f"{dataset}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        columns = {name: [r.get(name) for r in rows] for name in target_schema.names}
        table = pa.table(columns, schema=target_schema)
    else:
        table = pa.table(
            {field.name: pa.array([], type=field.type) for field in target_schema},
            schema=target_schema,
        )
    pq.write_table(table, path)
    return path


def _make_weekdays(start: date, count: int) -> list[date]:
    days: list[date] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


class TestIndustryCrossSection:
    def test_suspend_queries_handle_legacy_and_intraday_partitions(self, tmp_path: Path) -> None:
        legacy_day = date(2025, 12, 31)
        current_day = date(2026, 1, 5)
        dates = [legacy_day, *_make_weekdays(current_day, 6)]
        inst = "XSHG:600001"
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in dates],
        )
        for year in (2025, 2026):
            _write_dataset(
                tmp_path,
                "daily",
                [
                    {
                        "trade_date": d,
                        "instrument_id": inst,
                        "source": "tushare",
                        "open": 10.0,
                        "high": 11.0,
                        "low": 9.0,
                        "close": 10.5,
                        "pre_close": 10.0,
                        "volume_shares": 1000,
                        "turnover_cny": 10500.0,
                    }
                    for d in dates
                    if d.year == year
                ],
                year=year,
            )
        _write_dataset(
            tmp_path,
            "suspend",
            [
                {
                    "trade_date": legacy_day,
                    "instrument_id": inst,
                    "suspend_type": "S",
                    "source": "tushare",
                },
            ],
            year=2025,
            schema=pa.schema(
                [
                    ("trade_date", pa.date32()),
                    ("instrument_id", pa.string()),
                    ("suspend_type", pa.string()),
                    ("source", pa.string()),
                ]
            ),
        )
        legacy = query_stock_overview(tmp_path, inst, end_date=legacy_day, today=legacy_day)
        assert [bar.bar_status for bar in legacy.bars] == ["suspended"]

        timings = [
            "14:00-14:30",
            "09:30-10:00",
            "dirty",
            "09:30-15:00",
            "09:30-11:30,13:00-15:00",
            "09:30-11:00,13:00-15:00",
        ]
        _write_dataset(
            tmp_path,
            "suspend",
            [
                {
                    "trade_date": d,
                    "instrument_id": inst,
                    "suspend_type": "S",
                    "suspend_timing": timing,
                    "source": "tushare",
                }
                for d, timing in zip(dates[1:], timings, strict=True)
            ],
            year=2026,
        )
        health = query_health_inspection(tmp_path, today=dates[-1])
        counts = [point.confirmed_suspended_count for point in health.coverage_points]
        assert counts == [1, 0, 0, 1, 1, 1, 0]

        stock = query_stock_overview(tmp_path, inst, today=dates[-1])
        assert [bar.bar_status for bar in stock.bars] == [
            "suspended",
            "traded",
            "traded",
            "suspended",
            "suspended",
            "suspended",
            "traded",
        ]
        assert stock.bars[1].raw_close == 10.5
        assert not stock.bars[1].is_resumption

        cross = query_industry_cross_section(tmp_path, trade_date=current_day, today=dates[-1])
        assert cross.industries[0].traded_count == 1
        assert cross.industries[0].confirmed_suspended_count == 0
        drill = query_industry_drilldown(
            tmp_path, UNCLASSIFIED_INDUSTRY, trade_date=current_day, today=dates[-1]
        )
        assert drill.rows[0].bar_status == "traded"
        assert not drill.rows[0].is_resumption

    @pytest.mark.parametrize("stock_basic_empty", [False, True], ids=["absent", "empty"])
    def test_observed_fallback_keeps_intraday_halt_without_daily_bar(
        self, tmp_path: Path, stock_basic_empty: bool
    ) -> None:
        day = date(2026, 1, 5)
        traded, intraday, full_day, resumed = (
            "XSHG:600001",
            "XSHG:600002",
            "XSHG:600003",
            "XSHG:600004",
        )
        _write_dataset(
            tmp_path, "trade_cal", [{"exchange": "XSHG", "trade_date": day, "is_open": True}]
        )
        if stock_basic_empty:
            _write_dataset(tmp_path, "stock_basic", [])
        _write_dataset(
            tmp_path,
            "daily",
            [{"trade_date": day, "instrument_id": traded, "volume_shares": 1000}],
            year=day.year,
        )
        _write_dataset(
            tmp_path,
            "suspend",
            [
                {
                    "trade_date": day,
                    "instrument_id": inst,
                    "suspend_type": stype,
                    "suspend_timing": timing,
                    "source": "tushare",
                }
                for inst, stype, timing in (
                    (intraday, "S", "14:00-14:30"),
                    (full_day, "S", None),
                    (resumed, "R", None),
                )
            ],
            year=day.year,
        )

        cross = query_industry_cross_section(tmp_path, trade_date=day, today=day)
        assert cross.universe_source == "observed_fallback"
        assert not cross.universe_complete
        assert cross.total_listed_count == 3
        (industry,) = cross.industries
        assert industry.stock_count == 3
        assert industry.traded_count == 1
        assert industry.confirmed_suspended_count == 1
        assert industry.zero_volume_count == 0

        drill = query_industry_drilldown(
            tmp_path, UNCLASSIFIED_INDUSTRY, trade_date=day, today=day
        )
        rows = {row.instrument_id: row for row in drill.rows}
        assert {inst: row.bar_status for inst, row in rows.items()} == {
            traded: "traded",
            intraday: "missing_bar",
            full_day: "suspended",
        }
        assert not rows[intraday].is_explicit_suspend
        assert not rows[intraday].is_resumption

    def test_default_date_dual_exchange_dedup_and_missing_calendar_fallback(
        self, tmp_path: Path
    ) -> None:
        d0, d1, d2 = _make_weekdays(date(2026, 3, 2), 3)
        # Dual-exchange trade_cal:
        # - d0: both XSHG and XSHE open (has daily)
        # - d1: XSHG open, XSHE closed -> BOOL_OR(is_open) is True (has daily)
        # - d2: both open, NO daily bars -> default date MUST pick d1, not d2!
        _write_dataset(
            tmp_path,
            "trade_cal",
            [
                {"exchange": "XSHG", "trade_date": d0, "is_open": True},
                {"exchange": "XSHE", "trade_date": d0, "is_open": True},
                {"exchange": "XSHG", "trade_date": d1, "is_open": True},
                {"exchange": "XSHE", "trade_date": d1, "is_open": False},
                {"exchange": "XSHG", "trade_date": d2, "is_open": True},
                {"exchange": "XSHE", "trade_date": d2, "is_open": True},
            ],
        )
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": "XSHG:600000",
                    "symbol": "600000",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2000, 1, 1),
                    "delist_date": None,
                }
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d0,
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.9,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10200.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600000",
                    "open": 10.2,
                    "high": 10.6,
                    "low": 10.1,
                    "close": 10.5,
                    "pre_close": 10.2,
                    "volume_shares": 2000,
                    "turnover_cny": 21000.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )

        res = query_industry_cross_section(tmp_path, today=d2)
        assert res.trade_date == d1
        assert res.calendar_complete is True
        # Dual-exchange trade_cal MUST NOT multiply stock_count!
        assert res.total_listed_count == 1
        assert len(res.industries) == 1
        assert res.industries[0].stock_count == 1
        assert res.industries[0].traded_count == 1

        # Remove trade_cal -> falls back to latest daily date, marks calendar_complete=False
        (tmp_path / "canonical" / "trade_cal.parquet").unlink()
        res_no_cal = query_industry_cross_section(tmp_path, today=d2)
        assert res_no_cal.trade_date == d1
        assert res_no_cal.calendar_complete is False
        assert any("trade_cal" in w for w in res_no_cal.warnings)
        assert not (tmp_path / "qw.duckdb").exists()
        assert not (tmp_path / "run_meta.json").exists()

    def test_universe_boundaries_suspended_retention_resumption_and_empty_stock_basic(
        self, tmp_path: Path
    ) -> None:
        d0, d1, d2 = _make_weekdays(date(2026, 3, 2), 3)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in (d0, d1, d2)],
        )
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                # A: listed ON d1 (included: [list_date, delist_date))
                {
                    "instrument_id": "XSHG:600001",
                    "symbol": "600001",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": d1,
                    "delist_date": None,
                },
                # B: listed AFTER d1 (excluded)
                {
                    "instrument_id": "XSHG:600002",
                    "symbol": "600002",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": d2,
                    "delist_date": None,
                },
                # C: delisted ON d1 (excluded: half-open delist_date!)
                {
                    "instrument_id": "XSHG:600003",
                    "symbol": "600003",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "D",
                    "list_date": date(2010, 1, 1),
                    "delist_date": d1,
                },
                # D: suspended with NO daily bar on d1 (MUST remain in listed universe!)
                {
                    "instrument_id": "XSHG:600004",
                    "symbol": "600004",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2010, 1, 1),
                    "delist_date": d2,
                },
                # E: resumption ('R') with positive volume on d1 -> restored trading!
                {
                    "instrument_id": "XSHG:600005",
                    "symbol": "600005",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2010, 1, 1),
                    "delist_date": None,
                },
                # F: resumption ('R') with zero volume on d1 -> still zero_volume/suspended
                {
                    "instrument_id": "XSHG:600006",
                    "symbol": "600006",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2010, 1, 1),
                    "delist_date": None,
                },
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600001",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 5000,
                    "turnover_cny": 51000.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600005",
                    "open": 20.0,
                    "high": 20.5,
                    "low": 19.8,
                    "close": 20.2,
                    "pre_close": 20.0,
                    "volume_shares": 8000,
                    "turnover_cny": 161600.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600006",
                    "open": 15.0,
                    "high": 15.0,
                    "low": 15.0,
                    "close": 15.0,
                    "pre_close": 15.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "suspend",
            [
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600004",
                    "suspend_type": "S",
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600005",
                    "suspend_type": "R",
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600006",
                    "suspend_type": "R",
                    "source": "tushare",
                },
            ],
            year=2026,
        )

        res = query_industry_cross_section(tmp_path, trade_date=d1, today=d2)
        assert res.universe_complete is True
        # Included: 600001 (traded), 600004 (suspended), 600005 (resumed traded), 600006 (zero vol)
        assert res.total_listed_count == 4
        row = res.industries[0]
        assert row.industry_l1 == UNCLASSIFIED_INDUSTRY
        assert row.stock_count == 4
        assert row.traded_count == 2  # 600001 + 600005
        assert row.confirmed_suspended_count == 2  # 600004 (S) + 600006 (zero_vol)
        assert row.zero_volume_count == 1  # 600006

        # Verify drilldown bar_status for each instrument
        drill = query_industry_drilldown(
            tmp_path,
            UNCLASSIFIED_INDUSTRY,
            trade_date=d1,
            sort_by="instrument_id",
            descending=False,
            today=d2,
        )
        by_id = {r.instrument_id: r for r in drill.rows}
        assert set(by_id.keys()) == {
            "XSHG:600001",
            "XSHG:600004",
            "XSHG:600005",
            "XSHG:600006",
        }
        assert by_id["XSHG:600001"].bar_status == "traded"
        assert by_id["XSHG:600004"].bar_status == "suspended"
        assert by_id["XSHG:600005"].bar_status == "traded"
        assert by_id["XSHG:600006"].bar_status == "zero_volume"

        # Empty stock_basic -> incomplete observed fallback (never fakes zero!)
        _write_dataset(tmp_path, "stock_basic", [])
        res_empty = query_industry_cross_section(tmp_path, trade_date=d1, today=d2)
        assert res_empty.universe_complete is False
        assert res_empty.total_listed_count == 4  # 3 daily UNION 1 explicit suspend
        assert any("stock_basic" in w for w in res_empty.warnings)

    def test_industry_pit_tie_breaking_approx_labeling_and_unclassified(
        self, tmp_path: Path
    ) -> None:
        d = date(2026, 3, 10)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True}],
        )
        insts = [f"XSHG:60000{k}" for k in range(1, 7)]
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": inst,
                    "symbol": inst.split(":")[1],
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2015, 1, 1),
                    "delist_date": None,
                }
                for inst in insts
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d,
                    "instrument_id": inst,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.5,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10000.0,
                    "source": "tushare",
                }
                for inst in insts
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "industry_map",
            [
                # 600001: pit_exact (older) vs approx (newer) -> pit_exact wins!
                {
                    "instrument_id": "XSHG:600001",
                    "industry_l1": "I_EXACT",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600001",
                    "industry_l1": "I_APPROX_NEWER",
                    "effective_from": date(2025, 1, 1),
                    "effective_to": None,
                    "pit_quality": "current_snapshot_approx",
                    "source": "akshare",
                },
                # 600002: non-NULL effective_from beats NULL effective_from (same approx quality)
                {
                    "instrument_id": "XSHG:600002",
                    "industry_l1": "I_NONNULL_FROM",
                    "effective_from": date(2021, 1, 1),
                    "effective_to": None,
                    "pit_quality": "current_snapshot_approx",
                    "source": "akshare",
                },
                {
                    "instrument_id": "XSHG:600002",
                    "industry_l1": "I_NULL_FROM",
                    "effective_from": None,
                    "effective_to": None,
                    "pit_quality": "current_snapshot_approx",
                    "source": "akshare",
                },
                # 600003: two pit_exact -> latest effective_from wins
                {
                    "instrument_id": "XSHG:600003",
                    "industry_l1": "I_OLDER",
                    "effective_from": date(2019, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600003",
                    "industry_l1": "I_LATEST",
                    "effective_from": date(2024, 6, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
                # 600004: identical pit_exact & effective_from -> stable tie-break (I_A < I_B)
                {
                    "instrument_id": "XSHG:600004",
                    "industry_l1": "I_B",
                    "effective_from": date(2023, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600004",
                    "industry_l1": "I_A",
                    "effective_from": date(2023, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
                # 600005: AKShare NULL/NULL current_snapshot_approx -> visibly labeled approximate
                {
                    "instrument_id": "XSHG:600005",
                    "industry_l1": "I_AK_APPROX",
                    "effective_from": None,
                    "effective_to": None,
                    "pit_quality": "current_snapshot_approx",
                    "source": "akshare",
                },
                # 600006: expired (effective_to == d) + blank industry_l1 -> 未分类
                {
                    "instrument_id": "XSHG:600006",
                    "industry_l1": "I_EXPIRED",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": d,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600006",
                    "industry_l1": "   ",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                },
            ],
        )

        res = query_industry_cross_section(tmp_path, trade_date=d, today=d)
        # Each of the 6 instruments maps to AT MOST ONE industry!
        assert sum(r.stock_count for r in res.industries) == 6
        assert res.total_listed_count == 6
        names = [r.industry_l1 for r in res.industries]
        # Binary ascending order with 未分类 strictly LAST
        assert names == [
            "I_A",
            "I_AK_APPROX",
            "I_EXACT",
            "I_LATEST",
            "I_NONNULL_FROM",
            UNCLASSIFIED_INDUSTRY,
        ]
        by_ind = {r.industry_l1: r for r in res.industries}
        assert by_ind["I_EXACT"].pit_exact_count == 1
        assert by_ind["I_AK_APPROX"].approx_count == 1
        assert "近似" in by_ind["I_AK_APPROX"].pit_quality_label
        assert by_ind[UNCLASSIFIED_INDUSTRY].stock_count == 1
        assert res.unclassified_count == 1
        assert res.approx_count == 2  # 600002 + 600005
        assert res.pit_exact_count == 3  # 600001 + 600003 + 600004
        assert any("近似" in w for w in res.warnings)

    def test_intraday_dual_limit_touches_positive_medians_and_missing_tables_not_zero(
        self, tmp_path: Path
    ) -> None:
        d = date(2026, 3, 12)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True}],
        )
        insts = [f"XSHG:60001{k}" for k in range(1, 6)]
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": inst,
                    "symbol": inst.split(":")[1],
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2015, 1, 1),
                    "delist_date": None,
                }
                for inst in insts
            ],
        )
        _write_dataset(
            tmp_path,
            "industry_map",
            [
                {
                    "instrument_id": inst,
                    "industry_l1": "I00",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                }
                for inst in insts
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                # 600011: touches BOTH up_limit (11.0) AND down_limit (9.0) intraday, close=10.0!
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600011",
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 10_000,
                    "turnover_cny": 100_000.0,
                    "source": "tushare",
                },
                # 600012: suspended (explicit S) even with bar touching up_limit -> NOT counted!
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600012",
                    "open": 11.0,
                    "high": 11.0,
                    "low": 11.0,
                    "close": 11.0,
                    "pre_close": 10.0,
                    "volume_shares": 5_000,
                    "turnover_cny": 55_000.0,
                    "source": "tushare",
                },
                # 600013: non-positive / NaN limits -> NOT touches!
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600013",
                    "open": 10.0,
                    "high": 12.0,
                    "low": 8.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 5_000,
                    "turnover_cny": 50_000.0,
                    "source": "tushare",
                },
                # 600014: high < up_limit (even if close >= up_limit) -> NEVER compares close!
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600014",
                    "open": 10.0,
                    "high": 10.99,
                    "low": 9.5,
                    "close": 11.0,
                    "pre_close": 10.0,
                    "volume_shares": 5_000,
                    "turnover_cny": 55_000.0,
                    "source": "tushare",
                },
                # 600015: zero-volume bar touching down_limit -> excluded as non-traded!
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600015",
                    "open": 9.0,
                    "high": 9.0,
                    "low": 9.0,
                    "close": 9.0,
                    "pre_close": 10.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "stk_limit",
            [
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600011",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600012",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600013",
                    "up_limit": -1.0,
                    "down_limit": float("nan"),
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600014",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600015",
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "suspend",
            [
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600012",
                    "suspend_type": "S",
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "daily_basic",
            [
                # Positive finite PE/PB: 10.0, 20.0, 40.0 -> median = 20.0
                # Negative, 0, NaN, inf MUST be excluded from median!
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600011",
                    "pe_ttm": 10.0,
                    "pb": 1.0,
                    "circ_mv_cny": 100e8,
                    "total_mv_cny": 120e8,
                    "turnover_rate": 0.01,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600012",
                    "pe_ttm": 20.0,
                    "pb": 2.0,
                    "circ_mv_cny": 200e8,
                    "total_mv_cny": 220e8,
                    "turnover_rate": 0.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600013",
                    "pe_ttm": 40.0,
                    "pb": 4.0,
                    "circ_mv_cny": 300e8,
                    "total_mv_cny": 320e8,
                    "turnover_rate": 0.02,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600014",
                    "pe_ttm": -5.0,
                    "pb": 0.0,
                    "circ_mv_cny": float("nan"),
                    "total_mv_cny": 100e8,
                    "turnover_rate": 0.015,
                    "source": "tushare",
                },
                {
                    "trade_date": d,
                    "instrument_id": "XSHG:600015",
                    "pe_ttm": float("inf"),
                    "pb": float("nan"),
                    "circ_mv_cny": 0.0,
                    "total_mv_cny": 100e8,
                    "turnover_rate": 0.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )

        res = query_industry_cross_section(tmp_path, trade_date=d, today=d)
        row = res.industries[0]
        assert row.limit_up_touches == 1
        assert row.limit_down_touches == 1
        assert row.median_pe_ttm == pytest.approx(20.0)
        assert row.median_pb == pytest.approx(2.0)
        assert row.total_circ_mv_cny == pytest.approx(600e8)
        assert row.confirmed_suspended_count == 2  # 600012 (S) + 600015 (zero vol)

        # Remove daily_basic, stk_limit, suspend -> MUST be None, NEVER fabricate 0!
        (tmp_path / "canonical" / "daily_basic" / "year=2026" / "part.parquet").unlink()
        (tmp_path / "canonical" / "stk_limit" / "year=2026" / "part.parquet").unlink()
        (tmp_path / "canonical" / "suspend" / "year=2026" / "part.parquet").unlink()

        res_missing = query_industry_cross_section(tmp_path, trade_date=d, today=d)
        m_row = res_missing.industries[0]
        assert res_missing.has_daily_basic is False
        assert res_missing.has_stk_limit is False
        assert res_missing.has_suspend is False
        assert m_row.total_circ_mv_cny is None
        assert m_row.median_pe_ttm is None
        assert m_row.median_pb is None
        assert m_row.limit_up_touches is None
        assert m_row.limit_down_touches is None
        assert m_row.confirmed_suspended_count is None
        assert m_row.zero_volume_count == 1  # observed from daily!


class TestIndustryDrilldown:
    def test_price_mode_roe_pit_truth_table_and_bubble_omission_retention(
        self, tmp_path: Path
    ) -> None:
        # 6 open sessions: d0..d5; cross_section_date = d4
        d0, d1, d2, d3, d4, d5 = _make_weekdays(date(2026, 3, 2), 6)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [
                {"exchange": "XSHG", "trade_date": d, "is_open": True}
                for d in (d0, d1, d2, d3, d4, d5)
            ],
        )
        insts = [f"XSHG:60010{k}" for k in range(1, 7)]
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": inst,
                    "symbol": inst.split(":")[1],
                    "exchange": "XSHG",
                    "board": "star" if idx % 2 == 0 else "main",
                    "list_status": "L",
                    "list_date": date(2020, 1, 1),
                    "delist_date": None,
                }
                for idx, inst in enumerate(insts)
            ],
        )
        _write_dataset(
            tmp_path,
            "industry_map",
            [
                {
                    "instrument_id": inst,
                    "industry_l1": "I00",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                }
                for inst in insts
            ],
        )
        _write_dataset(
            tmp_path,
            "namechange",
            [
                {
                    "instrument_id": "XSHG:600101",
                    "name": "*ST测试",
                    "start_date": d0,
                    "end_date": d5,
                    "is_st": True,
                }
            ],
        )
        # Put an adj_factor jump to prove price_change_ratio ignores adj_factor (NOT Qlib $change)
        _write_dataset(
            tmp_path,
            "adj_factor",
            [
                {
                    "trade_date": d3,
                    "instrument_id": "XSHG:600101",
                    "adj_factor": 1.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d4,
                    "instrument_id": "XSHG:600101",
                    "adj_factor": 5.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                # 600101: raw close/pre_close - 1 = 11/10 - 1 = +0.10
                {
                    "trade_date": d4,
                    "instrument_id": "XSHG:600101",
                    "open": 10.2,
                    "high": 11.2,
                    "low": 10.0,
                    "close": 11.0,
                    "pre_close": 10.0,
                    "volume_shares": 10_000,
                    "turnover_cny": 110_000.0,
                    "source": "tushare",
                },
                # 600102: pre_close <= 0 -> price_change_ratio MUST be None!
                {
                    "trade_date": d4,
                    "instrument_id": "XSHG:600102",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.5,
                    "close": 10.0,
                    "pre_close": 0.0,
                    "volume_shares": 10_000,
                    "turnover_cny": 100_000.0,
                    "source": "tushare",
                },
                # 600103..600106: valid raw prices
                *[
                    {
                        "trade_date": d4,
                        "instrument_id": f"XSHG:60010{k}",
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.5,
                        "close": 10.5,
                        "pre_close": 10.0,
                        "volume_shares": 10_000,
                        "turnover_cny": 105_000.0,
                        "source": "tushare",
                    }
                    for k in (3, 4, 5, 6)
                ],
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "daily_basic",
            [
                # 600101..600105 valid PE + circ_mv; 600106 missing PE (NULL) -> omitted from bubble
                # but MUST stay in rows and total_rows!
                *[
                    {
                        "trade_date": d4,
                        "instrument_id": f"XSHG:60010{k}",
                        "pe_ttm": 10.0 * k if k != 6 else None,
                        "pb": 1.0 * k,
                        "circ_mv_cny": (7 - k) * 1e9,
                        "total_mv_cny": (7 - k) * 1.2e9,
                        "turnover_rate": 0.01,
                        "source": "tushare",
                    }
                    for k in range(1, 7)
                ]
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                # 600101: Q4 first report (ann d0 -> eff d1) vs later Q3 restatement (ann d2 -> d3)
                # MUST select Q4 (202504 = 0.14), NEVER let older period overwrite newer period!
                {
                    "instrument_id": "XSHG:600101",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d0,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.14,
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600101",
                    "report_period_end": date(2025, 9, 30),
                    "report_period": 202503,
                    "ann_date": d2,
                    "update_flag": 1,
                    "report_type": "4",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.99,
                    "source": "tushare",
                },
                # 600102: Same-day tie (Q4 update_flag=0 vs update_flag=1, both ann d1 -> eff d2)
                # MUST keep revision priority (update_flag=1 -> 0.185)!
                {
                    "instrument_id": "XSHG:600102",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d1,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.15,
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600102",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d1,
                    "update_flag": 1,
                    "report_type": "4",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.185,
                    "source": "tushare",
                },
                # 600103: Q4 announced ON cross_date d4 (eff d5 > d4 -> NOT visible yet!)
                # falls back to visible Q3 (ann d0 -> eff d1 <= d4 -> 0.11)
                {
                    "instrument_id": "XSHG:600103",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d4,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.30,
                    "source": "tushare",
                },
                {
                    "instrument_id": "XSHG:600103",
                    "report_period_end": date(2025, 9, 30),
                    "report_period": 202503,
                    "ann_date": d0,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.11,
                    "source": "tushare",
                },
                # 600104: ONLY pre-calendar legacy disclosure (ann < d0) -> unverified -> EXCLUDED!
                {
                    "instrument_id": "XSHG:600104",
                    "report_period_end": date(2025, 9, 30),
                    "report_period": 202503,
                    "ann_date": date(2025, 10, 25),
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.12,
                    "source": "tushare",
                },
                # 600105: NaN roe_wa -> non-finite -> EXCLUDED!
                {
                    "instrument_id": "XSHG:600105",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d0,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": float("nan"),
                    "source": "tushare",
                },
            ],
            year=2025,
        )

        # Price mode check
        price_res = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d4,
            y_mode="price",
            x_metric="pe_ttm",
            color_by="st",
            sort_by="price_change_ratio",
            descending=True,
            page=1,
            page_size=50,
            today=d4,
        )
        assert price_res.total_rows == 6
        assert len(price_res.rows) == 6
        p_by_id = {r.instrument_id: r for r in price_res.rows}
        # Strict raw close/pre_close - 1 (NOT adjusted!)
        assert p_by_id["XSHG:600101"].price_change_ratio == pytest.approx(0.10)
        assert p_by_id["XSHG:600101"].is_st is True
        assert p_by_id["XSHG:600102"].price_change_ratio is None
        # NULLS LAST: 600102 (NULL price_change_ratio) MUST be last even on descending=True
        assert price_res.rows[-1].instrument_id == "XSHG:600102"
        # Bubbles omit 600102 (NULL Y) and 600106 (NULL X), keeping 4 valid bubbles
        assert len(price_res.bubbles) == 4
        assert price_res.omitted_bubble_count == 2
        assert "XSHG:600106" in p_by_id  # Retained in detail table!

        # ROE mode check
        roe_res = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d4,
            y_mode="roe",
            x_metric="pe_ttm",
            color_by="board",
            sort_by="latest_roe",
            descending=False,
            page=1,
            page_size=50,
            today=d4,
        )
        r_by_id = {r.instrument_id: r for r in roe_res.rows}
        assert r_by_id["XSHG:600101"].latest_roe == pytest.approx(0.14)
        assert r_by_id["XSHG:600101"].roe_report_period == 202504
        assert r_by_id["XSHG:600101"].roe_effective_date == d1
        assert r_by_id["XSHG:600102"].latest_roe == pytest.approx(0.185)
        assert r_by_id["XSHG:600102"].roe_effective_date == d2
        assert r_by_id["XSHG:600103"].latest_roe == pytest.approx(0.11)
        assert r_by_id["XSHG:600103"].roe_report_period == 202503
        assert r_by_id["XSHG:600104"].latest_roe is None  # pre-calendar unverified excluded
        assert r_by_id["XSHG:600105"].latest_roe is None  # NaN excluded
        assert r_by_id["XSHG:600106"].latest_roe is None
        # NULLS LAST even on ascending=True, with instrument_id ASC tie-break for NULL rows!
        assert [r.instrument_id for r in roe_res.rows] == [
            "XSHG:600103",
            "XSHG:600101",
            "XSHG:600102",
            "XSHG:600104",
            "XSHG:600105",
            "XSHG:600106",
        ]
        assert len(roe_res.bubbles) == 3  # 600101, 600102, 600103
        assert roe_res.omitted_bubble_count == 3

        # Price mode + sort_by='latest_roe' MUST materialize cs_roe and sort NULLS LAST, id ASC
        price_sort_roe = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d4,
            y_mode="price",
            x_metric="pe_ttm",
            color_by="board",
            sort_by="latest_roe",
            descending=True,
            page=1,
            page_size=50,
            today=d4,
        )
        assert price_sort_roe.y_mode == "price"
        assert [r.instrument_id for r in price_sort_roe.rows] == [
            "XSHG:600102",  # 0.185
            "XSHG:600101",  # 0.14
            "XSHG:600103",  # 0.11
            "XSHG:600104",  # NULL -> NULLS LAST, instrument_id ASC
            "XSHG:600105",
            "XSHG:600106",
        ]
        assert price_sort_roe.rows[0].latest_roe == pytest.approx(0.185)
        assert price_sort_roe.rows[1].latest_roe == pytest.approx(0.14)
        assert price_sort_roe.rows[2].latest_roe == pytest.approx(0.11)
        assert all(r.latest_roe is None for r in price_sort_roe.rows[3:])

        # Missing trade_cal -> cannot verify +1 open session ROE
        (tmp_path / "canonical" / "trade_cal.parquet").unlink()
        roe_no_cal = query_industry_drilldown(
            tmp_path, "I00", trade_date=d4, y_mode="roe", today=d4
        )
        assert all(r.latest_roe is None for r in roe_no_cal.rows)
        assert roe_no_cal.bubbles == ()
        assert any("trade_cal" in w for w in roe_no_cal.warnings)

    def test_pagination_50_100_whitelist_and_bad_update_flag_rejected(
        self, tmp_path: Path
    ) -> None:
        d0, d1 = _make_weekdays(date(2026, 3, 2), 2)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in (d0, d1)],
        )
        n = 120
        insts = [f"XSHG:{600000 + i:06d}" for i in range(n)]
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": inst,
                    "symbol": inst.split(":")[1],
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2020, 1, 1),
                    "delist_date": None,
                }
                for inst in insts
            ],
        )
        _write_dataset(
            tmp_path,
            "industry_map",
            [
                {
                    "instrument_id": inst,
                    "industry_l1": "I00",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                }
                for inst in insts
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d1,
                    "instrument_id": inst,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.5,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10200.0,
                    "source": "tushare",
                }
                for inst in insts
            ],
            year=2026,
        )
        # Tied circ_mv_cny for first 10 instruments to verify instrument_id ASC tie-break
        _write_dataset(
            tmp_path,
            "daily_basic",
            [
                {
                    "trade_date": d1,
                    "instrument_id": inst,
                    "pe_ttm": 15.0,
                    "pb": 2.0,
                    "circ_mv_cny": 50e9 if idx < 10 else float(n - idx) * 1e8,
                    "total_mv_cny": 60e9,
                    "turnover_rate": 0.01,
                    "source": "tushare",
                }
                for idx, inst in enumerate(insts)
            ],
            year=2026,
        )

        # Page size 50: 50 + 50 + 20 = 120
        p1_50 = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d1,
            sort_by="circ_mv_cny",
            descending=True,
            page=1,
            page_size=50,
            today=d1,
        )
        p3_50 = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d1,
            sort_by="circ_mv_cny",
            descending=True,
            page=3,
            page_size=50,
            today=d1,
        )
        assert p1_50.total_rows == 120
        assert len(p1_50.rows) == 50
        assert len(p3_50.rows) == 20
        assert [r.instrument_id for r in p1_50.rows[:10]] == insts[:10]

        # Page size 100: 100 + 20 = 120
        p1_100 = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d1,
            sort_by="circ_mv_cny",
            descending=True,
            page=1,
            page_size=100,
            today=d1,
        )
        p2_100 = query_industry_drilldown(
            tmp_path,
            "I00",
            trade_date=d1,
            sort_by="circ_mv_cny",
            descending=True,
            page=2,
            page_size=100,
            today=d1,
        )
        assert p1_100.total_rows == 120
        assert len(p1_100.rows) == 100
        assert len(p2_100.rows) == 20

        # Invalid sort_by / page / page_size -> CFG_INVALID
        with pytest.raises(QuantError) as e1:
            query_industry_drilldown(tmp_path, "I00", trade_date=d1, sort_by="1; DROP TABLE daily")
        assert e1.value.code == CFG_INVALID
        with pytest.raises(QuantError) as e2:
            query_industry_drilldown(tmp_path, "I00", trade_date=d1, page=0)
        assert e2.value.code == CFG_INVALID
        with pytest.raises(QuantError) as e3:
            query_industry_drilldown(tmp_path, "I00", trade_date=d1, page_size=101)
        assert e3.value.code == CFG_INVALID

        # Bad update_flag in ROE mode -> DATA_QUALITY_BLOCKER
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                {
                    "instrument_id": insts[0],
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d0,
                    "update_flag": 2,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.15,
                    "source": "tushare",
                }
            ],
            year=2025,
        )
        with pytest.raises(QuantError) as e4:
            query_industry_drilldown(tmp_path, "I00", trade_date=d1, y_mode="roe", today=d1)
        assert e4.value.code == DATA_QUALITY_BLOCKER

    def test_roe_future_corrupt_partition_ignored_and_uint64_overflow_raises_blocker(
        self, tmp_path: Path
    ) -> None:
        d0, d1, d2 = _make_weekdays(date(2026, 3, 2), 3)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in (d0, d1, d2)],
        )
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": "XSHG:600001",
                    "symbol": "600001",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2020, 1, 1),
                    "delist_date": None,
                }
            ],
        )
        _write_dataset(
            tmp_path,
            "industry_map",
            [
                {
                    "instrument_id": "XSHG:600001",
                    "industry_l1": "I00",
                    "effective_from": date(2020, 1, 1),
                    "effective_to": None,
                    "pit_quality": "pit_exact",
                    "source": "tushare",
                }
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600001",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.9,
                    "close": 10.1,
                    "pre_close": 10.0,
                    "volume_shares": 10_000,
                    "turnover_cny": 101_000.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        # Valid historical partition (ann_date=d0 -> effective d1 <= cross_date=d1)
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                {
                    "instrument_id": "XSHG:600001",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d0,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.14,
                    "source": "tushare",
                }
            ],
            year=2025,
        )

        # (i) Non-participating future partition (ann_date=d2 > cross_date=d1) with float64
        # update_flag MUST NOT block historical cross_date=d1 ROE drilldown!
        future_dir = tmp_path / "canonical" / "financial_pit" / "year=2026"
        future_dir.mkdir(parents=True, exist_ok=True)
        future_schema = pa.schema(
            [
                ("instrument_id", pa.string()),
                ("report_period_end", pa.date32()),
                ("report_period", pa.int32()),
                ("ann_date", pa.date32()),
                ("update_flag", pa.float64()),  # Corrupt non-integer physical type!
                ("report_type", pa.string()),
                ("statement", pa.string()),
                ("field", pa.string()),
                ("metric_kind", pa.string()),
                ("value", pa.float64()),
                ("source", pa.string()),
            ]
        )
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "report_period_end": date(2026, 3, 31),
                        "report_period": 202601,
                        "ann_date": d2,
                        "update_flag": 1.0,
                        "report_type": "1",
                        "statement": "fina_indicator",
                        "field": "roe_wa",
                        "metric_kind": "ratio",
                        "value": 0.25,
                        "source": "tushare",
                    }
                ],
                schema=future_schema,
            ),
            future_dir / "part.parquet",
        )

        hist_res = query_industry_drilldown(
            tmp_path, "I00", trade_date=d1, y_mode="roe", today=d2
        )
        assert len(hist_res.rows) == 1
        assert hist_res.rows[0].latest_roe == pytest.approx(0.14)
        assert hist_res.rows[0].roe_report_period == 202504

        # (ii) Participating file with uint64 update_flag = 2**63 + 1 MUST raise
        # QuantError(DATA_QUALITY_BLOCKER), NEVER raw duckdb.ConversionException!
        (future_dir / "part.parquet").unlink()
        u64_schema = pa.schema(
            [
                ("instrument_id", pa.string()),
                ("report_period_end", pa.date32()),
                ("report_period", pa.int32()),
                ("ann_date", pa.date32()),
                ("update_flag", pa.uint64()),
                ("report_type", pa.string()),
                ("statement", pa.string()),
                ("field", pa.string()),
                ("metric_kind", pa.string()),
                ("value", pa.float64()),
                ("source", pa.string()),
            ]
        )
        u64_val = (1 << 63) + 1
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "instrument_id": "XSHG:600001",
                        "report_period_end": date(2025, 12, 31),
                        "report_period": 202504,
                        "ann_date": d0,
                        "update_flag": u64_val,
                        "report_type": "1",
                        "statement": "fina_indicator",
                        "field": "roe_wa",
                        "metric_kind": "ratio",
                        "value": 0.14,
                        "source": "tushare",
                    }
                ],
                schema=u64_schema,
            ),
            tmp_path / "canonical" / "financial_pit" / "year=2025" / "part.parquet",
        )
        with pytest.raises(QuantError) as exc_u64:
            query_industry_drilldown(
                tmp_path, "I00", trade_date=d1, y_mode="roe", today=d2
            )
        assert exc_u64.value.code == DATA_QUALITY_BLOCKER
        assert str(u64_val) in exc_u64.value.message


class TestHealthInspection:
    def test_coverage_dedup_suspend_independent_benchmark_and_missing_tables(
        self, tmp_path: Path
    ) -> None:
        d0, d1 = _make_weekdays(date(2026, 3, 2), 2)
        _write_dataset(
            tmp_path,
            "trade_cal",
            [
                {"exchange": "XSHG", "trade_date": d0, "is_open": True},
                {"exchange": "XSHE", "trade_date": d0, "is_open": True},
                {"exchange": "XSHG", "trade_date": d1, "is_open": True},
                {"exchange": "XSHE", "trade_date": d1, "is_open": False},
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                # d0: 600001 traded, 600002 zero_vol AND explicit S (dedup -> 1 suspended!)
                {
                    "trade_date": d0,
                    "instrument_id": "XSHG:600001",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 1000,
                    "turnover_cny": 10000.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d0,
                    "instrument_id": "XSHG:600002",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 0,
                    "turnover_cny": 0.0,
                    "source": "tushare",
                },
                # d1: 600001 traded, 600003 resumption 'R' with positive vol -> NOT suspended!
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600001",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "pre_close": 10.0,
                    "volume_shares": 2000,
                    "turnover_cny": 20000.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600003",
                    "open": 12.0,
                    "high": 12.0,
                    "low": 12.0,
                    "close": 12.0,
                    "pre_close": 12.0,
                    "volume_shares": 3000,
                    "turnover_cny": 36000.0,
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "suspend",
            [
                # d0: 600002 (S + zero_vol -> dedup!) + 600003 (S, no daily bar) -> total 2
                {
                    "trade_date": d0,
                    "instrument_id": "XSHG:600002",
                    "suspend_type": "S",
                    "source": "tushare",
                },
                {
                    "trade_date": d0,
                    "instrument_id": "XSHG:600003",
                    "suspend_type": "S",
                    "source": "tushare",
                },
                # d1: 600003 resumed ('R') -> 0 suspended
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600003",
                    "suspend_type": "R",
                    "source": "tushare",
                },
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "index_daily",
            [
                {
                    "trade_date": d0,
                    "index_id": "XSHG:000300",
                    "open": 4000.0,
                    "high": 4010.0,
                    "low": 3990.0,
                    "close": 4005.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "index_id": "XSHG:000300",
                    "open": 4005.0,
                    "high": 4020.0,
                    "low": 4000.0,
                    "close": 4015.0,
                    "source": "tushare",
                },
                {
                    "trade_date": d1,
                    "index_id": "XSHG:000905",
                    "open": 6000.0,
                    "high": 6010.0,
                    "low": 5990.0,
                    "close": 6005.0,
                    "source": "tushare",
                },
            ],
        )

        res = query_health_inspection(tmp_path, today=d1)
        assert res.calendar_complete is True
        assert len(res.coverage_points) == 2
        cov0, cov1 = res.coverage_points
        assert cov0.trade_date == d0
        assert cov0.daily_coverage_count == 2
        assert cov0.confirmed_suspended_count == 2  # dedup(600002 S+zv, 600003 S)
        assert cov0.zero_volume_count == 1
        assert cov1.trade_date == d1
        assert cov1.daily_coverage_count == 2
        assert cov1.confirmed_suspended_count == 0
        # Independent benchmarks
        assert len(res.benchmarks) == 2
        bm_by_id = {b.index_id: b for b in res.benchmarks}
        assert bm_by_id["XSHG:000300"].covered_sessions == 2
        assert bm_by_id["XSHG:000905"].covered_sessions == 1
        # Missing quality_log & revisions_log isolated cleanly
        assert res.has_quality_log is False
        assert res.has_revisions_log is False
        assert res.revisions == ()
        assert res.qa_error_code is None

        # Remove trade_cal & suspend -> fallback + None suspended (never 0)
        (tmp_path / "canonical" / "trade_cal.parquet").unlink()
        (tmp_path / "canonical" / "suspend" / "year=2026" / "part.parquet").unlink()
        res2 = query_health_inspection(tmp_path, today=d1)
        assert res2.calendar_complete is False
        assert len(res2.coverage_points) == 2
        assert all(c.confirmed_suspended_count is None for c in res2.coverage_points)
        assert res2.coverage_points[0].zero_volume_count == 1

    def test_qa_heatmap_na_unchecked_null_safety_weekend_and_scope_whitespace(
        self, tmp_path: Path
    ) -> None:
        d_fri = date(2026, 3, 6)
        d_sat = date(2026, 3, 7)  # Weekend (closed) financial calendar date!
        d_mon = date(2026, 3, 9)
        ts = datetime(2026, 3, 9, 8, 0, 0, tzinfo=UTC)
        mkt_fp = policy_fingerprint("market")
        fin_fp = policy_fingerprint("financial_pit")

        _write_dataset(
            tmp_path,
            "trade_cal",
            [
                {"exchange": "XSHG", "trade_date": d_fri, "is_open": True},
                {"exchange": "XSHG", "trade_date": d_sat, "is_open": False},
                {"exchange": "XSHG", "trade_date": d_mon, "is_open": True},
            ],
        )
        _write_dataset(
            tmp_path,
            "quality_log",
            [
                # "\t\r\n" MUST normalize to "market"!
                {
                    "trade_date": d_fri,
                    "layer": "layer1",
                    "scope": "\t\r\n",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": "",
                    "data_generation": 10,
                    "policy_fingerprint": mkt_fp,
                    "evidence_seq": 1,
                },
                # Newer evidence_seq supersedes older status for (market, layer1, d_fri)
                {
                    "trade_date": d_fri,
                    "layer": "layer1",
                    "scope": "market",
                    "status": "warning",
                    "blocker_count": 0,
                    "warning_count": 3,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": "",
                    "data_generation": 11,
                    "policy_fingerprint": mkt_fp,
                    "evidence_seq": 2,
                },
                # "\tfinancial_pit\n" MUST normalize to "financial_pit" on weekend Saturday!
                {
                    "trade_date": d_sat,
                    "layer": "layer1",
                    "scope": "\tfinancial_pit\n",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "calendar_day",
                    "report_uri": "",
                    "data_generation": 22,
                    "policy_fingerprint": fin_fp,
                    "evidence_seq": 3,
                },
                # NULL status & NULL counts -> NEVER str(None)=="None", NEVER TypeError!
                {
                    "trade_date": d_mon,
                    "layer": "layer2",
                    "scope": "market",
                    "status": None,
                    "blocker_count": None,
                    "warning_count": None,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": None,
                    "data_generation": 12,
                    "policy_fingerprint": mkt_fp,
                    "evidence_seq": 4,
                },
                # NULL layer -> preserved as invalid row, NEVER coerced to "None"
                {
                    "trade_date": d_mon,
                    "layer": None,
                    "scope": "market",
                    "status": "pass",
                    "blocker_count": 0,
                    "warning_count": 0,
                    "checked_at": ts,
                    "available_at": ts,
                    "availability_basis": "close",
                    "report_uri": None,
                    "data_generation": 12,
                    "policy_fingerprint": mkt_fp,
                    "evidence_seq": 5,
                },
            ],
        )

        # 1) Verify polished NULL-safe query_quality_log directly
        qlog = query_quality_log(tmp_path)
        assert qlog.table_exists is True
        by_seq = {r.evidence_seq: r for r in qlog.rows}
        assert by_seq[1].scope == "market"
        assert by_seq[3].scope == "financial_pit"
        assert by_seq[4].status is None
        assert by_seq[4].blocker_count is None
        assert by_seq[4].warning_count is None
        assert by_seq[5].layer is None
        assert by_seq[5].layer != "None"
        assert by_seq[4].status != "None"

        # 2) Verify Health Inspection QA heatmap semantics
        health = query_health_inspection(tmp_path, today=d_mon)
        assert health.qa_error_code is None
        assert d_sat in health.qa_dates  # Weekend financial calendar date preserved!

        cell_map = {(c.scope, c.layer, c.trade_date): c for c in health.qa_cells}
        # Latest evidence_seq=2 wins over seq=1, exposes generation=11
        c_fri = cell_map[("market", "layer1", d_fri)]
        assert c_fri.state == "warning"
        assert c_fri.evidence_seq == 2
        assert c_fri.data_generation == 11

        # Missing record -> unchecked (NEVER pass!)
        c_unchecked = cell_map[("market", "layer3", d_fri)]
        assert c_unchecked.state == "unchecked"

        # financial_pit layer2 & layer3 -> strictly not_applicable (N/A)
        assert cell_map[("financial_pit", "layer2", d_sat)].state == "not_applicable"
        assert cell_map[("financial_pit", "layer3", d_sat)].state == "not_applicable"

        # Weekend financial_pit layer1 -> pass + is_closed_calendar_day=True
        c_sat_fin = cell_map[("financial_pit", "layer1", d_sat)]
        assert c_sat_fin.state == "pass"
        assert c_sat_fin.is_closed_calendar_day is True
        assert c_sat_fin.data_generation == 22

        # NULL status cell -> invalid
        c_null_status = cell_map[("market", "layer2", d_mon)]
        assert c_null_status.state == "invalid"
        assert c_null_status.raw_status is None

        # NULL layer preserved as explicit invalid heatmap row (never dropped, never "None")
        null_layer_cells = [
            c for c in health.qa_cells if c.layer is None and c.trade_date == d_mon
        ]
        assert len(null_layer_cells) == 1
        assert null_layer_cells[0].state == "invalid"
        assert "(NULL)" in null_layer_cells[0].row_label

    @pytest.mark.parametrize(
        "corrupt_case",
        ["null", "duplicate", "non_integer", "non_positive", "gt_int64_max"],
    )
    def test_bad_evidence_seq_full_5_case_isolation_matrix(
        self, tmp_path: Path, corrupt_case: str
    ) -> None:
        d0, d1 = _make_weekdays(date(2026, 3, 2), 2)
        ts = datetime(2026, 3, 3, 9, 0, 0, tzinfo=UTC)
        mkt_fp = policy_fingerprint("market")

        # Populate valid sibling tables so we prove ZERO blast radius!
        _write_dataset(
            tmp_path,
            "trade_cal",
            [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in (d0, d1)],
        )
        _write_dataset(
            tmp_path,
            "stock_basic",
            [
                {
                    "instrument_id": "XSHG:600000",
                    "symbol": "600000",
                    "exchange": "XSHG",
                    "board": "main",
                    "list_status": "L",
                    "list_date": date(2015, 1, 1),
                    "delist_date": None,
                }
            ],
        )
        _write_dataset(
            tmp_path,
            "daily",
            [
                {
                    "trade_date": d1,
                    "instrument_id": "XSHG:600000",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "volume_shares": 5000,
                    "turnover_cny": 51000.0,
                    "source": "tushare",
                }
            ],
            year=2026,
        )
        _write_dataset(
            tmp_path,
            "index_daily",
            [
                {
                    "trade_date": d1,
                    "index_id": "XSHG:000300",
                    "open": 4000.0,
                    "high": 4010.0,
                    "low": 3990.0,
                    "close": 4005.0,
                    "source": "tushare",
                }
            ],
        )
        _write_dataset(
            tmp_path,
            "revisions_log",
            [
                {
                    "logged_at": ts,
                    "dataset": "daily",
                    "instrument_id": "XSHG:600000",
                    "trade_date": d1,
                    "field": "close",
                    "old_value": "10.0",
                    "new_value": "10.2",
                    "source": "tushare",
                }
            ],
        )
        _write_dataset(
            tmp_path,
            "financial_pit",
            [
                {
                    "instrument_id": "XSHG:600000",
                    "report_period_end": date(2025, 12, 31),
                    "report_period": 202504,
                    "ann_date": d0,
                    "update_flag": 0,
                    "report_type": "1",
                    "statement": "fina_indicator",
                    "field": "roe_wa",
                    "metric_kind": "ratio",
                    "value": 0.12,
                    "source": "tushare",
                }
            ],
            year=2025,
        )

        # Build the corrupt quality_log for each of the 5 required cases
        base_row: dict[str, object] = {
            "trade_date": d1,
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
            "policy_fingerprint": mkt_fp,
        }
        q_spec = CANONICAL_SPECS["quality_log"]
        if corrupt_case == "null":
            _write_dataset(tmp_path, "quality_log", [{**base_row, "evidence_seq": None}])
        elif corrupt_case == "duplicate":
            _write_dataset(
                tmp_path,
                "quality_log",
                [{**base_row, "evidence_seq": 7}, {**base_row, "evidence_seq": 7}],
            )
        elif corrupt_case == "non_integer":
            bad_schema = pa.schema(
                [
                    (f.name, pa.float64() if f.name == "evidence_seq" else f.type)
                    for f in q_spec.schema
                ]
            )
            _write_dataset(
                tmp_path,
                "quality_log",
                [{**base_row, "evidence_seq": 1.5}],
                schema=bad_schema,
            )
        elif corrupt_case == "non_positive":
            _write_dataset(tmp_path, "quality_log", [{**base_row, "evidence_seq": 0}])
        elif corrupt_case == "gt_int64_max":
            bad_schema = pa.schema(
                [
                    (f.name, pa.uint64() if f.name == "evidence_seq" else f.type)
                    for f in q_spec.schema
                ]
            )
            _write_dataset(
                tmp_path,
                "quality_log",
                [{**base_row, "evidence_seq": (1 << 63)}],  # INT64_MAX + 1
                schema=bad_schema,
            )

        # 1) Direct query_quality_log MUST fail with DATA_QUALITY_BLOCKER (never renumber!)
        with pytest.raises(QuantError) as exc_info:
            query_quality_log(tmp_path)
        assert exc_info.value.code == DATA_QUALITY_BLOCKER

        # 2) Health panel MUST isolate the failure and preserve Coverage, Benchmark, Revisions!
        health = query_health_inspection(tmp_path, today=d1)
        assert health.qa_error_code == DATA_QUALITY_BLOCKER
        assert health.qa_error_message is not None
        assert health.qa_cells == ()
        assert len(health.coverage_points) == 2
        assert health.coverage_points[1].daily_coverage_count == 1
        assert len(health.benchmarks) == 1
        assert len(health.revisions) == 1

        # 3) Tabs 1, 2, 3 MUST remain completely unaffected!
        assert len(query_stock_overview(tmp_path, "XSHG:600000", today=d1).bars) == 2
        assert query_financial_pit(tmp_path, "XSHG:600000", today=d1).can_plot_trend is True
        assert query_industry_cross_section(tmp_path, today=d1).total_listed_count == 1
        assert query_industry_drilldown(
            tmp_path, UNCLASSIFIED_INDUSTRY, trade_date=d1, y_mode="roe", today=d1
        ).total_rows == 1

    def test_revisions_top100_deterministic_binary_and_physical_tie_breaking(
        self, tmp_path: Path
    ) -> None:
        d_2025 = date(2025, 12, 31)
        d_2026 = date(2026, 3, 10)
        ts_newest = datetime(2026, 3, 10, 12, 0, 0, tzinfo=UTC)
        ts_tie = datetime(2026, 3, 10, 11, 0, 0, tzinfo=UTC)
        ts_dup = datetime(2026, 3, 10, 10, 0, 0, tzinfo=UTC)

        # Write 5 distinct ordering rows + 120 completely identical duplicate rows (total 125 > 100)
        # into canonical/revisions_log.parquet (single-file table per CANONICAL_SPECS).
        dup_row = {
            "logged_at": ts_dup,
            "dataset": "daily",
            "instrument_id": "XSHG:600000",
            "trade_date": d_2025,
            "field": "close",
            "old_value": "10.0",
            "new_value": "10.1",
            "source": "tushare",
        }

        distinct_rows: list[dict[str, object]] = [
            # 1) Newest logged_at -> MUST be first
            {
                "logged_at": ts_newest,
                "dataset": "z_dataset",
                "instrument_id": "XSHG:600009",
                "trade_date": d_2026,
                "field": "close",
                "old_value": "1.0",
                "new_value": "2.0",
                "source": "tushare",
            },
            # 2-4) Tied logged_at -> binary ASCII order on dataset/field, NULLS LAST!
            {
                "logged_at": ts_tie,
                "dataset": "daily",
                "instrument_id": "XSHG:600001",
                "trade_date": d_2026,
                "field": "b_field",
                "old_value": None,
                "new_value": "2.0",
                "source": "tushare",
            },
            {
                "logged_at": ts_tie,
                "dataset": "daily",
                "instrument_id": "XSHG:600001",
                "trade_date": d_2026,
                "field": "A_field",  # Binary ASCII: 'A' (65) < 'b' (98)
                "old_value": "1.0",
                "new_value": "2.0",
                "source": "tushare",
            },
            {
                "logged_at": ts_tie,
                "dataset": "daily",
                "instrument_id": "XSHG:600001",
                "trade_date": d_2026,
                "field": None,  # NULLS LAST after 'b_field'
                "old_value": "1.0",
                "new_value": "2.0",
                "source": "tushare",
            },
            # 5) NULL logged_at -> pushed past top-100 by NULLS LAST!
            {
                "logged_at": None,
                "dataset": "aaa",
                "instrument_id": "XSHG:600000",
                "trade_date": d_2026,
                "field": "a",
                "old_value": "0",
                "new_value": "1",
                "source": "tushare",
            },
        ]
        _write_dataset(
            tmp_path,
            "revisions_log",
            distinct_rows + [dup_row] * 120,
        )

        res1 = query_health_inspection(tmp_path, today=d_2026)
        res2 = query_health_inspection(tmp_path, today=d_2026)

        assert res1.has_revisions_log is True
        assert res1.total_revisions_count == 125
        assert len(res1.revisions) == 100
        assert res1.revisions_limit == 100
        # Deterministic identical result across repeated runs
        assert res1.revisions == res2.revisions

        # Check exact top 4 ordering
        assert res1.revisions[0].logged_at == ts_newest
        assert res1.revisions[1].field == "A_field"
        assert res1.revisions[2].field == "b_field"
        assert res1.revisions[3].field is None

        # Remaining 96 rows: first 96 identical duplicate rows broken stably by
        # canonical rel_path + 0-based physical_row_number (indices 5..100)!
        dup_slice = res1.revisions[4:]
        assert len(dup_slice) == 96
        assert all(r.rel_path == "canonical/revisions_log.parquet" for r in dup_slice)
        assert [r.physical_row_number for r in dup_slice] == list(range(5, 101))
        # NULL logged_at row must NOT appear in top 100
        assert all(r.logged_at is not None for r in res1.revisions)
        assert not (tmp_path / "qw.duckdb").exists()
        assert not (tmp_path / "run_meta.json").exists()

    def test_missing_root_and_all_empty_tables_read_only_safe(self, tmp_path: Path) -> None:
        missing = tmp_path / "nonexistent"
        h = query_health_inspection(missing)
        assert h.store_state == "missing_root"
        assert h.coverage_points == ()
        assert h.benchmarks == ()
        assert h.qa_cells == ()
        assert h.revisions == ()
        assert not missing.exists()

        ic = query_industry_cross_section(missing)
        assert ic.store_state == "missing_root"
        assert ic.industries == ()
        assert not missing.exists()

        id_res = query_industry_drilldown(missing, "I00")
        assert id_res.store_state == "missing_root"
        assert id_res.rows == ()
        assert not missing.exists()
