"""Tests for canonical_generations registry, §2.2 invalidation matrix, and write-ahead safety."""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import QualityLogRecord
from qw.data.quality_evidence import policy_fingerprint
from qw.data.store import DataStore


def _daily_row(
    d: date,
    inst: str = "XSHG:600000",
    close: float = 10.0,
    vol: float = 1000.0,
    source: str = "tushare",
) -> dict:
    return {
        "trade_date": d,
        "instrument_id": inst,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "pre_close": close,
        "volume_shares": int(vol),
        "turnover_cny": close * vol,
        "source": source,
    }


def _adj_row(d: date, inst: str = "XSHG:600000", factor: float = 1.0) -> dict:
    return {
        "trade_date": d,
        "instrument_id": inst,
        "adj_factor": factor,
        "source": "tushare",
    }


def _div_row(
    ex_d: date | None,
    inst: str = "XSHG:600000",
    *,
    end_date: date = date(2025, 12, 31),
    cash: float = 0.5,
) -> dict:
    return {
        "instrument_id": inst,
        "end_date": end_date,
        "ann_date": date(2026, 4, 1),
        "record_date": date(2026, 7, 1),
        "ex_date": ex_d,
        "pay_date": date(2026, 7, 2),
        "div_listdate": None,
        "cash_div_per_share": cash,
        "bonus_ratio": 0.0,
        "source": "tushare",
    }


def _fin_row(
    rpe: date,
    ann: date,
    inst: str = "XSHG:600000",
    val: float = 100.0,
) -> dict:
    return {
        "instrument_id": inst,
        "report_period_end": rpe,
        "report_period": int(rpe.strftime("%Y%m%d")),
        "ann_date": ann,
        "update_flag": 0,
        "report_type": "1",
        "statement": "income",
        "field": "net_profit_parent",
        "metric_kind": "flow",
        "value": val,
        "source": "tushare",
    }


def _qlog_rec(
    d: date,
    *,
    scope: str = "market",
    layer: str = "layer1",
    gen: int | None = None,
    fp: str | None = None,
) -> QualityLogRecord:
    ts = datetime(2026, 7, 10, 15, 30, tzinfo=UTC)
    return QualityLogRecord(
        trade_date=d,
        layer=layer,  # type: ignore[arg-type]
        scope=scope,  # type: ignore[arg-type]
        status="pass",
        blocker_count=0,
        warning_count=0,
        checked_at=ts,
        available_at=ts,
        availability_basis="observed",
        data_generation=gen,
        policy_fingerprint=fp,
    )


def _write_raw_registry(store: DataStore, table: pa.Table) -> Path:
    path = store.canonical_path("canonical_generations")
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


class TestGenerationRegistryValidationAndDurability:
    def test_fresh_store_and_legacy_null_only_log_allow_implicit_zero(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        gen_path = store.canonical_path("canonical_generations")
        assert not gen_path.exists()

        # validate_generation_registry is strictly read-only and does not create the file
        store.validate_generation_registry()
        assert not gen_path.exists()
        assert store.current_generation("market", date(2026, 7, 6)) == 0
        assert store.current_generation("financial_pit", date(2026, 7, 6)) == 0
        assert not gen_path.exists()

        # Legacy NULL-only quality_log still allows implicit G=0 without creating registry
        store.append_quality_log(_qlog_rec(date(2026, 7, 6), gen=None, fp=None))
        assert not gen_path.exists()
        store.validate_generation_registry()
        assert store.current_generation("market", date(2026, 7, 6)) == 0

    def test_first_non_null_generation_evidence_creates_registry_without_sentinel(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        gen_path = store.canonical_path("canonical_generations")
        assert not gen_path.exists()

        # Even explicit data_generation=0 must atomically create canonical_generations.parquet
        store.append_quality_log(
            _qlog_rec(
                date(2026, 7, 6),
                gen=0,
                fp=policy_fingerprint("market"),
            )
        )
        assert gen_path.is_file()
        assert pq.read_table(gen_path).num_rows == 0
        # No second sentinel file inside canonical/
        canonical_names = sorted(p.name for p in store.canonical_dir.iterdir())
        assert canonical_names == ["canonical_generations.parquet", "quality_log.parquet"]
        assert store.current_generation("market", date(2026, 7, 6)) == 0

    @pytest.mark.parametrize("seeded_gen", [0, 1])
    def test_missing_registry_with_existing_non_null_evidence_blocks_all_scopes(
        self, tmp_path: Path, seeded_gen: int
    ) -> None:
        store = DataStore(tmp_path)
        store.append_quality_log(
            _qlog_rec(
                date(2026, 7, 6),
                scope="financial_pit",
                gen=seeded_gen,
                fp=policy_fingerprint("financial_pit"),
            )
        )
        gen_path = store.canonical_path("canonical_generations")
        assert gen_path.is_file()
        gen_path.unlink()

        # Cross-scope check: even querying market fails because whole-store preflight checks all
        with pytest.raises(QuantError) as exc_val:
            store.validate_generation_registry()
        assert exc_val.value.code == DATA_QUALITY_BLOCKER

        with pytest.raises(QuantError) as exc_cur:
            store.current_generation("market", date(2026, 7, 6))
        assert exc_cur.value.code == DATA_QUALITY_BLOCKER

        with pytest.raises(QuantError) as exc_view:
            store.query("SELECT * FROM canonical_generations")
        assert exc_view.value.code == DATA_QUALITY_BLOCKER

        with pytest.raises(QuantError) as exc_write:
            store.write_canonical("daily", pd.DataFrame([_daily_row(date(2026, 7, 6))]))
        assert exc_write.value.code == DATA_QUALITY_BLOCKER
        assert not store.canonical_path("daily", year=2026).exists()

    @pytest.mark.parametrize(
        "bad_table",
        [
            # 1. generation == 0 (stored must be >= 1)
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([0], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["daily"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 2. duplicate (scope, key)
            pa.table(
                {
                    "scope": pa.array(["market", "market"], type=pa.string()),
                    "key": pa.array(["2026-07-06", "2026-07-06"], type=pa.string()),
                    "generation": pa.array([1, 2], type=pa.int64()),
                    "updated_at": pa.array(
                        [
                            datetime(2026, 7, 6, 15, 0, tzinfo=UTC),
                            datetime(2026, 7, 6, 16, 0, tzinfo=UTC),
                        ],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["daily", "daily"], type=pa.string()),
                    "last_reason": pa.array(
                        ["canonical_content_change", "canonical_content_change"],
                        type=pa.string(),
                    ),
                }
            ),
            # 3. non-integer physical type for generation
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1.0], type=pa.float64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["daily"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 4. NULL in non-nullable column
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array([None], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 5. invalid market key format
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["20260706"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["daily"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 6. invalid financial_pit key
            pa.table(
                {
                    "scope": pa.array(["financial_pit"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["financial_pit"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 7. invalid last_reason
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["daily"], type=pa.string()),
                    "last_reason": pa.array(["manual_bump"], type=pa.string()),
                }
            ),
            # 8. missing column
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                }
            ),
            # 9. static metadata dataset in last_dataset (never bumps generations)
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["namechange"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 10. scope/last_dataset mismatch: market with financial_pit
            pa.table(
                {
                    "scope": pa.array(["market"], type=pa.string()),
                    "key": pa.array(["2026-07-06"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["financial_pit"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
            # 11. scope/last_dataset mismatch: financial_pit with daily
            pa.table(
                {
                    "scope": pa.array(["financial_pit"], type=pa.string()),
                    "key": pa.array(["__scope__"], type=pa.string()),
                    "generation": pa.array([1], type=pa.int64()),
                    "updated_at": pa.array(
                        [datetime(2026, 7, 6, 15, 0, tzinfo=UTC)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                    "last_dataset": pa.array(["daily"], type=pa.string()),
                    "last_reason": pa.array(["canonical_content_change"], type=pa.string()),
                }
            ),
        ],
    )
    def test_corrupt_registry_table_blocks_validation_query_and_writes(
        self, tmp_path: Path, bad_table: pa.Table
    ) -> None:
        store = DataStore(tmp_path)
        _write_raw_registry(store, bad_table)

        with pytest.raises(QuantError) as exc_v:
            store.validate_generation_registry()
        assert exc_v.value.code == DATA_QUALITY_BLOCKER

        with pytest.raises(QuantError) as exc_q:
            store.query("SELECT * FROM canonical_generations")
        assert exc_q.value.code == DATA_QUALITY_BLOCKER

        with pytest.raises(QuantError) as exc_w:
            store.write_canonical("daily", pd.DataFrame([_daily_row(date(2026, 7, 6))]))
        assert exc_w.value.code == DATA_QUALITY_BLOCKER
        assert not store.canonical_path("daily", year=2026).exists()

    def test_unreadable_registry_file_blocks_and_generic_write_forbidden(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        with pytest.raises(QuantError) as exc_cfg:
            store.write_canonical(
                "canonical_generations",
                pd.DataFrame(
                    [
                        {
                            "scope": "market",
                            "key": "2026-07-06",
                            "generation": 1,
                            "updated_at": datetime(2026, 7, 6, 15, 0, tzinfo=UTC),
                            "last_dataset": "daily",
                            "last_reason": "canonical_content_change",
                        }
                    ]
                ),
            )
        assert exc_cfg.value.code == CFG_INVALID

        gen_path = store.canonical_path("canonical_generations")
        gen_path.write_bytes(b"not-a-parquet-file")
        with pytest.raises(QuantError) as exc_v:
            store.validate_generation_registry()
        assert exc_v.value.code == DATA_QUALITY_BLOCKER

    def test_generations_survive_duckdb_deletion_and_rebuild(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        res = store.write_canonical("daily", pd.DataFrame([_daily_row(date(2026, 7, 6))]))
        assert res.bumped_market_dates == (date(2026, 7, 6),)
        assert store.current_generation("market", date(2026, 7, 6)) == 1

        # Delete qw.duckdb completely and cold reopen
        store.duckdb_path.unlink()
        reopened = DataStore(tmp_path)
        assert reopened.current_generation("market", date(2026, 7, 6)) == 1
        df = reopened.query(
            "SELECT scope, key, generation, last_dataset, last_reason "
            "FROM canonical_generations"
        )
        assert len(df) == 1
        assert df.iloc[0]["scope"] == "market"
        assert df.iloc[0]["key"] == "2026-07-06"
        assert int(df.iloc[0]["generation"]) == 1
        assert df.iloc[0]["last_dataset"] == "daily"
        assert df.iloc[0]["last_reason"] == "canonical_content_change"

    def test_observed_market_dates_union_and_exclusions(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        # trade_cal-only and static metadata must NOT appear in observed_market_dates
        store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": date(2026, 7, 1), "is_open": True}]),
        )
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
                        "list_date": date(2026, 7, 2),
                        "delist_date": None,
                        "name": "Pufa",
                    }
                ]
            ),
        )
        store.append_quality_log(_qlog_rec(date(2026, 7, 3), scope="financial_pit"))
        assert store.observed_market_dates() == ()

        # Now add dates across market tables & market quality_log
        store.write_canonical("daily", pd.DataFrame([_daily_row(date(2026, 7, 6))]))
        store.write_canonical("dividend", pd.DataFrame([_div_row(date(2026, 7, 8))]))
        store.append_quality_log(_qlog_rec(date(2026, 7, 4), scope="market"))
        store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": date(2026, 7, 9),
                        "instrument_id": "XSHG:600000",
                        "suspend_type": "S",
                        "suspend_timing": None,
                        "source": "tushare",
                    }
                ]
            ),
        )
        assert store.observed_market_dates() == (
            date(2026, 7, 4),
            date(2026, 7, 6),
            date(2026, 7, 8),
            date(2026, 7, 9),
        )


class TestInvalidationMatrix:
    def test_daily_trailing_five_window_unchanged_fallback_and_no_back_propagation(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        days = [date(2026, 7, d) for d in (1, 2, 3, 6, 7, 8, 9)]  # 7 open sessions
        store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in days]),
        )
        # Seed daily day by day: appending latest day never bumps earlier dates
        for idx, d in enumerate(days):
            g_before = {x: store.current_generation("market", x) for x in days[:idx]}
            res = store.write_canonical("daily", pd.DataFrame([_daily_row(d)]))
            assert res.bumped_market_dates == (d,)
            assert res.financial_generation_changed is False
            for prev_d, prev_g in g_before.items():
                assert store.current_generation("market", prev_d) == prev_g

        # Identical re-write: zero bumps
        res_same = store.write_canonical("daily", pd.DataFrame([_daily_row(days[0])]))
        assert res_same.bumped_market_dates == ()

        # Fallback skip on existing row: zero bumps
        res_fb = store.write_canonical(
            "daily",
            pd.DataFrame([_daily_row(days[0], close=99.0, source="akshare")]),
            source="akshare",
            is_fallback=True,
        )
        assert res_fb.skipped_existing_rows == 1
        assert res_fb.bumped_market_dates == ()

        # Updating days[0] must bump days[0] AND trailing-5 targets days[1..5], NOT 6th day days[6]!
        g_pre = {d: store.current_generation("market", d) for d in days}
        res_upd = store.write_canonical("daily", pd.DataFrame([_daily_row(days[0], close=11.0)]))
        assert res_upd.bumped_market_dates == tuple(days[0:6])
        for d in days[0:6]:
            assert store.current_generation("market", d) == g_pre[d] + 1
        assert store.current_generation("market", days[6]) == g_pre[days[6]]

    def test_daily_and_adj_factor_share_actual_traded_predecessor_across_long_suspension(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        # 12 open sessions so d_ex (index 11) is WELL beyond trailing-5 of d0 (index 0)
        days = [
            date(2026, 7, 1),
            date(2026, 7, 2),
            date(2026, 7, 3),
            date(2026, 7, 6),
            date(2026, 7, 7),
            date(2026, 7, 8),
            date(2026, 7, 9),
            date(2026, 7, 10),
            date(2026, 7, 13),
            date(2026, 7, 14),
            date(2026, 7, 15),
            date(2026, 7, 16),  # ex_date (11 sessions after d0)
        ]
        d0, d8, d_ex = days[0], days[8], days[11]
        store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in days]),
        )
        # Seed traded d0 & d_ex, adj_factor on d0 & d_ex, dividend on d_ex.
        store.write_canonical(
            "daily",
            pd.DataFrame([_daily_row(d0), _daily_row(d_ex)]),
        )
        store.write_canonical(
            "adj_factor",
            pd.DataFrame([_adj_row(d0, factor=1.0), _adj_row(d_ex, factor=1.05)]),
        )
        store.write_canonical("dividend", pd.DataFrame([_div_row(d_ex)]))

        # 1) Updating daily on d0 must bump d_ex (long suspension nearest predecessor!)
        g_ex_0 = store.current_generation("market", d_ex)
        res1 = store.write_canonical("daily", pd.DataFrame([_daily_row(d0, close=12.0)]))
        assert d_ex in res1.bumped_market_dates
        assert store.current_generation("market", d_ex) == g_ex_0 + 1

        # 2) Closer daily row on d8 changes nearest predecessor (d0 -> d8) -> bumps d_ex
        g_ex_1 = store.current_generation("market", d_ex)
        res2 = store.write_canonical("daily", pd.DataFrame([_daily_row(d8, close=12.5)]))
        assert d_ex in res2.bumped_market_dates
        assert store.current_generation("market", d_ex) == g_ex_1 + 1

        # 3) Now updating daily on d0 does NOT bump d_ex (nearest daily predecessor is d8, not d0!)
        g_ex_2 = store.current_generation("market", d_ex)
        res3 = store.write_canonical("daily", pd.DataFrame([_daily_row(d0, close=13.0)]))
        assert d_ex not in res3.bumped_market_dates
        assert store.current_generation("market", d_ex) == g_ex_2

        # 4) Adjustment evidence is anchored to the same actual trading day, not
        # the latest available factor on a different date.
        g_ex_3 = store.current_generation("market", d_ex)
        res4 = store.write_canonical("adj_factor", pd.DataFrame([_adj_row(d0, factor=1.01)]))
        assert d_ex not in res4.bumped_market_dates
        assert store.current_generation("market", d_ex) == g_ex_3
        res5 = store.write_canonical("adj_factor", pd.DataFrame([_adj_row(d8, factor=1.01)]))
        assert d_ex in res5.bumped_market_dates
        assert store.current_generation("market", d_ex) == g_ex_3 + 1

    def test_adj_factor_trailing_five_window_and_sixth_day_untouched(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        days = [date(2026, 7, d) for d in (1, 2, 3, 6, 7, 8, 9)]
        store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in days]),
        )
        store.write_canonical("daily", pd.DataFrame([_daily_row(d) for d in days]))
        g_pre = {d: store.current_generation("market", d) for d in days}

        res = store.write_canonical("adj_factor", pd.DataFrame([_adj_row(days[0], factor=1.2)]))
        assert res.bumped_market_dates == tuple(days[0:6])
        for d in days[0:6]:
            assert store.current_generation("market", d) == g_pre[d] + 1
        assert store.current_generation("market", days[6]) == g_pre[days[6]]

    def test_dividend_bumps_affected_ex_dates_only(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        d5, d6 = date(2026, 7, 5), date(2026, 7, 6)
        res_ins = store.write_canonical("dividend", pd.DataFrame([_div_row(d5, cash=0.5)]))
        assert res_ins.bumped_market_dates == (d5,)
        assert store.current_generation("market", d5) == 1
        assert store.current_generation("market", d6) == 0

        res_upd = store.write_canonical("dividend", pd.DataFrame([_div_row(d5, cash=0.8)]))
        assert res_upd.bumped_market_dates == (d5,)
        assert store.current_generation("market", d5) == 2

    def test_trade_cal_bool_or_closed_day_first_cal_and_missing_target_date(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        days = [date(2026, 7, d) for d in (1, 2, 3, 6, 7, 8, 9)]
        # Seed daily on days[0..6] with NO trade_cal yet!
        store.write_canonical("daily", pd.DataFrame([_daily_row(d) for d in days]))
        g_after_daily = {d: store.current_generation("market", d) for d in days}

        # First trade_cal insert for days[0..5] open (leaving days[6] missing from trade_cal):
        # days[6]'s pre-write trailing-5 inputs (daily days[1..5], count=1 each) equal its
        # post-write trailing-5 inputs (trade_cal open days[1..5], count=1) -> days[6] unchanged!
        res_first = store.write_canonical(
            "trade_cal",
            pd.DataFrame(
                [{"exchange": "XSHG", "trade_date": d, "is_open": True} for d in days[:6]]
            ),
        )
        assert res_first.bumped_market_dates == tuple(days[:6])
        assert store.current_generation("market", days[6]) == g_after_daily[days[6]]

        # Adding 2nd exchange XSHE is_open=False on days[1] keeps BOOL_OR=True -> zero bump!
        res_same_or = store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHE", "trade_date": days[1], "is_open": False}]),
        )
        assert res_same_or.bumped_market_dates == ()

        # Inserting an explicit closed day (2026-07-04) bumps 2026-07-04 only, no fanout!
        d_closed = date(2026, 7, 4)
        res_closed = store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": d_closed, "is_open": False}]),
        )
        assert res_closed.bumped_market_dates == (d_closed,)

        # Flipping days[2] (2026-07-03) from open -> closed changes trailing-5 inputs of days[3..6],
        # INCLUDING days[6] which is NOT in local trade_cal (only in observed_market_dates)!
        g_pre_flip = {d: store.current_generation("market", d) for d in days}
        res_flip = store.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": days[2], "is_open": False}]),
        )
        assert days[2] in res_flip.bumped_market_dates
        assert days[6] in res_flip.bumped_market_dates
        assert days[0] not in res_flip.bumped_market_dates
        assert days[1] not in res_flip.bumped_market_dates
        assert store.current_generation("market", days[6]) == g_pre_flip[days[6]] + 1

    def test_four_extended_market_tables_bump_day_only_no_fanout(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        d1, d2 = date(2026, 7, 6), date(2026, 7, 7)
        store.write_canonical("daily", pd.DataFrame([_daily_row(d1), _daily_row(d2)]))
        g_d2 = store.current_generation("market", d2)

        r1 = store.write_canonical(
            "daily_basic",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600000",
                        "turnover_rate": 1.0,
                        "turnover_rate_f": 1.0,
                        "volume_ratio": 1.0,
                        "pe": 10.0,
                        "pe_ttm": 10.0,
                        "pb": 1.0,
                        "ps": 2.0,
                        "ps_ttm": 2.0,
                        "dv_ratio": 3.0,
                        "dv_ttm": 3.0,
                        "total_share": 1e9,
                        "float_share": 1e9,
                        "free_share": 1e9,
                        "total_mv_cny": 1e10,
                        "circ_mv_cny": 1e10,
                        "source": "tushare",
                    }
                ]
            ),
        )
        assert r1.bumped_market_dates == (d1,)
        assert store.current_generation("market", d2) == g_d2

        r2 = store.write_canonical(
            "index_daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "index_id": "XSHG:000300",
                        "open": 3500.0,
                        "high": 3550.0,
                        "low": 3490.0,
                        "close": 3520.0,
                        "pre_close": 3500.0,
                        "pct_chg": 0.57,
                        "volume_shares": 1e8,
                        "turnover_cny": 1e11,
                        "source": "tushare",
                    }
                ]
            ),
        )
        assert r2.bumped_market_dates == (d1,)

        r3 = store.write_canonical(
            "stk_limit",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600000",
                        "pre_close": 10.0,
                        "up_limit": 11.0,
                        "down_limit": 9.0,
                        "source": "tushare",
                    }
                ]
            ),
        )
        assert r3.bumped_market_dates == (d1,)

        r4 = store.write_canonical(
            "suspend",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600000",
                        "suspend_type": "S",
                        "suspend_timing": None,
                        "source": "tushare",
                    }
                ]
            ),
        )
        assert r4.bumped_market_dates == (d1,)
        assert store.current_generation("market", d2) == g_d2

    def test_static_metadata_raw_checkpoints_and_logs_never_bump(self, tmp_path: Path) -> None:
        store = DataStore(tmp_path)
        r_sb = store.write_canonical(
            "stock_basic",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600000",
                        "symbol": "600000",
                        "exchange": "XSHG",
                        "board": "main",
                        "list_status": "L",
                        "list_date": date(2000, 1, 1),
                        "delist_date": None,
                        "name": "Pufa",
                    }
                ]
            ),
        )
        r_nc = store.write_canonical(
            "namechange",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600000",
                        "name": "Pufa",
                        "start_date": date(2000, 1, 1),
                        "end_date": None,
                        "is_st": False,
                    }
                ]
            ),
        )
        r_im = store.write_canonical(
            "industry_map",
            pd.DataFrame(
                [
                    {
                        "instrument_id": "XSHG:600000",
                        "industry_l1": "Bank",
                        "effective_from": date(2000, 1, 1),
                        "effective_to": None,
                        "pit_quality": "exact",
                        "source": "tushare",
                    }
                ]
            ),
        )
        store.write_raw(
            "tushare",
            "daily",
            pd.DataFrame([_daily_row(date(2026, 7, 6))]),
            "20260706",
        )
        store.record_checkpoint("daily", "20260706", status="completed", row_count=1)
        assert r_sb.bumped_market_dates == ()
        assert r_nc.bumped_market_dates == ()
        assert r_im.bumped_market_dates == ()
        assert not store.canonical_path("canonical_generations").exists()

    def test_financial_pit_bumps_full_scope_at_most_once_per_write_call(
        self, tmp_path: Path
    ) -> None:
        store = DataStore(tmp_path)
        rows = [
            _fin_row(date(2025, 12, 31), date(2026, 4, 15), val=100.0),
            _fin_row(date(2026, 3, 31), date(2026, 4, 28), val=30.0),
        ]
        res = store.write_canonical("financial_pit", pd.DataFrame(rows))
        assert res.financial_generation_changed is True
        assert res.bumped_market_dates == ()
        assert store.current_generation("financial_pit", date(2026, 7, 6)) == 1
        assert store.current_generation("financial_pit", date(2025, 12, 31)) == 1

        # Identical re-write: no bump
        res_same = store.write_canonical("financial_pit", pd.DataFrame(rows))
        assert res_same.financial_generation_changed is False
        assert store.current_generation("financial_pit", date(2026, 7, 6)) == 1


class TestWriteAheadFaultInjection:
    def test_registry_write_failure_aborts_data_replace(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import qw.data.store as store_mod

        store = DataStore(tmp_path)
        d1 = date(2026, 7, 6)
        store.write_canonical("daily", pd.DataFrame([_daily_row(d1, close=10.0)]))
        target = store.canonical_path("daily", year=2026)
        orig_bytes = target.read_bytes()
        assert store.current_generation("market", d1) == 1

        real_atomic = store_mod._atomic_write_parquet

        def fail_on_registry(
            table: pa.Table,
            path: Path,
            *,
            publish_root: Path | None = None,
        ) -> Path:
            if path.name == "canonical_generations.parquet":
                raise OSError("injected registry write failure")
            return real_atomic(table, path, publish_root=publish_root)

        monkeypatch.setattr(store_mod, "_atomic_write_parquet", fail_on_registry)
        with pytest.raises(OSError, match="injected registry write failure"):
            store.write_canonical("daily", pd.DataFrame([_daily_row(d1, close=99.0)]))

        # Target Parquet MUST be untouched and no leftover temp files
        assert target.read_bytes() == orig_bytes
        assert store.current_generation("market", d1) == 1
        assert list(target.parent.glob("*.tmp")) == []
        assert list(store.canonical_dir.glob("*.tmp")) == []

    def test_registry_view_refresh_failure_keeps_bumped_registry_and_aborts_data_replace(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = DataStore(tmp_path)
        d1 = date(2026, 7, 6)
        store.write_canonical("daily", pd.DataFrame([_daily_row(d1, close=10.0)]))
        target = store.canonical_path("daily", year=2026)
        orig_bytes = target.read_bytes()
        assert store.current_generation("market", d1) == 1

        real_refresh = store.refresh_views

        def fail_on_gen_view(datasets=None):
            if datasets is not None and "canonical_generations" in list(datasets):
                raise RuntimeError("injected view refresh failure")
            return real_refresh(datasets)

        monkeypatch.setattr(store, "refresh_views", fail_on_gen_view)
        with pytest.raises(RuntimeError, match="injected view refresh failure"):
            store.write_canonical("daily", pd.DataFrame([_daily_row(d1, close=88.0)]))

        # Target data NOT replaced, authoritative Parquet registry STAYS bumped (never rolled back!)
        assert target.read_bytes() == orig_bytes
        assert store.current_generation("market", d1) == 2
        assert list(target.parent.glob("*.tmp")) == []
        assert list(store.canonical_dir.glob("*.tmp")) == []

    def test_multi_partition_replace_failure_on_second_partition(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import qw.data._canonical_io as io_mod

        store = DataStore(tmp_path)
        # Seed 3 independent years well separated (> 5 trading days apart)
        d_2025 = date(2025, 1, 6)
        d_2026 = date(2026, 6, 1)
        d_2027 = date(2027, 6, 1)
        # Add 6 filler days in 2026 so d_2027 is outside trailing-5 of d_2025 and d_2026
        fillers = [date(2026, 7, d) for d in (1, 2, 3, 6, 7, 8)]
        store.write_canonical(
            "daily",
            pd.DataFrame([_daily_row(d) for d in [d_2025, d_2026, *fillers, d_2027]]),
        )
        g_2025_pre = store.current_generation("market", d_2025)
        g_2026_pre = store.current_generation("market", d_2026)
        g_2027_pre = store.current_generation("market", d_2027)
        target_2026 = store.canonical_path("daily", year=2026)
        orig_2026_bytes = target_2026.read_bytes()

        real_replace = os.replace

        def fail_on_2026(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
            if Path(dst) == target_2026:
                raise OSError("injected 2026 replace failure")
            real_replace(src, dst)

        monkeypatch.setattr(io_mod.os, "replace", fail_on_2026)
        with pytest.raises(OSError, match="injected 2026 replace failure"):
            store.write_canonical(
                "daily",
                pd.DataFrame(
                    [
                        _daily_row(d_2025, close=20.0),
                        _daily_row(d_2026, close=30.0),
                        _daily_row(d_2027, close=40.0),
                    ]
                ),
            )

        # Partition 1 (2025) succeeded & bumped
        assert store.current_generation("market", d_2025) == g_2025_pre + 1
        d25_df = store.read_canonical("daily", start_date=d_2025, end_date=d_2025)
        assert float(d25_df.iloc[0]["close"]) == 20.0
        # Partition 2 (2026) failed replace -> old bytes intact, but pre-bumped!
        assert target_2026.read_bytes() == orig_2026_bytes
        assert store.current_generation("market", d_2026) == g_2026_pre + 1
        # Partition 3 (2027) never reached -> independent key stays at original generation!
        assert store.current_generation("market", d_2027) == g_2027_pre

    def test_financial_pit_second_partition_failure_keeps_scope_generation_bumped(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import qw.data._canonical_io as io_mod

        store = DataStore(tmp_path)
        store.write_canonical(
            "financial_pit",
            pd.DataFrame(
                [
                    _fin_row(date(2025, 12, 31), date(2026, 4, 15), val=100.0),
                    _fin_row(date(2026, 3, 31), date(2026, 4, 28), val=30.0),
                ]
            ),
        )
        assert store.current_generation("financial_pit", date(2026, 7, 6)) == 1
        target_2026 = store.canonical_path("financial_pit", year=2026)
        real_replace = os.replace

        def fail_on_2026(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
            if Path(dst) == target_2026:
                raise OSError("injected fin 2026 replace failure")
            real_replace(src, dst)

        monkeypatch.setattr(io_mod.os, "replace", fail_on_2026)
        with pytest.raises(OSError, match="injected fin 2026 replace failure"):
            store.write_canonical(
                "financial_pit",
                pd.DataFrame(
                    [
                        _fin_row(date(2025, 12, 31), date(2026, 4, 15), val=110.0),
                        _fin_row(date(2026, 3, 31), date(2026, 4, 28), val=35.0),
                    ]
                ),
            )

        # financial_pit generation was pre-bumped before partition 1 and never rolled back
        assert store.current_generation("financial_pit", date(2026, 7, 6)) == 2

    def test_colocated_backup_and_restore_under_store_workflow(self, tmp_path: Path) -> None:
        import shutil

        from qw.data._canonical_io import store_workflow

        live_root = tmp_path / "live"
        backup_canonical = tmp_path / "backup_canonical"
        d1 = date(2026, 7, 6)
        ts = datetime(2026, 7, 6, 15, 30, tzinfo=UTC)

        store = DataStore(live_root)
        store.write_canonical("daily", pd.DataFrame([_daily_row(d1, close=10.0)]))
        store.append_quality_log(
            QualityLogRecord(
                trade_date=d1,
                layer="layer1",
                scope="market",
                status="pass",
                blocker_count=0,
                warning_count=0,
                checked_at=ts,
                available_at=ts,
                availability_basis="observed",
                data_generation=store.current_generation("market", d1),
                policy_fingerprint=policy_fingerprint("market"),
            )
        )

        # Co-located snapshot of canonical/ + canonical_generations.parquet + quality_log.parquet
        with store_workflow(live_root):
            shutil.copytree(store.canonical_dir, backup_canonical)

        # Mutate live store after backup (generation -> 2, close -> 99.0, extra evidence row)
        store.write_canonical("daily", pd.DataFrame([_daily_row(d1, close=99.0)]))
        store.append_quality_log(
            QualityLogRecord(
                trade_date=d1,
                layer="layer1",
                scope="market",
                status="blocked",
                blocker_count=1,
                warning_count=0,
                checked_at=datetime(2026, 7, 6, 16, 0, tzinfo=UTC),
                available_at=datetime(2026, 7, 6, 16, 0, tzinfo=UTC),
                availability_basis="observed",
                data_generation=store.current_generation("market", d1),
                policy_fingerprint=policy_fingerprint("market"),
            )
        )
        assert store.current_generation("market", d1) == 2

        # Restore backup atomically under store_workflow and rebuild qw.duckdb from scratch
        with store_workflow(live_root):
            shutil.rmtree(store.canonical_dir)
            shutil.copytree(backup_canonical, store.canonical_dir)
            if store.duckdb_path.exists():
                store.duckdb_path.unlink()

        restored = DataStore(live_root)
        restored.validate_generation_registry()
        assert restored.current_generation("market", d1) == 1
        daily_df = restored.read_canonical("daily", start_date=d1, end_date=d1)
        assert float(daily_df.iloc[0]["close"]) == 10.0
        recs = restored.read_quality_log_records(
            trade_date=d1, layer="layer1", scope="market", latest_only=True
        )
        assert len(recs) == 1
        assert recs[0].status == "pass"
        assert recs[0].data_generation == 1

