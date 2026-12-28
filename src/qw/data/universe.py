"""Historical Point-in-Time (PIT) A-share universe construction (p1 §3.2)."""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any, Final

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, QuantError
from qw.core.models import Board
from qw.data.store import DataStore

EXCLUDE_DELISTED: Final[str] = "delisted"
EXCLUDE_ST: Final[str] = "st"
EXCLUDE_SUSPENDED: Final[str] = "suspended"
EXCLUDE_NEW_LISTING: Final[str] = "new_listing"
EXCLUDE_INSUFFICIENT_ADV: Final[str] = "insufficient_adv_history"
EXCLUDE_LOW_ADV: Final[str] = "low_adv"
EXCLUDE_BOARD: Final[str] = "excluded_board"

UNIVERSE_COLUMNS: Final[list[str]] = [
    "instrument_id",
    "in_research",
    "in_tradable",
    "exclude_reasons",
    "board",
    "industry_l1",
    "industry_pit_quality",
    "adv_20_cny",
    "listed_sessions",
]


class UniversePolicy(BaseModel):
    """Configurable PIT tradability policy for ``build_universe`` (p1 §3.2)."""

    model_config = ConfigDict(extra="forbid")

    min_listed_sessions: int = Field(default=60, ge=0)
    adv_window: int = Field(default=20, ge=1)
    min_adv_cny: float = Field(default=20_000_000.0, ge=0.0)
    require_full_adv_window: bool = True
    exclude_boards: tuple[Board, ...] = ("bse",)


def _validate_trade_date(trade_date: date) -> None:
    if not isinstance(trade_date, date) or isinstance(trade_date, datetime):
        raise QuantError(
            code=CFG_INVALID,
            message=f"trade_date must be datetime.date, got {trade_date!r}",
            details={"trade_date": repr(trade_date)},
        )


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        flag = pd.isna(value)
        if isinstance(flag, bool):
            return flag
    except (TypeError, ValueError):
        pass
    return False


def _coerce_optional_date(value: Any) -> date | None:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value).strip()[:10])


def _resolve_calendar(store: DataStore, calendar: TradingCalendar | None) -> TradingCalendar:
    if calendar is not None:
        return calendar
    return TradingCalendar.from_parquet(store.canonical_path("trade_cal"))


_RESUMPTION_TYPES: Final[frozenset[str]] = frozenset({"R", "RESUME", "RESUMED", "复牌"})


def _is_st_name(name: Any) -> bool:
    if _is_null(name):
        return False
    upper = str(name).strip().upper()
    return ("ST" in upper) or ("退" in upper)


def _is_suspend_type(suspend_type: Any) -> bool:
    """Return True if ``suspend_type`` denotes a suspension rather than resumption."""
    if _is_null(suspend_type):
        return True
    text = str(suspend_type).strip().upper()
    if not text:
        return True
    return text not in _RESUMPTION_TYPES


def _load_pit_st_set(store: DataStore, trade_date: date) -> set[str]:
    """Return instrument_ids carrying ST/*ST/退 on ``trade_date`` under [start_date, end_date)."""
    nc_df = store.read_canonical("namechange")
    if nc_df.empty:
        return set()

    st_ids: set[str] = set()
    for rec in nc_df.to_dict(orient="records"):
        start_d = _coerce_optional_date(rec.get("start_date"))
        end_d = _coerce_optional_date(rec.get("end_date"))
        if start_d is not None and start_d > trade_date:
            continue
        if end_d is not None and trade_date >= end_d:
            continue
        flag = rec.get("is_st")
        is_st_flag = False if _is_null(flag) else bool(flag)
        if is_st_flag or _is_st_name(rec.get("name")):
            st_ids.add(str(rec["instrument_id"]))
    return st_ids


def _load_suspended_on_date(store: DataStore, trade_date: date) -> tuple[set[str], set[str]]:
    """Return ``(suspended_by_table, actively_traded_in_daily)`` strictly for ``trade_date``."""
    suspend_df = store.read_canonical("suspend", start_date=trade_date, end_date=trade_date)
    suspended_by_table: set[str] = set()
    if not suspend_df.empty:
        for rec in suspend_df.to_dict(orient="records"):
            if _is_suspend_type(rec.get("suspend_type")):
                suspended_by_table.add(str(rec["instrument_id"]))

    daily_today = store.read_canonical("daily", start_date=trade_date, end_date=trade_date)
    actively_traded: set[str] = set()
    if not daily_today.empty:
        for rec in daily_today.to_dict(orient="records"):
            vol = rec.get("volume_shares")
            if vol is not None and not _is_null(vol) and float(vol) > 0.0:
                actively_traded.add(str(rec["instrument_id"]))

    return suspended_by_table, actively_traded


def _load_pit_adv(
    store: DataStore,
    trade_date: date,
    adv_window: int,
) -> dict[str, tuple[int, float]]:
    """Return ``{inst_id: (traded_sessions, mean_turnover_cny)}`` strictly ``<= trade_date``."""
    store.refresh_views(["daily"])
    with store.duckdb_connection() as con:
        adv_df = con.execute(
            """
            WITH ranked AS (
                SELECT
                    instrument_id,
                    turnover_cny,
                    ROW_NUMBER() OVER (
                        PARTITION BY instrument_id
                        ORDER BY trade_date DESC
                    ) AS rn
                FROM daily
                WHERE trade_date <= ?
                  AND volume_shares IS NOT NULL
                  AND volume_shares > 0
                  AND turnover_cny IS NOT NULL
                  AND isfinite(turnover_cny)
            )
            SELECT
                instrument_id,
                COUNT(*) AS traded_cnt,
                AVG(turnover_cny) AS adv_cny
            FROM ranked
            WHERE rn <= ?
            GROUP BY instrument_id
            """,
            [trade_date, adv_window],
        ).fetchdf()

    result: dict[str, tuple[int, float]] = {}
    if not adv_df.empty:
        for rec in adv_df.to_dict(orient="records"):
            inst_id = str(rec["instrument_id"])
            cnt = int(rec["traded_cnt"])
            avg_val = float(rec["adv_cny"])
            result[inst_id] = (cnt, avg_val)
    return result


def _load_pit_industry_map(
    store: DataStore,
    trade_date: date,
) -> dict[str, tuple[str | None, str | None]]:
    """Return ``{instrument_id: (industry_l1, pit_quality)}`` active on ``trade_date``.

    Exact PIT intervals use half-open ``[effective_from, effective_to)`` (``effective_to is None``
    means ongoing). Fallback rows with ``effective_from is None`` (e.g.
    ``current_snapshot_approx``) match only when no exact PIT interval is active on ``trade_date``.
    """
    ind_df = store.read_canonical("industry_map")
    if ind_df.empty:
        return {}

    # Candidate priority per instrument:
    # (is_exact_int, effective_from_ord, industry_l1, pit_quality)
    best: dict[str, tuple[int, int, str, str | None]] = {}
    for rec in ind_df.to_dict(orient="records"):
        eff_from = _coerce_optional_date(rec.get("effective_from"))
        eff_to = _coerce_optional_date(rec.get("effective_to"))
        if eff_from is not None and eff_from > trade_date:
            continue
        if eff_to is not None and trade_date >= eff_to:
            continue

        inst_id = str(rec["instrument_id"])
        ind_val = None if _is_null(rec.get("industry_l1")) else str(rec["industry_l1"]).strip()
        if not ind_val:
            continue
        pq_val = None if _is_null(rec.get("pit_quality")) else str(rec["pit_quality"]).strip()

        is_exact = 1 if eff_from is not None else 0
        from_ord = eff_from.toordinal() if eff_from is not None else 0
        candidate = (is_exact, from_ord, ind_val, pq_val)

        prev = best.get(inst_id)
        if prev is None:
            best[inst_id] = candidate
            continue

        # Prefer exact PIT over snapshot; then later effective_from; then deterministic industry_l1.
        if (candidate[0], candidate[1]) > (prev[0], prev[1]) or (
            (candidate[0], candidate[1]) == (prev[0], prev[1]) and candidate[2] < prev[2]
        ):
            best[inst_id] = candidate

    return {inst_id: (vals[2], vals[3]) for inst_id, vals in best.items()}


def _empty_universe_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "instrument_id": pd.Series([], dtype="object"),
            "in_research": pd.Series([], dtype="bool"),
            "in_tradable": pd.Series([], dtype="bool"),
            "exclude_reasons": pd.Series([], dtype="object"),
            "board": pd.Series([], dtype="object"),
            "industry_l1": pd.Series([], dtype="object"),
            "industry_pit_quality": pd.Series([], dtype="object"),
            "adv_20_cny": pd.Series([], dtype="float64"),
            "listed_sessions": pd.Series([], dtype="object"),
        },
        columns=UNIVERSE_COLUMNS,
    )


def build_universe(
    store: DataStore,
    trade_date: date,
    policy: UniversePolicy | None = None,
    *,
    calendar: TradingCalendar | None = None,
) -> pd.DataFrame:
    """Build PIT research & tradable universe for a single open trading date ``trade_date``.

    Reads strictly data visible on or before ``trade_date`` (zero lookahead).
    """
    _validate_trade_date(trade_date)
    active_policy = policy if policy is not None else UniversePolicy()
    cal = _resolve_calendar(store, calendar)

    if not cal.is_open(trade_date):
        raise QuantError(
            code=CFG_INVALID,
            message=f"trade_date {trade_date.isoformat()} is not an open trading day",
            details={"trade_date": trade_date.isoformat()},
        )

    stock_basic = store.read_canonical("stock_basic")
    if stock_basic.empty:
        return _empty_universe_df()

    st_ids = _load_pit_st_set(store, trade_date)
    suspended_by_table, actively_traded = _load_suspended_on_date(store, trade_date)
    adv_by_inst = _load_pit_adv(store, trade_date, active_policy.adv_window)
    industry_by_inst = _load_pit_industry_map(store, trade_date)
    excluded_boards = frozenset(active_policy.exclude_boards)

    rows: list[dict[str, Any]] = []
    for rec in stock_basic.to_dict(orient="records"):
        list_d = _coerce_optional_date(rec.get("list_date"))
        if list_d is None or list_d > trade_date:
            continue

        inst_id = str(rec["instrument_id"])
        delist_d = _coerce_optional_date(rec.get("delist_date"))
        board_val = None if _is_null(rec.get("board")) else str(rec["board"]).strip().lower()
        industry_l1, industry_pit_quality = industry_by_inst.get(inst_id, (None, None))

        in_research = delist_d is None or delist_d > trade_date
        if not in_research:
            rows.append(
                {
                    "instrument_id": inst_id,
                    "in_research": False,
                    "in_tradable": False,
                    "exclude_reasons": (EXCLUDE_DELISTED,),
                    "board": board_val,
                    "industry_l1": industry_l1,
                    "industry_pit_quality": industry_pit_quality,
                    "adv_20_cny": float("nan"),
                    "listed_sessions": None,
                }
            )
            continue

        listed_sessions = len(cal.range(list_d, trade_date))
        adv_entry = adv_by_inst.get(inst_id)
        adv_20_cny: float
        if adv_entry is not None and (
            adv_entry[0] >= active_policy.adv_window
            or (not active_policy.require_full_adv_window and adv_entry[0] > 0)
        ):
            adv_20_cny = adv_entry[1]
        else:
            adv_20_cny = float("nan")

        reasons: list[str] = []
        if inst_id in st_ids:
            reasons.append(EXCLUDE_ST)
        if inst_id in suspended_by_table or inst_id not in actively_traded:
            reasons.append(EXCLUDE_SUSPENDED)
        if (
            active_policy.min_listed_sessions > 0
            and listed_sessions < active_policy.min_listed_sessions
        ):
            reasons.append(EXCLUDE_NEW_LISTING)
        if active_policy.min_adv_cny > 0.0:
            if math.isnan(adv_20_cny):
                reasons.append(EXCLUDE_INSUFFICIENT_ADV)
            elif adv_20_cny < active_policy.min_adv_cny:
                reasons.append(EXCLUDE_LOW_ADV)
        if board_val is not None and board_val in excluded_boards:
            reasons.append(EXCLUDE_BOARD)

        rows.append(
            {
                "instrument_id": inst_id,
                "in_research": True,
                "in_tradable": len(reasons) == 0,
                "exclude_reasons": tuple(reasons),
                "board": board_val,
                "industry_l1": industry_l1,
                "industry_pit_quality": industry_pit_quality,
                "adv_20_cny": adv_20_cny,
                "listed_sessions": listed_sessions,
            }
        )

    if not rows:
        return _empty_universe_df()

    df = pd.DataFrame(rows, columns=UNIVERSE_COLUMNS)
    df = df.sort_values("instrument_id", ascending=True, kind="mergesort").reset_index(drop=True)
    return df


__all__ = [
    "EXCLUDE_BOARD",
    "EXCLUDE_DELISTED",
    "EXCLUDE_INSUFFICIENT_ADV",
    "EXCLUDE_LOW_ADV",
    "EXCLUDE_NEW_LISTING",
    "EXCLUDE_ST",
    "EXCLUDE_SUSPENDED",
    "UNIVERSE_COLUMNS",
    "UniversePolicy",
    "build_universe",
]
