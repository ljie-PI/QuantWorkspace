"""Read-only Industry Cross-Section & Drilldown queries (Tab 3) using in-memory DuckDB.

Hard invariants:
- Never instantiate ``DataStore`` or open/attach ``qw.duckdb``.
- Always execute inside ``canonical_read_guard`` with a short-lived ``:memory:`` DuckDB.
- Single-day slicing & PIT aggregations are pushed down into DuckDB SQL to meet the
  <1.0s p95 benchmark target on 5,200 instruments + 873k ``financial_pit`` rows.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Final, Literal

import duckdb

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.data._pit_helpers import coerce_optional_date, is_null, to_finite_float, validate_date
from qw.data.financial_pit_policy import validate_financial_update_flag_arrow_type
from qw.data.store import CANONICAL_SPECS

UNCLASSIFIED_INDUSTRY: Final[str] = "未分类"
DrilldownYMode = Literal["price", "roe"]
DrilldownXMetric = Literal["pe_ttm", "pb"]
DrilldownColorBy = Literal["board", "st"]
UniverseSource = Literal["stock_basic", "observed_fallback", "none"]

MAX_DRILLDOWN_PAGE_SIZE: Final[int] = 100
ALLOWED_UI_PAGE_SIZES: Final[tuple[int, ...]] = (50, 100)

INDUSTRY_DETAIL_SORT_WHITELIST: Final[frozenset[str]] = frozenset(
    {
        "instrument_id",
        "board",
        "is_st",
        "bar_status",
        "raw_close",
        "price_change_ratio",
        "latest_roe",
        "pe_ttm",
        "pb",
        "circ_mv_cny",
        "turnover_rate",
        "volume_shares",
    }
)

_PYTHON_WHITESPACE_CODEPOINTS: Final[tuple[int, ...]] = tuple(
    cp for cp in range(0x110000) if chr(cp).isspace()
)
_DUCKDB_WHITESPACE_SQL: Final[str] = " || ".join(
    f"chr({cp})" for cp in _PYTHON_WHITESPACE_CODEPOINTS
)
_RESUMPTION_UPPER_SQL: Final[str] = "('R', 'RESUME', 'RESUMED', '复牌')"
_FINANCIAL_PIT_LEGACY_OPTIONAL_COLUMNS: Final[frozenset[str]] = frozenset({"report_type"})

_CROSS_SECTION_TABLES: Final[tuple[str, ...]] = (
    "trade_cal",
    "stock_basic",
    "industry_map",
    "daily",
    "daily_basic",
    "stk_limit",
    "suspend",
)

_DRILLDOWN_TABLES: Final[tuple[str, ...]] = (
    "trade_cal",
    "stock_basic",
    "industry_map",
    "namechange",
    "daily",
    "daily_basic",
    "stk_limit",
    "suspend",
    "financial_pit",
)


@dataclass(frozen=True)
class IndustrySummaryRow:
    """Single-day cross-section summary row for one industry (or ``未分类``)."""

    industry_l1: str
    stock_count: int
    traded_count: int
    total_circ_mv_cny: float | None
    median_pe_ttm: float | None
    median_pb: float | None
    limit_up_touches: int | None
    limit_down_touches: int | None
    confirmed_suspended_count: int | None
    zero_volume_count: int
    pit_exact_count: int | None
    approx_count: int | None
    pit_quality_label: str


@dataclass(frozen=True)
class IndustryCrossSectionResult:
    """Complete read-only payload for the Industry Cross-Section summary (Tab 3)."""

    data_dir: Path
    store_state: Literal["missing_root", "missing_canonical", "ready"]
    trade_date: date | None
    calendar_complete: bool
    universe_complete: bool
    universe_source: UniverseSource
    total_listed_count: int
    has_industry_map: bool
    has_daily_basic: bool
    has_stk_limit: bool
    has_suspend: bool
    pit_exact_count: int | None
    approx_count: int | None
    unclassified_count: int
    industries: tuple[IndustrySummaryRow, ...]
    available_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class IndustryBubblePoint:
    """One plottable scatter bubble in an industry drilldown."""

    instrument_id: str
    board: str | None
    is_st: bool | None
    st_name: str | None
    x_value: float
    y_value: float
    circ_mv_cny: float
    pe_ttm: float | None
    pb: float | None
    price_change_ratio: float | None
    latest_roe: float | None
    roe_report_period: int | None
    roe_report_period_end: date | None
    roe_effective_date: date | None
    roe_update_flag: int | None
    bar_status: Literal["traded", "suspended", "zero_volume", "missing_bar"]


@dataclass(frozen=True)
class IndustryDetailRow:
    """One instrument row in the paginated industry drilldown detail table."""

    instrument_id: str
    symbol: str | None
    exchange: str | None
    board: str | None
    industry_l1: str
    industry_pit_quality: str | None
    is_st: bool | None
    st_name: str | None
    bar_status: Literal["traded", "suspended", "zero_volume", "missing_bar"]
    is_explicit_suspend: bool
    is_resumption: bool
    raw_close: float | None
    raw_pre_close: float | None
    price_change_ratio: float | None
    touched_up_limit: bool | None
    touched_down_limit: bool | None
    latest_roe: float | None
    roe_report_period: int | None
    roe_report_period_end: date | None
    roe_ann_date: date | None
    roe_effective_date: date | None
    roe_update_flag: int | None
    pe_ttm: float | None
    pb: float | None
    circ_mv_cny: float | None
    turnover_rate: float | None
    volume_shares: int | None
    has_valid_bubble_coords: bool


@dataclass(frozen=True)
class IndustryDrilldownResult:
    """Complete read-only payload for one industry's bubble + paginated detail drilldown."""

    data_dir: Path
    store_state: Literal["missing_root", "missing_canonical", "ready"]
    trade_date: date | None
    industry_l1: str
    y_mode: DrilldownYMode
    x_metric: DrilldownXMetric
    color_by: DrilldownColorBy
    sort_by: str
    descending: bool
    page: int
    page_size: int
    total_rows: int
    calendar_complete: bool
    universe_complete: bool
    has_industry_map: bool
    has_daily_basic: bool
    has_namechange: bool
    has_financial_pit: bool
    has_suspend: bool
    omitted_bubble_count: int
    bubbles: tuple[IndustryBubblePoint, ...]
    rows: tuple[IndustryDetailRow, ...]
    available_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    warnings: tuple[str, ...]


def _coerce_bar_status(raw: object) -> Literal["traded", "suspended", "zero_volume", "missing_bar"]:
    text = str(raw)
    if text == "traded":
        return "traded"
    if text == "suspended":
        return "suspended"
    if text == "zero_volume":
        return "zero_volume"
    return "missing_bar"


def _format_pit_quality_label(
    *,
    industry_l1: str,
    has_industry_map: bool,
    pit_exact: int | None,
    approx: int | None,
) -> str:
    if not has_industry_map:
        return "缺 industry_map"
    if industry_l1 == UNCLASSIFIED_INDUSTRY:
        return "未分类"
    exact_n = pit_exact or 0
    approx_n = approx or 0
    if exact_n > 0 and approx_n == 0:
        return "pit_exact"
    if approx_n > 0 and exact_n == 0:
        return "近似 (current_snapshot_approx)"
    if exact_n > 0 and approx_n > 0:
        return f"混合 (exact:{exact_n} / 近似:{approx_n})"
    return "未分类"


def _resolve_cross_section_date(
    con: duckdb.DuckDBPyConnection,
    *,
    trade_date: date | None,
    has_daily: bool,
    open_dates: list[date],
    today_sh: date,
    warnings: list[str],
) -> tuple[date | None, bool]:
    """Resolve the cross-section date strictly per §3.2 rules."""
    calendar_complete = bool(open_dates)
    if trade_date is not None:
        if not calendar_complete:
            warnings.append(
                "trade_cal 缺失或无开市日：无法核实所选截面日是否为开市日，日历基线不完整。"
            )
        elif trade_date not in set(open_dates):
            warnings.append(
                f"所选截面日 {trade_date.isoformat()} 在去重 trade_cal 中并非开市日。"
            )
        if not has_daily:
            warnings.append("daily 表缺失：截面行情与成交量数据不可用。")
        return trade_date, calendar_complete

    if not has_daily:
        warnings.append("daily 表缺失：无法确定默认行业截面日。")
        return None, calendar_complete

    if calendar_complete:
        row = con.execute(
            """
            SELECT MAX(d.trade_date)
            FROM daily d
            INNER JOIN trade_cal_dedup c ON d.trade_date = c.trade_date
            WHERE c.is_open = TRUE
              AND d.trade_date <= ?
            """,
            [today_sh],
        ).fetchone()
        resolved = coerce_optional_date(row[0]) if row is not None else None
        if resolved is None:
            warnings.append("daily 中无任何匹配去重开市日（且不晚于上海今日）的行情记录。")
        return resolved, True

    row = con.execute(
        "SELECT MAX(trade_date) FROM daily WHERE trade_date <= ?",
        [today_sh],
    ).fetchone()
    resolved = coerce_optional_date(row[0]) if row is not None else None
    warnings.append("trade_cal 缺失或无开市日：已回退至 daily 最新非未来日期，日历基线不完整。")
    return resolved, False


def _materialize_universe_and_industry(
    con: duckdb.DuckDBPyConnection,
    *,
    cross_date: date,
    has_stock_basic: bool,
    has_industry_map: bool,
    warnings: list[str],
) -> tuple[bool, UniverseSource]:
    """Materialize ``cs_universe`` and ``cs_industry`` temp tables for ``cross_date``."""
    # Single-day daily & suspend slices needed for observed fallback if stock_basic is empty.
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE cs_daily_day AS
        SELECT
            instrument_id,
            CASE WHEN isfinite(CAST(high AS DOUBLE)) THEN CAST(high AS DOUBLE) END AS raw_high,
            CASE WHEN isfinite(CAST(low AS DOUBLE)) THEN CAST(low AS DOUBLE) END AS raw_low,
            CASE WHEN isfinite(CAST(close AS DOUBLE)) THEN CAST(close AS DOUBLE) END AS raw_close,
            CASE
                WHEN isfinite(CAST(pre_close AS DOUBLE)) THEN CAST(pre_close AS DOUBLE)
            END AS raw_pre_close,
            CAST(volume_shares AS BIGINT) AS volume_shares
        FROM (
            SELECT
                instrument_id,
                high,
                low,
                close,
                pre_close,
                volume_shares,
                ROW_NUMBER() OVER (
                    PARTITION BY instrument_id
                    ORDER BY source ASC NULLS LAST
                ) AS _rn
            FROM daily
            WHERE trade_date = ?
              AND instrument_id IS NOT NULL
        )
        WHERE _rn = 1
        """,
        [cross_date],
    )

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE cs_suspend_day AS
        SELECT
            instrument_id,
            BOOL_OR(
                suspend_type IS NULL
                OR trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}) = ''
                OR upper(trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}))
                    NOT IN {_RESUMPTION_UPPER_SQL}
            ) AS is_explicit_suspend,
            BOOL_OR(
                suspend_type IS NOT NULL
                AND upper(trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}))
                    IN {_RESUMPTION_UPPER_SQL}
            ) AS is_resumption
        FROM suspend
        WHERE trade_date = ?
          AND instrument_id IS NOT NULL
        GROUP BY instrument_id
        """,
        [cross_date],
    )

    sb_count_row = (
        con.execute("SELECT COUNT(*) FROM stock_basic WHERE instrument_id IS NOT NULL").fetchone()
        if has_stock_basic
        else None
    )
    sb_has_rows = bool(sb_count_row and sb_count_row[0] and int(sb_count_row[0]) > 0)

    if sb_has_rows:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_universe AS
            SELECT instrument_id, symbol, exchange, board
            FROM (
                SELECT
                    instrument_id,
                    symbol,
                    exchange,
                    board,
                    list_date,
                    delist_date,
                    ROW_NUMBER() OVER (
                        PARTITION BY instrument_id
                        ORDER BY list_date ASC NULLS LAST
                    ) AS _rn
                FROM stock_basic
                WHERE instrument_id IS NOT NULL
            )
            WHERE _rn = 1
              AND list_date IS NOT NULL
              AND list_date <= ?
              AND (delist_date IS NULL OR ? < delist_date)
            """,
            [cross_date, cross_date],
        )
        universe_complete = True
        universe_source: UniverseSource = "stock_basic"
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_universe AS
            SELECT
                instrument_id,
                CAST(NULL AS VARCHAR) AS symbol,
                CAST(NULL AS VARCHAR) AS exchange,
                CAST(NULL AS VARCHAR) AS board
            FROM (
                SELECT instrument_id FROM cs_daily_day
                UNION
                SELECT instrument_id FROM cs_suspend_day WHERE is_explicit_suspend = TRUE
            )
            """
        )
        universe_complete = False
        universe_source = "observed_fallback"
        warnings.append(
            "stock_basic 缺失或为空：已回退至当日观测标的（非完整在市基数，不伪造全市场 0 值）。"
        )

    # PIT industry mapping: half-open [effective_from, effective_to), exclude NULL/blank
    # industry_l1 first, deterministic 6-level tie-breaking so each instrument maps to <= 1 row.
    if has_industry_map:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE cs_industry AS
            SELECT
                instrument_id,
                clean_industry AS industry_l1,
                clean_pq AS industry_pit_quality
            FROM (
                SELECT
                    instrument_id,
                    clean_industry,
                    clean_pq,
                    ROW_NUMBER() OVER (
                        PARTITION BY instrument_id
                        ORDER BY
                            CASE WHEN clean_pq = 'pit_exact' THEN 0 ELSE 1 END ASC,
                            CASE WHEN effective_from IS NOT NULL THEN 0 ELSE 1 END ASC,
                            effective_from DESC NULLS LAST,
                            clean_industry ASC,
                            clean_pq ASC NULLS LAST,
                            clean_source ASC NULLS LAST
                    ) AS _rn
                FROM (
                    SELECT
                        instrument_id,
                        trim(CAST(industry_l1 AS VARCHAR), {_DUCKDB_WHITESPACE_SQL})
                            AS clean_industry,
                        NULLIF(trim(CAST(pit_quality AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}), '')
                            AS clean_pq,
                        NULLIF(trim(CAST(source AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}), '')
                            AS clean_source,
                        effective_from,
                        effective_to
                    FROM industry_map
                    WHERE instrument_id IS NOT NULL
                      AND industry_l1 IS NOT NULL
                      AND (effective_from IS NULL OR effective_from <= ?)
                      AND (effective_to IS NULL OR ? < effective_to)
                )
                WHERE clean_industry <> ''
            )
            WHERE _rn = 1
            """,
            [cross_date, cross_date],
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_industry AS
            SELECT
                CAST(NULL AS VARCHAR) AS instrument_id,
                CAST(NULL AS VARCHAR) AS industry_l1,
                CAST(NULL AS VARCHAR) AS industry_pit_quality
            WHERE FALSE
            """
        )
        warnings.append("industry_map 表缺失：全部在市标的归入“未分类”（不伪造历史行业归属）。")

    return universe_complete, universe_source


def _materialize_daily_basic_and_limit(
    con: duckdb.DuckDBPyConnection,
    *,
    cross_date: date,
    has_daily_basic: bool,
    has_stk_limit: bool,
    target_table: str | None = None,
) -> None:
    """Materialize single-day ``cs_basic_day`` and ``cs_limit_day`` slices."""
    filter_sql = (
        f" AND instrument_id IN (SELECT instrument_id FROM {target_table})"
        if target_table is not None
        else ""
    )

    if has_daily_basic:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE cs_basic_day AS
            SELECT
                instrument_id,
                CASE WHEN isfinite(CAST(pe_ttm AS DOUBLE)) THEN CAST(pe_ttm AS DOUBLE) END
                    AS pe_ttm,
                CASE WHEN isfinite(CAST(pb AS DOUBLE)) THEN CAST(pb AS DOUBLE) END AS pb,
                CASE
                    WHEN isfinite(CAST(circ_mv_cny AS DOUBLE)) THEN CAST(circ_mv_cny AS DOUBLE)
                END AS circ_mv_cny,
                CASE
                    WHEN isfinite(CAST(turnover_rate AS DOUBLE)) THEN CAST(turnover_rate AS DOUBLE)
                END AS turnover_rate
            FROM (
                SELECT
                    instrument_id,
                    pe_ttm,
                    pb,
                    circ_mv_cny,
                    turnover_rate,
                    ROW_NUMBER() OVER (
                        PARTITION BY instrument_id
                        ORDER BY source ASC NULLS LAST
                    ) AS _rn
                FROM daily_basic
                WHERE trade_date = ?
                  AND instrument_id IS NOT NULL
                  {filter_sql}
            )
            WHERE _rn = 1
            """,
            [cross_date],
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_basic_day AS
            SELECT
                CAST(NULL AS VARCHAR) AS instrument_id,
                CAST(NULL AS DOUBLE) AS pe_ttm,
                CAST(NULL AS DOUBLE) AS pb,
                CAST(NULL AS DOUBLE) AS circ_mv_cny,
                CAST(NULL AS DOUBLE) AS turnover_rate
            WHERE FALSE
            """
        )

    if has_stk_limit:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE cs_limit_day AS
            SELECT
                instrument_id,
                CASE
                    WHEN isfinite(CAST(up_limit AS DOUBLE)) AND CAST(up_limit AS DOUBLE) > 0
                    THEN CAST(up_limit AS DOUBLE)
                END AS up_limit,
                CASE
                    WHEN isfinite(CAST(down_limit AS DOUBLE)) AND CAST(down_limit AS DOUBLE) > 0
                    THEN CAST(down_limit AS DOUBLE)
                END AS down_limit
            FROM (
                SELECT
                    instrument_id,
                    up_limit,
                    down_limit,
                    ROW_NUMBER() OVER (
                        PARTITION BY instrument_id
                        ORDER BY source ASC NULLS LAST
                    ) AS _rn
                FROM stk_limit
                WHERE trade_date = ?
                  AND instrument_id IS NOT NULL
                  {filter_sql}
            )
            WHERE _rn = 1
            """,
            [cross_date],
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_limit_day AS
            SELECT
                CAST(NULL AS VARCHAR) AS instrument_id,
                CAST(NULL AS DOUBLE) AS up_limit,
                CAST(NULL AS DOUBLE) AS down_limit
            WHERE FALSE
            """
        )


def _materialize_latest_verified_roe(
    con: duckdb.DuckDBPyConnection,
    canonical_dir: Path,
    *,
    cross_date: date,
    open_dates: list[date],
    warnings: list[str],
) -> bool:
    """Compute latest verified visible ``roe_wa`` per instrument in ``cs_target`` inside DuckDB.

    Only verified ``+1`` open-session ``effective_date <= cross_date`` rows are eligible
    (pre-calendar legacy disclosures are NEVER treated as verified industry ROE).
    Selection priority: ``report_period_end DESC, effective_date DESC, update_flag DESC,
    ann_date DESC, report_type priority (4>1>5) DESC``.
    """
    from qw.viz.queries import (
        _read_parquet_schema_strict,
        _sql_quote_path,
        enumerate_canonical_files,
    )

    files = enumerate_canonical_files(canonical_dir, "financial_pit")
    if not files:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_roe AS
            SELECT
                CAST(NULL AS VARCHAR) AS instrument_id,
                CAST(NULL AS DOUBLE) AS latest_roe,
                CAST(NULL AS INTEGER) AS roe_report_period,
                CAST(NULL AS DATE) AS roe_report_period_end,
                CAST(NULL AS DATE) AS roe_ann_date,
                CAST(NULL AS DATE) AS roe_effective_date,
                CAST(NULL AS BIGINT) AS roe_update_flag
            WHERE FALSE
            """
        )
        warnings.append("financial_pit 表缺失：最新可见 ROE 不可用。")
        return False

    if not open_dates:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_roe AS
            SELECT
                CAST(NULL AS VARCHAR) AS instrument_id,
                CAST(NULL AS DOUBLE) AS latest_roe,
                CAST(NULL AS INTEGER) AS roe_report_period,
                CAST(NULL AS DATE) AS roe_report_period_end,
                CAST(NULL AS DATE) AS roe_ann_date,
                CAST(NULL AS DATE) AS roe_effective_date,
                CAST(NULL AS BIGINT) AS roe_update_flag
            WHERE FALSE
            """
        )
        warnings.append(
            "trade_cal 缺失或无开市日：无法核实财报披露 +1 开市日生效日，最新 ROE 全部留空。"
        )
        return True

    spec = CANONICAL_SPECS["financial_pit"]
    required_cols = [
        name for name in spec.schema.names if name not in _FINANCIAL_PIT_LEGACY_OPTIONAL_COLUMNS
    ]

    participating_selects: list[str] = []
    params: list[Any] = []
    for path in files:
        schema = _read_parquet_schema_strict("financial_pit", path)
        present = set(schema.names)
        missing_probe = [
            col for col in ("field", "instrument_id", "ann_date") if col not in present
        ]
        if missing_probe:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical financial_pit Parquet {path} is missing required column(s): "
                    f"{', '.join(missing_probe)}"
                ),
                details={
                    "dataset": "financial_pit",
                    "path": str(path),
                    "missing_columns": missing_probe,
                },
            )

        quoted = _sql_quote_path(path)
        hit = con.execute(
            f"""
            SELECT 1
            FROM read_parquet({quoted})
            WHERE field = 'roe_wa'
              AND instrument_id IN (SELECT instrument_id FROM cs_target)
              AND ann_date IS NOT NULL
              AND ann_date <= ?
            LIMIT 1
            """,
            [cross_date],
        ).fetchone()
        if hit is None:
            continue

        missing = [col for col in required_cols if col not in present]
        if missing:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical financial_pit Parquet {path} is missing required column(s): "
                    f"{', '.join(missing)}"
                ),
                details={
                    "dataset": "financial_pit",
                    "path": str(path),
                    "missing_columns": missing,
                },
            )

        uflag_field = schema.field("update_flag") if "update_flag" in present else None
        validate_financial_update_flag_arrow_type(
            uflag_field.type if uflag_field is not None else None,
            path=path,
        )

        report_type_expr = (
            "COALESCE(CAST(report_type AS VARCHAR), '1') AS report_type"
            if "report_type" in present
            else "CAST('1' AS VARCHAR) AS report_type"
        )
        # Cast update_flag to HUGEINT (INT128) so uint64 values > INT64_MAX never throw raw
        # duckdb.ConversionException and instead fail domain validation with DATA_QUALITY_BLOCKER.
        participating_selects.append(
            "SELECT "
            "CAST(instrument_id AS VARCHAR) AS instrument_id, "
            "CAST(report_period_end AS DATE) AS report_period_end, "
            "CAST(report_period AS INTEGER) AS report_period, "
            "CAST(ann_date AS DATE) AS ann_date, "
            "CAST(update_flag AS HUGEINT) AS update_flag, "
            f"{report_type_expr}, "
            "CAST(value AS DOUBLE) AS value "
            f"FROM read_parquet({quoted}) "
            "WHERE field = 'roe_wa' "
            "  AND instrument_id IN (SELECT instrument_id FROM cs_target) "
            "  AND ann_date IS NOT NULL "
            "  AND ann_date <= ?"
        )
        params.append(cross_date)

    if not participating_selects:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE cs_roe AS
            SELECT
                CAST(NULL AS VARCHAR) AS instrument_id,
                CAST(NULL AS DOUBLE) AS latest_roe,
                CAST(NULL AS INTEGER) AS roe_report_period,
                CAST(NULL AS DATE) AS roe_report_period_end,
                CAST(NULL AS DATE) AS roe_ann_date,
                CAST(NULL AS DATE) AS roe_effective_date,
                CAST(NULL AS BIGINT) AS roe_update_flag
            WHERE FALSE
            """
        )
        return True

    union_sql = " UNION ALL ".join(participating_selects)
    con.execute(f"CREATE OR REPLACE TEMP TABLE cs_fin_raw AS {union_sql}", params)

    # Validate update_flag scalar domain {0, 1} and required period dates on participating rows.
    bad_flag = con.execute(
        """
        SELECT instrument_id, report_period, ann_date, update_flag
        FROM cs_fin_raw
        WHERE update_flag IS NULL OR update_flag NOT IN (0, 1)
        LIMIT 1
        """
    ).fetchone()
    if bad_flag is not None:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"invalid financial_pit.update_flag {bad_flag[3]!r} for {bad_flag[0]} "
                f"(report_period={bad_flag[1]}, ann_date={bad_flag[2]}); expected 0 or 1"
            ),
            details={
                "instrument_id": str(bad_flag[0]),
                "report_period": bad_flag[1],
                "ann_date": str(bad_flag[2]),
                "update_flag": repr(bad_flag[3]),
            },
        )

    bad_period = con.execute(
        """
        SELECT instrument_id
        FROM cs_fin_raw
        WHERE report_period IS NULL OR report_period_end IS NULL
        LIMIT 1
        """
    ).fetchone()
    if bad_period is not None:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"financial_pit roe_wa row for {bad_period[0]} has NULL "
                "report_period or report_period_end"
            ),
            details={"instrument_id": str(bad_period[0]), "field": "roe_wa"},
        )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE cs_open_cal AS
        SELECT trade_date
        FROM trade_cal_dedup
        WHERE is_open = TRUE
        ORDER BY trade_date ASC
        """
    )

    earliest_open = open_dates[0]
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE cs_roe AS
        WITH shifted AS (
            SELECT
                f.instrument_id,
                f.report_period,
                f.report_period_end,
                f.ann_date,
                f.update_flag,
                f.report_type,
                f.value,
                cal.trade_date AS effective_date
            FROM cs_fin_raw f
            ASOF LEFT JOIN cs_open_cal cal
              ON f.ann_date < cal.trade_date
            WHERE f.ann_date >= ?
              AND f.value IS NOT NULL
              AND isfinite(f.value)
        ),
        visible AS (
            SELECT
                instrument_id,
                report_period,
                report_period_end,
                ann_date,
                effective_date,
                update_flag,
                report_type,
                value,
                ROW_NUMBER() OVER (
                    PARTITION BY instrument_id
                    ORDER BY
                        report_period_end DESC,
                        effective_date DESC,
                        update_flag DESC,
                        ann_date DESC,
                        CASE report_type
                            WHEN '4' THEN 3
                            WHEN '1' THEN 2
                            WHEN '5' THEN 1
                            ELSE 0
                        END DESC
                ) AS _rn
            FROM shifted
            WHERE effective_date IS NOT NULL
              AND effective_date <= ?
        )
        SELECT
            instrument_id,
            value AS latest_roe,
            report_period AS roe_report_period,
            report_period_end AS roe_report_period_end,
            ann_date AS roe_ann_date,
            effective_date AS roe_effective_date,
            CAST(update_flag AS BIGINT) AS roe_update_flag
        FROM visible
        WHERE _rn = 1
        """,
        [earliest_open, cross_date],
    )
    return True


def query_industry_cross_section(
    data_dir: Path,
    *,
    trade_date: date | None = None,
    today: date | None = None,
) -> IndustryCrossSectionResult:
    """Query the all-industry single-day cross-section summary (Tab 3)."""
    from qw.viz.queries import (
        _check_store_state,
        _register_standard_dataset,
        _register_trade_cal_dedup,
        _run_guarded_query,
        today_shanghai,
    )

    if trade_date is not None:
        validate_date(trade_date, label="trade_date")
    if today is not None:
        validate_date(today, label="today")
    today_sh = today if today is not None else today_shanghai()

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        hint = (
            f"Data directory does not exist: {root}. Run `qw data sync` first."
            if state == "missing_root"
            else f"Canonical directory does not exist: {canonical_dir}. Run `qw data sync` first."
        )
        return IndustryCrossSectionResult(
            data_dir=root,
            store_state=state,
            trade_date=trade_date,
            calendar_complete=False,
            universe_complete=False,
            universe_source="none",
            total_listed_count=0,
            has_industry_map=False,
            has_daily_basic=False,
            has_stk_limit=False,
            has_suspend=False,
            pit_exact_count=None,
            approx_count=None,
            unclassified_count=0,
            industries=(),
            available_tables=(),
            missing_tables=_CROSS_SECTION_TABLES,
            warnings=(hint,),
        )

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> IndustryCrossSectionResult:
        exists: dict[str, bool] = {
            ds: _register_standard_dataset(con, cdir, ds) for ds in _CROSS_SECTION_TABLES
        }
        available = tuple(ds for ds in _CROSS_SECTION_TABLES if exists[ds])
        missing = tuple(ds for ds in _CROSS_SECTION_TABLES if not exists[ds])
        warnings: list[str] = []

        open_dates = _register_trade_cal_dedup(con)
        cross_date, calendar_complete = _resolve_cross_section_date(
            con,
            trade_date=trade_date,
            has_daily=exists["daily"],
            open_dates=open_dates,
            today_sh=today_sh,
            warnings=warnings,
        )
        if cross_date is None:
            return IndustryCrossSectionResult(
                data_dir=root,
                store_state="ready",
                trade_date=None,
                calendar_complete=calendar_complete,
                universe_complete=False,
                universe_source="none",
                total_listed_count=0,
                has_industry_map=exists["industry_map"],
                has_daily_basic=exists["daily_basic"],
                has_stk_limit=exists["stk_limit"],
                has_suspend=exists["suspend"],
                pit_exact_count=0 if exists["industry_map"] else None,
                approx_count=0 if exists["industry_map"] else None,
                unclassified_count=0,
                industries=(),
                available_tables=available,
                missing_tables=missing,
                warnings=tuple(warnings),
            )

        if not exists["daily_basic"]:
            warnings.append("daily_basic 表缺失：流通市值与 PE/PB 中位数留空（不填充 0）。")
        if not exists["stk_limit"]:
            warnings.append("stk_limit 表缺失：涨跌停触及次数留空（不伪造 0）。")
        if not exists["suspend"]:
            warnings.append("suspend 表缺失：仅可观测零成交量 bar，不将缺失停牌表冒充 0 停牌。")

        universe_complete, universe_source = _materialize_universe_and_industry(
            con,
            cross_date=cross_date,
            has_stock_basic=exists["stock_basic"],
            has_industry_map=exists["industry_map"],
            warnings=warnings,
        )
        _materialize_daily_basic_and_limit(
            con,
            cross_date=cross_date,
            has_daily_basic=exists["daily_basic"],
            has_stk_limit=exists["stk_limit"],
            target_table=None,
        )

        raw_rows = con.execute(
            f"""
            WITH joined AS (
                SELECT
                    u.instrument_id,
                    COALESCE(ind.industry_l1, '{UNCLASSIFIED_INDUSTRY}') AS industry_l1,
                    ind.industry_l1 IS NOT NULL AS is_mapped,
                    ind.industry_pit_quality,
                    d.instrument_id IS NOT NULL AS has_bar,
                    COALESCE(s.is_explicit_suspend, FALSE) AS is_explicit_suspend,
                    (
                        d.instrument_id IS NOT NULL
                        AND d.volume_shares IS NOT NULL
                        AND d.volume_shares <= 0
                    ) AS is_zero_volume,
                    d.raw_high,
                    d.raw_low,
                    b.circ_mv_cny,
                    b.pe_ttm,
                    b.pb,
                    l.up_limit,
                    l.down_limit
                FROM cs_universe u
                LEFT JOIN cs_industry ind ON u.instrument_id = ind.instrument_id
                LEFT JOIN cs_daily_day d ON u.instrument_id = d.instrument_id
                LEFT JOIN cs_suspend_day s ON u.instrument_id = s.instrument_id
                LEFT JOIN cs_basic_day b ON u.instrument_id = b.instrument_id
                LEFT JOIN cs_limit_day l ON u.instrument_id = l.instrument_id
            ),
            flagged AS (
                SELECT
                    *,
                    (is_explicit_suspend OR is_zero_volume) AS is_confirmed_suspended
                FROM joined
            )
            SELECT
                industry_l1,
                COUNT(*) AS stock_count,
                COUNT(*) FILTER (WHERE has_bar AND NOT is_confirmed_suspended) AS traded_count,
                SUM(circ_mv_cny) FILTER (WHERE circ_mv_cny IS NOT NULL) AS total_circ_mv_cny,
                CAST(
                    MEDIAN(pe_ttm) FILTER (WHERE pe_ttm IS NOT NULL AND pe_ttm > 0)
                    AS DOUBLE
                ) AS median_pe_ttm,
                CAST(
                    MEDIAN(pb) FILTER (WHERE pb IS NOT NULL AND pb > 0)
                    AS DOUBLE
                ) AS median_pb,
                SUM(
                    CASE
                        WHEN NOT is_confirmed_suspended
                         AND up_limit IS NOT NULL
                         AND raw_high IS NOT NULL
                         AND raw_high > 0
                         AND raw_high >= up_limit
                        THEN 1 ELSE 0
                    END
                ) AS limit_up_touches,
                SUM(
                    CASE
                        WHEN NOT is_confirmed_suspended
                         AND down_limit IS NOT NULL
                         AND raw_low IS NOT NULL
                         AND raw_low > 0
                         AND raw_low <= down_limit
                        THEN 1 ELSE 0
                    END
                ) AS limit_down_touches,
                SUM(CASE WHEN is_confirmed_suspended THEN 1 ELSE 0 END)
                    AS confirmed_suspended_count,
                SUM(CASE WHEN is_zero_volume THEN 1 ELSE 0 END) AS zero_volume_count,
                SUM(
                    CASE
                        WHEN is_mapped AND industry_pit_quality = 'pit_exact' THEN 1 ELSE 0
                    END
                ) AS pit_exact_count,
                SUM(
                    CASE
                        WHEN is_mapped AND COALESCE(industry_pit_quality, '') <> 'pit_exact'
                        THEN 1 ELSE 0
                    END
                ) AS approx_count
            FROM flagged
            GROUP BY industry_l1
            ORDER BY
                CASE WHEN industry_l1 = '{UNCLASSIFIED_INDUSTRY}' THEN 1 ELSE 0 END ASC,
                industry_l1 ASC
            """
        ).fetchall()

        industries_list: list[IndustrySummaryRow] = []
        total_listed = 0
        total_pit_exact = 0
        total_approx = 0
        total_unclassified = 0

        for r in raw_rows:
            ind_name = str(r[0])
            stock_cnt = int(r[1])
            traded_cnt = int(r[2])
            circ_mv = to_finite_float(r[3]) if exists["daily_basic"] else None
            med_pe = to_finite_float(r[4]) if exists["daily_basic"] else None
            med_pb = to_finite_float(r[5]) if exists["daily_basic"] else None
            lu_cnt = int(r[6]) if exists["stk_limit"] else None
            ld_cnt = int(r[7]) if exists["stk_limit"] else None
            susp_cnt = int(r[8]) if exists["suspend"] else None
            zv_cnt = int(r[9])
            pe_cnt = int(r[10]) if exists["industry_map"] else None
            ap_cnt = int(r[11]) if exists["industry_map"] else None

            total_listed += stock_cnt
            if pe_cnt is not None:
                total_pit_exact += pe_cnt
            if ap_cnt is not None:
                total_approx += ap_cnt
            if ind_name == UNCLASSIFIED_INDUSTRY:
                total_unclassified += stock_cnt

            industries_list.append(
                IndustrySummaryRow(
                    industry_l1=ind_name,
                    stock_count=stock_cnt,
                    traded_count=traded_cnt,
                    total_circ_mv_cny=circ_mv,
                    median_pe_ttm=med_pe,
                    median_pb=med_pb,
                    limit_up_touches=lu_cnt,
                    limit_down_touches=ld_cnt,
                    confirmed_suspended_count=susp_cnt,
                    zero_volume_count=zv_cnt,
                    pit_exact_count=pe_cnt,
                    approx_count=ap_cnt,
                    pit_quality_label=_format_pit_quality_label(
                        industry_l1=ind_name,
                        has_industry_map=exists["industry_map"],
                        pit_exact=pe_cnt,
                        approx=ap_cnt,
                    ),
                )
            )

        if exists["industry_map"] and total_approx > 0:
            warnings.append(
                f"行业映射含 {total_approx} 只近似归属标的（如 AKShare current_snapshot_approx "
                "全空区间），非历史 PIT 精确真值。"
            )

        return IndustryCrossSectionResult(
            data_dir=root,
            store_state="ready",
            trade_date=cross_date,
            calendar_complete=calendar_complete,
            universe_complete=universe_complete,
            universe_source=universe_source,
            total_listed_count=total_listed,
            has_industry_map=exists["industry_map"],
            has_daily_basic=exists["daily_basic"],
            has_stk_limit=exists["stk_limit"],
            has_suspend=exists["suspend"],
            pit_exact_count=total_pit_exact if exists["industry_map"] else None,
            approx_count=total_approx if exists["industry_map"] else None,
            unclassified_count=total_unclassified,
            industries=tuple(industries_list),
            available_tables=available,
            missing_tables=missing,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)


def query_industry_drilldown(
    data_dir: Path,
    industry_l1: str,
    *,
    trade_date: date | None = None,
    y_mode: DrilldownYMode = "price",
    x_metric: DrilldownXMetric = "pe_ttm",
    color_by: DrilldownColorBy = "board",
    sort_by: str = "circ_mv_cny",
    descending: bool = True,
    page: int = 1,
    page_size: int = 50,
    today: date | None = None,
) -> IndustryDrilldownResult:
    """Query one industry's bubble points and paginated detail table (Tab 3 drilldown)."""
    from qw.viz.queries import (
        _check_store_state,
        _derive_symbol_exchange,
        _register_standard_dataset,
        _register_trade_cal_dedup,
        _run_guarded_query,
        enumerate_canonical_files,
        today_shanghai,
    )

    clean_industry = industry_l1.strip()
    if not clean_industry:
        raise QuantError(
            code=CFG_INVALID,
            message="industry_l1 must not be empty",
            details={"industry_l1": repr(industry_l1)},
        )
    if y_mode not in ("price", "roe"):
        raise QuantError(
            code=CFG_INVALID,
            message=f"y_mode must be 'price' or 'roe', got {y_mode!r}",
            details={"y_mode": repr(y_mode)},
        )
    if x_metric not in ("pe_ttm", "pb"):
        raise QuantError(
            code=CFG_INVALID,
            message=f"x_metric must be 'pe_ttm' or 'pb', got {x_metric!r}",
            details={"x_metric": repr(x_metric)},
        )
    if color_by not in ("board", "st"):
        raise QuantError(
            code=CFG_INVALID,
            message=f"color_by must be 'board' or 'st', got {color_by!r}",
            details={"color_by": repr(color_by)},
        )
    if sort_by not in INDUSTRY_DETAIL_SORT_WHITELIST:
        raise QuantError(
            code=CFG_INVALID,
            message=f"unsupported industry drilldown sort column: {sort_by!r}",
            details={
                "sort_by": repr(sort_by),
                "allowed": sorted(INDUSTRY_DETAIL_SORT_WHITELIST),
            },
        )
    if isinstance(page, bool) or not isinstance(page, int) or page < 1:
        raise QuantError(
            code=CFG_INVALID,
            message=f"page must be an integer >= 1, got {page!r}",
            details={"page": repr(page)},
        )
    if (
        isinstance(page_size, bool)
        or not isinstance(page_size, int)
        or page_size < 1
        or page_size > MAX_DRILLDOWN_PAGE_SIZE
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"page_size must be an integer in [1, {MAX_DRILLDOWN_PAGE_SIZE}], "
                f"got {page_size!r}"
            ),
            details={"page_size": repr(page_size)},
        )
    if trade_date is not None:
        validate_date(trade_date, label="trade_date")
    if today is not None:
        validate_date(today, label="today")
    today_sh = today if today is not None else today_shanghai()

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        hint = (
            f"Data directory does not exist: {root}. Run `qw data sync` first."
            if state == "missing_root"
            else f"Canonical directory does not exist: {canonical_dir}. Run `qw data sync` first."
        )
        return IndustryDrilldownResult(
            data_dir=root,
            store_state=state,
            trade_date=trade_date,
            industry_l1=clean_industry,
            y_mode=y_mode,
            x_metric=x_metric,
            color_by=color_by,
            sort_by=sort_by,
            descending=descending,
            page=page,
            page_size=page_size,
            total_rows=0,
            calendar_complete=False,
            universe_complete=False,
            has_industry_map=False,
            has_daily_basic=False,
            has_namechange=False,
            has_financial_pit=False,
            has_suspend=False,
            omitted_bubble_count=0,
            bubbles=(),
            rows=(),
            available_tables=(),
            missing_tables=_DRILLDOWN_TABLES,
            warnings=(hint,),
        )

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> IndustryDrilldownResult:
        non_fin_tables = tuple(ds for ds in _DRILLDOWN_TABLES if ds != "financial_pit")
        exists: dict[str, bool] = {
            ds: _register_standard_dataset(con, cdir, ds) for ds in non_fin_tables
        }
        has_fin_files = bool(enumerate_canonical_files(cdir, "financial_pit"))
        exists["financial_pit"] = has_fin_files
        available = tuple(ds for ds in _DRILLDOWN_TABLES if exists[ds])
        missing = tuple(ds for ds in _DRILLDOWN_TABLES if not exists[ds])
        warnings: list[str] = []

        open_dates = _register_trade_cal_dedup(con)
        cross_date, calendar_complete = _resolve_cross_section_date(
            con,
            trade_date=trade_date,
            has_daily=exists["daily"],
            open_dates=open_dates,
            today_sh=today_sh,
            warnings=warnings,
        )
        if cross_date is None:
            return IndustryDrilldownResult(
                data_dir=root,
                store_state="ready",
                trade_date=None,
                industry_l1=clean_industry,
                y_mode=y_mode,
                x_metric=x_metric,
                color_by=color_by,
                sort_by=sort_by,
                descending=descending,
                page=page,
                page_size=page_size,
                total_rows=0,
                calendar_complete=calendar_complete,
                universe_complete=False,
                has_industry_map=exists["industry_map"],
                has_daily_basic=exists["daily_basic"],
                has_namechange=exists["namechange"],
                has_financial_pit=exists["financial_pit"],
                has_suspend=exists["suspend"],
                omitted_bubble_count=0,
                bubbles=(),
                rows=(),
                available_tables=available,
                missing_tables=missing,
                warnings=tuple(warnings),
            )

        if not exists["daily_basic"]:
            warnings.append("daily_basic 表缺失：PE/PB 与流通市值气泡坐标不可用，仅展示明细。")
        if not exists["namechange"]:
            warnings.append("namechange 表缺失：历史 ST 状态未知（不伪造为非 ST）。")
        if not exists["suspend"]:
            warnings.append("suspend 表缺失：仅可观测零成交量 bar。")

        universe_complete, _ = _materialize_universe_and_industry(
            con,
            cross_date=cross_date,
            has_stock_basic=exists["stock_basic"],
            has_industry_map=exists["industry_map"],
            warnings=warnings,
        )

        # Filter to the single target industry BEFORE joining namechange / financial_pit / basic.
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE cs_target AS
            SELECT
                u.instrument_id,
                u.symbol,
                u.exchange,
                u.board,
                COALESCE(ind.industry_l1, '{UNCLASSIFIED_INDUSTRY}') AS industry_l1,
                ind.industry_pit_quality
            FROM cs_universe u
            LEFT JOIN cs_industry ind ON u.instrument_id = ind.instrument_id
            WHERE COALESCE(ind.industry_l1, '{UNCLASSIFIED_INDUSTRY}') = ?
            """,
            [clean_industry],
        )

        _materialize_daily_basic_and_limit(
            con,
            cross_date=cross_date,
            has_daily_basic=exists["daily_basic"],
            has_stk_limit=exists["stk_limit"],
            target_table="cs_target",
        )

        # Historical ST on cross_date: [start_date, end_date), latest start_date, tie -> ST=True.
        if exists["namechange"]:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE cs_st AS
                SELECT instrument_id, row_is_st AS is_st, st_name
                FROM (
                    SELECT
                        instrument_id,
                        (
                            COALESCE(is_st, FALSE)
                            OR contains(
                                upper(
                                    trim(
                                        COALESCE(CAST(name AS VARCHAR), ''),
                                        {_DUCKDB_WHITESPACE_SQL}
                                    )
                                ),
                                'ST'
                            )
                            OR contains(COALESCE(CAST(name AS VARCHAR), ''), '退')
                        ) AS row_is_st,
                        NULLIF(
                            trim(CAST(name AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}),
                            ''
                        ) AS st_name,
                        ROW_NUMBER() OVER (
                            PARTITION BY instrument_id
                            ORDER BY
                                start_date DESC,
                                CASE
                                    WHEN (
                                        COALESCE(is_st, FALSE)
                                        OR contains(
                                            upper(
                                                trim(
                                                    COALESCE(CAST(name AS VARCHAR), ''),
                                                    {_DUCKDB_WHITESPACE_SQL}
                                                )
                                            ),
                                            'ST'
                                        )
                                        OR contains(COALESCE(CAST(name AS VARCHAR), ''), '退')
                                    )
                                    THEN 1 ELSE 0
                                END DESC
                        ) AS _rn
                    FROM namechange
                    WHERE instrument_id IN (SELECT instrument_id FROM cs_target)
                      AND start_date IS NOT NULL
                      AND start_date <= ?
                      AND (end_date IS NULL OR ? < end_date)
                )
                WHERE _rn = 1
                """,
                [cross_date, cross_date],
            )
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE cs_st AS
                SELECT
                    CAST(NULL AS VARCHAR) AS instrument_id,
                    CAST(NULL AS BOOLEAN) AS is_st,
                    CAST(NULL AS VARCHAR) AS st_name
                WHERE FALSE
                """
            )

        if y_mode == "roe" or sort_by == "latest_roe":
            _materialize_latest_verified_roe(
                con,
                cdir,
                cross_date=cross_date,
                open_dates=open_dates,
                warnings=warnings,
            )
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE cs_roe AS
                SELECT
                    CAST(NULL AS VARCHAR) AS instrument_id,
                    CAST(NULL AS DOUBLE) AS latest_roe,
                    CAST(NULL AS INTEGER) AS roe_report_period,
                    CAST(NULL AS DATE) AS roe_report_period_end,
                    CAST(NULL AS DATE) AS roe_ann_date,
                    CAST(NULL AS DATE) AS roe_effective_date,
                    CAST(NULL AS BIGINT) AS roe_update_flag
                WHERE FALSE
                """
            )

        st_expr = "COALESCE(st.is_st, FALSE)" if exists["namechange"] else "CAST(NULL AS BOOLEAN)"
        limit_up_expr = (
            """
            CASE
                WHEN NOT (is_explicit_suspend OR is_zero_volume)
                 AND up_limit IS NOT NULL
                 AND raw_high IS NOT NULL
                 AND raw_high > 0
                 AND raw_high >= up_limit
                THEN TRUE ELSE FALSE
            END
            """
            if exists["stk_limit"]
            else "CAST(NULL AS BOOLEAN)"
        )
        limit_down_expr = (
            """
            CASE
                WHEN NOT (is_explicit_suspend OR is_zero_volume)
                 AND down_limit IS NOT NULL
                 AND raw_low IS NOT NULL
                 AND raw_low > 0
                 AND raw_low <= down_limit
                THEN TRUE ELSE FALSE
            END
            """
            if exists["stk_limit"]
            else "CAST(NULL AS BOOLEAN)"
        )

        x_col = "pe_ttm" if x_metric == "pe_ttm" else "pb"
        y_col = "price_change_ratio" if y_mode == "price" else "latest_roe"

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE cs_detail AS
            WITH base AS (
                SELECT
                    t.instrument_id,
                    t.symbol,
                    t.exchange,
                    t.board,
                    t.industry_l1,
                    t.industry_pit_quality,
                    {st_expr} AS is_st,
                    st.st_name,
                    d.instrument_id IS NOT NULL AS has_bar,
                    COALESCE(s.is_explicit_suspend, FALSE) AS is_explicit_suspend,
                    COALESCE(s.is_resumption, FALSE) AS is_resumption,
                    (
                        d.instrument_id IS NOT NULL
                        AND d.volume_shares IS NOT NULL
                        AND d.volume_shares <= 0
                    ) AS is_zero_volume,
                    d.raw_high,
                    d.raw_low,
                    d.raw_close,
                    d.raw_pre_close,
                    d.volume_shares,
                    CASE
                        WHEN d.raw_close IS NOT NULL AND d.raw_close > 0
                         AND d.raw_pre_close IS NOT NULL AND d.raw_pre_close > 0
                        THEN (d.raw_close / d.raw_pre_close) - 1.0
                        ELSE NULL
                    END AS price_change_ratio,
                    l.up_limit,
                    l.down_limit,
                    r.latest_roe,
                    r.roe_report_period,
                    r.roe_report_period_end,
                    r.roe_ann_date,
                    r.roe_effective_date,
                    r.roe_update_flag,
                    b.pe_ttm,
                    b.pb,
                    b.circ_mv_cny,
                    b.turnover_rate
                FROM cs_target t
                LEFT JOIN cs_daily_day d ON t.instrument_id = d.instrument_id
                LEFT JOIN cs_suspend_day s ON t.instrument_id = s.instrument_id
                LEFT JOIN cs_basic_day b ON t.instrument_id = b.instrument_id
                LEFT JOIN cs_limit_day l ON t.instrument_id = l.instrument_id
                LEFT JOIN cs_st st ON t.instrument_id = st.instrument_id
                LEFT JOIN cs_roe r ON t.instrument_id = r.instrument_id
            ),
            scored AS (
                SELECT
                    instrument_id,
                    symbol,
                    exchange,
                    board,
                    industry_l1,
                    industry_pit_quality,
                    is_st,
                    st_name,
                    CASE
                        WHEN is_explicit_suspend THEN 'suspended'
                        WHEN NOT has_bar THEN 'missing_bar'
                        WHEN is_zero_volume THEN 'zero_volume'
                        ELSE 'traded'
                    END AS bar_status,
                    is_explicit_suspend,
                    is_resumption,
                    raw_close,
                    raw_pre_close,
                    price_change_ratio,
                    {limit_up_expr} AS touched_up_limit,
                    {limit_down_expr} AS touched_down_limit,
                    latest_roe,
                    roe_report_period,
                    roe_report_period_end,
                    roe_ann_date,
                    roe_effective_date,
                    roe_update_flag,
                    pe_ttm,
                    pb,
                    circ_mv_cny,
                    turnover_rate,
                    volume_shares
                FROM base
            )
            SELECT
                *,
                (
                    {x_col} IS NOT NULL
                    AND {y_col} IS NOT NULL
                    AND circ_mv_cny IS NOT NULL
                    AND circ_mv_cny > 0
                ) AS has_valid_bubble_coords
            FROM scored
            """
        )

        total_row = con.execute("SELECT COUNT(*) FROM cs_detail").fetchone()
        total_rows = int(total_row[0]) if total_row and total_row[0] is not None else 0

        # Bubble points across the full industry (omitting rows with missing X/Y/size).
        bubble_raw = con.execute(
            f"""
            SELECT
                instrument_id,
                board,
                is_st,
                st_name,
                {x_col} AS x_val,
                {y_col} AS y_val,
                circ_mv_cny,
                pe_ttm,
                pb,
                price_change_ratio,
                latest_roe,
                roe_report_period,
                roe_report_period_end,
                roe_effective_date,
                roe_update_flag,
                bar_status
            FROM cs_detail
            WHERE has_valid_bubble_coords = TRUE
            ORDER BY circ_mv_cny DESC, instrument_id ASC
            """
        ).fetchall()

        bubbles_list: list[IndustryBubblePoint] = []
        for br in bubble_raw:
            xv = to_finite_float(br[4])
            yv = to_finite_float(br[5])
            mv = to_finite_float(br[6])
            if xv is None or yv is None or mv is None or mv <= 0.0:
                continue
            b_status = _coerce_bar_status(br[15])
            bubbles_list.append(
                IndustryBubblePoint(
                    instrument_id=str(br[0]),
                    board=None if is_null(br[1]) else str(br[1]),
                    is_st=None if is_null(br[2]) else bool(br[2]),
                    st_name=None if is_null(br[3]) else str(br[3]),
                    x_value=xv,
                    y_value=yv,
                    circ_mv_cny=mv,
                    pe_ttm=to_finite_float(br[7]),
                    pb=to_finite_float(br[8]),
                    price_change_ratio=to_finite_float(br[9]),
                    latest_roe=to_finite_float(br[10]),
                    roe_report_period=None if is_null(br[11]) else int(br[11]),
                    roe_report_period_end=coerce_optional_date(br[12]),
                    roe_effective_date=coerce_optional_date(br[13]),
                    roe_update_flag=None if is_null(br[14]) else int(br[14]),
                    bar_status=b_status,
                )
            )

        omitted_bubbles = total_rows - len(bubbles_list)

        # Paginated detail rows (strict whitelisted sort column, NULLS LAST, instrument_id ASC).
        direction = "DESC" if descending else "ASC"
        offset = (page - 1) * page_size
        detail_raw = con.execute(
            f"""
            SELECT
                instrument_id,
                symbol,
                exchange,
                board,
                industry_l1,
                industry_pit_quality,
                is_st,
                st_name,
                bar_status,
                is_explicit_suspend,
                is_resumption,
                raw_close,
                raw_pre_close,
                price_change_ratio,
                touched_up_limit,
                touched_down_limit,
                latest_roe,
                roe_report_period,
                roe_report_period_end,
                roe_ann_date,
                roe_effective_date,
                roe_update_flag,
                pe_ttm,
                pb,
                circ_mv_cny,
                turnover_rate,
                volume_shares,
                has_valid_bubble_coords
            FROM cs_detail
            ORDER BY "{sort_by}" {direction} NULLS LAST, instrument_id ASC
            LIMIT ? OFFSET ?
            """,
            [page_size, offset],
        ).fetchall()

        detail_rows: list[IndustryDetailRow] = []
        for dr in detail_raw:
            inst_id = str(dr[0])
            sym = None if is_null(dr[1]) else str(dr[1])
            exch = None if is_null(dr[2]) else str(dr[2])
            if sym is None or exch is None:
                d_sym, d_exch = _derive_symbol_exchange(inst_id)
                sym = sym or d_sym
                exch = exch or d_exch
            row_status = _coerce_bar_status(dr[8])
            detail_rows.append(
                IndustryDetailRow(
                    instrument_id=inst_id,
                    symbol=sym,
                    exchange=exch,
                    board=None if is_null(dr[3]) else str(dr[3]),
                    industry_l1=str(dr[4]),
                    industry_pit_quality=None if is_null(dr[5]) else str(dr[5]),
                    is_st=None if is_null(dr[6]) else bool(dr[6]),
                    st_name=None if is_null(dr[7]) else str(dr[7]),
                    bar_status=row_status,
                    is_explicit_suspend=bool(dr[9]),
                    is_resumption=bool(dr[10]),
                    raw_close=to_finite_float(dr[11]),
                    raw_pre_close=to_finite_float(dr[12]),
                    price_change_ratio=to_finite_float(dr[13]),
                    touched_up_limit=None if is_null(dr[14]) else bool(dr[14]),
                    touched_down_limit=None if is_null(dr[15]) else bool(dr[15]),
                    latest_roe=to_finite_float(dr[16]),
                    roe_report_period=None if is_null(dr[17]) else int(dr[17]),
                    roe_report_period_end=coerce_optional_date(dr[18]),
                    roe_ann_date=coerce_optional_date(dr[19]),
                    roe_effective_date=coerce_optional_date(dr[20]),
                    roe_update_flag=None if is_null(dr[21]) else int(dr[21]),
                    pe_ttm=to_finite_float(dr[22]),
                    pb=to_finite_float(dr[23]),
                    circ_mv_cny=to_finite_float(dr[24]),
                    turnover_rate=to_finite_float(dr[25]),
                    volume_shares=None if is_null(dr[26]) else int(dr[26]),
                    has_valid_bubble_coords=bool(dr[27]),
                )
            )

        return IndustryDrilldownResult(
            data_dir=root,
            store_state="ready",
            trade_date=cross_date,
            industry_l1=clean_industry,
            y_mode=y_mode,
            x_metric=x_metric,
            color_by=color_by,
            sort_by=sort_by,
            descending=descending,
            page=page,
            page_size=page_size,
            total_rows=total_rows,
            calendar_complete=calendar_complete,
            universe_complete=universe_complete,
            has_industry_map=exists["industry_map"],
            has_daily_basic=exists["daily_basic"],
            has_namechange=exists["namechange"],
            has_financial_pit=exists["financial_pit"],
            has_suspend=exists["suspend"],
            omitted_bubble_count=omitted_bubbles,
            bubbles=tuple(bubbles_list),
            rows=tuple(detail_rows),
            available_tables=available,
            missing_tables=missing,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)
