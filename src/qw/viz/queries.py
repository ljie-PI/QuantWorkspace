"""Read-only Parquet query engine for local visualization (in-memory DuckDB).

Hard invariants:
- Never instantiate ``DataStore`` or open/attach ``qw.duckdb``.
- Never create directories, temporary disk spill files, logs, or ``run_meta.json``.
- Always acquire ``qw.data._canonical_io.canonical_read_guard`` before enumerating
  standard published canonical Parquet files and hold it until the short-lived
  ``:memory:`` DuckDB connection is closed.
- Never import ``marimo`` or ``plotly``.
"""

from __future__ import annotations

import re
from bisect import bisect_right
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, Literal
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from duckdb.func import SPECIAL

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.data._canonical_io import canonical_read_guard
from qw.data._pit_helpers import (
    coerce_optional_date,
    is_full_day_suspended,
    is_null,
    is_suspend_type,
    to_finite_float,
    validate_date,
)
from qw.data.financial_pit_policy import (
    FINANCIAL_REPORT_TYPE_PRIORITY,
    validate_financial_update_flag_arrow_type,
    validate_financial_update_flag_scalar,
)
from qw.data.quality_evidence import (
    QUALITY_LOG_COLUMNS,
    normalize_quality_scope,
    quality_log_projection_sql,
    validate_quality_log_evidence_columns,
)
from qw.data.store import CANONICAL_SPECS

SHANGHAI_TZ: Final[ZoneInfo] = ZoneInfo("Asia/Shanghai")
_YEAR_PARTITION_RE: Final[re.Pattern[str]] = re.compile(r"^year=([0-9]{4})$")

StoreState = Literal["missing_root", "missing_canonical", "ready"]
PriceMode = Literal["raw", "adjusted"]
BarStatus = Literal["traded", "suspended", "zero_volume", "missing_bar"]
CutoffMode = Literal[
    "market_and_calendar",
    "calendar_only_no_daily",
    "daily_only_no_calendar",
    "empty_no_market_or_cal",
    "explicit_with_calendar",
    "explicit_no_calendar",
]
EffectiveStatus = Literal[
    "verified",
    "pending_after_cutoff",
    "pending_no_next_session",
    "legacy_pre_calendar_unverified",
    "unverified_no_calendar",
]

EFFECTIVE_STATUS_LABELS: Final[dict[EffectiveStatus, str]] = {
    "verified": "已生效",
    "pending_after_cutoff": "待生效",
    "pending_no_next_session": "待生效（缺后继开市日）",
    "legacy_pre_calendar_unverified": "兼容回退（早于日历起点·未核实）",
    "unverified_no_calendar": "未核实（无可用交易日历）",
}

FINANCIAL_FIELD_GROUPS: Final[dict[str, tuple[str, ...]]] = {
    "盈利": (
        "revenue",
        "oper_cost",
        "oper_profit",
        "net_profit",
        "net_profit_attr",
        "net_profit_dedt",
    ),
    "现金流": (
        "ocf",
        "icf",
        "capex",
    ),
    "资产负债": (
        "total_assets",
        "total_liab",
        "total_equity",
        "total_equity_incl_min_int",
        "total_cur_assets",
        "total_cur_liab",
        "money_cap",
    ),
    "比率": (
        "roe_wa",
        "roa",
        "gross_margin",
        "net_margin",
        "debt_to_assets",
    ),
}

FINANCIAL_GROUP_ORDER: Final[tuple[str, ...]] = ("盈利", "现金流", "资产负债", "比率")

ALL_FINANCIAL_FIELDS: Final[tuple[str, ...]] = tuple(
    field for group in FINANCIAL_GROUP_ORDER for field in FINANCIAL_FIELD_GROUPS[group]
)
_ALL_FINANCIAL_FIELDS_SET: Final[frozenset[str]] = frozenset(ALL_FINANCIAL_FIELDS)
_FIELD_TO_GROUP: Final[dict[str, str]] = {
    field: group for group in FINANCIAL_GROUP_ORDER for field in FINANCIAL_FIELD_GROUPS[group]
}

_QUALITY_LOG_REQUIRED_COLUMNS: Final[frozenset[str]] = frozenset(
    {
        "trade_date",
        "layer",
        "status",
        "blocker_count",
        "warning_count",
        "checked_at",
        "available_at",
        "availability_basis",
    }
)
_QUALITY_LOG_SORT_WHITELIST: Final[frozenset[str]] = frozenset(QUALITY_LOG_COLUMNS)

_FINANCIAL_PIT_LEGACY_OPTIONAL_COLUMNS: Final[frozenset[str]] = frozenset({"report_type"})

_TRANSIENT_IO_MARKERS: Final[tuple[str, ...]] = (
    "no files found",
    "cannot open file",
    "could not open file",
    "does not exist",
    "no such file",
    "file not found",
)
_CORRUPT_IO_MARKERS: Final[tuple[str, ...]] = (
    "magic bytes",
    "invalid input",
    "not a parquet",
    "corrupt",
    "footer",
    "thrift",
)


@dataclass(frozen=True)
class StoreOverview:
    """High-level read-only summary of canonical Parquet availability."""

    data_dir: Path
    state: StoreState
    available_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    latest_daily_date: date | None
    latest_open_cal_date: date | None
    earliest_open_cal_date: date | None
    instrument_count: int
    instrument_source: Literal["stock_basic", "daily", "none"]
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class InstrumentOption:
    """Searchable instrument descriptor sourced from ``stock_basic`` or ``daily`` fallback."""

    instrument_id: str
    symbol: str | None
    exchange: str | None
    board: str | None
    list_status: str | None
    list_date: date | None
    delist_date: date | None
    source_table: Literal["stock_basic", "daily"]


@dataclass(frozen=True)
class InstrumentSearchResult:
    """Result of searching canonical instruments."""

    data_dir: Path
    store_state: StoreState
    source_table: Literal["stock_basic", "daily", "none"]
    options: tuple[InstrumentOption, ...]
    total_matches: int
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class StockMetadata:
    """As-of-clamped instrument metadata (no synthetic vendor ingestion history)."""

    instrument_id: str
    symbol: str | None
    exchange: str | None
    board: str | None
    list_status: str | None
    list_date: date | None
    delist_date: date | None
    source_table: Literal["stock_basic", "daily", "none"]
    listed_as_of_cutoff: bool | None


@dataclass(frozen=True)
class StockSessionBar:
    """One trading-session slot on the Stock Overview X-axis."""

    trade_date: date
    bar_status: BarStatus
    is_explicit_suspend: bool
    is_resumption: bool
    raw_open: float | None
    raw_high: float | None
    raw_low: float | None
    raw_close: float | None
    raw_pre_close: float | None
    raw_up_limit: float | None
    raw_down_limit: float | None
    adj_factor: float | None
    adj_factor_valid: bool
    display_open: float | None
    display_high: float | None
    display_low: float | None
    display_close: float | None
    display_up_limit: float | None
    display_down_limit: float | None
    volume_shares: int | None
    pe_ttm: float | None
    pb: float | None
    circ_mv_cny: float | None
    total_mv_cny: float | None
    turnover_rate: float | None
    is_st: bool | None
    st_name: str | None


@dataclass(frozen=True)
class ExDividendMarker:
    """Deduplicated ex-dividend vertical marker (strictly one marker per ``ex_date``)."""

    ex_date: date
    ann_dates: tuple[date, ...]
    event_count: int
    total_cash_div_per_share: float | None
    total_bonus_ratio: float | None


@dataclass(frozen=True)
class StockOverviewResult:
    """Complete read-only payload for the Stock Overview panel (Tab 1)."""

    data_dir: Path
    store_state: StoreState
    instrument_id: str
    price_mode: PriceMode
    start_date: date | None
    end_date: date | None
    cutoff_date: date | None
    calendar_complete: bool
    metadata: StockMetadata | None
    bars: tuple[StockSessionBar, ...]
    ex_dividend_markers: tuple[ExDividendMarker, ...]
    available_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    invalid_adj_factor_days: int
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class FinancialTrendPoint:
    """Selected PIT version for a ``(field, report_period)`` as of ``cutoff_date``."""

    field: str
    field_group: str
    statement: str
    metric_kind: str
    report_period: int
    report_period_end: date
    ann_date: date
    effective_date: date
    effective_status: EffectiveStatus
    is_legacy_unverified: bool
    update_flag: int
    report_type: str
    value: float
    source: str | None


@dataclass(frozen=True)
class FinancialRevisionRow:
    """One announced disclosure row in the Financial PIT revision table."""

    field: str
    field_group: str
    statement: str
    metric_kind: str
    report_period: int
    report_period_end: date
    ann_date: date
    effective_date: date | None
    effective_status: EffectiveStatus
    effective_status_label: str
    update_flag: int
    report_type: str
    value: float | None
    source: str | None
    in_trend: bool
    is_revision_highlight: bool
    revision_reason: str


@dataclass(frozen=True)
class FinancialPitResult:
    """Complete read-only payload for the Financial PIT panel (Tab 2)."""

    data_dir: Path
    store_state: StoreState
    instrument_id: str
    selected_group: str | None
    selected_fields: tuple[str, ...]
    cutoff_date: date | None
    cutoff_mode: CutoffMode
    has_usable_calendar: bool
    has_market_data: bool
    can_plot_trend: bool
    trend_points: tuple[FinancialTrendPoint, ...]
    revision_rows: tuple[FinancialRevisionRow, ...]
    available_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class QualityLogRow:
    """Read-only projected ``quality_log`` row preserving int64 sequence/generation fields."""

    trade_date: date
    layer: str | None
    scope: str
    status: str | None
    blocker_count: int | None
    warning_count: int | None
    checked_at: datetime | None
    available_at: datetime | None
    availability_basis: str | None
    report_uri: str | None
    data_generation: int | None
    policy_fingerprint: str | None
    evidence_seq: int


@dataclass(frozen=True)
class QualityLogQueryResult:
    """Result of reading ``quality_log`` through the shared read-only projection seam."""

    data_dir: Path
    store_state: StoreState
    table_exists: bool
    rows: tuple[QualityLogRow, ...]
    warnings: tuple[str, ...]


def today_shanghai() -> date:
    """Return current calendar date in ``Asia/Shanghai``."""
    return datetime.now(SHANGHAI_TZ).date()


def _check_store_state(data_dir: Path) -> tuple[Path, Path, StoreState]:
    root = Path(data_dir)
    if not root.exists():
        return root, root / "canonical", "missing_root"
    if not root.is_dir():
        raise QuantError(
            code=CFG_INVALID,
            message=f"data_dir exists but is not a directory: {root}",
            details={"data_dir": str(root)},
        )
    canonical_dir = root / "canonical"
    if not canonical_dir.exists():
        return root, canonical_dir, "missing_canonical"
    if not canonical_dir.is_dir():
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"canonical path exists but is not a directory: {canonical_dir}",
            details={"canonical_dir": str(canonical_dir)},
        )
    return root, canonical_dir, "ready"


def _open_memory_duckdb() -> duckdb.DuckDBPyConnection:
    """Open a short-lived in-memory DuckDB connection with disk spill & extensions disabled."""
    return duckdb.connect(
        ":memory:",
        config={
            "autoinstall_known_extensions": False,
            "autoload_known_extensions": False,
            "temp_directory": "",
            "max_temp_directory_size": "0B",
        },
    )


def _sql_quote_path(path: Path) -> str:
    escaped = path.as_posix().replace("'", "''")
    return f"'{escaped}'"


def _arrow_type_to_duckdb(dtype: pa.DataType) -> str:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "VARCHAR"
    if pa.types.is_date(dtype):
        return "DATE"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_int8(dtype):
        return "TINYINT"
    if pa.types.is_int16(dtype):
        return "SMALLINT"
    if pa.types.is_int32(dtype):
        return "INTEGER"
    if pa.types.is_int64(dtype):
        return "BIGINT"
    if pa.types.is_float32(dtype):
        return "FLOAT"
    if pa.types.is_float64(dtype):
        return "DOUBLE"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMPTZ" if dtype.tz else "TIMESTAMP"
    raise QuantError(
        code=CFG_INVALID,
        message=f"unsupported Arrow type for typed empty DuckDB view: {dtype}",
        details={"arrow_type": str(dtype)},
    )


def enumerate_canonical_files(canonical_dir: Path, dataset: str) -> tuple[Path, ...]:
    """Enumerate ONLY standard published canonical Parquet files for ``dataset``.

    Ignores temporary files, non-standard filenames, and invalid partition directories.
    """
    spec = CANONICAL_SPECS.get(dataset)
    if spec is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"unknown canonical dataset: {dataset!r}",
            details={"dataset": dataset},
        )
    if not canonical_dir.is_dir():
        return ()

    if not spec.partitioned_by_year:
        target = canonical_dir / f"{dataset}.parquet"
        return (target,) if target.is_file() else ()

    ds_dir = canonical_dir / dataset
    if not ds_dir.is_dir():
        return ()

    matches: list[tuple[str, Path]] = []
    for entry in ds_dir.iterdir():
        if not entry.is_dir():
            continue
        m = _YEAR_PARTITION_RE.match(entry.name)
        if m is None:
            continue
        part = entry / "part.parquet"
        if part.is_file():
            matches.append((m.group(1), part))
    matches.sort(key=lambda item: item[0])
    return tuple(path for _, path in matches)


def _is_transient_missing_file_error(exc: BaseException) -> bool:
    if isinstance(exc, FileNotFoundError):
        return True
    if isinstance(exc, duckdb.IOException):
        msg = str(exc).lower()
        if any(marker in msg for marker in _CORRUPT_IO_MARKERS):
            return False
        return any(marker in msg for marker in _TRANSIENT_IO_MARKERS)
    return False


def _run_guarded_query[T](
    root: Path,
    canonical_dir: Path,
    fn: Callable[[duckdb.DuckDBPyConnection, Path], T],
) -> T:
    """Execute ``fn`` inside ``canonical_read_guard`` with a short-lived ``:memory:`` DuckDB.

    Allows at most ONE re-enumeration retry on transient file-replace races. Corrupt
    Parquet or schema errors always raise ``QuantError(DATA_QUALITY_BLOCKER)`` and are
    never disguised as empty state.
    """
    for attempt in range(2):
        try:
            with canonical_read_guard(root):
                con = _open_memory_duckdb()
                try:
                    return fn(con, canonical_dir)
                finally:
                    con.close()
        except QuantError:
            raise
        except Exception as exc:
            if _is_transient_missing_file_error(exc):
                if attempt == 0:
                    continue
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        "canonical Parquet file changed or disappeared during read even after "
                        "retry; refresh the view and verify canonical data"
                    ),
                    details={"data_dir": str(root), "error": str(exc)},
                ) from exc
            if isinstance(
                exc,
                (
                    pa.ArrowInvalid,
                    pa.ArrowException,
                    duckdb.InvalidInputException,
                    duckdb.BinderException,
                    duckdb.ConversionException,
                    duckdb.IOException,
                    duckdb.Error,
                    OSError,
                ),
            ):
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=f"failed to read canonical Parquet data: {exc}",
                    details={"data_dir": str(root), "error": str(exc)},
                ) from exc
            raise
    raise AssertionError("unreachable")  # pragma: no cover


def _register_typed_empty_view(con: duckdb.DuckDBPyConnection, dataset: str) -> None:
    spec = CANONICAL_SPECS[dataset]
    cols_sql = ", ".join(
        f'CAST(NULL AS {_arrow_type_to_duckdb(field.type)}) AS "{field.name}"'
        for field in spec.schema
    )
    con.execute(f'CREATE OR REPLACE TEMP VIEW "{dataset}" AS SELECT {cols_sql} WHERE FALSE')


def _read_parquet_schema_strict(dataset: str, path: Path) -> pa.Schema:
    try:
        return pq.read_schema(path)
    except FileNotFoundError:
        raise
    except (pa.ArrowInvalid, pa.ArrowException, OSError) as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"corrupt canonical {dataset} Parquet file {path}: {exc}",
            details={"dataset": dataset, "path": str(path), "error": str(exc)},
        ) from exc


def _register_standard_dataset(
    con: duckdb.DuckDBPyConnection,
    canonical_dir: Path,
    dataset: str,
) -> bool:
    """Register a standard canonical dataset view; return True if Parquet file(s) exist."""
    files = enumerate_canonical_files(canonical_dir, dataset)
    if dataset == "suspend":
        con.create_function(
            "is_suspend_type", is_suspend_type, ["VARCHAR"], "BOOLEAN", null_handling=SPECIAL
        )
        con.create_function(
            "is_full_day_suspended",
            is_full_day_suspended,
            ["VARCHAR", "VARCHAR"],
            "BOOLEAN",
            null_handling=SPECIAL,
        )
    if not files:
        _register_typed_empty_view(con, dataset)
        return False

    spec = CANONICAL_SPECS[dataset]
    expected_cols = list(spec.schema.names)
    optional_cols = {"suspend_timing"} if dataset == "suspend" else set()
    all_cols: set[str] = set()
    for path in files:
        schema = _read_parquet_schema_strict(dataset, path)
        present = set(schema.names)
        all_cols.update(present)
        missing = [col for col in expected_cols if col not in present and col not in optional_cols]
        if missing:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical {dataset} Parquet {path} is missing required column(s): "
                    f"{', '.join(missing)}"
                ),
                details={"dataset": dataset, "path": str(path), "missing_columns": missing},
            )

    file_list_sql = ", ".join(_sql_quote_path(p) for p in files)
    select_cols = ", ".join(
        f'"{col}"' if col in all_cols else f'CAST(NULL AS VARCHAR) AS "{col}"'
        for col in expected_cols
    )
    con.execute(
        f'CREATE OR REPLACE TEMP VIEW "{dataset}" AS '
        f"SELECT {select_cols} FROM read_parquet([{file_list_sql}], union_by_name=true)"
    )
    return True


def _register_trade_cal_dedup(con: duckdb.DuckDBPyConnection) -> list[date]:
    """Deduplicate ``trade_cal`` via ``BOOL_OR(is_open)`` and return sorted open dates."""
    con.execute(
        """
        CREATE OR REPLACE TEMP VIEW trade_cal_dedup AS
        SELECT trade_date, BOOL_OR(COALESCE(is_open, FALSE)) AS is_open
        FROM trade_cal
        WHERE trade_date IS NOT NULL
        GROUP BY trade_date
        """
    )
    rows = con.execute(
        "SELECT trade_date FROM trade_cal_dedup WHERE is_open = TRUE ORDER BY trade_date ASC"
    ).fetchall()
    open_dates: list[date] = []
    for (raw_td,) in rows:
        td = coerce_optional_date(raw_td)
        if td is not None:
            open_dates.append(td)
    return open_dates


def _register_financial_pit_for_instrument(
    con: duckdb.DuckDBPyConnection,
    canonical_dir: Path,
    instrument_id: str,
) -> bool:
    """Register ``financial_pit`` rows for ``instrument_id`` with strict schema validation.

    Validates physical Arrow integer type of ``update_flag`` on every participating
    file and projects legacy missing ``report_type`` to ``'1'``.
    """
    files = enumerate_canonical_files(canonical_dir, "financial_pit")
    if not files:
        _register_typed_empty_view(con, "financial_pit")
        return False

    spec = CANONICAL_SPECS["financial_pit"]
    required_cols = [
        name
        for name in spec.schema.names
        if name not in _FINANCIAL_PIT_LEGACY_OPTIONAL_COLUMNS
    ]

    participating_selects: list[str] = []
    for path in files:
        schema = _read_parquet_schema_strict("financial_pit", path)
        present = set(schema.names)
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

        quoted = _sql_quote_path(path)
        hit = con.execute(
            f"SELECT 1 FROM read_parquet({quoted}) WHERE instrument_id = ? LIMIT 1",
            [instrument_id],
        ).fetchone()
        if hit is None:
            continue

        update_flag_field = schema.field("update_flag") if "update_flag" in present else None
        validate_financial_update_flag_arrow_type(
            update_flag_field.type if update_flag_field is not None else None,
            path=path,
        )

        report_type_expr = (
            "COALESCE(CAST(report_type AS VARCHAR), '1') AS report_type"
            if "report_type" in present
            else "CAST('1' AS VARCHAR) AS report_type"
        )
        participating_selects.append(
            "SELECT "
            "CAST(instrument_id AS VARCHAR) AS instrument_id, "
            "CAST(report_period_end AS DATE) AS report_period_end, "
            "CAST(report_period AS INTEGER) AS report_period, "
            "CAST(ann_date AS DATE) AS ann_date, "
            "CAST(update_flag AS HUGEINT) AS update_flag, "
            f"{report_type_expr}, "
            "CAST(statement AS VARCHAR) AS statement, "
            "CAST(field AS VARCHAR) AS field, "
            "CAST(metric_kind AS VARCHAR) AS metric_kind, "
            "CAST(value AS DOUBLE) AS value, "
            "CAST(source AS VARCHAR) AS source "
            f"FROM read_parquet({quoted})"
        )

    if not participating_selects:
        _register_typed_empty_view(con, "financial_pit")
        return True

    union_sql = " UNION ALL ".join(participating_selects)
    con.execute(f'CREATE OR REPLACE TEMP VIEW "financial_pit" AS {union_sql}')
    return True


def _register_quality_log(con: duckdb.DuckDBPyConnection, canonical_dir: Path) -> bool:
    """Validate native Arrow ``quality_log`` and register pure SQL legacy-compatible view."""
    files = enumerate_canonical_files(canonical_dir, "quality_log")
    if not files:
        _register_typed_empty_view(con, "quality_log")
        return False

    path = files[0]
    try:
        arrow_table = pq.read_table(path)
    except FileNotFoundError:
        raise
    except (pa.ArrowInvalid, pa.ArrowException, OSError) as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"corrupt canonical quality_log Parquet file {path}: {exc}",
            details={"dataset": "quality_log", "path": str(path), "error": str(exc)},
        ) from exc

    present = set(arrow_table.column_names)
    missing = sorted(_QUALITY_LOG_REQUIRED_COLUMNS - present)
    if missing:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"canonical quality_log Parquet {path} is missing required column(s): "
                f"{', '.join(missing)}"
            ),
            details={"dataset": "quality_log", "path": str(path), "missing_columns": missing},
        )

    validate_quality_log_evidence_columns(arrow_table)

    quoted = _sql_quote_path(path)
    proj_sql = quality_log_projection_sql(
        f"read_parquet({quoted}, file_row_number=true)",
        arrow_table.column_names,
        row_number_sql="file_row_number",
    )
    con.execute(f'CREATE OR REPLACE TEMP VIEW "quality_log" AS {proj_sql}')
    return True


def _is_st_name(name: Any) -> bool:
    if is_null(name):
        return False
    upper = str(name).strip().upper()
    return ("ST" in upper) or ("退" in upper)


def _derive_symbol_exchange(instrument_id: str) -> tuple[str | None, str | None]:
    if ":" in instrument_id:
        exchange, symbol = instrument_id.split(":", 1)
        return (symbol or None), (exchange or None)
    return (instrument_id or None), None


def query_store_overview(
    data_dir: Path,
    *,
    today: date | None = None,
) -> StoreOverview:
    """Inspect canonical store availability and latest date bounds without creating files."""
    if today is not None:
        validate_date(today, label="today")
    today_sh = today if today is not None else today_shanghai()

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        hint = (
            (
                f"Data directory does not exist: {root}. "
                "Run `qw data sync` to initialize canonical data."
            )
            if state == "missing_root"
            else (
                f"Canonical directory does not exist: {canonical_dir}. "
                "Run `qw data sync` to populate canonical Parquet files."
            )
        )
        return StoreOverview(
            data_dir=root,
            state=state,
            available_tables=(),
            missing_tables=tuple(CANONICAL_SPECS.keys()),
            latest_daily_date=None,
            latest_open_cal_date=None,
            earliest_open_cal_date=None,
            instrument_count=0,
            instrument_source="none",
            warnings=(hint,),
        )

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> StoreOverview:
        available: list[str] = []
        missing: list[str] = []
        for ds in CANONICAL_SPECS:
            if enumerate_canonical_files(cdir, ds):
                available.append(ds)
            else:
                missing.append(ds)

        warnings: list[str] = []
        has_cal = _register_standard_dataset(con, cdir, "trade_cal")
        has_daily = _register_standard_dataset(con, cdir, "daily")
        has_basic = _register_standard_dataset(con, cdir, "stock_basic")

        open_dates = _register_trade_cal_dedup(con)
        open_le_today = [d for d in open_dates if d <= today_sh]
        earliest_open = open_dates[0] if open_dates else None
        latest_open = open_le_today[-1] if open_le_today else None
        if not has_cal or not open_dates:
            warnings.append("trade_cal is missing or contains no open trading sessions.")

        latest_daily: date | None = None
        if has_daily:
            row = con.execute(
                "SELECT MAX(trade_date) FROM daily WHERE trade_date <= ?",
                [today_sh],
            ).fetchone()
            if row is not None:
                latest_daily = coerce_optional_date(row[0])

        inst_count = 0
        inst_source: Literal["stock_basic", "daily", "none"] = "none"
        if has_basic:
            row = con.execute("SELECT COUNT(DISTINCT instrument_id) FROM stock_basic").fetchone()
            inst_count = int(row[0]) if row is not None and row[0] is not None else 0
            if inst_count > 0:
                inst_source = "stock_basic"
        if inst_count == 0 and has_daily:
            row = con.execute("SELECT COUNT(DISTINCT instrument_id) FROM daily").fetchone()
            inst_count = int(row[0]) if row is not None and row[0] is not None else 0
            if inst_count > 0:
                inst_source = "daily"
                warnings.append(
                    "stock_basic is missing or empty; using distinct instrument_id from daily."
                )

        return StoreOverview(
            data_dir=root,
            state="ready",
            available_tables=tuple(available),
            missing_tables=tuple(missing),
            latest_daily_date=latest_daily,
            latest_open_cal_date=latest_open,
            earliest_open_cal_date=earliest_open,
            instrument_count=inst_count,
            instrument_source=inst_source,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)


def search_instruments(
    data_dir: Path,
    query: str = "",
    *,
    limit: int = 50,
) -> InstrumentSearchResult:
    """Search canonical instruments by ``instrument_id`` or ``symbol`` (read-only)."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise QuantError(
            code=CFG_INVALID,
            message=f"limit must be a positive integer, got {limit!r}",
            details={"limit": repr(limit)},
        )

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        return InstrumentSearchResult(
            data_dir=root,
            store_state=state,
            source_table="none",
            options=(),
            total_matches=0,
            warnings=(f"Canonical data store is not ready ({state}): {root}",),
        )

    needle = query.strip().lower()

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> InstrumentSearchResult:
        warnings: list[str] = []
        has_basic = _register_standard_dataset(con, cdir, "stock_basic")
        basic_count = 0
        if has_basic:
            row = con.execute("SELECT COUNT(*) FROM stock_basic").fetchone()
            basic_count = int(row[0]) if row is not None and row[0] is not None else 0

        if basic_count > 0:
            if needle:
                total_row = con.execute(
                    """
                    SELECT COUNT(*) FROM (
                        SELECT instrument_id
                        FROM stock_basic
                        WHERE instrument_id IS NOT NULL
                          AND (
                              contains(lower(instrument_id), ?)
                              OR contains(lower(COALESCE(symbol, '')), ?)
                          )
                        GROUP BY instrument_id
                    )
                    """,
                    [needle, needle],
                ).fetchone()
                rows = con.execute(
                    """
                    WITH dedup AS (
                        SELECT
                            instrument_id,
                            symbol,
                            exchange,
                            board,
                            list_status,
                            list_date,
                            delist_date,
                            ROW_NUMBER() OVER (
                                PARTITION BY instrument_id ORDER BY list_date ASC NULLS LAST
                            ) AS rn
                        FROM stock_basic
                        WHERE instrument_id IS NOT NULL
                    )
                    SELECT
                        instrument_id,
                        symbol,
                        exchange,
                        board,
                        list_status,
                        list_date,
                        delist_date
                    FROM dedup
                    WHERE rn = 1
                      AND (
                          contains(lower(instrument_id), ?)
                          OR contains(lower(COALESCE(symbol, '')), ?)
                      )
                    ORDER BY
                        CASE
                            WHEN lower(instrument_id) = ? OR lower(COALESCE(symbol, '')) = ? THEN 0
                            ELSE 1
                        END,
                        instrument_id ASC
                    LIMIT ?
                    """,
                    [needle, needle, needle, needle, limit],
                ).fetchall()
            else:
                total_row = con.execute(
                    "SELECT COUNT(DISTINCT instrument_id) FROM stock_basic "
                    "WHERE instrument_id IS NOT NULL"
                ).fetchone()
                rows = con.execute(
                    """
                    WITH dedup AS (
                        SELECT
                            instrument_id,
                            symbol,
                            exchange,
                            board,
                            list_status,
                            list_date,
                            delist_date,
                            ROW_NUMBER() OVER (
                                PARTITION BY instrument_id ORDER BY list_date ASC NULLS LAST
                            ) AS rn
                        FROM stock_basic
                        WHERE instrument_id IS NOT NULL
                    )
                    SELECT
                        instrument_id,
                        symbol,
                        exchange,
                        board,
                        list_status,
                        list_date,
                        delist_date
                    FROM dedup
                    WHERE rn = 1
                    ORDER BY instrument_id ASC
                    LIMIT ?
                    """,
                    [limit],
                ).fetchall()

            total = int(total_row[0]) if total_row is not None and total_row[0] is not None else 0
            options = tuple(
                InstrumentOption(
                    instrument_id=str(r[0]),
                    symbol=None if is_null(r[1]) else str(r[1]),
                    exchange=None if is_null(r[2]) else str(r[2]),
                    board=None if is_null(r[3]) else str(r[3]),
                    list_status=None if is_null(r[4]) else str(r[4]),
                    list_date=coerce_optional_date(r[5]),
                    delist_date=coerce_optional_date(r[6]),
                    source_table="stock_basic",
                )
                for r in rows
            )
            return InstrumentSearchResult(
                data_dir=root,
                store_state="ready",
                source_table="stock_basic",
                options=options,
                total_matches=total,
                warnings=tuple(warnings),
            )

        # Fallback to distinct instrument_id from daily when stock_basic is missing/empty.
        has_daily = _register_standard_dataset(con, cdir, "daily")
        if not has_daily:
            warnings.append("Both stock_basic and daily tables are missing.")
            return InstrumentSearchResult(
                data_dir=root,
                store_state="ready",
                source_table="none",
                options=(),
                total_matches=0,
                warnings=tuple(warnings),
            )

        warnings.append(
            "stock_basic is missing or empty; searching distinct instrument_id from daily."
        )
        if needle:
            total_row = con.execute(
                """
                SELECT COUNT(DISTINCT instrument_id)
                FROM daily
                WHERE instrument_id IS NOT NULL
                  AND contains(lower(instrument_id), ?)
                """,
                [needle],
            ).fetchone()
            rows = con.execute(
                """
                SELECT DISTINCT instrument_id
                FROM daily
                WHERE instrument_id IS NOT NULL
                  AND contains(lower(instrument_id), ?)
                ORDER BY
                    CASE WHEN lower(instrument_id) = ? THEN 0 ELSE 1 END,
                    instrument_id ASC
                LIMIT ?
                """,
                [needle, needle, limit],
            ).fetchall()
        else:
            total_row = con.execute(
                "SELECT COUNT(DISTINCT instrument_id) FROM daily WHERE instrument_id IS NOT NULL"
            ).fetchone()
            rows = con.execute(
                """
                SELECT DISTINCT instrument_id
                FROM daily
                WHERE instrument_id IS NOT NULL
                ORDER BY instrument_id ASC
                LIMIT ?
                """,
                [limit],
            ).fetchall()

        total = int(total_row[0]) if total_row is not None and total_row[0] is not None else 0
        options_list: list[InstrumentOption] = []
        for (inst_raw,) in rows:
            inst_id = str(inst_raw)
            sym, exch = _derive_symbol_exchange(inst_id)
            options_list.append(
                InstrumentOption(
                    instrument_id=inst_id,
                    symbol=sym,
                    exchange=exch,
                    board=None,
                    list_status=None,
                    list_date=None,
                    delist_date=None,
                    source_table="daily",
                )
            )
        return InstrumentSearchResult(
            data_dir=root,
            store_state="ready",
            source_table="daily" if total > 0 else "none",
            options=tuple(options_list),
            total_matches=total,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)


def query_stock_overview(
    data_dir: Path,
    instrument_id: str,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    as_of_date: date | None = None,
    price_mode: PriceMode = "raw",
    default_sessions: int = 120,
    today: date | None = None,
) -> StockOverviewResult:
    """Query the Stock Overview panel (Tab 1) using strict §3.2 read-only rules."""
    clean_inst = instrument_id.strip()
    if not clean_inst:
        raise QuantError(
            code=CFG_INVALID,
            message="instrument_id must not be empty",
            details={"instrument_id": repr(instrument_id)},
        )
    if price_mode not in ("raw", "adjusted"):
        raise QuantError(
            code=CFG_INVALID,
            message=f"price_mode must be 'raw' or 'adjusted', got {price_mode!r}",
            details={"price_mode": repr(price_mode)},
        )
    if (
        isinstance(default_sessions, bool)
        or not isinstance(default_sessions, int)
        or default_sessions < 1
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=f"default_sessions must be a positive integer, got {default_sessions!r}",
            details={"default_sessions": repr(default_sessions)},
        )
    if start_date is not None:
        validate_date(start_date, label="start_date")
    if end_date is not None:
        validate_date(end_date, label="end_date")
    if as_of_date is not None:
        validate_date(as_of_date, label="as_of_date")
    if today is not None:
        validate_date(today, label="today")
    if start_date is not None and end_date is not None and start_date > end_date:
        raise QuantError(
            code=CFG_INVALID,
            message=f"start_date ({start_date}) must be <= end_date ({end_date})",
            details={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()},
        )

    today_sh = today if today is not None else today_shanghai()
    stock_tables = (
        "trade_cal",
        "stock_basic",
        "namechange",
        "daily",
        "adj_factor",
        "stk_limit",
        "suspend",
        "daily_basic",
        "dividend",
    )

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        hint = (
            f"Data directory does not exist: {root}. Run `qw data sync` first."
            if state == "missing_root"
            else f"Canonical directory does not exist: {canonical_dir}. Run `qw data sync` first."
        )
        return StockOverviewResult(
            data_dir=root,
            store_state=state,
            instrument_id=clean_inst,
            price_mode=price_mode,
            start_date=start_date,
            end_date=end_date,
            cutoff_date=as_of_date,
            calendar_complete=False,
            metadata=None,
            bars=(),
            ex_dividend_markers=(),
            available_tables=(),
            missing_tables=stock_tables,
            invalid_adj_factor_days=0,
            warnings=(hint,),
        )

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> StockOverviewResult:
        exists: dict[str, bool] = {}
        for ds in stock_tables:
            exists[ds] = _register_standard_dataset(con, cdir, ds)

        available = tuple(ds for ds in stock_tables if exists[ds])
        missing = tuple(ds for ds in stock_tables if not exists[ds])
        warnings: list[str] = []

        open_dates = _register_trade_cal_dedup(con)
        has_usable_calendar = bool(open_dates)
        calendar_complete = has_usable_calendar
        if not has_usable_calendar:
            warnings.append(
                "trade_cal is missing or contains no open sessions; X-axis shows only "
                "observed daily dates and is incomplete."
            )

        latest_daily_row = con.execute(
            "SELECT MAX(trade_date) FROM daily WHERE trade_date <= ?",
            [today_sh],
        ).fetchone()
        latest_daily_le_today = (
            coerce_optional_date(latest_daily_row[0]) if latest_daily_row is not None else None
        )

        # Resolve window and cutoff according to §3.2 exact truth table.
        axis_dates: list[date] = []
        resolved_start: date | None = start_date
        resolved_end: date | None = end_date
        cutoff: date | None = None

        if resolved_end is None:
            if latest_daily_le_today is not None:
                resolved_end = latest_daily_le_today
            else:
                warnings.append("No canonical daily market data found on or before Shanghai today.")

        if resolved_end is not None:
            cutoff = min(resolved_end, as_of_date) if as_of_date is not None else resolved_end
        elif as_of_date is not None:
            cutoff = as_of_date

        if cutoff is not None:
            if resolved_start is None:
                if has_usable_calendar:
                    # Last N deduplicated open sessions <= cutoff (never derived from stock bars).
                    pos = bisect_right(open_dates, cutoff)
                    axis_dates = open_dates[max(0, pos - default_sessions) : pos]
                else:
                    obs_rows = con.execute(
                        """
                        SELECT DISTINCT trade_date
                        FROM daily
                        WHERE trade_date IS NOT NULL AND trade_date <= ?
                        ORDER BY trade_date DESC
                        LIMIT ?
                        """,
                        [cutoff, default_sessions],
                    ).fetchall()
                    obs_dates = [
                        d for (raw,) in obs_rows if (d := coerce_optional_date(raw)) is not None
                    ]
                    obs_dates.reverse()
                    axis_dates = obs_dates
                resolved_start = axis_dates[0] if axis_dates else None
            else:
                if resolved_start > cutoff:
                    warnings.append(
                        f"as_of_date cutoff ({cutoff}) precedes start_date ({resolved_start}); "
                        "no sessions visible."
                    )
                    axis_dates = []
                elif has_usable_calendar:
                    lo = bisect_right(open_dates, date.fromordinal(resolved_start.toordinal() - 1))
                    hi = bisect_right(open_dates, cutoff)
                    axis_dates = open_dates[lo:hi]
                else:
                    obs_rows = con.execute(
                        """
                        SELECT DISTINCT trade_date
                        FROM daily
                        WHERE trade_date IS NOT NULL
                          AND trade_date >= ?
                          AND trade_date <= ?
                        ORDER BY trade_date ASC
                        """,
                        [resolved_start, cutoff],
                    ).fetchall()
                    axis_dates = [
                        d for (raw,) in obs_rows if (d := coerce_optional_date(raw)) is not None
                    ]

        # Resolve clamped stock metadata (stock_basic -> daily fallback).
        metadata: StockMetadata | None = None
        if exists["stock_basic"]:
            mrow = con.execute(
                """
                SELECT instrument_id, symbol, exchange, board, list_status, list_date, delist_date
                FROM stock_basic
                WHERE instrument_id = ?
                ORDER BY list_date ASC NULLS LAST
                LIMIT 1
                """,
                [clean_inst],
            ).fetchone()
            if mrow is not None:
                raw_list = coerce_optional_date(mrow[5])
                raw_delist = coerce_optional_date(mrow[6])
                raw_status = None if is_null(mrow[4]) else str(mrow[4])
                eff_delist = raw_delist
                eff_status = raw_status
                listed_as_of: bool | None = None
                if cutoff is not None:
                    if raw_delist is not None and raw_delist > cutoff:
                        eff_delist = None
                        if raw_status == "D":
                            eff_status = "L"
                    if raw_list is not None:
                        listed_as_of = raw_list <= cutoff and (
                            eff_delist is None or cutoff < eff_delist
                        )
                        if raw_list > cutoff:
                            warnings.append(
                                f"Instrument list_date ({raw_list}) is after cutoff ({cutoff})."
                            )
                metadata = StockMetadata(
                    instrument_id=str(mrow[0]),
                    symbol=None if is_null(mrow[1]) else str(mrow[1]),
                    exchange=None if is_null(mrow[2]) else str(mrow[2]),
                    board=None if is_null(mrow[3]) else str(mrow[3]),
                    list_status=eff_status,
                    list_date=raw_list,
                    delist_date=eff_delist,
                    source_table="stock_basic",
                    listed_as_of_cutoff=listed_as_of,
                )
        if metadata is None:
            if not exists["stock_basic"]:
                warnings.append(
                    "stock_basic table is missing; instrument metadata is unavailable."
                )
            d_hit = con.execute(
                "SELECT 1 FROM daily WHERE instrument_id = ? LIMIT 1",
                [clean_inst],
            ).fetchone()
            sym, exch = _derive_symbol_exchange(clean_inst)
            metadata = StockMetadata(
                instrument_id=clean_inst,
                symbol=sym,
                exchange=exch,
                board=None,
                list_status=None,
                list_date=None,
                delist_date=None,
                source_table="daily" if d_hit is not None else "none",
                listed_as_of_cutoff=None,
            )

        if not exists["daily_basic"]:
            warnings.append(
                "daily_basic table is missing; valuation and turnover_rate unavailable."
            )
        if not exists["stk_limit"]:
            warnings.append("stk_limit table is missing; up_limit/down_limit unavailable.")
        if not exists["suspend"]:
            warnings.append("suspend table is missing; only zero-volume bars can be observed.")
        if not exists["namechange"]:
            warnings.append("namechange table is missing; historical ST status unavailable.")
        if not exists["dividend"]:
            warnings.append("dividend table is missing; ex-dividend markers unavailable.")
        if price_mode == "adjusted" and not exists["adj_factor"]:
            warnings.append(
                "adj_factor table is missing; adjusted prices are left empty (no 1.0 fallback)."
            )

        if not axis_dates or cutoff is None or resolved_start is None:
            return StockOverviewResult(
                data_dir=root,
                store_state="ready",
                instrument_id=clean_inst,
                price_mode=price_mode,
                start_date=resolved_start,
                end_date=resolved_end,
                cutoff_date=cutoff,
                calendar_complete=calendar_complete,
                metadata=metadata,
                bars=(),
                ex_dividend_markers=(),
                available_tables=available,
                missing_tables=missing,
                invalid_adj_factor_days=0,
                warnings=tuple(warnings),
            )

        window_lo = axis_dates[0]
        window_hi = axis_dates[-1]

        # Fetch daily bars for this instrument in [window_lo, window_hi].
        daily_by_date: dict[date, tuple[Any, ...]] = {}
        for row in con.execute(
            """
            SELECT trade_date, open, high, low, close, pre_close, volume_shares
            FROM daily
            WHERE instrument_id = ? AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC, source ASC NULLS LAST
            """,
            [clean_inst, window_lo, window_hi],
        ).fetchall():
            td = coerce_optional_date(row[0])
            if td is not None and td not in daily_by_date:
                daily_by_date[td] = row

        # Fetch same-day adj_factor.
        adj_by_date: dict[date, float | None] = {}
        for raw_td, raw_fac in con.execute(
            """
            SELECT trade_date, adj_factor
            FROM adj_factor
            WHERE instrument_id = ? AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC, source ASC NULLS LAST
            """,
            [clean_inst, window_lo, window_hi],
        ).fetchall():
            td = coerce_optional_date(raw_td)
            if td is not None and td not in adj_by_date:
                adj_by_date[td] = to_finite_float(raw_fac)

        # Fetch same-day stk_limit.
        limit_by_date: dict[date, tuple[float | None, float | None]] = {}
        for raw_td, raw_up, raw_down in con.execute(
            """
            SELECT trade_date, up_limit, down_limit
            FROM stk_limit
            WHERE instrument_id = ? AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC, source ASC NULLS LAST
            """,
            [clean_inst, window_lo, window_hi],
        ).fetchall():
            td = coerce_optional_date(raw_td)
            if td is not None and td not in limit_by_date:
                limit_by_date[td] = (to_finite_float(raw_up), to_finite_float(raw_down))

        # A partial halt is neither a full-day suspension nor a resumption.
        suspend_flags: dict[date, tuple[bool, bool]] = {}  # (is_suspended, is_resumption)
        for raw_td, raw_stype, timing in con.execute(
            """
            SELECT trade_date, suspend_type, suspend_timing
            FROM suspend
            WHERE instrument_id = ? AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC
            """,
            [clean_inst, window_lo, window_hi],
        ).fetchall():
            td = coerce_optional_date(raw_td)
            if td is None:
                continue
            prev_susp, prev_res = suspend_flags.get(td, (False, False))
            suspend_flags[td] = (
                prev_susp or is_full_day_suspended(raw_stype, timing),
                prev_res or not is_suspend_type(raw_stype),
            )

        # Fetch daily_basic valuation & turnover_rate (never substitute daily.turnover_cny).
        basic_by_date: dict[date, tuple[float | None, ...]] = {}
        for raw_td, raw_pe, raw_pb, raw_cmv, raw_tmv, raw_tr in con.execute(
            """
            SELECT trade_date, pe_ttm, pb, circ_mv_cny, total_mv_cny, turnover_rate
            FROM daily_basic
            WHERE instrument_id = ? AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC, source ASC NULLS LAST
            """,
            [clean_inst, window_lo, window_hi],
        ).fetchall():
            td = coerce_optional_date(raw_td)
            if td is not None and td not in basic_by_date:
                basic_by_date[td] = (
                    to_finite_float(raw_pe),
                    to_finite_float(raw_pb),
                    to_finite_float(raw_cmv),
                    to_finite_float(raw_tmv),
                    to_finite_float(raw_tr),
                )

        # Fetch historical ST intervals (exact universe.py:82-112 semantics).
        nc_rows: list[tuple[date, date | None, bool, str | None]] = []
        if exists["namechange"]:
            for raw_name, raw_start, raw_end, raw_is_st in con.execute(
                """
                SELECT name, start_date, end_date, is_st
                FROM namechange
                WHERE instrument_id = ?
                  AND start_date IS NOT NULL
                  AND start_date <= ?
                ORDER BY start_date ASC
                """,
                [clean_inst, cutoff],
            ).fetchall():
                sd = coerce_optional_date(raw_start)
                if sd is None:
                    continue
                ed = coerce_optional_date(raw_end)
                name_str = None if is_null(raw_name) else str(raw_name)
                flag = False if is_null(raw_is_st) else bool(raw_is_st)
                row_is_st = flag or _is_st_name(name_str)
                nc_rows.append((sd, ed, row_is_st, name_str))

        # Fetch ex-dividend markers: known ann_date <= cutoff, ex_date in [window_lo, cutoff],
        # strictly deduplicated to 1 marker per ex_date.
        ex_div_agg: dict[date, list[tuple[date, float | None, float | None]]] = {}
        if exists["dividend"]:
            for raw_ann, raw_ex, raw_cash, raw_bonus in con.execute(
                """
                SELECT ann_date, ex_date, cash_div_per_share, bonus_ratio
                FROM dividend
                WHERE instrument_id = ?
                  AND ann_date IS NOT NULL
                  AND ann_date <= ?
                  AND ex_date IS NOT NULL
                  AND ex_date >= ?
                  AND ex_date <= ?
                ORDER BY ex_date ASC, ann_date ASC
                """,
                [clean_inst, cutoff, window_lo, cutoff],
            ).fetchall():
                ann_d = coerce_optional_date(raw_ann)
                ex_d = coerce_optional_date(raw_ex)
                if ann_d is None or ex_d is None:
                    continue
                ex_div_agg.setdefault(ex_d, []).append(
                    (ann_d, to_finite_float(raw_cash), to_finite_float(raw_bonus))
                )

        ex_div_markers: list[ExDividendMarker] = []
        for ex_d in sorted(ex_div_agg):
            events = ex_div_agg[ex_d]
            ann_dates = tuple(sorted({ev[0] for ev in events}))
            cash_vals = [ev[1] for ev in events if ev[1] is not None]
            bonus_vals = [ev[2] for ev in events if ev[2] is not None]
            ex_div_markers.append(
                ExDividendMarker(
                    ex_date=ex_d,
                    ann_dates=ann_dates,
                    event_count=len(events),
                    total_cash_div_per_share=sum(cash_vals) if cash_vals else None,
                    total_bonus_ratio=sum(bonus_vals) if bonus_vals else None,
                )
            )

        bars: list[StockSessionBar] = []
        invalid_adj_days = 0
        for td in axis_dates:
            drow = daily_by_date.get(td)
            has_bar = drow is not None
            is_susp, is_res = suspend_flags.get(td, (False, False))

            raw_open = to_finite_float(drow[1]) if drow is not None else None
            raw_high = to_finite_float(drow[2]) if drow is not None else None
            raw_low = to_finite_float(drow[3]) if drow is not None else None
            raw_close = to_finite_float(drow[4]) if drow is not None else None
            raw_pre_close = to_finite_float(drow[5]) if drow is not None else None
            vol: int | None = None
            if drow is not None and not is_null(drow[6]):
                try:
                    vol = int(drow[6])
                except (TypeError, ValueError):
                    vol = None

            if is_susp:
                bar_status: BarStatus = "suspended"
            elif not has_bar:
                bar_status = "missing_bar"
            elif vol is not None and vol <= 0:
                bar_status = "zero_volume"
            else:
                bar_status = "traded"

            raw_up, raw_down = limit_by_date.get(td, (None, None))
            adj_fac = adj_by_date.get(td)
            adj_valid = adj_fac is not None and adj_fac > 0.0

            disp_open: float | None = None
            disp_high: float | None = None
            disp_low: float | None = None
            disp_close: float | None = None
            disp_up: float | None = None
            disp_down: float | None = None

            if price_mode == "raw":
                if bar_status == "traded":
                    disp_open = raw_open
                    disp_high = raw_high
                    disp_low = raw_low
                    disp_close = raw_close
                disp_up = raw_up
                disp_down = raw_down
            else:
                if adj_valid and adj_fac is not None:
                    if bar_status == "traded":
                        disp_open = raw_open * adj_fac if raw_open is not None else None
                        disp_high = raw_high * adj_fac if raw_high is not None else None
                        disp_low = raw_low * adj_fac if raw_low is not None else None
                        disp_close = raw_close * adj_fac if raw_close is not None else None
                    disp_up = raw_up * adj_fac if raw_up is not None else None
                    disp_down = raw_down * adj_fac if raw_down is not None else None
                elif bar_status == "traded" or raw_up is not None or raw_down is not None:
                    invalid_adj_days += 1

            pe_ttm, pb, circ_mv, total_mv, tr = basic_by_date.get(
                td, (None, None, None, None, None)
            )

            # Evaluate historical ST on td: [start_date, end_date), latest start_date wins,
            # same-start_date tie favors is_st=True (exact universe.py:82-112 rule).
            st_val: bool | None = None
            st_name: str | None = None
            if exists["namechange"]:
                best_key: tuple[date, bool] | None = None
                best_name: str | None = None
                for sd, ed, row_is_st, nm in nc_rows:
                    if sd > td:
                        continue
                    if ed is not None and td >= ed:
                        continue
                    cand_key = (sd, row_is_st)
                    if best_key is None or cand_key > best_key:
                        best_key = cand_key
                        best_name = nm
                if best_key is not None:
                    st_val = best_key[1]
                    st_name = best_name
                else:
                    st_val = False
                    st_name = None

            bars.append(
                StockSessionBar(
                    trade_date=td,
                    bar_status=bar_status,
                    is_explicit_suspend=is_susp,
                    is_resumption=is_res,
                    raw_open=raw_open,
                    raw_high=raw_high,
                    raw_low=raw_low,
                    raw_close=raw_close,
                    raw_pre_close=raw_pre_close,
                    raw_up_limit=raw_up,
                    raw_down_limit=raw_down,
                    adj_factor=adj_fac,
                    adj_factor_valid=adj_valid,
                    display_open=disp_open,
                    display_high=disp_high,
                    display_low=disp_low,
                    display_close=disp_close,
                    display_up_limit=disp_up,
                    display_down_limit=disp_down,
                    volume_shares=vol,
                    pe_ttm=pe_ttm,
                    pb=pb,
                    circ_mv_cny=circ_mv,
                    total_mv_cny=total_mv,
                    turnover_rate=tr,
                    is_st=st_val,
                    st_name=st_name,
                )
            )

        if invalid_adj_days > 0:
            warnings.append(
                f"Adjusted prices/limits omitted on {invalid_adj_days} session(s) due to "
                "missing or non-positive/non-finite adj_factor (never defaulted to 1.0)."
            )

        return StockOverviewResult(
            data_dir=root,
            store_state="ready",
            instrument_id=clean_inst,
            price_mode=price_mode,
            start_date=axis_dates[0],
            end_date=resolved_end,
            cutoff_date=cutoff,
            calendar_complete=calendar_complete,
            metadata=metadata,
            bars=tuple(bars),
            ex_dividend_markers=tuple(ex_div_markers),
            available_tables=available,
            missing_tables=missing,
            invalid_adj_factor_days=invalid_adj_days,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)


def _resolve_financial_fields(
    *,
    field_group: str | None,
    fields: Sequence[str] | None,
) -> tuple[str | None, tuple[str, ...]]:
    if field_group is not None and field_group not in FINANCIAL_FIELD_GROUPS:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"unknown financial field_group {field_group!r}; "
                f"expected one of {FINANCIAL_GROUP_ORDER}"
            ),
            details={"field_group": repr(field_group)},
        )
    if fields is not None:
        selected: list[str] = []
        seen: set[str] = set()
        for raw_f in fields:
            f = raw_f.strip()
            if f not in _ALL_FINANCIAL_FIELDS_SET:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"unknown financial_pit field {raw_f!r}",
                    details={"field": repr(raw_f)},
                )
            if field_group is not None and _FIELD_TO_GROUP[f] != field_group:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"field {f!r} does not belong to group {field_group!r}",
                    details={"field": f, "field_group": field_group},
                )
            if f not in seen:
                seen.add(f)
                selected.append(f)
        if not selected:
            raise QuantError(
                code=CFG_INVALID,
                message="fields filter must select at least one canonical financial_pit field",
            )
        return field_group, tuple(selected)

    if field_group is not None:
        return field_group, FINANCIAL_FIELD_GROUPS[field_group]
    return None, ALL_FINANCIAL_FIELDS


def _compute_effective_status(
    ann_date: date,
    *,
    open_dates: list[date],
    cutoff: date,
) -> tuple[date | None, EffectiveStatus]:
    if not open_dates:
        return None, "unverified_no_calendar"
    if ann_date < open_dates[0]:
        return ann_date, "legacy_pre_calendar_unverified"
    idx = bisect_right(open_dates, ann_date)
    if idx >= len(open_dates):
        return None, "pending_no_next_session"
    eff = open_dates[idx]
    if eff <= cutoff:
        return eff, "verified"
    return eff, "pending_after_cutoff"


def query_financial_pit(
    data_dir: Path,
    instrument_id: str,
    *,
    cutoff_date: date | None = None,
    field_group: str | None = None,
    fields: Sequence[str] | None = None,
    today: date | None = None,
) -> FinancialPitResult:
    """Query the Financial PIT panel (Tab 2) using strict §3.2 cutoff & +1 shift rules."""
    clean_inst = instrument_id.strip()
    if not clean_inst:
        raise QuantError(
            code=CFG_INVALID,
            message="instrument_id must not be empty",
            details={"instrument_id": repr(instrument_id)},
        )
    if cutoff_date is not None:
        validate_date(cutoff_date, label="cutoff_date")
    if today is not None:
        validate_date(today, label="today")

    resolved_group, selected_fields = _resolve_financial_fields(
        field_group=field_group,
        fields=fields,
    )
    today_sh = today if today is not None else today_shanghai()
    fin_tables = ("trade_cal", "daily", "financial_pit")

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        hint = (
            f"Data directory does not exist: {root}. Run `qw data sync` first."
            if state == "missing_root"
            else f"Canonical directory does not exist: {canonical_dir}. Run `qw data sync` first."
        )
        return FinancialPitResult(
            data_dir=root,
            store_state=state,
            instrument_id=clean_inst,
            selected_group=resolved_group,
            selected_fields=selected_fields,
            cutoff_date=cutoff_date,
            cutoff_mode="empty_no_market_or_cal",
            has_usable_calendar=False,
            has_market_data=False,
            can_plot_trend=False,
            trend_points=(),
            revision_rows=(),
            available_tables=(),
            missing_tables=fin_tables,
            warnings=(hint,),
        )

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> FinancialPitResult:
        exists: dict[str, bool] = {
            "trade_cal": _register_standard_dataset(con, cdir, "trade_cal"),
            "daily": _register_standard_dataset(con, cdir, "daily"),
            "financial_pit": _register_financial_pit_for_instrument(con, cdir, clean_inst),
        }
        available = tuple(ds for ds in fin_tables if exists[ds])
        missing = tuple(ds for ds in fin_tables if not exists[ds])
        warnings: list[str] = []

        open_dates = _register_trade_cal_dedup(con)
        has_usable_calendar = bool(open_dates)
        open_le_today = [d for d in open_dates if d <= today_sh]

        latest_daily_row = con.execute(
            "SELECT MAX(trade_date) FROM daily WHERE trade_date <= ?",
            [today_sh],
        ).fetchone()
        latest_daily_le_today = (
            coerce_optional_date(latest_daily_row[0]) if latest_daily_row is not None else None
        )
        has_market_data = latest_daily_le_today is not None

        # Resolve cutoff strictly per §3.2 Truth Table.
        resolved_cutoff: date | None
        cutoff_mode: CutoffMode
        can_plot_trend: bool

        if cutoff_date is not None:
            resolved_cutoff = cutoff_date
            if has_usable_calendar:
                cutoff_mode = "explicit_with_calendar"
                can_plot_trend = True
            else:
                cutoff_mode = "explicit_no_calendar"
                can_plot_trend = False
                warnings.append(
                    "trade_cal is missing or contains no open sessions; "
                    "unverified PIT trend is omitted."
                )
        elif has_usable_calendar and latest_daily_le_today is not None:
            upper = min(latest_daily_le_today, today_sh)
            idx = bisect_right(open_dates, upper) - 1
            if idx >= 0:
                resolved_cutoff = open_dates[idx]
                cutoff_mode = "market_and_calendar"
                can_plot_trend = True
            else:
                resolved_cutoff = upper
                cutoff_mode = "daily_only_no_calendar"
                can_plot_trend = False
                warnings.append(
                    "trade_cal has no open session on or before latest daily date; "
                    "using latest daily date as unverified revision cutoff and omitting trend."
                )
        elif has_usable_calendar:
            if open_le_today:
                resolved_cutoff = open_le_today[-1]
                cutoff_mode = "calendar_only_no_daily"
                can_plot_trend = True
                warnings.append(
                    "No canonical daily market data found; default cutoff uses latest open "
                    "calendar session on or before Shanghai today."
                )
            else:
                resolved_cutoff = None
                cutoff_mode = "empty_no_market_or_cal"
                can_plot_trend = False
                warnings.append("No market data or non-future open calendar session available.")
        elif latest_daily_le_today is not None:
            resolved_cutoff = latest_daily_le_today
            cutoff_mode = "daily_only_no_calendar"
            can_plot_trend = False
            warnings.append(
                "trade_cal is missing or contains no open sessions; using latest non-future "
                "daily date as unverified calendar-day revision cutoff and omitting trend."
            )
        else:
            resolved_cutoff = None
            cutoff_mode = "empty_no_market_or_cal"
            can_plot_trend = False
            warnings.append(
                "Neither canonical daily market data nor a usable trade_cal is available."
            )

        if not exists["financial_pit"]:
            warnings.append("financial_pit table is missing.")

        if resolved_cutoff is None or not exists["financial_pit"]:
            return FinancialPitResult(
                data_dir=root,
                store_state="ready",
                instrument_id=clean_inst,
                selected_group=resolved_group,
                selected_fields=selected_fields,
                cutoff_date=resolved_cutoff,
                cutoff_mode=cutoff_mode,
                has_usable_calendar=has_usable_calendar,
                has_market_data=has_market_data,
                can_plot_trend=can_plot_trend,
                trend_points=(),
                revision_rows=(),
                available_tables=available,
                missing_tables=missing,
                warnings=tuple(warnings),
            )

        placeholders = ", ".join("?" for _ in selected_fields)
        null_ann_row = con.execute(
            f"""
            SELECT COUNT(*)
            FROM financial_pit
            WHERE instrument_id = ?
              AND field IN ({placeholders})
              AND ann_date IS NULL
            """,
            [clean_inst, *selected_fields],
        ).fetchone()
        null_ann_count = int(null_ann_row[0]) if null_ann_row and null_ann_row[0] else 0
        if null_ann_count > 0:
            warnings.append(
                f"Excluded {null_ann_count} financial_pit row(s) with missing ann_date."
            )

        raw_rows = con.execute(
            f"""
            SELECT
                field,
                statement,
                metric_kind,
                report_period,
                report_period_end,
                ann_date,
                update_flag,
                report_type,
                value,
                source
            FROM financial_pit
            WHERE instrument_id = ?
              AND field IN ({placeholders})
              AND ann_date IS NOT NULL
              AND ann_date <= ?
            """,
            [clean_inst, *selected_fields, resolved_cutoff],
        ).fetchall()

        @dataclass(frozen=True)
        class _ParsedFinRow:
            idx: int
            field: str
            field_group: str
            statement: str
            metric_kind: str
            report_period: int
            report_period_end: date
            ann_date: date
            effective_date: date | None
            effective_status: EffectiveStatus
            update_flag: int
            report_type: str
            value: float | None
            source: str | None

        parsed: list[_ParsedFinRow] = []
        ann_dates_by_key: dict[tuple[str, int], set[date]] = {}
        legacy_count = 0
        pending_no_next_count = 0

        for row_idx, r in enumerate(raw_rows):
            field_name = str(r[0])
            statement = "" if is_null(r[1]) else str(r[1])
            metric_kind = "" if is_null(r[2]) else str(r[2])
            if is_null(r[3]) or is_null(r[4]):
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"financial_pit row for {clean_inst}/{field_name} has NULL "
                        "report_period or report_period_end"
                    ),
                    details={"instrument_id": clean_inst, "field": field_name},
                )
            rep_period = int(r[3])
            rep_period_end = coerce_optional_date(r[4])
            ann_d = coerce_optional_date(r[5])
            if rep_period_end is None or ann_d is None:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"financial_pit row for {clean_inst}/{field_name} has invalid "
                        "report_period_end or ann_date"
                    ),
                    details={"instrument_id": clean_inst, "field": field_name},
                )

            uflag = validate_financial_update_flag_scalar(
                r[6],
                error_code=DATA_QUALITY_BLOCKER,
                context={
                    "instrument_id": clean_inst,
                    "field": field_name,
                    "report_period": rep_period,
                    "ann_date": ann_d.isoformat(),
                },
            )
            rep_type = "1" if is_null(r[7]) else str(r[7])
            val = to_finite_float(r[8])
            src = None if is_null(r[9]) else str(r[9])

            eff_date, eff_status = _compute_effective_status(
                ann_d,
                open_dates=open_dates,
                cutoff=resolved_cutoff,
            )
            if eff_status == "legacy_pre_calendar_unverified":
                legacy_count += 1
            elif eff_status == "pending_no_next_session":
                pending_no_next_count += 1

            item = _ParsedFinRow(
                idx=row_idx,
                field=field_name,
                field_group=_FIELD_TO_GROUP[field_name],
                statement=statement,
                metric_kind=metric_kind,
                report_period=rep_period,
                report_period_end=rep_period_end,
                ann_date=ann_d,
                effective_date=eff_date,
                effective_status=eff_status,
                update_flag=uflag,
                report_type=rep_type,
                value=val,
                source=src,
            )
            parsed.append(item)
            ann_dates_by_key.setdefault((field_name, rep_period), set()).add(ann_d)

        if legacy_count > 0:
            warnings.append(
                f"{legacy_count} disclosure row(s) precede the earliest trade_cal open session; "
                "retained raw ann_date as unverified legacy fallback and separated from "
                "verified trend."
            )
        if pending_no_next_count > 0:
            warnings.append(
                f"{pending_no_next_count} disclosure row(s) lack a successor open trading session "
                "in trade_cal and are marked pending effective (待生效)."
            )

        # Select winning trend version per (field, report_period) when trend is permitted.
        winners: dict[tuple[str, int], _ParsedFinRow] = {}
        if can_plot_trend:
            for item in parsed:
                if item.effective_status not in ("verified", "legacy_pre_calendar_unverified"):
                    continue
                if item.effective_date is None or item.effective_date > resolved_cutoff:
                    continue
                if item.value is None:
                    continue
                key = (item.field, item.report_period)
                prev = winners.get(key)
                cand_rank = (
                    item.effective_date,
                    item.update_flag,
                    item.ann_date,
                    FINANCIAL_REPORT_TYPE_PRIORITY.get(item.report_type, 0),
                )
                if prev is None:
                    winners[key] = item
                else:
                    assert prev.effective_date is not None
                    prev_rank = (
                        prev.effective_date,
                        prev.update_flag,
                        prev.ann_date,
                        FINANCIAL_REPORT_TYPE_PRIORITY.get(prev.report_type, 0),
                    )
                    if cand_rank > prev_rank:
                        winners[key] = item

        winner_indices = {w.idx for w in winners.values()}

        trend_points_list: list[FinancialTrendPoint] = []
        for w in sorted(
            winners.values(),
            key=lambda it: (it.field, it.report_period_end, it.report_period),
        ):
            assert w.effective_date is not None
            assert w.value is not None
            trend_points_list.append(
                FinancialTrendPoint(
                    field=w.field,
                    field_group=w.field_group,
                    statement=w.statement,
                    metric_kind=w.metric_kind,
                    report_period=w.report_period,
                    report_period_end=w.report_period_end,
                    ann_date=w.ann_date,
                    effective_date=w.effective_date,
                    effective_status=w.effective_status,
                    is_legacy_unverified=(
                        w.effective_status == "legacy_pre_calendar_unverified"
                    ),
                    update_flag=w.update_flag,
                    report_type=w.report_type,
                    value=w.value,
                    source=w.source,
                )
            )

        # Revision table: ALL ann_date <= cutoff sorted by:
        # ann_date DESC, report_period ASC, field ASC, update_flag DESC.
        sorted_revisions = sorted(
            parsed,
            key=lambda it: (
                -it.ann_date.toordinal(),
                it.report_period,
                it.field,
                -it.update_flag,
                it.report_type,
            ),
        )
        revision_rows_list: list[FinancialRevisionRow] = []
        for it in sorted_revisions:
            multi_ann = len(ann_dates_by_key[(it.field, it.report_period)]) > 1
            flag_rev = it.update_flag == 1
            if flag_rev and multi_ann:
                reason = "重述(update_flag=1)+多公告日"
            elif flag_rev:
                reason = "重述(update_flag=1)"
            elif multi_ann:
                reason = "多公告日"
            else:
                reason = ""
            revision_rows_list.append(
                FinancialRevisionRow(
                    field=it.field,
                    field_group=it.field_group,
                    statement=it.statement,
                    metric_kind=it.metric_kind,
                    report_period=it.report_period,
                    report_period_end=it.report_period_end,
                    ann_date=it.ann_date,
                    effective_date=it.effective_date,
                    effective_status=it.effective_status,
                    effective_status_label=EFFECTIVE_STATUS_LABELS[it.effective_status],
                    update_flag=it.update_flag,
                    report_type=it.report_type,
                    value=it.value,
                    source=it.source,
                    in_trend=(it.idx in winner_indices),
                    is_revision_highlight=(flag_rev or multi_ann),
                    revision_reason=reason,
                )
            )

        return FinancialPitResult(
            data_dir=root,
            store_state="ready",
            instrument_id=clean_inst,
            selected_group=resolved_group,
            selected_fields=selected_fields,
            cutoff_date=resolved_cutoff,
            cutoff_mode=cutoff_mode,
            has_usable_calendar=has_usable_calendar,
            has_market_data=has_market_data,
            can_plot_trend=can_plot_trend,
            trend_points=tuple(trend_points_list),
            revision_rows=tuple(revision_rows_list),
            available_tables=available,
            missing_tables=missing,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)


def query_quality_log(
    data_dir: Path,
    *,
    scope: str | None = None,
    layer: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    sort_by: str = "trade_date",
    descending: bool = True,
) -> QualityLogQueryResult:
    """Read ``quality_log`` through #85's strict Arrow validation and SQL legacy projection.

    Raises ``QuantError(DATA_QUALITY_BLOCKER)`` if existing ``evidence_seq``,
    ``data_generation``, or ``policy_fingerprint`` columns are corrupted.
    """
    if sort_by not in _QUALITY_LOG_SORT_WHITELIST:
        raise QuantError(
            code=CFG_INVALID,
            message=f"unsupported quality_log sort column: {sort_by!r}",
            details={"sort_by": repr(sort_by), "allowed": list(QUALITY_LOG_COLUMNS)},
        )
    if start_date is not None:
        validate_date(start_date, label="start_date")
    if end_date is not None:
        validate_date(end_date, label="end_date")
    if start_date is not None and end_date is not None and start_date > end_date:
        raise QuantError(
            code=CFG_INVALID,
            message=f"start_date ({start_date}) must be <= end_date ({end_date})",
            details={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()},
        )

    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        return QualityLogQueryResult(
            data_dir=root,
            store_state=state,
            table_exists=False,
            rows=(),
            warnings=(f"Canonical data store is not ready ({state}): {root}",),
        )

    norm_scope = normalize_quality_scope(scope) if scope is not None else None
    clean_layer = layer.strip() if layer is not None and layer.strip() else None

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> QualityLogQueryResult:
        exists = _register_quality_log(con, cdir)
        if not exists:
            return QualityLogQueryResult(
                data_dir=root,
                store_state="ready",
                table_exists=False,
                rows=(),
                warnings=("quality_log table is missing.",),
            )

        where_clauses: list[str] = []
        params: list[Any] = []
        if norm_scope is not None:
            where_clauses.append("scope = ?")
            params.append(norm_scope)
        if clean_layer is not None:
            where_clauses.append("layer = ?")
            params.append(clean_layer)
        if start_date is not None:
            where_clauses.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where_clauses.append("trade_date <= ?")
            params.append(end_date)

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        direction = "DESC" if descending else "ASC"
        cols_sql = ", ".join(f'"{col}"' for col in QUALITY_LOG_COLUMNS)
        order_sql = (
            f'ORDER BY "{sort_by}" {direction} NULLS LAST, '
            f'"checked_at" DESC NULLS LAST, "evidence_seq" DESC'
        )
        raw_rows = con.execute(
            f'SELECT {cols_sql} FROM "quality_log" {where_sql} {order_sql}',
            params,
        ).fetchall()

        result_rows: list[QualityLogRow] = []
        for r in raw_rows:
            td = coerce_optional_date(r[0])
            if td is None:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message="quality_log row has NULL trade_date",
                )
            checked_at = r[6] if isinstance(r[6], datetime) else None
            available_at = r[7] if isinstance(r[7], datetime) else None
            result_rows.append(
                QualityLogRow(
                    trade_date=td,
                    layer=None if is_null(r[1]) else str(r[1]),
                    scope=str(r[2]),
                    status=None if is_null(r[3]) else str(r[3]),
                    blocker_count=None if is_null(r[4]) else int(r[4]),
                    warning_count=None if is_null(r[5]) else int(r[5]),
                    checked_at=checked_at,
                    available_at=available_at,
                    availability_basis=None if is_null(r[8]) else str(r[8]),
                    report_uri=None if is_null(r[9]) else str(r[9]),
                    data_generation=None if is_null(r[10]) else int(r[10]),
                    policy_fingerprint=None if is_null(r[11]) else str(r[11]),
                    evidence_seq=int(r[12]),
                )
            )
        return QualityLogQueryResult(
            data_dir=root,
            store_state="ready",
            table_exists=True,
            rows=tuple(result_rows),
            warnings=(),
        )

    return _run_guarded_query(root, canonical_dir, _run)


from qw.viz._health_queries import (  # noqa: E402
    CANONICAL_HEATMAP_ROWS,
    DEFAULT_REVISIONS_LIMIT,
    MAX_REVISIONS_LIMIT,
    VALID_QUALITY_LAYERS,
    VALID_QUALITY_STATUSES,
    BenchmarkCoverageSummary,
    HealthCoveragePoint,
    HealthInspectionResult,
    HeatmapCellState,
    QualityHeatmapCell,
    QualityHeatmapRowSpec,
    RevisionLogRow,
    query_health_inspection,
)
from qw.viz._industry_queries import (  # noqa: E402
    ALLOWED_UI_PAGE_SIZES,
    INDUSTRY_DETAIL_SORT_WHITELIST,
    MAX_DRILLDOWN_PAGE_SIZE,
    UNCLASSIFIED_INDUSTRY,
    DrilldownColorBy,
    DrilldownXMetric,
    DrilldownYMode,
    IndustryBubblePoint,
    IndustryCrossSectionResult,
    IndustryDetailRow,
    IndustryDrilldownResult,
    IndustrySummaryRow,
    UniverseSource,
    query_industry_cross_section,
    query_industry_drilldown,
)

__all__ = [
    "ALL_FINANCIAL_FIELDS",
    "ALLOWED_UI_PAGE_SIZES",
    "BarStatus",
    "BenchmarkCoverageSummary",
    "CANONICAL_HEATMAP_ROWS",
    "CutoffMode",
    "DEFAULT_REVISIONS_LIMIT",
    "DrilldownColorBy",
    "DrilldownXMetric",
    "DrilldownYMode",
    "EFFECTIVE_STATUS_LABELS",
    "EffectiveStatus",
    "ExDividendMarker",
    "FINANCIAL_FIELD_GROUPS",
    "FINANCIAL_GROUP_ORDER",
    "FinancialPitResult",
    "FinancialRevisionRow",
    "FinancialTrendPoint",
    "HealthCoveragePoint",
    "HealthInspectionResult",
    "HeatmapCellState",
    "INDUSTRY_DETAIL_SORT_WHITELIST",
    "IndustryBubblePoint",
    "IndustryCrossSectionResult",
    "IndustryDetailRow",
    "IndustryDrilldownResult",
    "IndustrySummaryRow",
    "InstrumentOption",
    "InstrumentSearchResult",
    "MAX_DRILLDOWN_PAGE_SIZE",
    "MAX_REVISIONS_LIMIT",
    "PriceMode",
    "QualityHeatmapCell",
    "QualityHeatmapRowSpec",
    "QualityLogQueryResult",
    "QualityLogRow",
    "RevisionLogRow",
    "SHANGHAI_TZ",
    "StockMetadata",
    "StockOverviewResult",
    "StockSessionBar",
    "StoreOverview",
    "StoreState",
    "UNCLASSIFIED_INDUSTRY",
    "UniverseSource",
    "VALID_QUALITY_LAYERS",
    "VALID_QUALITY_STATUSES",
    "enumerate_canonical_files",
    "query_financial_pit",
    "query_health_inspection",
    "query_industry_cross_section",
    "query_industry_drilldown",
    "query_quality_log",
    "query_stock_overview",
    "query_store_overview",
    "search_instruments",
    "today_shanghai",
]
