"""Read-only Health Inspection queries (Tab 4) using in-memory DuckDB.

Hard invariants:
- Never instantiate ``DataStore`` or open/attach ``qw.duckdb``.
- Always execute inside ``canonical_read_guard`` with a short-lived ``:memory:`` DuckDB.
- Corrupt ``quality_log`` (e.g. bad ``evidence_seq``) is isolated to the QA heatmap
  sub-panel as a clear ``DATA_QUALITY_BLOCKER`` warning without renumbering or breaking
  Coverage, Benchmark, Revisions, or Tabs 1–3.
- QA heatmap is strictly informational and NEVER acts as an export readiness gate.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, Literal

import duckdb

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.data._pit_helpers import coerce_optional_date, is_null, validate_date
from qw.data.store import CANONICAL_SPECS

HeatmapCellState = Literal[
    "pass",
    "warning",
    "blocked",
    "unchecked",
    "not_applicable",
    "invalid",
]

VALID_QUALITY_STATUSES: Final[frozenset[str]] = frozenset({"pass", "warning", "blocked"})
VALID_QUALITY_LAYERS: Final[frozenset[str]] = frozenset({"layer1", "layer2", "layer3"})
DEFAULT_REVISIONS_LIMIT: Final[int] = 100
MAX_REVISIONS_LIMIT: Final[int] = 1000

CANONICAL_HEATMAP_ROWS: Final[tuple[tuple[str, str, str, bool], ...]] = (
    ("market", "layer1", "market / layer1", False),
    ("market", "layer2", "market / layer2", False),
    ("market", "layer3", "market / layer3", False),
    ("financial_pit", "layer1", "financial_pit / layer1", False),
    ("financial_pit", "layer2", "financial_pit / layer2 (N/A)", True),
    ("financial_pit", "layer3", "financial_pit / layer3 (N/A)", True),
)

_HEALTH_TABLES: Final[tuple[str, ...]] = (
    "trade_cal",
    "daily",
    "suspend",
    "index_daily",
    "quality_log",
    "revisions_log",
)

_PYTHON_WHITESPACE_CODEPOINTS: Final[tuple[int, ...]] = tuple(
    cp for cp in range(0x110000) if chr(cp).isspace()
)
_DUCKDB_WHITESPACE_SQL: Final[str] = " || ".join(
    f"chr({cp})" for cp in _PYTHON_WHITESPACE_CODEPOINTS
)
_RESUMPTION_UPPER_SQL: Final[str] = "('R', 'RESUME', 'RESUMED', '复牌')"


@dataclass(frozen=True)
class HealthCoveragePoint:
    """Single session's daily coverage and deduplicated confirmed suspension counts."""

    trade_date: date
    daily_coverage_count: int | None
    confirmed_suspended_count: int | None
    zero_volume_count: int | None


@dataclass(frozen=True)
class BenchmarkCoverageSummary:
    """Independent benchmark (``index_daily``) coverage summary for one ``index_id``."""

    index_id: str
    covered_sessions: int
    earliest_date: date
    latest_date: date
    dates: tuple[date, ...]


@dataclass(frozen=True)
class QualityHeatmapRowSpec:
    """Y-axis row specification for the QA latest-record heatmap."""

    scope: str
    layer: str | None
    label: str
    is_not_applicable: bool
    is_extra_invalid_row: bool


@dataclass(frozen=True)
class QualityHeatmapCell:
    """One ``(scope, layer, trade_date)`` cell in the QA latest-record heatmap."""

    trade_date: date
    scope: str
    layer: str | None
    row_label: str
    state: HeatmapCellState
    raw_status: str | None
    raw_layer: str | None
    blocker_count: int | None
    warning_count: int | None
    checked_at: datetime | None
    data_generation: int | None
    policy_fingerprint: str | None
    evidence_seq: int | None
    report_uri: str | None
    is_closed_calendar_day: bool


@dataclass(frozen=True)
class RevisionLogRow:
    """One row from ``revisions_log`` with deterministic physical read-only tie-break metadata."""

    logged_at: datetime | None
    dataset: str | None
    instrument_id: str | None
    trade_date: date | None
    field: str | None
    old_value: str | None
    new_value: str | None
    source: str | None
    rel_path: str
    physical_row_number: int


@dataclass(frozen=True)
class HealthInspectionResult:
    """Complete read-only payload for the Health Inspection panel (Tab 4)."""

    data_dir: Path
    store_state: Literal["missing_root", "missing_canonical", "ready"]
    calendar_complete: bool
    has_daily: bool
    has_suspend: bool
    has_index_daily: bool
    has_quality_log: bool
    has_revisions_log: bool
    coverage_points: tuple[HealthCoveragePoint, ...]
    benchmarks: tuple[BenchmarkCoverageSummary, ...]
    qa_dates: tuple[date, ...]
    qa_row_specs: tuple[QualityHeatmapRowSpec, ...]
    qa_cells: tuple[QualityHeatmapCell, ...]
    qa_error_code: str | None
    qa_error_message: str | None
    revisions: tuple[RevisionLogRow, ...]
    total_revisions_count: int
    revisions_limit: int
    available_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    warnings: tuple[str, ...]


def _load_coverage_subpanel(
    con: duckdb.DuckDBPyConnection,
    *,
    has_daily: bool,
    has_suspend: bool,
    open_dates: list[date],
    start_date: date | None,
    end_date: date | None,
    today_sh: date,
    warnings: list[str],
) -> tuple[bool, tuple[HealthCoveragePoint, ...]]:
    calendar_complete = bool(open_dates)
    upper_bound = end_date if end_date is not None else today_sh

    if calendar_complete:
        axis_dates = [
            d
            for d in open_dates
            if (start_date is None or d >= start_date) and d <= upper_bound
        ]
    elif has_daily:
        warnings.append(
            "trade_cal 缺失或无开市日：日度覆盖已回退至 daily 观测日期，覆盖基线不完整。"
        )
        where_parts = ["trade_date IS NOT NULL", "trade_date <= ?"]
        params: list[Any] = [upper_bound]
        if start_date is not None:
            where_parts.append("trade_date >= ?")
            params.append(start_date)
        rows = con.execute(
            f"SELECT DISTINCT trade_date FROM daily WHERE {' AND '.join(where_parts)} "
            "ORDER BY trade_date ASC",
            params,
        ).fetchall()
        axis_dates = [
            d for (raw,) in rows if (d := coerce_optional_date(raw)) is not None
        ]
    else:
        warnings.append("trade_cal 与 daily 均缺失：无日度覆盖数据可展示。")
        axis_dates = []

    if not has_daily and calendar_complete:
        warnings.append("daily 表缺失：日度覆盖标的数与零成交量计数不可用。")
    if not has_suspend:
        warnings.append("suspend 表缺失：确认停牌数不可完整统计（仅可观测零成交量 bar）。")

    if not axis_dates:
        return calendar_complete, ()

    win_lo = axis_dates[0]
    win_hi = axis_dates[-1]

    daily_cov_by_date: dict[date, int] = {}
    zero_vol_by_date: dict[date, int] = {}
    if has_daily:
        for raw_td, cov_cnt, zv_cnt in con.execute(
            """
            SELECT
                trade_date,
                COUNT(DISTINCT instrument_id) AS cov_cnt,
                COUNT(DISTINCT instrument_id) FILTER (
                    WHERE volume_shares IS NOT NULL AND volume_shares <= 0
                ) AS zv_cnt
            FROM daily
            WHERE trade_date >= ? AND trade_date <= ?
              AND instrument_id IS NOT NULL
            GROUP BY trade_date
            """,
            [win_lo, win_hi],
        ).fetchall():
            td = coerce_optional_date(raw_td)
            if td is not None:
                daily_cov_by_date[td] = int(cov_cnt)
                zero_vol_by_date[td] = int(zv_cnt)

    # Deduplicated confirmed suspension count per date:
    # UNION of explicit suspend rows (is_suspend_type=True) and zero-volume daily bars.
    confirmed_susp_by_date: dict[date, int] = {}
    if has_suspend:
        if has_daily:
            susp_sql = f"""
                WITH explicit_susp AS (
                    SELECT DISTINCT trade_date, instrument_id
                    FROM suspend
                    WHERE trade_date >= ? AND trade_date <= ?
                      AND instrument_id IS NOT NULL
                      AND (
                          suspend_type IS NULL
                          OR trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}) = ''
                          OR upper(
                              trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL})
                          ) NOT IN {_RESUMPTION_UPPER_SQL}
                      )
                ),
                zero_vol AS (
                    SELECT DISTINCT trade_date, instrument_id
                    FROM daily
                    WHERE trade_date >= ? AND trade_date <= ?
                      AND instrument_id IS NOT NULL
                      AND volume_shares IS NOT NULL
                      AND volume_shares <= 0
                ),
                combined AS (
                    SELECT trade_date, instrument_id FROM explicit_susp
                    UNION
                    SELECT trade_date, instrument_id FROM zero_vol
                )
                SELECT trade_date, COUNT(*) AS cnt
                FROM combined
                GROUP BY trade_date
            """
            susp_params: list[Any] = [win_lo, win_hi, win_lo, win_hi]
        else:
            susp_sql = f"""
                SELECT trade_date, COUNT(DISTINCT instrument_id) AS cnt
                FROM suspend
                WHERE trade_date >= ? AND trade_date <= ?
                  AND instrument_id IS NOT NULL
                  AND (
                      suspend_type IS NULL
                      OR trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL}) = ''
                      OR upper(
                          trim(CAST(suspend_type AS VARCHAR), {_DUCKDB_WHITESPACE_SQL})
                      ) NOT IN {_RESUMPTION_UPPER_SQL}
                  )
                GROUP BY trade_date
            """
            susp_params = [win_lo, win_hi]

        for raw_td, cnt in con.execute(susp_sql, susp_params).fetchall():
            td = coerce_optional_date(raw_td)
            if td is not None:
                confirmed_susp_by_date[td] = int(cnt)

    points: list[HealthCoveragePoint] = []
    for td in axis_dates:
        points.append(
            HealthCoveragePoint(
                trade_date=td,
                daily_coverage_count=daily_cov_by_date.get(td, 0) if has_daily else None,
                confirmed_suspended_count=(
                    confirmed_susp_by_date.get(td, 0) if has_suspend else None
                ),
                zero_volume_count=zero_vol_by_date.get(td, 0) if has_daily else None,
            )
        )
    return calendar_complete, tuple(points)


def _load_benchmark_subpanel(
    con: duckdb.DuckDBPyConnection,
    *,
    has_index_daily: bool,
    start_date: date | None,
    end_date: date | None,
    warnings: list[str],
) -> tuple[BenchmarkCoverageSummary, ...]:
    if not has_index_daily:
        warnings.append("index_daily 表缺失：基准指数覆盖独立空态（不影响个股覆盖统计）。")
        return ()

    where_parts = ["index_id IS NOT NULL", "trade_date IS NOT NULL"]
    params: list[Any] = []
    if start_date is not None:
        where_parts.append("trade_date >= ?")
        params.append(start_date)
    if end_date is not None:
        where_parts.append("trade_date <= ?")
        params.append(end_date)

    rows = con.execute(
        f"""
        SELECT DISTINCT index_id, trade_date
        FROM index_daily
        WHERE {' AND '.join(where_parts)}
        ORDER BY index_id ASC, trade_date ASC
        """,
        params,
    ).fetchall()

    dates_by_idx: dict[str, list[date]] = {}
    for raw_id, raw_td in rows:
        td = coerce_optional_date(raw_td)
        if td is None:
            continue
        dates_by_idx.setdefault(str(raw_id), []).append(td)

    summaries: list[BenchmarkCoverageSummary] = []
    for idx_id in sorted(dates_by_idx):
        ds = dates_by_idx[idx_id]
        summaries.append(
            BenchmarkCoverageSummary(
                index_id=idx_id,
                covered_sessions=len(ds),
                earliest_date=ds[0],
                latest_date=ds[-1],
                dates=tuple(ds),
            )
        )
    return tuple(summaries)


def _load_qa_heatmap_subpanel(
    con: duckdb.DuckDBPyConnection,
    canonical_dir: Path,
    *,
    coverage_dates: tuple[date, ...],
    open_dates_set: set[date],
    calendar_complete: bool,
    start_date: date | None,
    end_date: date | None,
    warnings: list[str],
) -> tuple[
    bool,
    tuple[date, ...],
    tuple[QualityHeatmapRowSpec, ...],
    tuple[QualityHeatmapCell, ...],
    str | None,
    str | None,
]:
    """Load & validate ``quality_log`` heatmap with full error isolation on bad evidence."""
    from qw.viz.queries import _register_quality_log, enumerate_canonical_files

    has_qlog_files = bool(enumerate_canonical_files(canonical_dir, "quality_log"))
    if not has_qlog_files:
        warnings.append("quality_log 表缺失：QA 最新热图为空态。")
        return False, (), (), (), None, None

    try:
        _register_quality_log(con, canonical_dir)

        # Verify no NULL trade_date exists in quality_log (raises DATA_QUALITY_BLOCKER).
        null_td = con.execute(
            "SELECT 1 FROM quality_log WHERE trade_date IS NULL LIMIT 1"
        ).fetchone()
        if null_td is not None:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message="quality_log contains row(s) with NULL trade_date",
                details={"dataset": "quality_log"},
            )

        where_parts: list[str] = []
        params: list[Any] = []
        if start_date is not None:
            where_parts.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where_parts.append("trade_date <= ?")
            params.append(end_date)
        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""

        latest_rows = con.execute(
            f"""
            SELECT
                trade_date,
                layer,
                scope,
                status,
                blocker_count,
                warning_count,
                checked_at,
                data_generation,
                policy_fingerprint,
                evidence_seq,
                report_uri
            FROM (
                SELECT
                    trade_date,
                    layer,
                    scope,
                    status,
                    blocker_count,
                    warning_count,
                    checked_at,
                    data_generation,
                    policy_fingerprint,
                    evidence_seq,
                    report_uri,
                    ROW_NUMBER() OVER (
                        PARTITION BY
                            scope,
                            CASE WHEN layer IS NULL THEN 1 ELSE 0 END,
                            COALESCE(layer, ''),
                            trade_date
                        ORDER BY
                            checked_at DESC NULLS LAST,
                            evidence_seq DESC
                    ) AS _rn
                FROM quality_log
                {where_sql}
            )
            WHERE _rn = 1
            ORDER BY trade_date ASC, scope ASC, layer ASC NULLS LAST
            """,
            params,
        ).fetchall()
    except QuantError as exc:
        warnings.append(
            f"QA 热图已隔离 ({exc.code})：{exc.message}。"
            "未重新编号或伪造最新质量结论；其他巡检子面板与 Tabs 1–3 不受影响。"
        )
        return True, (), (), (), exc.code, exc.message

    latest_map: dict[tuple[str, str | None, date], tuple[Any, ...]] = {}
    qa_date_set: set[date] = set(coverage_dates)
    canonical_key_set = {(s, lay) for s, lay, _, _ in CANONICAL_HEATMAP_ROWS}
    extra_keys: set[tuple[str, str | None]] = set()

    for r in latest_rows:
        td = coerce_optional_date(r[0])
        if td is None:
            continue
        raw_layer = None if is_null(r[1]) else str(r[1])
        norm_scope = str(r[2])
        qa_date_set.add(td)
        latest_map[(norm_scope, raw_layer, td)] = r
        if (norm_scope, raw_layer) not in canonical_key_set:
            extra_keys.add((norm_scope, raw_layer))

    qa_dates = tuple(sorted(qa_date_set))
    if not qa_dates:
        return True, (), (), (), None, None

    row_specs: list[QualityHeatmapRowSpec] = [
        QualityHeatmapRowSpec(
            scope=sc,
            layer=lay,
            label=lbl,
            is_not_applicable=is_na,
            is_extra_invalid_row=False,
        )
        for sc, lay, lbl, is_na in CANONICAL_HEATMAP_ROWS
    ]
    for sc, lay in sorted(extra_keys, key=lambda k: (k[0], k[1] is None, k[1] or "")):
        lay_disp = "(NULL)" if lay is None else lay
        row_specs.append(
            QualityHeatmapRowSpec(
                scope=sc,
                layer=lay,
                label=f"{sc} / {lay_disp} [非法/扩展]",
                is_not_applicable=False,
                is_extra_invalid_row=True,
            )
        )

    cells: list[QualityHeatmapCell] = []
    invalid_cell_count = 0
    for spec in row_specs:
        for td in qa_dates:
            is_closed = calendar_complete and (td not in open_dates_set)
            rec = latest_map.get((spec.scope, spec.layer, td))
            if rec is None:
                state: HeatmapCellState = (
                    "not_applicable" if spec.is_not_applicable else "unchecked"
                )
                cells.append(
                    QualityHeatmapCell(
                        trade_date=td,
                        scope=spec.scope,
                        layer=spec.layer,
                        row_label=spec.label,
                        state=state,
                        raw_status=None,
                        raw_layer=spec.layer,
                        blocker_count=None,
                        warning_count=None,
                        checked_at=None,
                        data_generation=None,
                        policy_fingerprint=None,
                        evidence_seq=None,
                        report_uri=None,
                        is_closed_calendar_day=is_closed,
                    )
                )
                continue

            raw_layer = None if is_null(rec[1]) else str(rec[1])
            raw_status = None if is_null(rec[3]) else str(rec[3])
            blocker_cnt = None if is_null(rec[4]) else int(rec[4])
            warning_cnt = None if is_null(rec[5]) else int(rec[5])
            checked_at = rec[6] if isinstance(rec[6], datetime) else None
            data_gen = None if is_null(rec[7]) else int(rec[7])
            policy_fp = None if is_null(rec[8]) else str(rec[8])
            ev_seq = None if is_null(rec[9]) else int(rec[9])
            rep_uri = None if is_null(rec[10]) else str(rec[10])

            if (
                spec.is_not_applicable
                or spec.is_extra_invalid_row
                or raw_layer is None
                or raw_layer not in VALID_QUALITY_LAYERS
                or raw_status is None
                or raw_status not in VALID_QUALITY_STATUSES
            ):
                cell_state: HeatmapCellState = "invalid"
                invalid_cell_count += 1
            else:
                cell_state = raw_status  # type: ignore[assignment]

            cells.append(
                QualityHeatmapCell(
                    trade_date=td,
                    scope=spec.scope,
                    layer=spec.layer,
                    row_label=spec.label,
                    state=cell_state,
                    raw_status=raw_status,
                    raw_layer=raw_layer,
                    blocker_count=blocker_cnt,
                    warning_count=warning_cnt,
                    checked_at=checked_at,
                    data_generation=data_gen,
                    policy_fingerprint=policy_fp,
                    evidence_seq=ev_seq,
                    report_uri=rep_uri,
                    is_closed_calendar_day=is_closed,
                )
            )

    if invalid_cell_count > 0:
        warnings.append(
            f"quality_log 中存在 {invalid_cell_count} 格空/非法 status 或 layer 记录，"
            "已在热图中保留并标注为非法状态。"
        )

    return True, qa_dates, tuple(row_specs), tuple(cells), None, None


def _load_revisions_subpanel(
    con: duckdb.DuckDBPyConnection,
    root: Path,
    canonical_dir: Path,
    *,
    limit: int,
    warnings: list[str],
) -> tuple[bool, tuple[RevisionLogRow, ...], int]:
    """Load recent revisions with exact binary-order + physical read-only tie-breaking."""
    from qw.viz.queries import (
        _read_parquet_schema_strict,
        _sql_quote_path,
        enumerate_canonical_files,
    )

    files = enumerate_canonical_files(canonical_dir, "revisions_log")
    if not files:
        warnings.append("revisions_log 表缺失：修订日志为空态。")
        return False, (), 0

    expected_cols = list(CANONICAL_SPECS["revisions_log"].schema.names)
    file_selects: list[str] = []
    for path in sorted(files, key=lambda p: p.relative_to(root).as_posix()):
        schema = _read_parquet_schema_strict("revisions_log", path)
        present = set(schema.names)
        missing = [c for c in expected_cols if c not in present]
        if missing:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical revisions_log Parquet {path} is missing required column(s): "
                    f"{', '.join(missing)}"
                ),
                details={
                    "dataset": "revisions_log",
                    "path": str(path),
                    "missing_columns": missing,
                },
            )
        rel_path = path.relative_to(root).as_posix().replace("'", "''")
        quoted = _sql_quote_path(path)
        file_selects.append(
            "SELECT "
            "logged_at, "
            "CAST(dataset AS VARCHAR) AS dataset, "
            "CAST(instrument_id AS VARCHAR) AS instrument_id, "
            "CAST(trade_date AS DATE) AS trade_date, "
            "CAST(field AS VARCHAR) AS field, "
            "CAST(old_value AS VARCHAR) AS old_value, "
            "CAST(new_value AS VARCHAR) AS new_value, "
            "CAST(source AS VARCHAR) AS source, "
            f"CAST('{rel_path}' AS VARCHAR) AS rel_path, "
            "CAST(file_row_number AS BIGINT) AS physical_row_number "
            f"FROM read_parquet({quoted}, file_row_number=true)"
        )

    union_sql = " UNION ALL ".join(file_selects)
    con.execute(f"CREATE OR REPLACE TEMP VIEW revisions_ordered_src AS {union_sql}")

    total_row = con.execute("SELECT COUNT(*) FROM revisions_ordered_src").fetchone()
    total_count = int(total_row[0]) if total_row and total_row[0] is not None else 0

    # Exact §3.2 truth-table deterministic ordering:
    # logged_at DESC NULLS LAST, then dataset..source ASC NULLS LAST (UTF-8 binary order),
    # then canonical relative Parquet path ASC and 0-based physical row number ASC.
    raw_rows = con.execute(
        """
        SELECT
            logged_at,
            dataset,
            instrument_id,
            trade_date,
            field,
            old_value,
            new_value,
            source,
            rel_path,
            physical_row_number
        FROM revisions_ordered_src
        ORDER BY
            logged_at DESC NULLS LAST,
            dataset ASC NULLS LAST,
            instrument_id ASC NULLS LAST,
            trade_date ASC NULLS LAST,
            field ASC NULLS LAST,
            old_value ASC NULLS LAST,
            new_value ASC NULLS LAST,
            source ASC NULLS LAST,
            rel_path ASC,
            physical_row_number ASC
        LIMIT ?
        """,
        [limit],
    ).fetchall()

    rev_rows: list[RevisionLogRow] = []
    for r in raw_rows:
        rev_rows.append(
            RevisionLogRow(
                logged_at=r[0] if isinstance(r[0], datetime) else None,
                dataset=None if is_null(r[1]) else str(r[1]),
                instrument_id=None if is_null(r[2]) else str(r[2]),
                trade_date=coerce_optional_date(r[3]),
                field=None if is_null(r[4]) else str(r[4]),
                old_value=None if is_null(r[5]) else str(r[5]),
                new_value=None if is_null(r[6]) else str(r[6]),
                source=None if is_null(r[7]) else str(r[7]),
                rel_path=str(r[8]),
                physical_row_number=int(r[9]),
            )
        )
    return True, tuple(rev_rows), total_count


def query_health_inspection(
    data_dir: Path,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    revisions_limit: int = DEFAULT_REVISIONS_LIMIT,
    today: date | None = None,
) -> HealthInspectionResult:
    """Query the complete Health Inspection panel (Tab 4) inside one read guard."""
    from qw.viz.queries import (
        _check_store_state,
        _register_standard_dataset,
        _register_trade_cal_dedup,
        _run_guarded_query,
        today_shanghai,
    )

    if start_date is not None:
        validate_date(start_date, label="start_date")
    if end_date is not None:
        validate_date(end_date, label="end_date")
    if today is not None:
        validate_date(today, label="today")
    if start_date is not None and end_date is not None and start_date > end_date:
        raise QuantError(
            code=CFG_INVALID,
            message=f"start_date ({start_date}) must be <= end_date ({end_date})",
            details={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()},
        )
    if (
        isinstance(revisions_limit, bool)
        or not isinstance(revisions_limit, int)
        or revisions_limit < 1
        or revisions_limit > MAX_REVISIONS_LIMIT
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"revisions_limit must be an integer in [1, {MAX_REVISIONS_LIMIT}], "
                f"got {revisions_limit!r}"
            ),
            details={"revisions_limit": repr(revisions_limit)},
        )

    today_sh = today if today is not None else today_shanghai()
    root, canonical_dir, state = _check_store_state(data_dir)
    if state != "ready":
        hint = (
            f"Data directory does not exist: {root}. Run `qw data sync` first."
            if state == "missing_root"
            else f"Canonical directory does not exist: {canonical_dir}. Run `qw data sync` first."
        )
        return HealthInspectionResult(
            data_dir=root,
            store_state=state,
            calendar_complete=False,
            has_daily=False,
            has_suspend=False,
            has_index_daily=False,
            has_quality_log=False,
            has_revisions_log=False,
            coverage_points=(),
            benchmarks=(),
            qa_dates=(),
            qa_row_specs=(),
            qa_cells=(),
            qa_error_code=None,
            qa_error_message=None,
            revisions=(),
            total_revisions_count=0,
            revisions_limit=revisions_limit,
            available_tables=(),
            missing_tables=_HEALTH_TABLES,
            warnings=(hint,),
        )

    def _run(con: duckdb.DuckDBPyConnection, cdir: Path) -> HealthInspectionResult:
        warnings: list[str] = []
        has_cal = _register_standard_dataset(con, cdir, "trade_cal")
        has_daily = _register_standard_dataset(con, cdir, "daily")
        has_suspend = _register_standard_dataset(con, cdir, "suspend")
        has_index_daily = _register_standard_dataset(con, cdir, "index_daily")

        open_dates = _register_trade_cal_dedup(con)
        open_dates_set = set(open_dates)

        calendar_complete, coverage_points = _load_coverage_subpanel(
            con,
            has_daily=has_daily,
            has_suspend=has_suspend,
            open_dates=open_dates,
            start_date=start_date,
            end_date=end_date,
            today_sh=today_sh,
            warnings=warnings,
        )

        benchmarks = _load_benchmark_subpanel(
            con,
            has_index_daily=has_index_daily,
            start_date=start_date,
            end_date=end_date,
            warnings=warnings,
        )

        (
            has_quality_log,
            qa_dates,
            qa_row_specs,
            qa_cells,
            qa_err_code,
            qa_err_msg,
        ) = _load_qa_heatmap_subpanel(
            con,
            cdir,
            coverage_dates=tuple(p.trade_date for p in coverage_points),
            open_dates_set=open_dates_set,
            calendar_complete=calendar_complete,
            start_date=start_date,
            end_date=end_date,
            warnings=warnings,
        )

        has_revisions_log, revisions, total_rev = _load_revisions_subpanel(
            con,
            root,
            cdir,
            limit=revisions_limit,
            warnings=warnings,
        )

        presence = {
            "trade_cal": has_cal,
            "daily": has_daily,
            "suspend": has_suspend,
            "index_daily": has_index_daily,
            "quality_log": has_quality_log,
            "revisions_log": has_revisions_log,
        }
        available = tuple(ds for ds in _HEALTH_TABLES if presence[ds])
        missing = tuple(ds for ds in _HEALTH_TABLES if not presence[ds])

        return HealthInspectionResult(
            data_dir=root,
            store_state="ready",
            calendar_complete=calendar_complete,
            has_daily=has_daily,
            has_suspend=has_suspend,
            has_index_daily=has_index_daily,
            has_quality_log=has_quality_log,
            has_revisions_log=has_revisions_log,
            coverage_points=coverage_points,
            benchmarks=benchmarks,
            qa_dates=qa_dates,
            qa_row_specs=qa_row_specs,
            qa_cells=qa_cells,
            qa_error_code=qa_err_code,
            qa_error_message=qa_err_msg,
            revisions=revisions,
            total_revisions_count=total_rev,
            revisions_limit=revisions_limit,
            available_tables=available,
            missing_tables=missing,
            warnings=tuple(warnings),
        )

    return _run_guarded_query(root, canonical_dir, _run)
