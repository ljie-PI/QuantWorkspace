"""Parquet/DuckDB layered data store, merge iron laws, and sync checkpoints (p1 §2.2, §2.4)."""

from __future__ import annotations

import logging
import math
import os
import re
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qw.core.config import SourcesConfig
from qw.core.errors import CFG_INVALID, DATA_ADJ_SOURCE_MIXED, QuantError
from qw.core.models import QualityLayer, QualityLogRecord

logger = logging.getLogger(__name__)

CheckpointStatus = Literal["completed", "skipped", "failed"]

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_COMPACT_DATE_RE = re.compile(r"^[0-9]{8}$")
_YEAR_PARTITION_RE = re.compile(r"^year=([0-9]{4})$")


@dataclass(frozen=True)
class DatasetSpec:
    """Canonical Parquet schema and partitioning specification (p1 §2.2)."""

    name: str
    schema: pa.Schema
    key_columns: tuple[str, ...]
    partitioned_by_year: bool = False
    date_column: str | None = None
    instrument_column: str | None = "instrument_id"
    has_source: bool = True
    sort_columns: tuple[str, ...] = ()

    @property
    def columns(self) -> list[str]:
        return list(self.schema.names)


@dataclass(frozen=True)
class MergeResult:
    """Summary returned by canonical write/merge operations."""

    dataset: str
    source: str | None
    is_fallback: bool
    input_rows: int = 0
    inserted_rows: int = 0
    updated_rows: int = 0
    unchanged_rows: int = 0
    skipped_existing_rows: int = 0
    revisions_logged: int = 0
    partitions_written: list[Path] = field(default_factory=list)


@dataclass(frozen=True)
class SyncCheckpoint:
    """Resumable backfill/sync checkpoint stored in ``qw.duckdb``."""

    dataset: str
    checkpoint_key: str
    status: CheckpointStatus
    source: str | None
    row_count: int
    updated_at: datetime
    note: str | None = None


CANONICAL_SPECS: dict[str, DatasetSpec] = {
    "trade_cal": DatasetSpec(
        name="trade_cal",
        schema=pa.schema(
            [
                ("exchange", pa.string()),
                ("trade_date", pa.date32()),
                ("is_open", pa.bool_()),
            ]
        ),
        key_columns=("exchange", "trade_date"),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column=None,
        has_source=False,
        sort_columns=("trade_date", "exchange"),
    ),
    "stock_basic": DatasetSpec(
        name="stock_basic",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("symbol", pa.string()),
                ("exchange", pa.string()),
                ("board", pa.string()),
                ("list_status", pa.string()),
                ("list_date", pa.date32()),
                ("delist_date", pa.date32()),
            ]
        ),
        key_columns=("instrument_id",),
        partitioned_by_year=False,
        date_column=None,
        instrument_column="instrument_id",
        has_source=False,
        sort_columns=("instrument_id",),
    ),
    "namechange": DatasetSpec(
        name="namechange",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("name", pa.string()),
                ("start_date", pa.date32()),
                ("end_date", pa.date32()),
                ("is_st", pa.bool_()),
            ]
        ),
        key_columns=("instrument_id", "start_date"),
        partitioned_by_year=False,
        date_column="start_date",
        instrument_column="instrument_id",
        has_source=False,
        sort_columns=("instrument_id", "start_date"),
    ),
    "daily": DatasetSpec(
        name="daily",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("open", pa.float64()),
                ("high", pa.float64()),
                ("low", pa.float64()),
                ("close", pa.float64()),
                ("pre_close", pa.float64()),
                ("volume_shares", pa.int64()),
                ("turnover_cny", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "adj_factor": DatasetSpec(
        name="adj_factor",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("adj_factor", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "daily_basic": DatasetSpec(
        name="daily_basic",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("turnover_rate", pa.float64()),
                ("circ_mv_cny", pa.float64()),
                ("total_mv_cny", pa.float64()),
                ("pe_ttm", pa.float64()),
                ("pb", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "stk_limit": DatasetSpec(
        name="stk_limit",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("up_limit", pa.float64()),
                ("down_limit", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "suspend": DatasetSpec(
        name="suspend",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("suspend_type", pa.string()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "dividend": DatasetSpec(
        name="dividend",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("end_date", pa.date32()),
                ("ann_date", pa.date32()),
                ("record_date", pa.date32()),
                ("ex_date", pa.date32()),
                ("pay_date", pa.date32()),
                ("div_listdate", pa.date32()),
                ("cash_div_per_share", pa.float64()),
                ("bonus_ratio", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "end_date", "ex_date"),
        partitioned_by_year=False,
        date_column="ex_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("ex_date", "instrument_id", "end_date"),
    ),
    "index_daily": DatasetSpec(
        name="index_daily",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("index_id", pa.string()),
                ("open", pa.float64()),
                ("high", pa.float64()),
                ("low", pa.float64()),
                ("close", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("index_id", "trade_date"),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column="index_id",
        has_source=True,
        sort_columns=("trade_date", "index_id"),
    ),
    "industry_map": DatasetSpec(
        name="industry_map",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("industry_l1", pa.string()),
                ("effective_from", pa.date32()),
                ("effective_to", pa.date32()),
                ("pit_quality", pa.string()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "effective_from"),
        partitioned_by_year=False,
        date_column="effective_from",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("instrument_id", "effective_from"),
    ),
    "quality_log": DatasetSpec(
        name="quality_log",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("layer", pa.string()),
                ("status", pa.string()),
                ("blocker_count", pa.int64()),
                ("warning_count", pa.int64()),
                ("checked_at", pa.timestamp("us", tz="UTC")),
                ("available_at", pa.timestamp("us", tz="UTC")),
                ("availability_basis", pa.string()),
                ("report_uri", pa.string()),
            ]
        ),
        key_columns=(),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column=None,
        has_source=False,
        sort_columns=("trade_date", "checked_at"),
    ),
    "revisions_log": DatasetSpec(
        name="revisions_log",
        schema=pa.schema(
            [
                ("logged_at", pa.timestamp("us", tz="UTC")),
                ("dataset", pa.string()),
                ("instrument_id", pa.string()),
                ("trade_date", pa.date32()),
                ("field", pa.string()),
                ("old_value", pa.string()),
                ("new_value", pa.string()),
                ("source", pa.string()),
            ]
        ),
        key_columns=(),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("logged_at", "dataset", "instrument_id"),
    ),
}


def _validate_path_segment(value: str, *, label: str) -> str:
    text = value.strip()
    if (
        not text
        or "/" in text
        or "\\" in text
        or ".." in text
        or not _SAFE_SEGMENT_RE.match(text)
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid {label} path segment: {value!r}",
            details={label: value},
        )
    return text


def _format_partition_key(partition_key: str | date) -> str:
    if isinstance(partition_key, date):
        return partition_key.isoformat()
    return _validate_path_segment(partition_key, label="partition_key")


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        res = pd.isna(value)
        if isinstance(res, bool):
            return res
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
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            if _COMPACT_DATE_RE.match(text):
                return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
            return date.fromisoformat(text)
        except ValueError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"malformed date value: {value!r}",
                details={"value": repr(value), "error": str(exc)},
            ) from exc
    raise QuantError(
        code=CFG_INVALID,
        message=f"unsupported date value: {value!r}",
        details={"value": repr(value)},
    )


def _coerce_optional_timestamp(value: Any) -> datetime | None:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
    elif isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.strip())
        except ValueError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"malformed timestamp value: {value!r}",
                details={"value": repr(value), "error": str(exc)},
            ) from exc
    else:
        raise QuantError(
            code=CFG_INVALID,
            message=f"unsupported timestamp value: {value!r}",
            details={"value": repr(value)},
        )
    if dt.tzinfo is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"timestamp must be timezone-aware: {value!r}",
            details={"value": repr(value)},
        )
    return dt.astimezone(UTC)


def _coerce_optional_float(value: Any) -> float | None:
    if _is_null(value):
        return None
    if isinstance(value, Decimal):
        return float(value)
    return float(value)


def _coerce_optional_int(value: Any) -> int | None:
    if _is_null(value):
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, Decimal):
        return int(value)
    return int(value)


def _coerce_optional_bool(value: Any) -> bool | None:
    if _is_null(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in ("1", "true"):
            return True
        if norm in ("0", "false"):
            return False
    raise QuantError(
        code=CFG_INVALID,
        message=f"unsupported bool value: {value!r}",
        details={"value": repr(value)},
    )


def _coerce_optional_str(value: Any) -> str | None:
    if _is_null(value):
        return None
    return str(value)


def _df_to_arrow_table(df: pd.DataFrame, schema: pa.Schema) -> pa.Table:
    """Convert a DataFrame to an explicitly typed PyArrow Table matching ``schema``."""
    arrays: list[pa.Array] = []
    for fld in schema:
        raw_vals = df[fld.name].tolist() if len(df) > 0 else []
        dtype = fld.type
        coerced: list[Any]
        if pa.types.is_date32(dtype):
            coerced = [_coerce_optional_date(v) for v in raw_vals]
        elif pa.types.is_timestamp(dtype):
            coerced = [_coerce_optional_timestamp(v) for v in raw_vals]
        elif pa.types.is_floating(dtype):
            coerced = [_coerce_optional_float(v) for v in raw_vals]
        elif pa.types.is_integer(dtype):
            coerced = [_coerce_optional_int(v) for v in raw_vals]
        elif pa.types.is_boolean(dtype):
            coerced = [_coerce_optional_bool(v) for v in raw_vals]
        elif pa.types.is_string(dtype):
            coerced = [_coerce_optional_str(v) for v in raw_vals]
        else:
            coerced = raw_vals
        arrays.append(pa.array(coerced, type=dtype))
    return pa.Table.from_arrays(arrays, schema=schema)


def _arrow_to_df(table: pa.Table) -> pd.DataFrame:
    df: pd.DataFrame = table.to_pandas()
    return df


def _empty_df_for_spec(spec: DatasetSpec) -> pd.DataFrame:
    empty_table = pa.Table.from_arrays(
        [pa.array([], type=fld.type) for fld in spec.schema],
        schema=spec.schema,
    )
    return _arrow_to_df(empty_table)


def _atomic_write_parquet(table: pa.Table, target: Path) -> Path:
    """Atomically write a PyArrow table to Parquet via temp file + fsync + os.replace."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".tmp-{target.name}-{uuid.uuid4().hex[:8]}")
    try:
        with tmp.open("wb") as fh:
            pq.write_table(table, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    except BaseException:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise
    return target


def _arrow_type_to_duckdb(dtype: pa.DataType) -> str:
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMPTZ"
    if pa.types.is_floating(dtype):
        return "DOUBLE"
    if pa.types.is_integer(dtype):
        return "BIGINT"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    return "VARCHAR"


def _sql_quote_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _sort_df(df: pd.DataFrame, sort_columns: Sequence[str]) -> pd.DataFrame:
    if df.empty or not sort_columns:
        return df.reset_index(drop=True)
    return df.sort_values(
        by=list(sort_columns),
        ascending=True,
        na_position="last",
        kind="mergesort",
    ).reset_index(drop=True)


def _normalize_cell(value: Any) -> Any:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def _values_equal(old_val: Any, new_val: Any) -> bool:
    a = _normalize_cell(old_val)
    b = _normalize_cell(new_val)
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return bool(a == b)


def _format_rev_value(value: Any) -> str | None:
    norm = _normalize_cell(value)
    if norm is None:
        return None
    if isinstance(norm, date) and not isinstance(norm, datetime):
        return norm.isoformat()
    return str(norm)


def _row_key(row: dict[str, Any], key_columns: Sequence[str]) -> tuple[Any, ...]:
    return tuple(_normalize_cell(row[col]) for col in key_columns)


def _extract_revision_instrument(spec: DatasetSpec, row: dict[str, Any]) -> str:
    if spec.instrument_column is not None:
        val = _normalize_cell(row.get(spec.instrument_column))
        return str(val) if val is not None else ""
    if "exchange" in row:
        val = _normalize_cell(row.get("exchange"))
        return str(val) if val is not None else ""
    return ""


def _extract_revision_date(spec: DatasetSpec, row: dict[str, Any]) -> date | None:
    if spec.date_column is not None:
        return _coerce_optional_date(row.get(spec.date_column))
    return None


class DataStore:
    """Layered local Parquet + DuckDB store for raw archives and canonical market tables."""

    def __init__(
        self,
        root: Path,
        *,
        sources_config: SourcesConfig | None = None,
    ) -> None:
        self.root = Path(root)
        self.raw_dir = self.root / "raw"
        self.canonical_dir = self.root / "canonical"
        self.duckdb_path = self.root / "qw.duckdb"
        self._sources_config = sources_config
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.canonical_dir.mkdir(parents=True, exist_ok=True)
        self.init_duckdb()

    # ------------------------------------------------------------------
    # DuckDB connection, canonical views, and sync_checkpoints
    # ------------------------------------------------------------------

    @contextmanager
    def duckdb_connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Yield a short-lived DuckDB connection to ``qw.duckdb`` and close it cleanly."""
        con = duckdb.connect(str(self.duckdb_path))
        try:
            yield con
        finally:
            con.close()

    def init_duckdb(self) -> None:
        """Initialize ``qw.duckdb`` checkpoint table and all canonical views."""
        with self.duckdb_connection() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_checkpoints (
                    dataset VARCHAR NOT NULL,
                    checkpoint_key VARCHAR NOT NULL,
                    status VARCHAR NOT NULL,
                    source VARCHAR,
                    row_count BIGINT NOT NULL DEFAULT 0,
                    updated_at TIMESTAMPTZ NOT NULL,
                    note VARCHAR,
                    PRIMARY KEY (dataset, checkpoint_key)
                )
                """
            )
            for name in CANONICAL_SPECS:
                self._refresh_view_on_connection(con, name)

    def _refresh_view_on_connection(
        self,
        con: duckdb.DuckDBPyConnection,
        dataset: str,
    ) -> None:
        spec = self.get_spec(dataset)
        files = self.canonical_files(dataset)
        if not files:
            cols_sql = ", ".join(
                f"CAST(NULL AS {_arrow_type_to_duckdb(fld.type)}) AS {fld.name}"
                for fld in spec.schema
            )
            con.execute(f"CREATE OR REPLACE VIEW {spec.name} AS SELECT {cols_sql} WHERE FALSE")
            return

        if spec.partitioned_by_year:
            glob_expr = _sql_quote_path(
                self.canonical_dir / spec.name / "year=*" / "part.parquet"
            )
            con.execute(
                f"CREATE OR REPLACE VIEW {spec.name} AS "
                f"SELECT * FROM read_parquet('{glob_expr}', hive_partitioning=false)"
            )
        else:
            file_expr = _sql_quote_path(self.canonical_path(spec.name))
            con.execute(
                f"CREATE OR REPLACE VIEW {spec.name} AS "
                f"SELECT * FROM read_parquet('{file_expr}')"
            )

    def refresh_views(self, datasets: Sequence[str] | None = None) -> None:
        """Refresh DuckDB canonical views for specified datasets (or all)."""
        target_names = list(CANONICAL_SPECS) if datasets is None else list(datasets)
        with self.duckdb_connection() as con:
            for name in target_names:
                self._refresh_view_on_connection(con, name)

    def query(
        self,
        sql: str,
        params: Sequence[Any] | None = None,
    ) -> pd.DataFrame:
        """Execute a DuckDB SQL query against ``qw.duckdb`` and return a DataFrame."""
        with self.duckdb_connection() as con:
            if params is None:
                return con.execute(sql).fetchdf()
            return con.execute(sql, list(params)).fetchdf()

    def record_checkpoint(
        self,
        dataset: str,
        checkpoint_key: str,
        *,
        status: CheckpointStatus,
        source: str | None = None,
        row_count: int = 0,
        note: str | None = None,
    ) -> SyncCheckpoint:
        """Insert or update a ``sync_checkpoints`` entry in ``qw.duckdb``."""
        self.get_spec(dataset)
        now = datetime.now(UTC)
        with self.duckdb_connection() as con:
            con.execute(
                """
                INSERT INTO sync_checkpoints (
                    dataset, checkpoint_key, status, source, row_count, updated_at, note
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (dataset, checkpoint_key) DO UPDATE SET
                    status = EXCLUDED.status,
                    source = EXCLUDED.source,
                    row_count = EXCLUDED.row_count,
                    updated_at = EXCLUDED.updated_at,
                    note = EXCLUDED.note
                """,
                [dataset, checkpoint_key, status, source, int(row_count), now, note],
            )
        return SyncCheckpoint(
            dataset=dataset,
            checkpoint_key=checkpoint_key,
            status=status,
            source=source,
            row_count=int(row_count),
            updated_at=now,
            note=note,
        )

    def get_checkpoint(self, dataset: str, checkpoint_key: str) -> SyncCheckpoint | None:
        """Fetch a single checkpoint by ``(dataset, checkpoint_key)``."""
        with self.duckdb_connection() as con:
            row = con.execute(
                """
                SELECT dataset, checkpoint_key, status, source, row_count, updated_at, note
                FROM sync_checkpoints
                WHERE dataset = ? AND checkpoint_key = ?
                """,
                [dataset, checkpoint_key],
            ).fetchone()
        if row is None:
            return None
        return SyncCheckpoint(
            dataset=str(row[0]),
            checkpoint_key=str(row[1]),
            status=row[2],
            source=str(row[3]) if row[3] is not None else None,
            row_count=int(row[4]),
            updated_at=row[5],
            note=str(row[6]) if row[6] is not None else None,
        )

    def is_checkpoint_completed(self, dataset: str, checkpoint_key: str) -> bool:
        """Return True iff ``(dataset, checkpoint_key)`` is recorded as ``completed``."""
        cp = self.get_checkpoint(dataset, checkpoint_key)
        return cp is not None and cp.status == "completed"

    def list_checkpoints(
        self,
        dataset: str | None = None,
        status: CheckpointStatus | None = None,
    ) -> list[SyncCheckpoint]:
        """List checkpoints filtered optionally by ``dataset`` and/or ``status``."""
        clauses: list[str] = []
        params: list[Any] = []
        if dataset is not None:
            clauses.append("dataset = ?")
            params.append(dataset)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT dataset, checkpoint_key, status, source, row_count, updated_at, note "
            f"FROM sync_checkpoints{where_sql} ORDER BY dataset, checkpoint_key"
        )
        with self.duckdb_connection() as con:
            rows = con.execute(sql, params).fetchall()
        return [
            SyncCheckpoint(
                dataset=str(row[0]),
                checkpoint_key=str(row[1]),
                status=row[2],
                source=str(row[3]) if row[3] is not None else None,
                row_count=int(row[4]),
                updated_at=row[5],
                note=str(row[6]) if row[6] is not None else None,
            )
            for row in rows
        ]

    def clear_checkpoints(self, dataset: str | None = None) -> None:
        """Delete checkpoints for ``dataset`` (or all datasets if ``dataset is None``)."""
        with self.duckdb_connection() as con:
            if dataset is None:
                con.execute("DELETE FROM sync_checkpoints")
            else:
                con.execute("DELETE FROM sync_checkpoints WHERE dataset = ?", [dataset])

    # ------------------------------------------------------------------
    # Raw archive layer: raw/{provider}/{dataset}/{partition_key}.parquet
    # ------------------------------------------------------------------

    def raw_path(self, provider: str, dataset: str, partition_key: str | date) -> Path:
        """Return isolated path ``raw/{provider}/{dataset}/{key}.parquet``."""
        safe_provider = _validate_path_segment(provider, label="provider")
        safe_dataset = _validate_path_segment(dataset, label="dataset")
        safe_key = _format_partition_key(partition_key)
        return self.raw_dir / safe_provider / safe_dataset / f"{safe_key}.parquet"

    def write_raw(
        self,
        provider: str,
        dataset: str,
        df: pd.DataFrame,
        partition_key: str | date,
    ) -> Path:
        """Atomically archive raw provider data without overwriting other providers."""
        target = self.raw_path(provider, dataset, partition_key)
        table = pa.Table.from_pandas(df, preserve_index=False)
        return _atomic_write_parquet(table, target)

    def read_raw(
        self,
        provider: str,
        dataset: str,
        partition_key: str | date,
    ) -> pd.DataFrame:
        """Read a previously archived raw Parquet file."""
        target = self.raw_path(provider, dataset, partition_key)
        if not target.is_file():
            raise QuantError(
                code=CFG_INVALID,
                message=f"raw archive not found: {target}",
                details={"provider": provider, "dataset": dataset, "path": str(target)},
            )
        return _arrow_to_df(pq.read_table(target))

    def list_raw(self, provider: str, dataset: str) -> list[Path]:
        """List archived raw Parquet files for ``(provider, dataset)`` in sorted order."""
        safe_provider = _validate_path_segment(provider, label="provider")
        safe_dataset = _validate_path_segment(dataset, label="dataset")
        directory = self.raw_dir / safe_provider / safe_dataset
        if not directory.is_dir():
            return []
        return sorted(p for p in directory.glob("*.parquet") if not p.name.startswith(".tmp-"))

    # ------------------------------------------------------------------
    # Canonical Parquet layer
    # ------------------------------------------------------------------

    @staticmethod
    def get_spec(dataset: str) -> DatasetSpec:
        """Return the canonical ``DatasetSpec`` or raise ``CFG_INVALID``."""
        spec = CANONICAL_SPECS.get(dataset)
        if spec is None:
            raise QuantError(
                code=CFG_INVALID,
                message=f"unknown canonical dataset: {dataset!r}",
                details={"dataset": dataset, "known_datasets": sorted(CANONICAL_SPECS)},
            )
        return spec

    def canonical_path(self, dataset: str, *, year: int | None = None) -> Path:
        """Return the Parquet path for a single-file or annual-partitioned canonical table."""
        spec = self.get_spec(dataset)
        if spec.partitioned_by_year:
            if year is None:
                return self.canonical_dir / spec.name
            return self.canonical_dir / spec.name / f"year={year:04d}" / "part.parquet"
        return self.canonical_dir / f"{spec.name}.parquet"

    def canonical_files(
        self,
        dataset: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[Path]:
        """Return existing Parquet files for ``dataset``, pruning year partitions when possible."""
        spec = self.get_spec(dataset)
        if not spec.partitioned_by_year:
            target = self.canonical_path(dataset)
            return [target] if target.is_file() else []

        base = self.canonical_dir / spec.name
        if not base.is_dir():
            return []

        files: list[Path] = []
        for child in sorted(base.iterdir()):
            if not child.is_dir():
                continue
            match = _YEAR_PARTITION_RE.match(child.name)
            if not match:
                continue
            yr = int(match.group(1))
            if start_date is not None and yr < start_date.year:
                continue
            if end_date is not None and yr > end_date.year:
                continue
            part = child / "part.parquet"
            if part.is_file():
                files.append(part)
        return files

    def _prepare_canonical_df(
        self,
        spec: DatasetSpec,
        df: pd.DataFrame,
        *,
        source: str | None = None,
    ) -> pd.DataFrame:
        working = df.copy()
        if spec.has_source and "source" not in working.columns and source is not None:
            working["source"] = source

        missing = [col for col in spec.columns if col not in working.columns]
        if missing:
            raise QuantError(
                code=CFG_INVALID,
                message=f"dataset {spec.name!r} missing required columns: {missing}",
                details={"dataset": spec.name, "missing_columns": missing},
            )

        if spec.has_source and len(working) > 0:
            if source is not None:
                null_sources = working["source"].isna()
                if bool(null_sources.any()):
                    working.loc[null_sources, "source"] = source
            invalid_src = [
                v for v in working["source"].tolist() if _is_null(v) or not str(v).strip()
            ]
            if invalid_src:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"dataset {spec.name!r} requires non-empty source values",
                    details={"dataset": spec.name, "invalid_count": len(invalid_src)},
                )

        # Round-trip through Arrow schema to enforce exact column order and types.
        table = _df_to_arrow_table(working[spec.columns], spec.schema)
        return _arrow_to_df(table)

    def _resolve_fallback_flag(
        self,
        spec: DatasetSpec,
        effective_source: str | None,
        is_fallback: bool | None,
    ) -> bool:
        if is_fallback is not None:
            return is_fallback
        if (
            self._sources_config is not None
            and effective_source is not None
            and spec.name in self._sources_config.datasets
        ):
            return effective_source != self._sources_config.datasets[spec.name].primary
        return False

    def _should_forbid_cross_source_mix(
        self,
        spec: DatasetSpec,
        forbid_cross_source_mix: bool,
    ) -> bool:
        if spec.name == "adj_factor" or forbid_cross_source_mix:
            return True
        if self._sources_config is not None and spec.name in self._sources_config.datasets:
            return self._sources_config.datasets[spec.name].forbid_cross_source_mix
        return False

    def _check_cross_source_mix(self, spec: DatasetSpec, incoming: pd.DataFrame) -> None:
        """Reject writes that mix different sources for the same instrument_id."""
        if not spec.has_source or spec.instrument_column is None:
            return
        inst_col = spec.instrument_column

        incoming_sources: dict[str, set[str]] = {}
        for inst, src in zip(
            incoming[inst_col].tolist(),
            incoming["source"].tolist(),
            strict=True,
        ):
            inst_key = _coerce_optional_str(inst)
            src_val = _coerce_optional_str(src)
            if inst_key is None or src_val is None:
                continue
            incoming_sources.setdefault(inst_key, set()).add(src_val)

        in_batch_conflicts = {
            inst: sorted(srcs) for inst, srcs in incoming_sources.items() if len(srcs) > 1
        }
        if in_batch_conflicts:
            raise QuantError(
                code=DATA_ADJ_SOURCE_MIXED,
                message=(
                    f"dataset {spec.name!r} incoming batch mixes multiple sources for "
                    f"{len(in_batch_conflicts)} instrument(s)"
                ),
                details={"dataset": spec.name, "conflicts": in_batch_conflicts},
            )

        existing_files = self.canonical_files(spec.name)
        if not existing_files:
            return

        existing_sources: dict[str, set[str]] = {}
        for path in existing_files:
            tbl = pq.read_table(path, columns=[inst_col, "source"])
            for inst, src in zip(
                tbl.column(inst_col).to_pylist(),
                tbl.column("source").to_pylist(),
                strict=True,
            ):
                if inst is None or src is None:
                    continue
                inst_str = str(inst)
                if inst_str in incoming_sources:
                    existing_sources.setdefault(inst_str, set()).add(str(src))

        conflicts: dict[str, dict[str, list[str]]] = {}
        for inst, inc_srcs in incoming_sources.items():
            prev_srcs = existing_sources.get(inst)
            if prev_srcs and (prev_srcs | inc_srcs) != prev_srcs:
                conflicts[inst] = {
                    "existing_sources": sorted(prev_srcs),
                    "incoming_sources": sorted(inc_srcs),
                }

        if conflicts:
            raise QuantError(
                code=DATA_ADJ_SOURCE_MIXED,
                message=(
                    f"refusing to mix cross-source {spec.name!r} history for "
                    f"{len(conflicts)} instrument(s): {sorted(conflicts)[:5]}"
                ),
                details={"dataset": spec.name, "conflicts": conflicts},
            )

    def _merge_and_write_file(
        self,
        spec: DatasetSpec,
        target: Path,
        incoming_part: pd.DataFrame,
        *,
        is_fallback: bool,
        effective_source: str | None,
        now: datetime,
    ) -> tuple[int, int, int, int, list[dict[str, Any]], bool]:
        """Merge ``incoming_part`` into ``target`` enforcing merge iron laws."""
        existing_rows: list[dict[str, Any]] = []
        if target.is_file():
            existing_df = _arrow_to_df(pq.read_table(target))
            existing_rows = [
                {str(k): v for k, v in rec.items()}
                for rec in existing_df[spec.columns].to_dict(orient="records")
            ]

        merged_by_key: dict[tuple[Any, ...], dict[str, Any]] = {
            _row_key(row, spec.key_columns): row for row in existing_rows
        }

        # Deduplicate incoming batch on business key (last wins within same batch).
        deduped_incoming: dict[tuple[Any, ...], dict[str, Any]] = {}
        for raw_row in incoming_part[spec.columns].to_dict(orient="records"):
            row = {str(k): v for k, v in raw_row.items()}
            deduped_incoming[_row_key(row, spec.key_columns)] = row

        value_columns = [c for c in spec.columns if c not in spec.key_columns]
        inserted = 0
        updated = 0
        unchanged = 0
        skipped_existing = 0
        revisions: list[dict[str, Any]] = []

        for key, new_row in deduped_incoming.items():
            old_row = merged_by_key.get(key)
            if old_row is None:
                merged_by_key[key] = new_row
                inserted += 1
                continue

            if is_fallback:
                skipped_existing += 1
                continue

            changed_fields = [
                col
                for col in value_columns
                if not _values_equal(old_row[col], new_row[col])
            ]
            if not changed_fields:
                unchanged += 1
                continue

            rev_inst = _extract_revision_instrument(spec, new_row)
            rev_date = _extract_revision_date(spec, new_row)
            rev_source = (
                _coerce_optional_str(new_row.get("source"))
                or effective_source
                or "primary"
            )
            for col in changed_fields:
                revisions.append(
                    {
                        "logged_at": now,
                        "dataset": spec.name,
                        "instrument_id": rev_inst,
                        "trade_date": rev_date,
                        "field": col,
                        "old_value": _format_rev_value(old_row[col]),
                        "new_value": _format_rev_value(new_row[col]),
                        "source": rev_source,
                    }
                )
            merged_by_key[key] = new_row
            updated += 1

        wrote_file = False
        if inserted > 0 or updated > 0 or not target.is_file():
            merged_df = pd.DataFrame(list(merged_by_key.values()), columns=spec.columns)
            merged_df = _sort_df(merged_df, spec.sort_columns)
            _atomic_write_parquet(_df_to_arrow_table(merged_df, spec.schema), target)
            wrote_file = True

        return inserted, updated, unchanged, skipped_existing, revisions, wrote_file

    def write_canonical(
        self,
        dataset: str,
        df: pd.DataFrame,
        *,
        source: str | None = None,
        is_fallback: bool | None = None,
        forbid_cross_source_mix: bool = False,
    ) -> MergeResult:
        """Write and merge a DataFrame into the canonical Parquet layer (p1 §2.4)."""
        spec = self.get_spec(dataset)
        if spec.name in ("quality_log", "revisions_log"):
            raise QuantError(
                code=CFG_INVALID,
                message=f"use dedicated log append/read APIs for {spec.name!r}",
                details={"dataset": spec.name},
            )

        incoming = self._prepare_canonical_df(spec, df, source=source)
        effective_source = source
        if effective_source is None and spec.has_source and len(incoming) > 0:
            unique_sources = [s for s in incoming["source"].dropna().unique().tolist()]
            if len(unique_sources) == 1:
                effective_source = str(unique_sources[0])

        resolved_fallback = self._resolve_fallback_flag(spec, effective_source, is_fallback)
        if len(incoming) == 0:
            return MergeResult(
                dataset=spec.name,
                source=effective_source,
                is_fallback=resolved_fallback,
            )

        if self._should_forbid_cross_source_mix(spec, forbid_cross_source_mix):
            self._check_cross_source_mix(spec, incoming)

        now = datetime.now(UTC)
        total_inserted = 0
        total_updated = 0
        total_unchanged = 0
        total_skipped = 0
        all_revisions: list[dict[str, Any]] = []
        partitions_written: list[Path] = []

        if spec.partitioned_by_year:
            assert spec.date_column is not None
            date_col = spec.date_column
            if incoming[date_col].isna().any():
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"dataset {spec.name!r} has null values in partition key {date_col!r}",
                    details={"dataset": spec.name, "date_column": date_col},
                )
            years = [d.year for d in incoming[date_col]]
            incoming_with_year = incoming.assign(_partition_year=years)
            for yr in sorted(set(years)):
                part_df = incoming_with_year.loc[
                    incoming_with_year["_partition_year"] == yr
                ].drop(columns=["_partition_year"])
                target = self.canonical_path(spec.name, year=yr)
                ins, upd, unch, skp, revs, wrote = self._merge_and_write_file(
                    spec,
                    target,
                    part_df,
                    is_fallback=resolved_fallback,
                    effective_source=effective_source,
                    now=now,
                )
                total_inserted += ins
                total_updated += upd
                total_unchanged += unch
                total_skipped += skp
                all_revisions.extend(revs)
                if wrote:
                    partitions_written.append(target)
        else:
            target = self.canonical_path(spec.name)
            ins, upd, unch, skp, revs, wrote = self._merge_and_write_file(
                spec,
                target,
                incoming,
                is_fallback=resolved_fallback,
                effective_source=effective_source,
                now=now,
            )
            total_inserted += ins
            total_updated += upd
            total_unchanged += unch
            total_skipped += skp
            all_revisions.extend(revs)
            if wrote:
                partitions_written.append(target)

        if all_revisions:
            self.append_revisions_log(all_revisions)

        if resolved_fallback and (total_inserted > 0 or total_skipped > 0):
            logger.warning(
                "Fallback source %r degraded merge for dataset %r: "
                "filled %d missing row(s), skipped %d existing row(s)",
                effective_source or "unknown",
                spec.name,
                total_inserted,
                total_skipped,
            )

        if partitions_written:
            self.refresh_views([spec.name])

        return MergeResult(
            dataset=spec.name,
            source=effective_source,
            is_fallback=resolved_fallback,
            input_rows=len(incoming),
            inserted_rows=total_inserted,
            updated_rows=total_updated,
            unchanged_rows=total_unchanged,
            skipped_existing_rows=total_skipped,
            revisions_logged=len(all_revisions),
            partitions_written=partitions_written,
        )

    def read_canonical(
        self,
        dataset: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        instrument_ids: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """Read canonical Parquet data with optional year-partition pruning and filters."""
        spec = self.get_spec(dataset)
        files = self.canonical_files(dataset, start_date=start_date, end_date=end_date)
        if not files:
            return _empty_df_for_spec(spec)

        tables = [pq.read_table(path) for path in files]
        combined = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
        df = combined.to_pandas()

        if spec.date_column is not None and (start_date is not None or end_date is not None):
            col = df[spec.date_column]
            mask = pd.Series(True, index=df.index)
            if start_date is not None:
                mask &= col.map(lambda v: v is not None and v >= start_date)
            if end_date is not None:
                mask &= col.map(lambda v: v is not None and v <= end_date)
            df = df.loc[mask]

        if instrument_ids is not None and spec.instrument_column is not None:
            allowed = set(instrument_ids)
            df = df.loc[df[spec.instrument_column].isin(allowed)]

        return _sort_df(df[spec.columns], spec.sort_columns)

    # ------------------------------------------------------------------
    # Quality log & revisions log read/write APIs
    # ------------------------------------------------------------------

    def append_quality_log(
        self,
        records: QualityLogRecord | Sequence[QualityLogRecord] | pd.DataFrame,
    ) -> Path:
        """Append one or more ``QualityLogRecord`` rows to ``canonical/quality_log.parquet``."""
        spec = self.get_spec("quality_log")
        if isinstance(records, QualityLogRecord):
            incoming_df = pd.DataFrame([records.model_dump()])
        elif isinstance(records, pd.DataFrame):
            incoming_df = records.copy()
        else:
            rec_list = list(records)
            if not rec_list:
                return self.canonical_path("quality_log")
            incoming_df = pd.DataFrame([r.model_dump() for r in rec_list])

        if incoming_df.empty:
            return self.canonical_path("quality_log")

        prepared = self._prepare_canonical_df(spec, incoming_df)
        target = self.canonical_path("quality_log")
        if target.is_file():
            existing = pq.read_table(target).to_pandas()
            combined = pd.concat([existing, prepared], ignore_index=True)
        else:
            combined = prepared

        combined = _sort_df(combined[spec.columns], spec.sort_columns)
        _atomic_write_parquet(_df_to_arrow_table(combined, spec.schema), target)
        self.refresh_views(["quality_log"])
        return target

    def read_quality_log(
        self,
        *,
        trade_date: date | None = None,
        layer: QualityLayer | None = None,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Read ``canonical/quality_log.parquet`` with optional filters."""
        df = self.read_canonical(
            "quality_log",
            start_date=trade_date,
            end_date=trade_date,
        )
        if layer is not None and not df.empty:
            df = df.loc[df["layer"] == layer]
        if latest_only and not df.empty:
            df = (
                df.sort_values(by=["trade_date", "layer", "checked_at"], kind="mergesort")
                .drop_duplicates(subset=["trade_date", "layer"], keep="last")
                .reset_index(drop=True)
            )
        return df.reset_index(drop=True)

    def read_quality_log_records(
        self,
        *,
        trade_date: date | None = None,
        layer: QualityLayer | None = None,
        latest_only: bool = False,
    ) -> list[QualityLogRecord]:
        """Read ``canonical/quality_log.parquet`` as validated ``QualityLogRecord`` objects."""
        df = self.read_quality_log(
            trade_date=trade_date,
            layer=layer,
            latest_only=latest_only,
        )
        if df.empty:
            return []
        result: list[QualityLogRecord] = []
        for row in df.to_dict(orient="records"):
            cleaned = {k: (None if _is_null(v) else v) for k, v in row.items()}
            result.append(QualityLogRecord.model_validate(cleaned))
        return result

    def append_revisions_log(
        self,
        records: Sequence[dict[str, Any]] | pd.DataFrame,
    ) -> Path:
        """Append revision audit rows to ``canonical/revisions_log.parquet``."""
        spec = self.get_spec("revisions_log")
        if isinstance(records, pd.DataFrame):
            incoming_df = records.copy()
        else:
            rec_list = list(records)
            if not rec_list:
                return self.canonical_path("revisions_log")
            incoming_df = pd.DataFrame(rec_list)

        if incoming_df.empty:
            return self.canonical_path("revisions_log")

        prepared = self._prepare_canonical_df(spec, incoming_df)
        target = self.canonical_path("revisions_log")
        if target.is_file():
            existing = pq.read_table(target).to_pandas()
            combined = pd.concat([existing, prepared], ignore_index=True)
        else:
            combined = prepared

        combined = _sort_df(combined[spec.columns], spec.sort_columns)
        _atomic_write_parquet(_df_to_arrow_table(combined, spec.schema), target)
        self.refresh_views(["revisions_log"])
        return target

    def read_revisions_log(
        self,
        *,
        dataset: str | None = None,
        instrument_id: str | None = None,
        trade_date: date | None = None,
    ) -> pd.DataFrame:
        """Read ``canonical/revisions_log.parquet`` with optional filters."""
        df = self.read_canonical(
            "revisions_log",
            start_date=trade_date,
            end_date=trade_date,
            instrument_ids=[instrument_id] if instrument_id is not None else None,
        )
        if dataset is not None and not df.empty:
            df = df.loc[df["dataset"] == dataset]
        return df.reset_index(drop=True)


__all__ = [
    "CANONICAL_SPECS",
    "CheckpointStatus",
    "DataStore",
    "DatasetSpec",
    "MergeResult",
    "SyncCheckpoint",
]
