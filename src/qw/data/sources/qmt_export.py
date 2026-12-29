"""Main-system DataSource adapter for QMT built-in atomic CSV + .fin exports (p1 §2.5)."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import re
from collections.abc import Callable, Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, NoReturn

import pandas as pd
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

from qw.core.config import QmtExportConfig
from qw.core.errors import (
    DATA_QUALITY_BLOCKER,
    SOURCE_DATA_NOT_READY,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, normalize_instrument_id

SHANGHAI_TZ = timezone(timedelta(hours=8))

_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_DAILY_FIN_RE = re.compile(r"^qmt_daily_([0-9]{8})\.csv\.fin$")
_DAILY_CSV_RE = re.compile(r"^qmt_daily_([0-9]{8})\.csv$")
_PREOPEN_FIN_RE = re.compile(r"^qmt_preopen_([0-9]{8})\.csv\.fin$")
_PREOPEN_CSV_RE = re.compile(r"^qmt_preopen_([0-9]{8})\.csv$")

DAILY_COLUMNS: tuple[str, ...] = (
    "trade_date",
    "instrument_id",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "volume_shares",
    "turnover_cny",
    "source",
)

STK_LIMIT_COLUMNS: tuple[str, ...] = (
    "trade_date",
    "instrument_id",
    "up_limit",
    "down_limit",
    "source",
)

SUSPEND_COLUMNS: tuple[str, ...] = (
    "trade_date",
    "instrument_id",
    "suspend_type",
    "source",
)


class FinMarker(BaseModel):
    """Shared atomic ``.fin`` JSON marker contract (Phase 1 & Phase 4)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"]
    file: str
    sha256: str
    bytes: int = Field(ge=0)
    rows: int | None = Field(default=None, ge=0)
    exported_at: AwareDatetime
    producer: Literal["qmt_exporter", "qmt_follower", "quant_live"]
    terminal_version: str

    @field_validator("sha256")
    @classmethod
    def _validate_sha256(cls, value: str) -> str:
        if not _SHA256_HEX_RE.match(value):
            raise ValueError("sha256 must be a 64-character hex digest")
        return value.lower()


class QmtMeta(BaseModel):
    """Metadata heartbeat written by ``qmt_exporter_script.py`` to ``qmt_meta.json``."""

    model_config = ConfigDict(extra="ignore")

    python_version: str
    terminal_version: str
    sectors_used: list[str]
    volume_unit: Literal["lot", "share"]
    last_heartbeat_at: AwareDatetime


def _default_clock() -> datetime:
    return datetime.now(SHANGHAI_TZ)


def _empty_df(columns: tuple[str, ...]) -> pd.DataFrame:
    return pd.DataFrame(columns=list(columns))


def _parse_date(raw: str) -> date:
    text = raw.strip()
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        try:
            return date(int(digits[0:4]), int(digits[4:6]), int(digits[6:8]))
        except ValueError as exc:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"invalid trade_date value in QMT CSV: {raw!r}",
                details={"raw_date": raw},
            ) from exc
    raise QuantError(
        code=DATA_QUALITY_BLOCKER,
        message=f"invalid trade_date value in QMT CSV: {raw!r}",
        details={"raw_date": raw},
    )


def _parse_and_check_trade_date(
    raw_date: str,
    *,
    expected_date: date | None,
    source_file: str,
) -> date:
    row_date = _parse_date(raw_date)
    if expected_date is not None and row_date != expected_date:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"trade_date mismatch in {source_file}: "
                f"expected {expected_date}, got {row_date}"
            ),
            details={
                "source_file": source_file,
                "expected_date": str(expected_date),
                "actual_date": str(row_date),
            },
        )
    return row_date


def _parse_tick_trade_date(ts_str: str, *, fallback_date: date) -> date:
    text = ts_str.strip()
    if not text:
        return fallback_date
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return _parse_date(text)
    if dt.tzinfo is not None:
        return dt.astimezone(SHANGHAI_TZ).date()
    return dt.date()


def _parse_required_float(raw: str | None, *, field_name: str) -> float:
    if raw is None or raw.strip() == "":
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"missing required numeric field {field_name!r} in QMT CSV",
            details={"field": field_name},
        )
    try:
        val = float(raw.strip())
    except ValueError as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"invalid numeric value for {field_name!r}: {raw!r}",
            details={"field": field_name, "value": raw},
        ) from exc
    if not math.isfinite(val):
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"non-finite numeric value for {field_name!r}: {raw!r}",
            details={"field": field_name, "value": raw},
        )
    return val


def _parse_optional_float(raw: str | None, *, field_name: str) -> float | None:
    if raw is None or raw.strip() == "":
        return None
    return _parse_required_float(raw, field_name=field_name)


def _parse_bool(raw: str | None) -> bool:
    if raw is None:
        return False
    return raw.strip().lower() in ("1", "true", "yes", "y", "s", "suspended")


def verify_fin_and_read_bytes(
    target_path: Path,
    *,
    require_fin_marker: bool = True,
) -> tuple[bytes, FinMarker | None] | None:
    """Verify ``<target_path>.fin`` schema + ``sha256`` and return ``(raw_bytes, fin)``.

    Returns ``None`` when the file is missing or unfinalized (no ``.fin`` marker while
    ``require_fin_marker=True``) so half-written files are ignored cleanly.
    Raises ``QuantError(code="DATA_QUALITY_BLOCKER")`` when a ``.fin`` marker exists but
    fails JSON/schema validation, target file is missing, or ``bytes``/``sha256`` mismatches.
    """
    fin_path = Path(f"{target_path}.fin")
    has_fin = fin_path.is_file()

    if not has_fin:
        if require_fin_marker or not target_path.is_file():
            return None
        return target_path.read_bytes(), None

    try:
        fin_raw = json.loads(fin_path.read_text(encoding="utf-8"))
        fin = FinMarker.model_validate(fin_raw)
    except (OSError, json.JSONDecodeError, ValidationError) as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"invalid .fin marker schema: {fin_path.name}",
            details={"fin_path": str(fin_path), "error": str(exc)},
        ) from exc

    if fin.file != target_path.name:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f".fin file mismatch: expected {target_path.name!r}, got {fin.file!r}",
            details={"fin_path": str(fin_path), "expected": target_path.name, "actual": fin.file},
        )

    if not target_path.is_file():
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f".fin exists but target file is missing: {target_path.name}",
            details={"fin_path": str(fin_path), "target_path": str(target_path)},
        )

    raw_bytes = target_path.read_bytes()
    if len(raw_bytes) != fin.bytes:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"byte length mismatch for {target_path.name}: "
                f"expected {fin.bytes}, got {len(raw_bytes)}"
            ),
            details={
                "target_path": str(target_path),
                "expected_bytes": fin.bytes,
                "actual_bytes": len(raw_bytes),
            },
        )

    actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha256 != fin.sha256:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"sha256 mismatch for {target_path.name} (file tampered or corrupted)",
            details={
                "target_path": str(target_path),
                "expected_sha256": fin.sha256,
                "actual_sha256": actual_sha256,
            },
        )

    return raw_bytes, fin


def _read_verified_csv(
    target_path: Path,
    *,
    required_columns: tuple[str, ...],
    require_fin_marker: bool = True,
) -> tuple[list[dict[str, str]], FinMarker | None] | None:
    verified = verify_fin_and_read_bytes(target_path, require_fin_marker=require_fin_marker)
    if verified is None:
        return None
    raw_bytes, fin = verified

    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"QMT CSV is not valid UTF-8: {target_path.name}",
            details={"target_path": str(target_path), "error": str(exc)},
        ) from exc

    reader = csv.DictReader(io.StringIO(text))
    fieldnames = reader.fieldnames or []
    missing_cols = [col for col in required_columns if col not in fieldnames]
    if missing_cols:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"QMT CSV missing required columns {missing_cols}: {target_path.name}",
            details={"target_path": str(target_path), "missing_columns": missing_cols},
        )

    rows = [dict(row) for row in reader]
    if fin is not None:
        if fin.rows is None or fin.rows != len(rows):
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"row count mismatch for {target_path.name}: "
                    f".fin declares {fin.rows}, CSV has {len(rows)}"
                ),
                details={
                    "target_path": str(target_path),
                    "expected_rows": fin.rows,
                    "actual_rows": len(rows),
                },
            )
    return rows, fin


def _read_verified_meta(
    export_dir: Path,
    *,
    require_fin_marker: bool = True,
) -> QmtMeta | None:
    meta_path = export_dir / "qmt_meta.json"
    verified = verify_fin_and_read_bytes(meta_path, require_fin_marker=require_fin_marker)
    if verified is None:
        return None
    raw_bytes, _fin = verified
    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
        return QmtMeta.model_validate(payload)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message="invalid qmt_meta.json schema",
            details={"meta_path": str(meta_path), "error": str(exc)},
        ) from exc


class QmtExportDataSource:
    """DataSource adapter reading QMT built-in atomic CSV + ``.fin`` exports."""

    name: str = "qmt_export"

    def __init__(
        self,
        config: QmtExportConfig | None = None,
        export_dir: Path | str | None = None,
        env: Mapping[str, str] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = config or QmtExportConfig()
        self._clock = clock or _default_clock
        if export_dir is not None:
            self.export_dir: Path | None = Path(export_dir)
        else:
            env_map = os.environ if env is None else env
            raw_dir = env_map.get(self.config.export_dir_env, "").strip()
            self.export_dir = Path(raw_dir) if raw_dir else None

    @property
    def _volume_multiplier(self) -> int:
        return 100 if self.config.volume_unit == "lot" else 1

    def _unsupported(self, endpoint: str) -> NoReturn:
        raise QuantError(
            code=SOURCE_UNSUPPORTED,
            message=f"{self.name} does not support endpoint {endpoint!r}",
            details={"source": self.name, "endpoint": endpoint},
        )

    def _not_ready(
        self,
        *,
        dataset: str,
        trade_date: date | None = None,
        expected_files: tuple[str, ...] = (),
    ) -> NoReturn:
        details: dict[str, Any] = {
            "source": self.name,
            "dataset": dataset,
            "require_fin_marker": self.config.require_fin_marker,
        }
        if trade_date is not None:
            details["trade_date"] = trade_date.isoformat()
        if expected_files:
            details["expected_files"] = list(expected_files)

        if self.export_dir is None:
            details["reason"] = "export_dir_not_configured"
            msg = (
                f"{self.name} dataset {dataset!r} not ready: "
                f"env {self.config.export_dir_env} is not configured"
            )
        elif not self.export_dir.is_dir():
            details["export_dir"] = str(self.export_dir)
            details["reason"] = "export_dir_missing"
            msg = (
                f"{self.name} dataset {dataset!r} not ready: "
                f"export directory does not exist ({self.export_dir})"
            )
        else:
            details["export_dir"] = str(self.export_dir)
            details["reason"] = "missing_or_unfinalized_file"
            files_desc = " or ".join(expected_files) if expected_files else dataset
            fin_hint = " (with .fin marker)" if self.config.require_fin_marker else ""
            date_hint = f" for {trade_date.isoformat()}" if trade_date is not None else ""
            msg = (
                f"{self.name} dataset {dataset!r}{date_hint} not ready: "
                f"expected finalized {files_desc}{fin_hint} in {self.export_dir}"
            )

        raise QuantError(code=SOURCE_DATA_NOT_READY, message=msg, details=details)

    def _validate_volume_and_avg_price(
        self,
        records: list[dict[str, Any]],
        *,
        source_file: str,
    ) -> None:
        mismatches: list[dict[str, Any]] = []
        for rec in records:
            vol_shares: int = rec["volume_shares"]
            turnover: float = rec["turnover_cny"]
            low: float = rec["low"]
            high: float = rec["high"]
            if vol_shares < 0 or turnover < 0.0:
                mismatches.append(
                    {
                        "instrument_id": rec["instrument_id"],
                        "reason": "negative_volume_or_turnover",
                        "volume_shares": vol_shares,
                        "turnover_cny": turnover,
                    }
                )
                continue
            if vol_shares == 0:
                if turnover > 0.0:
                    mismatches.append(
                        {
                            "instrument_id": rec["instrument_id"],
                            "reason": "zero_volume_with_positive_turnover",
                            "volume_shares": vol_shares,
                            "turnover_cny": turnover,
                        }
                    )
                continue
            if low <= 0.0 or high <= 0.0 or low > high:
                mismatches.append(
                    {
                        "instrument_id": rec["instrument_id"],
                        "reason": "invalid_low_high_range",
                        "low": low,
                        "high": high,
                    }
                )
                continue
            avg_price = turnover / vol_shares
            lower_bound = low * 0.99
            upper_bound = high * 1.01
            if not (lower_bound <= avg_price <= upper_bound):
                mismatches.append(
                    {
                        "instrument_id": rec["instrument_id"],
                        "avg_price": round(avg_price, 6),
                        "low": low,
                        "high": high,
                        "volume_shares": vol_shares,
                        "turnover_cny": turnover,
                    }
                )

        if mismatches:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"QMT volume_unit={self.config.volume_unit!r} average-price check failed "
                    f"for {len(mismatches)} active-volume row(s) in {source_file}; "
                    f"verify qmt_export.volume_unit ('lot' vs 'share')"
                ),
                details={
                    "source_file": source_file,
                    "configured_volume_unit": self.config.volume_unit,
                    "mismatch_count": len(mismatches),
                    "samples": mismatches[:5],
                },
            )

    def _normalize_instrument(self, raw_code: str, *, source_file: str) -> str:
        try:
            return normalize_instrument_id(raw_code)
        except ValueError as exc:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"invalid qmt_code {raw_code!r} in {source_file}",
                details={"source_file": source_file, "qmt_code": raw_code},
            ) from exc

    def _build_bar_dataframe(
        self,
        raw_rows: list[dict[str, str]],
        *,
        source_file: str,
        close_field: str,
        row_date_fn: Callable[[dict[str, str]], date],
    ) -> pd.DataFrame:
        multiplier = self._volume_multiplier
        records: list[dict[str, Any]] = []
        for row in raw_rows:
            row_date = row_date_fn(row)
            open_p = _parse_required_float(row.get("open"), field_name="open")
            high_p = _parse_required_float(row.get("high"), field_name="high")
            low_p = _parse_required_float(row.get("low"), field_name="low")
            close_p = _parse_required_float(row.get(close_field), field_name=close_field)
            pre_close_p = _parse_optional_float(row.get("pre_close"), field_name="pre_close")
            raw_vol = _parse_required_float(row.get("volume"), field_name="volume")
            amount = _parse_required_float(row.get("amount"), field_name="amount")

            records.append(
                {
                    "trade_date": row_date,
                    "instrument_id": self._normalize_instrument(
                        row["qmt_code"], source_file=source_file
                    ),
                    "open": open_p,
                    "high": high_p,
                    "low": low_p,
                    "close": close_p,
                    "pre_close": pre_close_p,
                    "volume_shares": round(raw_vol * multiplier),
                    "turnover_cny": amount,
                    "source": self.name,
                }
            )

        self._validate_volume_and_avg_price(records, source_file=source_file)
        if not records:
            return _empty_df(DAILY_COLUMNS)
        return pd.DataFrame(records, columns=list(DAILY_COLUMNS))

    def _load_daily_csv(
        self,
        daily_path: Path,
        *,
        expected_date: date | None = None,
    ) -> pd.DataFrame | None:
        parsed = _read_verified_csv(
            daily_path,
            required_columns=(
                "qmt_code",
                "trade_date",
                "open",
                "high",
                "low",
                "close",
                "pre_close",
                "volume",
                "amount",
            ),
            require_fin_marker=self.config.require_fin_marker,
        )
        if parsed is None:
            return None
        raw_rows, _fin = parsed
        return self._build_bar_dataframe(
            raw_rows,
            source_file=daily_path.name,
            close_field="close",
            row_date_fn=lambda r: _parse_and_check_trade_date(
                r["trade_date"], expected_date=expected_date, source_file=daily_path.name
            ),
        )

    def _load_tick_snapshot_csv(self, tick_path: Path) -> pd.DataFrame | None:
        parsed = _read_verified_csv(
            tick_path,
            required_columns=(
                "qmt_code",
                "ts",
                "last_price",
                "open",
                "high",
                "low",
                "pre_close",
                "volume",
                "amount",
            ),
            require_fin_marker=self.config.require_fin_marker,
        )
        if parsed is None:
            return None
        raw_rows, fin = parsed

        now = self._clock()
        if fin is not None:
            snapshot_ts = fin.exported_at
        else:
            snapshot_ts = datetime.fromtimestamp(tick_path.stat().st_mtime, tz=SHANGHAI_TZ)

        age_sec = (now - snapshot_ts).total_seconds()
        if age_sec > self.config.max_snapshot_age_sec:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"QMT tick snapshot is stale: age={age_sec:.1f}s > "
                    f"max_snapshot_age_sec={self.config.max_snapshot_age_sec}s"
                ),
                details={
                    "source_file": tick_path.name,
                    "snapshot_exported_at": snapshot_ts.isoformat(),
                    "checked_at": now.isoformat(),
                    "age_sec": age_sec,
                    "max_snapshot_age_sec": self.config.max_snapshot_age_sec,
                },
            )

        fallback_date = snapshot_ts.astimezone(SHANGHAI_TZ).date()
        return self._build_bar_dataframe(
            raw_rows,
            source_file=tick_path.name,
            close_field="last_price",
            row_date_fn=lambda r: _parse_tick_trade_date(
                r.get("ts", ""), fallback_date=fallback_date
            ),
        )

    def _load_market_spot_with_source(
        self,
        *,
        now: datetime,
    ) -> tuple[pd.DataFrame, str] | None:
        if self.export_dir is None or not self.export_dir.is_dir():
            return None

        today = now.astimezone(SHANGHAI_TZ).date()
        today_daily_path = self.export_dir / f"qmt_daily_{today.strftime('%Y%m%d')}.csv"
        today_daily = self._load_daily_csv(today_daily_path, expected_date=today)
        if today_daily is not None:
            return today_daily, f"today_daily={today_daily_path.name}"

        tick_path = self.export_dir / "qmt_tick_snapshot.csv"
        tick_df = self._load_tick_snapshot_csv(tick_path)
        if tick_df is not None:
            return tick_df, f"tick_snapshot={tick_path.name}"

        return None

    def _find_latest_export(
        self,
        fin_pattern: re.Pattern[str],
        csv_pattern: re.Pattern[str],
    ) -> tuple[date, Path] | None:
        if self.export_dir is None or not self.export_dir.is_dir():
            return None
        candidates: list[tuple[date, Path]] = []
        for entry in self.export_dir.iterdir():
            if not entry.is_file():
                continue
            if self.config.require_fin_marker:
                match = fin_pattern.match(entry.name)
                if match:
                    try:
                        d = _parse_date(match.group(1))
                    except QuantError:
                        continue
                    csv_path = self.export_dir / entry.name[:-4]
                    candidates.append((d, csv_path))
            else:
                match = csv_pattern.match(entry.name)
                if match:
                    try:
                        d = _parse_date(match.group(1))
                    except QuantError:
                        continue
                    candidates.append((d, entry))
        if not candidates:
            return None
        candidates.sort(key=lambda item: item[0], reverse=True)
        return candidates[0]

    def _probe_stk_limit_file(
        self,
        csv_path: Path,
        *,
        label: str,
        now: datetime,
        meta_note: str,
    ) -> EndpointCapability:
        try:
            parsed = _read_verified_csv(
                csv_path,
                required_columns=("qmt_code", "trade_date", "up_limit", "down_limit"),
                require_fin_marker=self.config.require_fin_marker,
            )
            if parsed is None:
                return EndpointCapability(
                    status="unavailable",
                    note=f"no finalized {csv_path.name} ({meta_note})",
                )
            rows = parsed[0]
            valid_limit_rows = 0
            for row in rows:
                up = _parse_optional_float(row.get("up_limit"), field_name="up_limit")
                down = _parse_optional_float(row.get("down_limit"), field_name="down_limit")
                if up is not None and down is not None:
                    valid_limit_rows += 1
            if valid_limit_rows == 0:
                return EndpointCapability(
                    status="unavailable",
                    note=(
                        f"{label}={csv_path.name} has no non-empty up_limit/down_limit values "
                        f"({meta_note})"
                    ),
                )
            return EndpointCapability(
                status="verified",
                verified_at=now,
                note=f"{label}={csv_path.name} ({valid_limit_rows} limit rows; {meta_note})",
            )
        except QuantError as exc:
            return EndpointCapability(
                status="unavailable",
                note=f"stk_limit verification failed ({csv_path.name}): {exc.message}",
            )

    def _probe_suspend_file(
        self,
        csv_path: Path,
        *,
        label: str,
        now: datetime,
        meta_note: str,
    ) -> EndpointCapability:
        try:
            parsed = _read_verified_csv(
                csv_path,
                required_columns=("qmt_code", "trade_date", "is_suspended"),
                require_fin_marker=self.config.require_fin_marker,
            )
            if parsed is None:
                return EndpointCapability(
                    status="unavailable",
                    note=f"no finalized {csv_path.name} ({meta_note})",
                )
            return EndpointCapability(
                status="verified",
                verified_at=now,
                note=f"{label}={csv_path.name} ({len(parsed[0])} rows; {meta_note})",
            )
        except QuantError as exc:
            return EndpointCapability(
                status="unavailable",
                note=f"suspend verification failed ({csv_path.name}): {exc.message}",
            )

    def probe(self) -> dict[str, EndpointCapability]:
        """Inspect QMT export directory, ``qmt_meta.json`` heartbeat, and latest ``.fin`` files."""
        datasets = ("daily", "stk_limit", "suspend", "market_spot")
        now = self._clock()

        if self.export_dir is None:
            return {
                ds: EndpointCapability(
                    status="unavailable",
                    note=f"env {self.config.export_dir_env} not configured",
                )
                for ds in datasets
            }
        if not self.export_dir.is_dir():
            return {
                ds: EndpointCapability(
                    status="unavailable",
                    note=f"export directory does not exist: {self.export_dir}",
                )
                for ds in datasets
            }

        meta_note = "qmt_meta.json missing"
        try:
            meta = _read_verified_meta(
                self.export_dir, require_fin_marker=self.config.require_fin_marker
            )
            if meta is not None:
                meta_note = (
                    f"heartbeat={meta.last_heartbeat_at.isoformat()}, "
                    f"terminal={meta.terminal_version}, "
                    f"meta_volume_unit={meta.volume_unit}"
                )
                if meta.volume_unit != self.config.volume_unit:
                    meta_note += f" (config volume_unit={self.config.volume_unit})"
        except QuantError as exc:
            return {
                ds: EndpointCapability(
                    status="unavailable",
                    note=f"qmt_meta.json verification failed: {exc.message}",
                )
                for ds in datasets
            }

        # 1. Verify latest daily export
        daily_cap = EndpointCapability(
            status="unavailable", note=f"no finalized qmt_daily_*.csv ({meta_note})"
        )
        latest_daily = self._find_latest_export(_DAILY_FIN_RE, _DAILY_CSV_RE)
        daily_valid = False
        if latest_daily is not None:
            daily_date, daily_path = latest_daily
            try:
                loaded_daily = self._load_daily_csv(daily_path, expected_date=daily_date)
                if loaded_daily is not None:
                    daily_valid = True
                    daily_cap = EndpointCapability(
                        status="verified",
                        verified_at=now,
                        note=f"latest={daily_path.name} ({len(loaded_daily)} rows; {meta_note})",
                    )
            except QuantError as exc:
                daily_cap = EndpointCapability(
                    status="unavailable",
                    note=f"daily verification failed ({daily_path.name}): {exc.message}",
                )

        # 2. Verify stk_limit and suspend independently (prefer preopen, fallback to valid daily)
        stk_limit_cap = EndpointCapability(
            status="unavailable",
            note=f"no finalized qmt_preopen_*.csv or qmt_daily_*.csv ({meta_note})",
        )
        suspend_cap = EndpointCapability(
            status="unavailable",
            note=f"no finalized qmt_preopen_*.csv or qmt_daily_*.csv ({meta_note})",
        )
        latest_preopen = self._find_latest_export(_PREOPEN_FIN_RE, _PREOPEN_CSV_RE)
        if latest_preopen is not None:
            _pre_date, preopen_path = latest_preopen
            stk_limit_cap = self._probe_stk_limit_file(
                preopen_path, label="latest", now=now, meta_note=meta_note
            )
            suspend_cap = self._probe_suspend_file(
                preopen_path, label="latest", now=now, meta_note=meta_note
            )
        elif daily_valid and latest_daily is not None:
            daily_fallback_path = latest_daily[1]
            stk_limit_cap = self._probe_stk_limit_file(
                daily_fallback_path, label="fallback", now=now, meta_note=meta_note
            )
            suspend_cap = self._probe_suspend_file(
                daily_fallback_path, label="fallback", now=now, meta_note=meta_note
            )

        # 3. Verify market_spot (today's daily or fresh intraday tick snapshot)
        spot_cap = EndpointCapability(
            status="unavailable",
            note=f"no today daily or fresh tick snapshot ({meta_note})",
        )
        try:
            spot_loaded = self._load_market_spot_with_source(now=now)
            if spot_loaded is not None:
                spot_df, spot_label = spot_loaded
                spot_cap = EndpointCapability(
                    status="verified",
                    verified_at=now,
                    note=f"{spot_label} ({len(spot_df)} rows; {meta_note})",
                )
        except QuantError as exc:
            spot_cap = EndpointCapability(
                status="unavailable",
                note=f"market_spot verification failed: {exc.message}",
            )

        return {
            "daily": daily_cap,
            "stk_limit": stk_limit_cap,
            "suspend": suspend_cap,
            "market_spot": spot_cap,
        }

    # -- Supported DataSource endpoints --------------------------------------

    def fetch_daily_by_date(self, trade_date: date) -> pd.DataFrame:
        expected_name = f"qmt_daily_{trade_date.strftime('%Y%m%d')}.csv"
        if self.export_dir is None or not self.export_dir.is_dir():
            self._not_ready(
                dataset="daily",
                trade_date=trade_date,
                expected_files=(expected_name,),
            )
        daily_path = self.export_dir / expected_name
        loaded = self._load_daily_csv(daily_path, expected_date=trade_date)
        if loaded is None:
            self._not_ready(
                dataset="daily",
                trade_date=trade_date,
                expected_files=(expected_name,),
            )
        return loaded

    def _read_preopen_or_daily_rows(
        self,
        trade_date: date,
        required_columns: tuple[str, ...],
    ) -> tuple[list[dict[str, str]], str] | None:
        if self.export_dir is None or not self.export_dir.is_dir():
            return None
        date_str = trade_date.strftime("%Y%m%d")
        preopen_path = self.export_dir / f"qmt_preopen_{date_str}.csv"
        parsed = _read_verified_csv(
            preopen_path,
            required_columns=required_columns,
            require_fin_marker=self.config.require_fin_marker,
        )
        if parsed is not None:
            return parsed[0], preopen_path.name

        daily_path = self.export_dir / f"qmt_daily_{date_str}.csv"
        parsed_daily = _read_verified_csv(
            daily_path,
            required_columns=required_columns,
            require_fin_marker=self.config.require_fin_marker,
        )
        if parsed_daily is not None:
            return parsed_daily[0], daily_path.name
        return None

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        loaded = self._read_preopen_or_daily_rows(
            trade_date,
            required_columns=("qmt_code", "trade_date", "up_limit", "down_limit"),
        )
        if loaded is None:
            date_str = trade_date.strftime("%Y%m%d")
            self._not_ready(
                dataset="stk_limit",
                trade_date=trade_date,
                expected_files=(f"qmt_preopen_{date_str}.csv", f"qmt_daily_{date_str}.csv"),
            )
        raw_rows, source_file = loaded

        records: list[dict[str, Any]] = []
        for row in raw_rows:
            row_date = _parse_and_check_trade_date(
                row["trade_date"], expected_date=trade_date, source_file=source_file
            )
            up_limit = _parse_optional_float(row.get("up_limit"), field_name="up_limit")
            down_limit = _parse_optional_float(row.get("down_limit"), field_name="down_limit")
            if up_limit is None or down_limit is None:
                continue
            records.append(
                {
                    "trade_date": row_date,
                    "instrument_id": self._normalize_instrument(
                        row["qmt_code"], source_file=source_file
                    ),
                    "up_limit": up_limit,
                    "down_limit": down_limit,
                    "source": self.name,
                }
            )
        if not records:
            return _empty_df(STK_LIMIT_COLUMNS)
        return pd.DataFrame(records, columns=list(STK_LIMIT_COLUMNS))

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        loaded = self._read_preopen_or_daily_rows(
            trade_date,
            required_columns=("qmt_code", "trade_date", "is_suspended"),
        )
        if loaded is None:
            date_str = trade_date.strftime("%Y%m%d")
            self._not_ready(
                dataset="suspend",
                trade_date=trade_date,
                expected_files=(f"qmt_preopen_{date_str}.csv", f"qmt_daily_{date_str}.csv"),
            )
        raw_rows, source_file = loaded

        records: list[dict[str, Any]] = []
        for row in raw_rows:
            row_date = _parse_and_check_trade_date(
                row["trade_date"], expected_date=trade_date, source_file=source_file
            )
            if not _parse_bool(row.get("is_suspended")):
                continue
            records.append(
                {
                    "trade_date": row_date,
                    "instrument_id": self._normalize_instrument(
                        row["qmt_code"], source_file=source_file
                    ),
                    "suspend_type": "S",
                    "source": self.name,
                }
            )
        if not records:
            return _empty_df(SUSPEND_COLUMNS)
        return pd.DataFrame(records, columns=list(SUSPEND_COLUMNS))

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        now = self._clock()
        loaded = self._load_market_spot_with_source(now=now)
        if loaded is None:
            today = now.astimezone(SHANGHAI_TZ).date()
            self._not_ready(
                dataset="market_spot",
                trade_date=today,
                expected_files=(
                    f"qmt_daily_{today.strftime('%Y%m%d')}.csv",
                    "qmt_tick_snapshot.csv",
                ),
            )
        return loaded[0]

    # -- Unsupported DataSource endpoints (strictly SOURCE_UNSUPPORTED) ------

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        self._unsupported("fetch_trade_cal")

    def fetch_stock_basic(self) -> pd.DataFrame:
        self._unsupported("fetch_stock_basic")

    def fetch_namechange(self) -> pd.DataFrame:
        self._unsupported("fetch_namechange")

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        self._unsupported("fetch_adj_factor_by_date")

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        self._unsupported("fetch_daily_basic_by_date")

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        self._unsupported("fetch_dividends")

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        self._unsupported("fetch_index_daily")

    def fetch_industry_map(self) -> pd.DataFrame:
        self._unsupported("fetch_industry_map")

    # -- Financial PIT protocol methods (explicitly unsupported, ADR-0006) ----

    def resolve_financial_batch_mode(self) -> Literal["vip", "by_symbol"]:
        self._unsupported("financial_pit")

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        self._unsupported("financial_pit")

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        self._unsupported("financial_pit")

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        self._unsupported("financial_pit")


__all__ = [
    "DAILY_COLUMNS",
    "FinMarker",
    "QmtExportDataSource",
    "QmtMeta",
    "STK_LIMIT_COLUMNS",
    "SUSPEND_COLUMNS",
    "verify_fin_and_read_bytes",
]
