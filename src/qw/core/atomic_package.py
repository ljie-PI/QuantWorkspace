"""Neutral host-side atomic ``.fin`` marker contract shared by data and live packages.

The ``.fin`` JSON marker finalizes any file that is published through the atomic
``.tmp -> flush -> fsync -> os.replace`` protocol.  It was originally introduced by
the (now removed) QMT market-data exporter and remains the shared contract for
Phase 4 target files and execution snapshots, so it lives in ``qw.core`` rather than
inside any provider adapter.

Legacy producer note: ``qmt_exporter`` is retained only so older finalized packages
written before QMT market-ingestion was removed can still be verified.  New writers
accept only ``quant_live`` (host-side packages) or ``qmt_follower`` (broker-side files).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError

SHANGHAI_TZ = timezone(timedelta(hours=8))
_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")

FinProducer = Literal["qmt_exporter", "qmt_follower", "quant_live"]


class FinMarker(BaseModel):
    """Shared atomic ``.fin`` JSON marker contract."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"]
    file: str
    sha256: str
    bytes: int = Field(ge=0)
    rows: int | None = Field(default=None, ge=0)
    exported_at: AwareDatetime
    producer: FinProducer
    terminal_version: str

    @field_validator("sha256")
    @classmethod
    def _validate_sha256(cls, value: str) -> str:
        if not _SHA256_HEX_RE.match(value):
            raise ValueError("sha256 must be a 64-character hex digest")
        return value.lower()


def verify_fin_and_read_bytes(
    target_path: Path | str,
    *,
    require_fin_marker: bool = True,
) -> tuple[bytes, FinMarker | None] | None:
    """Verify ``<target_path>.fin`` schema + ``sha256`` and return ``(raw_bytes, fin)``.

    Returns ``None`` when the file is missing or unfinalized (no ``.fin`` marker while
    ``require_fin_marker=True``) so half-written files are ignored cleanly.
    Raises ``QuantError(code="DATA_QUALITY_BLOCKER")`` when a ``.fin`` marker exists but
    fails JSON/schema validation, target file is missing, or ``bytes``/``sha256`` mismatches.
    """
    target = Path(target_path)
    fin_path = Path(f"{target}.fin")
    has_fin = fin_path.is_file()

    if not has_fin:
        if require_fin_marker or not target.is_file():
            return None
        return target.read_bytes(), None

    try:
        fin_raw = json.loads(fin_path.read_text(encoding="utf-8"))
        fin = FinMarker.model_validate(fin_raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"invalid .fin marker schema: {fin_path.name}",
            details={"fin_path": str(fin_path), "error": str(exc)},
        ) from exc

    if fin.file != target.name:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f".fin file mismatch: expected {target.name!r}, got {fin.file!r}",
            details={"fin_path": str(fin_path), "expected": target.name, "actual": fin.file},
        )

    if not target.is_file():
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f".fin exists but target file is missing: {target.name}",
            details={"fin_path": str(fin_path), "target_path": str(target)},
        )

    raw_bytes = target.read_bytes()
    if len(raw_bytes) != fin.bytes:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"byte length mismatch for {target.name}: "
                f"expected {fin.bytes}, got {len(raw_bytes)}"
            ),
            details={
                "target_path": str(target),
                "expected_bytes": fin.bytes,
                "actual_bytes": len(raw_bytes),
            },
        )

    actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha256 != fin.sha256:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"sha256 mismatch for {target.name} (file tampered or corrupted)",
            details={
                "target_path": str(target),
                "expected_sha256": fin.sha256,
                "actual_sha256": actual_sha256,
            },
        )

    return raw_bytes, fin


def atomic_write_bytes(target_path: Path | str, raw_bytes: bytes) -> Path:
    """Write ``raw_bytes`` atomically via ``.tmp-<name>`` + ``flush`` + ``fsync`` + ``replace``."""
    target = Path(target_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f".tmp-{target.name}")
    try:
        with tmp_path.open("wb") as fh:
            fh.write(raw_bytes)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return target


def write_atomic_with_fin(
    target_path: Path | str,
    raw_bytes: bytes,
    rows: int | None = None,
    producer: Literal["qmt_follower", "quant_live"] = "quant_live",
    terminal_version: str = "unknown",
    exported_at: datetime | str | None = None,
) -> Path:
    """Atomically write ``target_path`` followed by ``<target_path>.fin`` JSON marker."""
    target = Path(target_path)
    try:
        if producer not in ("quant_live", "qmt_follower"):
            raise ValueError(f"producer is not allowed for new .fin packages: {producer!r}")
        if exported_at is None:
            exported_dt = datetime.now(SHANGHAI_TZ)
        elif isinstance(exported_at, str):
            exported_dt = datetime.fromisoformat(exported_at)
        else:
            exported_dt = exported_at
        fin_payload: dict[str, Any] = {
            "schema_version": "1.0",
            "file": target.name,
            "sha256": hashlib.sha256(raw_bytes).hexdigest(),
            "bytes": len(raw_bytes),
            "rows": rows,
            "exported_at": exported_dt.isoformat(),
            "producer": producer,
            "terminal_version": terminal_version,
        }
        FinMarker.model_validate(fin_payload)
        fin_bytes = (json.dumps(fin_payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid .fin package metadata: {target.name}",
            details={"target_path": str(target), "error": str(exc)},
        ) from exc
    atomic_write_bytes(target, raw_bytes)
    atomic_write_bytes(f"{target}.fin", fin_bytes)
    return target


__all__ = [
    "FinMarker",
    "FinProducer",
    "atomic_write_bytes",
    "verify_fin_and_read_bytes",
    "write_atomic_with_fin",
]
