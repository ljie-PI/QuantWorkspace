"""Lightweight run_meta.json writer with cross-platform psutil peak RSS capture."""

from __future__ import annotations

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import TracebackType
from typing import Any, Literal

import psutil

from qw.core.errors import QuantError
from qw.core.models import RunMeta

SHANGHAI_TZ = timezone(timedelta(hours=8))


def get_peak_rss_mb() -> float | None:
    """Capture process peak RSS in MiB across platforms using psutil."""
    try:
        mem = psutil.Process().memory_info()
        peak_wset = getattr(mem, "peak_wset", None)
        rss_bytes: int = int(peak_wset) if peak_wset is not None and peak_wset > 0 else int(mem.rss)
        return round(rss_bytes / (1024.0 * 1024.0), 3)
    except Exception:
        return None


def write_run_meta(meta: RunMeta, path: Path) -> Path:
    """Atomically write ``RunMeta`` as UTF-8 JSON to ``path``."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".tmp-{target.name}-{uuid.uuid4().hex[:8]}")
    payload = meta.model_dump_json(indent=2) + "\n"
    with tmp.open("w", encoding="utf-8") as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, target)
    return target


class RunLogger:
    """Context manager recording command runtime metadata to ``run_meta.json``."""

    def __init__(
        self,
        command: str,
        runs_dir: Path = Path("runs"),
        params: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> None:
        self.command = command
        self.runs_dir = Path(runs_dir)
        self.params: dict[str, Any] = dict(params) if params is not None else {}
        now_tag = datetime.now(SHANGHAI_TZ).strftime("%Y%m%dT%H%M%S")
        self.run_id = run_id or f"{now_tag}_{uuid.uuid4().hex[:8]}"
        self._started_at: datetime | None = None
        self._start_perf: float = 0.0
        self._artifacts: list[str] = []
        self._status_override: Literal["success", "failed", "blocked"] | None = None
        self._error_code_override: str | None = None
        self.meta: RunMeta | None = None
        self.meta_path: Path | None = None

    def add_artifact(self, uri: str) -> None:
        """Register an output artifact path/URI produced during this run."""
        self._artifacts.append(uri)

    def mark_blocked(self, error_code: str | None = None) -> None:
        """Explicitly mark this run as ``blocked`` (e.g. quality blocker or kill switch)."""
        self._status_override = "blocked"
        self._error_code_override = error_code

    def __enter__(self) -> RunLogger:
        self._started_at = datetime.now(SHANGHAI_TZ)
        self._start_perf = time.perf_counter()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        finished_at = datetime.now(SHANGHAI_TZ)
        started_at = self._started_at or finished_at
        wall_time_ms = max(0, int(round((time.perf_counter() - self._start_perf) * 1000)))

        status: Literal["success", "failed", "blocked"]
        error_code: str | None = self._error_code_override
        if exc is not None:
            status = self._status_override or "failed"
            if isinstance(exc, QuantError):
                error_code = exc.code
            elif error_code is None:
                error_code = type(exc).__name__
        else:
            status = self._status_override or "success"

        self.meta = RunMeta(
            run_id=self.run_id,
            command=self.command,
            started_at=started_at,
            finished_at=finished_at,
            wall_time_ms=wall_time_ms,
            peak_rss_mb=get_peak_rss_mb(),
            status=status,
            params=self.params,
            error_code=error_code,
            artifacts=list(self._artifacts),
        )
        self.meta_path = write_run_meta(self.meta, self.runs_dir / self.run_id / "run_meta.json")


__all__ = ["RunLogger", "SHANGHAI_TZ", "get_peak_rss_mb", "write_run_meta"]
