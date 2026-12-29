"""Cross-process store workflow latch, canonical publish/read guard, and atomic Parquet I/O.

Lock ordering is strictly ``workflow -> publish``:
- ``store_workflow(root)`` serializes store initialization, DuckDB connections,
  canonical read/write workflows, quality/revisions appends, Layer 1 QA, and sync/export.
- ``canonical_read_guard(root)`` and ``canonical_publish_guard(root)`` share the same
  ``"publish"`` lock so readers (such as viz or standalone calendar reads) never observe
  a half-replaced canonical file, while ``raw/`` writes never acquire the publish guard.

Same-thread reentrancy is supported per normalized store root; other threads and other
processes serialize through OS locks (Windows current-session named mutexes via ``ctypes``;
POSIX ``fcntl.flock`` on directory inodes).
"""

from __future__ import annotations

import ctypes
import hashlib
import math
import os
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal

import pyarrow as pa
import pyarrow.parquet as pq

from qw.core.errors import CFG_INVALID, QuantError

if sys.platform != "win32":
    import fcntl

__all__ = [
    "LockName",
    "OnContentionHook",
    "atomic_write_parquet",
    "canonical_publish_guard",
    "canonical_read_guard",
    "lock_test_options",
    "prepare_parquet_temp",
    "publish_parquet_temp",
    "store_workflow",
]

LockName = Literal["workflow", "publish"]
OnContentionHook = Callable[[Path, LockName], None]

DEFAULT_LOCK_TIMEOUT_SECONDS: Final[float] = 30.0
_POSIX_POLL_INITIAL_SECONDS: Final[float] = 0.005
_POSIX_POLL_MAX_SECONDS: Final[float] = 0.02


@dataclass(frozen=True)
class _LockOptions:
    timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS
    on_contention: OnContentionHook | None = None


_OPTIONS_LOCK = threading.Lock()
_CURRENT_OPTIONS = _LockOptions()
_THREAD_STATE = threading.local()


def _get_options() -> _LockOptions:
    with _OPTIONS_LOCK:
        return _CURRENT_OPTIONS


def _held_map(lock_name: LockName) -> dict[str, int]:
    attr = "workflow" if lock_name == "workflow" else "publish"
    mapping: dict[str, int] | None = getattr(_THREAD_STATE, attr, None)
    if mapping is None:
        mapping = {}
        setattr(_THREAD_STATE, attr, mapping)
    return mapping


def _normalize_root(root: Path) -> tuple[Path, str]:
    resolved = Path(root).resolve()
    key = os.path.normcase(str(resolved))
    return resolved, key


@contextmanager
def lock_test_options(
    *,
    timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
    on_contention: OnContentionHook | None = None,
) -> Iterator[None]:
    """Process-local, restorable test configuration for store lock timeout & contention hook.

    ``on_contention(canonical_root, lock_name)`` is called once per contended outer
    acquire right after the initial non-blocking probe detects contention and right
    before entering the bounded wait loop. Uncontended and reentrant acquires do not
    invoke the hook.
    """
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or not math.isfinite(float(timeout_seconds))
        or float(timeout_seconds) < 0.0
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=f"lock timeout_seconds must be a finite number >= 0, got {timeout_seconds!r}",
            details={"timeout_seconds": repr(timeout_seconds)},
        )
    if on_contention is not None and not callable(on_contention):
        raise QuantError(
            code=CFG_INVALID,
            message="on_contention must be callable or None",
            details={"on_contention": repr(on_contention)},
        )

    global _CURRENT_OPTIONS
    new_opts = _LockOptions(
        timeout_seconds=float(timeout_seconds),
        on_contention=on_contention,
    )
    with _OPTIONS_LOCK:
        previous = _CURRENT_OPTIONS
        _CURRENT_OPTIONS = new_opts
    try:
        yield
    finally:
        with _OPTIONS_LOCK:
            _CURRENT_OPTIONS = previous


if sys.platform == "win32":
    _WAIT_OBJECT_0: Final[int] = 0x00000000
    _WAIT_ABANDONED: Final[int] = 0x00000080
    _WAIT_TIMEOUT: Final[int] = 0x00000102
    _WAIT_FAILED: Final[int] = 0xFFFFFFFF
    _WIN_WAIT_SLICE_MS: Final[int] = 200

    _KERNEL32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _KERNEL32.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.c_bool, ctypes.c_wchar_p]
    _KERNEL32.CreateMutexW.restype = ctypes.c_void_p
    _KERNEL32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    _KERNEL32.WaitForSingleObject.restype = ctypes.c_uint32
    _KERNEL32.ReleaseMutex.argtypes = [ctypes.c_void_p]
    _KERNEL32.ReleaseMutex.restype = ctypes.c_bool
    _KERNEL32.CloseHandle.argtypes = [ctypes.c_void_p]
    _KERNEL32.CloseHandle.restype = ctypes.c_bool

    def _win_mutex_name(root_key: str, lock_name: LockName) -> str:
        digest = hashlib.sha256(root_key.encode("utf-8")).hexdigest()
        return f"Local\\qw-{lock_name}-{digest}"

    @contextmanager
    def _os_acquire_lock(
        resolved_root: Path,
        root_key: str,
        lock_name: LockName,
        *,
        create_dir: bool,
    ) -> Iterator[None]:
        if create_dir:
            if lock_name == "workflow":
                resolved_root.mkdir(parents=True, exist_ok=True)
            else:
                (resolved_root / "canonical").mkdir(parents=True, exist_ok=True)

        opts = _get_options()
        mutex_name = _win_mutex_name(root_key, lock_name)
        handle = _KERNEL32.CreateMutexW(None, False, mutex_name)
        if not handle:
            err = ctypes.get_last_error()
            raise QuantError(
                code=CFG_INVALID,
                message=f"failed to create Windows mutex for {lock_name} lock (winerr={err})",
                details={
                    "store_root": str(resolved_root),
                    "lock": lock_name,
                    "winerr": err,
                },
            )

        acquired = False
        try:
            rc = int(_KERNEL32.WaitForSingleObject(handle, 0))
            if rc in (_WAIT_OBJECT_0, _WAIT_ABANDONED):
                acquired = True
            elif rc == _WAIT_TIMEOUT:
                if opts.on_contention is not None:
                    opts.on_contention(resolved_root, lock_name)
                deadline = time.monotonic() + opts.timeout_seconds
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        raise QuantError(
                            code=CFG_INVALID,
                            message=(
                                f"timed out after {opts.timeout_seconds}s waiting for "
                                f"{lock_name} lock on {resolved_root}"
                            ),
                            details={
                                "store_root": str(resolved_root),
                                "lock": lock_name,
                                "timeout_seconds": opts.timeout_seconds,
                            },
                        )
                    wait_ms = max(1, min(_WIN_WAIT_SLICE_MS, int(math.ceil(remaining * 1000.0))))
                    rc = int(_KERNEL32.WaitForSingleObject(handle, wait_ms))
                    if rc in (_WAIT_OBJECT_0, _WAIT_ABANDONED):
                        acquired = True
                        break
                    if rc == _WAIT_TIMEOUT:
                        continue
                    err = ctypes.get_last_error()
                    raise QuantError(
                        code=CFG_INVALID,
                        message=(
                            f"WaitForSingleObject failed for {lock_name} lock "
                            f"(rc={rc}, winerr={err})"
                        ),
                        details={
                            "store_root": str(resolved_root),
                            "lock": lock_name,
                            "winerr": err,
                        },
                    )
            else:
                err = ctypes.get_last_error()
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"WaitForSingleObject failed for {lock_name} lock "
                        f"(rc={rc}, winerr={err})"
                    ),
                    details={
                        "store_root": str(resolved_root),
                        "lock": lock_name,
                        "winerr": err,
                    },
                )
            yield
        finally:
            if acquired:
                _KERNEL32.ReleaseMutex(handle)
            _KERNEL32.CloseHandle(handle)

else:

    @contextmanager
    def _os_acquire_lock(
        resolved_root: Path,
        root_key: str,
        lock_name: LockName,
        *,
        create_dir: bool,
    ) -> Iterator[None]:
        del root_key
        target_dir = resolved_root if lock_name == "workflow" else (resolved_root / "canonical")
        if create_dir:
            target_dir.mkdir(parents=True, exist_ok=True)
        elif not target_dir.is_dir():
            # Read-only guard never creates missing directories or lock files.
            yield
            return

        opts = _get_options()
        try:
            fd = os.open(str(target_dir), os.O_RDONLY)
        except FileNotFoundError:
            if not create_dir:
                yield
                return
            raise

        acquired = False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except BlockingIOError:
                if opts.on_contention is not None:
                    opts.on_contention(resolved_root, lock_name)
                deadline = time.monotonic() + opts.timeout_seconds
                sleep_s = _POSIX_POLL_INITIAL_SECONDS
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        raise QuantError(
                            code=CFG_INVALID,
                            message=(
                                f"timed out after {opts.timeout_seconds}s waiting for "
                                f"{lock_name} lock on {resolved_root}"
                            ),
                            details={
                                "store_root": str(resolved_root),
                                "lock": lock_name,
                                "timeout_seconds": opts.timeout_seconds,
                            },
                        ) from None
                    time.sleep(min(sleep_s, remaining))
                    sleep_s = min(_POSIX_POLL_MAX_SECONDS, sleep_s * 1.5)
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        acquired = True
                        break
                    except BlockingIOError:
                        continue
            yield
        finally:
            if acquired:
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)


@contextmanager
def _acquire_store_lock(
    root: Path,
    lock_name: LockName,
    *,
    create_dir: bool,
) -> Iterator[None]:
    resolved_root, root_key = _normalize_root(root)
    workflow_held = _held_map("workflow")
    publish_held = _held_map("publish")

    if lock_name == "workflow":
        if publish_held.get(root_key, 0) > 0 and workflow_held.get(root_key, 0) == 0:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    "invalid lock acquisition order: cannot acquire workflow latch "
                    "while holding publish guard"
                ),
                details={"store_root": str(resolved_root), "lock": "workflow"},
            )
        held = workflow_held
    else:
        held = publish_held

    depth = held.get(root_key, 0)
    if depth > 0:
        held[root_key] = depth + 1
        try:
            yield
        finally:
            new_depth = held.get(root_key, 1) - 1
            if new_depth <= 0:
                held.pop(root_key, None)
            else:
                held[root_key] = new_depth
        return

    with _os_acquire_lock(resolved_root, root_key, lock_name, create_dir=create_dir):
        held[root_key] = 1
        try:
            yield
        finally:
            new_depth = held.get(root_key, 1) - 1
            if new_depth <= 0:
                held.pop(root_key, None)
            else:
                held[root_key] = new_depth


def store_workflow(root: Path) -> AbstractContextManager[None]:
    """Acquire the store-wide workflow latch (reentrant on the same thread)."""
    return _acquire_store_lock(root, "workflow", create_dir=True)


def canonical_read_guard(root: Path) -> AbstractContextManager[None]:
    """Acquire the canonical read/publish guard without creating missing directories."""
    return _acquire_store_lock(root, "publish", create_dir=False)


def canonical_publish_guard(root: Path) -> AbstractContextManager[None]:
    """Acquire the canonical publish guard (same lock as :func:`canonical_read_guard`)."""
    return _acquire_store_lock(root, "publish", create_dir=True)


def prepare_parquet_temp(table: pa.Table, target: Path) -> Path:
    """Write and ``fsync`` ``table`` into a sibling temporary file beside ``target``."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            pq.write_table(table, fh)
            fh.flush()
            os.fsync(fh.fileno())
        return tmp_path
    except BaseException:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def publish_parquet_temp(
    tmp_path: Path,
    target: Path,
    *,
    publish_root: Path | None = None,
) -> Path:
    """Atomically replace ``target`` with ``tmp_path``, using publish guard for canonical files."""
    try:
        if publish_root is not None:
            with canonical_publish_guard(publish_root):
                os.replace(tmp_path, target)
        else:
            os.replace(tmp_path, target)
        return target
    except BaseException:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def atomic_write_parquet(
    table: pa.Table,
    target: Path,
    *,
    publish_root: Path | None = None,
) -> Path:
    """Atomically write a Parquet table via sibling temp file + ``fsync`` + ``os.replace``.

    Pass ``publish_root=store.root`` for canonical files so replacement serializes with
    :func:`canonical_read_guard`. Pass ``publish_root=None`` for ``raw/`` writes.
    """
    tmp_path = prepare_parquet_temp(table, target)
    return publish_parquet_temp(tmp_path, target, publish_root=publish_root)
