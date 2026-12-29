"""Tests for qw.data._canonical_io cross-process locks, publish guard, and lock_test_options."""

from __future__ import annotations

import multiprocessing
import threading
import time
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.errors import CFG_INVALID, QuantError
from qw.data._canonical_io import (
    atomic_write_parquet,
    canonical_publish_guard,
    canonical_read_guard,
    lock_test_options,
    store_workflow,
)


def _spawn_waiter_worker(
    root_str: str,
    lock_name: Literal["workflow", "publish"],
    timeout_seconds: float,
    result_queue: multiprocessing.Queue[dict[str, object]],
    started_event: multiprocessing.synchronize.Event,
) -> None:
    """Spawned child process that installs its own lock_test_options and acquires a lock."""
    root = Path(root_str)
    hook_calls: list[tuple[str, str]] = []

    def _on_contention(canon_root: Path, name: Literal["workflow", "publish"]) -> None:
        hook_calls.append((str(canon_root), name))
        started_event.set()

    cm_factory = store_workflow if lock_name == "workflow" else canonical_read_guard
    try:
        with lock_test_options(timeout_seconds=timeout_seconds, on_contention=_on_contention):
            with cm_factory(root):
                acquired_at = time.monotonic()
        result_queue.put(
            {
                "ok": True,
                "acquired_at": acquired_at,
                "hook_calls": hook_calls,
            }
        )
    except QuantError as exc:
        result_queue.put(
            {
                "ok": False,
                "error_code": exc.code,
                "hook_calls": hook_calls,
            }
        )


class TestLockSemanticsAndOrdering:
    def test_canonical_read_guard_never_creates_missing_directories(self, tmp_path: Path) -> None:
        missing_root = tmp_path / "does_not_exist_yet"
        assert not missing_root.exists()
        with canonical_read_guard(missing_root):
            assert not missing_root.exists()
        assert not missing_root.exists()

    def test_store_workflow_creates_root_and_supports_same_thread_reentrancy(
        self, tmp_path: Path
    ) -> None:
        root = tmp_path / "new_store"
        hook_calls: list[tuple[Path, str]] = []

        def _hook(p: Path, name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((p, name))

        with lock_test_options(timeout_seconds=5.0, on_contention=_hook):
            with store_workflow(root):
                assert root.is_dir()
                with store_workflow(root):
                    with canonical_publish_guard(root):
                        with canonical_read_guard(root):
                            pass

        # Uncontended + reentrant acquires must never fire on_contention
        assert hook_calls == []

    def test_reverse_lock_order_publish_to_workflow_raises_cfg_invalid(
        self, tmp_path: Path
    ) -> None:
        with canonical_read_guard(tmp_path):
            with pytest.raises(QuantError) as exc_info:
                with store_workflow(tmp_path):
                    pass
        assert exc_info.value.code == CFG_INVALID

    def test_lock_test_options_restores_previous_state_even_on_error(
        self, tmp_path: Path
    ) -> None:
        outer_calls: list[str] = []
        inner_calls: list[str] = []

        with lock_test_options(
            timeout_seconds=2.0,
            on_contention=lambda _p, n: outer_calls.append(n),
        ):
            with pytest.raises(RuntimeError, match="boom"):
                with lock_test_options(
                    timeout_seconds=0.05,
                    on_contention=lambda _p, n: inner_calls.append(n),
                ):
                    raise RuntimeError("boom")

            # After inner failure, outer hook and timeout must be restored
            entered = threading.Event()
            release = threading.Event()

            def _holder() -> None:
                with store_workflow(tmp_path):
                    entered.set()
                    release.wait(timeout=5.0)

            t = threading.Thread(target=_holder)
            t.start()
            assert entered.wait(timeout=5.0)
            try:
                def _release_soon() -> None:
                    time.sleep(0.05)
                    release.set()

                threading.Thread(target=_release_soon).start()
                with store_workflow(tmp_path):
                    pass
            finally:
                release.set()
                t.join(timeout=5.0)

        assert inner_calls == []
        assert outer_calls == ["workflow"]

    @pytest.mark.parametrize("bad_timeout", [-0.1, float("nan"), float("inf"), True])
    def test_lock_test_options_rejects_invalid_timeout(self, bad_timeout: object) -> None:
        with pytest.raises(QuantError) as exc_info:
            with lock_test_options(timeout_seconds=bad_timeout):  # type: ignore[arg-type]
                pass
        assert exc_info.value.code == CFG_INVALID


class TestThreadAndProcessContention:
    def test_publish_and_read_guard_serialize_and_fire_hook_once(self, tmp_path: Path) -> None:
        (tmp_path / "canonical").mkdir(parents=True, exist_ok=True)
        holder_entered = threading.Event()
        contended_seen = threading.Event()
        allow_release = threading.Event()
        hook_calls: list[tuple[Path, str]] = []
        timeline: list[str] = []

        def _holder() -> None:
            with canonical_publish_guard(tmp_path):
                timeline.append("holder_acquired")
                holder_entered.set()
                assert allow_release.wait(timeout=5.0)
                timeline.append("holder_releasing")

        def _hook(canon_root: Path, lock_name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((canon_root, lock_name))
            contended_seen.set()

        t = threading.Thread(target=_holder)
        t.start()
        assert holder_entered.wait(timeout=5.0)

        def _unblock_after_hook() -> None:
            assert contended_seen.wait(timeout=5.0)
            time.sleep(0.02)
            allow_release.set()

        unblocker = threading.Thread(target=_unblock_after_hook)
        unblocker.start()
        try:
            with lock_test_options(timeout_seconds=5.0, on_contention=_hook):
                with canonical_read_guard(tmp_path):
                    timeline.append("reader_acquired")
                    # Reentrant acquire while held must NOT trigger hook a second time
                    with canonical_read_guard(tmp_path):
                        pass
        finally:
            allow_release.set()
            unblocker.join(timeout=5.0)
            t.join(timeout=5.0)

        assert hook_calls == [(tmp_path.resolve(), "publish")]
        assert timeline == ["holder_acquired", "holder_releasing", "reader_acquired"]

    def test_contention_timeout_raises_cfg_invalid(self, tmp_path: Path) -> None:
        holder_entered = threading.Event()
        release = threading.Event()
        hook_calls: list[tuple[Path, str]] = []

        def _holder() -> None:
            with store_workflow(tmp_path):
                holder_entered.set()
                release.wait(timeout=5.0)

        t = threading.Thread(target=_holder)
        t.start()
        assert holder_entered.wait(timeout=5.0)
        try:
            with lock_test_options(
                timeout_seconds=0.1,
                on_contention=lambda p, n: hook_calls.append((p, n)),
            ):
                with pytest.raises(QuantError) as exc_info:
                    with store_workflow(tmp_path):
                        pass
            assert exc_info.value.code == CFG_INVALID
            assert exc_info.value.details["lock"] == "workflow"
            assert hook_calls == [(tmp_path.resolve(), "workflow")]
        finally:
            release.set()
            t.join(timeout=5.0)

    def test_atomic_write_parquet_guards_canonical_but_not_raw(self, tmp_path: Path) -> None:
        (tmp_path / "canonical").mkdir(parents=True, exist_ok=True)
        (tmp_path / "raw").mkdir(parents=True, exist_ok=True)
        table = pa.table({"x": [1, 2, 3]})

        holder_entered = threading.Event()
        release = threading.Event()

        def _hold_publish() -> None:
            with canonical_read_guard(tmp_path):
                holder_entered.set()
                release.wait(timeout=5.0)

        t = threading.Thread(target=_hold_publish)
        t.start()
        assert holder_entered.wait(timeout=5.0)
        try:
            # Raw write (publish_root=None) must NOT block on publish guard
            raw_target = tmp_path / "raw" / "sample.parquet"
            atomic_write_parquet(table, raw_target, publish_root=None)
            assert pq.read_table(raw_target).num_rows == 3

            # Canonical write (publish_root=tmp_path) MUST respect publish guard
            canon_target = tmp_path / "canonical" / "sample.parquet"
            hook_calls: list[str] = []
            with lock_test_options(
                timeout_seconds=0.1,
                on_contention=lambda _p, n: hook_calls.append(n),
            ):
                with pytest.raises(QuantError) as exc_info:
                    atomic_write_parquet(table, canon_target, publish_root=tmp_path)
            assert exc_info.value.code == CFG_INVALID
            assert hook_calls == ["publish"]
            assert not canon_target.exists()
        finally:
            release.set()
            t.join(timeout=5.0)

    @pytest.mark.parametrize("lock_name", ["workflow", "publish"])
    def test_spawn_subprocess_serializes_and_fires_local_contention_hook(
        self,
        tmp_path: Path,
        lock_name: Literal["workflow", "publish"],
    ) -> None:
        (tmp_path / "canonical").mkdir(parents=True, exist_ok=True)
        ctx = multiprocessing.get_context("spawn")
        queue: multiprocessing.Queue[dict[str, object]] = ctx.Queue()
        contended = ctx.Event()

        holder_cm = store_workflow if lock_name == "workflow" else canonical_publish_guard
        with holder_cm(tmp_path):
            proc = ctx.Process(
                target=_spawn_waiter_worker,
                args=(str(tmp_path), lock_name, 10.0, queue, contended),
            )
            proc.start()
            assert contended.wait(timeout=10.0), "child did not observe contention"
            released_at = time.monotonic()

        proc.join(timeout=10.0)
        assert proc.exitcode == 0
        result = queue.get(timeout=5.0)
        assert result["ok"] is True
        assert result["hook_calls"] == [(str(tmp_path.resolve()), lock_name)]
        assert float(result["acquired_at"]) >= released_at  # type: ignore[arg-type]

    def test_spawn_subprocess_timeout_raises_cfg_invalid(self, tmp_path: Path) -> None:
        ctx = multiprocessing.get_context("spawn")
        queue: multiprocessing.Queue[dict[str, object]] = ctx.Queue()
        contended = ctx.Event()

        with store_workflow(tmp_path):
            proc = ctx.Process(
                target=_spawn_waiter_worker,
                args=(str(tmp_path), "workflow", 0.2, queue, contended),
            )
            proc.start()
            assert contended.wait(timeout=10.0)
            proc.join(timeout=10.0)

        assert proc.exitcode == 0
        result = queue.get(timeout=5.0)
        assert result["ok"] is False
        assert result["error_code"] == CFG_INVALID
        assert result["hook_calls"] == [(str(tmp_path.resolve()), "workflow")]
