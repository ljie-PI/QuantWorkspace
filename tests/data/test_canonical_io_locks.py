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
        entered = threading.Event()
        release = threading.Event()

        def _outer_hook(_p: Path, name: Literal["workflow", "publish"]) -> None:
            outer_calls.append(name)
            release.set()

        with lock_test_options(
            timeout_seconds=2.0,
            on_contention=_outer_hook,
        ):
            with pytest.raises(RuntimeError, match="boom"):
                with lock_test_options(
                    timeout_seconds=0.05,
                    on_contention=lambda _p, n: inner_calls.append(n),
                ):
                    raise RuntimeError("boom")

            # After inner failure, outer hook and timeout must be restored.
            def _holder() -> None:
                with store_workflow(tmp_path):
                    entered.set()
                    assert release.wait(timeout=5.0)

            t = threading.Thread(target=_holder)
            t.start()
            assert entered.wait(timeout=5.0)
            try:
                with store_workflow(tmp_path):
                    pass
            finally:
                release.set()
                t.join(timeout=5.0)
                assert not t.is_alive()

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
            allow_release.set()

        t = threading.Thread(target=_holder)
        t.start()
        assert holder_entered.wait(timeout=5.0)
        try:
            with lock_test_options(timeout_seconds=5.0, on_contention=_hook):
                with canonical_read_guard(tmp_path):
                    timeline.append("reader_acquired")
                    # Reentrant acquire while held must NOT trigger hook a second time
                    with canonical_read_guard(tmp_path):
                        pass
        finally:
            allow_release.set()
            t.join(timeout=5.0)
            assert not t.is_alive()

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


class TestDirectDataStoreAndQASerialization:
    """End-to-end deterministic serialization of direct DataStore writers and persistent QA."""

    def test_two_direct_datastore_writers_serialize_cleanly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from datetime import date

        import pandas as pd

        import qw.data.store as store_mod
        from qw.data.store import DataStore

        store1 = DataStore(tmp_path)
        store2 = DataStore(tmp_path)
        d1 = date(2026, 7, 6)
        target_daily = store1.canonical_path("daily", year=2026)

        writer1_paused = threading.Event()
        allow_writer1_finish = threading.Event()
        writer1_done = threading.Event()
        hook_calls: list[tuple[Path, str]] = []
        writer1_was_active_on_contention: list[bool] = []
        errors: list[BaseException] = []

        real_publish = store_mod.publish_parquet_temp
        paused_once = False
        pause_guard = threading.Lock()

        def _pause_first_writer_publish(
            tmp_path_arg: Path, target: Path, *, publish_root: Path | None = None
        ) -> Path:
            nonlocal paused_once
            should_pause = False
            with pause_guard:
                if target == target_daily and not paused_once:
                    paused_once = True
                    should_pause = True
            if should_pause:
                writer1_paused.set()
                assert allow_writer1_finish.wait(timeout=10.0)
            return real_publish(tmp_path_arg, target, publish_root=publish_root)

        monkeypatch.setattr(store_mod, "publish_parquet_temp", _pause_first_writer_publish)

        def _daily_row(inst: str, close: float) -> dict[str, object]:
            return {
                "trade_date": d1,
                "instrument_id": inst,
                "open": close,
                "high": close,
                "low": close,
                "close": close,
                "pre_close": close,
                "volume_shares": 1000,
                "turnover_cny": close * 1000.0,
                "source": "tushare",
            }

        def _writer1() -> None:
            try:
                store1.write_canonical("daily", pd.DataFrame([_daily_row("XSHG:600000", 10.0)]))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
            finally:
                writer1_done.set()

        def _writer2() -> None:
            try:
                store2.write_canonical("daily", pd.DataFrame([_daily_row("XSHE:000001", 20.0)]))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        def _on_contention(root: Path, lock_name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((root, lock_name))
            writer1_was_active_on_contention.append(not writer1_done.is_set())
            allow_writer1_finish.set()

        t1 = threading.Thread(target=_writer1)
        t2 = threading.Thread(target=_writer2)
        t1.start()
        assert writer1_paused.wait(timeout=10.0), "writer1 did not reach publish barrier"
        try:
            with lock_test_options(timeout_seconds=10.0, on_contention=_on_contention):
                t2.start()
                t2.join(timeout=10.0)
        finally:
            allow_writer1_finish.set()
            t1.join(timeout=10.0)
            if t2.is_alive():
                t2.join(timeout=10.0)

        assert not t1.is_alive()
        assert not t2.is_alive()
        assert errors == []
        assert hook_calls == [(tmp_path.resolve(), "workflow")]
        assert writer1_was_active_on_contention == [True]

        merged = store1.read_canonical("daily", start_date=d1, end_date=d1)
        assert set(merged["instrument_id"].tolist()) == {"XSHG:600000", "XSHE:000001"}
        assert store1.current_generation("market", d1) == 2

    def test_direct_datastore_writer_and_persistent_market_qa_serialize(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from datetime import date, datetime

        import pandas as pd

        import qw.data.store as store_mod
        from qw.core.run_log import SHANGHAI_TZ
        from qw.data.quality import DataQualityChecker
        from qw.data.store import DataStore

        store1 = DataStore(tmp_path)
        store2 = DataStore(tmp_path)
        d1 = date(2026, 7, 6)
        store1.write_canonical(
            "trade_cal",
            pd.DataFrame([{"exchange": "XSHG", "trade_date": d1, "is_open": True}]),
        )
        store1.write_canonical(
            "daily",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600000",
                        "open": 10.0,
                        "high": 10.2,
                        "low": 9.9,
                        "close": 10.0,
                        "pre_close": 10.0,
                        "volume_shares": 1000,
                        "turnover_cny": 10000.0,
                        "source": "tushare",
                    }
                ]
            ),
        )
        store1.write_canonical(
            "adj_factor",
            pd.DataFrame(
                [
                    {
                        "trade_date": d1,
                        "instrument_id": "XSHG:600000",
                        "adj_factor": 1.0,
                        "source": "tushare",
                    }
                ]
            ),
        )
        gen_before = store1.current_generation("market", d1)
        target_daily = store1.canonical_path("daily", year=2026)

        writer_paused = threading.Event()
        allow_writer_finish = threading.Event()
        writer_done = threading.Event()
        hook_calls: list[tuple[Path, str]] = []
        writer_active_at_contention: list[bool] = []
        qa_reports: list[object] = []
        errors: list[BaseException] = []

        real_publish = store_mod.publish_parquet_temp
        paused_once = False
        pause_guard = threading.Lock()

        def _pause_writer_publish(
            tmp_path_arg: Path, target: Path, *, publish_root: Path | None = None
        ) -> Path:
            nonlocal paused_once
            should_pause = False
            with pause_guard:
                if target == target_daily and not paused_once:
                    paused_once = True
                    should_pause = True
            if should_pause:
                writer_paused.set()
                assert allow_writer_finish.wait(timeout=10.0)
            return real_publish(tmp_path_arg, target, publish_root=publish_root)

        monkeypatch.setattr(store_mod, "publish_parquet_temp", _pause_writer_publish)

        def _writer() -> None:
            try:
                store1.write_canonical(
                    "daily",
                    pd.DataFrame(
                        [
                            {
                                "trade_date": d1,
                                "instrument_id": "XSHG:600000",
                                "open": 10.0,
                                "high": 10.5,
                                "low": 9.9,
                                "close": 10.5,
                                "pre_close": 10.0,
                                "volume_shares": 1200,
                                "turnover_cny": 12600.0,
                                "source": "tushare",
                            }
                        ]
                    ),
                )
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
            finally:
                writer_done.set()

        def _qa_worker() -> None:
            try:
                checker = DataQualityChecker(
                    store2,
                    now_fn=lambda: datetime(2026, 7, 6, 16, 0, tzinfo=SHANGHAI_TZ),
                )
                qa_reports.append(checker.run_layer1(d1, persist_log=True))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        def _on_contention(root: Path, lock_name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((root, lock_name))
            writer_active_at_contention.append(not writer_done.is_set())
            allow_writer_finish.set()

        t_writer = threading.Thread(target=_writer)
        t_qa = threading.Thread(target=_qa_worker)
        t_writer.start()
        assert writer_paused.wait(timeout=10.0), "writer did not reach publish barrier"
        try:
            with lock_test_options(timeout_seconds=10.0, on_contention=_on_contention):
                t_qa.start()
                t_qa.join(timeout=10.0)
        finally:
            allow_writer_finish.set()
            t_writer.join(timeout=10.0)
            if t_qa.is_alive():
                t_qa.join(timeout=10.0)

        assert not t_writer.is_alive()
        assert not t_qa.is_alive()
        assert errors == []
        assert hook_calls == [(tmp_path.resolve(), "workflow")]
        assert writer_active_at_contention == [True]
        assert len(qa_reports) == 1

        records = store2.read_quality_log_records(
            trade_date=d1, layer="layer1", scope="market", latest_only=True
        )
        assert len(records) == 1
        assert records[0].status == "pass"
        assert records[0].data_generation == gen_before + 1

    def test_direct_datastore_writer_and_persistent_financial_qa_serialize(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from datetime import date, datetime

        import pandas as pd

        import qw.data.store as store_mod
        from qw.core.run_log import SHANGHAI_TZ
        from qw.data.quality import DataQualityChecker
        from qw.data.store import DataStore

        store1 = DataStore(tmp_path)
        store2 = DataStore(tmp_path)
        as_of = date(2025, 5, 1)
        base_row = {
            "instrument_id": "XSHG:600000",
            "report_period_end": date(2025, 3, 31),
            "report_period": 202501,
            "ann_date": date(2025, 4, 25),
            "update_flag": 0,
            "report_type": "1",
            "statement": "income",
            "field": "revenue",
            "metric_kind": "flow_ytd",
            "value": 100.0,
            "source": "tushare",
        }
        store1.write_canonical("financial_pit", pd.DataFrame([base_row]))
        assert store1.current_generation("financial_pit", as_of) == 1
        target_fin = store1.canonical_path("financial_pit", year=2025)

        writer_paused = threading.Event()
        allow_writer_finish = threading.Event()
        writer_done = threading.Event()
        hook_calls: list[tuple[Path, str]] = []
        writer_active_at_contention: list[bool] = []
        errors: list[BaseException] = []

        real_publish = store_mod.publish_parquet_temp
        paused_once = False
        pause_guard = threading.Lock()

        def _pause_fin_publish(
            tmp_path_arg: Path, target: Path, *, publish_root: Path | None = None
        ) -> Path:
            nonlocal paused_once
            should_pause = False
            with pause_guard:
                if target == target_fin and not paused_once:
                    paused_once = True
                    should_pause = True
            if should_pause:
                writer_paused.set()
                assert allow_writer_finish.wait(timeout=10.0)
            return real_publish(tmp_path_arg, target, publish_root=publish_root)

        monkeypatch.setattr(store_mod, "publish_parquet_temp", _pause_fin_publish)

        def _writer() -> None:
            try:
                store1.write_canonical(
                    "financial_pit",
                    pd.DataFrame([{**base_row, "value": 120.0}]),
                )
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
            finally:
                writer_done.set()

        def _qa_worker() -> None:
            try:
                checker = DataQualityChecker(
                    store2,
                    now_fn=lambda: datetime(2025, 5, 1, 16, 0, tzinfo=SHANGHAI_TZ),
                )
                checker.check_financial_pit(as_of, persist_log=True)
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        def _on_contention(root: Path, lock_name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((root, lock_name))
            writer_active_at_contention.append(not writer_done.is_set())
            allow_writer_finish.set()

        t_writer = threading.Thread(target=_writer)
        t_qa = threading.Thread(target=_qa_worker)
        t_writer.start()
        assert writer_paused.wait(timeout=10.0), "writer did not reach publish barrier"
        try:
            with lock_test_options(timeout_seconds=10.0, on_contention=_on_contention):
                t_qa.start()
                t_qa.join(timeout=10.0)
        finally:
            allow_writer_finish.set()
            t_writer.join(timeout=10.0)
            if t_qa.is_alive():
                t_qa.join(timeout=10.0)

        assert not t_writer.is_alive()
        assert not t_qa.is_alive()
        assert errors == []
        assert hook_calls == [(tmp_path.resolve(), "workflow")]
        assert writer_active_at_contention == [True]

        records = store2.read_quality_log_records(
            trade_date=as_of, layer="layer1", scope="financial_pit", latest_only=True
        )
        assert len(records) == 1
        assert records[0].status == "pass"
        assert records[0].data_generation == 2

