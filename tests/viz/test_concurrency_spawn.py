"""Windows ``spawn`` dual-process concurrency and lock-coordination tests (Issue #87).

Uses ``multiprocessing.get_context("spawn")`` with module top-level picklable targets,
explicit ``Event`` barriers (``ready`` / ``contended`` / ``release``), traceback result
queues, bounded ``wait`` / ``join``, and ``finally`` cleanup — ZERO ``time.sleep`` ordering.
"""

from __future__ import annotations

import multiprocessing
import traceback
from datetime import date
from pathlib import Path
from typing import Literal

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qw.core.errors import CFG_INVALID, QuantError
from qw.data._canonical_io import canonical_read_guard, lock_test_options
from qw.data.store import CANONICAL_SPECS, DataStore
from qw.viz.queries import query_stock_overview

_WAIT_TIMEOUT = 20.0


def _seed_canonical_daily(root: Path, close_price: float) -> Path:
    """Create initial canonical daily + trade_cal without creating qw.duckdb."""
    canonical = root / "canonical"
    cal_path = canonical / "trade_cal.parquet"
    cal_path.parent.mkdir(parents=True, exist_ok=True)
    cal_spec = CANONICAL_SPECS["trade_cal"]
    pq.write_table(
        pa.table(
            {
                "exchange": ["SZSE"],
                "trade_date": [date(2026, 3, 2)],
                "is_open": [True],
            },
            schema=cal_spec.schema,
        ),
        cal_path,
    )

    daily_path = canonical / "daily" / "year=2026" / "part.parquet"
    daily_path.parent.mkdir(parents=True, exist_ok=True)
    daily_spec = CANONICAL_SPECS["daily"]
    pq.write_table(
        pa.table(
            {
                "trade_date": [date(2026, 3, 2)],
                "instrument_id": ["000001.SZ"],
                "open": [close_price],
                "high": [close_price],
                "low": [close_price],
                "close": [close_price],
                "pre_close": [close_price],
                "volume_shares": [100_000],
                "turnover_cny": [close_price * 100_000.0],
                "source": ["tushare"],
            },
            schema=daily_spec.schema,
        ),
        daily_path,
    )
    return daily_path


def _daily_df(close_price: float) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "trade_date": date(2026, 3, 2),
                "instrument_id": "000001.SZ",
                "open": close_price,
                "high": close_price,
                "low": close_price,
                "close": close_price,
                "pre_close": close_price,
                "volume_shares": 100_000,
                "turnover_cny": close_price * 100_000.0,
                "source": "tushare",
            }
        ]
    )


def _scenario1_reader_worker(
    root_str: str,
    target_parquet_str: str,
    exercise_memory_duckdb: bool,
    reader_ready: multiprocessing.synchronize.Event,
    allow_release: multiprocessing.synchronize.Event,
    writer_done: multiprocessing.synchronize.Event,
    result_queue: multiprocessing.Queue[dict[str, object]],
) -> None:
    """Spawned viz reader A: NEVER instantiates DataStore, holds real OS Parquet handle."""
    root = Path(root_str)
    target = Path(target_parquet_str)
    try:
        mem_close_before: float | None = None
        with canonical_read_guard(root):
            # Hold a real OS-level open file handle on the target Parquet partition
            with open(target, "rb") as fh:
                magic = fh.read(4)
                assert magic == b"PAR1", f"unexpected parquet magic: {magic!r}"

                con: duckdb.DuckDBPyConnection | None = None
                try:
                    if exercise_memory_duckdb:
                        # Separately exercise :memory: DuckDB query lifecycle (note: connection
                        # alone does not hold the Parquet file handle after fetchone, hence the
                        # explicit open() handle above tests Windows file-replace exclusion).
                        con = duckdb.connect(":memory:")
                        con.execute("SET autoinstall_known_extensions = false")
                        con.execute("SET autoload_known_extensions = false")
                        row = con.execute(
                            "SELECT close FROM read_parquet(?) LIMIT 1",
                            [str(target)],
                        ).fetchone()
                        assert row is not None
                        mem_close_before = float(row[0])

                    reader_ready.set()
                    released = allow_release.wait(timeout=_WAIT_TIMEOUT)
                    assert released, "reader timed out waiting for contention release"
                finally:
                    if con is not None:
                        con.close()

        # Wait until writer finishes canonical publish, then read back via public viz query
        assert writer_done.wait(timeout=_WAIT_TIMEOUT), "reader timed out waiting for writer"
        overview = query_stock_overview(root, "000001.SZ", today=date(2026, 3, 2))
        after_close = overview.bars[0].raw_close if overview.bars else None
        result_queue.put(
            {
                "ok": True,
                "mem_close_before": mem_close_before,
                "after_close": after_close,
            }
        )
    except BaseException:
        reader_ready.set()
        result_queue.put({"ok": False, "traceback": traceback.format_exc()})


def _scenario1_writer_worker(
    root_str: str,
    new_close: float,
    writer_init_done: multiprocessing.synchronize.Event,
    reader_ready: multiprocessing.synchronize.Event,
    contended: multiprocessing.synchronize.Event,
    writer_done: multiprocessing.synchronize.Event,
    result_queue: multiprocessing.Queue[dict[str, object]],
) -> None:
    """Spawned writer B: initializes DataStore BEFORE barrier, replaces canonical Parquet."""
    root = Path(root_str)
    hook_calls: list[tuple[str, str]] = []
    try:
        # Complete baseline DataStore initialization BEFORE barrier
        store = DataStore(root)
        writer_init_done.set()

        assert reader_ready.wait(timeout=_WAIT_TIMEOUT), "writer timed out waiting for reader"

        def _on_contention(canon_root: Path, lock_name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((str(canon_root), lock_name))
            if lock_name == "publish":
                contended.set()

        with lock_test_options(timeout_seconds=_WAIT_TIMEOUT, on_contention=_on_contention):
            store.write_canonical("daily", _daily_df(new_close), source="tushare")

        # Read back canonical value directly after replacement
        table = pq.read_table(store.canonical_path("daily", year=2026))
        written_close = float(table.column("close").to_pylist()[0])
        writer_done.set()
        result_queue.put(
            {
                "ok": True,
                "hook_calls": hook_calls,
                "written_close": written_close,
            }
        )
    except BaseException:
        contended.set()
        writer_done.set()
        result_queue.put(
            {"ok": False, "traceback": traceback.format_exc(), "hook_calls": hook_calls}
        )


def _scenario2_holder_worker(
    root_str: str,
    holder_ready: multiprocessing.synchronize.Event,
    allow_release: multiprocessing.synchronize.Event,
    result_queue: multiprocessing.Queue[dict[str, object]],
) -> None:
    """Spawned holder A: constructs DataStore beforehand, holds real duckdb_connection()."""
    root = Path(root_str)
    try:
        store = DataStore(root)
        with store.duckdb_connection() as con:
            val = con.execute("SELECT 1").fetchone()
            assert val == (1,)
            holder_ready.set()
            released = allow_release.wait(timeout=_WAIT_TIMEOUT)
            assert released, "holder timed out waiting for release"
        result_queue.put({"ok": True})
    except BaseException:
        holder_ready.set()
        result_queue.put({"ok": False, "traceback": traceback.format_exc()})


def _scenario2_actor_worker(
    root_str: str,
    operation: Literal["query", "write_canonical", "query_timeout"],
    timeout_seconds: float,
    actor_init_done: multiprocessing.synchronize.Event,
    holder_ready: multiprocessing.synchronize.Event,
    contended: multiprocessing.synchronize.Event,
    result_queue: multiprocessing.Queue[dict[str, object]],
) -> None:
    """Spawned actor B: constructs DataStore BEFORE barrier, runs public query/write."""
    root = Path(root_str)
    hook_calls: list[tuple[str, str]] = []
    try:
        # Complete baseline DataStore initialization BEFORE barrier
        store = DataStore(root)
        actor_init_done.set()

        assert holder_ready.wait(timeout=_WAIT_TIMEOUT), "actor timed out waiting for holder"

        def _on_contention(canon_root: Path, lock_name: Literal["workflow", "publish"]) -> None:
            hook_calls.append((str(canon_root), lock_name))
            if lock_name == "workflow":
                contended.set()

        try:
            with lock_test_options(timeout_seconds=timeout_seconds, on_contention=_on_contention):
                if operation == "write_canonical":
                    store.write_canonical("daily", _daily_df(88.5), source="tushare")
                    df = store.query("SELECT close FROM daily")
                    observed = float(df["close"].iloc[0])
                else:
                    df = store.query("SELECT close FROM daily")
                    observed = float(df["close"].iloc[0])
            result_queue.put(
                {
                    "ok": True,
                    "observed": observed,
                    "hook_calls": hook_calls,
                }
            )
        except QuantError as exc:
            result_queue.put(
                {
                    "ok": False,
                    "error_code": exc.code,
                    "error_message": exc.message,
                    "hook_calls": hook_calls,
                }
            )
    except BaseException:
        contended.set()
        result_queue.put(
            {"ok": False, "traceback": traceback.format_exc(), "hook_calls": hook_calls}
        )


def _cleanup_processes(
    procs: list[multiprocessing.process.BaseProcess],
    events: list[multiprocessing.synchronize.Event],
) -> None:
    for ev in events:
        ev.set()
    for p in procs:
        if p.is_alive():
            p.join(timeout=5.0)
        if p.is_alive():
            p.terminate()
            p.join(timeout=5.0)


class TestWindowsSpawnDualProcessConcurrency:
    @pytest.mark.parametrize("exercise_memory_duckdb", [False, True])
    def test_scenario1_read_guard_file_handle_and_memory_duckdb_vs_canonical_replace(
        self, tmp_path: Path, exercise_memory_duckdb: bool
    ) -> None:
        target = _seed_canonical_daily(tmp_path, close_price=10.5)
        # Prove viz reader works strictly without qw.duckdb before writer initializes DataStore
        pre_overview = query_stock_overview(tmp_path, "000001.SZ", today=date(2026, 3, 2))
        assert pre_overview.bars[0].raw_close == pytest.approx(10.5)
        assert not (tmp_path / "qw.duckdb").exists()

        ctx = multiprocessing.get_context("spawn")
        writer_init_done = ctx.Event()
        reader_ready = ctx.Event()
        contended = ctx.Event()
        allow_release = ctx.Event()
        writer_done = ctx.Event()
        reader_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()
        writer_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()

        writer = ctx.Process(
            target=_scenario1_writer_worker,
            args=(
                str(tmp_path),
                42.75,
                writer_init_done,
                reader_ready,
                contended,
                writer_done,
                writer_q,
            ),
        )
        reader = ctx.Process(
            target=_scenario1_reader_worker,
            args=(
                str(tmp_path),
                str(target),
                exercise_memory_duckdb,
                reader_ready,
                allow_release,
                writer_done,
                reader_q,
            ),
        )

        try:
            # Start writer first so its DataStore baseline init finishes BEFORE barrier
            writer.start()
            assert writer_init_done.wait(timeout=_WAIT_TIMEOUT), "writer baseline init timed out"

            reader.start()
            assert reader_ready.wait(timeout=_WAIT_TIMEOUT), "reader failed to enter read guard"

            # Wait strictly for REAL publish contention from writer B BEFORE allowing A to release!
            assert contended.wait(timeout=_WAIT_TIMEOUT), (
                "writer did not observe publish contention"
            )
            allow_release.set()

            writer.join(timeout=_WAIT_TIMEOUT)
            reader.join(timeout=_WAIT_TIMEOUT)
        finally:
            _cleanup_processes(
                [reader, writer],
                [writer_init_done, reader_ready, contended, allow_release, writer_done],
            )

        assert writer.exitcode == 0
        assert reader.exitcode == 0

        w_res = writer_q.get(timeout=5.0)
        r_res = reader_q.get(timeout=5.0)
        assert w_res["ok"] is True, w_res
        assert r_res["ok"] is True, r_res

        assert w_res["hook_calls"] == [(str(tmp_path.resolve()), "publish")]
        assert w_res["written_close"] == pytest.approx(42.75)
        if exercise_memory_duckdb:
            assert r_res["mem_close_before"] == pytest.approx(10.5)
        assert r_res["after_close"] == pytest.approx(42.75)

    @pytest.mark.parametrize("operation", ["query", "write_canonical"])
    def test_scenario2_real_duckdb_connection_serializes_query_and_canonical_write(
        self, tmp_path: Path, operation: Literal["query", "write_canonical"]
    ) -> None:
        _seed_canonical_daily(tmp_path, close_price=19.25)
        # Complete one-time DuckDB initialization before spawning both processes
        DataStore(tmp_path).init_duckdb()

        ctx = multiprocessing.get_context("spawn")
        actor_init_done = ctx.Event()
        holder_ready = ctx.Event()
        contended = ctx.Event()
        allow_release = ctx.Event()
        holder_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()
        actor_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()

        actor = ctx.Process(
            target=_scenario2_actor_worker,
            args=(
                str(tmp_path),
                operation,
                _WAIT_TIMEOUT,
                actor_init_done,
                holder_ready,
                contended,
                actor_q,
            ),
        )
        holder = ctx.Process(
            target=_scenario2_holder_worker,
            args=(str(tmp_path), holder_ready, allow_release, holder_q),
        )

        try:
            actor.start()
            assert actor_init_done.wait(timeout=_WAIT_TIMEOUT), "actor init timed out"

            holder.start()
            assert holder_ready.wait(timeout=_WAIT_TIMEOUT), "holder failed to open duckdb"

            # Release holder ONLY after actor fires real workflow contention
            assert contended.wait(timeout=_WAIT_TIMEOUT), (
                "actor did not observe workflow contention"
            )
            allow_release.set()

            holder.join(timeout=_WAIT_TIMEOUT)
            actor.join(timeout=_WAIT_TIMEOUT)
        finally:
            _cleanup_processes(
                [holder, actor],
                [actor_init_done, holder_ready, contended, allow_release],
            )

        assert holder.exitcode == 0
        assert actor.exitcode == 0

        h_res = holder_q.get(timeout=5.0)
        a_res = actor_q.get(timeout=5.0)
        assert h_res["ok"] is True, h_res
        assert a_res["ok"] is True, a_res
        assert a_res["hook_calls"] == [(str(tmp_path.resolve()), "workflow")]
        expected_close = 88.5 if operation == "write_canonical" else 19.25
        assert a_res["observed"] == pytest.approx(expected_close)

    def test_scenario2_short_budget_raises_cfg_invalid_not_duckdb_lock_error(
        self, tmp_path: Path
    ) -> None:
        _seed_canonical_daily(tmp_path, close_price=19.25)
        DataStore(tmp_path).init_duckdb()

        ctx = multiprocessing.get_context("spawn")
        actor_init_done = ctx.Event()
        holder_ready = ctx.Event()
        contended = ctx.Event()
        allow_release = ctx.Event()
        holder_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()
        actor_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()

        actor = ctx.Process(
            target=_scenario2_actor_worker,
            args=(
                str(tmp_path),
                "query_timeout",
                0.25,
                actor_init_done,
                holder_ready,
                contended,
                actor_q,
            ),
        )
        holder = ctx.Process(
            target=_scenario2_holder_worker,
            args=(str(tmp_path), holder_ready, allow_release, holder_q),
        )

        try:
            actor.start()
            assert actor_init_done.wait(timeout=_WAIT_TIMEOUT)

            holder.start()
            assert holder_ready.wait(timeout=_WAIT_TIMEOUT)

            # Hold lock UNTIL actor times out and exits!
            assert contended.wait(timeout=_WAIT_TIMEOUT)
            actor.join(timeout=_WAIT_TIMEOUT)
            allow_release.set()
            holder.join(timeout=_WAIT_TIMEOUT)
        finally:
            _cleanup_processes(
                [holder, actor],
                [actor_init_done, holder_ready, contended, allow_release],
            )

        assert actor.exitcode == 0
        assert holder.exitcode == 0
        h_res = holder_q.get(timeout=5.0)
        a_res = actor_q.get(timeout=5.0)
        assert h_res["ok"] is True, h_res
        assert a_res["ok"] is False
        assert a_res["error_code"] == CFG_INVALID
        assert a_res["hook_calls"] == [(str(tmp_path.resolve()), "workflow")]
