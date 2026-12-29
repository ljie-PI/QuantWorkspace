"""20x Windows ``spawn`` dual-process publish contention stress test (Issue #88 / T1.6.9).

Implements the exact Major 5 frozen contract (``p1.6:349, 358``):
- Two spawned processes (``multiprocessing.get_context("spawn")``) in the same
  Windows login session: production ``DataStore`` writer B and pure read-only
  viz reader A (NEVER constructs ``DataStore``, NEVER opens ``qw.duckdb``,
  ZERO application file writes, ZERO ``run_meta.json``).
- Reuses #85's real ``lock_test_options(on_contention=...)`` publish hook on
  every single round (>= 20 rounds) with multi-row per-round fingerprints.
- Per round:
  1. Reader A acquires real ``canonical_read_guard``, opens a real OS handle on
     the target canonical Parquet partition, and scans the full multi-row pre-write
     snapshot via ``:memory:`` DuckDB.
  2. While STILL holding ``canonical_read_guard`` and the open Parquet handle,
     A signals writer B to commit round ``r``'s distinct multi-row fingerprint via
     production ``DataStore.write_canonical(...)``.
  3. A waits until B emits the real ``publish`` contention event for this store
     and round BEFORE A closes handles and releases the guard.
  4. B completes the atomic replacement and verifies actual distinct-value commit
     (never a no-op).
  5. A scans the post-write snapshot via the public read-only viz query API
     (``query_industry_drilldown``) and confirms exact full post-write reference
     (zero tearing, zero Windows sharing violation).
  6. Both confirm round completion before starting the next round.
- Zero ``time.sleep`` ordering; bounded waits/joins; ``try...finally`` cleanup.
"""

from __future__ import annotations

import multiprocessing
import os
import sys
import traceback
from datetime import date
from pathlib import Path
from typing import Literal

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qw.data._canonical_io import canonical_read_guard, lock_test_options
from qw.data.store import CANONICAL_SPECS
from qw.viz.queries import query_industry_drilldown

_STRESS_ROUNDS = 20
_WAIT_TIMEOUT = 25.0
_TRADE_DATE = date(2026, 3, 27)
_INSTRUMENTS: tuple[str, ...] = tuple(f"XSHG:{600000 + k:06d}" for k in range(8))

SnapshotRow = tuple[str, float, int]
Snapshot = tuple[SnapshotRow, ...]


def _round_rows(round_id: int) -> list[dict[str, object]]:
    """Build deterministic 8-row daily fingerprint unique to ``round_id``."""
    rows: list[dict[str, object]] = []
    for k, inst in enumerate(_INSTRUMENTS):
        close_px = round(100.0 + round_id * 10.0 + k * 0.25, 6)
        pre_close_px = round(100.0 + round_id * 10.0, 6)
        vol = 100_000 + round_id * 1_000 + k * 10
        rows.append(
            {
                "trade_date": _TRADE_DATE,
                "instrument_id": inst,
                "open": round(close_px - 0.5, 6),
                "high": round(close_px + 0.5, 6),
                "low": round(close_px - 0.75, 6),
                "close": close_px,
                "pre_close": pre_close_px,
                "volume_shares": vol,
                "turnover_cny": round(close_px * vol, 2),
                "source": "tushare",
            }
        )
    return rows


def _expected_snapshot(round_id: int) -> Snapshot:
    return tuple(
        (str(r["instrument_id"]), round(float(r["close"]), 6), int(r["volume_shares"]))  # type: ignore[arg-type]
        for r in _round_rows(round_id)
    )


def _seed_store_without_duckdb(root: Path) -> Path:
    """Seed canonical tables for round 0 without creating ``qw.duckdb``."""
    canonical = root / "canonical"
    canonical.mkdir(parents=True, exist_ok=True)

    # trade_cal (dual-exchange)
    cal_spec = CANONICAL_SPECS["trade_cal"]
    pq.write_table(
        pa.table(
            {
                "exchange": ["XSHG", "XSHE"],
                "trade_date": [_TRADE_DATE, _TRADE_DATE],
                "is_open": [True, True],
            },
            schema=cal_spec.schema,
        ),
        canonical / "trade_cal.parquet",
    )

    # stock_basic
    sb_spec = CANONICAL_SPECS["stock_basic"]
    pq.write_table(
        pa.table(
            {
                "instrument_id": list(_INSTRUMENTS),
                "symbol": [inst.split(":")[1] for inst in _INSTRUMENTS],
                "exchange": ["XSHG"] * len(_INSTRUMENTS),
                "board": ["main"] * len(_INSTRUMENTS),
                "list_status": ["L"] * len(_INSTRUMENTS),
                "list_date": [date(2020, 1, 2)] * len(_INSTRUMENTS),
                "delist_date": [None] * len(_INSTRUMENTS),
            },
            schema=sb_spec.schema,
        ),
        canonical / "stock_basic.parquet",
    )

    # industry_map (all 8 instruments in I00 so one drilldown reads the full set)
    im_spec = CANONICAL_SPECS["industry_map"]
    pq.write_table(
        pa.table(
            {
                "instrument_id": list(_INSTRUMENTS),
                "industry_l1": ["I00"] * len(_INSTRUMENTS),
                "effective_from": [date(2020, 1, 2)] * len(_INSTRUMENTS),
                "effective_to": [None] * len(_INSTRUMENTS),
                "pit_quality": ["pit_exact"] * len(_INSTRUMENTS),
                "source": ["tushare"] * len(_INSTRUMENTS),
            },
            schema=im_spec.schema,
        ),
        canonical / "industry_map.parquet",
    )

    # daily round 0
    daily_path = canonical / "daily" / "year=2026" / "part.parquet"
    daily_path.parent.mkdir(parents=True, exist_ok=True)
    daily_spec = CANONICAL_SPECS["daily"]
    seed_rows = _round_rows(0)
    cols = {name: [r[name] for r in seed_rows] for name in daily_spec.schema.names}
    pq.write_table(pa.table(cols, schema=daily_spec.schema), daily_path)
    return daily_path


def _is_under_root(path_obj: object, resolved_root_str: str) -> tuple[bool, str]:
    if not isinstance(path_obj, (str, bytes, os.PathLike)):
        return False, ""
    try:
        raw = os.fsdecode(path_obj)
    except (TypeError, ValueError):
        return False, ""
    if not raw:
        return False, ""
    try:
        norm = os.path.normcase(os.path.abspath(raw))
    except OSError:
        return False, raw
    root_norm = os.path.normcase(resolved_root_str)
    under = norm == root_norm or norm.startswith(root_norm + os.sep)
    return under, raw


def _stress_reader_worker(
    root_str: str,
    target_parquet_str: str,
    num_rounds: int,
    writer_init_done: multiprocessing.synchronize.Event,
    r2w_q: multiprocessing.Queue[tuple[str, int]],
    w2r_q: multiprocessing.Queue[tuple[str, int]],
    result_queue: multiprocessing.Queue[dict[str, object]],
) -> None:
    """Spawned pure read-only viz reader A.

    Strict invariants enforced via ``sys.addaudithook``:
    - NEVER constructs ``DataStore``
    - NEVER opens ``qw.duckdb`` (or any ``.duckdb`` file under root)
    - ZERO application file writes under root
    - ZERO ``run_meta.json`` access
    """
    root = Path(root_str).resolve()
    target = Path(target_parquet_str).resolve()
    resolved_root_str = str(root)

    duckdb_opens: list[str] = []
    app_writes: list[str] = []
    run_meta_touches: list[str] = []
    datastore_inits: list[str] = []

    import qw.data.store as _store_mod

    _orig_ds_init = _store_mod.DataStore.__init__

    def _forbid_ds_init(self: object, *args: object, **kwargs: object) -> None:
        datastore_inits.append(f"DataStore({args!r}, {kwargs!r})")
        raise AssertionError("Viz reader MUST NEVER construct DataStore")

    _store_mod.DataStore.__init__ = _forbid_ds_init  # type: ignore[method-assign]

    write_flags = (
        os.O_WRONLY
        | os.O_RDWR
        | os.O_CREAT
        | os.O_TRUNC
        | os.O_APPEND
        | getattr(os, "O_EXCL", 0)
    )

    def _audit_hook(event: str, args: tuple[object, ...]) -> None:
        if event == "open" and len(args) >= 3:
            path_arg, mode_arg, flags_arg = args[0], args[1], args[2]
            under, raw = _is_under_root(path_arg, resolved_root_str)
            if not under:
                return
            lower_name = os.path.basename(raw).lower()
            if "qw.duckdb" in lower_name or lower_name.endswith(".duckdb"):
                duckdb_opens.append(f"open:{raw}:{mode_arg!r}:{flags_arg!r}")
            if lower_name == "run_meta.json":
                run_meta_touches.append(f"open:{raw}:{mode_arg!r}")
            if sys.platform != "win32" and lower_name == ".publish.lock":
                return
            mode_str = mode_arg if isinstance(mode_arg, str) else ""
            flags_int = flags_arg if isinstance(flags_arg, int) else 0
            if any(ch in mode_str for ch in ("w", "a", "x", "+")) or (flags_int & write_flags):
                app_writes.append(f"open:{raw}:{mode_arg!r}:{flags_arg!r}")
        elif event in ("os.mkdir", "os.rename", "os.replace", "os.remove", "os.unlink"):
            for arg in args[:2]:
                under, raw = _is_under_root(arg, resolved_root_str)
                if under:
                    app_writes.append(f"{event}:{raw}")

    sys.addaudithook(_audit_hook)

    valid_pre_snapshots = 0
    valid_post_snapshots = 0
    try:
        assert writer_init_done.wait(timeout=_WAIT_TIMEOUT), (
            "reader timed out waiting for writer DataStore init"
        )

        for r in range(1, num_rounds + 1):
            exp_pre = _expected_snapshot(r - 1)
            exp_post = _expected_snapshot(r)

            with canonical_read_guard(root):
                # Hold real OS file handle on target Parquet AND scan via :memory: DuckDB
                with open(target, "rb") as fh:
                    assert fh.read(4) == b"PAR1", "invalid Parquet magic bytes"
                    con = duckdb.connect(":memory:")
                    try:
                        con.execute("SET autoinstall_known_extensions = false")
                        con.execute("SET autoload_known_extensions = false")
                        rows = con.execute(
                            "SELECT instrument_id, close, volume_shares "
                            "FROM read_parquet(?) ORDER BY instrument_id",
                            [str(target)],
                        ).fetchall()
                    finally:
                        con.close()

                    pre_snap: Snapshot = tuple(
                        (str(row[0]), round(float(row[1]), 6), int(row[2])) for row in rows
                    )
                    assert pre_snap == exp_pre, (
                        f"round {r} pre-write snapshot mismatch: got {pre_snap!r}, "
                        f"expected {exp_pre!r}"
                    )
                    valid_pre_snapshots += 1

                    # Trigger writer B while STILL holding guard AND open Parquet handle fh
                    r2w_q.put(("holding", r))

                    # Wait strictly for REAL publish contention event BEFORE releasing handle/guard
                    msg = w2r_q.get(timeout=_WAIT_TIMEOUT)
                    assert msg == ("contended", r), (
                        f"round {r} expected ('contended', {r}), got {msg!r}"
                    )

            # Wait until writer B completes atomic replacement
            msg2 = w2r_q.get(timeout=_WAIT_TIMEOUT)
            assert msg2 == ("committed", r), (
                f"round {r} expected ('committed', {r}), got {msg2!r}"
            )

            # Read full multi-row post-write snapshot via public read-only viz query API
            drill = query_industry_drilldown(
                root,
                "I00",
                trade_date=_TRADE_DATE,
                y_mode="price",
                x_metric="pe_ttm",
                sort_by="instrument_id",
                descending=False,
                page=1,
                page_size=50,
                today=_TRADE_DATE,
            )
            assert drill.total_rows == len(_INSTRUMENTS), (
                f"round {r} expected {len(_INSTRUMENTS)} rows, got {drill.total_rows}"
            )
            post_snap: Snapshot = tuple(
                (
                    row.instrument_id,
                    round(float(row.raw_close), 6),  # type: ignore[arg-type]
                    int(row.volume_shares),  # type: ignore[arg-type]
                )
                for row in drill.rows
            )
            assert post_snap in (exp_pre, exp_post), (
                f"round {r} torn post-write snapshot: {post_snap!r}"
            )
            assert post_snap == exp_post, (
                f"round {r} post-write snapshot did not reflect committed round: "
                f"got {post_snap!r}, expected {exp_post!r}"
            )
            valid_post_snapshots += 1

            # Confirm round completion before starting next round
            r2w_q.put(("done", r))

        result_queue.put(
            {
                "ok": True,
                "valid_pre_snapshots": valid_pre_snapshots,
                "valid_post_snapshots": valid_post_snapshots,
                "total_valid_snapshots": valid_pre_snapshots + valid_post_snapshots,
                "duckdb_opens": duckdb_opens,
                "app_writes": app_writes,
                "run_meta_touches": run_meta_touches,
                "datastore_inits": datastore_inits,
            }
        )
    except BaseException:
        r2w_q.put(("abort", -1))
        result_queue.put(
            {
                "ok": False,
                "traceback": traceback.format_exc(),
                "valid_pre_snapshots": valid_pre_snapshots,
                "valid_post_snapshots": valid_post_snapshots,
                "duckdb_opens": duckdb_opens,
                "app_writes": app_writes,
                "run_meta_touches": run_meta_touches,
                "datastore_inits": datastore_inits,
            }
        )
    finally:
        _store_mod.DataStore.__init__ = _orig_ds_init  # type: ignore[method-assign]


def _stress_writer_worker(
    root_str: str,
    num_rounds: int,
    writer_init_done: multiprocessing.synchronize.Event,
    r2w_q: multiprocessing.Queue[tuple[str, int]],
    w2r_q: multiprocessing.Queue[tuple[str, int]],
    result_queue: multiprocessing.Queue[dict[str, object]],
) -> None:
    """Spawned production ``DataStore`` writer B."""
    from qw.data.store import DataStore

    root = Path(root_str).resolve()
    publish_events: list[tuple[int, str, str]] = []
    distinct_replacements = 0
    try:
        # Complete baseline DataStore setup (writes qw.duckdb normally) BEFORE round 1
        store = DataStore(root)
        store.init_duckdb()
        writer_init_done.set()

        target_path = store.canonical_path("daily", year=2026)

        for r in range(1, num_rounds + 1):
            msg = r2w_q.get(timeout=_WAIT_TIMEOUT)
            assert msg == ("holding", r), (
                f"writer round {r} expected ('holding', {r}), got {msg!r}"
            )

            round_contended = False

            def _on_contention(
                canon_root: Path,
                lock_name: Literal["workflow", "publish"],
                *,
                _r: int = r,
            ) -> None:
                nonlocal round_contended
                if lock_name == "publish" and canon_root.resolve() == root:
                    publish_events.append((_r, str(canon_root.resolve()), lock_name))
                    if not round_contended:
                        round_contended = True
                        w2r_q.put(("contended", _r))

            df = pd.DataFrame(_round_rows(r))
            with lock_test_options(timeout_seconds=_WAIT_TIMEOUT, on_contention=_on_contention):
                store.write_canonical("daily", df, source="tushare")

            assert round_contended, f"writer round {r} did not observe real publish contention"

            # Verify actual distinct-value atomic replacement (never a no-op)
            tbl = pq.read_table(target_path)
            written_rows = sorted(
                zip(
                    tbl.column("instrument_id").to_pylist(),
                    tbl.column("close").to_pylist(),
                    tbl.column("volume_shares").to_pylist(),
                    strict=True,
                ),
                key=lambda x: str(x[0]),
            )
            written_snap: Snapshot = tuple(
                (str(i), round(float(c), 6), int(v)) for i, c, v in written_rows
            )
            assert written_snap == _expected_snapshot(r), (
                f"writer round {r} verification mismatch: {written_snap!r}"
            )
            assert written_snap != _expected_snapshot(r - 1), (
                f"writer round {r} was a no-op!"
            )
            distinct_replacements += 1

            w2r_q.put(("committed", r))

            msg_done = r2w_q.get(timeout=_WAIT_TIMEOUT)
            assert msg_done == ("done", r), (
                f"writer round {r} expected ('done', {r}), got {msg_done!r}"
            )

        result_queue.put(
            {
                "ok": True,
                "publish_contention_count": len(publish_events),
                "publish_event_rounds": [e[0] for e in publish_events],
                "distinct_replacements": distinct_replacements,
            }
        )
    except BaseException:
        writer_init_done.set()
        w2r_q.put(("abort", -1))
        result_queue.put(
            {
                "ok": False,
                "traceback": traceback.format_exc(),
                "publish_contention_count": len(publish_events),
                "distinct_replacements": distinct_replacements,
            }
        )


def _cleanup(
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


class TestDualProcessPublishContentionStress20x:
    def test_20x_windows_spawn_publish_contention_zero_tearing_zero_reader_writes(
        self, tmp_path: Path
    ) -> None:
        target = _seed_store_without_duckdb(tmp_path)
        assert not (tmp_path / "qw.duckdb").exists()
        assert not (tmp_path / "run_meta.json").exists()

        ctx = multiprocessing.get_context("spawn")
        writer_init_done = ctx.Event()
        r2w_q: multiprocessing.Queue[tuple[str, int]] = ctx.Queue()
        w2r_q: multiprocessing.Queue[tuple[str, int]] = ctx.Queue()
        reader_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()
        writer_q: multiprocessing.Queue[dict[str, object]] = ctx.Queue()

        writer = ctx.Process(
            target=_stress_writer_worker,
            args=(str(tmp_path), _STRESS_ROUNDS, writer_init_done, r2w_q, w2r_q, writer_q),
        )
        reader = ctx.Process(
            target=_stress_reader_worker,
            args=(
                str(tmp_path),
                str(target),
                _STRESS_ROUNDS,
                writer_init_done,
                r2w_q,
                w2r_q,
                reader_q,
            ),
        )

        try:
            writer.start()
            reader.start()
            writer.join(timeout=_WAIT_TIMEOUT * 4)
            reader.join(timeout=_WAIT_TIMEOUT * 4)
        finally:
            _cleanup([reader, writer], [writer_init_done])

        assert writer.exitcode == 0, f"writer failed with exitcode={writer.exitcode}"
        assert reader.exitcode == 0, f"reader failed with exitcode={reader.exitcode}"

        w_res = writer_q.get(timeout=5.0)
        r_res = reader_q.get(timeout=5.0)
        assert w_res["ok"] is True, w_res
        assert r_res["ok"] is True, r_res

        # Major 5 mandatory quantitative assertions
        assert int(w_res["publish_contention_count"]) >= 20  # type: ignore[arg-type]
        assert w_res["publish_event_rounds"] == list(range(1, _STRESS_ROUNDS + 1))
        assert int(w_res["distinct_replacements"]) >= 20  # type: ignore[arg-type]
        assert int(r_res["valid_pre_snapshots"]) >= 20  # type: ignore[arg-type]
        assert int(r_res["valid_post_snapshots"]) >= 20  # type: ignore[arg-type]
        assert int(r_res["total_valid_snapshots"]) >= 40  # type: ignore[arg-type]

        # Viz reader strict read-only guarantees
        assert r_res["datastore_inits"] == [], r_res["datastore_inits"]
        assert r_res["duckdb_opens"] == [], r_res["duckdb_opens"]
        assert r_res["app_writes"] == [], r_res["app_writes"]
        assert r_res["run_meta_touches"] == [], r_res["run_meta_touches"]
        assert not (tmp_path / "run_meta.json").exists()
