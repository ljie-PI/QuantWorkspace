#!/usr/bin/env python3
"""Orchestrate the existing Phase 1 checks without using the production data store."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from contextlib import chdir
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[1]
UV_RUN = ("uv", "run", "--no-env-file")
SHANGHAI = ZoneInfo("Asia/Shanghai")
POST_CLOSE = time(15, 30)
BENCHMARK = "XSHG:000300"
OFFLINE_STEPS: tuple[tuple[str, ...], ...] = (
    ("ruff", "check", "src", "tests"),
    ("mypy", "src"),
    ("pytest", "-m", "not online"),
    ("pytest", "tests/data/test_readiness.py", "-k", "test_e2e"),
    ("pytest", "tests/viz", "-rs"),
    ("pytest", "tests/viz/test_concurrency_spawn.py"),
    ("pytest", "tests/viz/test_concurrency_stress.py"),
)
QLIB_READBACK = """\
import sys
from pathlib import Path
import qlib
from qlib.data import D

root = Path(sys.argv[1])
qlib.init(provider_uri=str(root), region="cn", expression_cache=None, dataset_cache=None)
calendar = D.calendar()
assert len(calendar), "empty Qlib calendar"
fields = ["$close / $factor", "$change", "$up_limit", "P($$roe_wa_q)"]
for pit in sorted(root.glob("financial/*/roe_wa_q.data")):
    symbol = pit.parent.name
    if not (root / "features" / symbol / "close.day.bin").exists():
        continue
    try:
        stock = D.features([symbol.upper()], fields)
    except OSError as exc:
        print(f"Skipping unreadable Qlib data for {symbol}: {exc}", file=sys.stderr)
        continue
    if stock[fields[0]].notna().any() and stock[fields[-1]].notna().any():
        break
else:
    raise AssertionError("no stock has both readable daily bars and visible ROE in the calendar")
index = D.features(["SH000300"], ["$close", "$change"])
assert index["$close"].notna().any(), "no readable benchmark bars"
print(calendar[0], calendar[-1], stock.tail(), index.tail(), sep="\\n")
"""


@dataclass(frozen=True)
class Outputs:
    root: Path
    data: Path
    runs: Path
    qlib: Path
    capabilities: Path


def _child_env() -> dict[str, str]:
    env = os.environ.copy()
    for key in ("TUSHARE_TOKEN", "UV_ENV_FILE", "QW_RUN_ONLINE_TESTS"):
        env.pop(key, None)
    return env


def _run(
    command: Sequence[str], env: dict[str, str], *, capture: bool = False
) -> subprocess.CompletedProcess[str]:
    print(f"+ {shlex.join(command)}", flush=True)
    result = subprocess.run(
        command,
        cwd=REPO_ROOT,
        env=env,
        check=False,
        text=True,
        stdout=subprocess.PIPE if capture else None,
    )
    if result.stdout:
        print(result.stdout, end="", flush=True)
    return result


def _offline(args: argparse.Namespace) -> int:
    env = _child_env()
    steps = OFFLINE_STEPS
    if args.benchmark:
        steps += (("python", "tests/viz/bench_phase16.py"),)
    for step in steps:
        command = (*UV_RUN, "--offline", "--locked", "--extra", "dev", "--extra", "viz", *step)
        if result := _run(command, env).returncode:
            print(f"FAILED: {step[0]} exited {result}.", file=sys.stderr)
            return 1
    return 0


def _token() -> str:
    # Pin the credential helper and its relative .env lookup to this checkout.
    sys.path.insert(0, str(REPO_ROOT / "src"))
    try:
        from qw._tushare_token import resolve_tushare_token

        with chdir(REPO_ROOT):
            return resolve_tushare_token()
    finally:
        sys.path.pop(0)


def _outputs(requested: Path | None) -> Outputs:
    root = (
        requested.expanduser().resolve()
        if requested is not None
        else Path(tempfile.gettempdir()).resolve() / f"qw-phase1-{uuid4().hex}"
    )
    protected = [REPO_ROOT / name for name in ("data_store", "runs", "qlib_data", "config")]
    for name in ("QUANT_DATA_DIR", "QUANT_RUNS_DIR"):
        if raw := os.environ.get(name, "").strip():
            protected.append(REPO_ROOT / Path(raw).expanduser())
    for path in protected:
        path = path.resolve()
        if root.is_relative_to(path) or path.is_relative_to(root):
            raise ValueError(f"--output-dir overlaps a protected location: {path}")
    if root.exists() and (not root.is_dir() or any(root.iterdir())):
        raise ValueError(f"--output-dir must be nonexistent or an empty directory: {root}")
    return Outputs(
        root, root / "data_store", root / "runs", root / "qlib_data", root / "capabilities.yaml"
    )


def _show_outputs(out: Outputs, *, dry_run: bool) -> None:
    print(f"{'Planned' if dry_run else 'Retained'} validation root: {out.root}")
    for path in (out.data, out.runs, out.qlib, out.capabilities):
        state = "planned" if dry_run else "present" if path.exists() else "not produced"
        print(f"  {path.name}: {path} ({state})")
    standalone = (*UV_RUN, "--no-project")
    viz = ("python", str(Path(__file__).resolve()), "viz", "--data-dir", str(out.data))
    print(f"Viz: {shlex.join((*standalone, *viz))}")
    qlib = ("--python", "3.12", "--with", "pyqlib", "python", "-c", QLIB_READBACK, str(out.qlib))
    readback = shlex.join((*standalone, "--isolated", *qlib))
    print(f"Qlib readback (independent Python 3.12, read-only): {readback}")


def _window(start: date, end: date) -> tuple[str, ...]:
    return ("--start", str(start), "--end", str(end))


def _online_steps(
    args: argparse.Namespace, out: Outputs, target: date
) -> list[tuple[str, tuple[str, ...]]]:
    start = args.start or target - timedelta(days=14)
    history_end = target - timedelta(days=1)
    financial_start = args.financial_start or target - timedelta(days=730)
    financial_end = args.financial_end or target
    if start > history_end:
        raise ValueError("--start must precede --date and the window must contain an open session")
    if not financial_start <= financial_end <= target:
        raise ValueError(
            "the financial window must satisfy --financial-start <= --financial-end <= --date"
        )

    index = ("--index-ids", BENCHMARK)
    day = ("--date", target.isoformat())
    # Explicit market datasets keep VIP financial auto-update out of this step.
    market = (
        "daily",
        "adj_factor",
        "daily_basic",
        "stk_limit",
        "suspend",
        "dividend",
        "index_daily",
    )
    financial = ("--datasets", "financial_pit", "--instruments", *args.instruments)
    config = ("--sources-config", "config/sources.yaml")
    return [
        ("Probe", ("probe", "--output", str(out.capabilities))),
        ("Historical market sync", ("sync", *_window(start, history_end), *index)),
        ("Post-close update", ("update", *day, *index, "--datasets", *market)),
        ("Financial PIT sync", ("sync", *_window(financial_start, financial_end), *financial)),
        ("Market QA", ("check", *day, "--scope", "market", "--layer", "all", *config)),
        ("Financial PIT QA", ("check", *day, "--scope", "financial_pit", "--layer", "1", *config)),
        (
            "Qlib export",
            ("export-qlib", "--output", str(out.qlib), *_window(start, target), *config),
        ),
    ]


def _layer2_verified(stdout: str) -> bool:
    # qw emits a market Layer 2 pass only when its snapshot has sufficient coverage
    # and no mismatches. verified itself is not serialized by the CLI.
    return any(
        line.strip().startswith("layer2 [market]: status=pass (") for line in stdout.splitlines()
    )


def _require_financial_export(out: Outputs) -> None:
    manifest_path = out.qlib / "export_manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read the Qlib export manifest: {manifest_path}") from exc
    if not isinstance(manifest, dict) or manifest.get("financial_exported") is not True:
        raise ValueError(
            f"validation incomplete: financial_exported is not true in {manifest_path}"
        )


def _online(args: argparse.Namespace) -> int:
    now = datetime.now(SHANGHAI)
    target = args.date or now.date()
    out = _outputs(args.output_dir)
    steps = _online_steps(args, out, target)
    paths = {"QUANT_DATA_DIR": str(out.data), "QUANT_RUNS_DIR": str(out.runs)}
    prefix = (*UV_RUN, "--locked", "--extra", "sources", "qw", "data")
    if args.dry_run:
        _show_outputs(out, dry_run=True)
        print(f"cd {shlex.quote(str(REPO_ROOT))}")
        for key, path in paths.items():
            print(f"export {key}={shlex.quote(path)}")
        for _, step in steps:
            print(shlex.join((*prefix, *step)))
        return 0

    env = {**_child_env(), **paths, "TUSHARE_TOKEN": _token()}
    if target > now.date() or (target == now.date() and now.time() < POST_CLOSE):
        raise ValueError("--date must be a completed open session (after 15:30 Asia/Shanghai)")
    out.root.mkdir(mode=0o700, parents=True, exist_ok=args.output_dir is not None)
    if any(out.root.iterdir()):
        raise ValueError(f"--output-dir is no longer empty: {out.root}")
    market_verified = None
    try:
        for label, step in steps:
            result = _run(
                (*prefix, *step), env, capture=label in ("Post-close update", "Market QA")
            )
            if result.returncode == 2:
                print(f"BLOCKED: {label} reported a quality blocker or reconciliation difference.")
                return 2
            if result.returncode:
                print(f"FAILED: {label} exited {result.returncode}.", file=sys.stderr)
                return 1
            if label == "Post-close update" and "is_trading_day=False" in result.stdout:
                raise ValueError("--date is not an open session according to qw data update")
            if label == "Market QA":
                market_verified = _layer2_verified(result.stdout)
        _require_financial_export(out)
        if market_verified:
            print("PASS: strict Qlib export includes financial PIT; Layer 2 reconciled.")
        else:
            print("Strict Qlib export includes financial PIT.")
        return 0
    finally:
        if market_verified is False:
            print("DEGRADED: Layer 2 post-close snapshot reconciliation was not verified.")
        _show_outputs(out, dry_run=False)


def _viz(args: argparse.Namespace) -> int:
    raw = args.data_dir if args.data_dir is not None else os.environ.get("QUANT_DATA_DIR", "")
    if args.data_dir is not None and not raw.strip():
        raise ValueError("--data-dir must not be empty")
    data = Path(raw.strip()).expanduser().resolve() if raw.strip() else REPO_ROOT / "data_store"
    prefix = (*UV_RUN, "--extra", "viz")
    where = ("--data-dir", str(data))
    port = ("--port", str(args.port))
    app = ("marimo", "run", "src/qw/viz/data_app.py", "--host", "127.0.0.1")
    print(f"Viz: http://127.0.0.1:{args.port}")
    direct = shlex.join((*prefix, *app, *port, "--", *where))
    print(f"Equivalent Marimo entry point (from repo root): {direct}")
    result = _run((*prefix, "qw", "viz", "data", *where, *port), _child_env())
    if result.returncode:
        print(f"FAILED: viz exited {result.returncode}.", file=sys.stderr)
    return int(result.returncode != 0)


def _port(raw: str) -> int:
    port = int(raw)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be between 1 and 65535")
    return port


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="mode", required=True)
    offline = commands.add_parser("offline", help="Run offline checks without dotenv or a token")
    offline.add_argument(
        "--benchmark", action="store_true", help="also run the Phase 1.6 benchmark"
    )
    offline.set_defaults(handler=_offline)
    online = commands.add_parser(
        "online", help="Validate real data in an isolated output directory"
    )
    online.add_argument(
        "--dry-run", action="store_true", help="print the plan without reading .env"
    )
    online.add_argument(
        "--start", type=date.fromisoformat, help="first history date (default: -14 days)"
    )
    online.add_argument(
        "--date", type=date.fromisoformat, help="closed open session (default: Shanghai today)"
    )
    online.add_argument(
        "--financial-start", type=date.fromisoformat, help="default: --date minus 730 days"
    )
    online.add_argument("--financial-end", type=date.fromisoformat, help="default: --date")
    online.add_argument(
        "--instruments",
        nargs="+",
        default=["XSHG:600000"],
        help="PIT instruments in per-symbol mode",
    )
    online.add_argument(
        "--output-dir", type=Path, help="nonexistent or empty directory (default: temporary)"
    )
    online.set_defaults(handler=_online)
    viz = commands.add_parser("viz", help="Open the loopback, read-only canonical data browser")
    viz.add_argument("--data-dir", help="canonical store (default: QUANT_DATA_DIR or ./data_store)")
    viz.add_argument("--port", type=_port, default=2718, help="loopback port (default: 2718)")
    viz.set_defaults(handler=_viz)

    args = parser.parse_args(argv)
    try:
        code: int = args.handler(args)
    except (OSError, ValueError) as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    return code


if __name__ == "__main__":
    raise SystemExit(main())
