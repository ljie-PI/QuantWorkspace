#!/usr/bin/env python3
"""Run QuantWorkspace Phase 1 offline, real-source, or read-only viz validation."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
import tempfile
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import NoReturn

ROOT = Path(__file__).resolve().parents[1]
UV_RUN = ["uv", "run", "--locked", "--no-env-file"]
TOKEN = "TUSHARE_TOKEN"
STORAGE_ENV = {"QUANT_DATA_DIR": "data_store", "QUANT_RUNS_DIR": "runs"}
ONLINE_STATUS = {0: "OK or warnings", 1: "execution failure", 2: "quality block or spot mismatch"}


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: error: {message}\n")


def iso_date(value: str) -> date:
    try:
        parsed = date.fromisoformat(value)
        if parsed.isoformat() == value:
            return parsed
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected a date in YYYY-MM-DD format")


def port_number(value: str) -> int:
    port = int(value)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be between 1 and 65535")
    return port


def shanghai_now() -> datetime:
    return datetime.now(timezone(timedelta(hours=8)))


def require_post_close_today(trade_date: date) -> None:
    now = shanghai_now()
    if trade_date != now.date() or now.time() < time(15, 30) or trade_date.weekday() >= 5:
        raise ValueError(
            "AKShare Layer 2 uses today's snapshot: run after 15:30 Asia/Shanghai on "
            "an open session, with --date set to that day (or omitted)."
        )


def print_command(command: list[str]) -> None:
    print(f"+ {shlex.join(command)}", flush=True)


def run_command(command: list[str], env: dict[str, str]) -> int:
    print_command(command)
    return subprocess.run(command, cwd=ROOT, env=env, check=False).returncode


def offline(benchmark: bool) -> int:
    env = os.environ.copy()
    for key in (TOKEN, "UV_ENV_FILE", "QW_RUN_ONLINE_TESTS", *STORAGE_ENV):
        env.pop(key, None)

    dev = [*UV_RUN, "--offline", "--extra", "dev"]
    viz = [*dev, "--extra", "viz"]
    commands = [
        [*dev, "ruff", "check", "src", "tests"],
        [*dev, "mypy", "src"],
        [*dev, "pytest", "-m", "not online"],
        [*dev, "pytest", "tests/data/test_readiness.py", "-k", "test_e2e"],
        [*viz, "pytest", "tests/viz", "-rs"],
        [
            *viz,
            "pytest",
            "tests/viz/test_concurrency_spawn.py",
            "tests/viz/test_concurrency_stress.py",
        ],
    ]
    if benchmark:
        commands.append([*viz, "python", "tests/viz/bench_phase16.py"])

    failed = False
    for command in commands:
        rc = run_command(command, env)
        if rc:
            print(f"Offline check failed (exit {rc}): {shlex.join(command)}", file=sys.stderr)
            failed = True
    return int(failed)


def guard_output_path(path: Path, *, temp_parent: bool = False) -> None:
    protected = {ROOT / name for name in (*STORAGE_ENV.values(), "data", "qlib_data")}
    for key in STORAGE_ENV:
        if raw := os.environ.get(key, "").strip():
            resolved = Path(raw).expanduser()
            protected.update((Path.cwd() / resolved, ROOT / resolved))
    for location in protected:
        location = location.resolve()
        if path.is_relative_to(location) or (not temp_parent and location.is_relative_to(path)):
            raise ValueError(f"validation output overlaps a data/runs location: {location}")
    for parent in (path, *path.parents):
        if (parent / "qw.duckdb").exists():
            raise ValueError(f"validation output is inside an existing store: {parent}")


def plan_output_path(requested: Path | None, *, dry_run: bool) -> Path:
    if requested is not None:
        output = requested.expanduser().resolve()
        guard_output_path(output)
        if output.exists() or requested.expanduser().is_symlink():
            raise ValueError(f"--output-dir must be a new directory: {output}")
        if not output.parent.is_dir():
            raise ValueError(f"--output-dir parent does not exist: {output.parent}")
        if not dry_run:
            output.mkdir(mode=0o700)
        return output
    if dry_run:
        return Path("<temporary-validation-dir>")
    parent = Path(tempfile.gettempdir()).resolve()
    guard_output_path(parent, temp_parent=True)
    return Path(tempfile.mkdtemp(prefix="qw-phase1-", dir=parent))


def online_commands(
    args: argparse.Namespace,
    output: Path,
    config: Path,
    trade_date: date,
    financial_range: tuple[date, date],
) -> list[tuple[str, list[str]]]:
    day = trade_date.isoformat()
    last_history = (trade_date - timedelta(days=1)).isoformat()
    start = args.start.isoformat()
    history_start = args.warmup_start.isoformat() if args.warmup_start else start
    financial_start, financial_end = (bound.isoformat() for bound in financial_range)
    if args.warmup_start:
        financial_start = "2022-01-01"
    common = ["--sources-config", str(config), "--runs-dir", str(output / "runs")]
    store = [*common, "--data-dir", str(output / "data_store")]
    qw = [*UV_RUN, "--extra", "sources", "qw", "data"]
    return [
        ("probe", [*qw, "probe", "--output", str(output / "capabilities.yaml"), *common]),
        (
            "market sync",
            [
                *qw,
                "sync",
                "--start",
                history_start,
                "--end",
                last_history,
                "--index-ids",
                "XSHG:000300",
                *store,
            ],
        ),
        ("market update", [*qw, "update", "--date", day, "--index-ids", "XSHG:000300", *store]),
        (
            "financial sync",
            [
                *qw,
                "sync",
                "--start",
                financial_start,
                "--end",
                financial_end,
                "--datasets",
                "financial_pit",
                "--instruments",
                *args.instruments,
                *store,
            ],
        ),
        (
            "market check",
            [*qw, "check", "--date", day, "--scope", "market", "--layer", "all", *store],
        ),
        (
            "financial check",
            [*qw, "check", "--date", day, "--scope", "financial_pit", "--layer", "1", *store],
        ),
        (
            "Qlib export",
            [
                *qw,
                "export-qlib",
                "--start",
                start,
                "--end",
                day,
                "--output",
                str(output / "qlib_data"),
                *store,
            ],
        ),
    ]


def viz_command(data_dir: Path, port: int, *, headless: bool = False) -> list[str]:
    command = [
        *UV_RUN,
        "--extra",
        "viz",
        "qw",
        "viz",
        "data",
        "--data-dir",
        str(data_dir),
        "--port",
        str(port),
    ]
    return [*command, "--headless"] if headless else command


def print_artifacts(output: Path, *, dry_run: bool, result: int) -> None:
    state = "Planned (not created)" if dry_run else "Retained (paths may be absent on failure)"
    print(f"\n{state}: {output}")
    print(f"  QUANT_DATA_DIR: {output / 'data_store'}")
    print(f"  QUANT_RUNS_DIR: {output / 'runs'}")
    print(f"  Capabilities:   {output / 'capabilities.yaml'}")
    print(f"  Quality log:    {output / 'data_store/canonical/quality_log.parquet'}")
    print(f"  Quality CSVs:   {output / 'data_store/quality_reports'}")
    print(f"  Qlib manifest:  {output / 'qlib_data/export_manifest.json'}")
    if not dry_run:
        print(f"Phase 1 online result: {result} ({ONLINE_STATUS[result]})")

    print("\nRead-only viz (when data is available): http://127.0.0.1:2718")
    print(shlex.join(viz_command(output / "data_store", 2718)))
    print("\nIndependent Qlib session (after export; see docs/phase1-validation.md for queries):")
    print(
        shlex.join(
            [
                "uv",
                "run",
                "--no-project",
                "--no-env-file",
                "--python",
                "3.12",
                "--with",
                "pyqlib",
                "python",
                "-i",
                "-c",
                "import sys, qlib; from qlib.data import D; "
                "qlib.init(provider_uri=sys.argv[1], region='cn')",
                str(output / "qlib_data"),
            ]
        )
    )


def online(args: argparse.Namespace) -> int:
    trade_date = args.date or shanghai_now().date()
    if args.start >= trade_date:
        raise ValueError("--start must precede --date (historical sync ends the day before --date)")
    if args.warmup_start is not None and not args.audit_t600018:
        raise ValueError("--warmup-start requires --audit-t600018")
    if any(not value.strip() or value.startswith("-") for value in args.instruments):
        raise ValueError("--instruments requires instrument IDs, such as XSHG:600000")
    financial_default = date(2023, 1, 1) if args.audit_t600018 else date(trade_date.year - 3, 1, 1)
    financial_start = args.financial_start or financial_default
    financial_end = args.financial_end or trade_date
    if not financial_start <= financial_end <= trade_date:
        raise ValueError("require --financial-start <= --financial-end <= --date")
    if args.audit_t600018 and (
        args.instruments != ["XSHG:600000"]
        or financial_start != date(2023, 1, 1)
        or financial_end != trade_date
    ):
        raise ValueError("--audit-t600018 requires XSHG:600000 financial scope 2023-01-01..--date")
    config = args.sources_config.expanduser().resolve()
    if not config.is_file():
        raise ValueError(f"--sources-config not found: {config}")

    env = {} if args.dry_run else os.environ.copy()
    if not args.dry_run:
        from qw._tushare_token import resolve_tushare_token

        env[TOKEN] = resolve_tushare_token(env, env_file=ROOT / ".env")
        require_post_close_today(trade_date)

    output = plan_output_path(args.output_dir, dry_run=args.dry_run)
    result = 1
    try:
        env.update({key: str(output / name) for key, name in STORAGE_ENV.items()})
        env["QUANT_PHASE1_RUN_DIR"] = str(output / "data_store")
        if args.audit_t600018:
            from qw._phase1_identity import SCOPE_FILE, scope_intent

            marker = output / "data_store" / SCOPE_FILE
            scope = scope_intent(args.start, trade_date, warmup_start=args.warmup_start)
            print(f"Scoped stock identity audit: {scope} (not verified coverage)", flush=True)
            if not args.dry_run:
                marker.parent.mkdir(mode=0o700)
                with marker.open("x", encoding="utf-8") as handle:
                    json.dump(scope, handle, indent=2)
        if args.dry_run:
            print("Dry-run only: no uv or qw commands will run; no output directory is created.")
            for key in STORAGE_ENV:
                print(f"{key}={shlex.quote(env[key])}")
        steps = online_commands(args, output, config, trade_date, (financial_start, financial_end))
        for label, command in steps:
            if args.dry_run:
                print_command(command)
                continue
            result = 1
            if label in ("market update", "market check"):
                require_post_close_today(trade_date)
            rc = run_command(command, env)
            result = rc if rc in ONLINE_STATUS else 1
            print(f"{label}: {result} ({ONLINE_STATUS[result]}, command exit {rc})")
            if result:
                break
        return 0 if args.dry_run else result
    finally:
        print_artifacts(output, dry_run=args.dry_run, result=result)


def viz(args: argparse.Namespace) -> int:
    raw = args.data_dir or os.environ.get("QUANT_DATA_DIR", "").strip()
    if not raw:
        raise ValueError("point --data-dir or QUANT_DATA_DIR to the validation data_store")
    data_dir = Path(raw).expanduser().resolve()
    print(f"Read-only viz: http://127.0.0.1:{args.port}", flush=True)
    return run_command(viz_command(data_dir, args.port, headless=args.headless), os.environ.copy())


def main(argv: list[str] | None = None) -> int:
    parser = Parser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    offline_parser = modes.add_parser("offline", help="run offline Phase 1 gates (no token)")
    offline_parser.add_argument(
        "--benchmark", action="store_true", help="also run the opt-in p95 benchmark"
    )
    real = modes.add_parser("online", help="validate Tushare + AKShare in a fresh directory")
    real.description = f"{TOKEN} comes from the process environment or the repository root .env."
    real.add_argument("--start", required=True, type=iso_date, help="first historical market date")
    real.add_argument(
        "--date", type=iso_date, help="post-close open session (default: today in Shanghai)"
    )
    real.add_argument(
        "--financial-start", type=iso_date, help="period start (default: Jan 1, year minus 3)"
    )
    real.add_argument("--financial-end", type=iso_date, help="report period end (default: --date)")
    real.add_argument(
        "--instruments",
        nargs="+",
        default=["XSHG:600000"],
        help="by_symbol IDs (default: XSHG:600000)",
    )
    real.add_argument(
        "--sources-config",
        type=Path,
        default=ROOT / "config/sources.yaml",
        help="sources YAML (default: repository config/sources.yaml)",
    )
    real.add_argument(
        "--output-dir", type=Path, help="new directory for all artifacts (default: temporary)"
    )
    real.add_argument(
        "--dry-run", action="store_true", help="print the plan without token, writes, or network"
    )
    real.add_argument(
        "--audit-t600018",
        action="store_true",
        help="audit only the approved Tushare D identity in a fresh scoped store",
    )
    real.add_argument(
        "--warmup-start",
        type=iso_date,
        help="enable the modern identity scope with actual market warm-up from this date",
    )
    ui = modes.add_parser("viz", help="launch read-only charts on the loopback interface")
    ui.add_argument("--data-dir", help="validation data_store path (default: QUANT_DATA_DIR)")
    ui.add_argument("--port", type=port_number, default=2718, help="loopback port (default: 2718)")
    ui.add_argument("--headless", action="store_true", help="do not open the browser")
    args = parser.parse_args(argv)
    try:
        if args.mode == "offline":
            return offline(args.benchmark)
        if args.mode == "online":
            return online(args)
        return viz(args)
    except (OSError, ValueError) as exc:
        print(f"Phase 1 validation failed (exit 1): {exc}", file=sys.stderr)
    except KeyboardInterrupt:
        print("Phase 1 validation interrupted (exit 1).", file=sys.stderr)
    return 1


if __name__ == "__main__":
    # Keep the no-project entry point usable with the shared standard-library resolver.
    sys.path.insert(0, str(ROOT / "src"))
    raise SystemExit(main())
