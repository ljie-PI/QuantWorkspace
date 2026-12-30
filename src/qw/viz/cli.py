"""Lightweight CLI launcher for ``qw viz data`` (lazy optional ``[viz]`` dependencies)."""

from __future__ import annotations

import argparse
import importlib.util
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import FrameType
from typing import Any, Final, Protocol

import qw.viz
from qw.core.config import load_runtime_paths
from qw.core.errors import CFG_INVALID, QuantError

EXIT_OK: Final[int] = 0
EXIT_FAILED: Final[int] = 1
VIZ_OPTIONAL_PACKAGES: Final[tuple[str, ...]] = ("marimo", "plotly")
DEFAULT_GRACEFUL_SHUTDOWN_SECONDS: Final[float] = 10.0


class SubprocessLike(Protocol):
    """Minimal foreground child-process protocol for launcher and unit stubs."""

    @property
    def returncode(self) -> int | None: ...

    def poll(self) -> int | None: ...

    def wait(self, timeout: float | None = None) -> int: ...

    def terminate(self) -> None: ...

    def kill(self) -> None: ...


PopenFactory = Callable[[Sequence[str]], SubprocessLike]
FindSpecFn = Callable[[str], object]


def _parse_port(raw: str) -> int:
    text = raw.strip()
    try:
        port = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"port must be an integer between 1 and 65535, got {raw!r}"
        ) from exc
    if port < 1 or port > 65535:
        raise argparse.ArgumentTypeError(
            f"port must be between 1 and 65535, got {port}"
        )
    return port


def resolve_viz_data_dir(
    data_dir: str | Path | None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Resolve data directory with precedence: CLI ``--data-dir`` -> ``QUANT_DATA_DIR`` -> default.

    Never creates any directories on disk.
    """
    if data_dir is not None:
        raw = str(data_dir).strip()
        if not raw:
            raise QuantError(
                code=CFG_INVALID,
                message="--data-dir must not be empty",
                details={"data_dir": repr(data_dir)},
            )
        return Path(raw).expanduser().resolve()
    runtime_paths = load_runtime_paths(env=env)
    return runtime_paths.data_dir.expanduser().resolve()


def find_missing_viz_dependencies(
    *,
    find_spec_fn: FindSpecFn | None = None,
) -> tuple[str, ...]:
    """Return optional ``[viz]`` package names that are unavailable in this interpreter."""
    missing: list[str] = []
    for pkg in VIZ_OPTIONAL_PACKAGES:
        if find_spec_fn is not None:
            try:
                spec = find_spec_fn(pkg)
            except (ModuleNotFoundError, ValueError):
                spec = None
            if spec is None:
                missing.append(pkg)
            continue

        if pkg in sys.modules:
            if sys.modules[pkg] is None:
                missing.append(pkg)
            continue
        try:
            spec = importlib.util.find_spec(pkg)
        except (ModuleNotFoundError, ValueError):
            spec = None
        if spec is None:
            missing.append(pkg)
    return tuple(missing)


def ensure_viz_dependencies(*, find_spec_fn: FindSpecFn | None = None) -> None:
    """Raise ``QuantError(CFG_INVALID)`` with install guidance when ``[viz]`` is missing."""
    missing = find_missing_viz_dependencies(find_spec_fn=find_spec_fn)
    if missing:
        pkg_list = ", ".join(missing)
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"missing optional visualization dependencies ({pkg_list}). "
                "Install the viz extra and re-run with "
                "`uv run --extra viz qw viz data` or `pip install \"qw[viz]\"`."
            ),
            details={"missing_packages": list(missing)},
        )


def resolve_data_app_path() -> Path:
    """Resolve ``data_app.py`` strictly from the installed ``qw.viz`` package."""
    pkg_file = getattr(qw.viz, "__file__", None)
    if not pkg_file:
        raise QuantError(
            code=CFG_INVALID,
            message="cannot resolve installed qw.viz package location for data_app.py",
        )
    app_path = Path(pkg_file).resolve().parent / "data_app.py"
    if not app_path.is_file():
        raise QuantError(
            code=CFG_INVALID,
            message=f"installed visualization app not found: {app_path}",
            details={"app_path": str(app_path)},
        )
    return app_path


def build_marimo_run_command(
    *,
    app_path: Path,
    data_dir: Path,
    port: int | None = None,
    headless: bool = False,
    python_executable: str | None = None,
) -> list[str]:
    """Build foreground ``python -m marimo run`` argv without invoking a shell."""
    if port is not None:
        if isinstance(port, bool) or not isinstance(port, int) or port < 1 or port > 65535:
            raise QuantError(
                code=CFG_INVALID,
                message=f"port must be an integer between 1 and 65535, got {port!r}",
                details={"port": repr(port)},
            )
    exe = python_executable if python_executable is not None else sys.executable
    cmd = [
        exe,
        "-m",
        "marimo",
        "run",
        str(app_path),
        "--host",
        "127.0.0.1",
    ]
    if port is not None:
        cmd.extend(["--port", str(port)])
    if headless:
        cmd.append("--headless")
    cmd.extend(["--", "--data-dir", str(data_dir)])
    return cmd


def _default_popen(cmd: Sequence[str]) -> SubprocessLike:
    return subprocess.Popen(list(cmd))


def launch_viz_data(
    *,
    data_dir: str | Path | None = None,
    port: int | None = None,
    headless: bool = False,
    env: Mapping[str, str] | None = None,
    find_spec_fn: FindSpecFn | None = None,
    popen_factory: PopenFactory | None = None,
    python_executable: str | None = None,
    graceful_shutdown_timeout: float = DEFAULT_GRACEFUL_SHUTDOWN_SECONDS,
) -> int:
    """Validate ``[viz]`` dependencies and run the installed Marimo app in the foreground."""
    ensure_viz_dependencies(find_spec_fn=find_spec_fn)
    resolved_data_dir = resolve_viz_data_dir(data_dir, env=env)
    app_path = resolve_data_app_path()
    cmd = build_marimo_run_command(
        app_path=app_path,
        data_dir=resolved_data_dir,
        port=port,
        headless=headless,
        python_executable=python_executable,
    )

    cancelled = False
    terminate_on_cancel = False
    saved_handlers: dict[int, Any] = {}
    is_main_thread = threading.current_thread() is threading.main_thread()

    def _on_cancel_signal(signum: int, _frame: FrameType | None) -> None:
        nonlocal cancelled, terminate_on_cancel
        cancelled = True
        sigterm = getattr(signal, "SIGTERM", None)
        if sigterm is not None and signum == sigterm:
            terminate_on_cancel = True

    if is_main_thread:
        signals_to_install: list[int] = []
        sigbreak = getattr(signal, "SIGBREAK", None)
        if isinstance(sigbreak, int):
            signals_to_install.append(sigbreak)
        sigterm = getattr(signal, "SIGTERM", None)
        if isinstance(sigterm, int):
            signals_to_install.append(sigterm)
        for sig in signals_to_install:
            saved_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, _on_cancel_signal)

    spawn = _default_popen if popen_factory is None else popen_factory
    try:
        try:
            proc = spawn(cmd)
        except OSError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"failed to start marimo subprocess: {exc}",
                details={"command": cmd},
            ) from exc

        while True:
            rc = proc.poll()
            if rc is not None:
                return int(rc)
            if cancelled:
                break
            try:
                return int(proc.wait(timeout=0.1))
            except subprocess.TimeoutExpired:
                continue
            except KeyboardInterrupt:
                cancelled = True
                break

        # Process-group cancel (CTRL_BREAK_EVENT / SIGBREAK / KeyboardInterrupt / SIGTERM):
        # keep wrapper alive until the Marimo child process exits cleanly.
        terminate_sent = False
        if terminate_on_cancel and proc.poll() is None:
            terminate_sent = True
            try:
                proc.terminate()
            except OSError:
                pass

        deadline = time.monotonic() + max(0.1, float(graceful_shutdown_timeout))
        while True:
            rc = proc.poll()
            if rc is not None:
                return int(rc)
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                if not terminate_sent:
                    terminate_sent = True
                    try:
                        proc.terminate()
                    except OSError:
                        pass
                    deadline = time.monotonic() + 3.0
                    continue
                try:
                    proc.kill()
                except OSError:
                    pass
                return int(proc.wait(timeout=3.0))
            try:
                return int(proc.wait(timeout=min(0.1, remaining)))
            except subprocess.TimeoutExpired:
                continue
            except KeyboardInterrupt:
                if not terminate_sent:
                    terminate_sent = True
                    try:
                        proc.terminate()
                    except OSError:
                        pass
                continue
    finally:
        if is_main_thread:
            for sig, prev_handler in saved_handlers.items():
                signal.signal(sig, prev_handler)


def _handle_viz_data(args: argparse.Namespace) -> int:
    try:
        return launch_viz_data(
            data_dir=args.data_dir,
            port=args.port,
            headless=bool(args.headless),
        )
    except QuantError as exc:
        print(f"[{exc.code}] {exc.message}", file=sys.stderr)
        return EXIT_FAILED


def register_viz_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Register ``qw viz`` command group without importing optional ``[viz]`` packages."""
    viz_parser = subparsers.add_parser(
        "viz",
        help="Local read-only visualization apps (requires optional [viz] extra).",
        description="Launch local read-only Marimo visualization apps.",
    )
    viz_sub = viz_parser.add_subparsers(dest="viz_command", metavar="<command>")
    viz_parser.set_defaults(handler=lambda _args, p=viz_parser: (p.print_help(), EXIT_OK)[1])

    data_parser = viz_sub.add_parser(
        "data",
        help="Launch the local read-only canonical data browser (Marimo).",
        description=(
            "Launch the local read-only Marimo app for browsing canonical Parquet data "
            "(Stock Overview, Financial PIT, Industry Cross-Section, and Health Inspection views)."
        ),
    )
    data_parser.add_argument(
        "--data-dir",
        default=None,
        help="Canonical data store root (default: QUANT_DATA_DIR or ./data_store).",
    )
    data_parser.add_argument(
        "--port",
        type=_parse_port,
        default=None,
        help="Loopback TCP port (1-65535). When omitted, Marimo chooses its default port.",
    )
    data_parser.add_argument(
        "--headless",
        action="store_true",
        help="Run without automatically opening a browser window.",
    )
    data_parser.set_defaults(handler=_handle_viz_data)


__all__ = [
    "DEFAULT_GRACEFUL_SHUTDOWN_SECONDS",
    "EXIT_FAILED",
    "EXIT_OK",
    "FindSpecFn",
    "PopenFactory",
    "SubprocessLike",
    "VIZ_OPTIONAL_PACKAGES",
    "build_marimo_run_command",
    "ensure_viz_dependencies",
    "find_missing_viz_dependencies",
    "launch_viz_data",
    "register_viz_subcommands",
    "resolve_data_app_path",
    "resolve_viz_data_dir",
]
