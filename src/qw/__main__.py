"""Command-line entry point for ``qw`` (and ``python -m qw``)."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Sequence

from qw import __version__


def _print_help_handler(parser: argparse.ArgumentParser) -> Callable[[argparse.Namespace], int]:
    def _handle(_args: argparse.Namespace) -> int:
        parser.print_help()
        return 0

    return _handle


def _not_implemented_handler(group: str, subcommand: str) -> Callable[[argparse.Namespace], int]:
    def _handle(_args: argparse.Namespace) -> int:
        print(
            f"qw {group} {subcommand}: subcommand handler is not yet implemented.",
            file=sys.stderr,
        )
        return 2

    return _handle


def _register_data_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    data_parser = subparsers.add_parser(
        "data",
        help="Multi-source PIT data collection, quality checks, and Qlib export",
    )
    data_subparsers = data_parser.add_subparsers(dest="data_command", metavar="<command>")

    probe_parser = data_subparsers.add_parser(
        "probe",
        help="Probe data source permissions and local QMT export directory",
    )
    probe_parser.set_defaults(handler=_not_implemented_handler("data", "probe"))

    sync_parser = data_subparsers.add_parser(
        "sync",
        help="Backfill historical market data by trade date",
    )
    sync_parser.add_argument("--start", help="Start date (YYYY-MM-DD)")
    sync_parser.add_argument("--end", help="End date (YYYY-MM-DD)")
    sync_parser.set_defaults(handler=_not_implemented_handler("data", "sync"))

    update_parser = data_subparsers.add_parser(
        "update",
        help="Incrementally update market data for a trade date",
    )
    update_parser.add_argument("--date", help="Trade date (YYYY-MM-DD)")
    update_parser.set_defaults(handler=_not_implemented_handler("data", "update"))

    check_parser = data_subparsers.add_parser(
        "check",
        help="Run data quality checks for a trade date",
    )
    check_parser.add_argument("--date", help="Trade date (YYYY-MM-DD)")
    check_parser.set_defaults(handler=_not_implemented_handler("data", "check"))

    export_parser = data_subparsers.add_parser(
        "export-qlib",
        help="Export PIT-adjusted data to a Qlib provider directory",
    )
    export_parser.add_argument("--output", help="Output Qlib data directory")
    export_parser.add_argument("--start", help="Start date (YYYY-MM-DD)")
    export_parser.add_argument("--end", help="End date (YYYY-MM-DD)")
    export_parser.set_defaults(handler=_not_implemented_handler("data", "export-qlib"))

    data_parser.set_defaults(handler=_print_help_handler(data_parser))


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level ``qw`` CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="qw",
        description="QuantWorkspace CLI for A-share PIT data, research, backtest, and live ops.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="group", metavar="<group>")
    _register_data_subcommands(subparsers)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the ``qw`` CLI and return a process exit code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    handler: Callable[[argparse.Namespace], int] | None = getattr(args, "handler", None)
    if handler is None:
        parser.print_help()
        return 0
    return handler(args)


if __name__ == "__main__":
    raise SystemExit(main())
