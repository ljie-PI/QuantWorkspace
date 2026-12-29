"""Command-line entry point for ``qw`` (and ``python -m qw``)."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from datetime import datetime

from qw import __version__
from qw.data.cli import SourceFactory, register_data_subcommands
from qw.viz.cli import register_viz_subcommands


def build_parser(
    *,
    source_factory: SourceFactory | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> argparse.ArgumentParser:
    """Build the top-level ``qw`` CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="qw",
        description="QuantWorkspace CLI for A-share PIT data, research, backtest, and live ops.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="group", metavar="<group>")
    register_data_subcommands(
        subparsers,
        source_factory=source_factory,
        now_fn=now_fn,
    )
    register_viz_subcommands(subparsers)
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    source_factory: SourceFactory | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> int:
    """Run the ``qw`` CLI and return a process exit code."""
    parser = build_parser(source_factory=source_factory, now_fn=now_fn)
    args = parser.parse_args(list(argv) if argv is not None else None)
    handler: Callable[[argparse.Namespace], int] | None = getattr(args, "handler", None)
    if handler is None:
        parser.print_help()
        return 0
    return handler(args)


if __name__ == "__main__":
    raise SystemExit(main())
