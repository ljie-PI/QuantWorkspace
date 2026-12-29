"""CLI subcommands for ``qw data <probe|sync|update|check|export-qlib>`` (p1 §3.3, T1.6)."""

from __future__ import annotations

import argparse
import math
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, get_args

from pydantic import ValidationError

from qw.core.calendar import TradingCalendar
from qw.core.config import (
    RuntimePathsConfig,
    SourcesConfig,
    load_runtime_paths,
    load_sources_config,
)
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    DATA_SPOT_MISMATCH,
    QuantError,
)
from qw.core.models import Board, QualityReport
from qw.core.run_log import RunLogger
from qw.data.qlib_export import export_qlib
from qw.data.quality import DataQualityChecker
from qw.data.sources._common import redact_token
from qw.data.sources.akshare import AKShareSource
from qw.data.sources.base import DataSource
from qw.data.sources.probe import run_probe
from qw.data.sources.tushare import TushareSource
from qw.data.store import DataStore
from qw.data.sync import DataSyncer
from qw.data.universe import UniversePolicy

SourceFactory = Callable[[SourcesConfig, RuntimePathsConfig], Mapping[str, DataSource]]
ArtifactRegistrar = Callable[[str], None]

_BLOCKING_ERROR_CODES: Final[frozenset[str]] = frozenset(
    {
        DATA_QUALITY_BLOCKER,
        DATA_SPOT_MISMATCH,
    }
)
_VALID_BOARDS: Final[frozenset[str]] = frozenset(get_args(Board))

EXIT_OK: Final[int] = 0
EXIT_FAILED: Final[int] = 1
EXIT_BLOCKED: Final[int] = 2


def _redact_message(text: str) -> str:
    env_token = os.environ.get("TUSHARE_TOKEN", "").strip() or None
    return redact_token(text, token=env_token)


def _parse_iso_date(raw: str, *, flag: str) -> date:
    text = raw.strip()
    try:
        if len(text) == 8 and text.isdigit():
            return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
        return date.fromisoformat(text)
    except ValueError as exc:
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid date for {flag}: {raw!r} (expected YYYY-MM-DD)",
            details={"flag": flag, "value": raw},
        ) from exc


def _parse_str_list(values: Sequence[str] | None) -> list[str] | None:
    if values is None:
        return None
    parsed: list[str] = []
    for item in values:
        for part in item.split(","):
            stripped = part.strip()
            if stripped:
                parsed.append(stripped)
    return parsed


def _parse_exclude_boards(values: Sequence[str] | None, *, include_all: bool) -> tuple[Board, ...]:
    if include_all and values is not None:
        raise QuantError(
            code=CFG_INVALID,
            message="--exclude-boards and --include-all-boards cannot be used together",
            details={"exclude_boards": list(values)},
        )
    if include_all:
        return ()
    if values is None:
        return UniversePolicy().exclude_boards
    raw_items = _parse_str_list(values) or []
    boards: list[Board] = []
    for item in raw_items:
        lower = item.lower()
        if lower not in _VALID_BOARDS:
            raise QuantError(
                code=CFG_INVALID,
                message=f"invalid board in --exclude-boards: {item!r}",
                details={"board": item, "valid_boards": sorted(_VALID_BOARDS)},
            )
        board_val: Board = lower  # type: ignore[assignment]
        if board_val not in boards:
            boards.append(board_val)
    return tuple(boards)


def _build_universe_policy(args: argparse.Namespace) -> UniversePolicy:
    exclude_boards = _parse_exclude_boards(
        args.exclude_boards,
        include_all=bool(args.include_all_boards),
    )
    min_adv = float(args.min_adv_cny)
    if not math.isfinite(min_adv):
        raise QuantError(
            code=CFG_INVALID,
            message=f"--min-adv-cny must be a finite number, got {args.min_adv_cny!r}",
            details={"min_adv_cny": str(args.min_adv_cny)},
        )
    try:
        return UniversePolicy(
            min_listed_sessions=int(args.min_listed_sessions),
            adv_window=int(args.adv_window),
            min_adv_cny=min_adv,
            require_full_adv_window=not bool(args.no_full_adv_window),
            exclude_boards=exclude_boards,
        )
    except ValidationError as exc:
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid universe policy arguments: {exc}",
            details={"errors": exc.errors()},
        ) from exc


def build_default_sources(
    sources_config: SourcesConfig,
    runtime_paths: RuntimePathsConfig,
) -> dict[str, DataSource]:
    """Instantiate default production DataSource adapters (tushare, akshare).

    ``runtime_paths`` is accepted only to match the public ``SourceFactory`` signature;
    built-in network adapters no longer read local runtime directories.
    """
    del runtime_paths
    return {
        "tushare": TushareSource(config=sources_config.tushare),
        "akshare": AKShareSource(),
    }


def _resolve_runs_dir(args: argparse.Namespace, runtime_paths: RuntimePathsConfig) -> Path:
    explicit = getattr(args, "runs_dir", None)
    return Path(explicit) if explicit else runtime_paths.runs_dir


def _resolve_data_dir(args: argparse.Namespace, runtime_paths: RuntimePathsConfig) -> Path:
    explicit = getattr(args, "data_dir", None)
    return Path(explicit) if explicit else runtime_paths.data_dir


def _load_config_and_paths(
    sources_config_path: Path,
) -> tuple[SourcesConfig, RuntimePathsConfig]:
    sources_cfg = load_sources_config(sources_config_path)
    runtime_paths = load_runtime_paths()
    return sources_cfg, runtime_paths


def _resolve_sources(
    sources_cfg: SourcesConfig,
    runtime_paths: RuntimePathsConfig,
    *,
    source_factory: SourceFactory | None,
) -> Mapping[str, DataSource]:
    if source_factory is not None:
        return source_factory(sources_cfg, runtime_paths)
    return build_default_sources(sources_cfg, runtime_paths)


def _bootstrap_store_and_sources(
    args: argparse.Namespace,
    *,
    source_factory: SourceFactory | None,
) -> tuple[SourcesConfig, DataStore, Mapping[str, DataSource]]:
    sources_cfg, runtime_paths = _load_config_and_paths(Path(args.sources_config))
    data_dir = _resolve_data_dir(args, runtime_paths)
    sources = _resolve_sources(
        sources_cfg,
        runtime_paths,
        source_factory=source_factory,
    )
    store = DataStore(data_dir, sources_config=sources_cfg)
    return sources_cfg, store, sources


def _execute_with_run_log(
    *,
    command: str,
    runs_dir: Path,
    params: dict[str, Any],
    body: Callable[[ArtifactRegistrar], None],
) -> int:
    try:
        with RunLogger(command=command, runs_dir=runs_dir, params=params) as rl:
            seen_artifacts: set[str] = set()

            def _add_unique_artifact(uri: str) -> None:
                if uri and uri not in seen_artifacts:
                    seen_artifacts.add(uri)
                    rl.add_artifact(uri)

            try:
                body(_add_unique_artifact)
            except QuantError as exc:
                if exc.code in _BLOCKING_ERROR_CODES:
                    rl.mark_blocked(exc.code)
                report_uri = exc.details.get("report_uri")
                if isinstance(report_uri, str) and report_uri:
                    _add_unique_artifact(report_uri)
                raise
    except QuantError as exc:
        safe_msg = _redact_message(exc.message)
        print(f"[{exc.code}] {safe_msg}", file=sys.stderr)
        return EXIT_BLOCKED if exc.code in _BLOCKING_ERROR_CODES else EXIT_FAILED
    except Exception as exc:
        safe_msg = _redact_message(str(exc))
        print(f"[{type(exc).__name__}] {safe_msg}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


def _format_quality_summary(report: QualityReport) -> str:
    return (
        f"  {report.layer} [{report.scope}]: status={report.status} "
        f"(blockers={report.blocker_count}, warnings={report.warning_count}, "
        f"basis={report.availability_basis})"
    )


def _handle_probe(
    args: argparse.Namespace,
    *,
    source_factory: SourceFactory | None,
) -> int:
    sources_cfg_path = Path(args.sources_config)
    output_path = Path(args.output)
    runs_dir = _resolve_runs_dir(args, load_runtime_paths())
    params: dict[str, Any] = {
        "sources_config": str(sources_cfg_path),
        "output": str(output_path),
        "preserve_existing": not bool(args.no_preserve_existing),
    }

    def _run(add_artifact: ArtifactRegistrar) -> None:
        sources_cfg, runtime_paths = _load_config_and_paths(sources_cfg_path)
        sources = _resolve_sources(
            sources_cfg,
            runtime_paths,
            source_factory=source_factory,
        )
        manifest = run_probe(
            sources,
            output_path=output_path,
            preserve_existing=not bool(args.no_preserve_existing),
        )
        add_artifact(str(output_path))
        print(f"qw data probe: wrote {output_path}")
        for prov_name, prov in manifest.providers.items():
            counts = {"verified": 0, "denied": 0, "unavailable": 0, "untested": 0}
            for cap in prov.datasets.values():
                counts[cap.status] = counts.get(cap.status, 0) + 1
            print(
                f"  {prov_name}: verified={counts['verified']} denied={counts['denied']} "
                f"unavailable={counts['unavailable']}"
            )

    return _execute_with_run_log(
        command="qw data probe",
        runs_dir=runs_dir,
        params=params,
        body=_run,
    )


def _handle_sync(
    args: argparse.Namespace,
    *,
    source_factory: SourceFactory | None,
    now_fn: Callable[[], datetime] | None,
) -> int:
    runs_dir = _resolve_runs_dir(args, load_runtime_paths())
    datasets = _parse_str_list(args.datasets)
    index_ids = _parse_str_list(args.index_ids) or []
    instruments = _parse_str_list(args.instruments)
    layer1_quality: list[dict[str, Any]] = []
    params: dict[str, Any] = {
        "start": args.start,
        "end": args.end,
        "resume": not bool(args.no_resume),
        "datasets": datasets,
        "index_ids": index_ids,
        "instruments": instruments,
        "fill_fallback": bool(args.fill_fallback),
        "skip_quality": bool(args.skip_quality),
        "sources_config": str(Path(args.sources_config)),
        "layer1_quality": layer1_quality,
    }

    def _run(add_artifact: ArtifactRegistrar) -> None:
        start_d = _parse_iso_date(args.start, flag="--start")
        end_d = _parse_iso_date(args.end, flag="--end")
        sources_cfg, store, sources = _bootstrap_store_and_sources(
            args,
            source_factory=source_factory,
        )
        syncer = DataSyncer(store, sources, sources_cfg)
        sync_report = syncer.sync(
            start_d,
            end_d,
            datasets=datasets,
            index_ids=index_ids,
            instruments=instruments,
            resume=not bool(args.no_resume),
            fill_missing_from_fallback=bool(args.fill_fallback),
        )
        add_artifact(str(store.root))

        should_run_l1 = (not bool(args.skip_quality)) and (
            datasets is None or "daily" in datasets
        )
        blocked_dates: list[str] = []
        last_report_uri: str | None = None
        if should_run_l1 and store.canonical_path("trade_cal").is_file():
            cal = TradingCalendar.from_parquet(store.canonical_path("trade_cal"))
            checker = DataQualityChecker(
                store,
                sources=sources,
                sources_config=sources_cfg,
                now_fn=now_fn,
            )
            for td in cal.range(start_d, end_d):
                l1 = checker.run_layer1(td, raise_on_blocker=False, persist_log=True)
                layer1_quality.append(
                    {
                        "trade_date": l1.trade_date.isoformat(),
                        "layer": l1.layer,
                        "scope": l1.scope,
                        "status": l1.status,
                        "warning_count": l1.warning_count,
                        "blocker_count": l1.blocker_count,
                    }
                )
                print(f"qw data sync {td.isoformat()}:")
                print(_format_quality_summary(l1))
                if l1.status == "blocked":
                    blocked_dates.append(td.isoformat())
                    for chk in l1.checks:
                        if chk.sample_uri:
                            last_report_uri = chk.sample_uri
                            add_artifact(chk.sample_uri)

        qlog_path = store.canonical_path("quality_log")
        if layer1_quality and qlog_path.is_file():
            add_artifact(str(qlog_path))

        if blocked_dates:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"Layer 1 quality check blocked {len(blocked_dates)} date(s) "
                    f"during sync: {', '.join(blocked_dates[:5])}"
                ),
                details={
                    "blocked_dates": blocked_dates,
                    "report_uri": last_report_uri,
                },
            )

        print(
            f"qw data sync: {start_d.isoformat()}..{end_d.isoformat()} "
            f"completed={sync_report.completed_count} resumed={sync_report.resumed_count} "
            f"skipped={sync_report.skipped_count}"
        )

    return _execute_with_run_log(
        command="qw data sync",
        runs_dir=runs_dir,
        params=params,
        body=_run,
    )


def _handle_update(
    args: argparse.Namespace,
    *,
    source_factory: SourceFactory | None,
    now_fn: Callable[[], datetime] | None,
) -> int:
    runs_dir = _resolve_runs_dir(args, load_runtime_paths())
    datasets = _parse_str_list(args.datasets)
    index_ids = _parse_str_list(args.index_ids) or []
    instruments = _parse_str_list(args.instruments)
    layer1_quality: dict[str, Any] = {}
    params: dict[str, Any] = {
        "date": args.date,
        "refresh_metadata": bool(args.refresh_metadata),
        "datasets": datasets,
        "index_ids": index_ids,
        "instruments": instruments,
        "fill_fallback": bool(args.fill_fallback),
        "skip_quality": bool(args.skip_quality),
        "sources_config": str(Path(args.sources_config)),
        "layer1_quality": layer1_quality,
    }

    def _run(add_artifact: ArtifactRegistrar) -> None:
        trade_d = _parse_iso_date(args.date, flag="--date")
        sources_cfg, store, sources = _bootstrap_store_and_sources(
            args,
            source_factory=source_factory,
        )
        syncer = DataSyncer(store, sources, sources_cfg)
        upd_report = syncer.update(
            trade_d,
            datasets=datasets,
            index_ids=index_ids,
            instruments=instruments,
            fill_missing_from_fallback=bool(args.fill_fallback),
            refresh_metadata=bool(args.refresh_metadata),
        )
        add_artifact(str(store.root))

        should_run_l1 = (
            upd_report.is_trading_day
            and (not bool(args.skip_quality))
            and (datasets is None or "daily" in datasets)
        )
        if should_run_l1:
            checker = DataQualityChecker(
                store,
                sources=sources,
                sources_config=sources_cfg,
                now_fn=now_fn,
            )
            l1 = checker.run_layer1(trade_d, raise_on_blocker=False, persist_log=True)
            layer1_quality.update(
                {
                    "trade_date": l1.trade_date.isoformat(),
                    "layer": l1.layer,
                    "scope": l1.scope,
                    "status": l1.status,
                    "warning_count": l1.warning_count,
                    "blocker_count": l1.blocker_count,
                }
            )
            qlog_path = store.canonical_path("quality_log")
            if qlog_path.is_file():
                add_artifact(str(qlog_path))
            if l1.status == "blocked":
                for chk in l1.checks:
                    if chk.sample_uri:
                        add_artifact(chk.sample_uri)
                failed_ids = [c.check_id for c in l1.checks if c.severity == "blocker"]
                quality_records = store.read_quality_log_records(
                    trade_date=trade_d,
                    layer="layer1",
                    scope=l1.scope,
                    latest_only=True,
                )
                report_uri = quality_records[0].report_uri if quality_records else None
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"Layer 1 quality check blocked for {trade_d.isoformat()}: "
                        f"{l1.blocker_count} blocker(s) ({', '.join(failed_ids)})"
                    ),
                    details={
                        "trade_date": trade_d.isoformat(),
                        "blocker_count": l1.blocker_count,
                        "failed_checks": failed_ids,
                        "report_uri": report_uri,
                    },
                )
            print(f"qw data update {trade_d.isoformat()}:")
            print(_format_quality_summary(l1))

        print(
            f"qw data update: {trade_d.isoformat()} "
            f"is_trading_day={upd_report.is_trading_day} "
            f"completed={upd_report.completed_count} skipped={upd_report.skipped_count}"
        )

    return _execute_with_run_log(
        command="qw data update",
        runs_dir=runs_dir,
        params=params,
        body=_run,
    )


def _handle_check(
    args: argparse.Namespace,
    *,
    source_factory: SourceFactory | None,
    now_fn: Callable[[], datetime] | None,
) -> int:
    runs_dir = _resolve_runs_dir(args, load_runtime_paths())
    layer_opt: str = str(args.layer)
    scope_opt: str = str(getattr(args, "scope", "market"))
    params: dict[str, Any] = {
        "date": args.date,
        "layer": layer_opt,
        "scope": scope_opt,
        "sources_config": str(Path(args.sources_config)),
    }

    def _run(add_artifact: ArtifactRegistrar) -> None:
        trade_d = _parse_iso_date(args.date, flag="--date")
        if scope_opt == "financial_pit" and layer_opt not in ("all", "1"):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"financial_pit scope only supports Layer 1 quality checks "
                    f"(got --layer {layer_opt})"
                ),
                details={"scope": scope_opt, "layer": layer_opt},
            )

        sources_cfg, store, sources = _bootstrap_store_and_sources(
            args,
            source_factory=source_factory,
        )
        checker = DataQualityChecker(
            store,
            sources=sources,
            sources_config=sources_cfg,
            now_fn=now_fn,
        )

        reports: list[QualityReport] = []
        if scope_opt == "financial_pit":
            reports.append(
                checker.check_financial_pit(trade_d, raise_on_blocker=True, persist_log=True)
            )
        elif scope_opt == "market":
            if layer_opt in ("all", "1"):
                reports.append(
                    checker.run_layer1(trade_d, raise_on_blocker=True, persist_log=True)
                )
            if layer_opt in ("all", "2"):
                l2 = checker.run_layer2(trade_d, raise_on_mismatch=True, persist_log=True)
                reports.append(l2)
                if l2.status == "blocked":
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            f"Layer 2 quality check blocked for {trade_d.isoformat()}: "
                            f"{l2.blocker_count} blocker(s)"
                        ),
                        details={
                            "trade_date": trade_d.isoformat(),
                            "blocker_count": l2.blocker_count,
                        },
                    )
            if layer_opt in ("all", "3"):
                reports.append(checker.run_layer3(trade_d, persist_log=True))
        else:
            # scope == "all": run both market and financial_pit Layer 1 (when layer in all/1),
            # persisting both scopes before raising on any blocker.
            if layer_opt in ("all", "1"):
                l1_market = checker.run_layer1(trade_d, raise_on_blocker=False, persist_log=True)
                l1_fin = checker.check_financial_pit(
                    trade_d, raise_on_blocker=False, persist_log=True
                )
                reports.extend([l1_market, l1_fin])
                blocked_reports = [rep for rep in (l1_market, l1_fin) if rep.status == "blocked"]
                if blocked_reports:
                    last_uri: str | None = None
                    for rep in blocked_reports:
                        for chk in rep.checks:
                            if chk.sample_uri:
                                last_uri = chk.sample_uri
                                add_artifact(chk.sample_uri)
                    blocked_scopes = [rep.scope for rep in blocked_reports]
                    total_blockers = sum(rep.blocker_count for rep in blocked_reports)
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            f"Layer 1 quality check blocked for {trade_d.isoformat()} "
                            f"(scopes={', '.join(blocked_scopes)}, blockers={total_blockers})"
                        ),
                        details={
                            "trade_date": trade_d.isoformat(),
                            "blocked_scopes": blocked_scopes,
                            "blocker_count": total_blockers,
                            "report_uri": last_uri,
                        },
                    )
            if layer_opt in ("all", "2"):
                l2 = checker.run_layer2(trade_d, raise_on_mismatch=True, persist_log=True)
                reports.append(l2)
                if l2.status == "blocked":
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            f"Layer 2 quality check blocked for {trade_d.isoformat()}: "
                            f"{l2.blocker_count} blocker(s)"
                        ),
                        details={
                            "trade_date": trade_d.isoformat(),
                            "blocker_count": l2.blocker_count,
                        },
                    )
            if layer_opt in ("all", "3"):
                reports.append(checker.run_layer3(trade_d, persist_log=True))

        qlog_path = store.canonical_path("quality_log")
        if qlog_path.is_file():
            add_artifact(str(qlog_path))
        for rep in reports:
            for chk in rep.checks:
                if chk.sample_uri:
                    add_artifact(chk.sample_uri)

        print(f"qw data check: {trade_d.isoformat()} (layer={layer_opt}, scope={scope_opt})")
        for rep in reports:
            print(_format_quality_summary(rep))

    return _execute_with_run_log(
        command="qw data check",
        runs_dir=runs_dir,
        params=params,
        body=_run,
    )


def _handle_export_qlib(
    args: argparse.Namespace,
    *,
    now_fn: Callable[[], datetime] | None,
) -> int:
    runtime_paths = load_runtime_paths()
    runs_dir = _resolve_runs_dir(args, runtime_paths)
    output_dir = Path(args.output)
    params: dict[str, Any] = {
        "output": str(output_dir),
        "start": args.start,
        "end": args.end,
        "min_listed_sessions": args.min_listed_sessions,
        "adv_window": args.adv_window,
        "min_adv_cny": (
            args.min_adv_cny
            if isinstance(args.min_adv_cny, (int, float)) and math.isfinite(args.min_adv_cny)
            else str(args.min_adv_cny)
        ),
        "require_full_adv_window": not bool(args.no_full_adv_window),
        "exclude_boards": (
            list(args.exclude_boards) if args.exclude_boards is not None else None
        ),
        "include_all_boards": bool(args.include_all_boards),
        "require_qa_passed": not bool(args.allow_unverified),
        "allow_unverified": bool(args.allow_unverified),
        "include_financial": not bool(args.skip_financial),
        "skip_financial": bool(args.skip_financial),
        "ann_date_shift_sessions": args.ann_date_shift_sessions,
    }

    def _run(add_artifact: ArtifactRegistrar) -> None:
        start_d = _parse_iso_date(args.start, flag="--start") if args.start else None
        end_d = _parse_iso_date(args.end, flag="--end") if args.end else None
        policy = _build_universe_policy(args)
        data_dir = _resolve_data_dir(args, runtime_paths)
        store = DataStore(data_dir)
        res = export_qlib(
            store,
            output_dir,
            start=start_d,
            end=end_d,
            universe_policy=policy,
            now_fn=now_fn,
            require_qa_passed=not bool(args.allow_unverified),
            include_financial=not bool(args.skip_financial),
            ann_date_shift_sessions=args.ann_date_shift_sessions,
        )
        add_artifact(str(res.manifest_path))
        add_artifact(str(res.calendar_path))
        add_artifact(str(res.all_instruments_path))
        add_artifact(str(res.tradable_instruments_path))
        add_artifact(str(res.benchmarks_instruments_path))
        if res.manifest.financial_exported and res.financial_dir is not None:
            add_artifact(str(res.financial_dir))
        summary = (
            f"qw data export-qlib: exported {res.manifest.instrument_count_all} instruments "
            f"({res.manifest.instrument_count_tradable} tradable, "
            f"{len(res.manifest.benchmarks)} benchmarks) over "
            f"{res.manifest.calendar_days} trading days to {res.output_dir}"
        )
        if res.manifest.financial_exported:
            summary += (
                f"; financial exported: {res.manifest.financial_instrument_count} instruments, "
                f"{len(res.manifest.financial_series)} series"
            )
        print(summary)

    return _execute_with_run_log(
        command="qw data export-qlib",
        runs_dir=runs_dir,
        params=params,
        body=_run,
    )


def _add_common_storage_args(
    parser: argparse.ArgumentParser,
    *,
    include_sources_config: bool = True,
    include_data_dir: bool = True,
) -> None:
    if include_sources_config:
        parser.add_argument(
            "--sources-config",
            default="config/sources.yaml",
            help="Path to sources.yaml (default: config/sources.yaml)",
        )
    if include_data_dir:
        parser.add_argument("--data-dir", help="Override canonical data store directory")
    parser.add_argument("--runs-dir", help="Override runs output directory")


def _print_help_handler(parser: argparse.ArgumentParser) -> Callable[[argparse.Namespace], int]:
    def _handle(_args: argparse.Namespace) -> int:
        parser.print_help()
        return EXIT_OK

    return _handle


def register_data_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    *,
    source_factory: SourceFactory | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> None:
    """Register ``qw data`` and all 5 Phase 1 subcommands onto the root CLI parser."""
    data_parser = subparsers.add_parser(
        "data",
        help="Multi-source PIT data collection, quality checks, and Qlib export",
    )
    data_subparsers = data_parser.add_subparsers(dest="data_command", metavar="<command>")

    # 1. qw data probe
    probe_parser = data_subparsers.add_parser(
        "probe",
        help="Probe data source permissions (tushare, akshare) into capabilities.yaml",
    )
    probe_parser.add_argument(
        "--output",
        default="config/capabilities.yaml",
        help="Output capabilities.yaml path (default: config/capabilities.yaml)",
    )
    probe_parser.add_argument(
        "--no-preserve-existing",
        action="store_true",
        help="Replace existing capabilities.yaml instead of preserving unprobed providers",
    )
    _add_common_storage_args(probe_parser, include_sources_config=True, include_data_dir=False)
    probe_parser.set_defaults(
        handler=lambda a: _handle_probe(a, source_factory=source_factory)
    )

    # 2. qw data sync
    sync_parser = data_subparsers.add_parser(
        "sync",
        help="Backfill historical market data by trade date with resumable checkpoints",
    )
    sync_parser.add_argument("--start", required=True, help="Start date (YYYY-MM-DD)")
    sync_parser.add_argument("--end", required=True, help="End date (YYYY-MM-DD)")
    sync_parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Re-run even if checkpoints are already marked completed",
    )
    sync_parser.add_argument(
        "--datasets",
        nargs="+",
        help="Subset of datasets to sync (space- or comma-separated)",
    )
    sync_parser.add_argument(
        "--index-ids",
        nargs="+",
        help="Index IDs to sync when syncing index_daily",
    )
    sync_parser.add_argument(
        "--instruments",
        nargs="+",
        help=(
            "Instrument IDs to sync (used by financial_pit by_symbol mode; "
            "space- or comma-separated)"
        ),
    )
    sync_parser.add_argument(
        "--fill-fallback",
        action="store_true",
        help="Fill missing primary rows from configured fallback sources",
    )
    sync_parser.add_argument(
        "--skip-quality",
        action="store_true",
        help="Skip automatic post-sync Layer 1 DuckDB quality checks",
    )
    _add_common_storage_args(sync_parser, include_sources_config=True, include_data_dir=True)
    sync_parser.set_defaults(
        handler=lambda a: _handle_sync(a, source_factory=source_factory, now_fn=now_fn)
    )

    # 3. qw data update
    update_parser = data_subparsers.add_parser(
        "update",
        help="Incrementally update market data for a single trade date",
    )
    update_parser.add_argument("--date", required=True, help="Trade date (YYYY-MM-DD)")
    update_parser.add_argument(
        "--refresh-metadata",
        action="store_true",
        help="Also refresh trade_cal, stock_basic, namechange, and industry_map",
    )
    update_parser.add_argument(
        "--datasets",
        nargs="+",
        help="Subset of datasets to update (space- or comma-separated)",
    )
    update_parser.add_argument(
        "--index-ids",
        nargs="+",
        help="Index IDs to update when updating index_daily",
    )
    update_parser.add_argument(
        "--instruments",
        nargs="+",
        help=(
            "Instrument IDs to update (used by financial_pit by_symbol mode; "
            "space- or comma-separated)"
        ),
    )
    update_parser.add_argument(
        "--fill-fallback",
        action="store_true",
        help="Fill missing primary rows from configured fallback sources",
    )
    update_parser.add_argument(
        "--skip-quality",
        action="store_true",
        help="Skip automatic post-update Layer 1 DuckDB quality check",
    )
    _add_common_storage_args(update_parser, include_sources_config=True, include_data_dir=True)
    update_parser.set_defaults(
        handler=lambda a: _handle_update(a, source_factory=source_factory, now_fn=now_fn)
    )

    # 4. qw data check
    check_parser = data_subparsers.add_parser(
        "check",
        help="Run Layer 1/2/3 data quality checks (daily_verify defaults to akshare)",
    )
    check_parser.add_argument("--date", required=True, help="Trade date (YYYY-MM-DD)")
    check_parser.add_argument(
        "--layer",
        choices=("all", "1", "2", "3"),
        default="all",
        help="Quality layer to execute (default: all)",
    )
    check_parser.add_argument(
        "--scope",
        choices=("market", "financial_pit", "all"),
        default="market",
        help="Quality scope to check: market, financial_pit, or all (default: market)",
    )
    _add_common_storage_args(check_parser, include_sources_config=True, include_data_dir=True)
    check_parser.set_defaults(
        handler=lambda a: _handle_check(a, source_factory=source_factory, now_fn=now_fn)
    )

    # 5. qw data export-qlib
    default_policy = UniversePolicy()
    export_parser = data_subparsers.add_parser(
        "export-qlib",
        help="Export PIT-adjusted data to a standalone Qlib provider directory",
    )
    export_parser.add_argument("--output", required=True, help="Output Qlib data directory")
    export_parser.add_argument("--start", help="Start date (YYYY-MM-DD)")
    export_parser.add_argument("--end", help="End date (YYYY-MM-DD)")
    _add_common_storage_args(export_parser, include_sources_config=False, include_data_dir=True)
    export_parser.add_argument(
        "--min-listed-sessions",
        type=int,
        default=default_policy.min_listed_sessions,
        help=(
            "Minimum listed trading sessions for cn_tradable.txt "
            f"(default: {default_policy.min_listed_sessions})"
        ),
    )
    export_parser.add_argument(
        "--adv-window",
        type=int,
        default=default_policy.adv_window,
        help=f"ADV trailing window in sessions (default: {default_policy.adv_window})",
    )
    export_parser.add_argument(
        "--min-adv-cny",
        type=float,
        default=default_policy.min_adv_cny,
        help=f"Minimum ADV in CNY for cn_tradable.txt (default: {default_policy.min_adv_cny})",
    )
    export_parser.add_argument(
        "--no-full-adv-window",
        action="store_true",
        help="Allow ADV computation with fewer than adv-window sessions",
    )
    export_parser.add_argument(
        "--exclude-boards",
        nargs="+",
        help="Boards to exclude from cn_tradable.txt (default: bse)",
    )
    export_parser.add_argument(
        "--include-all-boards",
        action="store_true",
        help="Do not exclude any boards from cn_tradable.txt",
    )
    export_parser.add_argument(
        "--allow-unverified",
        action="store_true",
        help=(
            "Allow exporting open sessions that lack a Layer 1 quality_log record "
            "(explicitly blocked dates are still rejected)"
        ),
    )
    export_parser.add_argument(
        "--skip-financial",
        action="store_true",
        help=(
            "Skip financial_pit export (daily features only) and remove any stale "
            "financial/ directory in the output snapshot"
        ),
    )
    export_parser.add_argument(
        "--ann-date-shift-sessions",
        type=int,
        default=1,
        help=(
            "Number of open trading sessions to conservatively shift financial ann_date "
            "to effective_date (default: 1)"
        ),
    )
    export_parser.set_defaults(handler=lambda a: _handle_export_qlib(a, now_fn=now_fn))

    data_parser.set_defaults(handler=_print_help_handler(data_parser))


__all__ = [
    "EXIT_BLOCKED",
    "EXIT_FAILED",
    "EXIT_OK",
    "SourceFactory",
    "build_default_sources",
    "register_data_subcommands",
]
