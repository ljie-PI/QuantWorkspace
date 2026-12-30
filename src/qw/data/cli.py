"""CLI subcommands for ``qw data <probe|sync|update|check|export-qlib>`` (p1 §3.3, T1.6)."""

from __future__ import annotations

import argparse
import math
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, cast, get_args

from pydantic import ValidationError

from qw._phase1_identity import SCOPE_FILE
from qw._tushare_token import TOKEN_ENV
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
from qw.data._canonical_io import store_workflow
from qw.data._stock_identity import (
    AUDIT_DIR,
    block_identity_coverage,
    load_identity_scope,
    modern_scope,
    require_probe_capture,
)
from qw.data.qlib_export import _export_qlib_with_guidance
from qw.data.quality_evidence import policy_fingerprint
from qw.data.readiness import CheckLayer, CheckScope, DataReadiness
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
RunLogBody = Callable[[ArtifactRegistrar, dict[str, Any]], None]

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
    env_token = os.environ.get(TOKEN_ENV, "").strip() or None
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
    """Instantiate production adapters; Tushare reads the optional audit intent lazily."""
    tushare_config = sources_config.tushare
    if modern_scope(runtime_paths.data_dir) is not None:
        tushare_config = tushare_config.model_copy(update={"financial_batch_mode": "by_symbol"})
    isolated_run = os.environ.get("QUANT_PHASE1_RUN_DIR")
    push2_root = (
        runtime_paths.data_dir
        if isolated_run and Path(isolated_run).resolve() == runtime_paths.data_dir.resolve()
        else None
    )
    return {
        "tushare": TushareSource(
            config=tushare_config,
            env_file=Path(".env"),
            stock_identity_root=runtime_paths.data_dir,
        ),
        "akshare": AKShareSource(
            stock_identity_root=runtime_paths.data_dir,
            push2_run_root=push2_root,
        ),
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


def _quality_report_entry(report: QualityReport) -> dict[str, Any]:
    return {
        "trade_date": report.trade_date.isoformat(),
        "layer": report.layer,
        "scope": report.scope,
        "status": report.status,
        "warning_count": report.warning_count,
        "blocker_count": report.blocker_count,
    }


def _sync_guidance_config_path(
    raw_sources_config: str,
    sources_cfg: SourcesConfig,
) -> str | None:
    if (
        Path(raw_sources_config) != Path("config/sources.yaml")
        or policy_fingerprint("market", sources_cfg) != policy_fingerprint("market", None)
    ):
        return raw_sources_config
    return None


def _execute_with_run_log(
    *,
    command: str,
    runs_dir: Path,
    params: dict[str, Any],
    body: RunLogBody,
) -> int:
    try:
        with RunLogger(command=command, runs_dir=runs_dir, params=params) as rl:
            seen_artifacts: set[str] = set()

            def _add_unique_artifact(uri: str) -> None:
                if uri and uri not in seen_artifacts:
                    seen_artifacts.add(uri)
                    rl.add_artifact(uri)

            try:
                body(_add_unique_artifact, rl.params)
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

    def _run(add_artifact: ArtifactRegistrar, _run_params: dict[str, Any]) -> None:
        sources_cfg, runtime_paths = _load_config_and_paths(sources_cfg_path)
        identity_scope = load_identity_scope(runtime_paths.data_dir)
        audit_dir = runtime_paths.data_dir / AUDIT_DIR
        previous_audits = set(audit_dir.glob("*.json")) if identity_scope is not None else set()
        if identity_scope is not None:
            _run_params["phase1_stock_identity_scope"] = identity_scope
            add_artifact(str(runtime_paths.data_dir / SCOPE_FILE))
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
        if identity_scope is not None:
            reports = sorted(set(audit_dir.glob("*.json")) - previous_audits)
            for path in reports:
                add_artifact(str(path))
            require_probe_capture(runtime_paths.data_dir, identity_scope, reports)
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

    def _run(add_artifact: ArtifactRegistrar, _run_params: dict[str, Any]) -> None:
        start_d = _parse_iso_date(args.start, flag="--start")
        end_d = _parse_iso_date(args.end, flag="--end")
        sources_cfg, runtime_paths = _load_config_and_paths(Path(args.sources_config))
        data_dir = _resolve_data_dir(args, runtime_paths)
        identity_scope = load_identity_scope(data_dir)
        if identity_scope is not None:
            _run_params["phase1_stock_identity_scope"] = identity_scope
            add_artifact(str(data_dir / SCOPE_FILE))
            if args.skip_quality and modern_scope(data_dir) is not None:
                block_identity_coverage(data_dir, reason="scoped sync cannot skip QA")
        sources = _resolve_sources(
            sources_cfg,
            runtime_paths.model_copy(update={"data_dir": data_dir}),
            source_factory=source_factory,
        )

        # Hold one reentrant store_workflow across sync + post-sync Layer 1 QA so
        # concurrent readers/exports cannot cross the write-ahead window.
        with store_workflow(data_dir):
            store = DataStore(data_dir, sources_config=sources_cfg)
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

            readiness = DataReadiness(
                store,
                sources_config=sources_cfg,
                now_fn=now_fn,
                sources_config_path=_sync_guidance_config_path(
                    str(args.sources_config), sources_cfg
                ),
            )
            readiness_res = readiness.after_sync(
                sync_report,
                skip_quality=bool(args.skip_quality),
            )

        for rep in readiness_res.reports:
            layer1_quality.append(_quality_report_entry(rep))
            print(f"qw data sync {rep.trade_date.isoformat()}:")
            print(_format_quality_summary(rep))

        for uri in readiness_res.artifacts:
            add_artifact(uri)

        for tip in readiness_res.operator_guidance:
            print(f"  guidance: {tip}")

        readiness_res.require_ready()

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
    layer1_quality_by_scope: dict[str, list[dict[str, Any]]] = {}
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
        "layer1_quality_by_scope": layer1_quality_by_scope,
    }

    def _run(add_artifact: ArtifactRegistrar, run_params: dict[str, Any]) -> None:
        trade_d = _parse_iso_date(args.date, flag="--date")
        sources_cfg, runtime_paths = _load_config_and_paths(Path(args.sources_config))
        data_dir = _resolve_data_dir(args, runtime_paths)
        if args.skip_quality and modern_scope(data_dir) is not None:
            block_identity_coverage(data_dir, reason="scoped update cannot skip QA")
        sources = _resolve_sources(
            sources_cfg,
            runtime_paths.model_copy(update={"data_dir": data_dir}),
            source_factory=source_factory,
        )

        # Hold one reentrant store_workflow across update + post-update Layer 1 QA so
        # concurrent readers/exports cannot cross the write-ahead window.
        with store_workflow(data_dir):
            store = DataStore(data_dir, sources_config=sources_cfg)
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

            readiness = DataReadiness(
                store,
                sources_config=sources_cfg,
                now_fn=now_fn,
                sources_config_path=_sync_guidance_config_path(
                    str(args.sources_config), sources_cfg
                ),
            )
            readiness_res = readiness.after_sync(
                upd_report,
                skip_quality=bool(args.skip_quality),
            )

        for rep in readiness_res.reports:
            entry = _quality_report_entry(rep)
            layer1_quality_by_scope.setdefault(rep.scope, []).append(entry)
            if rep.scope == "market" and rep.trade_date == trade_d:
                layer1_quality.update(entry)

        if readiness_res.market_skip_reason is not None:
            run_params["market_quality_skip_reason"] = readiness_res.market_skip_reason

        for uri in readiness_res.artifacts:
            add_artifact(uri)

        for tip in readiness_res.operator_guidance:
            print(f"  guidance: {tip}")

        readiness_res.require_ready()

        for rep in readiness_res.reports:
            print(f"qw data update {rep.trade_date.isoformat()}:")
            print(_format_quality_summary(rep))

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
    runtime_paths = load_runtime_paths()
    runs_dir = _resolve_runs_dir(args, runtime_paths)
    layer_opt: str = str(args.layer)
    scope_opt: str = str(getattr(args, "scope", "market"))
    explicit_cfg_raw: str | None = args.sources_config
    params: dict[str, Any] = {
        "date": args.date,
        "layer": layer_opt,
        "scope": scope_opt,
        "sources_config": (
            str(Path(explicit_cfg_raw)) if explicit_cfg_raw is not None else None
        ),
    }

    def _run(add_artifact: ArtifactRegistrar, _run_params: dict[str, Any]) -> None:
        trade_d = _parse_iso_date(args.date, flag="--date")
        local_cfg = (
            load_sources_config(Path(explicit_cfg_raw))
            if explicit_cfg_raw is not None
            else None
        )
        data_dir = _resolve_data_dir(args, runtime_paths)
        store = DataStore(data_dir, sources_config=local_cfg)

        def _resolve_external_context() -> tuple[SourcesConfig, Mapping[str, DataSource]]:
            if local_cfg is not None:
                ext_cfg = local_cfg
            else:
                cwd_default = Path("config/sources.yaml")
                ext_cfg = (
                    load_sources_config(cwd_default)
                    if cwd_default.is_file()
                    else SourcesConfig(datasets={})
                )
            ext_sources = _resolve_sources(
                ext_cfg,
                runtime_paths.model_copy(update={"data_dir": data_dir}),
                source_factory=source_factory,
            )
            return ext_cfg, ext_sources

        def _on_artifacts_written(uris: Sequence[str]) -> None:
            for uri in uris:
                add_artifact(uri)

        readiness = DataReadiness(
            store,
            sources_config=local_cfg,
            resolve_external_context=_resolve_external_context,
            now_fn=now_fn,
            sources_config_path=explicit_cfg_raw,
        )
        res = readiness.check(
            trade_d,
            scope=cast(CheckScope, scope_opt),
            layer=cast(CheckLayer, layer_opt),
            on_artifacts_written=_on_artifacts_written,
        )
        for uri in res.artifacts:
            add_artifact(uri)

        res.require_ready()

        print(f"qw data check: {trade_d.isoformat()} (layer={layer_opt}, scope={scope_opt})")
        for rep in res.reports:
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
    explicit_cfg_raw: str | None = args.sources_config
    params: dict[str, Any] = {
        "output": str(output_dir),
        "start": args.start,
        "end": args.end,
        "sources_config": (
            str(Path(explicit_cfg_raw)) if explicit_cfg_raw is not None else None
        ),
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

    def _run(add_artifact: ArtifactRegistrar, _run_params: dict[str, Any]) -> None:
        start_d = _parse_iso_date(args.start, flag="--start") if args.start else None
        end_d = _parse_iso_date(args.end, flag="--end") if args.end else None
        policy = _build_universe_policy(args)
        sources_cfg = (
            load_sources_config(Path(explicit_cfg_raw))
            if explicit_cfg_raw is not None
            else None
        )
        data_dir = _resolve_data_dir(args, runtime_paths)
        store = DataStore(data_dir, sources_config=sources_cfg)
        res = _export_qlib_with_guidance(
            store,
            output_dir,
            start=start_d,
            end=end_d,
            universe_policy=policy,
            now_fn=now_fn,
            require_qa_passed=not bool(args.allow_unverified),
            include_financial=not bool(args.skip_financial),
            ann_date_shift_sessions=args.ann_date_shift_sessions,
            sources_config=sources_cfg,
            sources_config_path=explicit_cfg_raw,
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
    sources_config_default: str | None = "config/sources.yaml",
    sources_config_help: str | None = None,
    include_data_dir: bool = True,
) -> None:
    if include_sources_config:
        default_help = (
            f"Path to sources.yaml (default: {sources_config_default})"
            if sources_config_default is not None
            else (
                "Optional path to sources.yaml for Layer 1 quality policy "
                "(omitted uses built-in QualityThresholdsConfig)"
            )
        )
        parser.add_argument(
            "--sources-config",
            default=sources_config_default,
            help=sources_config_help or default_help,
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
    _add_common_storage_args(
        check_parser,
        include_sources_config=True,
        sources_config_default=None,
        sources_config_help=(
            "Optional path to sources.yaml for Layer 1 quality policy and Layer 2/3 routing "
            "(omitted uses built-in Layer 1 thresholds and loads config/sources.yaml lazily "
            "only if Layer 2/3 runs)"
        ),
        include_data_dir=True,
    )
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
    _add_common_storage_args(
        export_parser,
        include_sources_config=True,
        sources_config_default=None,
        sources_config_help=(
            "Optional path to sources.yaml for Layer 1 market quality policy "
            "(omitted uses built-in QualityThresholdsConfig without reading cwd YAML)"
        ),
        include_data_dir=True,
    )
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
