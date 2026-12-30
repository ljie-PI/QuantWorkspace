"""Resumable historical backfill and daily incremental sync orchestration (p1 §2.3)."""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Literal, cast

import pandas as pd

from qw._phase1_identity import FINANCIAL_INSTRUMENT, MODERN_POLICY
from qw.core.config import DatasetRouteConfig, SourcesConfig
from qw.core.errors import (
    CFG_INVALID,
    SOURCE_AUTH_FAILED,
    SOURCE_DATA_NOT_READY,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import normalize_instrument_id
from qw.data._canonical_io import store_workflow
from qw.data._stock_identity import (
    block_identity_coverage,
    load_identity_scope,
    modern_scope,
    require_identity_coverage,
)
from qw.data.sources.base import DataSource, FinancialPitDataSource
from qw.data.store import DataStore, MergeResult

logger = logging.getLogger(__name__)

StepStatus = Literal["completed", "skipped", "resumed", "failed"]

_STATIC_DATASETS: tuple[str, ...] = ("stock_basic", "namechange", "industry_map")
_RANGE_DATASETS: tuple[str, ...] = ("dividend", "index_daily")
_BY_DATE_DATASETS: tuple[str, ...] = (
    "daily",
    "adj_factor",
    "daily_basic",
    "stk_limit",
    "suspend",
)
_EXPLICIT_NON_DAILY_BY_DATE_MARKET_DATASETS: frozenset[str] = frozenset(
    {
        "adj_factor",
        "daily_basic",
        "stk_limit",
        "suspend",
    }
)
_FINANCIAL_DATASET: str = "financial_pit"
_VIP_ANN_WATERMARK_KEY: str = "vip_ann_watermark"
_TRADE_CAL_LOOKBACK_DAYS: int = 45
_ALL_SYNC_DATASETS: tuple[str, ...] = (
    "trade_cal",
    *_STATIC_DATASETS,
    *_RANGE_DATASETS,
    *_BY_DATE_DATASETS,
    _FINANCIAL_DATASET,
)
_DEFAULT_SYNC_DATASETS: tuple[str, ...] = tuple(
    ds for ds in _ALL_SYNC_DATASETS if ds != _FINANCIAL_DATASET
)
_FALLBACK_ELIGIBLE_ERROR_CODES: frozenset[str] = frozenset(
    {
        SOURCE_UNSUPPORTED,
        SOURCE_AUTH_FAILED,
        SOURCE_RATE_LIMITED,
        SOURCE_DATA_NOT_READY,
    }
)


@dataclass(frozen=True)
class SyncStepResult:
    """Result of executing a single dataset sync step."""

    dataset: str
    checkpoint_key: str
    status: StepStatus
    source: str | None = None
    row_count: int = 0
    merge_result: MergeResult | None = None
    merge_results: list[MergeResult] = field(default_factory=list)
    note: str | None = None


@dataclass
class SyncReport:
    """Aggregated report returned by ``sync()`` and ``update()``."""

    start: date
    end: date
    is_trading_day: bool = True
    steps: list[SyncStepResult] = field(default_factory=list)
    bumped_market_calendar_dates: tuple[date, ...] = ()
    bumped_market_non_calendar_dates: tuple[date, ...] = ()
    daily_sessions: tuple[date, ...] = ()
    explicit_market_resumed_or_unchanged: bool = False
    financial_generation_changed: bool = False
    financial_attempted: bool = False
    closed_default_or_mixed_skip: bool = False
    closed_financial_only: bool = False

    @property
    def completed_count(self) -> int:
        return sum(1 for step in self.steps if step.status == "completed")

    @property
    def skipped_count(self) -> int:
        return sum(1 for step in self.steps if step.status == "skipped")

    @property
    def resumed_count(self) -> int:
        return sum(1 for step in self.steps if step.status == "resumed")

    @property
    def failed_count(self) -> int:
        return sum(1 for step in self.steps if step.status == "failed")


def _safe_raw_key(value: str) -> str:
    return value.replace(":", "_").replace("..", "_")


def _quarter_end_dates(start: date, end: date) -> list[date]:
    """Enumerate standard quarter-ends from ``(start.year - 2)-03-31`` through ``end``."""
    first = date(start.year - 2, 3, 31)
    if first > end:
        return []
    dates: list[date] = []
    for year in range(first.year, end.year + 1):
        for month, day in ((3, 31), (6, 30), (9, 30), (12, 31)):
            candidate = date(year, month, day)
            if first <= candidate <= end:
                dates.append(candidate)
    return dates


def _natural_days_after(start_exclusive: date, end_inclusive: date) -> list[date]:
    if start_exclusive >= end_inclusive:
        return []
    days: list[date] = []
    cursor = start_exclusive + timedelta(days=1)
    while cursor <= end_inclusive:
        days.append(cursor)
        cursor += timedelta(days=1)
    return days


def _natural_days_inclusive(start_inclusive: date, end_inclusive: date) -> list[date]:
    if start_inclusive > end_inclusive:
        return []
    days: list[date] = []
    cursor = start_inclusive
    while cursor <= end_inclusive:
        days.append(cursor)
        cursor += timedelta(days=1)
    return days


def _aggregate_merge_results(results: Sequence[MergeResult]) -> MergeResult | None:
    if not results:
        return None
    if len(results) == 1:
        return results[0]
    head = results[0]
    seen_parts: list[Path] = []
    seen_set: set[Path] = set()
    for res in results:
        for part in res.partitions_written:
            if part not in seen_set:
                seen_parts.append(part)
                seen_set.add(part)
    bumped_market_dates = tuple(
        sorted({d for r in results for d in r.bumped_market_dates})
    )
    financial_generation_changed = any(r.financial_generation_changed for r in results)
    return MergeResult(
        dataset=head.dataset,
        source=head.source,
        is_fallback=head.is_fallback,
        input_rows=sum(r.input_rows for r in results),
        inserted_rows=sum(r.inserted_rows for r in results),
        updated_rows=sum(r.updated_rows for r in results),
        unchanged_rows=sum(r.unchanged_rows for r in results),
        skipped_existing_rows=sum(r.skipped_existing_rows for r in results),
        revisions_logged=sum(r.revisions_logged for r in results),
        partitions_written=seen_parts,
        bumped_market_dates=bumped_market_dates,
        financial_generation_changed=financial_generation_changed,
    )


def _step_is_resumed_or_unchanged(step: SyncStepResult) -> bool:
    if step.status == "resumed":
        return True
    if step.status != "completed":
        return False
    return all(
        mr.inserted_rows == 0 and mr.updated_rows == 0 for mr in step.merge_results
    )


def _finalize_sync_report(
    report: SyncReport,
    *,
    daily_sessions: Sequence[date],
    explicit_non_daily_market_steps: Sequence[SyncStepResult],
) -> SyncReport:
    cal_bumped: set[date] = set()
    non_cal_bumped: set[date] = set()
    fin_changed = False
    for step in report.steps:
        for mr in step.merge_results:
            if mr.bumped_market_dates:
                if step.dataset == "trade_cal":
                    cal_bumped.update(mr.bumped_market_dates)
                else:
                    non_cal_bumped.update(mr.bumped_market_dates)
            if mr.financial_generation_changed:
                fin_changed = True
    report.bumped_market_calendar_dates = tuple(sorted(cal_bumped))
    report.bumped_market_non_calendar_dates = tuple(sorted(non_cal_bumped))
    report.daily_sessions = tuple(dict.fromkeys(daily_sessions))
    report.explicit_market_resumed_or_unchanged = any(
        _step_is_resumed_or_unchanged(step) for step in explicit_non_daily_market_steps
    )
    report.financial_generation_changed = fin_changed
    return report


class DataSyncer:
    """Orchestrates multi-source dataset routing, raw archiving, merge, and checkpoints."""

    def __init__(
        self,
        store: DataStore,
        sources: Mapping[str, DataSource],
        sources_config: SourcesConfig,
    ) -> None:
        self.store = store
        self.sources: dict[str, DataSource] = dict(sources)
        self.sources_config = sources_config

    def _get_route(self, dataset: str) -> DatasetRouteConfig:
        route = self.sources_config.datasets.get(dataset)
        if route is None:
            raise QuantError(
                code=CFG_INVALID,
                message=f"no route configured in sources.yaml for dataset {dataset!r}",
                details={"dataset": dataset},
            )
        return route

    def _validated_sources_config(self) -> SourcesConfig:
        try:
            config_data = self.sources_config.model_dump()
            return SourcesConfig.model_validate(config_data)
        except Exception as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"invalid mutable sources configuration: {exc}",
                details={"error": str(exc)},
            ) from exc

    def _require_financial_route_and_adapter(
        self,
    ) -> tuple[DatasetRouteConfig, DataSource]:
        route = self._validated_sources_config().datasets.get(_FINANCIAL_DATASET)
        if route is None:
            raise QuantError(
                code=CFG_INVALID,
                message=f"no route configured in sources.yaml for dataset {_FINANCIAL_DATASET!r}",
                details={"dataset": _FINANCIAL_DATASET},
            )
        adapter = self.sources.get(route.primary)
        adapter_name = getattr(adapter, "name", None)
        if (
            adapter is None
            or not isinstance(adapter, FinancialPitDataSource)
            or adapter_name != route.primary
        ):
            raise QuantError(
                code=SOURCE_UNSUPPORTED,
                message=(
                    f"data source {route.primary!r} must implement FinancialPitDataSource "
                    f"and have name={route.primary!r} for dataset 'financial_pit'; "
                    f"actual name={adapter_name!r}"
                ),
                details={
                    "dataset": _FINANCIAL_DATASET,
                    "primary": route.primary,
                    "registered": adapter is not None,
                    "actual_name": adapter_name,
                },
            )
        return route, adapter

    def _resolve_target_datasets(
        self,
        datasets: Sequence[str] | None,
        *,
        default_order: Sequence[str],
        index_ids: Sequence[str],
    ) -> list[str]:
        if datasets is None:
            return [ds for ds in default_order if ds in self.sources_config.datasets]
        resolved: list[str] = []
        seen: set[str] = set()
        for ds in datasets:
            if ds not in _ALL_SYNC_DATASETS:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"unknown sync dataset: {ds!r}",
                    details={"dataset": ds, "supported": list(_ALL_SYNC_DATASETS)},
                )
            self._get_route(ds)
            if ds not in seen:
                resolved.append(ds)
                seen.add(ds)
        if "index_daily" in seen and not index_ids:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    "'index_daily' was explicitly requested in datasets, "
                    "but index_ids is empty"
                ),
                details={"datasets": list(datasets)},
            )
        return resolved

    def _read_trade_cal_status(self) -> dict[date, bool] | None:
        """Read stored ``canonical/trade_cal.parquet`` as ``{trade_date: is_open}``."""
        cal_path = self.store.canonical_path("trade_cal")
        if not cal_path.is_file():
            return None
        df = self.store.read_canonical("trade_cal")
        if df.empty:
            return {}
        cal_map: dict[date, bool] = {}
        for td, flag in zip(
            df["trade_date"].tolist(),
            df["is_open"].tolist(),
            strict=True,
        ):
            if td is None:
                continue
            cal_map[td] = cal_map.get(td, False) or bool(flag)
        return cal_map

    def _normalize_instruments(
        self, instruments: Sequence[str] | None
    ) -> list[str] | None:
        if instruments is None:
            return None
        normalized: list[str] = []
        seen: set[str] = set()
        for raw in instruments:
            try:
                canonical = normalize_instrument_id(str(raw))
            except ValueError as exc:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"invalid instrument_id in instruments: {raw!r}",
                    details={"instrument": str(raw)},
                ) from exc
            if canonical not in seen:
                normalized.append(canonical)
                seen.add(canonical)
        return normalized

    def _resolve_financial_mode(self) -> Literal["vip", "by_symbol"]:
        _route, adapter = self._require_financial_route_and_adapter()
        if modern_scope(self.store.root) is not None:
            return "by_symbol"
        financial_adapter = cast(FinancialPitDataSource, adapter)
        mode = financial_adapter.resolve_financial_batch_mode()
        if mode not in ("vip", "by_symbol"):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    "resolve_financial_batch_mode() must return 'vip' or 'by_symbol', "
                    f"got {mode!r}"
                ),
                details={"dataset": _FINANCIAL_DATASET, "mode": str(mode)},
            )
        return mode

    def _resolve_default_financial_update(self) -> Literal["vip", "by_symbol"]:
        mode = self._resolve_financial_mode()
        if mode != "vip":
            logger.warning(
                "Skipping financial_pit in default update(): resolved financial batch "
                "mode is 'by_symbol'; pass datasets=['financial_pit'] explicitly "
                "to refresh by symbol"
            )
        return mode

    def _financial_symbol_list(
        self, normalized_instruments: list[str] | None
    ) -> list[str]:
        if normalized_instruments is not None:
            return list(normalized_instruments)
        if not self.store.canonical_path("stock_basic").is_file():
            return []
        stock_basic = self.store.read_canonical("stock_basic")
        if stock_basic.empty or "instrument_id" not in stock_basic.columns:
            return []
        statuses: list[str] = []
        if "list_status" in stock_basic.columns:
            statuses = [str(v).strip().upper() for v in stock_basic["list_status"].tolist()]
        symbols: list[str] = []
        malformed = 0
        for idx, raw_id in enumerate(stock_basic["instrument_id"].tolist()):
            if raw_id is None or (isinstance(raw_id, float) and pd.isna(raw_id)):
                malformed += 1
                continue
            raw_text = str(raw_id).strip()
            if not raw_text:
                malformed += 1
                continue
            try:
                canonical = normalize_instrument_id(raw_text)
            except ValueError:
                malformed += 1
                continue
            if statuses and statuses[idx] not in ("L", "D", "P"):
                continue
            if canonical not in symbols:
                symbols.append(canonical)
        if malformed:
            logger.warning(
                "financial_pit by_symbol skipped %d malformed stock_basic instrument_id row(s)",
                malformed,
            )
        return sorted(symbols)

    def _run_routed_step(
        self,
        *,
        dataset: str,
        checkpoint_key: str,
        raw_key: str | date,
        fetcher: Callable[[DataSource], pd.DataFrame],
        resume: bool,
        fill_missing_from_fallback: bool,
        allow_missing_policy: bool = True,
    ) -> SyncStepResult:
        validated_financial_route: DatasetRouteConfig | None = None
        if dataset == _FINANCIAL_DATASET:
            validated_financial_route, _adapter = (
                self._require_financial_route_and_adapter()
            )
        scope = modern_scope(self.store.root)
        scope_note = None
        if scope is not None:
            scope_note = (
                "phase1-scope:"
                + hashlib.sha256(json.dumps(scope, sort_keys=True).encode()).hexdigest()
            )
        checkpoint = self.store.get_checkpoint(dataset, checkpoint_key) if resume else None
        if (
            checkpoint is not None
            and checkpoint.status == "completed"
            and (scope_note is None or checkpoint.note == scope_note)
        ):
            if scope is not None:
                require_identity_coverage(self.store.root)
            return SyncStepResult(
                dataset=dataset,
                checkpoint_key=checkpoint_key,
                status="resumed",
                note="already completed in sync_checkpoints",
            )

        route = (
            validated_financial_route
            if validated_financial_route is not None
            else self._get_route(dataset)
        )
        candidates: list[tuple[str, bool]] = [
            (route.primary, False),
            *[(fb_name, True) for fb_name in route.fallback],
        ]

        primary_succeeded = False
        succeeded_source: str | None = None
        merge_results: list[MergeResult] = []
        net_row_count = 0
        last_error: QuantError | None = None
        rate_limit_error: QuantError | None = None
        error_notes: list[str] = []

        for source_name, is_fallback in candidates:
            if primary_succeeded and is_fallback and not fill_missing_from_fallback:
                break

            adapter = self.sources.get(source_name)
            if adapter is None:
                msg = f"source {source_name!r} is not registered"
                error_notes.append(msg)
                if not is_fallback:
                    logger.warning(
                        "Primary source %r unavailable for dataset %r (%s): %s; trying fallbacks",
                        source_name,
                        dataset,
                        checkpoint_key,
                        msg,
                    )
                continue

            try:
                df = fetcher(adapter)
            except QuantError as exc:
                if exc.code not in _FALLBACK_ELIGIBLE_ERROR_CODES:
                    self.store.record_checkpoint(
                        dataset,
                        checkpoint_key,
                        status="failed",
                        source=source_name,
                        row_count=0,
                        note=str(exc),
                    )
                    raise
                last_error = exc
                if exc.code == SOURCE_RATE_LIMITED:
                    rate_limit_error = exc
                error_notes.append(f"{source_name}: [{exc.code}] {exc.message}")
                if not is_fallback:
                    logger.warning(
                        "Primary source %r failed for dataset %r (%s): [%s] %s; trying fallbacks",
                        source_name,
                        dataset,
                        checkpoint_key,
                        exc.code,
                        exc.message,
                    )
                else:
                    logger.warning(
                        "Fallback source %r failed for dataset %r (%s): [%s] %s",
                        source_name,
                        dataset,
                        checkpoint_key,
                        exc.code,
                        exc.message,
                    )
                continue
            except Exception as exc:
                self.store.record_checkpoint(
                    dataset,
                    checkpoint_key,
                    status="failed",
                    source=source_name,
                    row_count=0,
                    note=str(exc),
                )
                raise

            # Archive raw payload isolated by provider, then merge into canonical layer.
            try:
                self.store.write_raw(adapter.name, dataset, df, raw_key)
                merge_res = self.store.write_canonical(
                    dataset,
                    df,
                    source=adapter.name,
                    is_fallback=is_fallback,
                    forbid_cross_source_mix=route.forbid_cross_source_mix,
                )
            except Exception as exc:
                self.store.record_checkpoint(
                    dataset,
                    checkpoint_key,
                    status="failed",
                    source=adapter.name,
                    row_count=0,
                    note=str(exc),
                )
                raise

            merge_results.append(merge_res)
            if succeeded_source is None:
                succeeded_source = adapter.name
                net_row_count = (
                    merge_res.inserted_rows
                    + merge_res.updated_rows
                    + merge_res.unchanged_rows
                )
            else:
                # Subsequent fallback fill contributes only net newly-inserted rows.
                net_row_count += merge_res.inserted_rows

            if not is_fallback:
                primary_succeeded = True
            elif not fill_missing_from_fallback:
                # First successful fallback satisfies missing primary; no need to call more.
                break

        if succeeded_source is not None:
            self.store.record_checkpoint(
                dataset,
                checkpoint_key,
                status="completed",
                source=succeeded_source,
                row_count=net_row_count,
                note=scope_note,
            )
            return SyncStepResult(
                dataset=dataset,
                checkpoint_key=checkpoint_key,
                status="completed",
                source=succeeded_source,
                row_count=net_row_count,
                merge_result=_aggregate_merge_results(merge_results),
                merge_results=merge_results,
            )

        # All configured sources failed or were unavailable.
        summary_note = "; ".join(error_notes) or "no configured sources available"
        if rate_limit_error is not None:
            self.store.record_checkpoint(
                dataset,
                checkpoint_key,
                status="failed",
                source=None,
                row_count=0,
                note=summary_note,
            )
            raise rate_limit_error

        if allow_missing_policy and route.missing_policy is not None:
            logger.warning(
                "All sources unavailable for dataset %r (%s); skipping per missing_policy=%r (%s)",
                dataset,
                checkpoint_key,
                route.missing_policy,
                summary_note,
            )
            self.store.record_checkpoint(
                dataset,
                checkpoint_key,
                status="skipped",
                source=None,
                row_count=0,
                note=f"missing_policy={route.missing_policy}; {summary_note}",
            )
            return SyncStepResult(
                dataset=dataset,
                checkpoint_key=checkpoint_key,
                status="skipped",
                source=None,
                row_count=0,
                note=f"missing_policy={route.missing_policy}; {summary_note}",
            )

        self.store.record_checkpoint(
            dataset,
            checkpoint_key,
            status="failed",
            source=None,
            row_count=0,
            note=summary_note,
        )
        if last_error is not None:
            raise last_error
        raise QuantError(
            code=SOURCE_UNSUPPORTED,
            message=f"no available data source for dataset {dataset!r} ({checkpoint_key})",
            details={"dataset": dataset, "checkpoint_key": checkpoint_key, "errors": error_notes},
        )

    def _run_by_date_dataset(
        self,
        dataset: str,
        td: date,
        *,
        resume: bool,
        fill_missing_from_fallback: bool,
    ) -> SyncStepResult:
        fetchers: dict[str, Callable[[DataSource], pd.DataFrame]] = {
            "daily": lambda src: src.fetch_daily_by_date(td),
            "adj_factor": lambda src: src.fetch_adj_factor_by_date(td),
            "daily_basic": lambda src: src.fetch_daily_basic_by_date(td),
            "stk_limit": lambda src: src.fetch_stk_limit_by_date(td),
            "suspend": lambda src: src.fetch_suspend_by_date(td),
        }
        return self._run_routed_step(
            dataset=dataset,
            checkpoint_key=td.isoformat(),
            raw_key=td,
            fetcher=fetchers[dataset],
            resume=resume,
            fill_missing_from_fallback=fill_missing_from_fallback,
        )

    def _run_static_dataset(
        self,
        dataset: str,
        checkpoint_key: str,
        *,
        resume: bool,
        fill_missing_from_fallback: bool,
    ) -> SyncStepResult:
        fetchers: dict[str, Callable[[DataSource], pd.DataFrame]] = {
            "stock_basic": lambda src: src.fetch_stock_basic(),
            "namechange": lambda src: src.fetch_namechange(),
            "industry_map": lambda src: src.fetch_industry_map(),
        }
        return self._run_routed_step(
            dataset=dataset,
            checkpoint_key=checkpoint_key,
            raw_key=_safe_raw_key(checkpoint_key),
            fetcher=fetchers[dataset],
            resume=resume,
            fill_missing_from_fallback=fill_missing_from_fallback,
        )

    def _sync_non_daily_datasets(
        self,
        report: SyncReport,
        *,
        target_datasets: Sequence[str],
        start: date,
        end: date,
        checkpoint_key: str,
        range_raw_key: str | date,
        index_ids: Sequence[str],
        resume: bool,
        fill_missing_from_fallback: bool,
        explicit_non_daily_steps: list[SyncStepResult] | None = None,
    ) -> None:
        """Run static metadata and range datasets (dividend, index_daily) shared by sync/update."""
        for ds in _STATIC_DATASETS:
            if ds in target_datasets:
                report.steps.append(
                    self._run_static_dataset(
                        ds,
                        checkpoint_key,
                        resume=resume,
                        fill_missing_from_fallback=fill_missing_from_fallback,
                    )
                )

        if "dividend" in target_datasets:
            div_step = self._run_routed_step(
                dataset="dividend",
                checkpoint_key=checkpoint_key,
                raw_key=range_raw_key,
                fetcher=lambda src: src.fetch_dividends(start, end),
                resume=resume,
                fill_missing_from_fallback=fill_missing_from_fallback,
            )
            report.steps.append(div_step)
            if explicit_non_daily_steps is not None:
                explicit_non_daily_steps.append(div_step)

        if "index_daily" in target_datasets:
            for idx_id in index_ids:
                idx_key = f"{idx_id}:{checkpoint_key}"

                def _fetch_index(src: DataSource, iid: str = idx_id) -> pd.DataFrame:
                    rows = src.fetch_index_daily(iid, start, end)
                    if src.name == "akshare":
                        states = self._read_trade_cal_status() or {}
                        expected = {
                            d for d, opened in states.items() if opened and start <= d <= end
                        }
                        if expected - set(rows["trade_date"]):
                            raise QuantError(CFG_INVALID, "missing canonical open index sessions")
                    return rows

                idx_step = self._run_routed_step(
                    dataset="index_daily",
                    checkpoint_key=idx_key,
                    raw_key=_safe_raw_key(idx_key),
                    fetcher=_fetch_index,
                    resume=resume,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )
                report.steps.append(idx_step)
                if explicit_non_daily_steps is not None:
                    explicit_non_daily_steps.append(idx_step)

    def _run_financial_by_symbol(
        self,
        report: SyncReport,
        *,
        symbols: list[str],
        start: date | None,
        end: date | None,
        checkpoint_suffix: str | None,
        resume: bool,
        fill_missing_from_fallback: bool,
    ) -> None:
        for instrument_id in symbols:
            if checkpoint_suffix is not None:
                checkpoint_key = f"{instrument_id}:{checkpoint_suffix}"
            else:
                checkpoint_key = instrument_id

            def _fetch_symbol(
                src: DataSource,
                target_instrument: str = instrument_id,
                start_bound: date | None = start,
                end_bound: date | None = end,
            ) -> pd.DataFrame:
                return cast(
                    FinancialPitDataSource, src
                ).fetch_financial_pit_by_symbol(
                    target_instrument, start=start_bound, end=end_bound
                )

            report.steps.append(
                self._run_routed_step(
                    dataset=_FINANCIAL_DATASET,
                    checkpoint_key=checkpoint_key,
                    raw_key=_safe_raw_key(checkpoint_key),
                    fetcher=_fetch_symbol,
                    resume=resume,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                    allow_missing_policy=False,
                )
            )

    def _run_financial_sync(
        self,
        report: SyncReport,
        *,
        mode: Literal["vip", "by_symbol"],
        start: date,
        end: date,
        normalized_instruments: list[str] | None,
        resume: bool,
        fill_missing_from_fallback: bool,
    ) -> None:
        self._require_financial_route_and_adapter()
        report.financial_attempted = True
        if mode == "vip":
            for period in _quarter_end_dates(start, end):
                period_key = period.isoformat()

                def _fetch_period(
                    src: DataSource, target_period: date = period
                ) -> pd.DataFrame:
                    return cast(
                        FinancialPitDataSource, src
                    ).fetch_financial_pit_by_period(target_period)

                report.steps.append(
                    self._run_routed_step(
                        dataset=_FINANCIAL_DATASET,
                        checkpoint_key=period_key,
                        raw_key=period_key,
                        fetcher=_fetch_period,
                        resume=resume,
                        fill_missing_from_fallback=fill_missing_from_fallback,
                        allow_missing_policy=False,
                    )
                )
            return

        symbols = self._financial_symbol_list(normalized_instruments)
        if not symbols:
            logger.warning(
                "financial_pit by_symbol sync has no instruments to fetch "
                "(canonical stock_basic missing/empty and instruments not provided)"
            )
            return
        self._run_financial_by_symbol(
            report,
            symbols=symbols,
            start=start,
            end=end,
            checkpoint_suffix=f"{start.isoformat()}_{end.isoformat()}",
            resume=resume,
            fill_missing_from_fallback=fill_missing_from_fallback,
        )

    def _previous_open_session(
        self, trade_date: date, cal_map: Mapping[date, bool] | None
    ) -> date | None:
        if not cal_map:
            return None
        open_before = [
            td for td, is_open in cal_map.items() if is_open and td < trade_date
        ]
        return max(open_before) if open_before else None

    def _read_vip_ann_watermark(self) -> date | None:
        checkpoint = self.store.get_checkpoint(
            _FINANCIAL_DATASET, _VIP_ANN_WATERMARK_KEY
        )
        if checkpoint is None:
            return None
        note = checkpoint.note
        watermark: date | None = None
        if checkpoint.status == "completed" and note is not None:
            try:
                parsed = date.fromisoformat(note)
            except ValueError:
                pass
            else:
                if note == parsed.isoformat():
                    watermark = parsed
        if watermark is None:
            repair_guidance = (
                "Backfill affected report periods with 'qw data sync --datasets "
                "financial_pit --no-resume', verify continuous coverage, then restore "
                "a known-trusted ISO watermark; do not delete the checkpoint to cold-start."
            )
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"invalid financial_pit checkpoint {_VIP_ANN_WATERMARK_KEY!r}: "
                    f"status={checkpoint.status!r}, note={note!r}; {repair_guidance}"
                ),
                details={
                    "key": _VIP_ANN_WATERMARK_KEY,
                    "status": checkpoint.status,
                    "note": note,
                    "repair_guidance": repair_guidance,
                },
            )
        return watermark

    def _run_financial_update_vip(
        self,
        report: SyncReport,
        *,
        trade_date: date,
        cal_map: Mapping[date, bool] | None,
        adapter_name: str,
        fill_missing_from_fallback: bool,
    ) -> None:
        watermark = self._read_vip_ann_watermark()

        previous_open = self._previous_open_session(trade_date, cal_map)
        if previous_open is None and "trade_cal" in self.sources_config.datasets:
            lookback_start = trade_date - timedelta(days=_TRADE_CAL_LOOKBACK_DAYS)
            lookback_key = (
                f"lookback:{lookback_start.isoformat()}_{trade_date.isoformat()}"
            )
            lookback_step = self._run_routed_step(
                dataset="trade_cal",
                checkpoint_key=lookback_key,
                raw_key=_safe_raw_key(lookback_key),
                fetcher=lambda src: src.fetch_trade_cal(lookback_start, trade_date),
                resume=False,
                fill_missing_from_fallback=fill_missing_from_fallback,
            )
            report.steps.append(lookback_step)
            refreshed_cal = self._read_trade_cal_status()
            if refreshed_cal is not None:
                cal_map = refreshed_cal
            previous_open = self._previous_open_session(trade_date, cal_map)
        if previous_open is None:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    "financial_pit VIP update requires a prior open session before "
                    f"{trade_date.isoformat()} to enforce the overlap completeness "
                    "invariant; refresh trade_cal covering the lookback window first"
                ),
                details={
                    "trade_date": trade_date.isoformat(),
                    "lookback_days": _TRADE_CAL_LOOKBACK_DAYS,
                    "calendar_available": bool(cal_map),
                },
            )

        report.financial_attempted = True
        overlap_days = set(_natural_days_inclusive(previous_open, trade_date))
        uncovered_days = (
            _natural_days_after(watermark, trade_date) if watermark is not None else []
        )
        required_days = sorted(overlap_days | set(uncovered_days))
        day_row_total = 0
        for day in required_days:
            ann_key = f"ann:{day.isoformat()}"

            def _fetch_ann(src: DataSource, target_day: date = day) -> pd.DataFrame:
                return cast(
                    FinancialPitDataSource, src
                ).fetch_financial_pit_by_ann_date(target_day)

            in_overlap = day in overlap_days
            step = self._run_routed_step(
                dataset=_FINANCIAL_DATASET,
                checkpoint_key=ann_key,
                raw_key=_safe_raw_key(ann_key),
                fetcher=_fetch_ann,
                # The overlap band is always re-fetched so completed ann:* checkpoints
                # cannot hide late announcements; only genuinely new uncovered days
                # outside the overlap band may reuse resumable checkpoints.
                resume=not in_overlap,
                fill_missing_from_fallback=fill_missing_from_fallback,
            )
            report.steps.append(step)
            allowed_statuses = {"completed"} if in_overlap else {"completed", "resumed"}
            if step.status not in allowed_statuses:
                raise QuantError(
                    code=SOURCE_DATA_NOT_READY,
                    message=(
                        "financial_pit VIP update cannot advance watermark: required day "
                        f"{day.isoformat()} returned non-acceptable status {step.status!r}; "
                        "missing_policy skips are not allowed for required financial days"
                    ),
                    details={
                        "trade_date": trade_date.isoformat(),
                        "required_day": day.isoformat(),
                        "checkpoint_key": ann_key,
                        "status": step.status,
                        "overlap": in_overlap,
                        "allowed_statuses": sorted(allowed_statuses),
                        "watermark": watermark.isoformat() if watermark is not None else None,
                    },
                )
            day_row_total += step.row_count

        if watermark is None or trade_date > watermark:
            self.store.record_checkpoint(
                _FINANCIAL_DATASET,
                _VIP_ANN_WATERMARK_KEY,
                status="completed",
                source=adapter_name,
                row_count=day_row_total,
                note=trade_date.isoformat(),
            )

    def _run_financial_update(
        self,
        report: SyncReport,
        *,
        mode: Literal["vip", "by_symbol"],
        trade_date: date,
        cal_map: Mapping[date, bool] | None,
        normalized_instruments: list[str] | None,
        fill_missing_from_fallback: bool,
    ) -> None:
        route, _adapter = self._require_financial_route_and_adapter()
        if mode == "vip":
            self._run_financial_update_vip(
                report,
                trade_date=trade_date,
                cal_map=cal_map,
                adapter_name=route.primary,
                fill_missing_from_fallback=fill_missing_from_fallback,
            )
            return

        report.financial_attempted = True
        symbols = self._financial_symbol_list(normalized_instruments)
        if not symbols:
            logger.warning(
                "financial_pit by_symbol update has no instruments to fetch "
                "(canonical stock_basic missing/empty and instruments not provided)"
            )
            return
        self._run_financial_by_symbol(
            report,
            symbols=symbols,
            start=None,
            end=trade_date,
            checkpoint_suffix=None,
            resume=False,
            fill_missing_from_fallback=fill_missing_from_fallback,
        )

    def sync(
        self,
        start: date,
        end: date,
        *,
        datasets: Sequence[str] | None = None,
        index_ids: Sequence[str] = (),
        instruments: Sequence[str] | None = None,
        resume: bool = True,
        fill_missing_from_fallback: bool = False,
    ) -> SyncReport:
        """Backfill historical datasets across ``[start, end]`` with resumable checkpoints."""
        with store_workflow(self.store.root):
            self._validated_sources_config()
            identity_scope = load_identity_scope(self.store.root)
            modern = identity_scope is not None and identity_scope["policy"] == MODERN_POLICY
            if (
                identity_scope is not None
                and not modern
                and (
                    datasets is not None
                    or start.isoformat() != identity_scope["market_start"]
                    or (end + timedelta(days=1)).isoformat() != identity_scope["market_target"]
                )
            ):
                block_identity_coverage(
                    self.store.root, reason="sync outside the approved stock identity audit scope"
                )
            if modern and identity_scope is not None:
                market_sync = (
                    datasets is None
                    and start.isoformat() == identity_scope["warmup_start"]
                    and (end + timedelta(days=1)).isoformat() == identity_scope["market_target"]
                )
                financial_sync = (
                    tuple(datasets or ()) == ("financial_pit",)
                    and tuple(instruments or ()) == (identity_scope["financial_instrument"],)
                    and start.isoformat() == identity_scope["financial_warmup_start"]
                    and end.isoformat() == identity_scope["financial_end"]
                )
                if not (market_sync or financial_sync):
                    block_identity_coverage(
                        self.store.root, reason="sync outside modern identity scope"
                    )
                if financial_sync:
                    require_identity_coverage(self.store.root, start, end)
            if start > end:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"sync start date {start.isoformat()} exceeds end date {end.isoformat()}"
                    ),
                    details={"start": start.isoformat(), "end": end.isoformat()},
                )

            normalized_instruments = self._normalize_instruments(instruments)
            target_datasets = self._resolve_target_datasets(
                datasets,
                default_order=_DEFAULT_SYNC_DATASETS,
                index_ids=index_ids,
            )
            financial_mode: Literal["vip", "by_symbol"] | None = None
            if _FINANCIAL_DATASET in target_datasets:
                financial_mode = self._resolve_financial_mode()
                if modern and financial_mode != "by_symbol":
                    block_identity_coverage(
                        self.store.root, reason="modern audit requires by_symbol"
                    )
            report = SyncReport(start=start, end=end)
            range_key = f"{start.isoformat()}_{end.isoformat()}"
            daily_sessions: list[date] = []
            explicit_non_daily_steps: list[SyncStepResult] = []
            explicit_requested = datasets is not None

            # 1. Trading calendar first so all daily loops strictly follow A-share sessions.
            if "trade_cal" in target_datasets:
                cal_step = self._run_routed_step(
                    dataset="trade_cal",
                    checkpoint_key=range_key,
                    raw_key=range_key,
                    fetcher=lambda src: src.fetch_trade_cal(start, end),
                    resume=resume,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )
                report.steps.append(cal_step)
                if explicit_requested:
                    explicit_non_daily_steps.append(cal_step)

            if modern and identity_scope is not None and datasets is None:
                status = self._read_trade_cal_status() or {}
                market_start = date.fromisoformat(str(identity_scope["market_start"]))
                calendar_days = _natural_days_inclusive(start, end)
                if (
                    not all(day in status for day in calendar_days)
                    or sum(status[day] for day in calendar_days if market_start <= day) != 10
                    or sum(status[day] for day in calendar_days if day <= market_start) < 60
                ):
                    block_identity_coverage(
                        self.store.root,
                        reason="missing approved ten sessions or sixty calendar warm-up sessions",
                    )

            if identity_scope is not None and not modern:
                status = self._read_trade_cal_status() or {}
                calendar_days = _natural_days_inclusive(start, end)
                if (
                    not all(day in status for day in calendar_days)
                    or sum(status[day] for day in calendar_days) != 10
                ):
                    block_identity_coverage(
                        self.store.root,
                        reason="cannot confirm ten historical open sessions for the identity audit",
                    )

                def capture_stock_identity(src: DataSource) -> pd.DataFrame:
                    src.fetch_stock_basic()
                    # A different adapter cannot satisfy the scoped identity gate.
                    block_identity_coverage(self.store.root)

                self._run_routed_step(
                    dataset="stock_basic",
                    checkpoint_key=range_key,
                    raw_key=range_key,
                    fetcher=capture_stock_identity,
                    resume=False,
                    fill_missing_from_fallback=False,
                )
                block_identity_coverage(self.store.root)

            # 2 & 3. Static metadata + range datasets.
            self._sync_non_daily_datasets(
                report,
                target_datasets=target_datasets,
                start=start,
                end=end,
                checkpoint_key=range_key,
                range_raw_key=range_key,
                index_ids=index_ids,
                resume=resume,
                fill_missing_from_fallback=fill_missing_from_fallback,
                explicit_non_daily_steps=(
                    explicit_non_daily_steps if explicit_requested else None
                ),
            )

            # 4. By-trade-date datasets iterated strictly over open trading sessions.
            by_date_targets = [ds for ds in _BY_DATE_DATASETS if ds in target_datasets]
            if by_date_targets:
                cal_map = self._read_trade_cal_status()
                if not cal_map:
                    raise QuantError(
                        code=CFG_INVALID,
                        message=(
                            "canonical trade_cal.parquet not found or empty; sync 'trade_cal' "
                            "before backfilling by-trade-date datasets"
                        ),
                        details={"start": start.isoformat(), "end": end.isoformat()},
                    )
                cal_min = min(cal_map)
                cal_max = max(cal_map)
                if start < cal_min or end > cal_max:
                    raise QuantError(
                        code=CFG_INVALID,
                        message=(
                            f"stored trade_cal.parquet coverage {cal_min.isoformat()}.."
                            f"{cal_max.isoformat()} does not cover requested sync range "
                            f"{start.isoformat()}..{end.isoformat()}; refresh 'trade_cal' first"
                        ),
                        details={
                            "start": start.isoformat(),
                            "end": end.isoformat(),
                            "calendar_start": cal_min.isoformat(),
                            "calendar_end": cal_max.isoformat(),
                        },
                    )
                trading_dates = sorted(
                    td for td, is_open in cal_map.items() if is_open and start <= td <= end
                )
                for td in trading_dates:
                    for ds in by_date_targets:
                        step = self._run_by_date_dataset(
                            ds,
                            td,
                            resume=resume,
                            fill_missing_from_fallback=fill_missing_from_fallback,
                        )
                        report.steps.append(step)
                        if ds == "daily" and step.status in {"completed", "resumed"}:
                            daily_sessions.append(td)
                        elif (
                            explicit_requested
                            and ds in _EXPLICIT_NON_DAILY_BY_DATE_MARKET_DATASETS
                        ):
                            explicit_non_daily_steps.append(step)

            # 5. Financial PIT (explicitly requested only; never part of default sync).
            if _FINANCIAL_DATASET in target_datasets:
                assert financial_mode is not None
                self._run_financial_sync(
                    report,
                    mode=financial_mode,
                    start=start,
                    end=end,
                    normalized_instruments=normalized_instruments,
                    resume=resume,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )

            return _finalize_sync_report(
                report,
                daily_sessions=daily_sessions,
                explicit_non_daily_market_steps=explicit_non_daily_steps,
            )

    def _resolve_update_financial_mode(
        self,
        *,
        datasets: Sequence[str] | None,
        target_datasets: list[str],
        current_mode: Literal["vip", "by_symbol"] | None,
    ) -> Literal["vip", "by_symbol"] | None:
        if current_mode is not None:
            return current_mode
        if modern_scope(self.store.root) is not None:
            return "by_symbol" if _FINANCIAL_DATASET in target_datasets else None
        if datasets is None:
            if self.sources_config.datasets.get(_FINANCIAL_DATASET) is None:
                return None
            mode = self._resolve_default_financial_update()
            if mode == "vip":
                target_datasets.append(_FINANCIAL_DATASET)
            return mode
        if _FINANCIAL_DATASET in target_datasets:
            return self._resolve_financial_mode()
        return None

    def update(
        self,
        trade_date: date,
        *,
        datasets: Sequence[str] | None = None,
        index_ids: Sequence[str] = (),
        instruments: Sequence[str] | None = None,
        fill_missing_from_fallback: bool = False,
        refresh_metadata: bool = False,
    ) -> SyncReport:
        """Incrementally update canonical tables for a single ``trade_date``."""
        with store_workflow(self.store.root):
            require_identity_coverage(self.store.root, trade_date)
            scope = load_identity_scope(self.store.root)
            if scope is not None and trade_date.isoformat() != scope["market_target"]:
                block_identity_coverage(
                    self.store.root, reason="update outside modern identity target"
                )
            self._validated_sources_config()
            normalized_instruments = self._normalize_instruments(instruments)
            if (
                scope is not None
                and _FINANCIAL_DATASET in (datasets or ())
                and normalized_instruments != [FINANCIAL_INSTRUMENT]
            ):
                block_identity_coverage(
                    self.store.root, reason="modern financial update requires approved instrument"
                )
            default_update: list[str] = list(_BY_DATE_DATASETS) + ["dividend", "index_daily"]
            if refresh_metadata:
                default_update = ["trade_cal", *_STATIC_DATASETS, *default_update]

            target_datasets = self._resolve_target_datasets(
                datasets,
                default_order=default_update,
                index_ids=index_ids,
            )
            report = SyncReport(start=trade_date, end=trade_date)
            day_key = trade_date.isoformat()
            daily_sessions: list[date] = []
            explicit_non_daily_steps: list[SyncStepResult] = []
            explicit_requested = datasets is not None

            financial_only = (
                datasets is not None and set(target_datasets) == {_FINANCIAL_DATASET}
            )
            financial_mode: Literal["vip", "by_symbol"] | None = None
            if financial_only:
                financial_mode = self._resolve_financial_mode()
            elif datasets is not None and _FINANCIAL_DATASET in target_datasets:
                self._require_financial_route_and_adapter()
            cal_map = self._read_trade_cal_status()
            if cal_map is not None and trade_date in cal_map and cal_map[trade_date]:
                financial_mode = self._resolve_update_financial_mode(
                    datasets=datasets,
                    target_datasets=target_datasets,
                    current_mode=financial_mode,
                )

            trade_cal_refreshed = False
            if "trade_cal" in target_datasets:
                cal_step = self._run_routed_step(
                    dataset="trade_cal",
                    checkpoint_key=day_key,
                    raw_key=trade_date,
                    fetcher=lambda src: src.fetch_trade_cal(trade_date, trade_date),
                    resume=False,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )
                report.steps.append(cal_step)
                if explicit_requested:
                    explicit_non_daily_steps.append(cal_step)
                trade_cal_refreshed = True

            cal_map = self._read_trade_cal_status()
            calendar_covers = cal_map is not None and trade_date in cal_map
            if not calendar_covers:
                if not trade_cal_refreshed and "trade_cal" in self.sources_config.datasets:
                    # Implicit calendar refresh for update guard; never triggers Class 4 recovery.
                    report.steps.append(
                        self._run_routed_step(
                            dataset="trade_cal",
                            checkpoint_key=day_key,
                            raw_key=trade_date,
                            fetcher=lambda src: src.fetch_trade_cal(trade_date, trade_date),
                            resume=False,
                            fill_missing_from_fallback=fill_missing_from_fallback,
                        )
                    )
                    trade_cal_refreshed = True
                    cal_map = self._read_trade_cal_status()
                    calendar_covers = cal_map is not None and trade_date in cal_map

                if not calendar_covers:
                    if not cal_map:
                        message = (
                            "canonical trade_cal.parquet not found or empty; "
                            f"sync 'trade_cal' covering {trade_date.isoformat()} before running "
                            "update()"
                        )
                    else:
                        message = (
                            f"stored trade_cal.parquet does not cover {trade_date.isoformat()}; "
                            "sync 'trade_cal' before running update()"
                        )
                    raise QuantError(
                        code=CFG_INVALID,
                        message=message,
                        details={
                            "trade_date": trade_date.isoformat(),
                            "trade_cal_refreshed": trade_cal_refreshed,
                            "calendar_present": cal_map is not None,
                        },
                    )

            if cal_map is None:
                raise QuantError(
                    code=CFG_INVALID,
                    message="canonical trade_cal.parquet unavailable after update guard",
                    details={"trade_date": trade_date.isoformat()},
                )
            report.is_trading_day = bool(cal_map[trade_date])

            if not report.is_trading_day and not financial_only:
                logger.info(
                    "Skipping incremental update for closed non-trading date %s",
                    trade_date.isoformat(),
                )
                report.closed_default_or_mixed_skip = True
                return _finalize_sync_report(
                    report,
                    daily_sessions=daily_sessions,
                    explicit_non_daily_market_steps=explicit_non_daily_steps,
                )
            if not report.is_trading_day and financial_only:
                logger.info(
                    "Executing financial_pit-only update on closed non-trading date %s",
                    trade_date.isoformat(),
                )
                report.closed_financial_only = True

            financial_mode = self._resolve_update_financial_mode(
                datasets=datasets,
                target_datasets=target_datasets,
                current_mode=financial_mode,
            )

            self._sync_non_daily_datasets(
                report,
                target_datasets=target_datasets,
                start=trade_date,
                end=trade_date,
                checkpoint_key=day_key,
                range_raw_key=trade_date,
                index_ids=index_ids,
                resume=False,
                fill_missing_from_fallback=fill_missing_from_fallback,
                explicit_non_daily_steps=(
                    explicit_non_daily_steps if explicit_requested else None
                ),
            )

            for ds in _BY_DATE_DATASETS:
                if ds in target_datasets:
                    step = self._run_by_date_dataset(
                        ds,
                        trade_date,
                        resume=False,
                        fill_missing_from_fallback=fill_missing_from_fallback,
                    )
                    report.steps.append(step)
                    if ds == "daily" and step.status in {"completed", "resumed"}:
                        daily_sessions.append(trade_date)
                    elif (
                        explicit_requested
                        and ds in _EXPLICIT_NON_DAILY_BY_DATE_MARKET_DATASETS
                    ):
                        explicit_non_daily_steps.append(step)

            if _FINANCIAL_DATASET in target_datasets:
                assert financial_mode is not None
                self._run_financial_update(
                    report,
                    mode=financial_mode,
                    trade_date=trade_date,
                    cal_map=cal_map,
                    normalized_instruments=normalized_instruments,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )

            return _finalize_sync_report(
                report,
                daily_sessions=daily_sessions,
                explicit_non_daily_market_steps=explicit_non_daily_steps,
            )


def sync(
    store: DataStore,
    sources: Mapping[str, DataSource],
    sources_config: SourcesConfig,
    start: date,
    end: date,
    *,
    datasets: Sequence[str] | None = None,
    index_ids: Sequence[str] = (),
    instruments: Sequence[str] | None = None,
    resume: bool = True,
    fill_missing_from_fallback: bool = False,
) -> SyncReport:
    """Convenience wrapper around ``DataSyncer.sync()``."""
    return DataSyncer(store, sources, sources_config).sync(
        start,
        end,
        datasets=datasets,
        index_ids=index_ids,
        instruments=instruments,
        resume=resume,
        fill_missing_from_fallback=fill_missing_from_fallback,
    )


def update(
    store: DataStore,
    sources: Mapping[str, DataSource],
    sources_config: SourcesConfig,
    trade_date: date,
    *,
    datasets: Sequence[str] | None = None,
    index_ids: Sequence[str] = (),
    instruments: Sequence[str] | None = None,
    fill_missing_from_fallback: bool = False,
    refresh_metadata: bool = False,
) -> SyncReport:
    """Convenience wrapper around ``DataSyncer.update()``."""
    return DataSyncer(store, sources, sources_config).update(
        trade_date,
        datasets=datasets,
        index_ids=index_ids,
        instruments=instruments,
        fill_missing_from_fallback=fill_missing_from_fallback,
        refresh_metadata=refresh_metadata,
    )


__all__ = [
    "DataSyncer",
    "StepStatus",
    "SyncReport",
    "SyncStepResult",
    "sync",
    "update",
]
