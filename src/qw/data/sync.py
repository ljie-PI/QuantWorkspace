"""Resumable historical backfill and daily incremental sync orchestration (p1 §2.3)."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Literal

import pandas as pd

from qw.core.config import DatasetRouteConfig, SourcesConfig
from qw.core.errors import (
    CFG_INVALID,
    SOURCE_AUTH_FAILED,
    SOURCE_DATA_NOT_READY,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.data.sources.base import DataSource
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
_ALL_SYNC_DATASETS: tuple[str, ...] = (
    "trade_cal",
    *_STATIC_DATASETS,
    *_RANGE_DATASETS,
    *_BY_DATE_DATASETS,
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
    )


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

    def _run_routed_step(
        self,
        *,
        dataset: str,
        checkpoint_key: str,
        raw_key: str | date,
        fetcher: Callable[[DataSource], pd.DataFrame],
        resume: bool,
        fill_missing_from_fallback: bool,
    ) -> SyncStepResult:
        if resume and self.store.is_checkpoint_completed(dataset, checkpoint_key):
            return SyncStepResult(
                dataset=dataset,
                checkpoint_key=checkpoint_key,
                status="resumed",
                note="already completed in sync_checkpoints",
            )

        route = self._get_route(dataset)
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

        if route.missing_policy is not None:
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
            report.steps.append(
                self._run_routed_step(
                    dataset="dividend",
                    checkpoint_key=checkpoint_key,
                    raw_key=range_raw_key,
                    fetcher=lambda src: src.fetch_dividends(start, end),
                    resume=resume,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )
            )

        if "index_daily" in target_datasets:
            for idx_id in index_ids:
                idx_key = f"{idx_id}:{checkpoint_key}"

                def _fetch_index(src: DataSource, iid: str = idx_id) -> pd.DataFrame:
                    return src.fetch_index_daily(iid, start, end)

                report.steps.append(
                    self._run_routed_step(
                        dataset="index_daily",
                        checkpoint_key=idx_key,
                        raw_key=_safe_raw_key(idx_key),
                        fetcher=_fetch_index,
                        resume=resume,
                        fill_missing_from_fallback=fill_missing_from_fallback,
                    )
                )

    def sync(
        self,
        start: date,
        end: date,
        *,
        datasets: Sequence[str] | None = None,
        index_ids: Sequence[str] = (),
        resume: bool = True,
        fill_missing_from_fallback: bool = False,
    ) -> SyncReport:
        """Backfill historical datasets across ``[start, end]`` with resumable checkpoints."""
        if start > end:
            raise QuantError(
                code=CFG_INVALID,
                message=f"sync start date {start.isoformat()} exceeds end date {end.isoformat()}",
                details={"start": start.isoformat(), "end": end.isoformat()},
            )

        target_datasets = self._resolve_target_datasets(
            datasets,
            default_order=_ALL_SYNC_DATASETS,
            index_ids=index_ids,
        )
        report = SyncReport(start=start, end=end)
        range_key = f"{start.isoformat()}_{end.isoformat()}"

        # 1. Trading calendar first so all daily loops strictly follow A-share trading sessions.
        if "trade_cal" in target_datasets:
            report.steps.append(
                self._run_routed_step(
                    dataset="trade_cal",
                    checkpoint_key=range_key,
                    raw_key=range_key,
                    fetcher=lambda src: src.fetch_trade_cal(start, end),
                    resume=resume,
                    fill_missing_from_fallback=fill_missing_from_fallback,
                )
            )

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
        )

        # 4. By-trade-date datasets iterated strictly over open trading sessions.
        by_date_targets = [ds for ds in _BY_DATE_DATASETS if ds in target_datasets]
        if by_date_targets:
            cal_map = self._read_trade_cal_status()
            if not cal_map:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        "canonical trade_cal.parquet not found or empty; sync 'trade_cal' before "
                        "backfilling by-trade-date datasets"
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
                    report.steps.append(
                        self._run_by_date_dataset(
                            ds,
                            td,
                            resume=resume,
                            fill_missing_from_fallback=fill_missing_from_fallback,
                        )
                    )

        return report

    def update(
        self,
        trade_date: date,
        *,
        datasets: Sequence[str] | None = None,
        index_ids: Sequence[str] = (),
        fill_missing_from_fallback: bool = False,
        refresh_metadata: bool = False,
    ) -> SyncReport:
        """Incrementally update canonical tables for a single ``trade_date``."""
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

        trade_cal_refreshed = False
        if "trade_cal" in target_datasets:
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
        if cal_map is None or trade_date not in cal_map:
            if not trade_cal_refreshed and "trade_cal" in self.sources_config.datasets:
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

            if cal_map is None or trade_date not in cal_map:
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

        if not cal_map[trade_date]:
            logger.info(
                "Skipping incremental update for closed non-trading date %s",
                trade_date.isoformat(),
            )
            report.is_trading_day = False
            return report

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
        )

        for ds in _BY_DATE_DATASETS:
            if ds in target_datasets:
                report.steps.append(
                    self._run_by_date_dataset(
                        ds,
                        trade_date,
                        resume=False,
                        fill_missing_from_fallback=fill_missing_from_fallback,
                    )
                )

        return report


def sync(
    store: DataStore,
    sources: Mapping[str, DataSource],
    sources_config: SourcesConfig,
    start: date,
    end: date,
    *,
    datasets: Sequence[str] | None = None,
    index_ids: Sequence[str] = (),
    resume: bool = True,
    fill_missing_from_fallback: bool = False,
) -> SyncReport:
    """Convenience wrapper around ``DataSyncer.sync()``."""
    return DataSyncer(store, sources, sources_config).sync(
        start,
        end,
        datasets=datasets,
        index_ids=index_ids,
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
    fill_missing_from_fallback: bool = False,
    refresh_metadata: bool = False,
) -> SyncReport:
    """Convenience wrapper around ``DataSyncer.update()``."""
    return DataSyncer(store, sources, sources_config).update(
        trade_date,
        datasets=datasets,
        index_ids=index_ids,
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
