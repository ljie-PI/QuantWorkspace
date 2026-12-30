"""Unified Data Readiness orchestration for sync/update, check, and Qlib exports (p1.6 §2)."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final, Literal

from qw.core.config import SourcesConfig
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, DATA_SPOT_MISMATCH, QuantError
from qw.core.models import QualityReport, QualityScope
from qw.core.run_log import SHANGHAI_TZ
from qw.data._canonical_io import store_workflow
from qw.data._pit_helpers import coerce_optional_date, is_null
from qw.data._stock_identity import (
    block_identity_coverage,
    modern_scope,
    require_identity_coverage,
    require_market_dependencies,
)
from qw.data.quality import DataQualityChecker
from qw.data.quality_evidence import policy_fingerprint
from qw.data.sources.base import DataSource
from qw.data.store import DataStore
from qw.data.sync import SyncReport

_DEFAULT_LOGGER = logging.getLogger(__name__)

ExternalContextResolver = Callable[[], tuple[SourcesConfig, Mapping[str, DataSource]]]
ArtifactsWrittenCallback = Callable[[Sequence[str]], None]
CheckScope = Literal["market", "financial_pit", "all"]
CheckLayer = Literal["1", "2", "3", "all"]

_ALLOWED_QA_STATUSES: Final[frozenset[str]] = frozenset({"pass", "warning"})
_VALID_CHECK_SCOPES: Final[frozenset[str]] = frozenset({"market", "financial_pit", "all"})
_VALID_CHECK_LAYERS: Final[frozenset[str]] = frozenset({"1", "2", "3", "all"})
_MAX_SAMPLE_DATES: Final[int] = 10


@dataclass(frozen=True)
class ExportReadiness:
    """Read-only export readiness gate request over persisted Quality Evidence."""

    market_dates: tuple[date, ...] = ()
    financial_as_of: date | None = None
    require_qa_passed: bool = True


@dataclass(frozen=True)
class ReadinessResult:
    """Outcome of ``DataReadiness.after_sync()`` or ``DataReadiness.check()``."""

    reports: tuple[QualityReport, ...]
    artifacts: tuple[str, ...]
    market_skip_reason: Literal["no_market_candidates"] | None
    blocking_error: QuantError | None
    operator_guidance: tuple[str, ...] = ()

    def require_ready(self) -> None:
        """Re-raise ``blocking_error`` verbatim if readiness failed."""
        if self.blocking_error is not None:
            raise self.blocking_error


@dataclass(frozen=True)
class _EvidenceRow:
    trade_date: date
    status: str
    data_generation: int | None
    policy_fingerprint: str | None


@dataclass(frozen=True)
class _StaleMarketItem:
    trade_date: date
    reason: str
    data_generation: int | None
    expected_generation: int
    policy_fingerprint: str | None
    expected_policy_fingerprint: str


def _today_shanghai(now_fn: Callable[[], datetime] | None) -> date:
    now = now_fn() if now_fn is not None else datetime.now(SHANGHAI_TZ)
    if now.tzinfo is None or now.utcoffset() is None:
        raise QuantError(
            code=CFG_INVALID,
            message="now_fn() must return a timezone-aware datetime",
            details={"now": repr(now)},
        )
    return now.astimezone(SHANGHAI_TZ).date()


def _read_latest_layer1_evidence(
    store: DataStore,
    scope: QualityScope,
) -> dict[date, _EvidenceRow]:
    """Read validated latest Layer 1 Quality Evidence keyed by ``trade_date``."""
    qlog = store.read_quality_log(layer="layer1", scope=scope, latest_only=True)
    if qlog.empty:
        return {}

    by_date: dict[date, _EvidenceRow] = {}
    trade_dates = qlog["trade_date"].tolist()
    statuses = qlog["status"].tolist()
    generations = (
        qlog["data_generation"].tolist()
        if "data_generation" in qlog.columns
        else [None] * len(trade_dates)
    )
    fingerprints = (
        qlog["policy_fingerprint"].tolist()
        if "policy_fingerprint" in qlog.columns
        else [None] * len(trade_dates)
    )

    for raw_td, raw_status, raw_gen, raw_fp in zip(
        trade_dates, statuses, generations, fingerprints, strict=True
    ):
        td = coerce_optional_date(raw_td)
        if td is None:
            continue
        status = "" if is_null(raw_status) else str(raw_status).strip().lower()
        gen_val = None if (raw_gen is None or is_null(raw_gen)) else int(raw_gen)
        fp_val = None if is_null(raw_fp) else str(raw_fp)
        by_date[td] = _EvidenceRow(
            trade_date=td,
            status=status,
            data_generation=gen_val,
            policy_fingerprint=fp_val,
        )
    return by_date


def _has_valid_exact_evidence(
    store: DataStore,
    *,
    scope: QualityScope,
    trade_date: date,
    evidence_by_date: Mapping[date, _EvidenceRow],
    expected_policy: str,
) -> bool:
    """Return True iff ``trade_date`` has latest same-generation, same-policy pass/warning."""
    rec = evidence_by_date.get(trade_date)
    if rec is None or rec.status not in _ALLOWED_QA_STATUSES:
        return False
    expected_gen = store.current_generation(scope, trade_date)
    return (
        rec.data_generation is not None
        and rec.data_generation == expected_gen
        and rec.policy_fingerprint is not None
        and rec.policy_fingerprint == expected_policy
    )


def _select_blocking_report_uri(blocking_reports: Sequence[QualityReport]) -> str | None:
    """Pick deterministic ``report_uri`` across blocking reports only.

    Order: market dates ascending, then financial_pit dates ascending.
    Pass 1 picks the first non-empty ``report.report_uri`` (summary);
    Pass 2 picks the first non-empty ``check.sample_uri`` in check order;
    returns ``None`` if no real artifact exists. Warning reports are never eligible.
    """
    ordered = sorted(
        (rep for rep in blocking_reports if rep.status == "blocked"),
        key=lambda rep: (0 if rep.scope == "market" else 1, rep.trade_date),
    )
    for rep in ordered:
        if rep.report_uri:
            return rep.report_uri
    for rep in ordered:
        for chk in rep.checks:
            if chk.sample_uri:
                return chk.sample_uri
    return None


def _build_layer1_blocking_error(blocked_reports: Sequence[QualityReport]) -> QuantError:
    ordered = sorted(
        (rep for rep in blocked_reports if rep.status == "blocked"),
        key=lambda rep: (0 if rep.scope == "market" else 1, rep.trade_date),
    )
    assert ordered
    selected_uri = _select_blocking_report_uri(ordered)

    if len(ordered) == 1:
        rep = ordered[0]
        failed_ids = [c.check_id for c in rep.checks if c.severity == "blocker"]
        details: dict[str, Any] = {
            "trade_date": rep.trade_date.isoformat(),
            "scope": rep.scope,
            "blocked_scopes": [rep.scope],
            "blocked_dates": [rep.trade_date.isoformat()],
            "blocker_count": rep.blocker_count,
            "failed_checks": failed_ids,
        }
        if selected_uri is not None:
            details["report_uri"] = selected_uri
        prefix = (
            "Financial PIT Layer 1 quality check blocked"
            if rep.scope == "financial_pit"
            else "Layer 1 quality check blocked"
        )
        return QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"{prefix} for {rep.trade_date.isoformat()}: "
                f"{rep.blocker_count} blocker(s) ({', '.join(failed_ids)})"
            ),
            details=details,
        )

    blocked_scopes = list(dict.fromkeys(rep.scope for rep in ordered))
    blocked_dates = list(dict.fromkeys(rep.trade_date.isoformat() for rep in ordered))
    total_blockers = sum(rep.blocker_count for rep in ordered)
    details = {
        "blocked_scopes": blocked_scopes,
        "blocked_dates": blocked_dates,
        "blocker_count": total_blockers,
    }
    if len(blocked_dates) == 1:
        details["trade_date"] = blocked_dates[0]
    if selected_uri is not None:
        details["report_uri"] = selected_uri

    if len(blocked_dates) == 1:
        msg = (
            f"Layer 1 quality check blocked for {blocked_dates[0]} "
            f"(scopes={', '.join(blocked_scopes)}, blockers={total_blockers})"
        )
    else:
        msg = (
            f"Layer 1 quality check blocked {len(ordered)} check(s) "
            f"(scopes={', '.join(blocked_scopes)}, dates={', '.join(blocked_dates[:5])}, "
            f"blockers={total_blockers})"
        )
    return QuantError(code=DATA_QUALITY_BLOCKER, message=msg, details=details)


def _format_stale_reason(gen_mismatch: bool, policy_mismatch: bool) -> str:
    if gen_mismatch and policy_mismatch:
        return "generation_and_policy_mismatch"
    if gen_mismatch:
        return "generation_mismatch"
    return "policy_mismatch"


class DataReadiness:
    """Unified Data Readiness orchestrator for post-sync QA, explicit checks, and export gates."""

    def __init__(
        self,
        store: DataStore,
        *,
        sources_config: SourcesConfig | None = None,
        resolve_external_context: ExternalContextResolver | None = None,
        now_fn: Callable[[], datetime] | None = None,
        sources_config_path: Path | str | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.store = store
        self.sources_config = sources_config
        self._resolve_external_context = resolve_external_context
        self._now_fn = now_fn
        self._sources_config_path: str | None = (
            str(sources_config_path) if sources_config_path is not None else None
        )
        self._logger: logging.Logger = logger if logger is not None else _DEFAULT_LOGGER

    def _format_recheck_cmd(self, scope: QualityScope, target_date: date | str) -> str:
        date_text = (
            target_date.isoformat() if isinstance(target_date, date) else str(target_date)
        )
        if scope == "financial_pit":
            return f"qw data check --layer 1 --scope financial_pit --date {date_text}"
        cmd = f"qw data check --layer 1 --date {date_text}"
        if self._sources_config_path is not None and self.sources_config is not None:
            cmd += f" --sources-config {self._sources_config_path}"
        return cmd

    def _stage_uris_for_report(self, report: QualityReport) -> list[str]:
        uris: list[str] = []
        qlog_path = self.store.canonical_path("quality_log")
        if qlog_path.is_file():
            uris.append(str(qlog_path))
        if report.report_uri:
            uris.append(report.report_uri)
        for chk in report.checks:
            if chk.sample_uri:
                uris.append(chk.sample_uri)
        return uris

    # ------------------------------------------------------------------
    # 1. Post-sync / post-update automatic Layer 1 orchestration
    # ------------------------------------------------------------------

    def after_sync(
        self,
        report: SyncReport,
        *,
        skip_quality: bool = False,
    ) -> ReadinessResult:
        """Evaluate §2.3 four-class candidates and run required Layer 1 checks under latch."""
        with store_workflow(self.store.root):
            require_identity_coverage(self.store.root, report.start, report.end)
            if skip_quality and modern_scope(self.store.root) is not None:
                block_identity_coverage(self.store.root, reason="modern audit cannot skip quality")
            if skip_quality or report.closed_default_or_mixed_skip:
                return ReadinessResult(
                    reports=(),
                    artifacts=(),
                    market_skip_reason=None,
                    blocking_error=None,
                    operator_guidance=(),
                )

            today_sh = _today_shanghai(self._now_fn)
            identity_scope = modern_scope(self.store.root)
            expected_market_policy = policy_fingerprint(
                "market", self.sources_config, identity_scope=identity_scope
            )
            expected_fin_policy = policy_fingerprint("financial_pit", identity_scope=identity_scope)

            market_evidence: dict[date, _EvidenceRow] | None = None

            def _get_market_evidence() -> dict[date, _EvidenceRow]:
                nonlocal market_evidence
                if market_evidence is None:
                    market_evidence = _read_latest_layer1_evidence(self.store, "market")
                return market_evidence

            market_candidates: list[date] = []
            bumped_effective: set[date] = set()
            guidance: list[str] = []

            if not report.closed_financial_only:
                observed_dates = set(self.store.observed_market_dates())
                bumped_non_cal = set(report.bumped_market_non_calendar_dates)
                bumped_cal_observed = set(report.bumped_market_calendar_dates) & observed_dates
                bumped_effective = bumped_non_cal | bumped_cal_observed

                class1_all = set(report.daily_sessions)
                class2_all = bumped_non_cal
                class3_all = bumped_cal_observed

                class1_eligible = {d for d in class1_all if d <= today_sh}
                class2_eligible = {d for d in class2_all if d <= today_sh}
                class3_eligible = {d for d in class3_all if d <= today_sh}

                class4_eligible: set[date] = set()
                if report.explicit_market_resumed_or_unchanged:
                    range_end = min(report.end, today_sh)
                    window_dates = sorted(
                        d
                        for d in observed_dates
                        if report.start <= d <= range_end and d not in bumped_effective
                    )
                    if window_dates:
                        ev_map = _get_market_evidence()
                        for td in window_dates:
                            if not _has_valid_exact_evidence(
                                self.store,
                                scope="market",
                                trade_date=td,
                                evidence_by_date=ev_map,
                                expected_policy=expected_market_policy,
                            ):
                                class4_eligible.add(td)

                market_candidates = sorted(
                    class1_eligible | class2_eligible | class3_eligible | class4_eligible
                )

                future_affected = sorted(
                    {d for d in (class1_all | class2_all | class3_all) if d > today_sh}
                )
                for future_d in future_affected:
                    guidance.append(
                        f"Deferred future market date {future_d.isoformat()} "
                        f"(> Asia/Shanghai today {today_sh.isoformat()}): "
                        f"run `{self._format_recheck_cmd('market', future_d)}` "
                        f"on or after {future_d.isoformat()}."
                    )

                if report.explicit_market_resumed_or_unchanged and observed_dates:
                    range_end = min(report.end, today_sh)
                    if report.start <= range_end:
                        window_desc = (
                            f"within {report.start.isoformat()}..{range_end.isoformat()}"
                        )
                    else:
                        window_desc = (
                            f"within non-future portion of "
                            f"{report.start.isoformat()}..{report.end.isoformat()}"
                        )
                    guidance.append(
                        "Non-daily retries only recover observed stale/blocked market dates "
                        f"{window_desc}; "
                        "for uncovered stale dates or legacy NULL-generation upgrades, run "
                        f"`{self._format_recheck_cmd('market', '<YYYY-MM-DD>')}` per date "
                        "(or add `--scope financial_pit` for financial scope)."
                    )

            market_skip_reason: Literal["no_market_candidates"] | None = (
                "no_market_candidates" if not market_candidates else None
            )

            # Determine which market candidates actually need a fresh Layer 1 check.
            market_to_run: list[date] = []
            if market_candidates:
                ev_map = _get_market_evidence()
                for td in market_candidates:
                    if td in bumped_effective or not _has_valid_exact_evidence(
                        self.store,
                        scope="market",
                        trade_date=td,
                        evidence_by_date=ev_map,
                        expected_policy=expected_market_policy,
                    ):
                        market_to_run.append(td)

            # Determine whether financial_pit Layer 1 check is required.
            fin_as_of: date | None = None
            run_financial = False
            if report.financial_attempted or report.financial_generation_changed:
                fin_as_of = min(report.end, today_sh)
                if report.financial_generation_changed:
                    run_financial = True
                else:
                    fin_ev = _read_latest_layer1_evidence(self.store, "financial_pit")
                    run_financial = not _has_valid_exact_evidence(
                        self.store,
                        scope="financial_pit",
                        trade_date=fin_as_of,
                        evidence_by_date=fin_ev,
                        expected_policy=expected_fin_policy,
                    )

            # Run all required checks: market dates ascending, then financial_pit.
            # Never stop on a blocked status so both scopes persist logs & samples first.
            reports: list[QualityReport] = []
            if market_to_run or run_financial:
                checker = DataQualityChecker(
                    self.store,
                    sources_config=self.sources_config,
                    now_fn=self._now_fn,
                )
                for td in market_to_run:
                    reports.append(
                        checker.run_layer1(td, raise_on_blocker=False, persist_log=True)
                    )
                if run_financial and fin_as_of is not None:
                    reports.append(
                        checker.check_financial_pit(
                            fin_as_of, raise_on_blocker=False, persist_log=True
                        )
                    )

            blocked_reports = [rep for rep in reports if rep.status == "blocked"]
            blocking_error = (
                _build_layer1_blocking_error(blocked_reports) if blocked_reports else None
            )

            # Option (b) artifact contract:
            # - Successful (incl. warning) after_sync: quality_log only (empty if none ran).
            # - Blocked after_sync: quality_log, summary report_uri, and sample URIs in order.
            artifacts: list[str] = []
            seen_uris: set[str] = set()

            def _add_uri(uri: str | None) -> None:
                if uri and uri not in seen_uris:
                    seen_uris.add(uri)
                    artifacts.append(uri)

            if reports:
                qlog_path = self.store.canonical_path("quality_log")
                if qlog_path.is_file():
                    _add_uri(str(qlog_path))
                if blocking_error is not None:
                    for rep in reports:
                        _add_uri(rep.report_uri)
                        for chk in rep.checks:
                            _add_uri(chk.sample_uri)

            dedup_guidance = tuple(dict.fromkeys(guidance))
            return ReadinessResult(
                reports=tuple(reports),
                artifacts=tuple(artifacts),
                market_skip_reason=market_skip_reason,
                blocking_error=blocking_error,
                operator_guidance=dedup_guidance,
            )

    # ------------------------------------------------------------------
    # 2. Explicit check orchestration (Layers 1/2/3, lazy external context)
    # ------------------------------------------------------------------

    def check(
        self,
        trade_date: date,
        *,
        scope: CheckScope = "market",
        layer: CheckLayer = "all",
        on_artifacts_written: ArtifactsWrittenCallback | None = None,
    ) -> ReadinessResult:
        """Run explicit Layer 1/2/3 quality checks with stage artifact handoff."""
        if scope not in _VALID_CHECK_SCOPES:
            raise QuantError(
                code=CFG_INVALID,
                message=f"unsupported quality check scope: {scope!r}",
                details={"scope": scope, "valid_scopes": sorted(_VALID_CHECK_SCOPES)},
            )
        if layer not in _VALID_CHECK_LAYERS:
            raise QuantError(
                code=CFG_INVALID,
                message=f"unsupported quality check layer: {layer!r}",
                details={"layer": layer, "valid_layers": sorted(_VALID_CHECK_LAYERS)},
            )
        if scope == "financial_pit" and layer not in ("1", "all"):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    "financial_pit scope only supports Layer 1 quality checks "
                    f"(got --layer {layer})"
                ),
                details={"scope": scope, "layer": layer},
            )

        with store_workflow(self.store.root):
            require_identity_coverage(self.store.root, trade_date)
            if scope in ("market", "all"):
                require_market_dependencies(self.store, trade_date, trade_date)
            reports: list[QualityReport] = []
            all_artifacts: list[str] = []
            seen_artifacts: set[str] = set()

            def _emit_stage_artifacts(uris: Sequence[str]) -> None:
                new_uris: list[str] = []
                for uri in uris:
                    if uri and uri not in seen_artifacts:
                        seen_artifacts.add(uri)
                        all_artifacts.append(uri)
                        new_uris.append(uri)
                if new_uris and on_artifacts_written is not None:
                    on_artifacts_written(tuple(new_uris))

            # Layer 1 (local only; never calls resolve_external_context)
            if layer in ("1", "all"):
                l1_checker = DataQualityChecker(
                    self.store,
                    sources_config=self.sources_config,
                    now_fn=self._now_fn,
                )
                l1_reports: list[QualityReport] = []
                if scope in ("market", "all"):
                    l1_market = l1_checker.run_layer1(
                        trade_date, raise_on_blocker=False, persist_log=True
                    )
                    reports.append(l1_market)
                    l1_reports.append(l1_market)
                    _emit_stage_artifacts(self._stage_uris_for_report(l1_market))
                if scope in ("financial_pit", "all"):
                    l1_fin = l1_checker.check_financial_pit(
                        trade_date, raise_on_blocker=False, persist_log=True
                    )
                    reports.append(l1_fin)
                    l1_reports.append(l1_fin)
                    _emit_stage_artifacts(self._stage_uris_for_report(l1_fin))

                blocked_l1 = [rep for rep in l1_reports if rep.status == "blocked"]
                if blocked_l1:
                    return ReadinessResult(
                        reports=tuple(reports),
                        artifacts=tuple(all_artifacts),
                        market_skip_reason=None,
                        blocking_error=_build_layer1_blocking_error(blocked_l1),
                    )

            # External Layers 2 / 3 (market scope only; lazy single resolution)
            if scope in ("market", "all") and layer in ("2", "3", "all"):
                ext_checker: DataQualityChecker | None = None

                def _get_external_checker() -> DataQualityChecker:
                    nonlocal ext_checker
                    if ext_checker is not None:
                        return ext_checker
                    ext_cfg: SourcesConfig | None
                    ext_sources: Mapping[str, DataSource]
                    if self._resolve_external_context is not None:
                        ext_cfg, ext_sources = self._resolve_external_context()
                    else:
                        ext_cfg, ext_sources = self.sources_config, {}
                    ext_checker = DataQualityChecker(
                        self.store,
                        sources=ext_sources,
                        sources_config=ext_cfg,
                        now_fn=self._now_fn,
                    )
                    return ext_checker

                if layer in ("2", "all"):
                    checker = _get_external_checker()
                    try:
                        l2 = checker.run_layer2(
                            trade_date, raise_on_mismatch=True, persist_log=True
                        )
                    except QuantError as exc:
                        if exc.code == DATA_SPOT_MISMATCH:
                            stage_uris: list[str] = []
                            qlog_path = self.store.canonical_path("quality_log")
                            if qlog_path.is_file():
                                stage_uris.append(str(qlog_path))
                            err_uri = exc.details.get("report_uri")
                            if isinstance(err_uri, str) and err_uri:
                                stage_uris.append(err_uri)
                            _emit_stage_artifacts(stage_uris)
                            return ReadinessResult(
                                reports=tuple(reports),
                                artifacts=tuple(all_artifacts),
                                market_skip_reason=None,
                                blocking_error=exc,
                            )
                        raise

                    reports.append(l2)
                    _emit_stage_artifacts(self._stage_uris_for_report(l2))
                    if l2.status == "blocked":
                        l2_details: dict[str, Any] = {
                            "trade_date": trade_date.isoformat(),
                            "blocker_count": l2.blocker_count,
                        }
                        l2_uri = _select_blocking_report_uri([l2])
                        if l2_uri is not None:
                            l2_details["report_uri"] = l2_uri
                        return ReadinessResult(
                            reports=tuple(reports),
                            artifacts=tuple(all_artifacts),
                            market_skip_reason=None,
                            blocking_error=QuantError(
                                code=DATA_QUALITY_BLOCKER,
                                message=(
                                    f"Layer 2 quality check blocked for {trade_date.isoformat()}: "
                                    f"{l2.blocker_count} blocker(s)"
                                ),
                                details=l2_details,
                            ),
                        )

                if layer in ("3", "all"):
                    checker = _get_external_checker()
                    l3 = checker.run_layer3(trade_date, persist_log=True)
                    reports.append(l3)
                    _emit_stage_artifacts(self._stage_uris_for_report(l3))

            return ReadinessResult(
                reports=tuple(reports),
                artifacts=tuple(all_artifacts),
                market_skip_reason=None,
                blocking_error=None,
            )

    # ------------------------------------------------------------------
    # 3. Read-only dual export gates (market + financial_pit)
    # ------------------------------------------------------------------

    def require_export(self, request: ExportReadiness) -> None:
        """Evaluate Quality Evidence for enabled export scopes without running QA or writing."""
        require_identity_coverage(self.store.root, *request.market_dates, request.financial_as_of)
        if not request.require_qa_passed and modern_scope(self.store.root) is not None:
            block_identity_coverage(self.store.root, reason="modern audit cannot bypass QA")
        market_dates = tuple(sorted(set(request.market_dates)))
        check_market = len(market_dates) > 0
        check_financial = request.financial_as_of is not None
        if not check_market and not check_financial:
            return

        with store_workflow(self.store.root):
            # Full-store generation registry preflight before any evidence selection or bypass.
            self.store.validate_generation_registry()

            if check_market:
                self._require_market_export(
                    market_dates,
                    require_qa_passed=request.require_qa_passed,
                )
            if request.financial_as_of is not None:
                self._require_financial_export(
                    request.financial_as_of,
                    require_qa_passed=request.require_qa_passed,
                )

    def _require_market_export(
        self,
        market_dates: tuple[date, ...],
        *,
        require_qa_passed: bool,
    ) -> None:
        expected_policy = policy_fingerprint(
            "market", self.sources_config, identity_scope=modern_scope(self.store.root)
        )
        evidence_by_date = _read_latest_layer1_evidence(self.store, "market")

        blocked_dates: list[date] = []
        invalid_dates: list[tuple[date, str]] = []
        missing_dates: list[date] = []
        stale_items: list[_StaleMarketItem] = []

        for td in market_dates:
            rec = evidence_by_date.get(td)
            if rec is None:
                missing_dates.append(td)
            elif rec.status == "blocked":
                blocked_dates.append(td)
            elif rec.status not in _ALLOWED_QA_STATUSES:
                invalid_dates.append((td, rec.status))
            else:
                expected_gen = self.store.current_generation("market", td)
                gen_mismatch = (
                    rec.data_generation is None or rec.data_generation != expected_gen
                )
                policy_mismatch = (
                    rec.policy_fingerprint is None
                    or rec.policy_fingerprint != expected_policy
                )
                if gen_mismatch or policy_mismatch:
                    stale_items.append(
                        _StaleMarketItem(
                            trade_date=td,
                            reason=_format_stale_reason(gen_mismatch, policy_mismatch),
                            data_generation=rec.data_generation,
                            expected_generation=expected_gen,
                            policy_fingerprint=rec.policy_fingerprint,
                            expected_policy_fingerprint=expected_policy,
                        )
                    )

        if blocked_dates:
            sample = [d.isoformat() for d in blocked_dates[:_MAX_SAMPLE_DATES]]
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"refusing Qlib export: Layer 1 quality status is 'blocked' for "
                    f"{len(blocked_dates)} open session(s) (samples: {', '.join(sample[:5])})"
                ),
                details={
                    "blocked_count": len(blocked_dates),
                    "sample_blocked_dates": sample,
                    "recheck_command": self._format_recheck_cmd("market", blocked_dates[0]),
                },
            )

        if invalid_dates:
            sample_invalid = [
                f"{d.isoformat()}:{st}" for d, st in invalid_dates[:_MAX_SAMPLE_DATES]
            ]
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"refusing Qlib export: unexpected Layer 1 quality status for "
                    f"{len(invalid_dates)} open session(s) "
                    f"(samples: {', '.join(sample_invalid[:5])})"
                ),
                details={
                    "invalid_count": len(invalid_dates),
                    "sample_invalid_dates": sample_invalid,
                    "recheck_command": self._format_recheck_cmd("market", invalid_dates[0][0]),
                },
            )

        if not missing_dates and not stale_items:
            return

        details: dict[str, Any] = {}
        msg_parts: list[str] = []
        first_recheck_date: date | None = None

        if missing_dates:
            sample_missing = [d.isoformat() for d in missing_dates[:_MAX_SAMPLE_DATES]]
            details["missing_count"] = len(missing_dates)
            details["sample_missing_dates"] = sample_missing
            msg_parts.append(
                f"missing Layer 1 quality_log record for {len(missing_dates)} open session(s) "
                f"(samples: {', '.join(sample_missing[:5])})"
            )
            first_recheck_date = missing_dates[0]

        if stale_items:
            sample_stale = [
                item.trade_date.isoformat() for item in stale_items[:_MAX_SAMPLE_DATES]
            ]
            reasons = sorted({item.reason for item in stale_items})
            first_stale = stale_items[0]
            details["stale_count"] = len(stale_items)
            details["sample_stale_dates"] = sample_stale
            details["stale_reasons"] = reasons
            details["expected_policy_fingerprint"] = expected_policy
            details["sample_stale_details"] = [
                {
                    "trade_date": item.trade_date.isoformat(),
                    "reason": item.reason,
                    "data_generation": item.data_generation,
                    "expected_generation": item.expected_generation,
                    "policy_fingerprint": item.policy_fingerprint,
                    "expected_policy_fingerprint": item.expected_policy_fingerprint,
                }
                for item in stale_items[:_MAX_SAMPLE_DATES]
            ]
            msg_parts.append(
                f"stale Layer 1 quality_log record for {len(stale_items)} open session(s) "
                f"(reasons={', '.join(reasons)}; samples: {', '.join(sample_stale[:5])}; "
                f"first={first_stale.trade_date.isoformat()} "
                f"gen={first_stale.data_generation} expected_gen={first_stale.expected_generation} "
                f"policy={first_stale.policy_fingerprint} "
                f"expected_policy={first_stale.expected_policy_fingerprint})"
            )
            if first_recheck_date is None or first_stale.trade_date < first_recheck_date:
                first_recheck_date = first_stale.trade_date

        assert first_recheck_date is not None
        recheck_cmd = self._format_recheck_cmd("market", first_recheck_date)
        details["recheck_command"] = recheck_cmd
        summary = "; ".join(msg_parts)

        if require_qa_passed:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"refusing Qlib export: {summary}; "
                    f"run `{recheck_cmd}` or pass --allow-unverified"
                ),
                details=details,
            )

        self._logger.warning(
            "Exporting Qlib directory with require_qa_passed=False (--allow-unverified): "
            "%s (re-verify with `%s`)",
            summary,
            recheck_cmd,
        )

    def _require_financial_export(
        self,
        effective_as_of: date,
        *,
        require_qa_passed: bool,
    ) -> None:
        expected_policy = policy_fingerprint(
            "financial_pit", identity_scope=modern_scope(self.store.root)
        )
        expected_gen = self.store.current_generation("financial_pit", effective_as_of)
        evidence_by_date = _read_latest_layer1_evidence(self.store, "financial_pit")
        recheck_cmd = self._format_recheck_cmd("financial_pit", effective_as_of)

        eligible_dates = [td for td in evidence_by_date if td <= effective_as_of]
        if not eligible_dates:
            details: dict[str, Any] = {
                "scope": "financial_pit",
                "trade_date": effective_as_of.isoformat(),
                "status": None,
                "effective_as_of": effective_as_of.isoformat(),
                "missing_count": 1,
                "sample_missing_dates": [effective_as_of.isoformat()],
                "expected_generation": expected_gen,
                "expected_policy_fingerprint": expected_policy,
                "recheck_command": recheck_cmd,
            }
            if require_qa_passed:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        "refusing Qlib export: missing Layer 1 quality_log record for "
                        f"scope='financial_pit' on or before {effective_as_of.isoformat()}; "
                        f"run `{recheck_cmd}` or pass --allow-unverified"
                    ),
                    details=details,
                )
            self._logger.warning(
                "Exporting Qlib financial directory with require_qa_passed=False "
                "(--allow-unverified): missing Layer 1 quality_log record for "
                "scope='financial_pit' on or before %s (re-verify with `%s`)",
                effective_as_of.isoformat(),
                recheck_cmd,
            )
            return

        selected_date = max(eligible_dates)
        selected = evidence_by_date[selected_date]

        if selected.status == "blocked":
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    "refusing Qlib export: financial_pit Layer 1 quality status is 'blocked' "
                    f"for {selected_date.isoformat()} "
                    f"(effective_as_of={effective_as_of.isoformat()})"
                ),
                details={
                    "scope": "financial_pit",
                    "trade_date": selected_date.isoformat(),
                    "status": "blocked",
                    "effective_as_of": effective_as_of.isoformat(),
                    "blocked_count": 1,
                    "sample_blocked_dates": [selected_date.isoformat()],
                    "recheck_command": recheck_cmd,
                },
            )

        if selected.status not in _ALLOWED_QA_STATUSES:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    "refusing Qlib export: unexpected Layer 1 quality status for "
                    f"scope='financial_pit' on {selected_date.isoformat()}: "
                    f"{selected.status!r}"
                ),
                details={
                    "scope": "financial_pit",
                    "trade_date": selected_date.isoformat(),
                    "status": selected.status,
                    "effective_as_of": effective_as_of.isoformat(),
                    "invalid_count": 1,
                    "sample_invalid_dates": [f"{selected_date.isoformat()}:{selected.status}"],
                    "recheck_command": recheck_cmd,
                },
            )

        gen_mismatch = (
            selected.data_generation is None or selected.data_generation != expected_gen
        )
        policy_mismatch = (
            selected.policy_fingerprint is None
            or selected.policy_fingerprint != expected_policy
        )
        stale_reason: str | None = None
        if gen_mismatch or policy_mismatch:
            stale_reason = _format_stale_reason(gen_mismatch, policy_mismatch)
        elif selected_date < effective_as_of and self.store.financial_window_has_unchecked_rows(
            selected_date, effective_as_of
        ):
            stale_reason = "uncovered_financial_window"

        if stale_reason is None:
            return

        stale_details: dict[str, Any] = {
            "scope": "financial_pit",
            "trade_date": selected_date.isoformat(),
            "status": selected.status,
            "effective_as_of": effective_as_of.isoformat(),
            "stale_count": 1,
            "sample_stale_dates": [selected_date.isoformat()],
            "reason": stale_reason,
            "data_generation": selected.data_generation,
            "expected_generation": expected_gen,
            "policy_fingerprint": selected.policy_fingerprint,
            "expected_policy_fingerprint": expected_policy,
            "recheck_command": recheck_cmd,
        }
        stale_desc = (
            f"stale Layer 1 quality_log record for scope='financial_pit' "
            f"(evidence_date={selected_date.isoformat()}, "
            f"effective_as_of={effective_as_of.isoformat()}, reason={stale_reason}, "
            f"gen={selected.data_generation}, expected_gen={expected_gen}, "
            f"policy={selected.policy_fingerprint}, expected_policy={expected_policy})"
        )
        if require_qa_passed:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"refusing Qlib export: {stale_desc}; "
                    f"run `{recheck_cmd}` or pass --allow-unverified"
                ),
                details=stale_details,
            )

        self._logger.warning(
            "Exporting Qlib financial directory with require_qa_passed=False "
            "(--allow-unverified): %s (re-verify with `%s`)",
            stale_desc,
            recheck_cmd,
        )


__all__ = [
    "ArtifactsWrittenCallback",
    "CheckLayer",
    "CheckScope",
    "DataReadiness",
    "ExportReadiness",
    "ExternalContextResolver",
    "ReadinessResult",
]
