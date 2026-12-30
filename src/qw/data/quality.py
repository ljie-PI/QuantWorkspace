"""Three-layer data quality checks and quality_log persistence (p1 §3.1, ADR-0003)."""

from __future__ import annotations

import logging
import math
import os
import uuid
from bisect import bisect_left, bisect_right
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Literal, get_args

import duckdb
import pandas as pd

from qw.core.config import QualityThresholdsConfig, SourcesConfig
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    DATA_SPOT_MISMATCH,
    SOURCE_AUTH_FAILED,
    SOURCE_DATA_NOT_READY,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import (
    AvailabilityBasis,
    FinancialMetricKind,
    QualityCheckItem,
    QualityLayer,
    QualityLogRecord,
    QualityReport,
    QualityScope,
    QualityStatus,
    normalize_instrument_id,
)
from qw.core.run_log import SHANGHAI_TZ
from qw.data._canonical_io import store_workflow
from qw.data._stock_identity import (
    modern_scope,
    require_identity_coverage,
    require_market_dependencies,
)
from qw.data.financial_pit_policy import INVALID_FINANCIAL_UPDATE_FLAG_SQL
from qw.data.quality_evidence import policy_fingerprint as compute_policy_fingerprint
from qw.data.sources.base import DataSource
from qw.data.store import TRADED_DAILY_BAR_SQL, DataStore

logger = logging.getLogger(__name__)

_FLOAT_REL_EPS = 1e-12
_FLOAT_ABS_EPS = 1e-9
_ADJ_REFERENCE_REL_TOL = 0.001
_PRICE_TICK_CNY = 0.01
_BALANCE_SHEET_IDENTITY_REL_TOL = 0.01
_VALID_FINANCIAL_METRIC_KINDS: tuple[str, ...] = tuple(get_args(FinancialMetricKind))
_DEFAULT_VERIFY_SOURCES: tuple[str, ...] = ("akshare",)
_LAYER1_VIEWS: tuple[str, ...] = (
    "daily",
    "adj_factor",
    "dividend",
    "trade_cal",
    "stk_limit",
    "suspend",
    "stock_basic",
)
_FALLBACK_ELIGIBLE_ERROR_CODES: frozenset[str] = frozenset(
    {
        SOURCE_UNSUPPORTED,
        SOURCE_AUTH_FAILED,
        SOURCE_RATE_LIMITED,
        SOURCE_DATA_NOT_READY,
    }
)

CheckSeverity = Literal["blocker", "warning", "pass"]


def market_adj_ratio_matches(rf: float, rpx: float, *, ordinary: bool = False) -> bool:
    limit = _ADJ_REFERENCE_REL_TOL + _FLOAT_REL_EPS
    return (
        all(math.isfinite(r) and r > 0 for r in (rf, rpx))
        and abs(rf - rpx) / rpx <= limit
        and (not ordinary or abs(rf - 1) <= limit)
    )


def _xbse_normal_limits(reference: float) -> tuple[float, float]:
    price = Decimal(str(reference))
    tick = Decimal("0.01")
    rounded = price.quantize(tick, rounding=ROUND_HALF_UP)
    down = min(rounded - tick, (price * Decimal("0.7")).quantize(tick, rounding=ROUND_HALF_UP))
    up = max(rounded + tick, (price * Decimal("1.3")).quantize(tick, rounding=ROUND_HALF_UP))
    return float(max(tick, down)), float(up)


Layer3CloseStatus = Literal["consistent", "mismatch", "fallback_unavailable"]
Layer3AdjRatioStatus = Literal[
    "consistent",
    "mismatch",
    "primary_adj_missing",
    "unsupported_by_fallback",
    "fallback_missing_symbol",
    "fallback_unavailable",
]
Layer3Conclusion = Literal["verified_consistent", "mismatch_detected", "needs_manual_review"]


@dataclass(frozen=True)
class AdjRatioComparison:
    """Base-period-invariant comparison of adjacent-day adjustment ratios ``adj[t]/adj[t-1]``."""

    primary_ratio: float | None
    verify_ratio: float | None
    rel_diff: float | None
    is_consistent: bool
    reason: str


@dataclass(frozen=True)
class _PendingLayer1Check:
    """In-memory Layer 1 check result materialized to CSV after DuckDB connection closes."""

    check_id: str
    severity: CheckSeverity
    message: str
    affected_count: int = 0
    sample_df: pd.DataFrame | None = None
    sample_filename: str | None = None


@dataclass
class _Layer3FallbackCache:
    """Per-run cache for Layer 3 fallback lookups across anomalous symbols."""

    daily_by_date: dict[tuple[str, date], pd.DataFrame | None] = field(default_factory=dict)
    adj_by_date: dict[tuple[str, date], pd.DataFrame | None] = field(default_factory=dict)
    adj_unsupported: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class _FallbackAdjLookup:
    """Outcome of querying fallback providers for ``(adj[t-1], adj[t])``."""

    source: str | None
    adj_prev: float | None
    adj_curr: float | None
    outcome: Literal["found", "missing_symbol", "unsupported", "unavailable"]


def compare_adj_ratios(
    primary_adj_prev: float,
    primary_adj_curr: float,
    verify_adj_prev: float,
    verify_adj_curr: float,
    *,
    rel_tol: float = 0.005,
) -> AdjRatioComparison:
    """Compare ``adj[t] / adj[t-1]`` across two providers independent of base-period scaling."""
    parsed = tuple(
        _to_finite_float(v)
        for v in (primary_adj_prev, primary_adj_curr, verify_adj_prev, verify_adj_curr)
    )
    if any(v is None or v <= 0.0 for v in parsed):
        return AdjRatioComparison(
            primary_ratio=None,
            verify_ratio=None,
            rel_diff=None,
            is_consistent=False,
            reason="non_positive_or_non_finite_adj_factor",
        )

    p_prev, p_curr, v_prev, v_curr = (
        float(primary_adj_prev),
        float(primary_adj_curr),
        float(verify_adj_prev),
        float(verify_adj_curr),
    )
    primary_ratio = p_curr / p_prev
    verify_ratio = v_curr / v_prev
    rel_diff = abs(primary_ratio - verify_ratio) / verify_ratio
    is_consistent = rel_diff <= rel_tol + _FLOAT_REL_EPS
    return AdjRatioComparison(
        primary_ratio=primary_ratio,
        verify_ratio=verify_ratio,
        rel_diff=rel_diff,
        is_consistent=is_consistent,
        reason="consistent" if is_consistent else "adj_ratio_mismatch",
    )


def _default_now() -> datetime:
    return datetime.now(SHANGHAI_TZ)


def compute_availability(
    trade_date: date,
    checked_at: datetime,
) -> tuple[datetime, AvailabilityBasis]:
    """Compute ``(available_at, availability_basis)`` for ``quality_log.parquet`` (p1 §3.1).

    - Same-day live incremental (``checked_at`` local date ``== trade_date``):
      ``available_at = max(checked_at, trade_date 15:00:00+08:00)``, ``basis = "observed"``.
    - Historical backfill (``checked_at`` local date ``> trade_date``):
      ``available_at = trade_date 16:30:00+08:00``, ``basis = "estimated"``.
    - Future ``trade_date > checked_at`` local date or naive ``checked_at`` raises ``CFG_INVALID``.
    """
    if isinstance(trade_date, datetime):
        raise QuantError(
            code=CFG_INVALID,
            message=f"trade_date must be datetime.date, not datetime: {trade_date!r}",
            details={"trade_date": repr(trade_date)},
        )
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        raise QuantError(
            code=CFG_INVALID,
            message="checked_at must be a timezone-aware datetime",
            details={"checked_at": repr(checked_at)},
        )

    checked_sh = checked_at.astimezone(SHANGHAI_TZ)
    checked_local_date = checked_sh.date()

    if trade_date > checked_local_date:
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"trade_date {trade_date.isoformat()} is in the future relative to "
                f"checked_at date {checked_local_date.isoformat()} (Asia/Shanghai)"
            ),
            details={
                "trade_date": trade_date.isoformat(),
                "checked_at": checked_sh.isoformat(),
            },
        )

    if checked_local_date == trade_date:
        market_close = datetime(
            trade_date.year,
            trade_date.month,
            trade_date.day,
            15,
            0,
            0,
            tzinfo=SHANGHAI_TZ,
        )
        return max(checked_sh, market_close), "observed"

    estimated_avail = datetime(
        trade_date.year,
        trade_date.month,
        trade_date.day,
        16,
        30,
        0,
        tzinfo=SHANGHAI_TZ,
    )
    return estimated_avail, "estimated"


def _atomic_write_text(text: str, target: Path) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".tmp-{target.name}-{uuid.uuid4().hex[:8]}")
    try:
        with tmp.open("w", encoding="utf-8", newline="") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    except BaseException:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise
    return target


def _atomic_write_csv(df: pd.DataFrame, target: Path) -> Path:
    return _atomic_write_text(df.to_csv(index=False), target)


def _to_finite_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        fval = float(val)
    except (TypeError, ValueError):
        return None
    return fval if math.isfinite(fval) else None


def _safe_normalize_instrument_id(value: Any) -> str | None:
    if value is None:
        return None
    try:
        na_flag = pd.isna(value)
        if isinstance(na_flag, bool) and na_flag:
            return None
    except (TypeError, ValueError):
        pass
    try:
        return normalize_instrument_id(str(value))
    except ValueError:
        return None


def _coerce_row_date(value: Any) -> date | None:
    if value is None:
        return None
    try:
        na_flag = pd.isna(value)
        if isinstance(na_flag, bool) and na_flag:
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if len(text) == 8 and text.isdigit():
            try:
                return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
            except ValueError:
                return None
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    return None


def _filter_df_by_trade_date(df: pd.DataFrame, target_date: date) -> pd.DataFrame:
    if "trade_date" not in df.columns or df.empty:
        return df
    coerced = [_coerce_row_date(v) for v in df["trade_date"].tolist()]
    return df.loc[[d == target_date for d in coerced]].copy()


def _normalize_df_instrument_ids(
    df: pd.DataFrame, *, provider_name: str
) -> tuple[pd.DataFrame, int]:
    """Normalize ``instrument_id`` column, logging and returning count of dropped bad rows."""
    working = df.copy()
    raw_ids = working["instrument_id"].tolist()
    normalized = [_safe_normalize_instrument_id(v) for v in raw_ids]
    dropped = sum(1 for v in normalized if v is None)
    if dropped > 0:
        logger.warning(
            "Dropped %d row(s) with unparseable instrument_id from provider %r",
            dropped,
            provider_name,
        )
    working["instrument_id"] = normalized
    working = working.dropna(subset=["instrument_id"])
    return working, dropped


def _summarize_checks(checks: list[QualityCheckItem]) -> tuple[QualityStatus, int, int]:
    blocker_count = sum(1 for item in checks if item.severity == "blocker")
    warning_count = sum(1 for item in checks if item.severity == "warning")
    status: QualityStatus
    if blocker_count > 0:
        status = "blocked"
    elif warning_count > 0:
        status = "warning"
    else:
        status = "pass"
    return status, blocker_count, warning_count


class DataQualityChecker:
    """Three-layer data quality engine backed by DuckDB views and ``quality_log.parquet``."""

    def __init__(
        self,
        store: DataStore,
        *,
        sources: Mapping[str, DataSource] | None = None,
        sources_config: SourcesConfig | None = None,
        artifacts_dir: Path | None = None,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self.store = store
        self.sources: dict[str, DataSource] = dict(sources) if sources is not None else {}
        self.sources_config = sources_config
        self.thresholds: QualityThresholdsConfig = (
            sources_config.quality if sources_config is not None else QualityThresholdsConfig()
        )
        self.artifacts_dir: Path = (
            Path(artifacts_dir) if artifacts_dir is not None else (store.root / "quality_reports")
        )
        self._now_fn: Callable[[], datetime] = now_fn or _default_now

    def _build_report_and_persist(
        self,
        *,
        trade_date: date,
        layer: QualityLayer,
        checks: list[QualityCheckItem],
        report_uri: str | None,
        persist_log: bool,
        scope: QualityScope = "market",
        data_generation: int | None = None,
        policy_fingerprint: str | None = None,
        verified: bool | None = None,
    ) -> QualityReport:
        checked_at = self._now_fn()
        available_at, availability_basis = compute_availability(trade_date, checked_at)
        checked_sh = checked_at.astimezone(SHANGHAI_TZ)
        status, blocker_count, warning_count = _summarize_checks(checks)

        report = QualityReport(
            trade_date=trade_date,
            layer=layer,
            scope=scope,
            status=status,
            checked_at=checked_sh,
            available_at=available_at,
            availability_basis=availability_basis,
            checks=checks,
            blocker_count=blocker_count,
            warning_count=warning_count,
            report_uri=report_uri,
            verified=verified,
        )
        if persist_log:
            log_record = QualityLogRecord(
                trade_date=trade_date,
                layer=layer,
                scope=scope,
                status=status,
                blocker_count=blocker_count,
                warning_count=warning_count,
                checked_at=checked_sh,
                available_at=available_at,
                availability_basis=availability_basis,
                report_uri=report_uri,
                data_generation=data_generation,
                policy_fingerprint=policy_fingerprint,
            )
            self.store.append_quality_log(log_record)
        return report

    def _materialize_layer1_checks(
        self,
        pending_checks: Sequence[_PendingLayer1Check],
        trade_date: date,
        *,
        scope: QualityScope = "market",
    ) -> tuple[list[QualityCheckItem], str | None]:
        """Write per-check and consolidated CSVs after DuckDB connection is closed."""
        items: list[QualityCheckItem] = []
        written_files: dict[str, Path] = {}
        consolidated_frames: list[pd.DataFrame] = []

        for pending in pending_checks:
            sample_uri: str | None = None
            if (
                pending.sample_df is not None
                and not pending.sample_df.empty
                and pending.sample_filename is not None
            ):
                if pending.sample_filename not in written_files:
                    tagged = pending.sample_df.copy()
                    if scope == "market":
                        if "severity" not in tagged:
                            tagged["severity"] = (
                                "BLOCK" if pending.severity == "blocker" else "WARN"
                            )
                        if "reason" not in tagged:
                            tagged["reason"] = pending.message
                        if "rule" not in tagged:
                            tagged["rule"] = pending.check_id
                    written_files[pending.sample_filename] = _atomic_write_csv(
                        tagged, self.artifacts_dir / pending.sample_filename
                    )
                    if "check_id" not in tagged:
                        tagged.insert(0, "check_id", pending.check_id)
                    consolidated_frames.append(tagged)
                sample_uri = str(written_files[pending.sample_filename])

            items.append(
                QualityCheckItem(
                    check_id=pending.check_id,
                    layer="layer1",
                    severity=pending.severity,
                    message=pending.message,
                    affected_count=pending.affected_count,
                    sample_uri=sample_uri,
                )
            )

        report_uri: str | None = None
        if consolidated_frames:
            combined = pd.concat(consolidated_frames, ignore_index=True)
            prefix = "layer1_anomalies" if scope == "market" else "layer1_financial_pit_anomalies"
            consolidated_path = _atomic_write_csv(
                combined,
                self.artifacts_dir / f"{prefix}_{trade_date:%Y%m%d}.csv",
            )
            report_uri = str(consolidated_path)

        return items, report_uri

    # ------------------------------------------------------------------
    # Layer 1: Single-source full-market DuckDB hard quality checks
    # ------------------------------------------------------------------

    def _layer1_check_daily_and_calendar(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> tuple[list[_PendingLayer1Check], int, bool]:
        row = con.execute(
            "SELECT COUNT(*), COUNT(DISTINCT instrument_id) FROM daily WHERE trade_date = ?",
            [trade_date],
        ).fetchone()
        total_rows = int(row[0]) if row is not None else 0
        distinct_stocks = int(row[1]) if row is not None else 0

        pending: list[_PendingLayer1Check] = []
        if total_rows == 0:
            pending.append(
                _PendingLayer1Check(
                    check_id="layer1_daily_non_empty",
                    severity="blocker",
                    message=f"no canonical daily rows found for {trade_date.isoformat()}",
                )
            )
        else:
            pending.append(
                _PendingLayer1Check(
                    check_id="layer1_daily_non_empty",
                    severity="pass",
                    message=(
                        f"found {total_rows} daily rows ({distinct_stocks} distinct instruments) "
                        f"for {trade_date.isoformat()}"
                    ),
                )
            )

        cal_total_row = con.execute("SELECT COUNT(*) FROM trade_cal").fetchone()
        has_trade_cal = bool(cal_total_row is not None and int(cal_total_row[0]) > 0)
        if has_trade_cal:
            cal_day_row = con.execute(
                "SELECT BOOL_OR(is_open) FROM trade_cal WHERE trade_date = ?",
                [trade_date],
            ).fetchone()
            if cal_day_row is not None and cal_day_row[0] is not None and not bool(cal_day_row[0]):
                date_tag = trade_date.strftime("%Y%m%d")
                if total_rows > 0:
                    cal_df = pd.DataFrame(
                        [
                            {
                                "trade_date": trade_date,
                                "instrument_id": "",
                                "row_count": total_rows,
                                "reason": "bars_present_on_closed_non_trading_day",
                            }
                        ]
                    )
                    pending.append(
                        _PendingLayer1Check(
                            check_id="layer1_trade_cal_open",
                            severity="blocker",
                            message=(
                                f"{trade_date.isoformat()} is marked closed (is_open=FALSE) in "
                                f"trade_cal, but canonical daily contains {total_rows} row(s)"
                            ),
                            affected_count=total_rows,
                            sample_df=cal_df,
                            sample_filename=f"layer1_trade_cal_open_{date_tag}.csv",
                        )
                    )
                else:
                    pending.append(
                        _PendingLayer1Check(
                            check_id="layer1_trade_cal_open",
                            severity="warning",
                            message=(
                                f"{trade_date.isoformat()} is marked closed (is_open=FALSE) "
                                "in trade_cal"
                            ),
                        )
                    )

        return pending, distinct_stocks, has_trade_cal

    def _layer1_check_ohlc_order(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            """
            SELECT
                trade_date,
                instrument_id,
                open,
                high,
                low,
                close,
                volume_shares,
                turnover_cny,
                source,
                'ohlc_order_or_non_finite' AS reason
            FROM daily
            WHERE trade_date = ?
              AND (
                  open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL
                  OR NOT isfinite(open) OR NOT isfinite(high)
                  OR NOT isfinite(low) OR NOT isfinite(close)
                  OR low <= 0
                  OR high < GREATEST(open, close)
                  OR low > LEAST(open, close)
              )
            ORDER BY instrument_id
            """,
            [trade_date],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_ohlc_order",
                severity="pass",
                message=(
                    "all daily bars satisfy "
                    "high >= max(open,close) >= min(open,close) >= low > 0"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_ohlc_order",
            severity="blocker",
            message=(
                f"{len(bad_df)} row(s) violated OHLC price order or finiteness "
                f"on {trade_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=f"layer1_ohlc_order_{trade_date.strftime('%Y%m%d')}.csv",
        )

    def _layer1_check_avg_price_unit(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> list[_PendingLayer1Check]:
        candidates = con.execute(
            """
            WITH bars AS (
                SELECT *,
                       turnover_cny / NULLIF(volume_shares, 0) AS avg_price,
                       CASE
                           WHEN NOT COALESCE(
                               isfinite(open) AND isfinite(high) AND isfinite(low)
                               AND isfinite(close) AND low > 0
                               AND high >= GREATEST(open, close) AND low <= LEAST(open, close),
                               false
                           ) THEN 'invalid_ohlc'
                           WHEN volume_shares IS NULL OR volume_shares < 0
                               THEN 'negative_or_null_volume'
                           WHEN turnover_cny IS NULL OR NOT isfinite(turnover_cny)
                                OR turnover_cny < 0 THEN 'negative_or_non_finite_turnover'
                           WHEN (volume_shares = 0) <> (turnover_cny = 0)
                               THEN 'inconsistent_zero_volume_or_turnover'
                           WHEN volume_shares = 0 THEN 'zero_activity'
                           WHEN NOT isfinite(avg_price)
                               OR avg_price NOT BETWEEN low * 0.99 AND high * 1.01
                               THEN 'avg_price_outside_low_high_band'
                       END AS reason
                FROM daily WHERE trade_date = ?
            )
            SELECT d.*, split_part(d.instrument_id, ':', 1) AS market,
                   d.low * 0.99 AS normal_low, d.high * 1.01 AS normal_high,
                   l.down_limit, l.up_limit, s.suspend_type
            FROM bars d
            LEFT JOIN stk_limit l USING (instrument_id, trade_date)
            LEFT JOIN suspend s USING (instrument_id, trade_date)
            WHERE d.reason IS NOT NULL
            ORDER BY d.instrument_id
            """,
            [trade_date],
        ).fetchdf()

        rows: list[dict[Hashable, Any]] = []
        for row in candidates.to_dict(orient="records"):
            rule = "avg_price_unit"
            severity = "BLOCK"
            reason = row["reason"]
            if reason == "zero_activity":
                if str(row["suspend_type"]).strip().upper() in {
                    "S",
                    "SUSPEND",
                    "SUSPENDED",
                    "停牌",
                }:
                    continue
                reason = "zero_activity_without_suspension_evidence"
            elif reason == "avg_price_outside_low_high_band":
                avg = row["avg_price"]
                low, high = row["low"], row["high"]
                down, up = row["down_limit"], row["up_limit"]
                if not math.isfinite(avg) or avg <= 0:
                    reason = "invalid_avg_price"
                elif any(
                    low * 0.90 <= adjusted <= high * 1.10
                    for scale in (10, 100, 1000)
                    for adjusted in (avg / scale, avg * scale)
                ):
                    reason = "unit_scale_mismatch"
                elif row["market"] == "XBSE":
                    ref = _to_finite_float(row["pre_close"])
                    if ref is None or ref <= 0 or not (0 < down <= low <= high <= up < 99999.0):
                        reason = "invalid_or_missing_price_limits"
                    elif (down, up) != _xbse_normal_limits(ref):
                        reason = "invalid_or_missing_price_limits"
                    elif not down <= avg <= up:
                        reason = "avg_price_outside_price_limits"
                    else:
                        severity = "WARN"
                        rule = "block_trade_avg_price_deviation"
                        reason = "xbse_avg_price_outside_ohlc_within_valid_limits"
            rows.append({**row, "severity": severity, "rule": rule, "reason": reason})

        return self._market_row_checks(
            trade_date,
            "layer1_avg_price_unit",
            rows,
            pass_message="all traded bars satisfy the average-price unit check",
        )

    @staticmethod
    def _market_row_checks(
        trade_date: date,
        check_id: str,
        rows: list[dict[Hashable, Any]],
        *,
        pass_message: str,
        boundary_check_id: str | None = None,
    ) -> list[_PendingLayer1Check]:
        if not rows:
            return [_PendingLayer1Check(check_id, "pass", pass_message)]
        sample = pd.DataFrame(rows)
        sample["check_id"] = check_id
        if boundary_check_id is not None:
            sample.loc[
                sample["reason"] == "missing_prior_day_history_for_ex_div_check", "check_id"
            ] = boundary_check_id
        filename = f"{check_id}_{trade_date:%Y%m%d}.csv"
        result: list[_PendingLayer1Check] = []
        groups: tuple[tuple[CheckSeverity, str], ...] = (("blocker", "BLOCK"), ("warning", "WARN"))
        for severity, label in groups:
            issues = sample.loc[sample["severity"] == label, "rule"]
            if boundary_check_id and severity == "warning":
                boundary = issues == "missing_prior_day_history_for_ex_div_check"
                if boundary.any():
                    result.append(
                        _PendingLayer1Check(
                            boundary_check_id,
                            severity,
                            f"prior traded history is unavailable on {trade_date.isoformat()}",
                            int(boundary.sum()),
                            sample,
                            filename,
                        )
                    )
                issues = issues[~boundary]
            if not issues.empty:
                details = ", ".join(
                    f"{rule}={count}" for rule, count in issues.value_counts().items()
                )
                result.append(
                    _PendingLayer1Check(
                        check_id,
                        severity,
                        f"{details} on {trade_date.isoformat()}",
                        len(issues),
                        sample,
                        filename,
                    )
                )
        return result

    def _layer1_check_coverage_drop(
        self,
        con: duckdb.DuckDBPyConnection,
        trade_date: date,
        *,
        current_count: int,
        has_trade_cal: bool,
    ) -> list[_PendingLayer1Check]:
        pending: list[_PendingLayer1Check] = []
        missing_open_dates: list[date] = []

        if has_trade_cal:
            prior_df = con.execute(
                """
                WITH open_prior_cte AS (
                    SELECT DISTINCT trade_date
                    FROM trade_cal
                    WHERE is_open = TRUE AND trade_date < ?
                    ORDER BY trade_date DESC
                    LIMIT 5
                ),
                daily_counts_cte AS (
                    SELECT trade_date, COUNT(DISTINCT instrument_id) AS stock_count
                    FROM daily
                    WHERE trade_date < ?
                    GROUP BY trade_date
                )
                SELECT
                    o.trade_date,
                    COALESCE(d.stock_count, 0) AS stock_count
                FROM open_prior_cte o
                LEFT JOIN daily_counts_cte d ON o.trade_date = d.trade_date
                ORDER BY o.trade_date DESC
                """,
                [trade_date, trade_date],
            ).fetchdf()

            populated_counts: list[int] = []
            for row in prior_df.to_dict(orient="records"):
                cnt = int(row["stock_count"])
                row_d = _coerce_row_date(row["trade_date"])
                if cnt > 0:
                    populated_counts.append(cnt)
                elif row_d is not None:
                    missing_open_dates.append(row_d)

            # Surface gaps only when at least one prior open session is already populated
            # (so the very first day of a backfill with a pre-loaded trade_cal does not false-warn).
            if missing_open_dates and populated_counts:
                missing_sorted = sorted(missing_open_dates)
                miss_df = pd.DataFrame(
                    [
                        {
                            "trade_date": d,
                            "instrument_id": "",
                            "reason": "missing_prior_open_session_daily",
                        }
                        for d in missing_sorted
                    ]
                )
                pending.append(
                    _PendingLayer1Check(
                        check_id="layer1_prior_open_session_missing",
                        severity="warning",
                        message=(
                            f"{len(missing_sorted)} of trailing 5 prior open trading session(s) "
                            f"had no daily rows: {', '.join(d.isoformat() for d in missing_sorted)}"
                        ),
                        affected_count=len(missing_sorted),
                        sample_df=miss_df,
                        sample_filename=(
                            f"layer1_prior_open_session_missing_{trade_date.strftime('%Y%m%d')}.csv"
                        ),
                    )
                )
            prior_counts = populated_counts
        else:
            prior_df = con.execute(
                """
                SELECT trade_date, COUNT(DISTINCT instrument_id) AS stock_count
                FROM daily
                WHERE trade_date < ?
                GROUP BY trade_date
                ORDER BY trade_date DESC
                LIMIT 5
                """,
                [trade_date],
            ).fetchdf()
            prior_counts = [int(v) for v in prior_df["stock_count"].tolist() if int(v) > 0]

        if not prior_counts:
            pending.append(
                _PendingLayer1Check(
                    check_id="layer1_coverage_drop",
                    severity="pass",
                    message=(
                        f"coverage drop check skipped (0 populated prior trading days available; "
                        f"current={current_count})"
                    ),
                )
            )
            return pending

        prior_mean = sum(prior_counts) / len(prior_counts)
        drop_ratio = (prior_mean - current_count) / prior_mean
        threshold = self.thresholds.coverage_drop_threshold
        if drop_ratio <= threshold + _FLOAT_REL_EPS:
            pending.append(
                _PendingLayer1Check(
                    check_id="layer1_coverage_drop",
                    severity="pass",
                    message=(
                        f"coverage ok: current={current_count}, "
                        f"trailing_{len(prior_counts)}d_mean={prior_mean:.2f}, "
                        f"drop={drop_ratio:.4%} <= {threshold:.2%}"
                    ),
                )
            )
            return pending

        anomaly_df = pd.DataFrame(
            [
                {
                    "trade_date": trade_date,
                    "instrument_id": "",
                    "current_count": current_count,
                    "prior_days_used": len(prior_counts),
                    "prior_mean": round(prior_mean, 4),
                    "drop_ratio": round(drop_ratio, 6),
                    "threshold": threshold,
                    "reason": "coverage_drop_exceeded",
                }
            ]
        )
        pending.append(
            _PendingLayer1Check(
                check_id="layer1_coverage_drop",
                severity="blocker",
                message=(
                    f"active stock coverage dropped {drop_ratio:.2%} "
                    f"(current={current_count} vs trailing {len(prior_counts)}d mean "
                    f"{prior_mean:.2f}, threshold={threshold:.2%})"
                ),
                affected_count=max(1, int(round(prior_mean - current_count))),
                sample_df=anomaly_df,
                sample_filename=f"layer1_coverage_drop_{trade_date.strftime('%Y%m%d')}.csv",
            )
        )
        return pending

    def _layer1_check_pk_unique(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            """
            SELECT 'daily' AS dataset, trade_date, instrument_id, COUNT(*) AS row_count,
                   'duplicate_primary_key' AS reason
            FROM daily
            WHERE trade_date = ?
              AND instrument_id IS NOT NULL
              AND TRIM(instrument_id) <> ''
            GROUP BY trade_date, instrument_id
            HAVING COUNT(*) > 1
            UNION ALL
            SELECT 'daily' AS dataset, trade_date, COALESCE(instrument_id, '') AS instrument_id,
                   1 AS row_count, 'null_or_blank_primary_key' AS reason
            FROM daily
            WHERE trade_date = ?
              AND (instrument_id IS NULL OR TRIM(instrument_id) = '')
            UNION ALL
            SELECT 'adj_factor' AS dataset, trade_date, instrument_id, COUNT(*) AS row_count,
                   'duplicate_primary_key' AS reason
            FROM adj_factor
            WHERE trade_date = ?
              AND instrument_id IS NOT NULL
              AND TRIM(instrument_id) <> ''
            GROUP BY trade_date, instrument_id
            HAVING COUNT(*) > 1
            UNION ALL
            SELECT 'adj_factor' AS dataset, trade_date,
                   COALESCE(instrument_id, '') AS instrument_id,
                   1 AS row_count, 'null_or_blank_primary_key' AS reason
            FROM adj_factor
            WHERE trade_date = ?
              AND (instrument_id IS NULL OR TRIM(instrument_id) = '')
            ORDER BY dataset, reason, instrument_id
            """,
            [trade_date, trade_date, trade_date, trade_date],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_pk_unique",
                severity="pass",
                message=(
                    "primary key (instrument_id, trade_date) is unique and non-null "
                    "in daily and adj_factor"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_pk_unique",
            severity="blocker",
            message=(
                f"{len(bad_df)} duplicate or null/blank (instrument_id, trade_date) key(s) "
                f"found on {trade_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=f"layer1_pk_unique_{trade_date.strftime('%Y%m%d')}.csv",
        )

    def _layer1_check_ex_dividend_consistency(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> list[_PendingLayer1Check]:
        transitions = con.execute(
            f"""
            WITH params AS (SELECT CAST(? AS DATE) AS target, ? AS adj_tolerance),
            event_rows AS (
                SELECT instrument_id, ex_date, COUNT(*) AS event_count,
                    STRING_AGG(CAST(end_date AS VARCHAR), ',' ORDER BY end_date) AS event_periods,
                    SUM(COALESCE(cash_div_per_share, 0)) AS cash_div_per_share,
                    SUM(COALESCE(bonus_ratio, 0)) AS bonus_ratio,
                    BOOL_OR(physical_copies > 1) AS duplicate_dividend_key,
                    BOOL_OR(
                        (cash_div_per_share IS NOT NULL AND NOT isfinite(cash_div_per_share))
                        OR (bonus_ratio IS NOT NULL AND NOT isfinite(bonus_ratio))
                        OR COALESCE(cash_div_per_share, 0) < 0
                        OR COALESCE(bonus_ratio, 0) < 0
                    ) AS has_invalid_div
                FROM (
                    SELECT *, COUNT(*) OVER (PARTITION BY instrument_id, end_date, ex_date)
                        AS physical_copies
                    FROM dividend, params WHERE ex_date <= target
                ) GROUP BY instrument_id, ex_date
            ),
            today_bars AS (
                SELECT d.instrument_id, d.pre_close, d.volume_shares,
                       d.volume_shares = 0 AND d.turnover_cny = 0 AND
                       UPPER(s.suspend_type) IN
                           ('S', 'SUSPEND', 'SUSPENDED', '停牌') AS suspended_ref
                FROM daily d LEFT JOIN suspend s USING (instrument_id, trade_date)
                CROSS JOIN params WHERE d.trade_date = target
            ),
            candidates AS (
                SELECT target AS trade_date, instrument_id, t.pre_close,
                       COALESCE(e.event_count, 0) AS event_count, e.event_periods,
                       COALESCE(t.volume_shares > 0 OR t.suspended_ref, false)
                           AS has_event_reference,
                       e.cash_div_per_share, e.bonus_ratio, e.has_invalid_div,
                       e.duplicate_dividend_key
                FROM today_bars t FULL JOIN (
                    SELECT event_rows.* FROM event_rows, params WHERE ex_date = target
                ) e USING (instrument_id)
                CROSS JOIN params
                WHERE e.event_count IS NOT NULL OR t.volume_shares > 0
            ),
            calendar_states AS (
                SELECT trade_date, BOOL_OR(is_open) AS is_open FROM trade_cal GROUP BY trade_date
            ),
            prior_bars AS (
                SELECT d.instrument_id, d.trade_date, d.close
                FROM daily d LEFT JOIN calendar_states c USING (trade_date) CROSS JOIN params
                WHERE d.trade_date < target AND c.is_open IS NOT FALSE AND ({TRADED_DAILY_BAR_SQL})
            ),
            anchors AS (
                SELECT t.*, p.trade_date AS prev_daily_date, p.close AS prev_close
                FROM candidates t ASOF LEFT JOIN prior_bars p
                  ON t.instrument_id = p.instrument_id AND t.trade_date > p.trade_date
            ),
            open_days AS (
                SELECT trade_date FROM calendar_states, params WHERE is_open AND trade_date < target
                UNION SELECT DISTINCT d.trade_date
                FROM daily d LEFT JOIN calendar_states c USING (trade_date) CROSS JOIN params
                WHERE d.trade_date < target AND c.is_open IS NOT FALSE
            ),
            gap_days AS (
                SELECT p.instrument_id, o.trade_date
                FROM anchors p JOIN open_days o ON o.trade_date > p.prev_daily_date
            ),
            gap_factors AS (
                SELECT g.instrument_id, MAX(a.trade_date) AS last_gap_factor_date,
                       MIN(a.adj_factor) AS min_gap_factor, MAX(a.adj_factor) AS max_gap_factor,
                       COUNT(*) FILTER (
                           WHERE a.adj_factor IS NULL OR NOT isfinite(a.adj_factor)
                                 OR a.adj_factor <= 0
                       ) AS invalid_gap_factors
                FROM gap_days g LEFT JOIN adj_factor a USING (instrument_id, trade_date)
                GROUP BY g.instrument_id
            ),
            extra_gap_factors AS (
                SELECT p.instrument_id,
                       LIST(STRUCT_PACK(day := a.trade_date, factor := a.adj_factor)
                            ORDER BY a.trade_date) AS gap_series,
                       COUNT(*) FILTER (
                           WHERE NOT isfinite(a.adj_factor) OR a.adj_factor IS NULL
                                 OR a.adj_factor <= 0
                                 OR ABS(a.adj_factor / NULLIF(prev.adj_factor, 0) - 1)
                                     > adj_tolerance
                       ) AS changed_gap_factors
                FROM anchors p JOIN adj_factor a
                  ON a.instrument_id = p.instrument_id
                     AND a.trade_date > p.prev_daily_date AND a.trade_date < p.trade_date
                LEFT JOIN adj_factor prev
                  ON prev.instrument_id = p.instrument_id AND prev.trade_date = p.prev_daily_date
                LEFT JOIN calendar_states c ON a.trade_date = c.trade_date
                CROSS JOIN params
                WHERE c.is_open IS NOT FALSE
                GROUP BY p.instrument_id
            ),
            gap_events AS (
                SELECT p.instrument_id, MIN(e.ex_date) AS first_gap_ex_date,
                       LIST(STRUCT_PACK(
                           trade_date := e.ex_date,
                           pre_close := d.pre_close, adj_curr := a.adj_factor,
                           event_count := e.event_count,
                           cash_div_per_share := e.cash_div_per_share,
                           bonus_ratio := e.bonus_ratio,
                           duplicate_dividend_key := e.duplicate_dividend_key,
                           has_invalid_div := e.has_invalid_div,
                           has_event_reference := COALESCE(
                               c.is_open IS NOT FALSE AND d.volume_shares = 0 AND d.turnover_cny = 0
                               AND UPPER(s.suspend_type) IN ('S', 'SUSPEND', 'SUSPENDED', '停牌'),
                               false
                           )
                       ) ORDER BY e.ex_date) AS suspended_events
                FROM anchors p JOIN event_rows e
                  ON p.instrument_id = e.instrument_id
                 AND e.ex_date > p.prev_daily_date AND e.ex_date < p.trade_date
                LEFT JOIN daily d
                  ON d.instrument_id = e.instrument_id AND d.trade_date = e.ex_date
                LEFT JOIN suspend s
                  ON s.instrument_id = e.instrument_id AND s.trade_date = e.ex_date
                LEFT JOIN adj_factor a
                  ON a.instrument_id = e.instrument_id AND a.trade_date = e.ex_date
                LEFT JOIN calendar_states c ON c.trade_date = e.ex_date
                GROUP BY p.instrument_id
            )
            SELECT d.*, s.list_date, p.trade_date AS prev_adj_date, p.adj_factor AS adj_prev,
                   a.adj_factor AS adj_curr, g.last_gap_factor_date, g.min_gap_factor,
                   g.max_gap_factor, COALESCE(g.invalid_gap_factors, 0) AS invalid_gap_factors,
                   COALESCE(x.changed_gap_factors, 0) AS changed_gap_factors, x.gap_series,
                   e.first_gap_ex_date, e.suspended_events
            FROM anchors d
            LEFT JOIN stock_basic s ON s.instrument_id = d.instrument_id
            LEFT JOIN adj_factor p
              ON p.instrument_id = d.instrument_id AND p.trade_date = d.prev_daily_date
            LEFT JOIN adj_factor a
              ON a.instrument_id = d.instrument_id AND a.trade_date = d.trade_date
            LEFT JOIN gap_factors g ON g.instrument_id = d.instrument_id
            LEFT JOIN extra_gap_factors x ON x.instrument_id = d.instrument_id
            LEFT JOIN gap_events e ON e.instrument_id = d.instrument_id
            ORDER BY d.instrument_id
            """,
            [trade_date, _ADJ_REFERENCE_REL_TOL + _FLOAT_REL_EPS],
        ).fetchdf()

        tol = self.thresholds.adj_ratio_rel_tol
        rows: list[dict[Hashable, Any]] = []
        for row in transitions.to_dict(orient="records"):
            finding = self._classify_adj_transition(row, tol)
            if finding is not None:
                severity, reason = finding
                row["severity"] = severity
                row["reason"] = reason
                row["rule"] = (
                    "non_standard_ex_dividend" if reason == "no_ex_right_adjustment" else reason
                )
                row.pop("gap_series", None)
                row.pop("suspended_events", None)
                rows.append(row)
        return self._market_row_checks(
            trade_date,
            "layer1_ex_dividend_consistency",
            rows,
            pass_message="covered factor and reference-price transitions agree",
            boundary_check_id="layer1_ex_dividend_missing_history",
        )

    @staticmethod
    def _classify_adj_transition(row: dict[Hashable, Any], tol: float) -> tuple[str, str] | None:
        has_event = row["event_count"] > 0
        cash = _to_finite_float(row["cash_div_per_share"]) if has_event else 0.0
        bonus = _to_finite_float(row["bonus_ratio"]) if has_event else 0.0
        ft = _to_finite_float(row["adj_curr"])
        fs = _to_finite_float(row["adj_prev"])
        pre_close = _to_finite_float(row["pre_close"])
        close = _to_finite_float(row["prev_close"])
        prev_day = _coerce_row_date(row["prev_daily_date"])
        if has_event and row["duplicate_dividend_key"]:
            return "BLOCK", "duplicate_dividend_key"
        if cash is None or bonus is None or (has_event and row["has_invalid_div"]):
            return "BLOCK", "invalid_dividend_values"
        if has_event and not row["has_event_reference"]:
            return "BLOCK", "missing_or_invalid_pre_close"
        if ft is None or ft <= 0:
            return "BLOCK", "missing_or_invalid_ex_date_adj_factor"
        if (
            not has_event
            and prev_day is None
            and _coerce_row_date(row["list_date"]) == _coerce_row_date(row["trade_date"])
            and pd.isna(row["pre_close"])
        ):
            return None
        if pre_close is None or pre_close <= 0:
            return "BLOCK", "missing_or_invalid_pre_close"
        if prev_day is None:
            if has_event:
                return "WARN", "missing_prior_day_history_for_ex_div_check"
            return None
        if fs is None or fs <= 0:
            return "BLOCK", "missing_prev_day_adj_factor"
        if close is None or close <= 0:
            return "BLOCK", "invalid_prev_close"
        if row["invalid_gap_factors"] > 0:
            return "BLOCK", "missing_or_invalid_intervening_factor"
        if _coerce_row_date(row["first_gap_ex_date"]) is not None:
            events_by_date = {event["trade_date"]: event for event in row["suspended_events"]}
            seen: set[date] = set()
            for gap in row["gap_series"] if row["gap_series"] is not None else ():
                gap_day = gap["day"]
                factor = _to_finite_float(gap["factor"])
                if factor is None or factor <= 0:
                    return "BLOCK", "missing_or_invalid_intervening_factor"
                if event := events_by_date.get(gap_day):
                    event_result = DataQualityChecker._classify_adj_transition(
                        {
                            **row,
                            **event,
                            "adj_prev": fs,
                            "prev_close": close,
                            "first_gap_ex_date": None,
                            "invalid_gap_factors": 0,
                            "changed_gap_factors": 0,
                        },
                        tol,
                    )
                    reference = _to_finite_float(event["pre_close"])
                    if reference is None or (
                        event_result is not None and event_result[0] == "BLOCK"
                    ):
                        return "BLOCK", "intervening_ex_dividend_event"
                    fs, close = factor, reference
                    row["suspended_ex_reference_date"] = gap_day
                    seen.add(gap_day)
                elif not market_adj_ratio_matches(factor / fs, 1.0, ordinary=True):
                    return "BLOCK", "intervening_factor_change"
            if seen != events_by_date.keys():
                return "BLOCK", "intervening_ex_dividend_event"
        elif row["changed_gap_factors"] > 0:
            return "BLOCK", "intervening_factor_change"

        if cash >= close:
            return "BLOCK", "prev_close_le_cash_div_per_share"
        rf = ft / fs
        rpx = close / pre_close
        rstd = ((1 + bonus) * close) / (close - cash)
        row["actual_ratio"], row["reference_ratio"], row["theoretical_ratio"] = rf, rpx, rstd
        if not all(math.isfinite(r) and r > 0 for r in (rf, rpx, rstd)):
            return "BLOCK", "invalid_adjustment_ratio"
        row["rel_diff"] = abs(rf - rstd) / rstd
        row["reference_rel_diff"] = abs(rf - rpx) / rpx

        reference_tol = _ADJ_REFERENCE_REL_TOL + _FLOAT_REL_EPS
        reference_agrees = market_adj_ratio_matches(rf, rpx)
        factor_near_one = abs(rf - 1) <= reference_tol
        reference_near_one = abs(rpx - 1) <= reference_tol
        in_dilution_range = 1 - reference_tol <= rf <= rstd * (1 + tol) + _FLOAT_REL_EPS

        implied_ref = close / rf
        tick_rounded = math.isfinite(implied_ref) and (
            (Decimal(str(close)) * Decimal(str(fs)) / Decimal(str(ft))).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            == Decimal(str(pre_close))
        )
        if (
            has_event
            and rstd > 1 + _FLOAT_REL_EPS
            and (
                pre_close - close > _PRICE_TICK_CNY / 2 + _FLOAT_ABS_EPS
                or (
                    rf < 1 - _FLOAT_REL_EPS
                    and implied_ref - close > _PRICE_TICK_CNY / 2 + _FLOAT_ABS_EPS
                )
            )
        ):
            return "BLOCK", "reverse_ex_dividend_adjustment"
        if cash > 0:
            price_dec = Decimal(str(close))
            cash_dec = Decimal(str(cash))
            cash_absorbed = (price_dec - cash_dec).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            ) == price_dec
            if not cash_absorbed:
                if not reference_agrees:
                    return "BLOCK", "factor_reference_conflict"
                cash_floor = close / (close - 0.85 * cash)
                row["cash_ratio_floor"] = cash_floor
                if (
                    min(rf, rpx) <= 1 + _FLOAT_REL_EPS
                    or min(rf, rpx) / cash_floor < 1 - reference_tol
                ):
                    return "BLOCK", "cash_adjustment_below_floor"
        if not reference_agrees and (
            not has_event or not tick_rounded or (factor_near_one and not reference_near_one)
        ):
            return "BLOCK", "factor_reference_conflict"
        if not has_event:
            if not factor_near_one:
                return "BLOCK", "unexplained_adjustment_without_event"
            return None
        both_near_one = factor_near_one and reference_near_one and reference_agrees
        if bonus > 0 and cash == 0 and both_near_one:
            if in_dilution_range:
                return "WARN", "no_ex_right_adjustment"
            return "BLOCK", "adj_ratio_outside_dilution_range"
        if cash > 0 and bonus > 0 and both_near_one:
            return "BLOCK", "missing_ex_dividend_adjustment"
        if row["rel_diff"] <= tol + _FLOAT_REL_EPS:
            return None
        if in_dilution_range and reference_agrees:
            return "WARN", "non_standard_ex_dividend"
        return "BLOCK", "adj_ratio_outside_dilution_range"

    def _availability_datasets(self) -> tuple[str, ...]:
        """Datasets whose sync checkpoints surface availability warnings in Layer 1."""
        tracked: tuple[str, ...] = ("stk_limit", "suspend")
        if self.sources_config is None:
            return tracked
        return tuple(ds for ds in tracked if ds in self.sources_config.datasets)

    def _layer1_check_dataset_availability(
        self, trade_date: date, active_instrument_count: int
    ) -> list[_PendingLayer1Check]:
        """Surface skipped/failed checkpoint availability for configured limit/suspend tables.

        Completion with zero rows is legitimate (e.g. no suspended stocks on a trade date) and
        must not emit a warning; absent rows alone are never interpreted as suspension.
        """
        pending: list[_PendingLayer1Check] = []
        date_tag = trade_date.strftime("%Y%m%d")
        for dataset in self._availability_datasets():
            cp = self.store.get_checkpoint(dataset, trade_date.isoformat())
            if cp is None:
                continue
            check_id = f"layer1_{dataset}_availability"
            if cp.status in ("skipped", "failed"):
                reason = cp.note or cp.status
                sample_df = pd.DataFrame(
                    [
                        {
                            "trade_date": trade_date,
                            "dataset": dataset,
                            "status": cp.status,
                            "checkpoint_key": cp.checkpoint_key,
                            "reason": reason,
                            "active_instrument_count": active_instrument_count,
                        }
                    ]
                )
                pending.append(
                    _PendingLayer1Check(
                        check_id=check_id,
                        severity="warning",
                        message=(
                            f"{dataset} checkpoint for {trade_date.isoformat()} is "
                            f"{cp.status!r}: {reason} (active daily instruments="
                            f"{active_instrument_count}); limit/suspend data may be "
                            "incomplete or unavailable"
                        ),
                        affected_count=active_instrument_count,
                        sample_df=sample_df,
                        sample_filename=f"layer1_{dataset}_availability_{date_tag}.csv",
                    )
                )
            elif cp.status == "completed":
                pending.append(
                    _PendingLayer1Check(
                        check_id=check_id,
                        severity="pass",
                        message=(
                            f"{dataset} checkpoint completed for {trade_date.isoformat()} "
                            f"(source={cp.source}, row_count={cp.row_count}, "
                            f"active daily instruments={active_instrument_count})"
                        ),
                    )
                )
        return pending

    def run_layer1(
        self,
        trade_date: date,
        *,
        raise_on_blocker: bool = False,
        persist_log: bool = True,
    ) -> QualityReport:
        """Run Layer 1 single-source full-market DuckDB hard quality checks."""
        # Validate clock / date availability upfront before touching disk artifacts.
        compute_availability(trade_date, self._now_fn())

        with store_workflow(self.store.root):
            require_identity_coverage(self.store.root, trade_date)
            require_market_dependencies(self.store, trade_date, trade_date)
            data_gen: int | None = None
            policy_fp: str | None = None
            if persist_log:
                data_gen = self.store.current_generation("market", trade_date)
                policy_fp = compute_policy_fingerprint(
                    "market", self.sources_config, identity_scope=modern_scope(self.store.root)
                )

            self.store.refresh_views(list(_LAYER1_VIEWS))

            pending: list[_PendingLayer1Check] = []
            with self.store.duckdb_connection() as con:
                daily_cal_checks, distinct_stocks, has_trade_cal = (
                    self._layer1_check_daily_and_calendar(con, trade_date)
                )
                pending.extend(daily_cal_checks)
                pending.append(self._layer1_check_ohlc_order(con, trade_date))
                pending.extend(self._layer1_check_avg_price_unit(con, trade_date))
                pending.extend(
                    self._layer1_check_coverage_drop(
                        con,
                        trade_date,
                        current_count=distinct_stocks,
                        has_trade_cal=has_trade_cal,
                    )
                )
                pending.append(self._layer1_check_pk_unique(con, trade_date))
                pending.extend(self._layer1_check_ex_dividend_consistency(con, trade_date))

            pending.extend(self._layer1_check_dataset_availability(trade_date, distinct_stocks))

            # Write CSV artifacts strictly after closing the DuckDB connection.
            checks, report_uri = self._materialize_layer1_checks(pending, trade_date)

            report = self._build_report_and_persist(
                trade_date=trade_date,
                layer="layer1",
                checks=checks,
                report_uri=report_uri,
                persist_log=persist_log,
                data_generation=data_gen,
                policy_fingerprint=policy_fp,
            )

        if raise_on_blocker and report.status == "blocked":
            failed_ids = [c.check_id for c in report.checks if c.severity == "blocker"]
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"Layer 1 quality check blocked for {trade_date.isoformat()}: "
                    f"{report.blocker_count} blocker(s) ({', '.join(failed_ids)})"
                ),
                details={
                    "trade_date": trade_date.isoformat(),
                    "blocker_count": report.blocker_count,
                    "failed_checks": failed_ids,
                    "report_uri": report_uri,
                },
            )

        return report

    # ------------------------------------------------------------------
    # Layer 1 (scope="financial_pit"): Financial PIT DuckDB quality checks
    # ------------------------------------------------------------------

    def _fin_pit_check_ann_date_order(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            """
            SELECT
                instrument_id,
                report_period_end,
                report_period,
                ann_date,
                update_flag,
                field,
                source,
                CASE
                    WHEN ann_date IS NULL THEN 'null_ann_date'
                    ELSE 'ann_date_before_report_period_end'
                END AS reason
            FROM financial_pit
            WHERE (
                   ann_date IS NULL
                   AND (report_period_end IS NULL OR report_period_end <= ?)
               )
               OR (
                   ann_date <= ?
                   AND ann_date < report_period_end
               )
            ORDER BY instrument_id, report_period, field, ann_date, update_flag
            """,
            [as_of_date, as_of_date],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_ann_date_order",
                severity="pass",
                message=(
                    f"all financial_pit rows (ann_date <= {as_of_date.isoformat()}) "
                    "satisfy ann_date >= report_period_end"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_ann_date_order",
            severity="blocker",
            message=(
                f"{len(bad_df)} financial_pit row(s) had null ann_date or "
                f"ann_date < report_period_end as of {as_of_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=(
                f"layer1_financial_pit_ann_date_order_{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_report_period(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            """
            SELECT
                instrument_id,
                report_period_end,
                report_period,
                ann_date,
                update_flag,
                field,
                source,
                'invalid_or_mismatched_report_period' AS reason
            FROM financial_pit
            WHERE ann_date <= ?
              AND (
                  report_period IS NULL
                  OR report_period_end IS NULL
                  OR (report_period % 100) NOT IN (1, 2, 3, 4)
                  OR NOT (
                      (
                          EXTRACT(MONTH FROM report_period_end) = 3
                          AND EXTRACT(DAY FROM report_period_end) = 31
                          AND report_period
                              = CAST(EXTRACT(YEAR FROM report_period_end) AS INTEGER) * 100 + 1
                      )
                      OR (
                          EXTRACT(MONTH FROM report_period_end) = 6
                          AND EXTRACT(DAY FROM report_period_end) = 30
                          AND report_period
                              = CAST(EXTRACT(YEAR FROM report_period_end) AS INTEGER) * 100 + 2
                      )
                      OR (
                          EXTRACT(MONTH FROM report_period_end) = 9
                          AND EXTRACT(DAY FROM report_period_end) = 30
                          AND report_period
                              = CAST(EXTRACT(YEAR FROM report_period_end) AS INTEGER) * 100 + 3
                      )
                      OR (
                          EXTRACT(MONTH FROM report_period_end) = 12
                          AND EXTRACT(DAY FROM report_period_end) = 31
                          AND report_period
                              = CAST(EXTRACT(YEAR FROM report_period_end) AS INTEGER) * 100 + 4
                      )
                  )
              )
            ORDER BY instrument_id, report_period, field, ann_date, update_flag
            """,
            [as_of_date],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_report_period",
                severity="pass",
                message=(
                    f"all financial_pit rows (ann_date <= {as_of_date.isoformat()}) "
                    "have valid YYYY0Q report_period matching report_period_end"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_report_period",
            severity="blocker",
            message=(
                f"{len(bad_df)} financial_pit row(s) had invalid report_period quarter code "
                f"or mismatch with report_period_end as of {as_of_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=(
                f"layer1_financial_pit_report_period_{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_finite_value(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            """
            SELECT
                instrument_id,
                report_period_end,
                report_period,
                ann_date,
                update_flag,
                field,
                value,
                source,
                'non_finite_or_null_value' AS reason
            FROM financial_pit
            WHERE ann_date <= ?
              AND (value IS NULL OR NOT isfinite(value))
            ORDER BY instrument_id, report_period, field, ann_date, update_flag
            """,
            [as_of_date],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_finite_value",
                severity="pass",
                message=(
                    f"all financial_pit rows (ann_date <= {as_of_date.isoformat()}) "
                    "have finite numeric values"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_finite_value",
            severity="blocker",
            message=(
                f"{len(bad_df)} financial_pit row(s) had null or non-finite (NaN/Inf) value "
                f"as of {as_of_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=(
                f"layer1_financial_pit_finite_value_{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_metric_kind(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        placeholders = ", ".join("?" for _ in _VALID_FINANCIAL_METRIC_KINDS)
        bad_df = con.execute(
            f"""
            SELECT
                instrument_id,
                report_period_end,
                report_period,
                ann_date,
                update_flag,
                field,
                metric_kind,
                source,
                'unknown_metric_kind' AS reason
            FROM financial_pit
            WHERE ann_date <= ?
              AND (metric_kind IS NULL OR metric_kind NOT IN ({placeholders}))
            ORDER BY instrument_id, report_period, field, ann_date, update_flag
            """,
            [as_of_date, *_VALID_FINANCIAL_METRIC_KINDS],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_metric_kind",
                severity="pass",
                message=(
                    f"all financial_pit rows (ann_date <= {as_of_date.isoformat()}) "
                    "have recognized metric_kind values"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_metric_kind",
            severity="blocker",
            message=(
                f"{len(bad_df)} financial_pit row(s) had unknown metric_kind "
                f"as of {as_of_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=(
                f"layer1_financial_pit_metric_kind_{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_total_assets_positive(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            """
            SELECT
                instrument_id,
                report_period_end,
                report_period,
                ann_date,
                update_flag,
                field,
                value,
                source,
                'non_positive_total_assets' AS reason
            FROM financial_pit
            WHERE ann_date <= ?
              AND field = 'total_assets'
              AND value IS NOT NULL
              AND isfinite(value)
              AND value <= 0
            ORDER BY instrument_id, report_period, ann_date, update_flag
            """,
            [as_of_date],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_total_assets_positive",
                severity="pass",
                message=(
                    f"all total_assets rows (ann_date <= {as_of_date.isoformat()}) "
                    "are strictly positive"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_total_assets_positive",
            severity="blocker",
            message=(
                f"{len(bad_df)} financial_pit total_assets row(s) had value <= 0 "
                f"as of {as_of_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=(
                f"layer1_financial_pit_total_assets_positive_{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_orphan_restatement(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        orphan_df = con.execute(
            """
            SELECT
                instrument_id,
                field,
                report_period,
                MIN(ann_date) AS first_restatement_ann_date,
                COUNT(*) AS restatement_rows,
                'orphan_restatement_missing_original' AS reason
            FROM financial_pit
            WHERE ann_date <= ?
            GROUP BY instrument_id, field, report_period
            HAVING BOOL_OR(update_flag = 1)
               AND NOT BOOL_OR(update_flag = 0)
            ORDER BY instrument_id, field, report_period
            """,
            [as_of_date],
        ).fetchdf()

        if orphan_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_orphan_restatement",
                severity="pass",
                message=(
                    f"no orphan restatement periods (update_flag=1 without update_flag=0) "
                    f"as of {as_of_date.isoformat()}"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_orphan_restatement",
            severity="warning",
            message=(
                f"{len(orphan_df)} (instrument_id, field, report_period) key(s) had "
                f"update_flag=1 restatements without an original update_flag=0 row "
                f"as of {as_of_date.isoformat()}"
            ),
            affected_count=len(orphan_df),
            sample_df=orphan_df,
            sample_filename=(
                f"layer1_financial_pit_orphan_restatement_{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_balance_sheet_identity(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        tol_with_eps = _BALANCE_SHEET_IDENTITY_REL_TOL + _FLOAT_REL_EPS
        bad_df = con.execute(
            """
            WITH bs_pivot AS (
                SELECT
                    instrument_id,
                    report_period,
                    ann_date,
                    update_flag,
                    MAX(CASE WHEN field = 'total_assets' THEN value END) AS total_assets,
                    MAX(CASE WHEN field = 'total_liab' THEN value END) AS total_liab,
                    MAX(
                        CASE WHEN field = 'total_equity_incl_min_int' THEN value END
                    ) AS total_equity_incl_min_int
                FROM financial_pit
                WHERE ann_date <= ?
                  AND field IN ('total_assets', 'total_liab', 'total_equity_incl_min_int')
                  AND value IS NOT NULL
                  AND isfinite(value)
                GROUP BY instrument_id, report_period, ann_date, update_flag
            )
            SELECT
                instrument_id,
                report_period,
                ann_date,
                update_flag,
                total_assets,
                total_liab,
                total_equity_incl_min_int,
                ABS(total_assets - (total_liab + total_equity_incl_min_int))
                    / total_assets AS rel_diff,
                'balance_sheet_identity_deviation' AS reason
            FROM bs_pivot
            WHERE total_assets IS NOT NULL
              AND total_assets > 0
              AND total_liab IS NOT NULL
              AND total_equity_incl_min_int IS NOT NULL
              AND ABS(total_assets - (total_liab + total_equity_incl_min_int))
                  / total_assets > ?
            ORDER BY instrument_id, report_period, ann_date, update_flag
            """,
            [as_of_date, tol_with_eps],
        ).fetchdf()

        if bad_df.empty:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_balance_sheet_identity",
                severity="pass",
                message=(
                    f"all comparable balance-sheet snapshots (ann_date <= "
                    f"{as_of_date.isoformat()}) satisfied "
                    "|total_assets - (total_liab + total_equity_incl_min_int)| "
                    f"/ total_assets <= {_BALANCE_SHEET_IDENTITY_REL_TOL:.0%}"
                ),
            )

        return _PendingLayer1Check(
            check_id="layer1_financial_pit_balance_sheet_identity",
            severity="warning",
            message=(
                f"{len(bad_df)} balance-sheet snapshot(s) exceeded "
                f"{_BALANCE_SHEET_IDENTITY_REL_TOL:.0%} accounting identity deviation "
                f"(using total_equity_incl_min_int) as of {as_of_date.isoformat()}"
            ),
            affected_count=len(bad_df),
            sample_df=bad_df,
            sample_filename=(
                "layer1_financial_pit_balance_sheet_identity_"
                f"{as_of_date.strftime('%Y%m%d')}.csv"
            ),
        )

    def _fin_pit_check_update_flag(
        self, con: duckdb.DuckDBPyConnection, as_of_date: date
    ) -> _PendingLayer1Check:
        bad_df = con.execute(
            f"""
            SELECT
                instrument_id,
                report_period_end,
                report_period,
                ann_date,
                update_flag,
                statement,
                field,
                value,
                source
            FROM financial_pit
            WHERE ann_date <= ?
              AND ({INVALID_FINANCIAL_UPDATE_FLAG_SQL})
            ORDER BY instrument_id, report_period, field, ann_date
            """,
            [as_of_date],
        ).fetchdf()
        count = len(bad_df)
        if count > 0:
            return _PendingLayer1Check(
                check_id="layer1_financial_pit_update_flag",
                severity="blocker",
                message=(
                    f"{count} financial_pit row(s) with ann_date <= {as_of_date.isoformat()} "
                    "have invalid update_flag (expected 0 or 1)"
                ),
                affected_count=count,
                sample_df=bad_df,
                sample_filename=(
                    f"layer1_financial_pit_update_flag_{as_of_date.strftime('%Y%m%d')}.csv"
                ),
            )
        return _PendingLayer1Check(
            check_id="layer1_financial_pit_update_flag",
            severity="pass",
            message=(
                f"All financial_pit rows with ann_date <= {as_of_date.isoformat()} "
                "have valid update_flag in {{0, 1}}"
            ).replace("{{", "{").replace("}}", "}"),
            affected_count=0,
        )

    def check_financial_pit(
        self,
        as_of_date: date,
        *,
        raise_on_blocker: bool = False,
        persist_log: bool = True,
    ) -> QualityReport:
        """Run Financial PIT Layer 1 DuckDB quality checks for ``ann_date <= as_of_date``."""
        compute_availability(as_of_date, self._now_fn())

        with store_workflow(self.store.root):
            require_identity_coverage(self.store.root, as_of_date)
            identity_scope = modern_scope(self.store.root)
            if identity_scope is not None:
                # The SQL QA path also needs scoped canonical validation before use.
                self.store.read_canonical("financial_pit", end_date=as_of_date)
            data_gen: int | None = None
            policy_fp: str | None = None
            if persist_log:
                data_gen = self.store.current_generation("financial_pit", as_of_date)
                policy_fp = compute_policy_fingerprint(
                    "financial_pit", self.sources_config, identity_scope=identity_scope
                )

            # Physical-schema-first preflight over participating files only; do NOT bind
            # the persistent full-table financial_pit DuckDB view.
            fin_table = self.store.read_financial_qa_arrow_table(as_of_date)

            pending: list[_PendingLayer1Check] = []
            con = duckdb.connect(":memory:")
            try:
                con.register("financial_pit", fin_table)
                pending.append(self._fin_pit_check_ann_date_order(con, as_of_date))
                pending.append(self._fin_pit_check_report_period(con, as_of_date))
                pending.append(self._fin_pit_check_update_flag(con, as_of_date))
                pending.append(self._fin_pit_check_finite_value(con, as_of_date))
                pending.append(self._fin_pit_check_metric_kind(con, as_of_date))
                pending.append(self._fin_pit_check_total_assets_positive(con, as_of_date))
                pending.append(self._fin_pit_check_orphan_restatement(con, as_of_date))
                pending.append(self._fin_pit_check_balance_sheet_identity(con, as_of_date))
            finally:
                con.close()

            checks, report_uri = self._materialize_layer1_checks(
                pending,
                as_of_date,
                scope="financial_pit",
            )

            report = self._build_report_and_persist(
                trade_date=as_of_date,
                layer="layer1",
                scope="financial_pit",
                checks=checks,
                report_uri=report_uri,
                persist_log=persist_log,
                data_generation=data_gen,
                policy_fingerprint=policy_fp,
            )

        if raise_on_blocker and report.status == "blocked":
            failed_ids = [c.check_id for c in report.checks if c.severity == "blocker"]
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"Financial PIT Layer 1 quality check blocked for {as_of_date.isoformat()}: "
                    f"{report.blocker_count} blocker(s) ({', '.join(failed_ids)})"
                ),
                details={
                    "trade_date": as_of_date.isoformat(),
                    "scope": "financial_pit",
                    "blocker_count": report.blocker_count,
                    "failed_checks": failed_ids,
                    "report_uri": report_uri,
                },
            )

        return report

    # ------------------------------------------------------------------
    # Layer 2: Post-close full-market snapshot light reconciliation
    # ------------------------------------------------------------------

    def _resolve_daily_verify_order(self) -> list[str]:
        if (
            self.sources_config is not None
            and "daily" in self.sources_config.datasets
            and self.sources_config.datasets["daily"].daily_verify
        ):
            return list(self.sources_config.datasets["daily"].daily_verify)
        return list(_DEFAULT_VERIFY_SOURCES)

    def _fetch_layer2_snapshot(
        self, trade_date: date
    ) -> tuple[str | None, pd.DataFrame, list[str], bool]:
        """Try ``daily_verify`` providers in priority order.

        Only ``SOURCE_UNSUPPORTED`` / ``SOURCE_AUTH_FAILED`` / ``SOURCE_RATE_LIMITED`` /
        ``SOURCE_DATA_NOT_READY`` trigger fallback; integrity errors like
        ``DATA_QUALITY_BLOCKER`` propagate immediately.
        Returns ``(provider_name, normalized_df, notes, had_trade_date_col)``.
        """
        notes: list[str] = []
        for provider_name in self._resolve_daily_verify_order():
            adapter = self.sources.get(provider_name)
            if adapter is None:
                notes.append(f"{provider_name}: not registered")
                continue

            try:
                snap_df = adapter.fetch_market_spot_snapshot()
            except QuantError as exc:
                if exc.details.get("reason") == "snapshot_truncated":
                    raise
                if exc.code not in _FALLBACK_ELIGIBLE_ERROR_CODES:
                    raise
                notes.append(f"{provider_name}: [{exc.code}] {exc.message}")
                logger.warning(
                    "Layer 2 verify source %r unavailable on %s: [%s] %s; trying next source",
                    provider_name,
                    trade_date.isoformat(),
                    exc.code,
                    exc.message,
                )
                continue

            if not isinstance(snap_df, pd.DataFrame):
                raise QuantError(
                    DATA_QUALITY_BLOCKER,
                    "invalid market snapshot data frame",
                    details={"reason": "invalid_snapshot"},
                )
            if snap_df.empty:
                notes.append(f"{provider_name}: empty snapshot")
                logger.warning(
                    "Layer 2 verify source %r returned empty snapshot on %s; trying next source",
                    provider_name,
                    trade_date.isoformat(),
                )
                continue

            if not snap_df.columns.is_unique or not {"instrument_id", "close"}.issubset(
                snap_df.columns
            ):
                raise QuantError(
                    DATA_QUALITY_BLOCKER,
                    "invalid market snapshot columns",
                    details={"reason": "invalid_snapshot"},
                )

            has_trade_date_col = "trade_date" in snap_df.columns
            working = (
                _filter_df_by_trade_date(snap_df, trade_date) if has_trade_date_col else snap_df
            )
            if working.empty:
                notes.append(f"{provider_name}: no snapshot rows for {trade_date.isoformat()}")
                logger.warning(
                    "Layer 2 verify source %r had no rows for %s; trying next source",
                    provider_name,
                    trade_date.isoformat(),
                )
                continue

            working, _dropped = _normalize_df_instrument_ids(working, provider_name=provider_name)
            if working["instrument_id"].duplicated().any():
                raise QuantError(
                    DATA_QUALITY_BLOCKER,
                    "duplicate market snapshot instrument",
                    details={"reason": "invalid_snapshot"},
                )
            if working.empty:
                notes.append(f"{provider_name}: no valid instrument_id rows")
                logger.warning(
                    "Layer 2 verify source %r had zero valid instrument_id rows on %s; "
                    "trying next source",
                    provider_name,
                    trade_date.isoformat(),
                )
                continue

            return provider_name, working.reset_index(drop=True), notes, has_trade_date_col

        return None, pd.DataFrame(), notes, False

    def run_layer2(
        self,
        trade_date: date,
        *,
        raise_on_mismatch: bool = False,
        persist_log: bool = True,
    ) -> QualityReport:
        """Run Layer 2 post-close snapshot reconciliation against canonical ``daily``."""
        compute_availability(trade_date, self._now_fn())
        self.store.refresh_views(["daily"])

        with self.store.duckdb_connection() as con:
            canonical_df = con.execute(
                """
                SELECT instrument_id, close, turnover_cny, volume_shares, source
                FROM daily
                WHERE trade_date = ?
                ORDER BY instrument_id
                """,
                [trade_date],
            ).fetchdf()

        checks: list[QualityCheckItem] = []
        report_uri: str | None = None

        if canonical_df.empty:
            checks.append(
                QualityCheckItem(
                    check_id="layer2_canonical_missing",
                    layer="layer2",
                    severity="blocker",
                    message=f"no canonical daily rows found for {trade_date.isoformat()}",
                    affected_count=0,
                )
            )
            return self._build_report_and_persist(
                trade_date=trade_date,
                layer="layer2",
                checks=checks,
                report_uri=None,
                persist_log=persist_log,
            )

        canonical_df = canonical_df.drop_duplicates(subset=["instrument_id"], keep="last")
        try:
            verify_source, spot_df, fallback_notes, has_trade_date_col = (
                self._fetch_layer2_snapshot(trade_date)
            )
        except QuantError as exc:
            cause = exc.details.get("reason")
            if cause not in {"snapshot_truncated", "invalid_snapshot"}:
                raise
            truncated = cause == "snapshot_truncated"
            report = self._build_report_and_persist(
                trade_date=trade_date,
                layer="layer2",
                checks=[
                    QualityCheckItem(
                        check_id=cause,
                        layer="layer2",
                        severity="warning" if truncated else "blocker",
                        message=f"{exc.message}; snapshot not reconciled",
                    )
                ],
                report_uri=None,
                persist_log=persist_log,
                verified=False,
            )
            if not truncated:
                raise QuantError(
                    DATA_QUALITY_BLOCKER,
                    exc.message,
                    details={"reason": "invalid_snapshot"},
                ) from None
            return report

        if verify_source is None or spot_df.empty:
            detail = "; ".join(fallback_notes) if fallback_notes else "no sources configured"
            checks.append(
                QualityCheckItem(
                    check_id="layer2_spot_source_unavailable",
                    layer="layer2",
                    severity="warning",
                    message=(
                        f"all Layer 2 daily_verify sources unavailable for "
                        f"{trade_date.isoformat()}: {detail}"
                    ),
                    affected_count=0,
                )
            )
            return self._build_report_and_persist(
                trade_date=trade_date,
                layer="layer2",
                checks=checks,
                report_uri=None,
                persist_log=persist_log,
                verified=False,
            )

        source_msg = f"verified against {verify_source} snapshot ({len(spot_df)} rows)"
        if fallback_notes:
            source_msg += f" (fallback notes: {'; '.join(fallback_notes)})"
        checks.append(
            QualityCheckItem(
                check_id="layer2_verify_source",
                layer="layer2",
                severity="pass",
                message=source_msg,
                affected_count=0,
            )
        )

        if not has_trade_date_col:
            checks.append(
                QualityCheckItem(
                    check_id="layer2_spot_missing_trade_date_col",
                    layer="layer2",
                    severity="warning",
                    message=(
                        f"{verify_source} snapshot omitted 'trade_date' column; "
                        f"date alignment with {trade_date.isoformat()} could not be verified"
                    ),
                    affected_count=len(spot_df),
                )
            )

        has_spot_turnover = "turnover_cny" in spot_df.columns
        if not has_spot_turnover:
            checks.append(
                QualityCheckItem(
                    check_id="layer2_spot_missing_turnover_col",
                    layer="layer2",
                    severity="warning",
                    message=(
                        f"{verify_source} snapshot omitted 'turnover_cny' column; "
                        "turnover reconciliation was not performed"
                    ),
                    affected_count=len(spot_df),
                )
            )

        spot_cols = ["instrument_id", "close"]
        if has_spot_turnover:
            spot_cols.append("turnover_cny")

        merged = canonical_df.merge(
            spot_df[spot_cols],
            on="instrument_id",
            how="inner",
            suffixes=("_canonical", "_spot"),
        ).sort_values("instrument_id", kind="mergesort")

        if merged.empty:
            checks.append(
                QualityCheckItem(
                    check_id="layer2_no_overlap",
                    layer="layer2",
                    severity="warning",
                    message=(
                        f"zero overlapping instruments between canonical daily and "
                        f"{verify_source} snapshot on {trade_date.isoformat()}"
                    ),
                    affected_count=0,
                )
            )
            return self._build_report_and_persist(
                trade_date=trade_date,
                layer="layer2",
                checks=checks,
                report_uri=None,
                persist_log=persist_log,
            )

        # Symbol overlap check on comparable active non-BSE instruments (avoids false alarms
        # when a verify snapshot excludes XBSE: stocks).
        canonical_ids = {str(v) for v in canonical_df["instrument_id"].tolist() if v is not None}
        spot_ids = {str(v) for v in spot_df["instrument_id"].tolist() if v is not None}
        non_bse_rows = canonical_df.loc[
            ~canonical_df["instrument_id"].astype(str).str.startswith("XBSE:")
        ]
        active_non_bse = non_bse_rows.loc[non_bse_rows["volume_shares"].fillna(0) > 0]
        comparable_df = active_non_bse if not active_non_bse.empty else non_bse_rows
        comparable_ids = {str(v) for v in comparable_df["instrument_id"].tolist() if v is not None}

        if comparable_ids:
            missing_comparable = comparable_ids - spot_ids
            overlap_ratio = (len(comparable_ids) - len(missing_comparable)) / len(comparable_ids)
            min_overlap = 1.0 - self.thresholds.coverage_drop_threshold
            canonical_only_count = len(canonical_ids - spot_ids)
            spot_only_count = len(spot_ids - canonical_ids)
            if overlap_ratio < min_overlap - _FLOAT_REL_EPS:
                checks.append(
                    QualityCheckItem(
                        check_id="layer2_spot_low_overlap",
                        layer="layer2",
                        severity="warning",
                        message=(
                            f"low symbol overlap vs {verify_source} on {trade_date.isoformat()}: "
                            f"{overlap_ratio:.2%} of {len(comparable_ids)} comparable non-BSE "
                            f"canonical symbols matched (min={min_overlap:.2%}, "
                            f"canonical_only={canonical_only_count}, spot_only={spot_only_count})"
                        ),
                        affected_count=len(missing_comparable),
                    )
                )

        close_tol = self.thresholds.spot_close_abs_tol_cny
        turn_rel_tol = self.thresholds.spot_turnover_rel_tol
        turn_abs_tol = self.thresholds.spot_turnover_abs_tol_cny

        diff_rows: list[dict[str, Any]] = []
        close_mismatch_count = 0
        turnover_mismatch_count = 0

        for row in merged.to_dict(orient="records"):
            inst = str(row["instrument_id"])
            canonical_close = _to_finite_float(row["close_canonical"])
            spot_close = _to_finite_float(row["close_spot"])
            canonical_turnover = _to_finite_float(
                row["turnover_cny_canonical"] if has_spot_turnover else row["turnover_cny"]
            )
            spot_turnover = (
                _to_finite_float(row["turnover_cny_spot"]) if has_spot_turnover else None
            )

            mismatch_fields: list[str] = []

            close_abs_diff: float | None = None
            if canonical_close is not None and spot_close is not None:
                diff_close = abs(canonical_close - spot_close)
                close_abs_diff = diff_close
                if diff_close > close_tol + _FLOAT_ABS_EPS:
                    mismatch_fields.append("close")
                    close_mismatch_count += 1
            else:
                mismatch_fields.append("close")
                close_mismatch_count += 1

            turn_abs_diff: float | None = None
            turn_rel_diff: float | None = None
            if has_spot_turnover:
                if canonical_turnover is not None and spot_turnover is not None:
                    diff_turn = abs(canonical_turnover - spot_turnover)
                    denom = max(abs(canonical_turnover), abs(spot_turnover))
                    rel_turn = (diff_turn / denom) if denom > 0.0 else 0.0
                    turn_abs_diff = diff_turn
                    turn_rel_diff = rel_turn
                    exceeds_rel = rel_turn > turn_rel_tol + _FLOAT_REL_EPS
                    exceeds_abs = diff_turn > turn_abs_tol + _FLOAT_ABS_EPS
                    if exceeds_rel and exceeds_abs:
                        mismatch_fields.append("turnover_cny")
                        turnover_mismatch_count += 1
                else:
                    mismatch_fields.append("turnover_cny")
                    turnover_mismatch_count += 1

            if mismatch_fields:
                diff_rows.append(
                    {
                        "trade_date": trade_date,
                        "instrument_id": inst,
                        "verify_source": verify_source,
                        "canonical_source": row["source"],
                        "canonical_close": canonical_close,
                        "spot_close": spot_close,
                        "close_abs_diff": (
                            round(close_abs_diff, 6) if close_abs_diff is not None else None
                        ),
                        "canonical_turnover_cny": canonical_turnover,
                        "spot_turnover_cny": spot_turnover,
                        "turnover_abs_diff": (
                            round(turn_abs_diff, 2) if turn_abs_diff is not None else None
                        ),
                        "turnover_rel_diff": (
                            round(turn_rel_diff, 8) if turn_rel_diff is not None else None
                        ),
                        "mismatch_fields": ",".join(mismatch_fields),
                    }
                )

        if diff_rows:
            diff_path = _atomic_write_csv(
                pd.DataFrame(diff_rows),
                self.artifacts_dir / f"diff_report_{trade_date.strftime('%Y%m%d')}.csv",
            )
            report_uri = str(diff_path)

        if close_mismatch_count > 0:
            checks.append(
                QualityCheckItem(
                    check_id="layer2_spot_close_mismatch",
                    layer="layer2",
                    severity="warning",
                    message=(
                        f"{close_mismatch_count} instrument(s) exceeded raw close tolerance "
                        f"({close_tol:.4f} CNY) vs {verify_source} on {trade_date.isoformat()}"
                    ),
                    affected_count=close_mismatch_count,
                    sample_uri=report_uri,
                )
            )
        else:
            checks.append(
                QualityCheckItem(
                    check_id="layer2_spot_close_mismatch",
                    layer="layer2",
                    severity="pass",
                    message=(
                        f"all {len(merged)} overlapping instruments matched raw close "
                        f"within {close_tol:.4f} CNY vs {verify_source}"
                    ),
                    affected_count=0,
                )
            )

        if has_spot_turnover:
            if turnover_mismatch_count > 0:
                checks.append(
                    QualityCheckItem(
                        check_id="layer2_spot_turnover_mismatch",
                        layer="layer2",
                        severity="warning",
                        message=(
                            f"{turnover_mismatch_count} instrument(s) exceeded turnover_cny "
                            f"tolerance (rel>{turn_rel_tol:.4%} and abs>{turn_abs_tol:.2f} CNY) "
                            f"vs {verify_source} on {trade_date.isoformat()}"
                        ),
                        affected_count=turnover_mismatch_count,
                        sample_uri=report_uri,
                    )
                )
            else:
                checks.append(
                    QualityCheckItem(
                        check_id="layer2_spot_turnover_mismatch",
                        layer="layer2",
                        severity="pass",
                        message=(
                            f"all {len(merged)} overlapping instruments matched turnover_cny "
                            f"within tolerance vs {verify_source}"
                        ),
                        affected_count=0,
                    )
                )

        report = self._build_report_and_persist(
            trade_date=trade_date,
            layer="layer2",
            checks=checks,
            report_uri=report_uri,
            persist_log=persist_log,
            verified=all(c.severity == "pass" for c in checks),
        )

        if raise_on_mismatch and diff_rows:
            raise QuantError(
                code=DATA_SPOT_MISMATCH,
                message=(
                    f"Layer 2 spot reconciliation found {len(diff_rows)} mismatch(es) "
                    f"(close={close_mismatch_count}, turnover={turnover_mismatch_count}) "
                    f"against {verify_source} on {trade_date.isoformat()}"
                ),
                details={
                    "trade_date": trade_date.isoformat(),
                    "verify_source": verify_source,
                    "mismatch_count": len(diff_rows),
                    "close_mismatch_count": close_mismatch_count,
                    "turnover_mismatch_count": turnover_mismatch_count,
                    "report_uri": report_uri,
                },
            )

        return report

    # ------------------------------------------------------------------
    # Layer 3: On-demand anomaly review (return jump + targeted fallback)
    # ------------------------------------------------------------------

    def _resolve_layer3_sources(self, verify_sources: Sequence[str] | None) -> list[str]:
        if verify_sources is not None:
            return list(verify_sources)
        if (
            self.sources_config is not None
            and "daily" in self.sources_config.datasets
            and self.sources_config.datasets["daily"].fallback
        ):
            return list(self.sources_config.datasets["daily"].fallback)
        return list(_DEFAULT_VERIFY_SOURCES)

    @staticmethod
    def _is_within_ipo_grace(
        list_date: date | None,
        trade_date: date,
        *,
        open_cal_dates: list[date],
        trading_dates_union: list[date],
        ipo_grace_sessions: int,
    ) -> bool:
        """Return True iff ``trade_date`` is provably within the first ``ipo_grace_sessions``
        trading sessions of ``list_date`` using trading calendar dates only (never natural days).

        Corrupt pre-listing bars (``list_date > trade_date``) return ``False`` so they are
        surfaced for review rather than suppressed.
        """
        if list_date is None or ipo_grace_sessions <= 0:
            return False
        if list_date > trade_date:
            return False

        if (
            open_cal_dates
            and open_cal_dates[0] <= list_date
            and trade_date <= open_cal_dates[-1]
        ):
            sessions = bisect_right(open_cal_dates, trade_date) - bisect_left(
                open_cal_dates, list_date
            )
            return sessions <= ipo_grace_sessions

        if (
            trading_dates_union
            and trading_dates_union[0] <= list_date
            and trade_date <= trading_dates_union[-1]
        ):
            sessions = bisect_right(trading_dates_union, trade_date) - bisect_left(
                trading_dates_union, list_date
            )
            return sessions <= ipo_grace_sessions

        return False

    @staticmethod
    def _extract_symbol_close_for_date(
        df: pd.DataFrame | None,
        *,
        instrument_id: str,
        target_date: date,
        provider_name: str,
    ) -> float | None:
        if (
            df is None
            or df.empty
            or "instrument_id" not in df.columns
            or "close" not in df.columns
        ):
            return None
        working = _filter_df_by_trade_date(df, target_date)
        if working.empty:
            return None
        working, _ = _normalize_df_instrument_ids(working, provider_name=provider_name)
        matched = working.loc[working["instrument_id"] == instrument_id]
        if matched.empty:
            return None
        return _to_finite_float(matched["close"].iloc[-1])

    def _lookup_fallback_closes(
        self,
        *,
        instrument_id: str,
        prev_date: date,
        trade_date: date,
        source_names: Sequence[str],
        cache: _Layer3FallbackCache,
    ) -> tuple[str | None, float | None, float | None]:
        """Fetch fallback raw close for ``(prev_date, trade_date)`` across fallback sources.

        Continues through ``source_names`` until both dates are resolved so partial
        providers (e.g. a snapshot-only provider with ``trade_date`` only) can be completed
        by a subsequent source for ``prev_date``.
        """
        resolved_prev: float | None = None
        resolved_curr: float | None = None
        contributing_sources: list[str] = []

        for src_name in source_names:
            if resolved_prev is not None and resolved_curr is not None:
                break
            adapter = self.sources.get(src_name)
            if adapter is None:
                continue

            prev_close: float | None = None
            curr_close: float | None = None
            by_sym_fn = getattr(adapter, "fetch_daily_by_symbol", None)
            if callable(by_sym_fn):
                try:
                    raw_df = by_sym_fn(instrument_id, prev_date, trade_date)
                    df = raw_df if isinstance(raw_df, pd.DataFrame) else None
                except QuantError as exc:
                    if exc.code not in _FALLBACK_ELIGIBLE_ERROR_CODES:
                        raise
                    logger.warning(
                        "Layer 3 targeted close verify failed on %s for %s: [%s] %s",
                        src_name,
                        instrument_id,
                        exc.code,
                        exc.message,
                    )
                    continue
                if resolved_prev is None:
                    prev_close = self._extract_symbol_close_for_date(
                        df,
                        instrument_id=instrument_id,
                        target_date=prev_date,
                        provider_name=src_name,
                    )
                if resolved_curr is None:
                    curr_close = self._extract_symbol_close_for_date(
                        df,
                        instrument_id=instrument_id,
                        target_date=trade_date,
                        provider_name=src_name,
                    )
            else:
                needed: tuple[tuple[date, bool], ...] = (
                    (prev_date, resolved_prev is None),
                    (trade_date, resolved_curr is None),
                )
                extracted: list[float | None] = []
                for target_d, is_needed in needed:
                    if not is_needed:
                        extracted.append(None)
                        continue
                    cache_key = (src_name, target_d)
                    if cache_key not in cache.daily_by_date:
                        try:
                            cache.daily_by_date[cache_key] = adapter.fetch_daily_by_date(target_d)
                        except QuantError as exc:
                            if exc.code not in _FALLBACK_ELIGIBLE_ERROR_CODES:
                                raise
                            logger.warning(
                                "Layer 3 date close verify failed on %s for %s: [%s] %s",
                                src_name,
                                target_d.isoformat(),
                                exc.code,
                                exc.message,
                            )
                            cache.daily_by_date[cache_key] = None
                    extracted.append(
                        self._extract_symbol_close_for_date(
                            cache.daily_by_date[cache_key],
                            instrument_id=instrument_id,
                            target_date=target_d,
                            provider_name=src_name,
                        )
                    )
                prev_close, curr_close = extracted[0], extracted[1]

            contributed = False
            if resolved_prev is None and prev_close is not None:
                resolved_prev = prev_close
                contributed = True
            if resolved_curr is None and curr_close is not None:
                resolved_curr = curr_close
                contributed = True
            if contributed and src_name not in contributing_sources:
                contributing_sources.append(src_name)

        src_label = ",".join(contributing_sources) if contributing_sources else None
        return src_label, resolved_prev, resolved_curr

    def _lookup_fallback_adj_pair(
        self,
        *,
        instrument_id: str,
        prev_date: date,
        trade_date: date,
        source_names: Sequence[str],
        cache: _Layer3FallbackCache,
    ) -> _FallbackAdjLookup:
        """Query fallback providers for ``(adj[t-1], adj[t])`` with narrow error handling."""
        any_supported = False
        any_transient_failure = False
        any_explicit_unsupported = False

        for src_name in source_names:
            if src_name in cache.adj_unsupported:
                any_explicit_unsupported = True
                continue
            adapter = self.sources.get(src_name)
            if adapter is None:
                continue

            pair_vals: list[float | None] = []
            provider_failed = False
            for target_d in (prev_date, trade_date):
                cache_key = (src_name, target_d)
                if cache_key in cache.adj_by_date:
                    adj_df = cache.adj_by_date[cache_key]
                else:
                    try:
                        adj_df = adapter.fetch_adj_factor_by_date(target_d)
                        cache.adj_by_date[cache_key] = adj_df
                    except QuantError as exc:
                        if exc.code not in _FALLBACK_ELIGIBLE_ERROR_CODES:
                            raise
                        if exc.code == SOURCE_UNSUPPORTED:
                            logger.info(
                                "Layer 3 fallback %s does not support adj_factor: %s",
                                src_name,
                                exc.message,
                            )
                            cache.adj_unsupported.add(src_name)
                            any_explicit_unsupported = True
                        else:
                            logger.warning(
                                "Layer 3 fallback %s adj_factor transiently unavailable on %s: "
                                "[%s] %s",
                                src_name,
                                target_d.isoformat(),
                                exc.code,
                                exc.message,
                            )
                            any_transient_failure = True
                        provider_failed = True
                        break

                if (
                    adj_df is None
                    or adj_df.empty
                    or "instrument_id" not in adj_df.columns
                    or "adj_factor" not in adj_df.columns
                ):
                    pair_vals.append(None)
                    continue

                working, _ = _normalize_df_instrument_ids(adj_df, provider_name=src_name)
                matched = working.loc[working["instrument_id"] == instrument_id]
                if matched.empty:
                    pair_vals.append(None)
                else:
                    pair_vals.append(_to_finite_float(matched["adj_factor"].iloc[-1]))

            if provider_failed:
                continue
            any_supported = True
            if len(pair_vals) == 2 and pair_vals[0] is not None and pair_vals[1] is not None:
                return _FallbackAdjLookup(
                    source=src_name,
                    adj_prev=pair_vals[0],
                    adj_curr=pair_vals[1],
                    outcome="found",
                )

        if any_supported:
            return _FallbackAdjLookup(None, None, None, "missing_symbol")
        if any_transient_failure or not any_explicit_unsupported:
            return _FallbackAdjLookup(None, None, None, "unavailable")
        return _FallbackAdjLookup(None, None, None, "unsupported")

    def run_layer3(
        self,
        trade_date: date,
        *,
        return_jump_threshold: float = 0.25,
        ipo_grace_sessions: int = 5,
        verify_sources: Sequence[str] | None = None,
        persist_log: bool = True,
    ) -> QualityReport:
        """Run Layer 3 on-demand anomaly review for single-day backward-adjusted return jumps."""
        compute_availability(trade_date, self._now_fn())
        self.store.refresh_views(["daily", "adj_factor", "stock_basic", "trade_cal"])

        with self.store.duckdb_connection() as con:
            open_cal_rows = con.execute(
                """
                SELECT DISTINCT trade_date
                FROM trade_cal
                WHERE is_open = TRUE AND trade_date <= ?
                ORDER BY trade_date
                """,
                [trade_date],
            ).fetchall()
            open_cal_dates: list[date] = [r[0] for r in open_cal_rows if r[0] is not None]

            closed_cal_rows = con.execute(
                """
                SELECT DISTINCT trade_date
                FROM trade_cal
                WHERE is_open = FALSE AND trade_date <= ?
                """,
                [trade_date],
            ).fetchall()
            closed_cal_set: set[date] = {r[0] for r in closed_cal_rows if r[0] is not None}

            daily_date_rows = con.execute(
                """
                SELECT DISTINCT trade_date
                FROM daily
                WHERE trade_date <= ?
                ORDER BY trade_date
                """,
                [trade_date],
            ).fetchall()
            non_closed_daily_dates: list[date] = [
                r[0]
                for r in daily_date_rows
                if r[0] is not None and r[0] not in closed_cal_set
            ]

            joined_df = con.execute(
                """
                WITH curr_daily_cte AS (
                    SELECT trade_date, instrument_id, close AS close_curr
                    FROM daily
                    WHERE trade_date = ?
                ),
                prev_daily_cte AS (
                    SELECT
                        d.instrument_id,
                        d.trade_date AS prev_date,
                        d.close AS close_prev,
                        ROW_NUMBER() OVER (
                            PARTITION BY d.instrument_id ORDER BY d.trade_date DESC
                        ) AS rn
                    FROM daily d
                    INNER JOIN curr_daily_cte c ON d.instrument_id = c.instrument_id
                    WHERE d.trade_date < ?
                ),
                curr_adj_cte AS (
                    SELECT instrument_id, adj_factor AS adj_curr
                    FROM adj_factor
                    WHERE trade_date = ?
                ),
                prev_adj_cte AS (
                    SELECT
                        a.instrument_id,
                        a.trade_date,
                        a.adj_factor AS adj_prev
                    FROM adj_factor a
                    WHERE a.trade_date < ?
                )
                SELECT
                    c.trade_date,
                    p.prev_date,
                    c.instrument_id,
                    c.close_curr,
                    p.close_prev,
                    ca.adj_curr,
                    pa.adj_prev,
                    sb.board,
                    sb.list_date
                FROM curr_daily_cte c
                INNER JOIN prev_daily_cte p ON c.instrument_id = p.instrument_id AND p.rn = 1
                LEFT JOIN curr_adj_cte ca ON c.instrument_id = ca.instrument_id
                LEFT JOIN prev_adj_cte pa
                    ON c.instrument_id = pa.instrument_id AND pa.trade_date = p.prev_date
                LEFT JOIN stock_basic sb ON c.instrument_id = sb.instrument_id
                ORDER BY c.instrument_id
                """,
                [trade_date, trade_date, trade_date, trade_date],
            ).fetchdf()

        trading_dates_union = sorted(set(open_cal_dates) | set(non_closed_daily_dates))

        anomalies: list[dict[str, Any]] = []
        for row in joined_df.to_dict(orient="records"):
            inst = str(row["instrument_id"])
            board_raw = row["board"]
            board_str = str(board_raw) if board_raw is not None and not pd.isna(board_raw) else ""
            if board_str == "bse" or inst.startswith("XBSE:"):
                continue

            list_date = _coerce_row_date(row["list_date"])
            if self._is_within_ipo_grace(
                list_date,
                trade_date,
                open_cal_dates=open_cal_dates,
                trading_dates_union=trading_dates_union,
                ipo_grace_sessions=ipo_grace_sessions,
            ):
                continue

            close_curr_f = _to_finite_float(row["close_curr"])
            close_prev_f = _to_finite_float(row["close_prev"])
            if (
                close_curr_f is None
                or close_prev_f is None
                or close_curr_f <= 0
                or close_prev_f <= 0
            ):
                continue

            adj_curr_f = _to_finite_float(row["adj_curr"])
            adj_prev_f = _to_finite_float(row["adj_prev"])
            has_adj_pair = (
                adj_curr_f is not None
                and adj_prev_f is not None
                and adj_curr_f > 0.0
                and adj_prev_f > 0.0
            )
            eff_adj_curr = adj_curr_f if (has_adj_pair and adj_curr_f is not None) else 1.0
            eff_adj_prev = adj_prev_f if (has_adj_pair and adj_prev_f is not None) else 1.0

            tr_curr = close_curr_f * eff_adj_curr
            tr_prev = close_prev_f * eff_adj_prev
            tr_return = (tr_curr / tr_prev) - 1.0

            if abs(tr_return) > return_jump_threshold + _FLOAT_REL_EPS:
                anomalies.append(
                    {
                        "trade_date": trade_date,
                        "prev_date": _coerce_row_date(row["prev_date"]),
                        "instrument_id": inst,
                        "board": board_str or "unknown",
                        "raw_close": close_curr_f,
                        "prev_raw_close": close_prev_f,
                        "adj_factor": adj_curr_f if has_adj_pair else None,
                        "prev_adj_factor": adj_prev_f if has_adj_pair else None,
                        "tr_return": tr_return,
                    }
                )

        if not anomalies:
            checks = [
                QualityCheckItem(
                    check_id="layer3_return_jump",
                    layer="layer3",
                    severity="pass",
                    message=(
                        f"no non-BSE/non-IPO backward-adjusted return jumps exceeding "
                        f"|r| > {return_jump_threshold:.0%} on {trade_date.isoformat()}"
                    ),
                    affected_count=0,
                )
            ]
            return self._build_report_and_persist(
                trade_date=trade_date,
                layer="layer3",
                checks=checks,
                report_uri=None,
                persist_log=persist_log,
            )

        # Query fallback sources ONLY for the detected anomalous instruments.
        source_names = self._resolve_layer3_sources(verify_sources)
        fallback_cache = _Layer3FallbackCache()
        close_tol = self.thresholds.spot_close_abs_tol_cny
        adj_tol = self.thresholds.adj_ratio_rel_tol

        review_rows: list[dict[str, Any]] = []
        mismatch_count = 0

        for item in anomalies:
            inst = str(item["instrument_id"])
            prev_d: date = item["prev_date"]
            raw_close: float = item["raw_close"]
            prev_raw_close: float = item["prev_raw_close"]
            adj_curr_opt: float | None = item["adj_factor"]
            adj_prev_opt: float | None = item["prev_adj_factor"]

            close_src, verify_prev_close, verify_curr_close = self._lookup_fallback_closes(
                instrument_id=inst,
                prev_date=prev_d,
                trade_date=trade_date,
                source_names=source_names,
                cache=fallback_cache,
            )

            close_abs_diff: float | None = (
                abs(raw_close - verify_curr_close) if verify_curr_close is not None else None
            )
            prev_close_abs_diff: float | None = (
                abs(prev_raw_close - verify_prev_close) if verify_prev_close is not None else None
            )

            close_status: Layer3CloseStatus
            if verify_curr_close is None and verify_prev_close is None:
                close_status = "fallback_unavailable"
            else:
                curr_bad = (
                    close_abs_diff is not None and close_abs_diff > close_tol + _FLOAT_ABS_EPS
                )
                prev_bad = (
                    prev_close_abs_diff is not None
                    and prev_close_abs_diff > close_tol + _FLOAT_ABS_EPS
                )
                if curr_bad or prev_bad:
                    close_status = "mismatch"
                elif verify_curr_close is not None and verify_prev_close is not None:
                    close_status = "consistent"
                else:
                    close_status = "fallback_unavailable"

            primary_adj_ratio: float | None = (
                (adj_curr_opt / adj_prev_opt)
                if (adj_curr_opt is not None and adj_prev_opt is not None and adj_prev_opt > 0.0)
                else None
            )
            verify_adj_ratio: float | None = None
            adj_ratio_rel_diff: float | None = None
            adj_src: str | None = None
            adj_ratio_status: Layer3AdjRatioStatus

            if primary_adj_ratio is None:
                adj_ratio_status = "primary_adj_missing"
            else:
                assert adj_curr_opt is not None and adj_prev_opt is not None
                adj_lookup = self._lookup_fallback_adj_pair(
                    instrument_id=inst,
                    prev_date=prev_d,
                    trade_date=trade_date,
                    source_names=source_names,
                    cache=fallback_cache,
                )
                adj_src = adj_lookup.source
                if adj_lookup.outcome == "unsupported":
                    adj_ratio_status = "unsupported_by_fallback"
                elif adj_lookup.outcome == "unavailable":
                    adj_ratio_status = "fallback_unavailable"
                elif (
                    adj_lookup.outcome == "missing_symbol"
                    or adj_lookup.adj_prev is None
                    or adj_lookup.adj_curr is None
                ):
                    adj_ratio_status = "fallback_missing_symbol"
                else:
                    cmp = compare_adj_ratios(
                        primary_adj_prev=adj_prev_opt,
                        primary_adj_curr=adj_curr_opt,
                        verify_adj_prev=adj_lookup.adj_prev,
                        verify_adj_curr=adj_lookup.adj_curr,
                        rel_tol=adj_tol,
                    )
                    verify_adj_ratio = cmp.verify_ratio
                    adj_ratio_rel_diff = cmp.rel_diff
                    adj_ratio_status = "consistent" if cmp.is_consistent else "mismatch"

            review_conclusion: Layer3Conclusion
            if close_status == "mismatch" or adj_ratio_status == "mismatch":
                review_conclusion = "mismatch_detected"
                mismatch_count += 1
            elif close_status == "consistent" and adj_ratio_status == "consistent":
                review_conclusion = "verified_consistent"
            else:
                review_conclusion = "needs_manual_review"

            review_rows.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "prev_date": prev_d.isoformat(),
                    "instrument_id": inst,
                    "board": item["board"],
                    "raw_close": raw_close,
                    "prev_raw_close": prev_raw_close,
                    "adj_factor": adj_curr_opt,
                    "prev_adj_factor": adj_prev_opt,
                    "tr_return": round(float(item["tr_return"]), 6),
                    "verify_source": close_src or adj_src,
                    "verify_close": verify_curr_close,
                    "close_abs_diff": (
                        round(close_abs_diff, 6) if close_abs_diff is not None else None
                    ),
                    "verify_prev_close": verify_prev_close,
                    "prev_close_abs_diff": (
                        round(prev_close_abs_diff, 6) if prev_close_abs_diff is not None else None
                    ),
                    "close_status": close_status,
                    "primary_adj_ratio": (
                        round(primary_adj_ratio, 8) if primary_adj_ratio is not None else None
                    ),
                    "verify_adj_ratio": (
                        round(verify_adj_ratio, 8) if verify_adj_ratio is not None else None
                    ),
                    "adj_ratio_rel_diff": (
                        round(adj_ratio_rel_diff, 8) if adj_ratio_rel_diff is not None else None
                    ),
                    "adj_ratio_status": adj_ratio_status,
                    "review_conclusion": review_conclusion,
                }
            )

        csv_path = _atomic_write_csv(
            pd.DataFrame(review_rows),
            self.artifacts_dir / f"layer3_review_{trade_date.strftime('%Y%m%d')}.csv",
        )

        checks = [
            QualityCheckItem(
                check_id="layer3_return_jump",
                layer="layer3",
                severity="warning",
                message=(
                    f"{len(review_rows)} non-BSE/non-IPO instrument(s) had backward-adjusted "
                    f"return jump |r| > {return_jump_threshold:.0%} on {trade_date.isoformat()} "
                    f"(fallback mismatches={mismatch_count})"
                ),
                affected_count=len(review_rows),
                sample_uri=str(csv_path),
            )
        ]
        if mismatch_count > 0:
            checks.append(
                QualityCheckItem(
                    check_id="layer3_fallback_mismatch",
                    layer="layer3",
                    severity="warning",
                    message=(
                        f"{mismatch_count} anomalous instrument(s) disagreed with fallback source "
                        f"on raw close or adj[t]/adj[t-1] ratio on {trade_date.isoformat()}"
                    ),
                    affected_count=mismatch_count,
                    sample_uri=str(csv_path),
                )
            )

        return self._build_report_and_persist(
            trade_date=trade_date,
            layer="layer3",
            checks=checks,
            report_uri=str(csv_path),
            persist_log=persist_log,
        )

    def check_date(
        self,
        trade_date: date,
        *,
        run_layer2: bool = True,
        run_layer3: bool = False,
        raise_on_blocker: bool = False,
        raise_on_mismatch: bool = False,
        persist_log: bool = True,
    ) -> list[QualityReport]:
        """Run configured quality layers for ``trade_date`` in sequence."""
        reports: list[QualityReport] = [
            self.run_layer1(
                trade_date,
                raise_on_blocker=raise_on_blocker,
                persist_log=persist_log,
            )
        ]
        if run_layer2:
            reports.append(
                self.run_layer2(
                    trade_date,
                    raise_on_mismatch=raise_on_mismatch,
                    persist_log=persist_log,
                )
            )
        if run_layer3:
            reports.append(
                self.run_layer3(
                    trade_date,
                    persist_log=persist_log,
                )
            )
        return reports


def run_layer1(
    store: DataStore,
    trade_date: date,
    *,
    sources_config: SourcesConfig | None = None,
    artifacts_dir: Path | None = None,
    now_fn: Callable[[], datetime] | None = None,
    raise_on_blocker: bool = False,
    persist_log: bool = True,
) -> QualityReport:
    """Convenience wrapper around ``DataQualityChecker.run_layer1()``."""
    checker = DataQualityChecker(
        store,
        sources_config=sources_config,
        artifacts_dir=artifacts_dir,
        now_fn=now_fn,
    )
    return checker.run_layer1(
        trade_date,
        raise_on_blocker=raise_on_blocker,
        persist_log=persist_log,
    )


def run_layer2(
    store: DataStore,
    trade_date: date,
    *,
    sources: Mapping[str, DataSource] | None = None,
    sources_config: SourcesConfig | None = None,
    artifacts_dir: Path | None = None,
    now_fn: Callable[[], datetime] | None = None,
    raise_on_mismatch: bool = False,
    persist_log: bool = True,
) -> QualityReport:
    """Convenience wrapper around ``DataQualityChecker.run_layer2()``."""
    checker = DataQualityChecker(
        store,
        sources=sources,
        sources_config=sources_config,
        artifacts_dir=artifacts_dir,
        now_fn=now_fn,
    )
    return checker.run_layer2(
        trade_date,
        raise_on_mismatch=raise_on_mismatch,
        persist_log=persist_log,
    )


def run_layer3(
    store: DataStore,
    trade_date: date,
    *,
    sources: Mapping[str, DataSource] | None = None,
    sources_config: SourcesConfig | None = None,
    artifacts_dir: Path | None = None,
    now_fn: Callable[[], datetime] | None = None,
    return_jump_threshold: float = 0.25,
    ipo_grace_sessions: int = 5,
    verify_sources: Sequence[str] | None = None,
    persist_log: bool = True,
) -> QualityReport:
    """Convenience wrapper around ``DataQualityChecker.run_layer3()``."""
    checker = DataQualityChecker(
        store,
        sources=sources,
        sources_config=sources_config,
        artifacts_dir=artifacts_dir,
        now_fn=now_fn,
    )
    return checker.run_layer3(
        trade_date,
        return_jump_threshold=return_jump_threshold,
        ipo_grace_sessions=ipo_grace_sessions,
        verify_sources=verify_sources,
        persist_log=persist_log,
    )


def check_financial_pit(
    store: DataStore,
    as_of_date: date,
    *,
    sources_config: SourcesConfig | None = None,
    artifacts_dir: Path | None = None,
    now_fn: Callable[[], datetime] | None = None,
    raise_on_blocker: bool = False,
    persist_log: bool = True,
) -> QualityReport:
    """Convenience wrapper around ``DataQualityChecker.check_financial_pit()``."""
    checker = DataQualityChecker(
        store,
        sources_config=sources_config,
        artifacts_dir=artifacts_dir,
        now_fn=now_fn,
    )
    return checker.check_financial_pit(
        as_of_date,
        raise_on_blocker=raise_on_blocker,
        persist_log=persist_log,
    )


__all__ = [
    "AdjRatioComparison",
    "CheckSeverity",
    "DataQualityChecker",
    "Layer3AdjRatioStatus",
    "Layer3CloseStatus",
    "Layer3Conclusion",
    "check_financial_pit",
    "compare_adj_ratios",
    "compute_availability",
    "run_layer1",
    "run_layer2",
    "run_layer3",
]
