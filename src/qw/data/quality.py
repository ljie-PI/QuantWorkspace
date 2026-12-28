"""Three-layer data quality checks and quality_log persistence (p1 §3.1, ADR-0003)."""

from __future__ import annotations

import json
import logging
import math
import os
import uuid
from bisect import bisect_left, bisect_right
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from qw.core.config import QualityThresholdsConfig, SourcesConfig
from qw.core.errors import (
    CFG_INVALID,
    DATA_QUALITY_BLOCKER,
    DATA_SPOT_MISMATCH,
    QuantError,
)
from qw.core.models import (
    AvailabilityBasis,
    QualityCheckItem,
    QualityLayer,
    QualityLogRecord,
    QualityReport,
    QualityStatus,
    normalize_instrument_id,
)
from qw.core.run_log import SHANGHAI_TZ
from qw.data.sources.base import DataSource
from qw.data.store import DataStore

logger = logging.getLogger(__name__)

_FLOAT_REL_EPS = 1e-12
_FLOAT_ABS_EPS = 1e-9
_DEFAULT_DAILY_VERIFY: tuple[str, ...] = ("qmt_export", "akshare")
_DEFAULT_LAYER3_FALLBACK: tuple[str, ...] = ("qmt_export", "akshare")
_LAYER1_VIEWS: tuple[str, ...] = ("daily", "adj_factor", "dividend", "trade_cal", "stock_basic")


@dataclass(frozen=True)
class AdjRatioComparison:
    """Base-period-invariant comparison of adjacent-day adjustment ratios ``adj[t]/adj[t-1]``."""

    primary_ratio: float | None
    verify_ratio: float | None
    rel_diff: float | None
    is_consistent: bool
    reason: str


def compare_adj_ratios(
    primary_adj_prev: float,
    primary_adj_curr: float,
    verify_adj_prev: float,
    verify_adj_curr: float,
    *,
    rel_tol: float = 0.005,
) -> AdjRatioComparison:
    """Compare ``adj[t] / adj[t-1]`` across two providers independent of base-period scaling."""
    vals = (primary_adj_prev, primary_adj_curr, verify_adj_prev, verify_adj_curr)
    if not all(_is_finite_number(v) and float(v) > 0.0 for v in vals):
        return AdjRatioComparison(
            primary_ratio=None,
            verify_ratio=None,
            rel_diff=None,
            is_consistent=False,
            reason="non_positive_or_non_finite_adj_factor",
        )

    primary_ratio = float(primary_adj_curr) / float(primary_adj_prev)
    verify_ratio = float(verify_adj_curr) / float(verify_adj_prev)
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
    csv_text = df.to_csv(index=False)
    return _atomic_write_text(csv_text, target)


def _to_finite_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        fval = float(val)
    except (TypeError, ValueError):
        return None
    return fval if math.isfinite(fval) else None


def _is_finite_number(val: Any) -> bool:
    return _to_finite_float(val) is not None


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
    ) -> QualityReport:
        checked_at = self._now_fn()
        available_at, availability_basis = compute_availability(trade_date, checked_at)
        checked_sh = checked_at.astimezone(SHANGHAI_TZ)
        status, blocker_count, warning_count = _summarize_checks(checks)

        report = QualityReport(
            trade_date=trade_date,
            layer=layer,
            status=status,
            checked_at=checked_sh,
            available_at=available_at,
            availability_basis=availability_basis,
            checks=checks,
            blocker_count=blocker_count,
            warning_count=warning_count,
        )
        if persist_log:
            log_record = QualityLogRecord(
                trade_date=trade_date,
                layer=layer,
                status=status,
                blocker_count=blocker_count,
                warning_count=warning_count,
                checked_at=checked_sh,
                available_at=available_at,
                availability_basis=availability_basis,
                report_uri=report_uri,
            )
            self.store.append_quality_log(log_record)
        return report

    # ------------------------------------------------------------------
    # Layer 1: Single-source full-market DuckDB hard quality checks
    # ------------------------------------------------------------------

    def _layer1_check_daily_non_empty(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> tuple[QualityCheckItem, int]:
        row = con.execute(
            "SELECT COUNT(*), COUNT(DISTINCT instrument_id) FROM daily WHERE trade_date = ?",
            [trade_date],
        ).fetchone()
        total_rows = int(row[0]) if row is not None else 0
        distinct_stocks = int(row[1]) if row is not None else 0
        if total_rows == 0:
            item = QualityCheckItem(
                check_id="layer1_daily_non_empty",
                layer="layer1",
                severity="blocker",
                message=f"no canonical daily rows found for {trade_date.isoformat()}",
                affected_count=0,
            )
        else:
            item = QualityCheckItem(
                check_id="layer1_daily_non_empty",
                layer="layer1",
                severity="pass",
                message=(
                    f"found {total_rows} daily rows ({distinct_stocks} distinct instruments) "
                    f"for {trade_date.isoformat()}"
                ),
                affected_count=0,
            )
        return item, distinct_stocks

    def _layer1_check_ohlc_order(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> tuple[QualityCheckItem, pd.DataFrame]:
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
            return (
                QualityCheckItem(
                    check_id="layer1_ohlc_order",
                    layer="layer1",
                    severity="pass",
                    message=(
                        "all daily bars satisfy "
                        "high >= max(open,close) >= min(open,close) >= low > 0"
                    ),
                    affected_count=0,
                ),
                bad_df,
            )

        sample_path = _atomic_write_csv(
            bad_df,
            self.artifacts_dir / f"layer1_ohlc_order_{trade_date.strftime('%Y%m%d')}.csv",
        )
        return (
            QualityCheckItem(
                check_id="layer1_ohlc_order",
                layer="layer1",
                severity="blocker",
                message=(
                    f"{len(bad_df)} row(s) violated OHLC price order or finiteness "
                    f"on {trade_date.isoformat()}"
                ),
                affected_count=len(bad_df),
                sample_uri=str(sample_path),
            ),
            bad_df,
        )

    def _layer1_check_avg_price_unit(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> tuple[QualityCheckItem, pd.DataFrame]:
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
                CASE
                    WHEN volume_shares IS NOT NULL AND volume_shares > 0
                    THEN turnover_cny / CAST(volume_shares AS DOUBLE)
                    ELSE NULL
                END AS avg_price,
                source,
                CASE
                    WHEN volume_shares IS NULL OR volume_shares < 0 THEN 'negative_or_null_volume'
                    WHEN turnover_cny IS NULL OR NOT isfinite(turnover_cny) OR turnover_cny < 0
                        THEN 'negative_or_non_finite_turnover'
                    WHEN volume_shares = 0 AND turnover_cny > 0
                        THEN 'zero_volume_with_positive_turnover'
                    ELSE 'avg_price_outside_low_high_band'
                END AS reason
            FROM daily
            WHERE trade_date = ?
              AND (
                  volume_shares IS NULL
                  OR volume_shares < 0
                  OR turnover_cny IS NULL
                  OR NOT isfinite(turnover_cny)
                  OR turnover_cny < 0
                  OR (volume_shares = 0 AND turnover_cny > 0)
                  OR (
                      volume_shares > 0
                      AND (
                          low IS NULL OR high IS NULL
                          OR NOT isfinite(low) OR NOT isfinite(high)
                          OR low <= 0 OR high <= 0
                          OR (turnover_cny / CAST(volume_shares AS DOUBLE)) < low * 0.99
                          OR (turnover_cny / CAST(volume_shares AS DOUBLE)) > high * 1.01
                      )
                  )
              )
            ORDER BY instrument_id
            """,
            [trade_date],
        ).fetchdf()

        if bad_df.empty:
            return (
                QualityCheckItem(
                    check_id="layer1_avg_price_unit",
                    layer="layer1",
                    severity="pass",
                    message=(
                        "all active bars satisfy turnover_cny / volume_shares in "
                        "[low * 0.99, high * 1.01]"
                    ),
                    affected_count=0,
                ),
                bad_df,
            )

        sample_path = _atomic_write_csv(
            bad_df,
            self.artifacts_dir / f"layer1_avg_price_unit_{trade_date.strftime('%Y%m%d')}.csv",
        )
        return (
            QualityCheckItem(
                check_id="layer1_avg_price_unit",
                layer="layer1",
                severity="blocker",
                message=(
                    f"{len(bad_df)} row(s) failed anti-unit-confusion average-price check "
                    f"on {trade_date.isoformat()}"
                ),
                affected_count=len(bad_df),
                sample_uri=str(sample_path),
            ),
            bad_df,
        )

    def _layer1_check_coverage_drop(
        self,
        con: duckdb.DuckDBPyConnection,
        trade_date: date,
        *,
        current_count: int,
    ) -> tuple[QualityCheckItem, pd.DataFrame]:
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

        if prior_df.empty:
            return (
                QualityCheckItem(
                    check_id="layer1_coverage_drop",
                    layer="layer1",
                    severity="pass",
                    message=(
                        f"coverage drop check skipped (0 prior trading days available; "
                        f"current={current_count})"
                    ),
                    affected_count=0,
                ),
                pd.DataFrame(),
            )

        prior_counts = [int(v) for v in prior_df["stock_count"].tolist()]
        prior_mean = sum(prior_counts) / len(prior_counts)
        if prior_mean <= 0:
            return (
                QualityCheckItem(
                    check_id="layer1_coverage_drop",
                    layer="layer1",
                    severity="pass",
                    message="coverage drop check skipped (prior mean count is 0)",
                    affected_count=0,
                ),
                pd.DataFrame(),
            )

        drop_ratio = (prior_mean - current_count) / prior_mean
        threshold = self.thresholds.coverage_drop_threshold
        if drop_ratio <= threshold + _FLOAT_REL_EPS:
            return (
                QualityCheckItem(
                    check_id="layer1_coverage_drop",
                    layer="layer1",
                    severity="pass",
                    message=(
                        f"coverage ok: current={current_count}, "
                        f"trailing_{len(prior_counts)}d_mean={prior_mean:.2f}, "
                        f"drop={drop_ratio:.4%} <= {threshold:.2%}"
                    ),
                    affected_count=0,
                ),
                pd.DataFrame(),
            )

        anomaly_df = pd.DataFrame(
            [
                {
                    "trade_date": trade_date,
                    "instrument_id": "__MARKET__",
                    "current_count": current_count,
                    "prior_days_used": len(prior_counts),
                    "prior_mean": round(prior_mean, 4),
                    "drop_ratio": round(drop_ratio, 6),
                    "threshold": threshold,
                    "reason": "coverage_drop_exceeded",
                }
            ]
        )
        sample_path = _atomic_write_csv(
            anomaly_df,
            self.artifacts_dir / f"layer1_coverage_drop_{trade_date.strftime('%Y%m%d')}.csv",
        )
        return (
            QualityCheckItem(
                check_id="layer1_coverage_drop",
                layer="layer1",
                severity="blocker",
                message=(
                    f"active stock coverage dropped {drop_ratio:.2%} "
                    f"(current={current_count} vs trailing {len(prior_counts)}d mean "
                    f"{prior_mean:.2f}, threshold={threshold:.2%})"
                ),
                affected_count=max(1, int(round(prior_mean - current_count))),
                sample_uri=str(sample_path),
            ),
            anomaly_df,
        )

    def _layer1_check_pk_unique(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> tuple[QualityCheckItem, pd.DataFrame]:
        dup_df = con.execute(
            """
            SELECT 'daily' AS dataset, trade_date, instrument_id, COUNT(*) AS row_count,
                   'duplicate_primary_key' AS reason
            FROM daily
            WHERE trade_date = ?
            GROUP BY trade_date, instrument_id
            HAVING COUNT(*) > 1
            UNION ALL
            SELECT 'adj_factor' AS dataset, trade_date, instrument_id, COUNT(*) AS row_count,
                   'duplicate_primary_key' AS reason
            FROM adj_factor
            WHERE trade_date = ?
            GROUP BY trade_date, instrument_id
            HAVING COUNT(*) > 1
            ORDER BY dataset, instrument_id
            """,
            [trade_date, trade_date],
        ).fetchdf()

        if dup_df.empty:
            return (
                QualityCheckItem(
                    check_id="layer1_pk_unique",
                    layer="layer1",
                    severity="pass",
                    message=(
                        "primary key (instrument_id, trade_date) is unique "
                        "in daily and adj_factor"
                    ),
                    affected_count=0,
                ),
                dup_df,
            )

        sample_path = _atomic_write_csv(
            dup_df,
            self.artifacts_dir / f"layer1_pk_unique_{trade_date.strftime('%Y%m%d')}.csv",
        )
        return (
            QualityCheckItem(
                check_id="layer1_pk_unique",
                layer="layer1",
                severity="blocker",
                message=(
                    f"{len(dup_df)} duplicate (instrument_id, trade_date) key(s) found "
                    f"on {trade_date.isoformat()}"
                ),
                affected_count=len(dup_df),
                sample_uri=str(sample_path),
            ),
            dup_df,
        )

    def _layer1_check_ex_dividend_consistency(
        self, con: duckdb.DuckDBPyConnection, trade_date: date
    ) -> tuple[QualityCheckItem, pd.DataFrame]:
        ex_df = con.execute(
            """
            WITH ex_events AS (
                SELECT
                    instrument_id,
                    ex_date,
                    SUM(COALESCE(cash_div_per_share, 0.0)) AS cash_div_per_share,
                    SUM(COALESCE(bonus_ratio, 0.0)) AS bonus_ratio,
                    BOOL_OR(
                        (cash_div_per_share IS NOT NULL AND NOT isfinite(cash_div_per_share))
                        OR (bonus_ratio IS NOT NULL AND NOT isfinite(bonus_ratio))
                        OR COALESCE(cash_div_per_share, 0.0) < 0
                        OR COALESCE(bonus_ratio, 0.0) < 0
                    ) AS has_invalid_div
                FROM dividend
                WHERE ex_date = ?
                GROUP BY instrument_id, ex_date
            ),
            prev_daily AS (
                SELECT
                    d.instrument_id,
                    d.trade_date AS prev_daily_date,
                    d.close AS prev_close,
                    ROW_NUMBER() OVER (
                        PARTITION BY d.instrument_id ORDER BY d.trade_date DESC
                    ) AS rn
                FROM daily d
                INNER JOIN ex_events e ON d.instrument_id = e.instrument_id
                WHERE d.trade_date < ?
            ),
            prev_adj AS (
                SELECT
                    a.instrument_id,
                    a.trade_date AS prev_adj_date,
                    a.adj_factor AS adj_prev,
                    ROW_NUMBER() OVER (
                        PARTITION BY a.instrument_id ORDER BY a.trade_date DESC
                    ) AS rn
                FROM adj_factor a
                INNER JOIN ex_events e ON a.instrument_id = e.instrument_id
                WHERE a.trade_date < ?
            ),
            curr_adj AS (
                SELECT
                    a.instrument_id,
                    a.adj_factor AS adj_curr
                FROM adj_factor a
                INNER JOIN ex_events e ON a.instrument_id = e.instrument_id
                WHERE a.trade_date = ?
            )
            SELECT
                e.ex_date AS trade_date,
                e.instrument_id,
                e.cash_div_per_share,
                e.bonus_ratio,
                e.has_invalid_div,
                pd.prev_daily_date,
                pd.prev_close,
                pa.prev_adj_date,
                pa.adj_prev,
                ca.adj_curr
            FROM ex_events e
            LEFT JOIN prev_daily pd ON e.instrument_id = pd.instrument_id AND pd.rn = 1
            LEFT JOIN prev_adj pa ON e.instrument_id = pa.instrument_id AND pa.rn = 1
            LEFT JOIN curr_adj ca ON e.instrument_id = ca.instrument_id
            ORDER BY e.instrument_id
            """,
            [trade_date, trade_date, trade_date, trade_date],
        ).fetchdf()

        if ex_df.empty:
            return (
                QualityCheckItem(
                    check_id="layer1_ex_dividend_consistency",
                    layer="layer1",
                    severity="pass",
                    message=f"no ex-dividend events on {trade_date.isoformat()}",
                    affected_count=0,
                ),
                pd.DataFrame(),
            )

        tol = self.thresholds.adj_ratio_rel_tol
        blocker_rows: list[dict[str, Any]] = []
        warning_rows: list[dict[str, Any]] = []

        for row in ex_df.to_dict(orient="records"):
            inst = str(row["instrument_id"])
            cash_div = row["cash_div_per_share"]
            bonus_ratio = row["bonus_ratio"]
            has_invalid_div = bool(row["has_invalid_div"])
            prev_close = row["prev_close"]
            adj_prev = row["adj_prev"]
            adj_curr = row["adj_curr"]

            base_rec: dict[str, Any] = {
                "trade_date": trade_date,
                "instrument_id": inst,
                "cash_div_per_share": cash_div,
                "bonus_ratio": bonus_ratio,
                "prev_close": prev_close,
                "adj_prev": adj_prev,
                "adj_curr": adj_curr,
                "actual_ratio": None,
                "theoretical_ratio": None,
                "rel_diff": None,
                "reason": "",
            }

            if (
                has_invalid_div
                or not _is_finite_number(cash_div)
                or not _is_finite_number(bonus_ratio)
                or float(cash_div) < 0.0
                or float(bonus_ratio) < 0.0
            ):
                base_rec["reason"] = "invalid_dividend_values"
                blocker_rows.append(base_rec)
                continue

            # If there is no prior trading history before ex_date in store, emit warning
            # rather than crashing or false-blocking on the first day of a dataset.
            if prev_close is None or adj_prev is None:
                if adj_curr is None:
                    base_rec["reason"] = "missing_ex_date_adj_factor"
                    blocker_rows.append(base_rec)
                else:
                    base_rec["reason"] = "missing_prior_day_history_for_ex_div_check"
                    warning_rows.append(base_rec)
                continue

            if adj_curr is None or not _is_finite_number(adj_curr) or float(adj_curr) <= 0.0:
                base_rec["reason"] = "missing_or_invalid_ex_date_adj_factor"
                blocker_rows.append(base_rec)
                continue

            if not _is_finite_number(adj_prev) or float(adj_prev) <= 0.0:
                base_rec["reason"] = "invalid_prior_adj_factor"
                blocker_rows.append(base_rec)
                continue

            prev_close_f = float(prev_close)
            cash_div_f = float(cash_div)
            bonus_f = float(bonus_ratio)
            if not _is_finite_number(prev_close_f) or prev_close_f <= 0.0:
                base_rec["reason"] = "invalid_prev_close"
                blocker_rows.append(base_rec)
                continue

            denom = prev_close_f - cash_div_f
            if denom <= 0.0:
                base_rec["reason"] = "prev_close_le_cash_div_per_share"
                blocker_rows.append(base_rec)
                continue

            actual_ratio = float(adj_curr) / float(adj_prev)
            theoretical_ratio = (prev_close_f * (1.0 + bonus_f)) / denom
            rel_diff = abs(actual_ratio - theoretical_ratio) / theoretical_ratio
            base_rec["actual_ratio"] = round(actual_ratio, 8)
            base_rec["theoretical_ratio"] = round(theoretical_ratio, 8)
            base_rec["rel_diff"] = round(rel_diff, 8)

            if rel_diff > tol + _FLOAT_REL_EPS:
                base_rec["reason"] = "adj_ratio_mismatch"
                blocker_rows.append(base_rec)

        if blocker_rows:
            bad_df = pd.DataFrame(blocker_rows)
            sample_path = _atomic_write_csv(
                bad_df,
                self.artifacts_dir
                / f"layer1_ex_dividend_consistency_{trade_date.strftime('%Y%m%d')}.csv",
            )
            return (
                QualityCheckItem(
                    check_id="layer1_ex_dividend_consistency",
                    layer="layer1",
                    severity="blocker",
                    message=(
                        f"{len(blocker_rows)} ex-dividend instrument(s) failed adj_factor "
                        f"consistency check (tol={tol:.4%}) on {trade_date.isoformat()}"
                    ),
                    affected_count=len(blocker_rows),
                    sample_uri=str(sample_path),
                ),
                bad_df,
            )

        if warning_rows:
            warn_df = pd.DataFrame(warning_rows)
            sample_path = _atomic_write_csv(
                warn_df,
                self.artifacts_dir
                / f"layer1_ex_dividend_consistency_{trade_date.strftime('%Y%m%d')}.csv",
            )
            return (
                QualityCheckItem(
                    check_id="layer1_ex_dividend_consistency",
                    layer="layer1",
                    severity="warning",
                    message=(
                        f"{len(warning_rows)} ex-dividend instrument(s) lacked prior day "
                        f"history on {trade_date.isoformat()}"
                    ),
                    affected_count=len(warning_rows),
                    sample_uri=str(sample_path),
                ),
                warn_df,
            )

        return (
            QualityCheckItem(
                check_id="layer1_ex_dividend_consistency",
                layer="layer1",
                severity="pass",
                message=(
                    f"all {len(ex_df)} ex-dividend event(s) on {trade_date.isoformat()} "
                    f"matched theoretical adj_factor multiplier within {tol:.4%}"
                ),
                affected_count=0,
            ),
            pd.DataFrame(),
        )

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

        self.store.refresh_views(list(_LAYER1_VIEWS))

        checks: list[QualityCheckItem] = []
        consolidated_frames: list[pd.DataFrame] = []

        with self.store.duckdb_connection() as con:
            non_empty_item, distinct_stocks = self._layer1_check_daily_non_empty(con, trade_date)
            checks.append(non_empty_item)

            for check_fn in (
                lambda: self._layer1_check_ohlc_order(con, trade_date),
                lambda: self._layer1_check_avg_price_unit(con, trade_date),
                lambda: self._layer1_check_coverage_drop(
                    con, trade_date, current_count=distinct_stocks
                ),
                lambda: self._layer1_check_pk_unique(con, trade_date),
                lambda: self._layer1_check_ex_dividend_consistency(con, trade_date),
            ):
                item, sample_df = check_fn()
                checks.append(item)
                if not sample_df.empty:
                    tagged = sample_df.copy()
                    tagged.insert(0, "check_id", item.check_id)
                    consolidated_frames.append(tagged)

        report_uri: str | None = None
        if consolidated_frames:
            combined = pd.concat(consolidated_frames, ignore_index=True)
            consolidated_path = _atomic_write_csv(
                combined,
                self.artifacts_dir / f"layer1_anomalies_{trade_date.strftime('%Y%m%d')}.csv",
            )
            report_uri = str(consolidated_path)

        report = self._build_report_and_persist(
            trade_date=trade_date,
            layer="layer1",
            checks=checks,
            report_uri=report_uri,
            persist_log=persist_log,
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
    # Layer 2: Post-close full-market snapshot light reconciliation
    # ------------------------------------------------------------------

    def _resolve_daily_verify_order(self) -> list[str]:
        if (
            self.sources_config is not None
            and "daily" in self.sources_config.datasets
            and self.sources_config.datasets["daily"].daily_verify
        ):
            return list(self.sources_config.datasets["daily"].daily_verify)
        return list(_DEFAULT_DAILY_VERIFY)

    def _fetch_layer2_snapshot(
        self, trade_date: date
    ) -> tuple[str | None, pd.DataFrame, list[str]]:
        """Try ``daily_verify`` providers in priority order; smoothly fall back on failure/empty."""
        notes: list[str] = []
        for provider_name in self._resolve_daily_verify_order():
            adapter = self.sources.get(provider_name)
            if adapter is None:
                notes.append(f"{provider_name}: not registered")
                continue

            try:
                snap_df = adapter.fetch_market_spot_snapshot()
            except QuantError as exc:
                notes.append(f"{provider_name}: [{exc.code}] {exc.message}")
                logger.warning(
                    "Layer 2 verify source %r unavailable on %s: [%s] %s; trying next source",
                    provider_name,
                    trade_date.isoformat(),
                    exc.code,
                    exc.message,
                )
                continue

            if snap_df is None or snap_df.empty:
                notes.append(f"{provider_name}: empty snapshot")
                logger.warning(
                    "Layer 2 verify source %r returned empty snapshot on %s; trying next source",
                    provider_name,
                    trade_date.isoformat(),
                )
                continue

            if "instrument_id" not in snap_df.columns or "close" not in snap_df.columns:
                notes.append(f"{provider_name}: missing instrument_id/close columns")
                continue

            working = snap_df.copy()
            if "trade_date" in working.columns:
                coerced_dates = [_coerce_row_date(v) for v in working["trade_date"].tolist()]
                working = working.loc[[d == trade_date for d in coerced_dates]].copy()
                if working.empty:
                    notes.append(f"{provider_name}: no snapshot rows for {trade_date.isoformat()}")
                    logger.warning(
                        "Layer 2 verify source %r had no rows for %s; trying next source",
                        provider_name,
                        trade_date.isoformat(),
                    )
                    continue

            working["instrument_id"] = [
                _safe_normalize_instrument_id(v) for v in working["instrument_id"].tolist()
            ]
            working = working.dropna(subset=["instrument_id"])
            working = working.drop_duplicates(subset=["instrument_id"], keep="last")
            if working.empty:
                notes.append(f"{provider_name}: no valid instrument_id rows")
                continue

            return provider_name, working.reset_index(drop=True), notes

        return None, pd.DataFrame(), notes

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
        verify_source, spot_df, fallback_notes = self._fetch_layer2_snapshot(trade_date)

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

        spot_cols = ["instrument_id", "close"]
        has_spot_turnover = "turnover_cny" in spot_df.columns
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

        close_tol = self.thresholds.spot_close_abs_tol_cny
        turn_rel_tol = self.thresholds.spot_turnover_rel_tol
        turn_abs_tol = self.thresholds.spot_turnover_abs_tol_cny

        diff_rows: list[dict[str, Any]] = []
        close_mismatch_count = 0
        turnover_mismatch_count = 0

        for row in merged.to_dict(orient="records"):
            inst = str(row["instrument_id"])
            can_close = row["close_canonical"]
            sp_close = row["close_spot"]
            can_turn = row["turnover_cny_canonical"] if has_spot_turnover else row["turnover_cny"]
            sp_turn = row["turnover_cny_spot"] if has_spot_turnover else None

            mismatch_fields: list[str] = []

            can_close_f = _to_finite_float(can_close)
            sp_close_f = _to_finite_float(sp_close)
            close_abs_diff: float | None = None
            if can_close_f is not None and sp_close_f is not None:
                diff_close = abs(can_close_f - sp_close_f)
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
                can_t_f = _to_finite_float(can_turn)
                sp_t_f = _to_finite_float(sp_turn)
                if can_t_f is not None and sp_t_f is not None:
                    diff_turn = abs(can_t_f - sp_t_f)
                    denom = max(abs(can_t_f), abs(sp_t_f))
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
                        "canonical_close": can_close,
                        "spot_close": sp_close,
                        "close_abs_diff": (
                            round(close_abs_diff, 6) if close_abs_diff is not None else None
                        ),
                        "canonical_turnover_cny": can_turn,
                        "spot_turnover_cny": sp_turn,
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
        return list(_DEFAULT_LAYER3_FALLBACK)

    @staticmethod
    def _is_within_ipo_grace(
        list_date: date | None,
        trade_date: date,
        *,
        cal_dates: list[date],
        daily_dates: list[date],
        ipo_grace_sessions: int,
    ) -> bool:
        if list_date is None or ipo_grace_sessions <= 0:
            return False
        if list_date > trade_date:
            return True

        if cal_dates and cal_dates[0] <= list_date and trade_date <= cal_dates[-1]:
            sessions = bisect_right(cal_dates, trade_date) - bisect_left(cal_dates, list_date)
            return sessions <= ipo_grace_sessions

        if cal_dates and list_date < cal_dates[0]:
            # Listed strictly before the stored trading calendar starts.
            sessions_in_cal = bisect_right(cal_dates, trade_date)
            if sessions_in_cal >= ipo_grace_sessions:
                return False
            return (trade_date - list_date).days < ipo_grace_sessions

        if daily_dates and daily_dates[0] <= list_date and trade_date <= daily_dates[-1]:
            sessions = bisect_right(daily_dates, trade_date) - bisect_left(daily_dates, list_date)
            return sessions <= ipo_grace_sessions

        return (trade_date - list_date).days < ipo_grace_sessions

    def _lookup_fallback_close(
        self,
        *,
        instrument_id: str,
        prev_date: date,
        trade_date: date,
        source_names: Sequence[str],
        daily_by_date_cache: dict[tuple[str, date], pd.DataFrame | None],
    ) -> tuple[str | None, float | None]:
        for src_name in source_names:
            adapter = self.sources.get(src_name)
            if adapter is None:
                continue

            df: pd.DataFrame | None = None
            by_sym_fn = getattr(adapter, "fetch_daily_by_symbol", None)
            if callable(by_sym_fn):
                try:
                    raw_df = by_sym_fn(instrument_id, prev_date, trade_date)
                    df = raw_df if isinstance(raw_df, pd.DataFrame) else None
                except QuantError as exc:
                    logger.warning(
                        "Layer 3 targeted close verify failed on %s for %s: [%s] %s",
                        src_name,
                        instrument_id,
                        exc.code,
                        exc.message,
                    )
                    continue
            else:
                cache_key = (src_name, trade_date)
                if cache_key not in daily_by_date_cache:
                    try:
                        daily_by_date_cache[cache_key] = adapter.fetch_daily_by_date(trade_date)
                    except QuantError as exc:
                        logger.warning(
                            "Layer 3 date close verify failed on %s for %s: [%s] %s",
                            src_name,
                            trade_date.isoformat(),
                            exc.code,
                            exc.message,
                        )
                        daily_by_date_cache[cache_key] = None
                df = daily_by_date_cache[cache_key]

            if (
                df is None
                or df.empty
                or "instrument_id" not in df.columns
                or "close" not in df.columns
            ):
                continue

            working = df.copy()
            if "trade_date" in working.columns:
                row_dates = [_coerce_row_date(v) for v in working["trade_date"].tolist()]
                working = working.loc[[d == trade_date for d in row_dates]]
            if working.empty:
                continue

            norm_ids = [
                _safe_normalize_instrument_id(v) for v in working["instrument_id"].tolist()
            ]
            matched = working.loc[[nid == instrument_id for nid in norm_ids]]
            if matched.empty:
                continue

            val = matched["close"].iloc[-1]
            if _is_finite_number(val):
                return src_name, float(val)

        return None, None

    def _lookup_fallback_adj_pair(
        self,
        *,
        instrument_id: str,
        prev_date: date,
        trade_date: date,
        source_names: Sequence[str],
        adj_by_date_cache: dict[tuple[str, date], pd.DataFrame | None],
        adj_unsupported: set[str],
    ) -> tuple[str | None, float | None, float | None, bool]:
        """Return ``(src_name, adj_prev, adj_curr, any_source_supported_adj)``."""
        any_supported = False
        for src_name in source_names:
            if src_name in adj_unsupported:
                continue
            adapter = self.sources.get(src_name)
            if adapter is None:
                continue

            pair_vals: list[float | None] = []
            failed_unsupported = False
            for target_d in (prev_date, trade_date):
                cache_key = (src_name, target_d)
                if cache_key not in adj_by_date_cache:
                    try:
                        adj_by_date_cache[cache_key] = adapter.fetch_adj_factor_by_date(target_d)
                    except QuantError as exc:
                        logger.info(
                            "Layer 3 fallback %s adj_factor unavailable on %s: [%s] %s",
                            src_name,
                            target_d.isoformat(),
                            exc.code,
                            exc.message,
                        )
                        adj_unsupported.add(src_name)
                        adj_by_date_cache[cache_key] = None
                        failed_unsupported = True
                        break
                adj_df = adj_by_date_cache[cache_key]
                if (
                    adj_df is None
                    or adj_df.empty
                    or "instrument_id" not in adj_df.columns
                    or "adj_factor" not in adj_df.columns
                ):
                    pair_vals.append(None)
                    continue

                norm_ids = [
                    _safe_normalize_instrument_id(v) for v in adj_df["instrument_id"].tolist()
                ]
                matched = adj_df.loc[[nid == instrument_id for nid in norm_ids]]
                if matched.empty:
                    pair_vals.append(None)
                else:
                    raw_val = matched["adj_factor"].iloc[-1]
                    pair_vals.append(float(raw_val) if _is_finite_number(raw_val) else None)

            if failed_unsupported:
                continue
            any_supported = True
            if len(pair_vals) == 2 and pair_vals[0] is not None and pair_vals[1] is not None:
                return src_name, pair_vals[0], pair_vals[1], True

        return None, None, None, any_supported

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
            cal_rows = con.execute(
                """
                SELECT DISTINCT trade_date
                FROM trade_cal
                WHERE is_open = TRUE
                ORDER BY trade_date
                """
            ).fetchall()
            cal_dates: list[date] = [r[0] for r in cal_rows if r[0] is not None]

            daily_date_rows = con.execute(
                "SELECT DISTINCT trade_date FROM daily ORDER BY trade_date"
            ).fetchall()
            daily_dates: list[date] = [r[0] for r in daily_date_rows if r[0] is not None]

            joined_df = con.execute(
                """
                WITH curr_daily AS (
                    SELECT trade_date, instrument_id, close AS close_curr
                    FROM daily
                    WHERE trade_date = ?
                ),
                prev_daily AS (
                    SELECT
                        d.instrument_id,
                        d.trade_date AS prev_date,
                        d.close AS close_prev,
                        ROW_NUMBER() OVER (
                            PARTITION BY d.instrument_id ORDER BY d.trade_date DESC
                        ) AS rn
                    FROM daily d
                    INNER JOIN curr_daily c ON d.instrument_id = c.instrument_id
                    WHERE d.trade_date < ?
                ),
                curr_adj AS (
                    SELECT instrument_id, adj_factor AS adj_curr
                    FROM adj_factor
                    WHERE trade_date = ?
                ),
                prev_adj AS (
                    SELECT
                        a.instrument_id,
                        a.trade_date,
                        a.adj_factor AS adj_prev
                    FROM adj_factor a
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
                FROM curr_daily c
                INNER JOIN prev_daily p ON c.instrument_id = p.instrument_id AND p.rn = 1
                LEFT JOIN curr_adj ca ON c.instrument_id = ca.instrument_id
                LEFT JOIN prev_adj pa
                    ON c.instrument_id = pa.instrument_id AND pa.trade_date = p.prev_date
                LEFT JOIN stock_basic sb ON c.instrument_id = sb.instrument_id
                ORDER BY c.instrument_id
                """,
                [trade_date, trade_date, trade_date],
            ).fetchdf()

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
                cal_dates=cal_dates,
                daily_dates=daily_dates,
                ipo_grace_sessions=ipo_grace_sessions,
            ):
                continue

            close_curr = row["close_curr"]
            close_prev = row["close_prev"]
            if not (
                _is_finite_number(close_curr)
                and _is_finite_number(close_prev)
                and float(close_curr) > 0.0
                and float(close_prev) > 0.0
            ):
                continue

            adj_curr = row["adj_curr"]
            adj_prev = row["adj_prev"]
            has_adj_pair = (
                _is_finite_number(adj_curr)
                and _is_finite_number(adj_prev)
                and float(adj_curr) > 0.0
                and float(adj_prev) > 0.0
            )
            eff_adj_curr = float(adj_curr) if has_adj_pair else 1.0
            eff_adj_prev = float(adj_prev) if has_adj_pair else 1.0

            tr_curr = float(close_curr) * eff_adj_curr
            tr_prev = float(close_prev) * eff_adj_prev
            tr_return = (tr_curr / tr_prev) - 1.0

            if abs(tr_return) > return_jump_threshold + _FLOAT_REL_EPS:
                anomalies.append(
                    {
                        "trade_date": trade_date,
                        "prev_date": _coerce_row_date(row["prev_date"]),
                        "instrument_id": inst,
                        "board": board_str or "unknown",
                        "raw_close": float(close_curr),
                        "prev_raw_close": float(close_prev),
                        "adj_factor": float(adj_curr) if has_adj_pair else None,
                        "prev_adj_factor": float(adj_prev) if has_adj_pair else None,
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
        daily_by_date_cache: dict[tuple[str, date], pd.DataFrame | None] = {}
        adj_by_date_cache: dict[tuple[str, date], pd.DataFrame | None] = {}
        adj_unsupported: set[str] = set()

        close_tol = self.thresholds.spot_close_abs_tol_cny
        adj_tol = self.thresholds.adj_ratio_rel_tol

        review_rows: list[dict[str, Any]] = []
        mismatch_count = 0

        for item in anomalies:
            inst = str(item["instrument_id"])
            prev_d: date = item["prev_date"]
            raw_close: float = item["raw_close"]
            adj_curr_opt: float | None = item["adj_factor"]
            adj_prev_opt: float | None = item["prev_adj_factor"]

            close_src, verify_close = self._lookup_fallback_close(
                instrument_id=inst,
                prev_date=prev_d,
                trade_date=trade_date,
                source_names=source_names,
                daily_by_date_cache=daily_by_date_cache,
            )

            close_abs_diff: float | None = None
            if verify_close is None:
                close_status = "fallback_unavailable"
            else:
                close_abs_diff = abs(raw_close - verify_close)
                close_status = (
                    "consistent" if close_abs_diff <= close_tol + _FLOAT_ABS_EPS else "mismatch"
                )

            primary_adj_ratio: float | None = (
                (adj_curr_opt / adj_prev_opt)
                if (adj_curr_opt is not None and adj_prev_opt is not None and adj_prev_opt > 0.0)
                else None
            )
            verify_adj_ratio: float | None = None
            adj_ratio_rel_diff: float | None = None

            if primary_adj_ratio is None:
                adj_src: str | None = None
                adj_ratio_status = "primary_adj_missing"
            else:
                assert adj_curr_opt is not None and adj_prev_opt is not None
                adj_src, v_adj_prev, v_adj_curr, any_adj_supported = self._lookup_fallback_adj_pair(
                    instrument_id=inst,
                    prev_date=prev_d,
                    trade_date=trade_date,
                    source_names=source_names,
                    adj_by_date_cache=adj_by_date_cache,
                    adj_unsupported=adj_unsupported,
                )
                if not any_adj_supported:
                    adj_ratio_status = "unsupported_by_fallback"
                elif v_adj_prev is None or v_adj_curr is None:
                    adj_ratio_status = "fallback_missing_symbol"
                else:
                    cmp = compare_adj_ratios(
                        primary_adj_prev=adj_prev_opt,
                        primary_adj_curr=adj_curr_opt,
                        verify_adj_prev=v_adj_prev,
                        verify_adj_curr=v_adj_curr,
                        rel_tol=adj_tol,
                    )
                    verify_adj_ratio = cmp.verify_ratio
                    adj_ratio_rel_diff = cmp.rel_diff
                    adj_ratio_status = "consistent" if cmp.is_consistent else "mismatch"

            if close_status == "mismatch" or adj_ratio_status == "mismatch":
                review_conclusion = "mismatch_detected"
                mismatch_count += 1
            elif close_status == "consistent" and adj_ratio_status in (
                "consistent",
                "unsupported_by_fallback",
                "primary_adj_missing",
            ):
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
                    "prev_raw_close": item["prev_raw_close"],
                    "adj_factor": adj_curr_opt,
                    "prev_adj_factor": adj_prev_opt,
                    "tr_return": round(float(item["tr_return"]), 6),
                    "verify_source": close_src or adj_src,
                    "verify_close": verify_close,
                    "close_abs_diff": (
                        round(close_abs_diff, 6) if close_abs_diff is not None else None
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

        date_tag = trade_date.strftime("%Y%m%d")
        csv_path = _atomic_write_csv(
            pd.DataFrame(review_rows),
            self.artifacts_dir / f"layer3_review_{date_tag}.csv",
        )
        json_payload = {
            "trade_date": trade_date.isoformat(),
            "return_jump_threshold": return_jump_threshold,
            "ipo_grace_sessions": ipo_grace_sessions,
            "anomaly_count": len(review_rows),
            "mismatch_count": mismatch_count,
            "items": review_rows,
        }
        _atomic_write_text(
            json.dumps(json_payload, ensure_ascii=False, indent=2) + "\n",
            self.artifacts_dir / f"layer3_review_{date_tag}.json",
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


__all__ = [
    "AdjRatioComparison",
    "DataQualityChecker",
    "compare_adj_ratios",
    "compute_availability",
    "run_layer1",
    "run_layer2",
    "run_layer3",
]
