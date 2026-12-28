"""Local PIT backward-adjusted Total Return prices and holding-period labels (p1 §3.3)."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any, Final, Literal

import pandas as pd

from qw.core.calendar import TradingCalendar
from qw.core.errors import CFG_INVALID, QuantError
from qw.core.models import QualityLogRecord, normalize_instrument_id
from qw.core.run_log import SHANGHAI_TZ
from qw.data.store import DataStore

LabelStatus = Literal["ok", "delisted_early", "stale_suspended", "unavailable"]

UNAVAILABLE_EXIT_QA: Final[str] = "exit_date_not_qa_passed"
UNAVAILABLE_ENTRY_QA_BLOCKED: Final[str] = "entry_date_qa_blocked"
UNAVAILABLE_TERMINAL_QA_BLOCKED: Final[str] = "terminal_date_qa_blocked"
UNAVAILABLE_ENTRY_NOT_TRADABLE: Final[str] = "entry_not_tradable"
UNAVAILABLE_ENTRY_ADJ_MISSING: Final[str] = "entry_adj_factor_missing"
UNAVAILABLE_EXIT_NOT_TRADABLE: Final[str] = "exit_not_tradable"
UNAVAILABLE_EXIT_ADJ_MISSING: Final[str] = "exit_adj_factor_missing"
UNAVAILABLE_DELISTED_BEFORE_ENTRY: Final[str] = "delisted_before_entry"
UNAVAILABLE_DELISTED_NO_TERMINAL: Final[str] = "delisted_no_terminal_price"
UNAVAILABLE_LONG_SUSPEND_NO_TERMINAL: Final[str] = "long_suspend_no_terminal_price"

_RESUMPTION_TYPES: Final[frozenset[str]] = frozenset({"R", "RESUME", "RESUMED", "复牌"})

LABEL_COLUMNS: Final[list[str]] = [
    "decision_date",
    "instrument_id",
    "entry_date",
    "exit_date",
    "terminal_date",
    "gross_return",
    "status",
    "unavailable_reason",
    "label_available_time",
    "availability_basis",
]

ADJUSTED_BAR_COLUMNS: Final[list[str]] = [
    "trade_date",
    "instrument_id",
    "raw_open",
    "raw_high",
    "raw_low",
    "raw_close",
    "raw_pre_close",
    "adj_factor",
    "tr_open",
    "tr_high",
    "tr_low",
    "tr_close",
    "tr_pre_close",
    "volume_shares",
    "turnover_cny",
    "source",
]


def _validate_date(value: date, *, label: str) -> None:
    if not isinstance(value, date) or isinstance(value, datetime):
        raise QuantError(
            code=CFG_INVALID,
            message=f"{label} must be datetime.date, got {value!r}",
            details={label: repr(value)},
        )


def _to_valid_positive_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        fval = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fval) or fval <= 0.0:
        return None
    return fval


def _to_finite_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        fval = float(value)
    except (TypeError, ValueError):
        return None
    return fval if math.isfinite(fval) else None


def _normalize_instrument_filter(instrument_ids: Sequence[str] | None) -> list[str] | None:
    if instrument_ids is None:
        return None
    normalized: set[str] = set()
    for raw in instrument_ids:
        try:
            normalized.add(normalize_instrument_id(raw))
        except ValueError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"invalid instrument_id in filter: {raw!r}",
                details={"instrument_id": raw, "error": str(exc)},
            ) from exc
    return sorted(normalized)


def _empty_adjusted_bars_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "trade_date": pd.Series([], dtype="object"),
            "instrument_id": pd.Series([], dtype="object"),
            "raw_open": pd.Series([], dtype="float64"),
            "raw_high": pd.Series([], dtype="float64"),
            "raw_low": pd.Series([], dtype="float64"),
            "raw_close": pd.Series([], dtype="float64"),
            "raw_pre_close": pd.Series([], dtype="float64"),
            "adj_factor": pd.Series([], dtype="float64"),
            "tr_open": pd.Series([], dtype="float64"),
            "tr_high": pd.Series([], dtype="float64"),
            "tr_low": pd.Series([], dtype="float64"),
            "tr_close": pd.Series([], dtype="float64"),
            "tr_pre_close": pd.Series([], dtype="float64"),
            "volume_shares": pd.Series([], dtype="int64"),
            "turnover_cny": pd.Series([], dtype="float64"),
            "source": pd.Series([], dtype="object"),
        },
        columns=ADJUSTED_BAR_COLUMNS,
    )


def compute_pit_adjusted_bars(
    store: DataStore,
    decision_date: date,
    *,
    start_date: date | None = None,
    instrument_ids: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Compute local PIT backward-adjusted Total Return bars for ``trade_date <= decision_date``.

    Formula: ``tr_price(t) = raw_price(t) * adj_factor(t)``.
    Any modification to ``daily`` or ``adj_factor`` rows with ``trade_date > decision_date``
    cannot affect the returned DataFrame.
    """
    _validate_date(decision_date, label="decision_date")
    if start_date is not None:
        _validate_date(start_date, label="start_date")
        if start_date > decision_date:
            return _empty_adjusted_bars_df()

    inst_filter = _normalize_instrument_filter(instrument_ids)
    if inst_filter is not None and len(inst_filter) == 0:
        return _empty_adjusted_bars_df()

    daily_df = store.read_canonical(
        "daily",
        start_date=start_date,
        end_date=decision_date,
        instrument_ids=inst_filter,
    )
    if daily_df.empty:
        return _empty_adjusted_bars_df()

    adj_df = store.read_canonical(
        "adj_factor",
        start_date=start_date,
        end_date=decision_date,
        instrument_ids=inst_filter,
    )
    adj_lookup: dict[tuple[date, str], float | None] = {}
    if not adj_df.empty:
        for rec in adj_df.to_dict(orient="records"):
            adj_lookup[(rec["trade_date"], str(rec["instrument_id"]))] = _to_valid_positive_float(
                rec.get("adj_factor")
            )

    rows: list[dict[str, Any]] = []
    for rec in daily_df.to_dict(orient="records"):
        td = rec["trade_date"]
        inst_id = str(rec["instrument_id"])
        adj = adj_lookup.get((td, inst_id))

        raw_open = _to_finite_float(rec.get("open"))
        raw_high = _to_finite_float(rec.get("high"))
        raw_low = _to_finite_float(rec.get("low"))
        raw_close = _to_finite_float(rec.get("close"))
        raw_pre_close = _to_finite_float(rec.get("pre_close"))

        def _mul(raw_val: float | None, factor: float | None) -> float:
            if raw_val is None or factor is None:
                return float("nan")
            return raw_val * factor

        rows.append(
            {
                "trade_date": td,
                "instrument_id": inst_id,
                "raw_open": raw_open if raw_open is not None else float("nan"),
                "raw_high": raw_high if raw_high is not None else float("nan"),
                "raw_low": raw_low if raw_low is not None else float("nan"),
                "raw_close": raw_close if raw_close is not None else float("nan"),
                "raw_pre_close": raw_pre_close if raw_pre_close is not None else float("nan"),
                "adj_factor": adj if adj is not None else float("nan"),
                "tr_open": _mul(raw_open, adj),
                "tr_high": _mul(raw_high, adj),
                "tr_low": _mul(raw_low, adj),
                "tr_close": _mul(raw_close, adj),
                "tr_pre_close": _mul(raw_pre_close, adj),
                "volume_shares": int(rec["volume_shares"]),
                "turnover_cny": float(rec["turnover_cny"]),
                "source": str(rec["source"]),
            }
        )

    df = pd.DataFrame(rows, columns=ADJUSTED_BAR_COLUMNS)
    df = df.sort_values(
        ["trade_date", "instrument_id"], ascending=True, kind="mergesort"
    ).reset_index(drop=True)
    return df


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        flag = pd.isna(value)
        if isinstance(flag, bool):
            return flag
    except (TypeError, ValueError):
        pass
    return False


def _coerce_optional_date(value: Any) -> date | None:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value).strip()[:10])


def _is_suspend_type(suspend_type: Any) -> bool:
    if _is_null(suspend_type):
        return True
    text = str(suspend_type).strip().upper()
    if not text:
        return True
    return text not in _RESUMPTION_TYPES


def _empty_labels_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "decision_date": pd.Series([], dtype="object"),
            "instrument_id": pd.Series([], dtype="object"),
            "entry_date": pd.Series([], dtype="object"),
            "exit_date": pd.Series([], dtype="object"),
            "terminal_date": pd.Series([], dtype="object"),
            "gross_return": pd.Series([], dtype="float64"),
            "status": pd.Series([], dtype="object"),
            "unavailable_reason": pd.Series([], dtype="object"),
            "label_available_time": pd.Series([], dtype="object"),
            "availability_basis": pd.Series([], dtype="object"),
        },
        columns=LABEL_COLUMNS,
    )


def _latest_layer1_qa(store: DataStore, target_date: date) -> QualityLogRecord | None:
    records = store.read_quality_log_records(
        trade_date=target_date,
        layer="layer1",
        latest_only=True,
    )
    if not records:
        return None
    return records[-1]


def _resolve_target_instruments(
    store: DataStore,
    decision_date: date,
    instrument_ids: Sequence[str] | None,
) -> tuple[list[str], dict[str, date | None]]:
    """Return ``(sorted_instrument_ids, delist_date_by_inst)``."""
    stock_basic = store.read_canonical("stock_basic")
    delist_by_inst: dict[str, date | None] = {}
    in_research_ids: list[str] = []

    if not stock_basic.empty:
        for rec in stock_basic.to_dict(orient="records"):
            inst_id = str(rec["instrument_id"])
            list_d = _coerce_optional_date(rec.get("list_date"))
            delist_d = _coerce_optional_date(rec.get("delist_date"))
            delist_by_inst[inst_id] = delist_d
            if list_d is not None and list_d <= decision_date and (
                delist_d is None or delist_d > decision_date
            ):
                in_research_ids.append(inst_id)

    explicit = _normalize_instrument_filter(instrument_ids)
    if explicit is not None:
        return explicit, delist_by_inst

    if in_research_ids:
        return sorted(set(in_research_ids)), delist_by_inst

    daily_dec = store.read_canonical("daily", start_date=decision_date, end_date=decision_date)
    if daily_dec.empty:
        return [], delist_by_inst
    return sorted({str(v) for v in daily_dec["instrument_id"].tolist()}), delist_by_inst


def _make_label_row(
    *,
    decision_date: date,
    instrument_id: str,
    entry_date: date,
    exit_date: date,
    terminal_date: date | None,
    gross_return: float,
    status: LabelStatus,
    unavailable_reason: str | None,
    label_available_time: datetime | None,
    availability_basis: str | None,
) -> dict[str, Any]:
    return {
        "decision_date": decision_date,
        "instrument_id": instrument_id,
        "entry_date": entry_date,
        "exit_date": exit_date,
        "terminal_date": terminal_date,
        "gross_return": gross_return,
        "status": status,
        "unavailable_reason": unavailable_reason,
        "label_available_time": label_available_time,
        "availability_basis": availability_basis,
    }


def compute_holding_period_labels(
    store: DataStore,
    decision_date: date,
    holding_sessions: int = 1,
    *,
    instrument_ids: Sequence[str] | None = None,
    calendar: TradingCalendar | None = None,
    long_suspend_sessions: int = 20,
) -> pd.DataFrame:
    """Compute open-to-open holding-period Total Return labels (p1 §3.3).

    - ``entry_date = calendar.shift(decision_date, +1)``
    - ``exit_date = calendar.shift(decision_date, +1 + holding_sessions)``
    - ``label_available_time`` & ``availability_basis`` are resolved strictly from the latest
      Layer 1 record in ``canonical/quality_log.parquet`` for ``exit_date``.
    - Missing/untradable/blocked rows are NEVER filled with 0.0 and NEVER silently dropped.
    """
    _validate_date(decision_date, label="decision_date")
    if (
        not isinstance(holding_sessions, int)
        or isinstance(holding_sessions, bool)
        or holding_sessions < 1
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=f"holding_sessions must be an integer >= 1, got {holding_sessions!r}",
            details={"holding_sessions": holding_sessions},
        )
    if (
        not isinstance(long_suspend_sessions, int)
        or isinstance(long_suspend_sessions, bool)
        or long_suspend_sessions < 1
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=f"long_suspend_sessions must be an integer >= 1, got {long_suspend_sessions!r}",
            details={"long_suspend_sessions": long_suspend_sessions},
        )

    cal = (
        calendar
        if calendar is not None
        else TradingCalendar.from_parquet(store.canonical_path("trade_cal"))
    )
    if not cal.is_open(decision_date):
        raise QuantError(
            code=CFG_INVALID,
            message=f"decision_date {decision_date.isoformat()} is not an open trading day",
            details={"decision_date": decision_date.isoformat()},
        )

    entry_date = cal.shift(decision_date, 1)
    exit_date = cal.shift(decision_date, 1 + holding_sessions)

    target_ids, delist_by_inst = _resolve_target_instruments(store, decision_date, instrument_ids)
    if not target_ids:
        return _empty_labels_df()

    # Verify latest Layer 1 QA record for exit_date
    exit_qa = _latest_layer1_qa(store, exit_date)
    if exit_qa is None or exit_qa.status not in ("pass", "warning"):
        rows = [
            _make_label_row(
                decision_date=decision_date,
                instrument_id=inst_id,
                entry_date=entry_date,
                exit_date=exit_date,
                terminal_date=None,
                gross_return=float("nan"),
                status="unavailable",
                unavailable_reason=UNAVAILABLE_EXIT_QA,
                label_available_time=None,
                availability_basis=None,
            )
            for inst_id in target_ids
        ]
        return _build_labels_df(rows)

    label_avail_time = exit_qa.available_at.astimezone(SHANGHAI_TZ)
    avail_basis = exit_qa.availability_basis

    # If entry_date itself has an explicit Layer 1 blocked record, refuse to use it.
    entry_qa = _latest_layer1_qa(store, entry_date)
    if entry_qa is not None and entry_qa.status == "blocked":
        rows = [
            _make_label_row(
                decision_date=decision_date,
                instrument_id=inst_id,
                entry_date=entry_date,
                exit_date=exit_date,
                terminal_date=None,
                gross_return=float("nan"),
                status="unavailable",
                unavailable_reason=UNAVAILABLE_ENTRY_QA_BLOCKED,
                label_available_time=None,
                availability_basis=None,
            )
            for inst_id in target_ids
        ]
        return _build_labels_df(rows)

    # Strictly read bars/adj_factor/suspend in [entry_date, exit_date] (never > exit_date!)
    bars_df = compute_pit_adjusted_bars(
        store,
        decision_date=exit_date,
        start_date=entry_date,
        instrument_ids=target_ids,
    )
    bar_lookup: dict[tuple[str, date], dict[str, Any]] = {}
    if not bars_df.empty:
        for rec in bars_df.to_dict(orient="records"):
            row_dict = {str(k): v for k, v in rec.items()}
            bar_lookup[(str(row_dict["instrument_id"]), row_dict["trade_date"])] = row_dict

    suspend_df = store.read_canonical(
        "suspend",
        start_date=entry_date,
        end_date=exit_date,
        instrument_ids=target_ids,
    )
    suspended_keys: set[tuple[str, date]] = set()
    if not suspend_df.empty:
        for rec in suspend_df.to_dict(orient="records"):
            if _is_suspend_type(rec.get("suspend_type")):
                suspended_keys.add((str(rec["instrument_id"]), rec["trade_date"]))

    holding_calendar_dates = cal.range(entry_date, exit_date)
    qa_cache: dict[date, QualityLogRecord | None] = {
        exit_date: exit_qa,
        entry_date: entry_qa,
    }

    def _is_qa_blocked(target_d: date) -> bool:
        if target_d not in qa_cache:
            qa_cache[target_d] = _latest_layer1_qa(store, target_d)
        rec = qa_cache[target_d]
        return rec is not None and rec.status == "blocked"

    def _is_actively_traded(inst_id: str, td: date) -> bool:
        if (inst_id, td) in suspended_keys:
            return False
        bar = bar_lookup.get((inst_id, td))
        if bar is None:
            return False
        return int(bar["volume_shares"]) > 0

    def _find_last_traded_terminal_close(
        inst_id: str,
        cutoff_date: date,
    ) -> tuple[date, float | None] | None:
        for td in reversed(holding_calendar_dates):
            if td > cutoff_date:
                continue
            if not _is_actively_traded(inst_id, td):
                continue
            bar = bar_lookup.get((inst_id, td))
            tr_close = _to_valid_positive_float(bar["tr_close"]) if bar is not None else None
            return td, tr_close
        return None

    rows = []
    for inst_id in target_ids:
        delist_d = delist_by_inst.get(inst_id)
        if delist_d is not None and delist_d <= entry_date:
            rows.append(
                _make_label_row(
                    decision_date=decision_date,
                    instrument_id=inst_id,
                    entry_date=entry_date,
                    exit_date=exit_date,
                    terminal_date=None,
                    gross_return=float("nan"),
                    status="unavailable",
                    unavailable_reason=UNAVAILABLE_DELISTED_BEFORE_ENTRY,
                    label_available_time=None,
                    availability_basis=None,
                )
            )
            continue

        entry_bar = bar_lookup.get((inst_id, entry_date))
        entry_suspended = (inst_id, entry_date) in suspended_keys
        entry_vol = int(entry_bar["volume_shares"]) if entry_bar is not None else 0
        entry_raw_open = (
            _to_valid_positive_float(entry_bar["raw_open"]) if entry_bar is not None else None
        )
        if entry_suspended or entry_bar is None or entry_vol <= 0 or entry_raw_open is None:
            rows.append(
                _make_label_row(
                    decision_date=decision_date,
                    instrument_id=inst_id,
                    entry_date=entry_date,
                    exit_date=exit_date,
                    terminal_date=None,
                    gross_return=float("nan"),
                    status="unavailable",
                    unavailable_reason=UNAVAILABLE_ENTRY_NOT_TRADABLE,
                    label_available_time=None,
                    availability_basis=None,
                )
            )
            continue

        entry_tr_open = _to_valid_positive_float(entry_bar["tr_open"])
        if entry_tr_open is None:
            rows.append(
                _make_label_row(
                    decision_date=decision_date,
                    instrument_id=inst_id,
                    entry_date=entry_date,
                    exit_date=exit_date,
                    terminal_date=None,
                    gross_return=float("nan"),
                    status="unavailable",
                    unavailable_reason=UNAVAILABLE_ENTRY_ADJ_MISSING,
                    label_available_time=None,
                    availability_basis=None,
                )
            )
            continue

        # Case A: Early delisting during holding period (delist_date <= exit_date)
        if delist_d is not None and delist_d <= exit_date:
            terminal = _find_last_traded_terminal_close(inst_id, min(delist_d, exit_date))
            if terminal is None:
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_DELISTED_NO_TERMINAL,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue

            term_date, term_tr_close = terminal
            if term_tr_close is None:
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_DELISTED_NO_TERMINAL,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue
            if _is_qa_blocked(term_date):
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_TERMINAL_QA_BLOCKED,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue

            rows.append(
                _make_label_row(
                    decision_date=decision_date,
                    instrument_id=inst_id,
                    entry_date=entry_date,
                    exit_date=exit_date,
                    terminal_date=term_date,
                    gross_return=term_tr_close / entry_tr_open - 1.0,
                    status="delisted_early",
                    unavailable_reason=None,
                    label_available_time=label_avail_time,
                    availability_basis=avail_basis,
                )
            )
            continue

        # Case B: Normal exit on exit_date
        exit_bar = bar_lookup.get((inst_id, exit_date))
        exit_suspended = (inst_id, exit_date) in suspended_keys
        exit_vol = int(exit_bar["volume_shares"]) if exit_bar is not None else 0
        exit_raw_open = (
            _to_valid_positive_float(exit_bar["raw_open"]) if exit_bar is not None else None
        )
        exit_tr_open = (
            _to_valid_positive_float(exit_bar["tr_open"]) if exit_bar is not None else None
        )

        if (
            not exit_suspended
            and exit_bar is not None
            and exit_vol > 0
            and exit_raw_open is not None
        ):
            if exit_tr_open is None:
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_EXIT_ADJ_MISSING,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue
            rows.append(
                _make_label_row(
                    decision_date=decision_date,
                    instrument_id=inst_id,
                    entry_date=entry_date,
                    exit_date=exit_date,
                    terminal_date=exit_date,
                    gross_return=exit_tr_open / entry_tr_open - 1.0,
                    status="ok",
                    unavailable_reason=None,
                    label_available_time=label_avail_time,
                    availability_basis=avail_basis,
                )
            )
            continue

        # Case C: Suspended / missing / zero-volume on exit_date -> check long suspension streak
        consecutive_non_traded = 0
        for td in reversed(holding_calendar_dates):
            if _is_actively_traded(inst_id, td):
                break
            consecutive_non_traded += 1

        if consecutive_non_traded >= long_suspend_sessions:
            terminal = _find_last_traded_terminal_close(inst_id, exit_date)
            if terminal is None:
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_LONG_SUSPEND_NO_TERMINAL,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue

            term_date, term_tr_close = terminal
            if term_tr_close is None:
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_LONG_SUSPEND_NO_TERMINAL,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue
            if _is_qa_blocked(term_date):
                rows.append(
                    _make_label_row(
                        decision_date=decision_date,
                        instrument_id=inst_id,
                        entry_date=entry_date,
                        exit_date=exit_date,
                        terminal_date=None,
                        gross_return=float("nan"),
                        status="unavailable",
                        unavailable_reason=UNAVAILABLE_TERMINAL_QA_BLOCKED,
                        label_available_time=None,
                        availability_basis=None,
                    )
                )
                continue

            rows.append(
                _make_label_row(
                    decision_date=decision_date,
                    instrument_id=inst_id,
                    entry_date=entry_date,
                    exit_date=exit_date,
                    terminal_date=term_date,
                    gross_return=term_tr_close / entry_tr_open - 1.0,
                    status="stale_suspended",
                    unavailable_reason=None,
                    label_available_time=label_avail_time,
                    availability_basis=avail_basis,
                )
            )
            continue

        # Short suspension or missing exit bar without reliable terminal valuation
        rows.append(
            _make_label_row(
                decision_date=decision_date,
                instrument_id=inst_id,
                entry_date=entry_date,
                exit_date=exit_date,
                terminal_date=None,
                gross_return=float("nan"),
                status="unavailable",
                unavailable_reason=UNAVAILABLE_EXIT_NOT_TRADABLE,
                label_available_time=None,
                availability_basis=None,
            )
        )

    return _build_labels_df(rows)


def _build_labels_df(rows: list[dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return _empty_labels_df()
    df = pd.DataFrame(rows, columns=LABEL_COLUMNS)
    # Preserve aware datetime / None cleanly in object dtype so both `is None` and `pd.isna` work.
    df["label_available_time"] = pd.Series(
        [r["label_available_time"] for r in rows], dtype="object"
    )
    df = df.sort_values("instrument_id", ascending=True, kind="mergesort").reset_index(drop=True)
    return df


__all__ = [
    "ADJUSTED_BAR_COLUMNS",
    "LABEL_COLUMNS",
    "LabelStatus",
    "UNAVAILABLE_DELISTED_BEFORE_ENTRY",
    "UNAVAILABLE_DELISTED_NO_TERMINAL",
    "UNAVAILABLE_ENTRY_ADJ_MISSING",
    "UNAVAILABLE_ENTRY_NOT_TRADABLE",
    "UNAVAILABLE_ENTRY_QA_BLOCKED",
    "UNAVAILABLE_EXIT_ADJ_MISSING",
    "UNAVAILABLE_EXIT_NOT_TRADABLE",
    "UNAVAILABLE_EXIT_QA",
    "UNAVAILABLE_LONG_SUSPEND_NO_TERMINAL",
    "UNAVAILABLE_TERMINAL_QA_BLOCKED",
    "compute_holding_period_labels",
    "compute_pit_adjusted_bars",
]
