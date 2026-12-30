"""Fail-closed evidence for the approved Tushare historical stock row audit."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from collections import Counter
from collections.abc import Hashable, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any, NoReturn
from uuid import uuid4

import pandas as pd

from qw._phase1_identity import MODERN_POLICY, MODERN_START, SCOPE_FILE, scope_intent
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.models import classify_stock_symbol, normalize_instrument_id
from qw.core.run_log import SHANGHAI_TZ
from qw.data.sources._common import B_SHARE_CODE_RE

if TYPE_CHECKING:
    from qw.data.store import DataStore

LEGACY_CODE = "T600018.SH"
CURRENT_CODE = "600018.SH"
CURRENT_ID = "XSHG:600018"
EVENT_LEGACY_CODE = "T00018.SH"
UNLISTED_NAMECHANGE_CODE = "X19363.SH"
_REJECTION_SAMPLE_LIMIT = 12
_ROW_DISPOSITIONS = {"quarantined", "excluded_b_share", "excluded", "clipped"}
AUDIT_DIR = "stock_identity_audit"
CURRENT_OFFICIAL_LISTING_DATE = "2006-10-26"
_COUNTERS = (
    "requested",
    "received",
    "fetched",
    "passed",
    "filtered",
    "quarantined",
    "duplicate",
    "rejected",
)
UNPROVEN = (
    "600018 identity coverage is unproven for prices/pre-close, factors, lifecycle, "
    "industry, dividends, financial PIT and export dependencies"
)


def load_identity_scope(root: Path) -> dict[str, str | int] | None:
    path = root / SCOPE_FILE
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        if (root / AUDIT_DIR).exists():
            raise _blocked("stock identity audit exists without its required scope", path) from None
        return None
    except (OSError, ValueError):
        raise _blocked("cannot read the Phase 1 identity scope", path) from None
    try:
        expected = scope_intent(
            date.fromisoformat(raw["market_start"]),
            date.fromisoformat(raw["market_target"]),
            warmup_start=date.fromisoformat(raw["warmup_start"]) if "warmup_start" in raw else None,
        )
    except (KeyError, TypeError, ValueError):
        raise _blocked("invalid Phase 1 identity scope", path) from None
    if raw != expected:
        raise _blocked("unapproved Phase 1 identity scope", path)
    return expected


def _blocked(message: str, report: Path) -> QuantError:
    return QuantError(
        DATA_QUALITY_BLOCKER,
        f"{message}; evidence={report}",
        details={"report_uri": str(report)},
    )


def modern_scope(root: Path) -> dict[str, str | int] | None:
    scope = load_identity_scope(root)
    return scope if scope is not None and scope["policy"] == MODERN_POLICY else None


def _ready_stock_report(report: dict[str, Any], scope: dict[str, str | int]) -> bool:
    if report["scope"] != scope or report["finalized"] is not True or report["status"] != "ready":
        return False
    old, current = report["quarantine"], report["current"]
    return (
        bool(old and current)
        and all(
            event["request_status"] == event["returned_status"] == "D"
            and event["raw_code"] == LEGACY_CODE
            for event in old
        )
        and all(
            event["request_status"] == event["returned_status"] == "L"
            and event["raw_code"] == CURRENT_CODE
            and event["raw_row"]["list_date"] == "20061026"
            and event["raw_row"]["name"] == "上港集团"
            and event["raw_row"]["exchange"] == "SSE"
            for event in current
        )
    )


def require_identity_coverage(root: Path, *dates: date | None) -> None:
    scope = load_identity_scope(root)
    if scope is None:
        return
    if scope["policy"] != MODERN_POLICY:
        block_identity_coverage(root)
    if any(day is not None and day < MODERN_START for day in dates):
        block_identity_coverage(root, reason="required date precedes the 600018 modern listing")
    target = date.fromisoformat(str(scope["market_target"]))
    if any(day is not None and day > target for day in dates):
        block_identity_coverage(root, reason="required date exceeds the approved target")
    reports = list((root / AUDIT_DIR).glob("*.json"))
    if not reports:
        block_identity_coverage(root, reason="missing modern stock identity evidence")
    for path in reports:
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
            if not _ready_stock_report(report, scope):
                raise ValueError
        except (OSError, KeyError, TypeError, ValueError):
            raise _blocked("invalid stock identity evidence", path) from None


def block_identity_coverage(root: Path, *, reason: str = UNPROVEN) -> NoReturn:
    raise _blocked(reason, root / SCOPE_FILE)


def require_probe_capture(root: Path, scope: dict[str, str | int], reports: Sequence[Path]) -> None:
    if len(reports) != 1:
        block_identity_coverage(root, reason="expected exactly one stock identity probe audit")
    path = reports[0]
    try:
        report = json.loads(path.read_text(encoding="utf-8"))
        if report["scope"] != scope or report["finalized"] is not True:
            raise ValueError
        if report["status"] == "rejected":
            raise QuantError(
                CFG_INVALID,
                f"scoped stock_basic probe rejected: {report['reason']}; evidence={path}",
                details={"report_uri": str(path)},
            )
        expected_status = "ready" if scope["policy"] == MODERN_POLICY else "blocked"
        if (
            report["status"] != expected_status
            or not report["quarantine"]
            or (expected_status == "ready" and not _ready_stock_report(report, scope))
        ):
            raise ValueError
    except (OSError, KeyError, TypeError, ValueError):
        raise _blocked("missing complete approved D-row probe evidence", path) from None


_SOURCE_AXES = {
    "daily": "trade_date",
    "adj_factor": "trade_date",
    "daily_basic": "trade_date",
    "stk_limit": "trade_date",
    "suspend_d": "trade_date",
    "namechange": "start_date",
    "index_member_all": "in_date",
    "dividend": "ex_date",
    "income": "end_date",
    "balancesheet": "end_date",
    "cashflow": "end_date",
    "fina_indicator": "end_date",
}
_EVIDENCE_FIELDS = frozenset(
    {
        "ts_code",
        "trade_date",
        "close",
        "pre_close",
        "adj_factor",
        "name",
        "start_date",
        "end_date",
        "in_date",
        "out_date",
        "is_new",
        "l1_code",
        "l1_name",
        "ex_date",
        "record_date",
        "div_proc",
        "f_ann_date",
        "ann_date",
        "report_type",
        "update_flag",
    }
)


def _date(value: Any) -> date | None:
    if pd.isna(value):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value))
    except ValueError:
        return None


def _persist_json(path: Path, report: Mapping[str, Any]) -> None:
    temp: Path | None = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as output:
            temp = Path(output.name)
            json.dump(report, output, ensure_ascii=False, allow_nan=False, indent=2)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temp, path)
    except (OSError, TypeError, ValueError):
        raise _blocked("cannot persist required stock identity evidence", path) from None
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def record_modern_rows(
    root: Path,
    endpoint: str,
    events: list[dict[str, Any]],
    *,
    provider: str = "tushare",
    token: str | None = None,
    page_offset: int | None = None,
) -> None:
    if not events:
        return
    if token and any(token in str(event["raw_row"]) for event in events):
        raise _blocked("refused possible credential in stock identity row", root / AUDIT_DIR)
    scope = modern_scope(root)
    normalized = []
    for event in events:
        code = event.get("raw_code", event["raw_row"].get("ts_code"))
        raw_code, reason = _safe_rejected_code(code, token)
        if reason != "unapproved_code" or event["disposition"] not in _ROW_DISPOSITIONS:
            raise _blocked("invalid identity evidence disposition or raw code", root / AUDIT_DIR)
        normalized.append({**event, "raw_code": raw_code})
    payload = {
        "scope": scope,
        "provider": provider,
        "endpoint": endpoint,
        "page_offset": page_offset,
        "events": normalized,
    }
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    path = root / AUDIT_DIR / "rows" / f"{digest}.json"
    prior = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    if prior and any(prior.get(key) != value for key, value in payload.items()):
        raise _blocked("conflicting replay of stock identity evidence", path)
    _persist_json(
        path,
        {
            **payload,
            "captured_at": prior.get("captured_at") or datetime.now(SHANGHAI_TZ).isoformat(),
            "observations": prior.get("observations", 0) + 1,
        },
    )


def manifest_identity_evidence(root: Path) -> dict[str, Any] | None:
    scope = modern_scope(root)
    if scope is None:
        return None
    counts: dict[str, int] = {}
    excluded_b_shares: Counter[str] = Counter()
    audit_paths = (root / AUDIT_DIR).glob("*.json")
    row_paths = (root / AUDIT_DIR / "rows").glob("*.json")
    for path in (*audit_paths, *row_paths):
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
            if report["scope"] != scope:
                raise ValueError("foreign identity scope")
            observations = report.get("observations", 1)
            if type(observations) is not int or observations < 1:
                raise ValueError("invalid observation count")
            for entry in report.get("quarantine", ()):
                code = entry["raw_code"]
                if code != LEGACY_CODE or not _ready_stock_report(report, scope):
                    raise ValueError("invalid identity quarantine report")
                counts[code] = counts.get(code, 0) + 1
            for entry in report.get("events", ()):
                raw = entry["raw_row"]
                code = entry.get("raw_code", raw.get("ts_code", raw.get("code", raw.get("代码"))))
                safe_code, reason = _safe_rejected_code(code, None)
                if reason != "unapproved_code" or entry["disposition"] not in _ROW_DISPOSITIONS:
                    raise ValueError("invalid identity event")
                if entry["disposition"] == "quarantined":
                    if safe_code not in {EVENT_LEGACY_CODE, UNLISTED_NAMECHANGE_CODE}:
                        raise ValueError("unexpected identity quarantine code")
                    counts[safe_code] = counts.get(safe_code, 0) + observations
                elif entry["disposition"] == "excluded_b_share":
                    if not B_SHARE_CODE_RE.fullmatch(safe_code):
                        raise ValueError("unexpected B-share exclusion code")
                    excluded_b_shares[report["endpoint"]] += observations
        except (OSError, KeyError, TypeError, ValueError):
            raise _blocked("unreadable modern identity audit", path) from None
    return {
        **scope,
        "audit_directory": AUDIT_DIR,
        "quarantine_observations_including_replays": counts,
        "b_share_exclusions_including_replays_by_endpoint": dict(excluded_b_shares),
    }


def _safe_rejected_code(value: Any, token: str | None) -> tuple[str, str]:
    if not isinstance(value, str):
        if pd.api.types.is_scalar(value) and pd.isna(value):
            return "<missing>", "missing_code"
        return "<non-string>", "non_string_code"
    if not value:
        return "<empty>", "missing_code"
    if token and (token in value or (len(value) >= 6 and value in token)):
        return "<redacted>", "unsafe_code"
    if not re.fullmatch(r"[A-Za-z0-9]{1,10}(?:\.[A-Za-z0-9]{1,6})?", value):
        return "<redacted>", "unsafe_code"
    return value, "unapproved_code"


def _reject_stock_codes(
    root: Path | None,
    endpoint: str,
    values: Sequence[Any],
    *,
    token: str | None,
    page_offset: int | None,
) -> NoReturn:
    counts = Counter(_safe_rejected_code(value, token) for value in values)
    if root is None:
        raise QuantError(
            CFG_INVALID,
            f"unapproved stock code returned by {endpoint}: {len(values)} row(s)",
            details={"endpoint": endpoint, "total_rejected": len(values)},
        )
    samples = [
        {"raw_code": code, "reason": reason, "count": count}
        for (code, reason), count in list(counts.items())[:_REJECTION_SAMPLE_LIMIT]
    ]
    scope = modern_scope(root)
    evidence_dir = (
        root / AUDIT_DIR / "rejections" if scope is not None else root / "source_rejections"
    )
    path = evidence_dir / f"{uuid4().hex}.json"
    _persist_json(
        path,
        {
            "scope": scope,
            "provider": "tushare",
            "endpoint": endpoint,
            "captured_at": datetime.now(SHANGHAI_TZ).isoformat(),
            "page_offset": page_offset,
            "total_rejected": len(values),
            "groups": len(counts),
            "samples": samples,
            "truncated": len(counts) > _REJECTION_SAMPLE_LIMIT,
        },
    )
    example = next((str(s["raw_code"]) for s in samples if s["reason"] == "unapproved_code"), None)
    hint = f", e.g. {example}" if example is not None else ""
    raise QuantError(
        CFG_INVALID,
        f"unapproved stock code returned by {endpoint}: {len(values)} row(s){hint}; "
        f"evidence={path}",
        details={
            "endpoint": endpoint,
            "page_offset": page_offset,
            "total_rejected": len(values),
            "report_uri": str(path),
        },
    )


def validate_source_stock_codes(
    root: Path | None,
    endpoint: str,
    frame: pd.DataFrame,
    *,
    token: str | None,
    page_offset: int | None,
) -> None:
    if frame.empty or endpoint.removesuffix("_vip") not in {*_SOURCE_AXES, "stock_basic"}:
        return
    if "ts_code" not in frame.columns:
        raise QuantError(CFG_INVALID, f"{endpoint} omitted its security identifiers")
    rejected = []
    for raw in frame["ts_code"]:
        if isinstance(raw, str) and re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", raw):
            mic, symbol = normalize_instrument_id(raw).split(":")
            if classify_stock_symbol(symbol, exchange=mic) is not None:
                continue
        rejected.append(raw)
    if rejected:
        _reject_stock_codes(root, endpoint, rejected, token=token, page_offset=page_offset)


def modern_source_rows(
    root: Path,
    endpoint: str,
    frame: pd.DataFrame,
    *,
    token: str | None = None,
    page_offset: int | None = None,
) -> pd.DataFrame:
    base = endpoint.removesuffix("_vip")
    if frame.empty or base not in _SOURCE_AXES or modern_scope(root) is None:
        return frame
    if "ts_code" not in frame.columns:
        block_identity_coverage(root, reason=f"{endpoint} omitted its security identifiers")
    codes = frame["ts_code"].astype("string")
    allowed_alias = (
        EVENT_LEGACY_CODE
        if base in {"dividend", "index_member_all"}
        else UNLISTED_NAMECHANGE_CODE
        if base == "namechange"
        else None
    )
    native = codes.str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", na=False)
    review = codes.eq(CURRENT_CODE).fillna(False)
    if allowed_alias is not None:
        alias = codes.eq(allowed_alias).fillna(False)
        native |= alias
        review |= alias
    if base in {"stk_limit", "dividend"}:
        review |= codes.str.fullmatch(B_SHARE_CODE_RE, na=False)
    rejected = frame.loc[~native, "ts_code"].tolist()
    offsets = [i for i, selected in enumerate(review) if selected]
    if not offsets:
        if rejected:
            _reject_stock_codes(root, endpoint, rejected, token=token, page_offset=page_offset)
        return frame
    result = frame.copy().reset_index(drop=True)
    drop: list[int] = []
    events: list[dict[str, Any]] = []
    for offset in offsets:
        row = result.iloc[offset].to_dict()
        axis = _SOURCE_AXES[base]
        effective = _date(row.get(axis))
        end = _date(row.get("out_date" if base == "index_member_all" else "end_date"))
        raw = {
            key: None if pd.isna(value) else value
            for key, value in row.items()
            if key in _EVIDENCE_FIELDS
        }
        code = row["ts_code"]
        if B_SHARE_CODE_RE.fullmatch(str(code)):
            drop.append(offset)
            disposition, reason = "excluded_b_share", "confirmed B share outside A-share scope"
        elif code == UNLISTED_NAMECHANGE_CODE:
            if _date(row.get("ann_date")) is None:
                block_identity_coverage(
                    root, reason="missing X19363.SH namechange announcement date"
                )
            drop.append(offset)
            disposition, reason = "quarantined", "approved exact unlisted IPO applicant"
        elif code == EVENT_LEGACY_CODE:
            if base == "dividend" and (effective is None or effective >= MODERN_START):
                block_identity_coverage(
                    root, reason="unproven modern dividend under historical alias"
                )
            drop.append(offset)
            disposition, reason = "quarantined", "approved exact endpoint alias; never normalized"
        elif effective is None:
            block_identity_coverage(root, reason=f"missing {endpoint} identity axis {axis}")
        elif effective < MODERN_START:
            if base in ("index_member_all", "namechange") and (end is None or end >= MODERN_START):
                if (
                    base != "index_member_all"
                    or row.get("name") != "上港集团"
                    or effective != date(2000, 7, 19)
                ):
                    block_identity_coverage(
                        root, reason=f"unproven {endpoint} interval crosses listing"
                    )
                result.at[offset, axis] = MODERN_START.strftime("%Y%m%d")
                disposition, reason = "clipped", "observed current issuer industry interval"
            else:
                drop.append(offset)
                disposition, reason = "excluded", f"{axis} predates current listing"
        elif base == "dividend" and (end is None or end < MODERN_START):
            block_identity_coverage(
                root, reason="modern ex-date has unproven dividend report identity"
            )
        else:
            continue
        events.append({"disposition": disposition, "reason": reason, "raw_row": raw})
    record_modern_rows(root, endpoint, events, token=token, page_offset=page_offset)
    if rejected:
        _reject_stock_codes(root, endpoint, rejected, token=token, page_offset=page_offset)
    return result.drop(index=drop)


_CANONICAL_AXES = {
    "stock_basic": ("list_date",),
    "daily": ("trade_date",),
    "adj_factor": ("trade_date",),
    "daily_basic": ("trade_date",),
    "stk_limit": ("trade_date",),
    "suspend": ("trade_date",),
    "namechange": ("start_date",),
    "industry_map": ("effective_from",),
    "dividend": ("end_date", "ex_date"),
}


def validate_modern_canonical(root: Path, dataset: str, frame: pd.DataFrame) -> None:
    if frame.empty or dataset not in (*_CANONICAL_AXES, "financial_pit"):
        return
    scope = modern_scope(root)
    if scope is None:
        return
    if dataset == "financial_pit":
        start = date.fromisoformat(str(scope["financial_warmup_start"]))
        end = date.fromisoformat(str(scope["financial_end"]))
        if not frame["instrument_id"].eq(scope["financial_instrument"]).all() or not all(
            (period := _date(value)) is not None and start <= period <= end
            for value in frame["report_period_end"]
        ):
            block_identity_coverage(
                root, reason="financial rows outside the scoped symbol or period"
            )
        return
    rows = frame.loc[frame["instrument_id"].eq(CURRENT_ID)]
    for axis in _CANONICAL_AXES[dataset]:
        if not all(
            (day := _date(value)) is not None and day >= MODERN_START for value in rows[axis]
        ):
            block_identity_coverage(
                root, reason=f"canonical {dataset}.{axis} crosses modern listing"
            )
    if (
        dataset == "stock_basic"
        and not rows.empty
        and (
            len(rows) != 1
            or _date(rows.iloc[0]["list_date"]) != MODERN_START
            or rows.iloc[0]["list_status"] != "L"
            or pd.notna(rows.iloc[0]["delist_date"])
        )
    ):
        block_identity_coverage(
            root, reason="canonical 600018 does not match the current L identity"
        )


def require_market_dependencies(
    store: DataStore, start: date, end: date, *, universe: bool = False
) -> None:
    scope = modern_scope(store.root)
    if scope is None:
        return
    from qw.data.quality import market_adj_ratio_matches

    require_identity_coverage(store.root, start, end)
    approved_start = date.fromisoformat(str(scope["market_start"]))
    if end < approved_start:
        return  # warm-up QA is not a request to release a validation session
    stock = store.read_canonical("stock_basic", instrument_ids=[CURRENT_ID])
    if stock.empty:
        block_identity_coverage(store.root, reason="missing canonical modern 600018 life record")
    cal = store.read_canonical("trade_cal", end_date=end)
    days = sorted(
        {
            day
            for row in cal.to_dict("records")
            if row["is_open"] and (day := _date(row["trade_date"])) is not None
        }
    )
    start = max(start, approved_start)
    if end not in days or start not in days:
        block_identity_coverage(
            store.root, reason="missing approved open session in canonical calendar"
        )
    first = days.index(start)
    if first < 5 or (universe and first + 1 < 60):
        block_identity_coverage(
            store.root, reason="missing five predecessor or sixty listing calendar sessions"
        )
    price = store.read_canonical("daily", end_date=end, instrument_ids=[CURRENT_ID])
    factors = store.read_canonical("adj_factor", end_date=end, instrument_ids=[CURRENT_ID])
    # Validate history read by direct DuckDB joins (names, industry, ex-events and suspension).
    div = store.read_canonical("dividend", end_date=end, instrument_ids=[CURRENT_ID])
    suspended = store.read_canonical("suspend", end_date=end, instrument_ids=[CURRENT_ID])
    store.read_canonical("namechange", instrument_ids=[CURRENT_ID])
    store.read_canonical("industry_map", instrument_ids=[CURRENT_ID])
    ex_dates = set(div["ex_date"])
    suspended_dates = set(suspended.loc[suspended["suspend_type"].eq("S"), "trade_date"])
    bars = {
        day: row
        for row in price.to_dict("records")
        if (day := _date(row["trade_date"])) is not None
    }
    adj = factors.set_index("trade_date")["adj_factor"].to_dict()
    prior_active = sorted(
        day
        for day, row in bars.items()
        if day < start
        and day in days
        and day not in suspended_dates
        and pd.notna(row["volume_shares"])
        and row["volume_shares"] > 0
    )
    start_volume = bars.get(start, {}).get("volume_shares")
    start_traded = (
        start not in suspended_dates
        and start_volume is not None
        and pd.notna(start_volume)
        and start_volume > 0
    )
    adv_prior = 19 if start_traded else 20
    if universe and len(prior_active) < adv_prior:
        block_identity_coverage(store.root, reason="missing modern 600018 ADV coverage")
    earliest = min(days[first - 5], prior_active[-adv_prior]) if universe else days[first - 5]
    valid_adj = {day for day, value in adj.items() if pd.notna(value) and 0 < value < float("inf")}
    last_active: date | None = None
    for day in days:
        if day > end:
            break
        bar = bars.get(day)
        if day >= earliest:
            if (bar is None and day not in suspended_dates) or day not in valid_adj:
                block_identity_coverage(
                    store.root, reason=f"missing modern 600018 bar or factor on {day}"
                )
        if (
            bar is None
            or day in suspended_dates
            or pd.isna(bar["volume_shares"])
            or bar["volume_shares"] <= 0
        ):
            continue
        if day >= start:
            if last_active is None or last_active not in valid_adj:
                block_identity_coverage(
                    store.root, reason=f"missing modern 600018 predecessor for {day}"
                )
            pre = bar["pre_close"]
            previous = bars[last_active]["close"]
            if not all(pd.notna(v) and math.isfinite(v) and v > 0 for v in (pre, previous)):
                block_identity_coverage(store.root, reason=f"invalid 600018 price anchor on {day}")
            if not market_adj_ratio_matches(
                adj[day] / adj[last_active], previous / pre, ordinary=day not in ex_dates
            ):
                block_identity_coverage(
                    store.root, reason=f"unexplained 600018 transition on {day}"
                )
        last_active = day


class StockBasicIdentityAudit:
    def __init__(
        self, root: Path, scope: dict[str, str | int], fields: str, token: str | None
    ) -> None:
        self.batch_id = uuid4().hex
        self.path = root / AUDIT_DIR / f"{self.batch_id}.json"
        self.fields = fields.split(",")
        self.token = token
        self.counts = {status: dict.fromkeys(_COUNTERS, 0) for status in ("L", "D", "P")}
        self.quarantine: list[dict[str, Any]] = []
        self.current: list[dict[str, Any]] = []
        self.scope = scope
        self.status = "blocked"
        self.reason = UNPROVEN

    def raw_fields(self, record: Mapping[Hashable, Any]) -> dict[str, Any]:
        fields = {}
        for field in self.fields:
            value = record.get(field)
            if self.token and isinstance(value, str) and self.token in value:
                raise _blocked("refused possible credential in stock identity row", self.path)
            fields[field] = None if pd.isna(value) else value
        return fields

    def _seen(self, key: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for path in self.path.parent.glob("*.json"):
            if path == self.path:
                continue
            try:
                previous = json.loads(path.read_text(encoding="utf-8"))
                if previous["scope"] != self.scope:
                    raise ValueError
                rows.extend(record["raw_row"] for record in previous[key])
            except (OSError, KeyError, TypeError, ValueError):
                raise _blocked("cannot verify prior stock identity evidence", path) from None
        return rows

    @staticmethod
    def approved(request_status: str, record: Mapping[Hashable, Any]) -> bool:
        return (
            request_status == "D"
            and record.get("list_status") == "D"
            and record.get("ts_code") == LEGACY_CODE
        )

    def capture(self, request_status: str, records: Sequence[Mapping[Hashable, Any]]) -> None:
        self.counts[request_status]["received"] = 1
        self.counts[request_status]["fetched"] = len(records)
        fetched_at = datetime.now(SHANGHAI_TZ).isoformat()
        conflict = False
        for record in records:
            approved = self.approved(request_status, record)
            if not approved and record.get("ts_code") != CURRENT_CODE:
                continue
            raw = self.raw_fields(record)
            key = "quarantine" if approved else "current"
            events = self.quarantine if approved else self.current
            seen = [*self._seen(key), *(entry["raw_row"] for entry in events)]
            same = raw in seen
            different = any(row != raw for row in seen)
            events.append(
                {
                    "request_status": request_status,
                    "returned_status": raw["list_status"],
                    "raw_code": raw["ts_code"],
                    "raw_row": raw,
                    "fetched_at": fetched_at,
                    "disposition": "conflict" if different else "duplicate" if same else "observed",
                    "reason": "historical vendor alias; never normalized"
                    if approved
                    else ("current identity candidate; endpoint coverage unverified"),
                }
            )
            if approved:
                self.counts[request_status]["quarantined"] += 1
            if different:
                self.counts[request_status]["rejected"] += 1
            conflict = conflict or different
        # Commit the approved raw row before a normalization or a later request can fail.
        if self.quarantine or self.current:
            self.write()
        if conflict:
            raise QuantError(
                CFG_INVALID,
                "conflicting 600018 stock_basic evidence; do not overwrite or merge identities",
            )

    def write(self, *, finalized: bool = False) -> None:
        report = {
            "scope": self.scope,
            "status": self.status,
            "finalized": finalized,
            "reason": self.reason,
            "source": "tushare",
            "endpoint": "stock_basic",
            "namespace": "tushare:ts_code",
            "batch_id": self.batch_id,
            "captured_at": datetime.now(SHANGHAI_TZ).isoformat(),
            "current_official_listing_date": CURRENT_OFFICIAL_LISTING_DATE,
            "current_candidate_listing_dates": [
                event["raw_row"]["list_date"] for event in self.current
            ],
            "counts": self.counts,
            "quarantine": self.quarantine,
            "current": self.current,
        }
        _persist_json(self.path, report)

    def blocked(self) -> QuantError:
        return _blocked(f"{UNPROVEN}; counts={self.counts}", self.path)
