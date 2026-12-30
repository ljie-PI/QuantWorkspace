"""Fail-closed evidence for the approved Tushare historical stock row audit."""

from __future__ import annotations

import json
import os
from collections.abc import Hashable, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, NoReturn
from uuid import uuid4

import pandas as pd

from qw._phase1_identity import SCOPE_FILE, scope_intent
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError
from qw.core.run_log import SHANGHAI_TZ

LEGACY_CODE = "T600018.SH"
CURRENT_CODE = "600018.SH"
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
            date.fromisoformat(raw["market_start"]), date.fromisoformat(raw["market_target"])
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


def require_identity_coverage(root: Path) -> None:
    if load_identity_scope(root) is not None:
        block_identity_coverage(root)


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
        if report["status"] != "blocked" or not report["quarantine"]:
            raise ValueError
    except (OSError, KeyError, TypeError, ValueError):
        raise _blocked("missing complete approved D-row probe evidence", path) from None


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
        temp: Path | None = None
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.path.parent, delete=False
            ) as output:
                temp = Path(output.name)
                json.dump(report, output, ensure_ascii=False, allow_nan=False, indent=2)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temp, self.path)
        except (OSError, TypeError, ValueError):
            raise _blocked("cannot persist required stock identity evidence", self.path) from None
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)

    def blocked(self) -> QuantError:
        return _blocked(f"{UNPROVEN}; counts={self.counts}", self.path)
