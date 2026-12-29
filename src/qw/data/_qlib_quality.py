"""Shared Qlib export Layer 1 quality-gate helpers (zero pyqlib dependency).

Both the unified ``export_qlib`` snapshot exporter and the standalone
``export_qlib_financial`` exporter enforce the same ``scope="financial_pit"``
Layer 1 QA contract through this neutral private module.
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Final

from qw.core.errors import DATA_QUALITY_BLOCKER, QuantError
from qw.data._pit_helpers import coerce_optional_date, is_null
from qw.data.store import DataStore

_ALLOWED_QA_STATUSES: Final[frozenset[str]] = frozenset({"pass", "warning"})


def enforce_financial_layer1_quality_gate(
    store: DataStore,
    *,
    resolved_end: date,
    require_qa_passed: bool,
    logger: logging.Logger | None = None,
) -> None:
    """Verify ``financial_pit`` scope Layer 1 status at (or latest <=) ``resolved_end``.

    Semantics (shared by unified and standalone public Qlib exporters):
    - An exact ``trade_date == resolved_end`` record wins; otherwise the latest record
      strictly ``<= resolved_end`` is used; future records are ignored.
    - ``blocked`` always raises ``DATA_QUALITY_BLOCKER``, even when
      ``require_qa_passed=False``.
    - A missing record raises ``DATA_QUALITY_BLOCKER`` when ``require_qa_passed=True``;
      when ``False`` it logs a warning and allows the export.
    - Any unexpected/null status fails closed unconditionally.
    """
    log = logger if logger is not None else logging.getLogger(__name__)
    store.validate_generation_registry()
    qlog = store.read_quality_log(
        layer="layer1",
        scope="financial_pit",
        latest_only=True,
    )
    candidates: list[tuple[date, str]] = []
    if not qlog.empty:
        for rec in qlog.to_dict(orient="records"):
            td = coerce_optional_date(rec.get("trade_date"))
            if td is None or td > resolved_end:
                continue
            raw_status = rec.get("status")
            status = "" if is_null(raw_status) else str(raw_status).strip().lower()
            candidates.append((td, status))

    exact_end = [item for item in candidates if item[0] == resolved_end]
    if exact_end:
        selected_date, selected_status = exact_end[-1]
    elif candidates:
        selected_date, selected_status = max(candidates, key=lambda item: item[0])
    else:
        details = {
            "scope": "financial_pit",
            "trade_date": resolved_end.isoformat(),
            "status": None,
        }
        if require_qa_passed:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    "refusing Qlib export: missing Layer 1 quality_log record for "
                    f"scope='financial_pit' on or before {resolved_end.isoformat()}; "
                    "run `qw data check --scope financial_pit` or pass --allow-unverified"
                ),
                details=details,
            )
        log.warning(
            "Exporting Qlib financial directory with require_qa_passed=False "
            "(--allow-unverified): missing Layer 1 quality_log record for "
            "scope='financial_pit' on or before %s",
            resolved_end.isoformat(),
        )
        return

    if selected_status == "blocked":
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                "refusing Qlib export: financial_pit Layer 1 quality status is 'blocked' "
                f"for {selected_date.isoformat()}"
            ),
            details={
                "scope": "financial_pit",
                "trade_date": selected_date.isoformat(),
                "status": "blocked",
            },
        )

    if selected_status not in _ALLOWED_QA_STATUSES:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                "refusing Qlib export: unexpected Layer 1 quality status for "
                f"scope='financial_pit' on {selected_date.isoformat()}: "
                f"{selected_status!r}"
            ),
            details={
                "scope": "financial_pit",
                "trade_date": selected_date.isoformat(),
                "status": selected_status,
            },
        )


__all__ = ["enforce_financial_layer1_quality_gate"]
