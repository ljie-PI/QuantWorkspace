"""Shared pytest fixtures and Layer 1 Quality Evidence seeding helpers (Q9)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date, datetime
from typing import Any, Final

import pytest

from qw.core.config import SourcesConfig
from qw.core.models import QualityLogRecord, QualityScope, QualityStatus
from qw.core.run_log import SHANGHAI_TZ
from qw.data.quality_evidence import policy_fingerprint as compute_policy_fingerprint
from qw.data.store import DataStore

_UNSET: Final[Any] = object()


def seed_layer1_qa_records(
    store: DataStore,
    dates: Sequence[date],
    *,
    scope: QualityScope,
    status: QualityStatus = "pass",
    checked_at: datetime | None = None,
    sources_config: SourcesConfig | None = None,
    data_generation: int | None | Any = _UNSET,
    policy_fingerprint: str | None | Any = _UNSET,
    report_uri: str | None = None,
) -> list[QualityLogRecord]:
    """Append Layer 1 ``quality_log`` rows bound to real generation & policy by default.

    Precedence rules (distinguishing omitted ``_UNSET`` from explicit ``None``):
    - ``data_generation`` omitted -> ``store.current_generation(scope, td)``
    - ``data_generation=None`` -> explicit legacy NULL
    - ``data_generation=<int>`` -> explicit override
    - ``policy_fingerprint`` omitted -> ``policy_fingerprint(scope, sources_config)``
    - ``policy_fingerprint=None`` -> explicit legacy NULL (overrides ``sources_config``)
    - ``policy_fingerprint=<str>`` -> explicit override (overrides ``sources_config``)
    """
    ts = checked_at or datetime(2026, 7, 20, 16, 0, tzinfo=SHANGHAI_TZ)
    resolved_fp: str | None = (
        compute_policy_fingerprint(scope, sources_config)
        if policy_fingerprint is _UNSET
        else policy_fingerprint
    )
    records = [
        QualityLogRecord(
            trade_date=td,
            layer="layer1",
            scope=scope,
            status=status,
            blocker_count=1 if status == "blocked" else 0,
            warning_count=1 if status == "warning" else 0,
            checked_at=ts,
            available_at=ts,
            availability_basis="observed",
            report_uri=report_uri,
            data_generation=(
                store.current_generation(scope, td)
                if data_generation is _UNSET
                else data_generation
            ),
            policy_fingerprint=resolved_fp,
        )
        for td in dates
    ]
    if records:
        store.append_quality_log(records)
    return records


@pytest.fixture
def seed_layer1_qa() -> Callable[..., list[QualityLogRecord]]:
    """Unified Q9 Layer 1 Quality Evidence seeding helper."""
    return seed_layer1_qa_records
