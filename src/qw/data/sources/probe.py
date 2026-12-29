"""Data source capability probe and atomic capabilities.yaml writer (p1 §2.0, §2.1)."""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Literal

import yaml

from qw.core.config import load_capabilities_manifest
from qw.core.errors import SOURCE_AUTH_FAILED, QuantError
from qw.core.models import CapabilitiesManifest, EndpointCapability, ProviderCapabilities
from qw.core.run_log import SHANGHAI_TZ
from qw.data.sources._common import redact_token
from qw.data.sources.base import DataSource

_LOGGER = logging.getLogger(__name__)


def _iter_named_sources(
    sources: Sequence[DataSource] | Mapping[str, DataSource],
) -> list[tuple[str, DataSource]]:
    if isinstance(sources, Mapping):
        return [(str(name), src) for name, src in sources.items()]
    return [(src.name, src) for src in sources]


def _build_failed_datasets(
    existing: ProviderCapabilities | None,
    *,
    status: Literal["denied", "unavailable"],
    now: datetime,
    note: str,
) -> dict[str, EndpointCapability]:
    safe_note = redact_token(note)
    if existing is not None and existing.datasets:
        return {
            ds_name: EndpointCapability(status=status, verified_at=now, note=safe_note)
            for ds_name in existing.datasets
        }
    return {"_probe": EndpointCapability(status=status, verified_at=now, note=safe_note)}


def _sanitize_datasets(
    datasets: Mapping[str, EndpointCapability],
) -> dict[str, EndpointCapability]:
    """Defense-in-depth token redaction on all endpoint capability notes."""
    return {
        ds_name: cap.model_copy(update={"note": redact_token(cap.note)})
        for ds_name, cap in datasets.items()
    }


def probe_sources(
    sources: Sequence[DataSource] | Mapping[str, DataSource],
    *,
    base_manifest: CapabilitiesManifest | None = None,
) -> CapabilitiesManifest:
    """Probe ``DataSource`` adapters and build a ``CapabilitiesManifest``.

    When ``base_manifest`` is supplied, providers not present in ``sources`` are preserved
    unchanged while probed providers are replaced with fresh probe results.
    """
    now = datetime.now(SHANGHAI_TZ)
    providers: dict[str, ProviderCapabilities] = (
        {
            key: value.model_copy(deep=True)
            for key, value in base_manifest.providers.items()
        }
        if base_manifest is not None
        else {}
    )

    for provider_name, source in _iter_named_sources(sources):
        sdk_ver_raw = getattr(source, "sdk_version", None)
        sdk_version = str(sdk_ver_raw) if sdk_ver_raw is not None else None
        existing = providers.get(provider_name)
        try:
            datasets = _sanitize_datasets(source.probe())
        except QuantError as exc:
            err_status: Literal["denied", "unavailable"] = (
                "denied" if exc.code == SOURCE_AUTH_FAILED else "unavailable"
            )
            datasets = _build_failed_datasets(
                existing,
                status=err_status,
                now=now,
                note=exc.message,
            )
        except Exception as exc:
            datasets = _build_failed_datasets(
                existing,
                status="unavailable",
                now=now,
                note=str(exc),
            )

        providers[provider_name] = ProviderCapabilities(
            provider=provider_name,
            sdk_version=sdk_version,
            datasets=datasets,
        )

    return CapabilitiesManifest(updated_at=now, providers=providers)


def write_capabilities_manifest(
    manifest: CapabilitiesManifest,
    path: Path = Path("config/capabilities.yaml"),
) -> Path:
    """Atomically write ``CapabilitiesManifest`` as UTF-8 YAML (``.tmp -> fsync -> os.replace``)."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".tmp-{target.name}-{uuid.uuid4().hex[:8]}")
    payload = yaml.safe_dump(
        manifest.model_dump(mode="json"),
        sort_keys=False,
        allow_unicode=True,
    )
    try:
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    except Exception:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise
    return target


def run_probe(
    sources: Sequence[DataSource] | Mapping[str, DataSource],
    output_path: Path = Path("config/capabilities.yaml"),
    *,
    preserve_existing: bool = True,
) -> CapabilitiesManifest:
    """Probe the given data sources and atomically write ``capabilities.yaml``."""
    target = Path(output_path)
    base_manifest: CapabilitiesManifest | None = None
    if preserve_existing and target.is_file():
        base_manifest = load_capabilities_manifest(target)
        if base_manifest.providers.pop("qmt_export", None) is not None:
            _LOGGER.warning(
                "Removed legacy qmt_export provider during capabilities migration; "
                "QMT market ingestion is no longer supported"
            )
    manifest = probe_sources(sources, base_manifest=base_manifest)
    write_capabilities_manifest(manifest, target)
    return manifest


__all__ = ["probe_sources", "run_probe", "write_capabilities_manifest"]
