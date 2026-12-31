"""YAML configuration loading, Pydantic validation, and environment path overrides."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Any, Literal, get_args

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from qw.core.errors import CFG_INVALID, QuantError
from qw.core.models import CapabilitiesManifest

logger = logging.getLogger(__name__)

MissingPolicy = Literal["derive_in_backtest", "infer_missing_bar"]
FinancialBatchMode = Literal["auto", "vip", "by_symbol"]
_RESERVED_MISSING_POLICIES: frozenset[str] = frozenset(get_args(MissingPolicy))
_REMOVED_QMT_SOURCE = "qmt_export"
_QMT_ENV_VAR = "QUANT_QMT_EXPORT_DIR"


def _validate_source_name(value: str, *, field_label: str) -> str:
    name = value.strip()
    if not name or name in _RESERVED_MISSING_POLICIES:
        raise ValueError(f"{field_label} must be a real DataSource name, got {value!r}")
    return name


class DatasetRouteConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    primary: str
    fallback: list[str] = Field(default_factory=list)
    daily_verify: list[str] = Field(default_factory=list)
    forbid_cross_source_mix: bool = False
    missing_policy: MissingPolicy | None = None

    @field_validator("primary")
    @classmethod
    def _validate_primary(cls, value: str) -> str:
        return _validate_source_name(value, field_label="primary")

    @field_validator("fallback", "daily_verify")
    @classmethod
    def _validate_source_list(cls, values: list[str]) -> list[str]:
        return [_validate_source_name(item, field_label="source list item") for item in values]


class TushareSourceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_calls_per_min: int = Field(default=180, gt=0)
    retry_times: int = Field(default=3, ge=0)
    rate_limit_backoff_secs: tuple[Annotated[float, Field(ge=0, allow_inf_nan=False)], ...] = Field(
        default=(5.0, 20.0, 40.0), min_length=1
    )
    batch_mode: Literal["by_trade_date"] = "by_trade_date"
    financial_batch_mode: FinancialBatchMode = "auto"


class QualityThresholdsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    spot_close_abs_tol_cny: float = Field(default=0.01, ge=0.0)
    spot_turnover_rel_tol: float = Field(default=0.001, ge=0.0)
    spot_turnover_abs_tol_cny: float = Field(default=1000.0, ge=0.0)
    coverage_drop_threshold: float = Field(default=0.05, ge=0.0, le=1.0)
    adj_ratio_rel_tol: float = Field(default=0.005, ge=0.0)


class SourcesConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    datasets: dict[str, DatasetRouteConfig]
    tushare: TushareSourceConfig = Field(default_factory=TushareSourceConfig)
    quality: QualityThresholdsConfig = Field(default_factory=QualityThresholdsConfig)

    @model_validator(mode="before")
    @classmethod
    def _ignore_obsolete_qmt_export_block(cls, data: Any) -> Any:
        if isinstance(data, Mapping) and _REMOVED_QMT_SOURCE in data:
            logger.warning(
                "Ignoring obsolete top-level 'qmt_export' block: QMT market-data ingestion "
                "was removed. Delete this block from your sources.yaml; market data now uses "
                "Tushare + AKShare. QUANT_QMT_EXPORT_DIR is only meaningful for the separate "
                "Phase 4 live file-follower configuration."
            )
            return {k: v for k, v in data.items() if k != _REMOVED_QMT_SOURCE}
        return data

    @model_validator(mode="after")
    def _reject_removed_qmt_routes(self) -> SourcesConfig:
        for dataset_name, route in self.datasets.items():
            route_fields: tuple[tuple[str, list[str]], ...] = (
                ("primary", [route.primary]),
                ("fallback", route.fallback),
                ("daily_verify", route.daily_verify),
            )
            for field_name, values in route_fields:
                if _REMOVED_QMT_SOURCE in values:
                    raise ValueError(
                        f"dataset {dataset_name!r} field {field_name!r} references removed "
                        f"data source {_REMOVED_QMT_SOURCE!r}. QMT market-data ingestion was "
                        "removed; replace it with 'tushare' or 'akshare' in sources.yaml."
                    )
        return self

    @model_validator(mode="after")
    def _validate_financial_pit_route(self) -> SourcesConfig:
        route = self.datasets.get("financial_pit")
        if route is None:
            return self
        if (
            route.primary != "tushare"
            or route.fallback
            or route.forbid_cross_source_mix is not True
        ):
            raise ValueError(
                "dataset 'financial_pit' requires primary='tushare', fallback=[], "
                "and forbid_cross_source_mix=true; cross-source financial PIT mixing "
                "is forbidden"
            )
        return self


class RuntimePathsConfig(BaseModel):
    data_dir: Path = Path("data_store")
    runs_dir: Path = Path("runs")


def load_yaml_config[TModel: BaseModel](path: Path, model_cls: type[TModel]) -> TModel:
    """Load a YAML file and validate it against a Pydantic v2 model."""
    config_path = Path(path)
    if not config_path.is_file():
        raise QuantError(
            code=CFG_INVALID,
            message=f"configuration file not found: {config_path}",
            details={"path": str(config_path)},
        )

    try:
        raw_text = config_path.read_text(encoding="utf-8")
        raw_data = yaml.safe_load(raw_text)
    except (OSError, yaml.YAMLError) as exc:
        raise QuantError(
            code=CFG_INVALID,
            message=f"failed to parse YAML configuration: {config_path}",
            details={"path": str(config_path), "error": str(exc)},
        ) from exc

    if not isinstance(raw_data, dict):
        raise QuantError(
            code=CFG_INVALID,
            message=f"YAML configuration root must be a mapping: {config_path}",
            details={"path": str(config_path), "type": type(raw_data).__name__},
        )

    try:
        return model_cls.model_validate(raw_data)
    except ValidationError as exc:
        error_items = exc.errors()
        summaries: list[str] = []
        for item in error_items[:3]:
            loc = ".".join(str(part) for part in item.get("loc", ()))
            msg = str(item.get("msg", "invalid value"))
            summaries.append(f"{loc}: {msg}" if loc else msg)
        detail_suffix = f" ({'; '.join(summaries)})" if summaries else ""
        raise QuantError(
            code=CFG_INVALID,
            message=(
                f"configuration schema validation failed: {config_path}{detail_suffix}"
            ),
            details={"path": str(config_path), "errors": error_items},
        ) from exc


def load_sources_config(path: Path = Path("config/sources.yaml")) -> SourcesConfig:
    """Load and validate ``config/sources.yaml``."""
    return load_yaml_config(path, SourcesConfig)


def load_capabilities_manifest(
    path: Path = Path("config/capabilities.yaml"),
) -> CapabilitiesManifest:
    """Load and validate ``config/capabilities.yaml``."""
    return load_yaml_config(path, CapabilitiesManifest)


def load_runtime_paths(env: Mapping[str, str] | None = None) -> RuntimePathsConfig:
    """Resolve runtime storage paths with environment variable overrides."""
    source = os.environ if env is None else env
    if _QMT_ENV_VAR in source:
        logger.warning(
            "%s is present but ignored by market-data ingestion: QMT market-data ingestion "
            "was removed (Tushare + AKShare are the built-in sources). Phase 4 live "
            "file-follower configuration remains separate.",
            _QMT_ENV_VAR,
        )
    raw_data_dir = source.get("QUANT_DATA_DIR", "").strip()
    raw_runs_dir = source.get("QUANT_RUNS_DIR", "").strip()

    return RuntimePathsConfig(
        data_dir=Path(raw_data_dir) if raw_data_dir else Path("data_store"),
        runs_dir=Path(raw_runs_dir) if raw_runs_dir else Path("runs"),
    )


__all__ = [
    "DatasetRouteConfig",
    "FinancialBatchMode",
    "MissingPolicy",
    "QualityThresholdsConfig",
    "RuntimePathsConfig",
    "SourcesConfig",
    "TushareSourceConfig",
    "load_capabilities_manifest",
    "load_runtime_paths",
    "load_sources_config",
    "load_yaml_config",
]
