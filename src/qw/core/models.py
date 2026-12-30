"""Frozen core domain models and instrument/board helpers (p1 §2.0)."""

from __future__ import annotations

import numbers
import re
from datetime import date
from decimal import Decimal
from typing import Annotated, Any, Final, Literal

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    Field,
    field_validator,
    model_validator,
)

from qw.core.errors import CFG_INVALID, QuantError

INT64_MAX: Final[int] = (1 << 63) - 1
MARKET_POLICY_FINGERPRINT_RE: Final[re.Pattern[str]] = re.compile(
    r"\Amarket-layer1-v[1-9][0-9]*:[0-9a-f]{64}\Z"
)
FINANCIAL_PIT_POLICY_FINGERPRINT_RE: Final[re.Pattern[str]] = re.compile(
    r"\Afinancial-pit-layer1-v[1-9][0-9]*(?::[0-9a-f]{64})?\Z"
)

Exchange = Literal["XSHG", "XSHE", "XBSE"]
Board = Literal["main", "chinext", "star", "bse"]
AvailabilityBasis = Literal["observed", "estimated"]
QualityLayer = Literal["layer1", "layer2", "layer3"]
QualityScope = Literal["market", "financial_pit"]
QualityStatus = Literal["pass", "warning", "blocked"]
FinancialMetricKind = Literal["flow_ytd", "stock_point", "ratio", "per_share_raw"]

_CANONICAL_RE = re.compile(r"^(XSHG|XSHE|XBSE):([0-9]{6})$")
_SUFFIX_RE = re.compile(r"^([0-9]{6})\.(SH|SZ|BJ|XSHG|XSHE|XBSE)$")
_PREFIX_RE = re.compile(r"^(SH|SZ|BJ)([0-9]{6})$")
_ASCII_SYMBOL_RE = re.compile(r"^[0-9]{6}$")

_EXCHANGE_ALIAS_TO_MIC: dict[str, Exchange] = {
    "SH": "XSHG",
    "XSHG": "XSHG",
    "SZ": "XSHE",
    "XSHE": "XSHE",
    "BJ": "XBSE",
    "XBSE": "XBSE",
}

_MIC_TO_QLIB_PREFIX: dict[str, str] = {
    "XSHG": "SH",
    "XSHE": "SZ",
    "XBSE": "BJ",
}

_TUSHARE_MARKET_TO_BOARD: dict[str, Board] = {
    "主板": "main",
    "中小板": "main",
    "创业板": "chinext",
    "科创板": "star",
    "北交所": "bse",
}

_STOCK_BOARD_RANGES: dict[Exchange, tuple[tuple[int, int, Board], ...]] = {
    "XSHG": (
        (600_000, 601_999, "main"),
        (603_000, 603_999, "main"),
        (605_000, 605_999, "main"),
        (688_000, 689_999, "star"),
    ),
    "XSHE": ((0, 4_999, "main"), (300_000, 309_799, "chinext")),
    "XBSE": (
        (430_000, 439_999, "bse"),
        (830_000, 839_999, "bse"),
        (870_000, 889_999, "bse"),
        (920_000, 929_999, "bse"),
    ),
}


def normalize_instrument_id(raw: str) -> str:
    """Normalize vendor/local security codes to canonical ``{EXCHANGE}:{CODE}`` format."""
    if not isinstance(raw, str):
        raise ValueError(f"instrument_id must be str, got {type(raw).__name__}")
    text = raw.strip().upper()
    if not text:
        raise ValueError("instrument_id must not be empty")

    match = _CANONICAL_RE.match(text)
    if match:
        return f"{match.group(1)}:{match.group(2)}"

    match = _SUFFIX_RE.match(text)
    if match:
        code, suffix = match.group(1), match.group(2)
        return f"{_EXCHANGE_ALIAS_TO_MIC[suffix]}:{code}"

    match = _PREFIX_RE.match(text)
    if match:
        prefix, code = match.group(1), match.group(2)
        return f"{_EXCHANGE_ALIAS_TO_MIC[prefix]}:{code}"

    raise ValueError("invalid instrument_id format")


InstrumentId = Annotated[str, AfterValidator(normalize_instrument_id)]


def to_qlib_symbol(instrument_id: str) -> tuple[str, str]:
    """Convert an instrument ID to ``(UPPER_INSTRUMENT_NAME, lower_dir_name)`` for Qlib."""
    canonical = normalize_instrument_id(instrument_id)
    exchange, code = canonical.split(":")
    prefix = _MIC_TO_QLIB_PREFIX[exchange]
    upper = f"{prefix}{code}"
    return upper, upper.lower()


def classify_stock_symbol(
    symbol: str, *, exchange: str | None = None
) -> tuple[Exchange, Board] | None:
    """Classify a six-digit stock code, optionally restricted to its declared exchange."""
    if not _ASCII_SYMBOL_RE.fullmatch(symbol):
        return None
    number = int(symbol)
    for mic, ranges in _STOCK_BOARD_RANGES.items():
        if exchange is None or exchange == mic:
            for first, last, board in ranges:
                if first <= number <= last:
                    return mic, board
    return None


def derive_board(exchange: str, symbol: str, tushare_market: str | None = None) -> Board:
    """Derive A-share board from ``(exchange, symbol)`` and validate known ``tushare_market``.

    Unlisted ``tushare_market`` labels (e.g. ``"CDR"`` or ``None``/empty) are not treated as
    conflicts and fall through to stock code classification. Conflicts with known labels or
    unrecognized ranges raise ``QuantError(code="CFG_INVALID")``.
    """
    ex = exchange.strip().upper()
    sym = symbol.strip()
    if ex not in _STOCK_BOARD_RANGES or not _ASCII_SYMBOL_RE.fullmatch(sym):
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid exchange/symbol for board derivation: {exchange!r}, {symbol!r}",
            details={"exchange": exchange, "symbol": symbol, "tushare_market": tushare_market},
        )

    classified = classify_stock_symbol(sym, exchange=ex)
    if classified is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"unrecognized stock code range for {ex}:{sym}",
            details={"exchange": ex, "symbol": sym, "tushare_market": tushare_market},
        )

    _, derived = classified
    market_key = tushare_market.strip() if tushare_market is not None else ""
    if market_key in _TUSHARE_MARKET_TO_BOARD:
        expected = _TUSHARE_MARKET_TO_BOARD[market_key]
        if expected != derived:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"tushare_market {market_key!r} ({expected}) conflicts with "
                    f"derived board {derived!r} for {ex}:{sym}"
                ),
                details={
                    "exchange": ex,
                    "symbol": sym,
                    "tushare_market": market_key,
                    "expected_board": expected,
                    "derived_board": derived,
                },
            )

    return derived


class BarRecord(BaseModel):
    trade_date: date
    instrument_id: InstrumentId
    open: float
    high: float
    low: float
    close: float
    pre_close: float | None = None
    volume_shares: int
    turnover_cny: float
    source: str


class DividendEvent(BaseModel):
    instrument_id: InstrumentId
    end_date: date | None = None
    ann_date: date | None = None
    record_date: date | None = None
    ex_date: date
    pay_date: date | None = None
    div_listdate: date | None = None
    cash_div_per_share: Decimal
    bonus_ratio: Decimal
    source: str


class QualityCheckItem(BaseModel):
    check_id: str
    layer: QualityLayer
    severity: Literal["blocker", "warning", "pass"]
    message: str
    affected_count: int = 0
    sample_uri: str | None = None


class _QualitySummaryBase(BaseModel):
    trade_date: date
    layer: QualityLayer
    scope: QualityScope = "market"
    status: QualityStatus
    checked_at: AwareDatetime
    available_at: AwareDatetime
    availability_basis: AvailabilityBasis
    blocker_count: int
    warning_count: int


class QualityReport(_QualitySummaryBase):
    checks: list[QualityCheckItem]
    report_uri: str | None = None
    verified: bool | None = None


class QualityLogRecord(_QualitySummaryBase):
    report_uri: str | None = None
    data_generation: int | None = None
    policy_fingerprint: str | None = None

    @field_validator("data_generation", mode="before")
    @classmethod
    def _validate_data_generation(cls, value: Any) -> int | None:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, numbers.Integral):
            raise ValueError(
                f"data_generation must be a non-negative integer or None, got {value!r}"
            )
        iv = int(value)
        if iv < 0 or iv > INT64_MAX:
            raise ValueError(
                f"data_generation must be within [0, {INT64_MAX}], got {iv}"
            )
        return iv

    @model_validator(mode="after")
    def _validate_policy_fingerprint(self) -> QualityLogRecord:
        if self.policy_fingerprint is None:
            return self
        if self.scope == "market":
            if MARKET_POLICY_FINGERPRINT_RE.match(self.policy_fingerprint) is None:
                raise ValueError(
                    f"invalid market policy_fingerprint format: {self.policy_fingerprint!r}"
                )
        elif self.scope == "financial_pit":
            if FINANCIAL_PIT_POLICY_FINGERPRINT_RE.match(self.policy_fingerprint) is None:
                raise ValueError(
                    f"invalid financial_pit policy_fingerprint format: {self.policy_fingerprint!r}"
                )
        return self


class EndpointCapability(BaseModel):
    status: Literal["verified", "denied", "unavailable", "untested"] = "untested"
    rate_limit_per_min: int | None = None
    verified_at: AwareDatetime | None = None
    note: str = ""


class ProviderCapabilities(BaseModel):
    provider: str
    sdk_version: str | None = None
    datasets: dict[str, EndpointCapability] = Field(default_factory=dict)


class CapabilitiesManifest(BaseModel):
    updated_at: AwareDatetime | None = None
    providers: dict[str, ProviderCapabilities] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _populate_provider_names(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        raw_providers = data.get("providers")
        if not isinstance(raw_providers, dict):
            return data
        normalized_providers: dict[str, Any] = {}
        for key, value in raw_providers.items():
            if isinstance(value, dict) and "provider" not in value:
                normalized_providers[key] = {"provider": key, **value}
            else:
                normalized_providers[key] = value
        return {**data, "providers": normalized_providers}


class RunMeta(BaseModel):
    run_id: str
    command: str
    started_at: AwareDatetime
    finished_at: AwareDatetime
    wall_time_ms: int
    peak_rss_mb: float | None = None
    status: Literal["success", "failed", "blocked"]
    params: dict[str, Any] = Field(default_factory=dict)
    error_code: str | None = None
    artifacts: list[str] = Field(default_factory=list)


__all__ = [
    "AvailabilityBasis",
    "BarRecord",
    "Board",
    "CapabilitiesManifest",
    "DividendEvent",
    "EndpointCapability",
    "Exchange",
    "FinancialMetricKind",
    "InstrumentId",
    "ProviderCapabilities",
    "QualityCheckItem",
    "QualityLayer",
    "QualityLogRecord",
    "QualityReport",
    "QualityScope",
    "QualityStatus",
    "RunMeta",
    "classify_stock_symbol",
    "derive_board",
    "normalize_instrument_id",
    "to_qlib_symbol",
]
