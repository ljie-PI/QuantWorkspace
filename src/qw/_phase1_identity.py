"""Explicit Phase 1 audit intent shared with the standard-library validation runner."""

from datetime import date

SCOPE_FILE = "phase1-stock-identity-scope.json"
POLICY = "tushare-stock-basic-D-T600018.SH"
MODERN_POLICY = "tushare-600018-modern-v1"
MODERN_START = date(2006, 10, 26)
FINANCIAL_START = date(2023, 1, 1)
FINANCIAL_INSTRUMENT = "XSHG:600000"


def scope_intent(
    market_start: date, target: date, *, warmup_start: date | None = None
) -> dict[str, str | int]:
    if market_start >= target:
        raise ValueError("identity audit market start must precede target")
    scope: dict[str, str | int] = {
        "policy": POLICY,
        "market_start": market_start.isoformat(),
        "market_target": target.isoformat(),
        "market_prior_sessions": 10,
        "financial_instrument": FINANCIAL_INSTRUMENT,
        "financial_start": FINANCIAL_START.isoformat(),
        "financial_end": target.isoformat(),
    }
    if warmup_start is not None:
        if not MODERN_START <= warmup_start <= market_start:
            raise ValueError("warm-up must start between the modern listing and market start")
        scope.update(
            policy=MODERN_POLICY,
            warmup_start=warmup_start.isoformat(),
            modern_listing_start=MODERN_START.isoformat(),
            financial_warmup_start="2022-01-01",
            financial_mode="by_symbol",
        )
    return scope
