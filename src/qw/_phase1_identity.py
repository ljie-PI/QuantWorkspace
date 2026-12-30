"""Explicit Phase 1 audit intent shared with the standard-library validation runner."""

from datetime import date

SCOPE_FILE = "phase1-stock-identity-scope.json"
POLICY = "tushare-stock-basic-D-T600018.SH"
FINANCIAL_START = date(2023, 1, 1)
FINANCIAL_INSTRUMENT = "XSHG:600000"


def scope_intent(market_start: date, target: date) -> dict[str, str | int]:
    if market_start >= target:
        raise ValueError("identity audit market start must precede target")
    return {
        "policy": POLICY,
        "market_start": market_start.isoformat(),
        "market_target": target.isoformat(),
        "market_prior_sessions": 10,
        "financial_instrument": FINANCIAL_INSTRUMENT,
        "financial_start": FINANCIAL_START.isoformat(),
        "financial_end": target.isoformat(),
    }
