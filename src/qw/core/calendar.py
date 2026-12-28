"""A-share trading calendar helper independent of data/store.py (p1 §2.0)."""

from __future__ import annotations

import re
from bisect import bisect_left, bisect_right
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path

import pyarrow.parquet as pq

from qw.core.errors import CFG_INVALID, QuantError

_COMPACT_DATE_RE = re.compile(r"^[0-9]{8}$")


def _coerce_date(value: object) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            if _COMPACT_DATE_RE.match(text):
                return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
            return date.fromisoformat(text)
        except ValueError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"malformed trading date string: {value!r}",
                details={"value": repr(value), "error": str(exc)},
            ) from exc
    raise QuantError(
        code=CFG_INVALID,
        message=f"invalid trading date value: {value!r}",
        details={"value": repr(value)},
    )


def _coerce_is_open(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in ("1", "true"):
            return True
        if normalized in ("0", "false"):
            return False
    raise QuantError(
        code=CFG_INVALID,
        message=f"invalid is_open flag value: {value!r}",
        details={"value": repr(value)},
    )


class TradingCalendar:
    """In-memory sorted trading calendar supporting open checks, shifts, and ranges."""

    def __init__(self, trading_dates: Sequence[date]) -> None:
        normalized: set[date] = set()
        for item in trading_dates:
            if not isinstance(item, date) or isinstance(item, datetime):
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"trading_dates must contain datetime.date objects, got {item!r}",
                    details={"value": repr(item)},
                )
            normalized.add(item)

        if not normalized:
            raise QuantError(
                code=CFG_INVALID,
                message="trading calendar must contain at least one trading date",
            )

        self._dates: tuple[date, ...] = tuple(sorted(normalized))
        self._index: dict[date, int] = {d: idx for idx, d in enumerate(self._dates)}

    @classmethod
    def from_parquet(cls, path: Path) -> TradingCalendar:
        """Load open trading dates (``is_open == True``) from a Parquet file."""
        cal_path = Path(path)
        if not cal_path.is_file():
            raise QuantError(
                code=CFG_INVALID,
                message=f"trading calendar parquet not found: {cal_path}",
                details={"path": str(cal_path)},
            )

        try:
            table = pq.read_table(cal_path)
        except Exception as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"failed to read trading calendar parquet: {cal_path}",
                details={"path": str(cal_path), "error": str(exc)},
            ) from exc

        columns = set(table.column_names)
        missing = {"trade_date", "is_open"} - columns
        if missing:
            raise QuantError(
                code=CFG_INVALID,
                message=f"trading calendar parquet missing columns: {sorted(missing)}",
                details={"path": str(cal_path), "missing_columns": sorted(missing)},
            )

        raw_dates = table.column("trade_date").to_pylist()
        raw_flags = table.column("is_open").to_pylist()
        open_dates: list[date] = []
        for raw_d, flag in zip(raw_dates, raw_flags, strict=True):
            coerced_date = _coerce_date(raw_d)
            if _coerce_is_open(flag):
                open_dates.append(coerced_date)
        return cls(open_dates)

    def is_open(self, d: date) -> bool:
        """Return True if ``d`` is an open trading day."""
        return d in self._index

    def shift(self, d: date, n: int) -> date:
        """Shift ``d`` by ``n`` trading sessions; raise ``CFG_INVALID`` on out-of-bounds."""
        if d < self._dates[0] or d > self._dates[-1]:
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"date {d.isoformat()} is outside trading calendar span "
                    f"{self._dates[0].isoformat()}..{self._dates[-1].isoformat()}"
                ),
                details={
                    "date": d.isoformat(),
                    "n": n,
                    "calendar_start": self._dates[0].isoformat(),
                    "calendar_end": self._dates[-1].isoformat(),
                },
            )

        if d in self._index:
            target = self._index[d] + n
        else:
            if n == 0:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"date {d.isoformat()} is not a trading day and n=0",
                    details={"date": d.isoformat(), "n": n},
                )
            if n > 0:
                target = bisect_right(self._dates, d) + (n - 1)
            else:
                target = bisect_left(self._dates, d) + n

        if target < 0 or target >= len(self._dates):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"trading calendar shift out of bounds for date={d.isoformat()}, n={n} "
                    f"(calendar spans {self._dates[0].isoformat()}..{self._dates[-1].isoformat()})"
                ),
                details={
                    "date": d.isoformat(),
                    "n": n,
                    "calendar_start": self._dates[0].isoformat(),
                    "calendar_end": self._dates[-1].isoformat(),
                },
            )
        return self._dates[target]

    def range(self, start: date, end: date) -> list[date]:
        """Return ascending open trading dates in inclusive ``[start, end]``."""
        if start > end:
            return []
        left = bisect_left(self._dates, start)
        right = bisect_right(self._dates, end)
        return list(self._dates[left:right])


__all__ = ["TradingCalendar"]
