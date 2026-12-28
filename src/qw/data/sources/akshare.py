"""AKShare supplementary & reconciliation DataSource adapter (p1 §2.0–§2.3, ADR-0003)."""

from __future__ import annotations

import importlib
import logging
import re
import time
from collections.abc import Callable, Hashable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pandas as pd

from qw.core.errors import (
    CFG_INVALID,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, normalize_instrument_id, to_qlib_symbol
from qw.core.run_log import SHANGHAI_TZ

logger = logging.getLogger(__name__)

_SH_PREFIX3 = ("600", "601", "603", "605", "688", "689")
_SZ_PREFIX3 = ("000", "001", "002", "003", "300", "301")
_BSE_PREFIX2 = ("43", "83", "87", "88", "92")
_B_SHARE_PREFIX3 = ("900", "200")
_SIX_DIGIT_RE = re.compile(r"^[0-9]{6}$")

_TRADE_CAL_COLS = ["exchange", "trade_date", "is_open"]
_DAILY_COLS = [
    "trade_date",
    "instrument_id",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "volume_shares",
    "turnover_cny",
    "source",
]
_DIVIDEND_COLS = [
    "instrument_id",
    "end_date",
    "ann_date",
    "record_date",
    "ex_date",
    "pay_date",
    "div_listdate",
    "cash_div_per_share",
    "bonus_ratio",
    "source",
]
_INDEX_DAILY_COLS = ["trade_date", "index_id", "open", "high", "low", "close", "source"]
_INDUSTRY_MAP_COLS = [
    "instrument_id",
    "industry_l1",
    "effective_from",
    "effective_to",
    "pit_quality",
    "source",
]

_TEN = Decimal("10")


def _today_shanghai() -> date:
    return datetime.now(SHANGHAI_TZ).date()


def _fmt_date(d: date) -> str:
    return d.strftime("%Y%m%d")


def _parse_optional_date(val: Any) -> date | None:
    if val is None or pd.isna(val):
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    text = str(val).strip()
    if not text or text.lower() in ("none", "nan", "nat", "-"):
        return None
    if len(text) == 8 and text.isdigit():
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    return date.fromisoformat(text[:10])


def _to_optional_float(val: Any) -> float | None:
    if val is None or pd.isna(val):
        return None
    return float(val)


def _require_float(val: Any, *, field: str) -> float:
    parsed = _to_optional_float(val)
    if parsed is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"missing required numeric value for field {field!r}",
            details={"field": field},
        )
    return parsed


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or pd.isna(val):
        return None
    text = str(val).strip()
    if not text or text.lower() in ("none", "nan", "-"):
        return None
    return Decimal(text)


def _infer_a_share_instrument_id(raw_code: Any) -> str | None:
    """Convert raw 6-digit or prefixed AKShare A-share code to ``{EXCHANGE}:{CODE}``.

    Returns ``None`` for B-shares (``900xxx``/``200xxx``) or unrecognized symbols.
    """
    if raw_code is None or pd.isna(raw_code):
        return None
    text = str(raw_code).strip().upper()
    if not text:
        return None

    # Already prefixed/suffixed (e.g. SH600000, 600000.SH, XSHG:600000)
    if not _SIX_DIGIT_RE.match(text):
        try:
            canonical = normalize_instrument_id(text)
        except ValueError:
            return None
        _, code = canonical.split(":")
        if code.startswith(_B_SHARE_PREFIX3):
            return None
        return canonical

    if text.startswith(_B_SHARE_PREFIX3):
        return None
    if text[:3] in _SH_PREFIX3:
        return f"XSHG:{text}"
    if text[:3] in _SZ_PREFIX3:
        return f"XSHE:{text}"
    if text[:2] in _BSE_PREFIX2:
        return f"XBSE:{text}"
    return None


def _first_present(rec: Mapping[Hashable, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in rec:
            val = rec[key]
            if val is not None and not pd.isna(val):
                return val
    return None


def _dividend_report_periods(start: date, end: date) -> list[str]:
    """Generate semi-annual/annual EastMoney report periods covering ``[start, end]``."""
    periods: list[str] = []
    for year in range(start.year - 1, end.year + 1):
        periods.append(f"{year}0630")
        periods.append(f"{year}1231")
    return periods


class AKShareSource:
    """AKShare adapter for post-close spot snapshot, raw single-stock verification,
    per-10-share dividend normalization, trade calendar, index daily, and industry map.
    """

    name: str = "akshare"

    def __init__(
        self,
        *,
        client: Any | None = None,
        retry_times: int = 2,
        backoff_base_sec: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        today_fn: Callable[[], date] = _today_shanghai,
        probe_sample_date: date | None = None,
        sdk_version: str | None = None,
    ) -> None:
        if retry_times < 0:
            raise QuantError(
                code=CFG_INVALID,
                message=f"retry_times must be >= 0, got {retry_times}",
            )
        self.retry_times = retry_times
        self._backoff_base_sec = backoff_base_sec
        self._sleep_fn = sleep_fn
        self._today_fn = today_fn
        self._probe_sample_date = probe_sample_date
        self._sdk_version = sdk_version
        self._client: Any | None = client

    def __repr__(self) -> str:
        return f"AKShareSource(retry_times={self.retry_times})"

    @property
    def sdk_version(self) -> str | None:
        if self._sdk_version is not None:
            return self._sdk_version
        try:
            mod = importlib.import_module("akshare")
            ver = getattr(mod, "__version__", None)
            return str(ver) if ver is not None else None
        except ImportError:
            return None

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            ak = importlib.import_module("akshare")
        except ImportError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message="akshare SDK is not installed; install optional extra 'sources'",
                details={"provider": self.name},
            ) from exc
        ver = getattr(ak, "__version__", None)
        if self._sdk_version is None and ver is not None:
            self._sdk_version = str(ver)
        self._client = ak
        return self._client

    def _call_api(self, endpoint: str, **kwargs: Any) -> pd.DataFrame:
        client = self._get_client()
        fn = getattr(client, endpoint, None)
        if fn is None:
            raise QuantError(
                code=SOURCE_UNSUPPORTED,
                message=f"akshare client does not expose endpoint {endpoint!r}",
                details={"provider": self.name, "endpoint": endpoint},
            )

        attempts = self.retry_times + 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                raw = fn(**kwargs)
                if raw is None:
                    return pd.DataFrame()
                if not isinstance(raw, pd.DataFrame):
                    return pd.DataFrame(raw)
                return raw
            except QuantError:
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < attempts - 1:
                    delay = self._backoff_base_sec * (2**attempt)
                    logger.warning(
                        "akshare %s failed (attempt %d/%d): %s; retrying in %.2fs",
                        endpoint,
                        attempt + 1,
                        attempts,
                        exc,
                        delay,
                    )
                    self._sleep_fn(delay)
                    continue
                raise QuantError(
                    code=SOURCE_RATE_LIMITED,
                    message=f"akshare request failed on {endpoint}: {exc}",
                    details={
                        "provider": self.name,
                        "endpoint": endpoint,
                        "attempts": attempts,
                    },
                ) from None

        raise QuantError(
            code=SOURCE_RATE_LIMITED,
            message=f"akshare request failed on {endpoint}: {last_exc}",
            details={"provider": self.name, "endpoint": endpoint},
        )

    def _unsupported(self, dataset: str, reason: str) -> QuantError:
        return QuantError(
            code=SOURCE_UNSUPPORTED,
            message=f"akshare does not support {dataset}: {reason}",
            details={"provider": self.name, "dataset": dataset},
        )

    # --- Unsupported endpoints (explicitly raise SOURCE_UNSUPPORTED) ---

    def fetch_stock_basic(self) -> pd.DataFrame:
        raise self._unsupported("stock_basic", "historical delisted/LDP list requires tushare")

    def fetch_namechange(self) -> pd.DataFrame:
        raise self._unsupported("namechange", "historical ST namechange intervals require tushare")

    def fetch_adj_factor_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported(
            "adj_factor",
            "ADR-0003 forbids cross-source adj_factor; use tushare exclusively",
        )

    def fetch_daily_basic_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("daily_basic", "daily valuation metrics require tushare")

    def fetch_stk_limit_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("stk_limit", "daily price limits require tushare or qmt_export")

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("suspend", "daily suspend list requires tushare or qmt_export")

    # --- Supported endpoints ---

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        raw = self._call_api("tool_trade_date_hist_sina")
        open_dates: set[date] = set()
        if not raw.empty:
            col = "trade_date" if "trade_date" in raw.columns else raw.columns[0]
            for val in raw[col].tolist():
                parsed = _parse_optional_date(val)
                if parsed is not None and start <= parsed <= end:
                    open_dates.add(parsed)

        rows: list[dict[str, Any]] = []
        cursor = start
        while cursor <= end:
            rows.append(
                {
                    "exchange": "XSHG",
                    "trade_date": cursor,
                    "is_open": cursor in open_dates,
                }
            )
            cursor += timedelta(days=1)

        return pd.DataFrame(rows, columns=_TRADE_CAL_COLS)

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        raw = self._call_api("stock_zh_a_spot_em")
        if raw.empty:
            return pd.DataFrame(columns=_DAILY_COLS)

        snap_date = self._today_fn()
        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            instrument_id = _infer_a_share_instrument_id(rec.get("代码"))
            if instrument_id is None:
                continue

            close_val = _to_optional_float(rec.get("最新价"))
            if close_val is None:
                continue

            open_val = _to_optional_float(rec.get("今开"))
            high_val = _to_optional_float(rec.get("最高"))
            low_val = _to_optional_float(rec.get("最低"))
            pre_close_val = _to_optional_float(rec.get("昨收"))
            vol_lots = _to_optional_float(rec.get("成交量")) or 0.0
            turnover = _to_optional_float(rec.get("成交额")) or 0.0

            rec_date = _parse_optional_date(rec.get("trade_date") or rec.get("日期")) or snap_date
            rows.append(
                {
                    "trade_date": rec_date,
                    "instrument_id": instrument_id,
                    "open": open_val if open_val is not None else close_val,
                    "high": high_val if high_val is not None else close_val,
                    "low": low_val if low_val is not None else close_val,
                    "close": close_val,
                    "pre_close": pre_close_val,
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": turnover,
                    "source": self.name,
                }
            )

        if not rows:
            return pd.DataFrame(columns=_DAILY_COLS)

        df = pd.DataFrame(rows, columns=_DAILY_COLS)
        df = df.drop_duplicates(subset=["trade_date", "instrument_id"], keep="last")
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_daily_by_symbol(
        self,
        instrument_id: str,
        start: date,
        end: date,
    ) -> pd.DataFrame:
        """Fetch raw unadjusted daily bars for a single symbol (Layer 3 targeted verification).

        Strictly passes ``adjust=""`` to prohibit supplier forward/backward adjusted prices.
        """
        canonical = normalize_instrument_id(instrument_id)
        _, code = canonical.split(":")
        raw = self._call_api(
            "stock_zh_a_hist",
            symbol=code,
            period="daily",
            start_date=_fmt_date(start),
            end_date=_fmt_date(end),
            adjust="",  # Hard prohibition: NEVER "qfq" or "hfq"
        )
        if raw.empty:
            return pd.DataFrame(columns=_DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            td = _parse_optional_date(rec.get("日期") or rec.get("date"))
            if td is None or td < start or td > end:
                continue
            vol_lots = _to_optional_float(rec.get("成交量") or rec.get("volume")) or 0.0
            turnover = _to_optional_float(rec.get("成交额") or rec.get("amount")) or 0.0
            rows.append(
                {
                    "trade_date": td,
                    "instrument_id": canonical,
                    "open": _require_float(_first_present(rec, ("开盘", "open")), field="open"),
                    "high": _require_float(_first_present(rec, ("最高", "high")), field="high"),
                    "low": _require_float(_first_present(rec, ("最低", "low")), field="low"),
                    "close": _require_float(_first_present(rec, ("收盘", "close")), field="close"),
                    "pre_close": _to_optional_float(rec.get("昨收")),
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": turnover,
                    "source": self.name,
                }
            )
        if not rows:
            return pd.DataFrame(columns=_DAILY_COLS)
        df = pd.DataFrame(rows, columns=_DAILY_COLS)
        return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
            drop=True
        )

    def fetch_daily_by_date(
        self,
        trade_date: date,
        *,
        symbols: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """Fetch raw daily bars for ``trade_date``.

        - When ``symbols`` is provided, fetches targeted unadjusted bars per symbol.
        - When ``symbols`` is omitted and ``trade_date == today``, uses the single-call
          full-market spot snapshot.
        - For historical dates without ``symbols``, raises ``SOURCE_UNSUPPORTED`` to
          prevent crawling all 5,000 stocks via AKShare (ADR-0003).
        """
        if symbols is not None:
            frames = [self.fetch_daily_by_symbol(sym, trade_date, trade_date) for sym in symbols]
            non_empty = [f for f in frames if not f.empty]
            if not non_empty:
                return pd.DataFrame(columns=_DAILY_COLS)
            df = pd.concat(non_empty, ignore_index=True)
            return df.sort_values(["trade_date", "instrument_id"], kind="mergesort").reset_index(
                drop=True
            )

        if trade_date != self._today_fn():
            raise self._unsupported(
                "daily",
                "full-market historical daily crawl by trade_date is disabled on akshare; "
                "pass explicit symbols or use fetch_daily_by_symbol for targeted verification",
            )

        spot = self.fetch_market_spot_snapshot()
        if spot.empty:
            return spot
        return spot.loc[spot["trade_date"] == trade_date].reset_index(drop=True)

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        """Fetch implemented dividends and convert AKShare per-10-share values via ``÷ 10``."""
        if start > end:
            return pd.DataFrame(columns=_DIVIDEND_COLS)
        rows: list[dict[str, Any]] = []
        for period in _dividend_report_periods(start, end):
            raw = self._call_api("stock_fhps_em", date=period)
            if raw.empty:
                continue
            period_date = _parse_optional_date(period)

            for rec in raw.to_dict(orient="records"):
                # Filter to implemented dividends when progress column is present
                progress = _first_present(rec, ("方案进度", "进度"))
                if progress is not None and "实施" not in str(progress):
                    continue

                ex_d = _parse_optional_date(_first_present(rec, ("除权除息日", "ex_date")))
                if ex_d is None or ex_d < start or ex_d > end:
                    continue

                instrument_id = _infer_a_share_instrument_id(rec.get("代码"))
                if instrument_id is None:
                    continue

                cash_per_10 = _to_decimal(
                    _first_present(rec, ("现金分红-现金分红比例", "派息(每10股)", "派息"))
                )
                cash_per_share = (cash_per_10 / _TEN) if cash_per_10 is not None else Decimal("0")

                total_bonus_per_10 = _to_decimal(
                    _first_present(rec, ("送转股份-送转总比例", "送转总比例"))
                )
                if total_bonus_per_10 is not None:
                    bonus_per_share = total_bonus_per_10 / _TEN
                else:
                    bo_per_10 = _to_decimal(
                        _first_present(rec, ("送转股份-送股比例", "送股(每10股)", "送股"))
                    ) or Decimal("0")
                    co_per_10 = _to_decimal(
                        _first_present(rec, ("送转股份-转股比例", "转增(每10股)", "转增"))
                    ) or Decimal("0")
                    bonus_per_share = (bo_per_10 + co_per_10) / _TEN

                end_d = (
                    _parse_optional_date(_first_present(rec, ("报告期", "分红年度", "end_date")))
                    or period_date
                )
                rows.append(
                    {
                        "instrument_id": instrument_id,
                        "end_date": end_d,
                        "ann_date": _parse_optional_date(
                            _first_present(rec, ("预案公告日", "最新公告日期", "ann_date"))
                        ),
                        "record_date": _parse_optional_date(
                            _first_present(rec, ("股权登记日", "record_date"))
                        ),
                        "ex_date": ex_d,
                        "pay_date": _parse_optional_date(
                            _first_present(rec, ("派息日", "pay_date"))
                        ),
                        "div_listdate": _parse_optional_date(
                            _first_present(rec, ("红股上市日", "div_listdate"))
                        ),
                        "cash_div_per_share": float(cash_per_share),
                        "bonus_ratio": float(bonus_per_share),
                        "source": self.name,
                    }
                )

        if not rows:
            return pd.DataFrame(columns=_DIVIDEND_COLS)

        df = pd.DataFrame(rows, columns=_DIVIDEND_COLS)
        df = df.drop_duplicates(subset=["instrument_id", "end_date", "ex_date"], keep="last")
        return df.sort_values(["ex_date", "instrument_id"], kind="mergesort").reset_index(drop=True)

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        canonical = normalize_instrument_id(index_id)
        _, lower_sym = to_qlib_symbol(canonical)
        client = self._get_client()
        endpoint = (
            "stock_zh_index_daily_em"
            if hasattr(client, "stock_zh_index_daily_em")
            else "stock_zh_index_daily"
        )
        raw = self._call_api(endpoint, symbol=lower_sym)
        if raw.empty:
            return pd.DataFrame(columns=_INDEX_DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            td = _parse_optional_date(rec.get("date") or rec.get("日期"))
            if td is None or td < start or td > end:
                continue
            rows.append(
                {
                    "trade_date": td,
                    "index_id": canonical,
                    "open": float(rec["open"]),
                    "high": float(rec["high"]),
                    "low": float(rec["low"]),
                    "close": float(rec["close"]),
                    "source": self.name,
                }
            )
        if not rows:
            return pd.DataFrame(columns=_INDEX_DAILY_COLS)
        df = pd.DataFrame(rows, columns=_INDEX_DAILY_COLS)
        return df.sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    def fetch_industry_map(self) -> pd.DataFrame:
        boards = self._call_api("stock_board_industry_name_em")
        if boards.empty:
            return pd.DataFrame(columns=_INDUSTRY_MAP_COLS)

        name_col = "板块名称" if "板块名称" in boards.columns else boards.columns[0]
        rows: list[dict[str, Any]] = []
        for board_name_raw in boards[name_col].tolist():
            board_name = str(board_name_raw).strip()
            if not board_name:
                continue
            cons = self._call_api("stock_board_industry_cons_em", symbol=board_name)
            if cons.empty:
                continue
            code_col = "代码" if "代码" in cons.columns else cons.columns[0]
            for raw_code in cons[code_col].tolist():
                instrument_id = _infer_a_share_instrument_id(raw_code)
                if instrument_id is None:
                    continue
                rows.append(
                    {
                        "instrument_id": instrument_id,
                        "industry_l1": board_name,
                        "effective_from": None,
                        "effective_to": None,
                        "pit_quality": "current_snapshot_approx",
                        "source": self.name,
                    }
                )

        if not rows:
            return pd.DataFrame(columns=_INDUSTRY_MAP_COLS)

        df = pd.DataFrame(rows, columns=_INDUSTRY_MAP_COLS)
        df = df.drop_duplicates(subset=["instrument_id"], keep="first")
        return df.sort_values("instrument_id", kind="mergesort").reset_index(drop=True)

    def _probe_one(self, fn: Callable[[], pd.DataFrame]) -> EndpointCapability:
        now = datetime.now(SHANGHAI_TZ)
        try:
            df = fn()
            return EndpointCapability(
                status="verified",
                verified_at=now,
                note=f"ok (rows={len(df)})",
            )
        except QuantError as exc:
            return EndpointCapability(
                status="unavailable",
                verified_at=now,
                note=exc.message,
            )
        except Exception as exc:
            return EndpointCapability(
                status="unavailable",
                verified_at=now,
                note=str(exc),
            )

    def probe(self) -> dict[str, EndpointCapability]:
        sample_end = self._probe_sample_date or self._today_fn()
        sample_start = sample_end - timedelta(days=14)
        sample_date = sample_end

        results: dict[str, EndpointCapability] = {}

        def _probe_trade_cal() -> pd.DataFrame:
            nonlocal sample_date
            cal = self.fetch_trade_cal(sample_start, sample_end)
            if not cal.empty:
                open_rows = cal.loc[cal["is_open"]]
                if not open_rows.empty:
                    sample_date = open_rows["trade_date"].iloc[-1]
            return cal

        def _probe_industry_minimal() -> pd.DataFrame:
            boards = self._call_api("stock_board_industry_name_em")
            if boards.empty:
                return boards
            name_col = "板块名称" if "板块名称" in boards.columns else boards.columns[0]
            first_board = str(boards[name_col].iloc[0]).strip()
            return self._call_api("stock_board_industry_cons_em", symbol=first_board)

        results["trade_cal"] = self._probe_one(_probe_trade_cal)
        results["daily"] = self._probe_one(
            lambda: self.fetch_daily_by_symbol("XSHG:600000", sample_date, sample_date)
        )
        results["dividend"] = self._probe_one(
            lambda: self._call_api("stock_fhps_em", date=f"{sample_date.year - 1}1231")
        )
        results["index_daily"] = self._probe_one(
            lambda: self.fetch_index_daily("XSHG:000300", sample_start, sample_date)
        )
        results["industry_map"] = self._probe_one(_probe_industry_minimal)
        results["market_spot"] = self._probe_one(self.fetch_market_spot_snapshot)
        return results


__all__ = ["AKShareSource"]
