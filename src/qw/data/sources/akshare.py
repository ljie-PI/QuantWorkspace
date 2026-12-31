"""AKShare supplementary & reconciliation DataSource adapter (p1 §2.0–§2.3, ADR-0003)."""

from __future__ import annotations

import importlib
import logging
import time
from collections.abc import Callable, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

import pandas as pd

from qw.core.errors import (
    CFG_INVALID,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import EndpointCapability, normalize_instrument_id, to_qlib_symbol
from qw.core.run_log import SHANGHAI_TZ
from qw.data.sources._common import (
    DAILY_COLS,
    DIVIDEND_COLS,
    INDEX_DAILY_COLS,
    INDUSTRY_MAP_COLS,
    TRADE_CAL_COLS,
    admit_stock_code,
    first_present,
    fmt_date,
    parse_optional_date,
    parse_required_date,
    require_float,
    stock_rows,
    to_decimal,
    to_optional_float,
    today_shanghai,
)

logger = logging.getLogger(__name__)

_TEN = Decimal("10")
_REPORT_QUARTER_ENDS: tuple[tuple[int, int], ...] = (
    (3, 31),
    (6, 30),
    (9, 30),
    (12, 31),
)


def _trade_date(value: Any) -> date:
    try:
        return parse_required_date(value, field="trade_date")
    except (TypeError, ValueError) as exc:
        raise QuantError(CFG_INVALID, "invalid AKShare trade_date") from exc


def _invalid_payload(endpoint: str, reason: str) -> QuantError:
    return QuantError(
        CFG_INVALID,
        f"invalid AKShare table for {endpoint}: {reason}",
        details={"upstream_payload_invalid": True},
    )


def _is_eastmoney_interruption(exc: Exception) -> bool:
    # Match the SDK and its optional transports without importing them.
    return 429 in (
        getattr(exc, "status_code", None),
        getattr(exc, "code", None),
        getattr(getattr(exc, "response", None), "status_code", None),
    ) or any(
        cls.__name__
        in {
            "RateLimitError",
            "ConnectionError",
            "Timeout",
            "TimeoutError",
            "IncompleteRead",
            "ChunkedEncodingError",
        }
        for cls in type(exc).__mro__
    )


def _dividend_report_periods(
    start: date,
    end: date,
    *,
    upper_bound: date | None = None,
) -> list[str]:
    """Generate quarterly/semi-annual report period dates bounded by ``min(end, upper_bound)``."""
    effective_end = min(end, upper_bound) if upper_bound is not None else end
    lower_bound = date(start.year - 1, 3, 31)
    if effective_end < lower_bound:
        return []

    periods: list[str] = []
    for year in range(start.year - 1, effective_end.year + 1):
        for month, day in _REPORT_QUARTER_ENDS:
            period_d = date(year, month, day)
            if lower_bound <= period_d <= effective_end:
                periods.append(fmt_date(period_d))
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
        today_fn: Callable[[], date] = today_shanghai,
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
        self._eastmoney_tripped: bool = False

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
        eastmoney = endpoint.endswith("_em")
        if eastmoney and self._eastmoney_tripped:
            raise QuantError(
                SOURCE_RATE_LIMITED, f"AKShare Eastmoney circuit is open; skipped {endpoint}"
            )
        client = self._get_client()
        fn = getattr(client, endpoint, None)
        if fn is None:
            raise QuantError(
                code=SOURCE_UNSUPPORTED,
                message=f"akshare client does not expose endpoint {endpoint!r}",
                details={"provider": self.name, "endpoint": endpoint},
            )

        attempts = 1 if eastmoney or endpoint == "index_zh_daily_sina" else self.retry_times + 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                raw = fn(**kwargs)
                if (
                    not isinstance(raw, pd.DataFrame)
                    or not raw.columns.is_unique
                    or (len(raw.index) and not len(raw.columns))
                ):
                    raise _invalid_payload(endpoint, "expected a DataFrame with unique columns")
                return raw
            except QuantError:
                raise
            except Exception as exc:
                last_exc = exc
                interrupted = eastmoney and _is_eastmoney_interruption(exc)
                if interrupted:
                    self._eastmoney_tripped = True
                    logger.warning("AKShare Eastmoney circuit opened on %s: %s", endpoint, exc)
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
                reason = (
                    "network_error"
                    if interrupted or isinstance(exc, (TimeoutError, ConnectionError))
                    else "upstream_error"
                )
                raise QuantError(
                    code=SOURCE_RATE_LIMITED,
                    message=f"akshare request failed on {endpoint}: {exc}",
                    details={
                        "provider": self.name,
                        "endpoint": endpoint,
                        "attempts": attempts,
                        "reason": reason,
                    },
                ) from None

        raise QuantError(
            code=SOURCE_RATE_LIMITED,
            message=f"akshare request failed on {endpoint}: {last_exc}",
            details={"provider": self.name, "endpoint": endpoint, "reason": "upstream_error"},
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
        raise self._unsupported("stk_limit", "daily price limits require tushare")

    def fetch_suspend_by_date(self, trade_date: date) -> pd.DataFrame:
        raise self._unsupported("suspend", "daily suspend list requires tushare")

    # --- Financial PIT protocol methods (explicitly unsupported, ADR-0006) ---

    def resolve_financial_batch_mode(self) -> Literal["vip", "by_symbol"]:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    def fetch_financial_pit_by_period(self, period: date) -> pd.DataFrame:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    def fetch_financial_pit_by_ann_date(self, ann_date: date) -> pd.DataFrame:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    def fetch_financial_pit_by_symbol(
        self,
        instrument_id: str,
        start: date | None = None,
        end: date | None = None,
    ) -> pd.DataFrame:
        raise self._unsupported(
            "financial_pit",
            "ADR-0006 requires tushare as the sole financial PIT primary source",
        )

    # --- Supported endpoints ---

    def fetch_trade_cal(self, start: date, end: date) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=TRADE_CAL_COLS)
        raw = self._call_api("calendar_trade_date_hist_sina")
        if raw.empty:
            return pd.DataFrame(columns=TRADE_CAL_COLS)

        if "trade_date" not in raw.columns:
            raise QuantError(CFG_INVALID, "AKShare Sina calendar missing trade_date")
        open_dates = {_trade_date(value) for value in raw["trade_date"]}

        rows: list[dict[str, Any]] = []
        cursor = max(start, min(open_dates))
        covered_end = min(end, max(open_dates))
        while cursor <= covered_end:
            rows.append(
                {
                    "exchange": "XSHG",
                    "trade_date": cursor,
                    "is_open": cursor in open_dates,
                }
            )
            cursor += timedelta(days=1)

        return pd.DataFrame(rows, columns=TRADE_CAL_COLS)

    def fetch_market_spot_snapshot(self) -> pd.DataFrame:
        endpoint = "stock_zh_a_spot_em"
        raw = self._call_api(endpoint)
        if not raw.empty:
            missing = {"代码", "最新价", "成交额"}.difference(raw.columns)
            if missing:
                raise _invalid_payload(endpoint, f"missing required columns {sorted(missing)}")
            raw = raw.assign(
                **{col: pd.to_numeric(raw[col], errors="coerce") for col in ("最新价", "成交额")}
            )
        snap_date = self._today_fn()
        rows: list[dict[str, Any]] = []
        for instrument_id, rec in stock_rows(raw, self.name, "market_spot", "代码"):
            open_val = to_optional_float(rec.get("今开"))
            high_val = to_optional_float(rec.get("最高"))
            low_val = to_optional_float(rec.get("最低"))
            pre_close_val = to_optional_float(rec.get("昨收"))
            vol_lots = to_optional_float(rec.get("成交量")) or 0.0
            turnover = to_optional_float(rec.get("成交额"))

            rec_date = snap_date
            if "trade_date" in rec or "日期" in rec:
                try:
                    rec_date = _trade_date(first_present(rec, ("trade_date", "日期")))
                except QuantError as exc:
                    raise _invalid_payload(endpoint, "invalid trade_date") from exc
            rows.append(
                {
                    "trade_date": rec_date,
                    "instrument_id": instrument_id,
                    "open": open_val,
                    "high": high_val,
                    "low": low_val,
                    "close": rec["最新价"],
                    "pre_close": pre_close_val,
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": turnover,
                    "source": self.name,
                }
            )

        if not rows:
            return pd.DataFrame(columns=DAILY_COLS)

        df = pd.DataFrame(rows, columns=DAILY_COLS)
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
        if start > end:
            return pd.DataFrame(columns=DAILY_COLS)
        canonical, reason = admit_stock_code(instrument_id)
        if canonical is None:
            raise QuantError(CFG_INVALID, f"invalid AKShare daily stock instrument: {reason}")
        _, code = canonical.split(":")
        raw = self._call_api(
            "stock_zh_a_hist_em",
            symbol=code,
            period="daily",
            start_date=fmt_date(start),
            end_date=fmt_date(end),
            adjust="",  # Hard prohibition: NEVER "qfq" or "hfq"
        )
        if raw.empty:
            return pd.DataFrame(columns=DAILY_COLS)

        code_column = "股票代码" if "股票代码" in raw.columns else "代码"
        if code_column not in raw.columns:
            # Some single-symbol responses omit the code bound to the request.
            raw = raw.assign(**{code_column: canonical})
        rows: list[dict[str, Any]] = []
        for _, rec in stock_rows(raw, self.name, "daily", code_column, expected_id=canonical):
            td = _trade_date(first_present(rec, ("日期", "date")))
            if td < start or td > end:
                continue
            vol_lots = require_float(first_present(rec, ("成交量", "volume")), field="volume")
            turnover = require_float(first_present(rec, ("成交额", "amount")), field="amount")
            rows.append(
                {
                    "trade_date": td,
                    "instrument_id": canonical,
                    "open": require_float(first_present(rec, ("开盘", "open")), field="open"),
                    "high": require_float(first_present(rec, ("最高", "high")), field="high"),
                    "low": require_float(first_present(rec, ("最低", "low")), field="low"),
                    "close": require_float(first_present(rec, ("收盘", "close")), field="close"),
                    "pre_close": to_optional_float(first_present(rec, ("昨收", "pre_close"))),
                    "volume_shares": int(round(vol_lots * 100.0)),
                    "turnover_cny": turnover,
                    "source": self.name,
                }
            )
        if not rows:
            return pd.DataFrame(columns=DAILY_COLS)
        df = pd.DataFrame(rows, columns=DAILY_COLS)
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
          full-market spot snapshot and drops rows with incomplete OHLC rather than
          fabricating ``open = high = low = close``.
        - For historical dates without ``symbols``, raises ``SOURCE_UNSUPPORTED`` to
          prevent crawling all 5,000 stocks via AKShare (ADR-0003).
        """
        if symbols is not None:
            frames = [self.fetch_daily_by_symbol(sym, trade_date, trade_date) for sym in symbols]
            non_empty = [f for f in frames if not f.empty]
            if not non_empty:
                return pd.DataFrame(columns=DAILY_COLS)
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
        filtered = (
            spot.loc[spot["trade_date"] == trade_date]
            .dropna(subset=["close"])
            .drop_duplicates(subset=["instrument_id"], keep="last")
            .dropna(subset=["open", "high", "low", "close", "turnover_cny"])
        )
        return filtered.reset_index(drop=True)

    def fetch_dividends(self, start: date, end: date) -> pd.DataFrame:
        """Fetch implemented dividends and convert AKShare per-10-share values via ``÷ 10``."""
        if start > end:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        rows: list[dict[str, Any]] = []
        periods = _dividend_report_periods(start, end, upper_bound=self._today_fn())
        for period in periods:
            raw = self._call_api("stock_fhps_em", date=period)
            period_date = parse_optional_date(period)

            for instrument_id, rec in stock_rows(raw, self.name, "dividend", "代码"):
                progress = first_present(rec, ("方案进度", "进度"))
                if progress is not None and "实施" not in str(progress):
                    continue

                ex_d = parse_optional_date(first_present(rec, ("除权除息日", "ex_date")))
                if ex_d is None or ex_d < start or ex_d > end:
                    continue

                cash_per_10 = to_decimal(
                    first_present(rec, ("现金分红-现金分红比例", "派息(每10股)", "派息"))
                )
                cash_per_share = (cash_per_10 / _TEN) if cash_per_10 is not None else Decimal("0")

                total_bonus_per_10 = to_decimal(
                    first_present(rec, ("送转股份-送转总比例", "送转总比例"))
                )
                if total_bonus_per_10 is not None:
                    bonus_per_share = total_bonus_per_10 / _TEN
                else:
                    bo_per_10 = to_decimal(
                        first_present(rec, ("送转股份-送股比例", "送股(每10股)", "送股"))
                    ) or Decimal("0")
                    co_per_10 = to_decimal(
                        first_present(rec, ("送转股份-转股比例", "转增(每10股)", "转增"))
                    ) or Decimal("0")
                    bonus_per_share = (bo_per_10 + co_per_10) / _TEN

                end_d = (
                    parse_optional_date(first_present(rec, ("报告期", "分红年度", "end_date")))
                    or period_date
                )
                rows.append(
                    {
                        "instrument_id": instrument_id,
                        "end_date": end_d,
                        "ann_date": parse_optional_date(
                            first_present(rec, ("预案公告日", "最新公告日期", "ann_date"))
                        ),
                        "record_date": parse_optional_date(
                            first_present(rec, ("股权登记日", "record_date"))
                        ),
                        "ex_date": ex_d,
                        "pay_date": parse_optional_date(first_present(rec, ("派息日", "pay_date"))),
                        "div_listdate": parse_optional_date(
                            first_present(rec, ("红股上市日", "div_listdate"))
                        ),
                        "cash_div_per_share": float(cash_per_share),
                        "bonus_ratio": float(bonus_per_share),
                        "source": self.name,
                    }
                )

        if not rows:
            return pd.DataFrame(columns=DIVIDEND_COLS)

        df = pd.DataFrame(rows, columns=DIVIDEND_COLS)
        df = df.drop_duplicates(subset=["instrument_id", "end_date", "ex_date"], keep="last")
        return df.sort_values(["ex_date", "instrument_id"], kind="mergesort").reset_index(drop=True)

    def fetch_index_daily(self, index_id: str, start: date, end: date) -> pd.DataFrame:
        if start > end:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)
        canonical = normalize_instrument_id(index_id)
        _, lower_sym = to_qlib_symbol(canonical)
        raw = self._call_api("index_zh_daily_sina", symbol=lower_sym)
        if raw.empty:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)

        rows: list[dict[str, Any]] = []
        for rec in raw.to_dict(orient="records"):
            td = _trade_date(first_present(rec, ("date", "日期")))
            if td < start or td > end:
                continue
            rows.append(
                {
                    "trade_date": td,
                    "index_id": canonical,
                    "open": require_float(first_present(rec, ("open", "开盘")), field="open"),
                    "high": require_float(first_present(rec, ("high", "最高")), field="high"),
                    "low": require_float(first_present(rec, ("low", "最低")), field="low"),
                    "close": require_float(first_present(rec, ("close", "收盘")), field="close"),
                    "source": self.name,
                }
            )
        if not rows:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)
        df = pd.DataFrame(rows, columns=INDEX_DAILY_COLS)
        return df.sort_values("trade_date", kind="mergesort").reset_index(drop=True)

    def _industry_boards(self) -> pd.DataFrame:
        boards = self._call_api("stock_board_industry_name_em")
        if not boards.empty and not {"板块名称", "板块代码"}.issubset(boards.columns):
            raise QuantError(CFG_INVALID, "AKShare industry boards missing name or code")
        return boards

    def fetch_industry_map(self) -> pd.DataFrame:
        boards = self._industry_boards()
        if boards.empty:
            return pd.DataFrame(columns=INDUSTRY_MAP_COLS)

        rows: list[dict[str, Any]] = []
        for board_name_raw, board_code in boards[["板块名称", "板块代码"]].itertuples(
            index=False, name=None
        ):
            board_name = str(board_name_raw).strip()
            if not board_name:
                continue
            cons = self._call_api("stock_board_industry_cons_em", symbol=board_code)
            for instrument_id, _ in stock_rows(cons, self.name, "industry_map", "代码"):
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
            return pd.DataFrame(columns=INDUSTRY_MAP_COLS)

        df = pd.DataFrame(rows, columns=INDUSTRY_MAP_COLS)
        df = df.drop_duplicates(subset=["instrument_id"], keep="first")
        return df.sort_values("instrument_id", kind="mergesort").reset_index(drop=True)

    def _probe_one(
        self,
        fn: Callable[[], pd.DataFrame],
        *,
        require_non_empty: bool = False,
    ) -> EndpointCapability:
        now = datetime.now(SHANGHAI_TZ)
        try:
            df = fn()
            if require_non_empty and df.empty:
                return EndpointCapability(
                    status="unavailable",
                    verified_at=now,
                    note="upstream returned empty dataset",
                )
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
            boards = self._industry_boards()
            if boards.empty:
                return boards
            return self._call_api("stock_board_industry_cons_em", symbol=boards["板块代码"].iloc[0])

        results["trade_cal"] = self._probe_one(_probe_trade_cal, require_non_empty=True)
        results["daily"] = self._probe_one(
            lambda: self.fetch_daily_by_symbol("XSHG:600000", sample_date, sample_date),
            require_non_empty=True,
        )
        results["dividend"] = self._probe_one(
            lambda: self._call_api("stock_fhps_em", date=f"{sample_date.year - 1}1231")
        )
        results["index_daily"] = self._probe_one(
            lambda: self.fetch_index_daily("XSHG:000300", sample_start, sample_date),
            require_non_empty=True,
        )
        results["industry_map"] = self._probe_one(_probe_industry_minimal)
        results["market_spot"] = self._probe_one(self.fetch_market_spot_snapshot)
        return results


__all__ = ["AKShareSource"]
