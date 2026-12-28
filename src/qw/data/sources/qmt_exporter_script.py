"""Standalone QMT built-in market data exporter script (Python >= 3.6, stdlib only).

Designed to be loaded directly inside the broker QMT client strategy IDE.
Strictly avoids third-party libraries and xtquant/miniQMT (ADR-0005, p1 §2.5).
"""

import csv
import datetime
import hashlib
import io
import json
import os
import sys

# Top-level fallback export directory (Tier 3); editable directly when pasted into QMT IDE.
DEFAULT_EXPORT_DIR = "D:/QuantBridge/qmt"
DEFAULT_SECTORS = ["沪深A股"]
DEFAULT_VOLUME_UNIT = "lot"
DEFAULT_TERMINAL_VERSION = "unknown"

SCHEMA_VERSION = "1.0"
PRODUCER = "qmt_exporter"

BRIDGE_CONFIG_FILENAME = "qmt_bridge_config.json"
HOME_CONFIG_FILENAME = ".quant_qmt_bridge.json"
EXPORT_DIR_ENV = "QUANT_QMT_EXPORT_DIR"

SHANGHAI_TZ = datetime.timezone(datetime.timedelta(hours=8))

DAILY_MARKET_FIELDS = ["open", "high", "low", "close", "volume", "amount", "preClose"]

PREOPEN_COLUMNS = [
    "qmt_code",
    "trade_date",
    "pre_close",
    "up_limit",
    "down_limit",
    "instrument_status",
    "is_suspended",
]

DAILY_COLUMNS = [
    "qmt_code",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "volume",
    "amount",
    "up_limit",
    "down_limit",
    "is_suspended",
]

TICK_COLUMNS = [
    "qmt_code",
    "ts",
    "last_price",
    "open",
    "high",
    "low",
    "pre_close",
    "volume",
    "amount",
    "bid1",
    "ask1",
    "stock_status",
]


def _now_shanghai():
    return datetime.datetime.now(SHANGHAI_TZ)


def _format_iso(dt):
    return dt.replace(microsecond=0).isoformat()


def _today_yyyymmdd():
    return _now_shanghai().strftime("%Y%m%d")


def _normalize_yyyymmdd(raw_date):
    if raw_date is None:
        return _today_yyyymmdd()
    if isinstance(raw_date, (datetime.date, datetime.datetime)):
        return raw_date.strftime("%Y%m%d")
    text = str(raw_date).strip()
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        return digits[:8]
    raise ValueError("cannot normalize trade_date: {!r}".format(raw_date))


def _resolve_script_dir(script_dir=None):
    if script_dir is not None:
        return script_dir
    script_file = globals().get("__file__")
    if script_file:
        return os.path.dirname(os.path.abspath(script_file))
    return os.getcwd()


def _load_json_file(path):
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError("bridge config JSON must be an object: {}".format(path))
    return data


def load_bridge_config(script_dir=None, home_dir=None, env=None):
    """Load exporter configuration using 3-tier precedence.

    1. Sidecar JSON config:
       a) ``<script_dir>/qmt_bridge_config.json``
       b) ``~/.quant_qmt_bridge.json``
    2. Environment variable ``QUANT_QMT_EXPORT_DIR``
    3. Top-level constant ``DEFAULT_EXPORT_DIR``
    """
    env_map = os.environ if env is None else env
    resolved_script_dir = _resolve_script_dir(script_dir)
    resolved_home_dir = os.path.expanduser("~") if home_dir is None else home_dir

    sidecar_data = {}
    config_source = "default"
    candidate_paths = [
        os.path.join(resolved_script_dir, BRIDGE_CONFIG_FILENAME),
        os.path.join(resolved_home_dir, HOME_CONFIG_FILENAME),
    ]
    for candidate in candidate_paths:
        if os.path.isfile(candidate):
            sidecar_data = _load_json_file(candidate)
            config_source = candidate
            break

    raw_export_dir = sidecar_data.get("export_dir")
    if isinstance(raw_export_dir, str) and raw_export_dir.strip():
        export_dir = raw_export_dir.strip()
    else:
        env_dir = env_map.get(EXPORT_DIR_ENV, "")
        if isinstance(env_dir, str) and env_dir.strip():
            export_dir = env_dir.strip()
            if config_source == "default":
                config_source = "env:" + EXPORT_DIR_ENV
        else:
            export_dir = DEFAULT_EXPORT_DIR

    raw_sectors = sidecar_data.get("sectors")
    if isinstance(raw_sectors, list) and raw_sectors:
        sectors = [str(item).strip() for item in raw_sectors if str(item).strip()]
        if not sectors:
            sectors = list(DEFAULT_SECTORS)
    else:
        sectors = list(DEFAULT_SECTORS)

    raw_volume_unit = sidecar_data.get("volume_unit", DEFAULT_VOLUME_UNIT)
    volume_unit = str(raw_volume_unit).strip().lower()
    if volume_unit not in ("lot", "share"):
        raise ValueError("invalid volume_unit in bridge config: {!r}".format(raw_volume_unit))

    enable_intraday_tick = bool(sidecar_data.get("enable_intraday_tick", False))
    terminal_version = (
        str(sidecar_data.get("terminal_version", DEFAULT_TERMINAL_VERSION)).strip()
        or DEFAULT_TERMINAL_VERSION
    )

    return {
        "export_dir": export_dir,
        "sectors": sectors,
        "volume_unit": volume_unit,
        "enable_intraday_tick": enable_intraday_tick,
        "terminal_version": terminal_version,
        "config_source": config_source,
    }


def _resolve_terminal_version(ContextInfo, config):
    cfg_ver = config.get("terminal_version") if isinstance(config, dict) else None
    if cfg_ver and cfg_ver != DEFAULT_TERMINAL_VERSION:
        return str(cfg_ver)
    ctx_ver = getattr(ContextInfo, "version", None)
    if ctx_ver:
        return str(ctx_ver)
    return DEFAULT_TERMINAL_VERSION


def atomic_write_bytes(target_path, raw_bytes):
    """Write ``raw_bytes`` atomically via ``.tmp-<name>`` + ``flush`` + ``fsync`` + ``replace``."""
    parent = os.path.dirname(os.path.abspath(target_path))
    if parent and not os.path.isdir(parent):
        os.makedirs(parent, exist_ok=True)
    filename = os.path.basename(target_path)
    tmp_path = os.path.join(parent, ".tmp-" + filename)
    try:
        with open(tmp_path, "wb") as fh:
            fh.write(raw_bytes)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target_path)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise


def write_atomic_with_fin(
    target_path,
    raw_bytes,
    rows,
    producer=PRODUCER,
    terminal_version=DEFAULT_TERMINAL_VERSION,
    exported_at=None,
):
    """Atomically write ``target_path`` followed by ``<target_path>.fin`` JSON marker."""
    atomic_write_bytes(target_path, raw_bytes)
    fin_payload = {
        "schema_version": SCHEMA_VERSION,
        "file": os.path.basename(target_path),
        "sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "bytes": len(raw_bytes),
        "rows": rows,
        "exported_at": exported_at or _format_iso(_now_shanghai()),
        "producer": producer,
        "terminal_version": terminal_version,
    }
    fin_bytes = (json.dumps(fin_payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    atomic_write_bytes(target_path + ".fin", fin_bytes)
    return target_path


def _encode_csv(columns, rows):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({col: row.get(col, "") for col in columns})
    return buf.getvalue().encode("utf-8")


def _get_active_config(ContextInfo, config=None):
    if config is not None:
        return config
    cached = getattr(ContextInfo, "_qw_bridge_config", None)
    if isinstance(cached, dict):
        return cached
    loaded = load_bridge_config()
    try:
        ContextInfo._qw_bridge_config = loaded
    except (AttributeError, TypeError):
        pass
    return loaded


def _write_csv_export_and_meta(ContextInfo, cfg, filename, columns, rows):
    """Atomically write CSV + ``.fin`` marker and update ``qmt_meta.json`` heartbeat."""
    target_path = os.path.join(cfg["export_dir"], filename)
    now_iso = _format_iso(_now_shanghai())
    terminal_version = _resolve_terminal_version(ContextInfo, cfg)
    raw_bytes = _encode_csv(columns, rows)
    write_atomic_with_fin(
        target_path,
        raw_bytes,
        rows=len(rows),
        producer=PRODUCER,
        terminal_version=terminal_version,
        exported_at=now_iso,
    )
    write_qmt_meta(ContextInfo, config=cfg, exported_at=now_iso)
    return target_path


def write_qmt_meta(ContextInfo, config=None, exported_at=None):
    """Atomically write ``qmt_meta.json`` and its ``.fin`` marker."""
    cfg = _get_active_config(ContextInfo, config)
    now_iso = exported_at or _format_iso(_now_shanghai())
    terminal_version = _resolve_terminal_version(ContextInfo, cfg)
    meta_payload = {
        "python_version": sys.version,
        "terminal_version": terminal_version,
        "sectors_used": list(cfg["sectors"]),
        "volume_unit": cfg["volume_unit"],
        "last_heartbeat_at": now_iso,
    }
    meta_path = os.path.join(cfg["export_dir"], "qmt_meta.json")
    raw_bytes = (json.dumps(meta_payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    return write_atomic_with_fin(
        meta_path,
        raw_bytes,
        rows=None,
        producer=PRODUCER,
        terminal_version=terminal_version,
        exported_at=now_iso,
    )


def get_sector_codes(ContextInfo, sectors):
    """Collect and deduplicate QMT security codes across configured sectors."""
    seen = set()
    codes = []
    for sector in sectors:
        items = ContextInfo.get_stock_list_in_sector(sector) or []
        for code in items:
            code_str = str(code).strip()
            if code_str and code_str not in seen:
                seen.add(code_str)
                codes.append(code_str)
    codes.sort()
    return codes


def _is_missing_value(val):
    if val is None:
        return True
    try:
        if val != val:
            return True
    except (TypeError, ValueError):
        return True
    if isinstance(val, float) and (val == float("inf") or val == float("-inf")):
        return True
    if not isinstance(val, (str, bytes, bool, int, list, tuple, dict, set)):
        try:
            fval = float(val)
            if fval != fval or fval == float("inf") or fval == float("-inf"):
                return True
        except (TypeError, ValueError):
            pass
    return False


def _first_present(mapping, keys, default=""):
    for key in keys:
        if key in mapping and not _is_missing_value(mapping[key]):
            return mapping[key]
    return default


def _parse_bool_flag(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return not _is_missing_value(value) and value != 0
    text = str(value).strip().lower()
    return text in ("1", "true", "yes", "y", "s", "suspended", "halted", "停牌")


def _extract_instrument_detail(detail):
    if not isinstance(detail, dict):
        detail = {}
    pre_close = _first_present(detail, ("PreClose", "pre_close", "preClose"), "")
    up_limit = _first_present(detail, ("UpStopPrice", "up_limit", "UpLimit"), "")
    down_limit = _first_present(detail, ("DownStopPrice", "down_limit", "DownLimit"), "")
    instrument_status = _first_present(detail, ("InstrumentStatus", "instrument_status"), 0)

    explicit_suspended = _first_present(
        detail, ("is_suspended", "IsSuspended", "SuspendFlag"), None
    )
    if explicit_suspended is not None:
        is_suspended = _parse_bool_flag(explicit_suspended)
    else:
        try:
            is_suspended = int(instrument_status) != 0
        except (TypeError, ValueError):
            is_suspended = _parse_bool_flag(instrument_status)

    return {
        "pre_close": pre_close,
        "up_limit": up_limit,
        "down_limit": down_limit,
        "instrument_status": instrument_status,
        "is_suspended": "true" if is_suspended else "false",
    }


def _iter_code_bars(bar_table):
    """Yield ``(yyyymmdd_str, row_mapping)`` pairs without importing third-party libraries."""
    if bar_table is None:
        return
    if hasattr(bar_table, "iterrows"):
        for idx, series in bar_table.iterrows():
            if hasattr(series, "to_dict"):
                row_dict = series.to_dict()
            else:
                row_dict = dict(series)
            yield _normalize_yyyymmdd(idx), row_dict
        return
    if isinstance(bar_table, dict):
        for raw_date, row_dict in bar_table.items():
            if isinstance(row_dict, dict):
                yield _normalize_yyyymmdd(raw_date), row_dict
        return
    if isinstance(bar_table, list):
        for row_dict in bar_table:
            if isinstance(row_dict, dict):
                raw_date = _first_present(row_dict, ("trade_date", "time", "date"), None)
                if raw_date is not None:
                    yield _normalize_yyyymmdd(raw_date), row_dict


def _extract_first_book_price(tick, list_key, scalar_key):
    if scalar_key in tick and not _is_missing_value(tick[scalar_key]):
        return tick[scalar_key]
    levels = tick.get(list_key)
    if isinstance(levels, (list, tuple)) and levels and not _is_missing_value(levels[0]):
        return levels[0]
    return ""


def _epoch_to_iso(ts_val):
    if ts_val > 1e12:
        ts_val = ts_val / 1000.0
    dt = datetime.datetime.fromtimestamp(ts_val, tz=SHANGHAI_TZ)
    return _format_iso(dt)


def _format_tick_ts(raw_ts):
    if _is_missing_value(raw_ts) or raw_ts == "":
        return _format_iso(_now_shanghai())
    if isinstance(raw_ts, (int, float)):
        return _epoch_to_iso(float(raw_ts))
    text = str(raw_ts).strip()
    if text.isdigit() and len(text) >= 10:
        return _epoch_to_iso(float(text))
    for fmt in ("%Y%m%d %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.datetime.strptime(text, fmt).replace(tzinfo=SHANGHAI_TZ)
            return _format_iso(dt)
        except ValueError:
            pass
    return text


def export_preopen(ContextInfo, trade_date=None, config=None):
    """Export pre-open instrument limits and suspension status to ``qmt_preopen_<YYYYMMDD>.csv``."""
    cfg = _get_active_config(ContextInfo, config)
    date_str = _normalize_yyyymmdd(trade_date)
    codes = get_sector_codes(ContextInfo, cfg["sectors"])

    rows = []
    for code in codes:
        detail = _extract_instrument_detail(ContextInfo.get_instrumentdetail(code))
        rows.append(
            {
                "qmt_code": code,
                "trade_date": date_str,
                "pre_close": detail["pre_close"],
                "up_limit": detail["up_limit"],
                "down_limit": detail["down_limit"],
                "instrument_status": detail["instrument_status"],
                "is_suspended": detail["is_suspended"],
            }
        )

    return _write_csv_export_and_meta(
        ContextInfo,
        cfg,
        "qmt_preopen_{}.csv".format(date_str),
        PREOPEN_COLUMNS,
        rows,
    )


def export_daily(ContextInfo, trade_date=None, config=None):
    """Export single-day unadjusted OHLCV bars (``dividend_type='none'``) with limits/status."""
    cfg = _get_active_config(ContextInfo, config)
    date_str = _normalize_yyyymmdd(trade_date)
    codes = get_sector_codes(ContextInfo, cfg["sectors"])

    raw_market = ContextInfo.get_market_data_ex(
        list(DAILY_MARKET_FIELDS),
        codes,
        period="1d",
        start_time=date_str,
        end_time=date_str,
        count=1,
        dividend_type="none",
    ) or {}

    rows = []
    for code in codes:
        bar_table = raw_market.get(code)
        detail = _extract_instrument_detail(ContextInfo.get_instrumentdetail(code))
        matched_bar = None
        for bar_date, bar_row in _iter_code_bars(bar_table):
            if bar_date == date_str:
                matched_bar = bar_row
                break
        if matched_bar is None:
            continue
        rows.append(
            {
                "qmt_code": code,
                "trade_date": date_str,
                "open": _first_present(matched_bar, ("open",), ""),
                "high": _first_present(matched_bar, ("high",), ""),
                "low": _first_present(matched_bar, ("low",), ""),
                "close": _first_present(matched_bar, ("close",), ""),
                "pre_close": _first_present(
                    matched_bar, ("preClose", "pre_close"), detail["pre_close"]
                ),
                "volume": _first_present(matched_bar, ("volume",), 0),
                "amount": _first_present(matched_bar, ("amount",), 0.0),
                "up_limit": detail["up_limit"],
                "down_limit": detail["down_limit"],
                "is_suspended": detail["is_suspended"],
            }
        )

    return _write_csv_export_and_meta(
        ContextInfo,
        cfg,
        "qmt_daily_{}.csv".format(date_str),
        DAILY_COLUMNS,
        rows,
    )


def export_daily_history(ContextInfo, start_time="", end_time="", count=-1, config=None):
    """Historical unadjusted daily backfill helper using ``start_time``/``end_time``/``count``.

    Always requests ``dividend_type='none'`` and emits one atomic ``qmt_daily_<YYYYMMDD>.csv``
    + ``.fin`` per trading date returned.
    """
    cfg = _get_active_config(ContextInfo, config)
    codes = get_sector_codes(ContextInfo, cfg["sectors"])

    raw_market = ContextInfo.get_market_data_ex(
        list(DAILY_MARKET_FIELDS),
        codes,
        period="1d",
        start_time=start_time,
        end_time=end_time,
        count=count,
        dividend_type="none",
    ) or {}

    rows_by_date = {}
    for code in codes:
        bar_table = raw_market.get(code)
        for bar_date, bar_row in _iter_code_bars(bar_table):
            vol = _first_present(bar_row, ("volume",), 0)
            try:
                inferred_suspended = "true" if float(vol) <= 0.0 else "false"
            except (TypeError, ValueError):
                inferred_suspended = "false"
            row = {
                "qmt_code": code,
                "trade_date": bar_date,
                "open": _first_present(bar_row, ("open",), ""),
                "high": _first_present(bar_row, ("high",), ""),
                "low": _first_present(bar_row, ("low",), ""),
                "close": _first_present(bar_row, ("close",), ""),
                "pre_close": _first_present(bar_row, ("preClose", "pre_close"), ""),
                "volume": vol,
                "amount": _first_present(bar_row, ("amount",), 0.0),
                "up_limit": _first_present(bar_row, ("up_limit", "UpStopPrice"), ""),
                "down_limit": _first_present(bar_row, ("down_limit", "DownStopPrice"), ""),
                "is_suspended": inferred_suspended,
            }
            if bar_date not in rows_by_date:
                rows_by_date[bar_date] = []
            rows_by_date[bar_date].append(row)

    now_iso = _format_iso(_now_shanghai())
    terminal_version = _resolve_terminal_version(ContextInfo, cfg)
    exported = {}
    for date_str in sorted(rows_by_date.keys()):
        target_path = os.path.join(cfg["export_dir"], "qmt_daily_{}.csv".format(date_str))
        raw_bytes = _encode_csv(DAILY_COLUMNS, rows_by_date[date_str])
        write_atomic_with_fin(
            target_path,
            raw_bytes,
            rows=len(rows_by_date[date_str]),
            producer=PRODUCER,
            terminal_version=terminal_version,
            exported_at=now_iso,
        )
        exported[date_str] = target_path

    write_qmt_meta(ContextInfo, config=cfg, exported_at=now_iso)
    return exported


def export_tick_snapshot(ContextInfo, config=None):
    """Export intraday full-market tick snapshot to ``qmt_tick_snapshot.csv`` + ``.fin``."""
    cfg = _get_active_config(ContextInfo, config)
    codes = get_sector_codes(ContextInfo, cfg["sectors"])
    raw_ticks = ContextInfo.get_full_tick(codes) or {}

    rows = []
    for code in codes:
        tick = raw_ticks.get(code)
        if not isinstance(tick, dict):
            continue
        rows.append(
            {
                "qmt_code": code,
                "ts": _format_tick_ts(_first_present(tick, ("timetag", "time", "ts"), "")),
                "last_price": _first_present(tick, ("lastPrice", "last_price"), ""),
                "open": _first_present(tick, ("open",), ""),
                "high": _first_present(tick, ("high",), ""),
                "low": _first_present(tick, ("low",), ""),
                "pre_close": _first_present(tick, ("lastClose", "preClose", "pre_close"), ""),
                "volume": _first_present(tick, ("volume",), 0),
                "amount": _first_present(tick, ("amount",), 0.0),
                "bid1": _extract_first_book_price(tick, "bidPrice", "bid1"),
                "ask1": _extract_first_book_price(tick, "askPrice", "ask1"),
                "stock_status": _first_present(tick, ("stockStatus", "stock_status"), 0),
            }
        )

    return _write_csv_export_and_meta(
        ContextInfo,
        cfg,
        "qmt_tick_snapshot.csv",
        TICK_COLUMNS,
        rows,
    )


def export_preopen_callback(ContextInfo):
    """QMT main-thread ``run_time`` callback for 08:55 pre-open export."""
    return export_preopen(ContextInfo)


def export_daily_callback(ContextInfo):
    """QMT main-thread ``run_time`` callback for 15:05 post-close unadjusted daily export."""
    return export_daily(ContextInfo)


def export_tick_snapshot_callback(ContextInfo):
    """QMT main-thread ``run_time`` callback for optional intraday tick snapshot export."""
    return export_tick_snapshot(ContextInfo)


def init(ContextInfo, config=None):
    """Standard QMT strategy entry point: load config, write heartbeat, register timers."""
    cfg = load_bridge_config() if config is None else config
    try:
        ContextInfo._qw_bridge_config = cfg
    except (AttributeError, TypeError):
        pass

    write_qmt_meta(ContextInfo, config=cfg)

    ContextInfo.run_time("export_preopen_callback", "1nDay", "2020-01-01 08:55:00", "SH")
    ContextInfo.run_time("export_daily_callback", "1nDay", "2020-01-01 15:05:00", "SH")
    if cfg.get("enable_intraday_tick", False):
        ContextInfo.run_time(
            "export_tick_snapshot_callback",
            "60nSecond",
            "2020-01-01 09:25:00",
            "SH",
        )


def handlebar(ContextInfo):
    """Standard QMT bar callback (explicit no-op; all exports execute in ``run_time`` callbacks)."""
    return None
