"""Offline unit and contract tests for QMT built-in exporter and qmt_export adapter (T1.7)."""

from __future__ import annotations

import ast
import csv
import hashlib
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from qw.core.config import QmtExportConfig
from qw.core.errors import (
    DATA_QUALITY_BLOCKER,
    SOURCE_DATA_NOT_READY,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.core.models import BarRecord
from qw.data.sources.base import DataSource

EXPORTER_SCRIPT_PATH = (
    Path(__file__).resolve().parents[2]
    / "src"
    / "qw"
    / "data"
    / "sources"
    / "qmt_exporter_script.py"
)


def _iter_annotation_nodes(tree: ast.AST) -> list[ast.AST]:
    annotations: list[ast.AST] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.arg) and node.annotation is not None:
            annotations.append(node.annotation)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns is not None:
            annotations.append(node.returns)
        elif isinstance(node, ast.AnnAssign):
            annotations.append(node.annotation)
    return annotations


def test_exporter_script_ast_is_stdlib_only_and_python36_compatible() -> None:
    """AST guard: zero third-party/xtquant imports and zero Python 3.7+ syntax."""
    source = EXPORTER_SCRIPT_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(EXPORTER_SCRIPT_PATH))

    stdlib_modules = set(sys.stdlib_module_names)
    forbidden_stdlib_post_36 = {"zoneinfo", "dataclasses", "graphlib", "tomllib"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                assert root != "xtquant", "xtquant import is strictly forbidden"
                assert root != "qw", "exporter script must be standalone without qw imports"
                assert root in stdlib_modules, f"non-stdlib import forbidden: {alias.name}"
                assert root not in forbidden_stdlib_post_36, f"post-3.6 stdlib import: {root}"
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "relative imports are forbidden in standalone QMT script"
            assert node.module is not None
            root = node.module.split(".")[0]
            if root == "__future__":
                imported = {alias.name for alias in node.names}
                assert "annotations" not in imported, (
                    "from __future__ import annotations requires Python >= 3.7"
                )
            else:
                assert root != "xtquant", "xtquant import is strictly forbidden"
                assert root != "qw", "exporter script must be standalone without qw imports"
                assert root in stdlib_modules, f"non-stdlib import forbidden: {node.module}"
                assert root not in forbidden_stdlib_post_36, f"post-3.6 stdlib import: {root}"
        elif isinstance(node, ast.NamedExpr):
            pytest.fail("walrus operator (:=) requires Python >= 3.8")
        elif isinstance(node, ast.Match):
            pytest.fail("match/case requires Python >= 3.10")
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            assert not node.args.posonlyargs, "positional-only args (/) require Python >= 3.8"
        elif isinstance(node, ast.Attribute):
            assert node.attr != "fromisoformat", "fromisoformat requires Python >= 3.7"

    builtin_generic_names = {"list", "dict", "set", "tuple", "frozenset", "type"}
    for ann in _iter_annotation_nodes(tree):
        for sub in ast.walk(ann):
            if isinstance(sub, ast.BinOp) and isinstance(sub.op, ast.BitOr):
                pytest.fail("PEP 604 union syntax (X | Y) requires Python >= 3.10")
            if isinstance(sub, ast.Subscript) and isinstance(sub.value, ast.Name):
                assert sub.value.id not in builtin_generic_names, (
                    f"PEP 585 builtin generic {sub.value.id}[...] requires Python >= 3.9"
                )


def test_exporter_three_tier_config_loading_priority(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter

    script_dir = tmp_path / "script_dir"
    home_dir = tmp_path / "home_dir"
    script_dir.mkdir()
    home_dir.mkdir()

    # Tier 3: falls back to top-level DEFAULT_EXPORT_DIR when no config or env exists
    cfg_default = exporter.load_bridge_config(
        script_dir=str(script_dir),
        home_dir=str(home_dir),
        env={},
    )
    assert cfg_default["export_dir"] == exporter.DEFAULT_EXPORT_DIR
    assert cfg_default["sectors"] == ["沪深A股"]
    assert cfg_default["volume_unit"] == "lot"
    assert cfg_default["enable_intraday_tick"] is False

    # Tier 2: QUANT_QMT_EXPORT_DIR env var overrides DEFAULT_EXPORT_DIR
    env_dir = str(tmp_path / "env_export")
    cfg_env = exporter.load_bridge_config(
        script_dir=str(script_dir),
        home_dir=str(home_dir),
        env={"QUANT_QMT_EXPORT_DIR": env_dir},
    )
    assert cfg_env["export_dir"] == env_dir
    assert cfg_env["sectors"] == ["沪深A股"]

    # Tier 1b: ~/.quant_qmt_bridge.json overrides env var
    home_export = str(tmp_path / "home_export")
    (home_dir / ".quant_qmt_bridge.json").write_text(
        json.dumps(
            {
                "export_dir": home_export,
                "sectors": ["沪深A股", "北证A股"],
                "volume_unit": "share",
                "enable_intraday_tick": True,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    cfg_home = exporter.load_bridge_config(
        script_dir=str(script_dir),
        home_dir=str(home_dir),
        env={"QUANT_QMT_EXPORT_DIR": env_dir},
    )
    assert cfg_home["export_dir"] == home_export
    assert cfg_home["sectors"] == ["沪深A股", "北证A股"]
    assert cfg_home["volume_unit"] == "share"
    assert cfg_home["enable_intraday_tick"] is True

    # Tier 1a: script-dir qmt_bridge_config.json overrides ~/.quant_qmt_bridge.json
    sidecar_export = str(tmp_path / "sidecar_export")
    (script_dir / "qmt_bridge_config.json").write_text(
        json.dumps(
            {
                "export_dir": sidecar_export,
                "sectors": ["沪深A股"],
                "volume_unit": "lot",
                "enable_intraday_tick": False,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    cfg_sidecar = exporter.load_bridge_config(
        script_dir=str(script_dir),
        home_dir=str(home_dir),
        env={"QUANT_QMT_EXPORT_DIR": env_dir},
    )
    assert cfg_sidecar["export_dir"] == sidecar_export
    assert cfg_sidecar["sectors"] == ["沪深A股"]
    assert cfg_sidecar["volume_unit"] == "lot"
    assert cfg_sidecar["enable_intraday_tick"] is False

    # Partial sidecar (no export_dir) still respects sectors and falls back to env for export_dir
    (script_dir / "qmt_bridge_config.json").write_text(
        json.dumps({"sectors": ["沪深A股", "北证A股"]}, ensure_ascii=False),
        encoding="utf-8",
    )
    cfg_partial = exporter.load_bridge_config(
        script_dir=str(script_dir),
        home_dir=str(home_dir),
        env={"QUANT_QMT_EXPORT_DIR": env_dir},
    )
    assert cfg_partial["export_dir"] == env_dir
    assert cfg_partial["sectors"] == ["沪深A股", "北证A股"]


class FakeContextInfo:
    """Offline stand-in for QMT built-in ContextInfo."""

    def __init__(
        self,
        *,
        sector_stocks: dict[str, list[str]],
        instrument_details: dict[str, dict[str, Any]],
        market_data: dict[str, Any],
        full_ticks: dict[str, dict[str, Any]] | None = None,
        version: str = "QMT-3.6.test",
    ) -> None:
        self._sector_stocks = sector_stocks
        self._instrument_details = instrument_details
        self._market_data = market_data
        self._full_ticks = full_ticks or {}
        self.version = version
        self.registered_timers: list[tuple[str, str, str, str]] = []
        self.market_data_calls: list[dict[str, Any]] = []

    def run_time(
        self,
        func_name: str,
        time_interval: str,
        start_time: str,
        time_zone: str = "SH",
    ) -> None:
        self.registered_timers.append((func_name, time_interval, start_time, time_zone))

    def get_stock_list_in_sector(self, sector_name: str) -> list[str]:
        return list(self._sector_stocks.get(sector_name, []))

    def get_instrumentdetail(self, code: str) -> dict[str, Any]:
        return dict(self._instrument_details.get(code, {}))

    def get_market_data_ex(
        self,
        fields: list[str],
        stock_code: list[str],
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
    ) -> dict[str, Any]:
        self.market_data_calls.append(
            {
                "fields": list(fields),
                "stock_code": list(stock_code),
                "period": period,
                "start_time": start_time,
                "end_time": end_time,
                "count": count,
                "dividend_type": dividend_type,
            }
        )
        return {code: self._market_data[code] for code in stock_code if code in self._market_data}

    def get_full_tick(self, stock_code: list[str]) -> dict[str, dict[str, Any]]:
        return {
            code: dict(self._full_ticks[code])
            for code in stock_code
            if code in self._full_ticks
        }


def _make_sample_context(*, use_dataframe: bool = False) -> FakeContextInfo:
    if use_dataframe:
        sh_bars: Any = pd.DataFrame(
            [
                {
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 1000,  # 1000 lots = 100,000 shares
                    "amount": 1015000.0,  # avg = 10.15 in [9.8*0.99, 10.5*1.01]
                    "preClose": 9.9,
                }
            ],
            index=["20260706"],
        )
        sz_bars: Any = pd.DataFrame(
            [
                {
                    "open": 20.0,
                    "high": 20.0,
                    "low": 20.0,
                    "close": 20.0,
                    "volume": 0,  # suspended zero volume
                    "amount": 0.0,
                    "preClose": 20.0,
                }
            ],
            index=["20260706"],
        )
    else:
        sh_bars = {
            "20260706": {
                "open": 10.0,
                "high": 10.5,
                "low": 9.8,
                "close": 10.2,
                "volume": 1000,
                "amount": 1015000.0,
                "preClose": 9.9,
            }
        }
        sz_bars = {
            "20260706": {
                "open": 20.0,
                "high": 20.0,
                "low": 20.0,
                "close": 20.0,
                "volume": 0,
                "amount": 0.0,
                "preClose": 20.0,
            }
        }

    return FakeContextInfo(
        sector_stocks={"沪深A股": ["600000.SH", "000001.SZ"], "北证A股": ["430047.BJ"]},
        instrument_details={
            "600000.SH": {
                "PreClose": 9.9,
                "UpStopPrice": 10.89,
                "DownStopPrice": 8.91,
                "InstrumentStatus": 0,
            },
            "000001.SZ": {
                "PreClose": 20.0,
                "UpStopPrice": 22.0,
                "DownStopPrice": 18.0,
                "InstrumentStatus": 1,
            },
            "430047.BJ": {
                "PreClose": 5.0,
                "UpStopPrice": 6.5,
                "DownStopPrice": 3.5,
                "InstrumentStatus": 0,
            },
        },
        market_data={"600000.SH": sh_bars, "000001.SZ": sz_bars},
        full_ticks={
            "600000.SH": {
                "timetag": "20260706 10:15:00",
                "lastPrice": 10.18,
                "open": 10.0,
                "high": 10.3,
                "low": 9.95,
                "lastClose": 9.9,
                "volume": 500,
                "amount": 507500.0,
                "bidPrice": [10.17, 10.16],
                "askPrice": [10.18, 10.19],
                "stockStatus": 0,
            }
        },
    )


def _assert_valid_fin(target_path: Path, expected_rows: int | None) -> dict[str, Any]:
    fin_path = Path(f"{target_path}.fin")
    assert target_path.is_file()
    assert fin_path.is_file()
    raw = target_path.read_bytes()
    fin = json.loads(fin_path.read_text(encoding="utf-8"))
    assert fin["schema_version"] == "1.0"
    assert fin["file"] == target_path.name
    assert fin["sha256"] == hashlib.sha256(raw).hexdigest()
    assert fin["bytes"] == len(raw)
    assert fin["rows"] == expected_rows
    assert fin["producer"] == "qmt_exporter"
    assert fin["exported_at"].endswith("+08:00")
    assert isinstance(fin["terminal_version"], str) and fin["terminal_version"]
    return fin


def test_exporter_init_registers_timers_writes_meta_and_handlebar_is_noop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter

    isolated_home = tmp_path / "isolated_home"
    isolated_script = tmp_path / "isolated_script"
    out_dir = tmp_path / "env_out"
    isolated_home.mkdir()
    isolated_script.mkdir()

    monkeypatch.setattr(os.path, "expanduser", lambda p: str(isolated_home))
    monkeypatch.setattr(
        exporter,
        "_resolve_script_dir",
        lambda script_dir=None: str(isolated_script) if script_dir is None else script_dir,
    )
    monkeypatch.setenv("QUANT_QMT_EXPORT_DIR", str(out_dir))
    ctx = _make_sample_context()

    exporter.init(ctx)
    assert exporter.handlebar(ctx) is None

    timer_funcs = [item[0] for item in ctx.registered_timers]
    assert "export_preopen_callback" in timer_funcs
    assert "export_daily_callback" in timer_funcs
    assert "export_tick_snapshot_callback" not in timer_funcs

    meta_path = out_dir / "qmt_meta.json"
    _assert_valid_fin(meta_path, expected_rows=None)
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    assert meta["python_version"] == sys.version
    assert meta["terminal_version"] == "QMT-3.6.test"
    assert meta["sectors_used"] == ["沪深A股"]
    assert meta["volume_unit"] == "lot"
    assert meta["last_heartbeat_at"].endswith("+08:00")

    # Enabling intraday tick via sidecar config registers the tick timer
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir()
    (cfg_dir / "qmt_bridge_config.json").write_text(
        json.dumps(
            {"export_dir": str(tmp_path / "out2"), "enable_intraday_tick": True},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    ctx2 = _make_sample_context()
    exporter.init(ctx2, config=exporter.load_bridge_config(script_dir=str(cfg_dir), env={}))
    timer_funcs2 = [item[0] for item in ctx2.registered_timers]
    assert "export_tick_snapshot_callback" in timer_funcs2


@pytest.mark.parametrize("use_dataframe", [False, True])
def test_exporter_preopen_daily_and_tick_atomic_fin_exports(
    tmp_path: Path, use_dataframe: bool
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": True,
        "terminal_version": "QMT-3.6.test",
    }
    ctx = _make_sample_context(use_dataframe=use_dataframe)

    preopen_path = Path(exporter.export_preopen(ctx, trade_date="20260706", config=cfg))
    _assert_valid_fin(preopen_path, expected_rows=2)
    with preopen_path.open("r", encoding="utf-8", newline="") as fh:
        preopen_rows = list(csv.DictReader(fh))
    assert list(preopen_rows[0].keys()) == [
        "qmt_code",
        "trade_date",
        "pre_close",
        "up_limit",
        "down_limit",
        "instrument_status",
        "is_suspended",
    ]
    by_code = {r["qmt_code"]: r for r in preopen_rows}
    assert by_code["600000.SH"]["is_suspended"] == "false"
    assert by_code["000001.SZ"]["is_suspended"] == "true"

    daily_path = Path(exporter.export_daily(ctx, trade_date="20260706", config=cfg))
    _assert_valid_fin(daily_path, expected_rows=2)
    assert len(ctx.market_data_calls) == 1
    call = ctx.market_data_calls[0]
    assert call["period"] == "1d"
    assert call["dividend_type"] == "none"
    assert call["fields"] == ["open", "high", "low", "close", "volume", "amount", "preClose"]

    with daily_path.open("r", encoding="utf-8", newline="") as fh:
        daily_rows = list(csv.DictReader(fh))
    assert list(daily_rows[0].keys()) == [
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
    daily_by_code = {r["qmt_code"]: r for r in daily_rows}
    assert float(daily_by_code["600000.SH"]["up_limit"]) == pytest.approx(10.89)
    assert daily_by_code["000001.SZ"]["is_suspended"] == "true"

    tick_path = Path(exporter.export_tick_snapshot(ctx, config=cfg))
    _assert_valid_fin(tick_path, expected_rows=1)
    with tick_path.open("r", encoding="utf-8", newline="") as fh:
        tick_rows = list(csv.DictReader(fh))
    assert list(tick_rows[0].keys()) == [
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
    assert float(tick_rows[0]["bid1"]) == pytest.approx(10.17)
    assert float(tick_rows[0]["ask1"]) == pytest.approx(10.18)

    # No leftover .tmp-* files in export dir
    assert [p for p in tmp_path.iterdir() if p.name.startswith(".tmp-")] == []


def test_exporter_daily_history_backfill_emits_one_file_per_trade_date(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter

    ctx = FakeContextInfo(
        sector_stocks={"沪深A股": ["600000.SH"]},
        instrument_details={"600000.SH": {"PreClose": 10.2, "UpStopPrice": 11.22}},
        market_data={
            "600000.SH": {
                "20260703": {
                    "open": 9.8,
                    "high": 10.0,
                    "low": 9.7,
                    "close": 9.9,
                    "volume": 800,
                    "amount": 788000.0,
                    "preClose": 9.75,
                },
                "20260706": {
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 1000,
                    "amount": 1015000.0,
                    "preClose": 9.9,
                },
            }
        },
    )
    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }

    exported = exporter.export_daily_history(
        ctx,
        start_time="20260703",
        end_time="20260706",
        count=-1,
        config=cfg,
    )
    assert set(exported.keys()) == {"20260703", "20260706"}
    assert ctx.market_data_calls[0]["start_time"] == "20260703"
    assert ctx.market_data_calls[0]["end_time"] == "20260706"
    assert ctx.market_data_calls[0]["count"] == -1
    assert ctx.market_data_calls[0]["dividend_type"] == "none"

    for d, p_str in exported.items():
        path = Path(p_str)
        assert path.name == f"qmt_daily_{d}.csv"
        _assert_valid_fin(path, expected_rows=1)


SHANGHAI_TZ = timezone(timedelta(hours=8))


def test_adapter_implements_datasource_protocol_and_rejects_unsupported_endpoints(
    tmp_path: Path,
) -> None:
    from qw.data.sources.qmt_export import QmtExportDataSource

    source = QmtExportDataSource(export_dir=tmp_path)
    assert isinstance(source, DataSource)
    assert source.name == "qmt_export"

    unsupported_calls = [
        ("fetch_trade_cal", lambda: source.fetch_trade_cal(date(2026, 7, 1), date(2026, 7, 6))),
        ("fetch_stock_basic", lambda: source.fetch_stock_basic()),
        ("fetch_namechange", lambda: source.fetch_namechange()),
        ("fetch_adj_factor_by_date", lambda: source.fetch_adj_factor_by_date(date(2026, 7, 6))),
        ("fetch_daily_basic_by_date", lambda: source.fetch_daily_basic_by_date(date(2026, 7, 6))),
        ("fetch_dividends", lambda: source.fetch_dividends(date(2026, 7, 1), date(2026, 7, 6))),
        (
            "fetch_index_daily",
            lambda: source.fetch_index_daily("XSHG:000300", date(2026, 7, 1), date(2026, 7, 6)),
        ),
        ("fetch_industry_map", lambda: source.fetch_industry_map()),
    ]
    for endpoint_name, fn in unsupported_calls:
        with pytest.raises(QuantError) as exc_info:
            fn()
        assert exc_info.value.code == SOURCE_UNSUPPORTED, f"{endpoint_name} wrong error code"


def test_adapter_probe_unavailable_when_unconfigured_missing_or_empty(tmp_path: Path) -> None:
    from qw.data.sources.qmt_export import QmtExportDataSource

    # Unconfigured env var
    unconfigured = QmtExportDataSource(env={})
    caps_unconfigured = unconfigured.probe()
    assert set(caps_unconfigured.keys()) == {"daily", "stk_limit", "suspend", "market_spot"}
    for cap in caps_unconfigured.values():
        assert cap.status == "unavailable"

    # Non-existent directory
    missing = QmtExportDataSource(export_dir=tmp_path / "does_not_exist")
    caps_missing = missing.probe()
    for cap in caps_missing.values():
        assert cap.status == "unavailable"

    # Empty directory
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    empty_source = QmtExportDataSource(export_dir=empty_dir)
    caps_empty = empty_source.probe()
    for cap in caps_empty.values():
        assert cap.status == "unavailable"


def test_adapter_probe_verified_with_valid_exports_and_handles_tampered_fin(
    tmp_path: Path,
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": True,
        "terminal_version": "QMT-3.6.test",
    }
    ctx = _make_sample_context()
    exporter.export_preopen(ctx, trade_date="20260706", config=cfg)
    daily_path = Path(exporter.export_daily(ctx, trade_date="20260706", config=cfg))

    fixed_now = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    source = QmtExportDataSource(export_dir=tmp_path, clock=lambda: fixed_now)
    caps = source.probe()
    assert caps["daily"].status == "verified"
    assert caps["stk_limit"].status == "verified"
    assert caps["suspend"].status == "verified"
    assert caps["market_spot"].status == "verified"
    assert caps["daily"].verified_at == fixed_now

    # Tamper with daily CSV -> probe must not crash, must mark daily & market_spot unavailable
    daily_path.write_text(daily_path.read_text(encoding="utf-8") + "corrupt\n", encoding="utf-8")
    caps_tampered = source.probe()
    assert caps_tampered["daily"].status == "unavailable"
    assert caps_tampered["market_spot"].status == "unavailable"
    # Preopen is still intact so stk_limit/suspend remain verified
    assert caps_tampered["stk_limit"].status == "verified"
    assert caps_tampered["suspend"].status == "verified"


def test_adapter_roundtrip_daily_stk_limit_suspend_and_exchange_mapping(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import (
        DAILY_COLUMNS,
        STK_LIMIT_COLUMNS,
        SUSPEND_COLUMNS,
        QmtExportDataSource,
    )

    ctx = FakeContextInfo(
        sector_stocks={"沪深A股": ["600000.SH", "000001.SZ"], "北证A股": ["430047.BJ"]},
        instrument_details={
            "600000.SH": {
                "PreClose": 9.9,
                "UpStopPrice": 10.89,
                "DownStopPrice": 8.91,
                "InstrumentStatus": 0,
            },
            "000001.SZ": {
                "PreClose": 20.0,
                "UpStopPrice": 22.0,
                "DownStopPrice": 18.0,
                "InstrumentStatus": 1,
            },
            "430047.BJ": {
                "PreClose": 5.0,
                "UpStopPrice": 6.5,
                "DownStopPrice": 3.5,
                "InstrumentStatus": 0,
            },
        },
        market_data={
            "600000.SH": {
                "20260706": {
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 1000,
                    "amount": 1015000.0,
                    "preClose": 9.9,
                }
            },
            "000001.SZ": {
                "20260706": {
                    "open": 20.0,
                    "high": 20.0,
                    "low": 20.0,
                    "close": 20.0,
                    "volume": 0,
                    "amount": 0.0,
                    "preClose": 20.0,
                }
            },
            "430047.BJ": {
                "20260706": {
                    "open": 5.1,
                    "high": 5.3,
                    "low": 5.0,
                    "close": 5.2,
                    "volume": 200,
                    "amount": 103000.0,
                    "preClose": 5.0,
                }
            },
        },
    )
    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股", "北证A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }
    exporter.export_preopen(ctx, trade_date="20260706", config=cfg)
    exporter.export_daily(ctx, trade_date="20260706", config=cfg)

    source = QmtExportDataSource(
        config=QmtExportConfig(volume_unit="lot"),
        export_dir=tmp_path,
    )
    d = date(2026, 7, 6)

    daily_df = source.fetch_daily_by_date(d)
    assert tuple(daily_df.columns) == DAILY_COLUMNS
    assert len(daily_df) == 3
    by_id = {row["instrument_id"]: row for row in daily_df.to_dict(orient="records")}
    assert set(by_id.keys()) == {"XSHG:600000", "XSHE:000001", "XBSE:430047"}
    assert by_id["XSHG:600000"]["volume_shares"] == 100_000
    assert by_id["XSHG:600000"]["turnover_cny"] == pytest.approx(1_015_000.0)
    assert by_id["XSHG:600000"]["source"] == "qmt_export"
    # Zero-volume suspended stock passes cleanly without false avg-price failure
    assert by_id["XSHE:000001"]["volume_shares"] == 0
    assert by_id["XBSE:430047"]["volume_shares"] == 20_000
    # Every row conforms to frozen BarRecord contract
    for rec in daily_df.to_dict(orient="records"):
        BarRecord.model_validate(rec)

    limit_df = source.fetch_stk_limit_by_date(d)
    assert tuple(limit_df.columns) == STK_LIMIT_COLUMNS
    assert len(limit_df) == 3
    limit_by_id = {row["instrument_id"]: row for row in limit_df.to_dict(orient="records")}
    assert limit_by_id["XSHG:600000"]["up_limit"] == pytest.approx(10.89)
    assert limit_by_id["XBSE:430047"]["down_limit"] == pytest.approx(3.5)

    suspend_df = source.fetch_suspend_by_date(d)
    assert tuple(suspend_df.columns) == SUSPEND_COLUMNS
    assert len(suspend_df) == 1
    assert suspend_df.iloc[0]["instrument_id"] == "XSHE:000001"
    assert suspend_df.iloc[0]["suspend_type"] == "S"
    assert suspend_df.iloc[0]["source"] == "qmt_export"


def test_adapter_ignores_half_written_csv_without_fin(tmp_path: Path) -> None:
    from qw.data.sources.qmt_export import QmtExportDataSource

    fixed_now = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    d = date(2026, 7, 6)

    # Half-written / corrupt-bytes CSVs without .fin marker must NEVER be read
    # and must raise SOURCE_DATA_NOT_READY (not silent empty DataFrame or DATA_QUALITY_BLOCKER).
    (tmp_path / "qmt_daily_20260706.csv").write_bytes(b"\xff\xfeCORRUPT_HALF_WRITTEN_DAILY")
    (tmp_path / "qmt_preopen_20260706.csv").write_bytes(b"\xff\xfeCORRUPT_HALF_WRITTEN_PREOPEN")
    (tmp_path / "qmt_tick_snapshot.csv").write_bytes(b"\xff\xfeCORRUPT_HALF_WRITTEN_TICK")

    source = QmtExportDataSource(export_dir=tmp_path, clock=lambda: fixed_now)

    for dataset, call in (
        ("daily", lambda: source.fetch_daily_by_date(d)),
        ("stk_limit", lambda: source.fetch_stk_limit_by_date(d)),
        ("suspend", lambda: source.fetch_suspend_by_date(d)),
        ("market_spot", lambda: source.fetch_market_spot_snapshot()),
    ):
        with pytest.raises(QuantError) as exc_info:
            call()
        assert exc_info.value.code == SOURCE_DATA_NOT_READY, f"{dataset} wrong error code"
        assert exc_info.value.details.get("source") == "qmt_export"
        assert exc_info.value.details.get("dataset") == dataset
        if dataset != "market_spot":
            assert exc_info.value.details.get("trade_date") == d.isoformat()


def test_adapter_missing_dir_or_file_raises_source_data_not_ready(tmp_path: Path) -> None:
    from qw.data.sources.qmt_export import QmtExportDataSource

    fixed_now = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    d = date(2026, 7, 6)
    empty_dir = tmp_path / "empty_dir"
    empty_dir.mkdir()

    sources = [
        ("unconfigured", QmtExportDataSource(env={}, clock=lambda: fixed_now)),
        (
            "missing_dir",
            QmtExportDataSource(export_dir=tmp_path / "does_not_exist", clock=lambda: fixed_now),
        ),
        ("missing_file", QmtExportDataSource(export_dir=empty_dir, clock=lambda: fixed_now)),
    ]

    for label, src in sources:
        for dataset, call in (
            ("daily", lambda s=src: s.fetch_daily_by_date(d)),
            ("stk_limit", lambda s=src: s.fetch_stk_limit_by_date(d)),
            ("suspend", lambda s=src: s.fetch_suspend_by_date(d)),
            ("market_spot", lambda s=src: s.fetch_market_spot_snapshot()),
        ):
            with pytest.raises(QuantError) as exc_info:
                call()
            assert exc_info.value.code == SOURCE_DATA_NOT_READY, (
                f"{label}/{dataset} wrong error code"
            )
            assert exc_info.value.details.get("source") == "qmt_export"
            assert exc_info.value.details.get("dataset") == dataset
            if dataset != "market_spot":
                assert exc_info.value.details.get("trade_date") == d.isoformat()

        # probe() still cleanly reports unavailable without raising
        caps = src.probe()
        assert all(cap.status == "unavailable" for cap in caps.values())


def test_adapter_finalized_zero_row_csv_returns_empty_dataframe(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import (
        DAILY_COLUMNS,
        STK_LIMIT_COLUMNS,
        SUSPEND_COLUMNS,
        QmtExportDataSource,
    )

    d = date(2026, 7, 6)
    daily_header = (
        b"qmt_code,trade_date,open,high,low,close,pre_close,volume,amount,"
        b"up_limit,down_limit,is_suspended\n"
    )
    preopen_header = (
        b"qmt_code,trade_date,pre_close,up_limit,down_limit,instrument_status,is_suspended\n"
    )
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_daily_20260706.csv"),
        daily_header,
        rows=0,
    )
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_preopen_20260706.csv"),
        preopen_header,
        rows=0,
    )

    source = QmtExportDataSource(export_dir=tmp_path)

    daily_df = source.fetch_daily_by_date(d)
    assert daily_df.empty
    assert tuple(daily_df.columns) == DAILY_COLUMNS

    limit_df = source.fetch_stk_limit_by_date(d)
    assert limit_df.empty
    assert tuple(limit_df.columns) == STK_LIMIT_COLUMNS

    suspend_df = source.fetch_suspend_by_date(d)
    assert suspend_df.empty
    assert tuple(suspend_df.columns) == SUSPEND_COLUMNS

    # Finalized CSV with data rows but 0 limit values / 0 suspended stocks also returns empty DF
    d2 = date(2026, 7, 7)
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_preopen_20260707.csv"),
        (
            b"qmt_code,trade_date,pre_close,up_limit,down_limit,instrument_status,is_suspended\n"
            b"600000.SH,20260707,10.2,,,0,false\n"
        ),
        rows=1,
    )
    limit_df2 = source.fetch_stk_limit_by_date(d2)
    assert limit_df2.empty
    assert tuple(limit_df2.columns) == STK_LIMIT_COLUMNS

    suspend_df2 = source.fetch_suspend_by_date(d2)
    assert suspend_df2.empty
    assert tuple(suspend_df2.columns) == SUSPEND_COLUMNS


def test_adapter_require_fin_marker_false_distinguishes_missing_vs_zero_row(
    tmp_path: Path,
) -> None:
    from qw.data.sources.qmt_export import (
        DAILY_COLUMNS,
        STK_LIMIT_COLUMNS,
        SUSPEND_COLUMNS,
        QmtExportDataSource,
    )

    fixed_now = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    d = date(2026, 7, 6)
    source = QmtExportDataSource(
        config=QmtExportConfig(require_fin_marker=False),
        export_dir=tmp_path,
        clock=lambda: fixed_now,
    )

    # Missing files still raise SOURCE_DATA_NOT_READY even with require_fin_marker=False
    for call in (
        lambda: source.fetch_daily_by_date(d),
        lambda: source.fetch_stk_limit_by_date(d),
        lambda: source.fetch_suspend_by_date(d),
        lambda: source.fetch_market_spot_snapshot(),
    ):
        with pytest.raises(QuantError) as exc_info:
            call()
        assert exc_info.value.code == SOURCE_DATA_NOT_READY

    # Existing 0-row CSVs (without .fin) return empty DataFrames with expected columns
    (tmp_path / "qmt_daily_20260706.csv").write_text(
        "qmt_code,trade_date,open,high,low,close,pre_close,volume,amount,"
        "up_limit,down_limit,is_suspended\n",
        encoding="utf-8",
    )
    (tmp_path / "qmt_preopen_20260706.csv").write_text(
        "qmt_code,trade_date,pre_close,up_limit,down_limit,instrument_status,is_suspended\n",
        encoding="utf-8",
    )

    daily_df = source.fetch_daily_by_date(d)
    assert daily_df.empty
    assert tuple(daily_df.columns) == DAILY_COLUMNS

    limit_df = source.fetch_stk_limit_by_date(d)
    assert limit_df.empty
    assert tuple(limit_df.columns) == STK_LIMIT_COLUMNS

    suspend_df = source.fetch_suspend_by_date(d)
    assert suspend_df.empty
    assert tuple(suspend_df.columns) == SUSPEND_COLUMNS


def test_adapter_raises_blocker_on_sha256_schema_and_row_tamper(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }
    ctx = _make_sample_context()
    daily_path = Path(exporter.export_daily(ctx, trade_date="20260706", config=cfg))
    fin_path = Path(f"{daily_path}.fin")
    original_bytes = daily_path.read_bytes()
    original_fin = fin_path.read_text(encoding="utf-8")

    source = QmtExportDataSource(export_dir=tmp_path)

    # 1. Same-byte-length tamper -> triggers sha256 mismatch specifically
    tampered_bytes = original_bytes.replace(b"10.2", b"10.3", 1)
    assert len(tampered_bytes) == len(original_bytes)
    assert tampered_bytes != original_bytes
    daily_path.write_bytes(tampered_bytes)
    with pytest.raises(QuantError) as exc_info:
        source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert "sha256" in exc_info.value.message.lower()

    # 2. Invalid .fin JSON schema (missing required field / bad version)
    daily_path.write_bytes(original_bytes)
    bad_fin = json.loads(original_fin)
    bad_fin["schema_version"] = "9.9"
    fin_path.write_text(json.dumps(bad_fin), encoding="utf-8")
    with pytest.raises(QuantError) as exc_info2:
        source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_info2.value.code == DATA_QUALITY_BLOCKER

    # 3. Row count mismatch in .fin
    wrong_rows_fin = json.loads(original_fin)
    wrong_rows_fin["rows"] = 999
    fin_path.write_text(json.dumps(wrong_rows_fin), encoding="utf-8")
    with pytest.raises(QuantError) as exc_info3:
        source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_info3.value.code == DATA_QUALITY_BLOCKER
    assert "row count" in exc_info3.value.message.lower()

    # 4. .fin points to a different filename
    wrong_file_fin = json.loads(original_fin)
    wrong_file_fin["file"] = "other.csv"
    fin_path.write_text(json.dumps(wrong_file_fin), encoding="utf-8")
    with pytest.raises(QuantError) as exc_info4:
        source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_info4.value.code == DATA_QUALITY_BLOCKER


def test_adapter_volume_unit_lot_vs_share_and_avg_price_mismatch_blocker(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    # Export data where volume is in SHARES (100,000 shares, amount = 1,015,000 CNY -> avg 10.15)
    ctx_shares = FakeContextInfo(
        sector_stocks={"沪深A股": ["600000.SH"]},
        instrument_details={"600000.SH": {"PreClose": 9.9, "InstrumentStatus": 0}},
        market_data={
            "600000.SH": {
                "20260706": {
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 100_000,  # already in shares!
                    "amount": 1_015_000.0,
                    "preClose": 9.9,
                }
            }
        },
    )
    cfg_shares = {
        "export_dir": str(tmp_path / "shares"),
        "sectors": ["沪深A股"],
        "volume_unit": "share",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }
    exporter.export_daily(ctx_shares, trade_date="20260706", config=cfg_shares)

    # Reading share data with volume_unit="share" succeeds
    ok_share_source = QmtExportDataSource(
        config=QmtExportConfig(volume_unit="share"),
        export_dir=tmp_path / "shares",
    )
    df_share = ok_share_source.fetch_daily_by_date(date(2026, 7, 6))
    assert df_share.iloc[0]["volume_shares"] == 100_000

    # Reading share data with wrong volume_unit="lot" -> avg_price = 0.1015 -> DATA_QUALITY_BLOCKER
    wrong_lot_source = QmtExportDataSource(
        config=QmtExportConfig(volume_unit="lot"),
        export_dir=tmp_path / "shares",
    )
    with pytest.raises(QuantError) as exc_lot:
        wrong_lot_source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_lot.value.code == DATA_QUALITY_BLOCKER
    assert "volume_unit" in exc_lot.value.message

    # Export data where volume is in LOTS (1,000 lots = 100,000 shares)
    cfg_lots = {
        "export_dir": str(tmp_path / "lots"),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }
    exporter.export_daily(_make_sample_context(), trade_date="20260706", config=cfg_lots)

    # Reading lot data with wrong volume_unit="share" -> avg_price = 1015.0 -> DATA_QUALITY_BLOCKER
    wrong_share_source = QmtExportDataSource(
        config=QmtExportConfig(volume_unit="share"),
        export_dir=tmp_path / "lots",
    )
    with pytest.raises(QuantError) as exc_share:
        wrong_share_source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_share.value.code == DATA_QUALITY_BLOCKER
    assert "volume_unit" in exc_share.value.message


def test_adapter_market_spot_snapshot_prefers_today_daily_and_enforces_tick_freshness(
    tmp_path: Path,
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": True,
        "terminal_version": "QMT-3.6.test",
    }
    ctx = _make_sample_context()

    # Write intraday tick snapshot with a deterministic exported_at timestamp
    tick_path = Path(exporter.export_tick_snapshot(ctx, config=cfg))
    tick_fin_path = Path(f"{tick_path}.fin")
    tick_fin = json.loads(tick_fin_path.read_text(encoding="utf-8"))
    tick_exported_at = datetime(2026, 7, 6, 10, 15, 0, tzinfo=SHANGHAI_TZ)
    tick_fin["exported_at"] = tick_exported_at.isoformat()
    tick_fin_path.write_text(json.dumps(tick_fin), encoding="utf-8")

    # 1. Intraday fresh tick (age = 30s <= 120s) succeeds
    fresh_source = QmtExportDataSource(
        config=QmtExportConfig(max_snapshot_age_sec=120),
        export_dir=tmp_path,
        clock=lambda: tick_exported_at + timedelta(seconds=30),
    )
    spot_tick = fresh_source.fetch_market_spot_snapshot()
    assert len(spot_tick) == 1
    assert spot_tick.iloc[0]["instrument_id"] == "XSHG:600000"
    assert spot_tick.iloc[0]["close"] == pytest.approx(10.18)
    assert spot_tick.iloc[0]["volume_shares"] == 50_000

    # 2. Half-written today daily (no .fin) is ignored; still reads fresh tick snapshot
    (tmp_path / "qmt_daily_20260706.csv").write_text("corrupt half written", encoding="utf-8")
    spot_still_tick = fresh_source.fetch_market_spot_snapshot()
    assert spot_still_tick.iloc[0]["close"] == pytest.approx(10.18)

    # 3. Stale tick snapshot (age = 300s > 120s) raises DATA_QUALITY_BLOCKER
    stale_source = QmtExportDataSource(
        config=QmtExportConfig(max_snapshot_age_sec=120),
        export_dir=tmp_path,
        clock=lambda: tick_exported_at + timedelta(seconds=300),
    )
    with pytest.raises(QuantError) as exc_stale:
        stale_source.fetch_market_spot_snapshot()
    assert exc_stale.value.code == DATA_QUALITY_BLOCKER
    assert "stale" in exc_stale.value.message.lower()

    # 4. Once today's finalized qmt_daily_<T>.csv + .fin exists, it is preferred over tick
    #    (even hours after close, regardless of tick staleness!)
    exporter.export_daily(ctx, trade_date="20260706", config=cfg)
    post_close_source = QmtExportDataSource(
        config=QmtExportConfig(max_snapshot_age_sec=120),
        export_dir=tmp_path,
        clock=lambda: datetime(2026, 7, 6, 16, 0, 0, tzinfo=SHANGHAI_TZ),
    )
    spot_daily = post_close_source.fetch_market_spot_snapshot()
    assert len(spot_daily) == 2
    by_id = {r["instrument_id"]: r for r in spot_daily.to_dict(orient="records")}
    assert by_id["XSHG:600000"]["close"] == pytest.approx(10.2)


def test_adapter_stk_limit_and_suspend_fallback_to_daily_when_preopen_absent(
    tmp_path: Path,
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }
    exporter.export_daily(_make_sample_context(), trade_date="20260706", config=cfg)

    source = QmtExportDataSource(export_dir=tmp_path)
    limits = source.fetch_stk_limit_by_date(date(2026, 7, 6))
    suspends = source.fetch_suspend_by_date(date(2026, 7, 6))
    assert len(limits) == 2
    assert len(suspends) == 1
    assert suspends.iloc[0]["instrument_id"] == "XSHE:000001"


def test_exporter_callbacks_and_adapter_env_resolution(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": True,
        "terminal_version": "QMT-3.6.test",
    }
    ctx = _make_sample_context()
    exporter.init(ctx, config=cfg)

    preopen_file = Path(exporter.export_preopen_callback(ctx))
    tick_file = Path(exporter.export_tick_snapshot_callback(ctx))
    assert preopen_file.is_file()
    assert Path(f"{preopen_file}.fin").is_file()
    assert tick_file.is_file()
    assert Path(f"{tick_file}.fin").is_file()

    # Adapter resolves export_dir via QUANT_QMT_EXPORT_DIR env mapping
    source = QmtExportDataSource(env={"QUANT_QMT_EXPORT_DIR": str(tmp_path)})
    caps = source.probe()
    assert caps["stk_limit"].status == "verified"
    assert caps["suspend"].status == "verified"
    assert caps["market_spot"].status == "verified"

    # Tampered qmt_meta.json causes probe() to report unavailable cleanly without crashing
    meta_path = tmp_path / "qmt_meta.json"
    meta_path.write_bytes(meta_path.read_bytes() + b" ")
    caps_bad_meta = source.probe()
    for cap in caps_bad_meta.values():
        assert cap.status == "unavailable"


def test_exporter_nan_inf_fallback_whitespace_sectors_epoch_ts_and_non_int_status(
    tmp_path: Path,
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter

    # C4: whitespace-only sectors list falls back to DEFAULT_SECTORS
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir()
    (cfg_dir / "qmt_bridge_config.json").write_text(
        json.dumps({"export_dir": str(tmp_path), "sectors": ["  ", ""]}, ensure_ascii=False),
        encoding="utf-8",
    )
    loaded_cfg = exporter.load_bridge_config(script_dir=str(cfg_dir), home_dir=str(cfg_dir), env={})
    assert loaded_cfg["sectors"] == ["沪深A股"]

    # HV-2/C1: DataFrame with NaN/Inf in preClose falls back to detail["pre_close"]
    # JC-8: non-integer InstrumentStatus ("SUSPENDED") falls back to _parse_bool_flag
    # JC-8: all-digit epoch string in tick timetag formats to +08:00 ISO-8601
    df_with_nan = pd.DataFrame(
        [
            {
                "open": 10.0,
                "high": 10.5,
                "low": 9.8,
                "close": 10.2,
                "volume": 1000,
                "amount": 1_015_000.0,
                "preClose": float("nan"),
            }
        ],
        index=["20260706"],
    )
    ctx = FakeContextInfo(
        sector_stocks={"沪深A股": ["600000.SH", "000001.SZ"]},
        instrument_details={
            "600000.SH": {
                "PreClose": 9.9,
                "UpStopPrice": 10.89,
                "DownStopPrice": 8.91,
                "InstrumentStatus": 0,
            },
            "000001.SZ": {
                "PreClose": float("inf"),
                "UpStopPrice": 22.0,
                "DownStopPrice": 18.0,
                "InstrumentStatus": "SUSPENDED",
            },
        },
        market_data={"600000.SH": df_with_nan},
        full_ticks={
            "600000.SH": {
                "timetag": "1783304100000",  # epoch ms as all-digit string
                "lastPrice": 10.18,
                "open": 10.0,
                "high": 10.3,
                "low": 9.95,
                "lastClose": 9.9,
                "volume": 500,
                "amount": 507_500.0,
                "bidPrice": [float("nan")],
                "askPrice": [10.18],
                "stockStatus": 0,
            }
        },
    )
    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": True,
        "terminal_version": "QMT-3.6.test",
    }

    preopen_path = Path(exporter.export_preopen(ctx, trade_date="20260706", config=cfg))
    with preopen_path.open("r", encoding="utf-8", newline="") as fh:
        preopen_by_code = {r["qmt_code"]: r for r in csv.DictReader(fh)}
    assert preopen_by_code["000001.SZ"]["pre_close"] == ""
    assert preopen_by_code["000001.SZ"]["is_suspended"] == "true"

    daily_path = Path(exporter.export_daily(ctx, trade_date="20260706", config=cfg))
    with daily_path.open("r", encoding="utf-8", newline="") as fh:
        daily_rows = list(csv.DictReader(fh))
    assert daily_rows[0]["pre_close"] == "9.9"

    tick_path = Path(exporter.export_tick_snapshot(ctx, config=cfg))
    with tick_path.open("r", encoding="utf-8", newline="") as fh:
        tick_rows = list(csv.DictReader(fh))
    assert tick_rows[0]["ts"].endswith("+08:00")
    assert tick_rows[0]["ts"].startswith("2026-07-06T")
    assert tick_rows[0]["bid1"] == ""
    assert float(tick_rows[0]["ask1"]) == pytest.approx(10.18)


@pytest.mark.parametrize("bad_value", ["nan", "NaN", "inf", "-inf", "Infinity"])
def test_adapter_rejects_non_finite_floats_in_daily_and_optional_fields(
    tmp_path: Path, bad_value: str
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    # 1. Non-finite required field (close) in daily CSV
    daily_csv = (
        "qmt_code,trade_date,open,high,low,close,pre_close,volume,amount,"
        "up_limit,down_limit,is_suspended\n"
        f"600000.SH,20260706,10.0,10.5,9.8,{bad_value},9.9,1000,1015000.0,10.89,8.91,false\n"
    ).encode()
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_daily_20260706.csv"),
        daily_csv,
        rows=1,
    )
    source = QmtExportDataSource(export_dir=tmp_path)
    with pytest.raises(QuantError) as exc_req:
        source.fetch_daily_by_date(date(2026, 7, 6))
    assert exc_req.value.code == DATA_QUALITY_BLOCKER
    assert "non-finite" in exc_req.value.message.lower()

    # 2. Non-finite optional field (pre_close) in daily CSV
    daily_opt_csv = (
        "qmt_code,trade_date,open,high,low,close,pre_close,volume,amount,"
        "up_limit,down_limit,is_suspended\n"
        f"600000.SH,20260707,10.0,10.5,9.8,10.2,{bad_value},1000,1015000.0,10.89,8.91,false\n"
    ).encode()
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_daily_20260707.csv"),
        daily_opt_csv,
        rows=1,
    )
    with pytest.raises(QuantError) as exc_opt:
        source.fetch_daily_by_date(date(2026, 7, 7))
    assert exc_opt.value.code == DATA_QUALITY_BLOCKER
    assert "non-finite" in exc_opt.value.message.lower()

    # 3. Non-finite optional field (up_limit) in preopen CSV
    preopen_csv = (
        "qmt_code,trade_date,pre_close,up_limit,down_limit,instrument_status,is_suspended\n"
        f"600000.SH,20260706,9.9,{bad_value},8.91,0,false\n"
    ).encode()
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_preopen_20260706.csv"),
        preopen_csv,
        rows=1,
    )
    with pytest.raises(QuantError) as exc_limit:
        source.fetch_stk_limit_by_date(date(2026, 7, 6))
    assert exc_limit.value.code == DATA_QUALITY_BLOCKER
    assert "non-finite" in exc_limit.value.message.lower()


def test_adapter_probe_skips_malformed_date_filenames_without_crashing(tmp_path: Path) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    cfg = {
        "export_dir": str(tmp_path),
        "sectors": ["沪深A股"],
        "volume_unit": "lot",
        "enable_intraday_tick": False,
        "terminal_version": "QMT-3.6.test",
    }
    ctx = _make_sample_context()
    exporter.export_daily(ctx, trade_date="20260706", config=cfg)
    exporter.export_preopen(ctx, trade_date="20260706", config=cfg)

    # Stray invalid calendar dates that look newer lexically than 20260706
    (tmp_path / "qmt_daily_20260230.csv.fin").write_text("{}", encoding="utf-8")
    (tmp_path / "qmt_preopen_20269999.csv.fin").write_text("{}", encoding="utf-8")

    fixed_now = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    source = QmtExportDataSource(export_dir=tmp_path, clock=lambda: fixed_now)
    caps = source.probe()
    assert caps["daily"].status == "verified"
    assert caps["stk_limit"].status == "verified"
    assert caps["suspend"].status == "verified"


def test_adapter_probe_daily_fallback_checks_stk_limit_and_suspend_columns_independently(
    tmp_path: Path,
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    # Case 1: export_daily_history produces daily CSV with empty up_limit/down_limit
    hist_dir = tmp_path / "history_only"
    ctx_hist = FakeContextInfo(
        sector_stocks={"沪深A股": ["600000.SH"]},
        instrument_details={},
        market_data={
            "600000.SH": {
                "20260706": {
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 1000,
                    "amount": 1_015_000.0,
                    "preClose": 9.9,
                }
            }
        },
    )
    exporter.export_daily_history(
        ctx_hist,
        start_time="20260706",
        end_time="20260706",
        count=1,
        config={
            "export_dir": str(hist_dir),
            "sectors": ["沪深A股"],
            "volume_unit": "lot",
            "enable_intraday_tick": False,
            "terminal_version": "QMT-3.6.test",
        },
    )
    fixed_now = datetime(2026, 7, 6, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    hist_caps = QmtExportDataSource(export_dir=hist_dir, clock=lambda: fixed_now).probe()
    assert hist_caps["daily"].status == "verified"
    assert hist_caps["stk_limit"].status == "unavailable"
    assert hist_caps["suspend"].status == "verified"

    # Case 2: daily CSV missing up_limit/down_limit AND is_suspended columns completely
    minimal_dir = tmp_path / "minimal_daily"
    minimal_csv = (
        b"qmt_code,trade_date,open,high,low,close,pre_close,volume,amount\n"
        b"600000.SH,20260706,10.0,10.5,9.8,10.2,9.9,1000,1015000.0\n"
    )
    exporter.write_atomic_with_fin(
        str(minimal_dir / "qmt_daily_20260706.csv"),
        minimal_csv,
        rows=1,
    )
    minimal_caps = QmtExportDataSource(export_dir=minimal_dir, clock=lambda: fixed_now).probe()
    assert minimal_caps["daily"].status == "verified"
    assert minimal_caps["stk_limit"].status == "unavailable"
    assert minimal_caps["suspend"].status == "unavailable"


def test_exporter_atomic_write_sequence_fsync_replace_and_tmp_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter

    events: list[tuple[str, str]] = []
    real_fsync = os.fsync
    real_replace = os.replace

    def spy_fsync(fd: int) -> None:
        events.append(("fsync", str(fd)))
        real_fsync(fd)

    def spy_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        src_name = Path(src).name
        dst_name = Path(dst).name
        events.append(("replace", f"{src_name}->{dst_name}"))
        real_replace(src, dst)

    monkeypatch.setattr(os, "fsync", spy_fsync)
    monkeypatch.setattr(os, "replace", spy_replace)

    target = tmp_path / "sample.csv"
    exporter.write_atomic_with_fin(str(target), b"a,b\n1,2\n", rows=1)

    assert len(events) == 4
    assert events[0][0] == "fsync"
    assert events[1] == ("replace", ".tmp-sample.csv->sample.csv")
    assert events[2][0] == "fsync"
    assert events[3] == ("replace", ".tmp-sample.csv.fin->sample.csv.fin")

    # Failure during replace cleans up .tmp-* file
    def failing_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        raise OSError("simulated replace failure")

    monkeypatch.setattr(os, "replace", failing_replace)
    fail_target = tmp_path / "fail.csv"
    with pytest.raises(OSError, match="simulated replace failure"):
        exporter.atomic_write_bytes(str(fail_target), b"partial")
    assert not (tmp_path / ".tmp-fail.csv").exists()
    assert not fail_target.exists()


def test_adapter_tick_snapshot_converts_non_shanghai_iso_offset_to_shanghai_date(
    tmp_path: Path,
) -> None:
    from qw.data.sources import qmt_exporter_script as exporter
    from qw.data.sources.qmt_export import QmtExportDataSource

    # 2026-07-05T18:30:00+00:00 is 2026-07-06T02:30:00+08:00 in Asia/Shanghai!
    tick_csv = (
        b"qmt_code,ts,last_price,open,high,low,pre_close,volume,amount,bid1,ask1,stock_status\n"
        b"600000.SH,2026-07-05T18:30:00+00:00,10.18,10.0,10.3,9.95,9.9,500,507500.0,"
        b"10.17,10.18,0\n"
    )
    exported_at = datetime(2026, 7, 6, 2, 30, 10, tzinfo=SHANGHAI_TZ)
    exporter.write_atomic_with_fin(
        str(tmp_path / "qmt_tick_snapshot.csv"),
        tick_csv,
        rows=1,
        exported_at=exported_at.isoformat(),
    )

    source = QmtExportDataSource(
        export_dir=tmp_path,
        clock=lambda: exported_at + timedelta(seconds=15),
    )
    spot = source.fetch_market_spot_snapshot()
    assert len(spot) == 1
    assert spot.iloc[0]["trade_date"] == date(2026, 7, 6)
