from __future__ import annotations

import importlib
import json
import shlex
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pandas as pd
import pytest

from qw.__main__ import build_parser
from qw.core.models import QualityReport
from qw.data.cli import _format_quality_summary

TARGET = ("--start", "2026-12-16", "--date", "2026-12-30")
PRIVATE_ENV = ("TUSHARE_TOKEN", "UV_ENV_FILE", "QW_RUN_ONLINE_TESTS")


@pytest.fixture
def validator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    script = importlib.import_module("scripts.validate_phase1")
    monkeypatch.setattr(script, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        script.subprocess, "run", lambda *args, **kwargs: pytest.fail("unexpected subprocess")
    )
    for key in (*PRIVATE_ENV, "QUANT_DATA_DIR", "QUANT_RUNS_DIR"):
        monkeypatch.delenv(key, raising=False)
    return script


def test_qlib_readback_selects_first_stock_with_daily_bars_and_visible_roe(
    validator: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for symbol in ("bj430001", "sh600000", "sh600001", "sh600002"):
        pit = tmp_path / "financial" / symbol / "roe_wa_q.data"
        pit.parent.mkdir(parents=True)
        pit.touch()
        if symbol != "bj430001":
            close = tmp_path / "features" / symbol / "close.day.bin"
            close.parent.mkdir(parents=True)
            close.touch()

    queried: list[str] = []

    def features(symbols: list[str], fields: list[str]) -> pd.DataFrame:
        (symbol,) = symbols
        queried.append(symbol)
        assert symbol != "BJ430001", "financial-only symbol was queried"
        return pd.DataFrame(
            {field: [None if (symbol, field) in unavailable else 1.0] for field in fields}
        )

    unavailable = {
        ("SH600000", "$close / $factor"),
        ("SH600001", "P($$roe_wa_q)"),
    }
    qlib = ModuleType("qlib")
    qlib.init = lambda **_: None
    data = ModuleType("qlib.data")
    data.D = SimpleNamespace(calendar=lambda: ["2026-12-30"], features=features)
    monkeypatch.setitem(sys.modules, "qlib", qlib)
    monkeypatch.setitem(sys.modules, "qlib.data", data)
    monkeypatch.setattr(sys, "argv", ["-c", str(tmp_path)])

    exec(validator.QLIB_READBACK, {})

    assert queried == ["SH600000", "SH600001", "SH600002", "SH000300"]


@pytest.mark.parametrize(
    ("mode", "help_text"),
    [
        ((), "offline"),
        (("offline",), "--benchmark"),
        (("online",), "--dry-run"),
        (("viz",), "--data-dir"),
    ],
)
def test_help(
    validator: ModuleType, mode: tuple[str, ...], help_text: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        validator.main([*mode, "--help"])
    assert exc.value.code == 0
    assert help_text in capsys.readouterr().out


def test_offline_never_loads_dotenv(
    validator: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text("TUSHARE_TOKEN=fixture-not-a-token\n", encoding="utf-8")
    monkeypatch.setenv("UV_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("TUSHARE_TOKEN", "also-not-a-token")
    monkeypatch.setenv("QW_RUN_ONLINE_TESTS", "1")
    monkeypatch.setattr(validator, "_token", lambda: pytest.fail("dotenv lookup"))
    executed: list[tuple[str, ...]] = []

    def run(
        args: Sequence[str], *, cwd: Path, env: dict[str, str], **_: object
    ) -> subprocess.CompletedProcess[str]:
        assert cwd == tmp_path
        assert not env.keys() & set(PRIVATE_ENV)
        assert {"--offline", "--locked", "--no-env-file"} <= set(args)
        executed.append(tuple(args[args.index("viz") + 1 :]))
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(validator.subprocess, "run", run)
    assert validator.main(["offline", "--benchmark"]) == 0
    assert executed == [
        ("ruff", "check", "src", "tests"),
        ("mypy", "src"),
        ("pytest", "-m", "not online"),
        ("pytest", "tests/data/test_readiness.py", "-k", "test_e2e"),
        ("pytest", "tests/viz", "-rs"),
        ("pytest", "tests/viz/test_concurrency_spawn.py"),
        ("pytest", "tests/viz/test_concurrency_stress.py"),
        ("python", "tests/viz/bench_phase16.py"),
    ]


def test_dry_run_plans_real_cli_without_credentials_or_writes(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / ".env").mkdir()  # The real resolver would reject this before running.
    monkeypatch.setattr(validator, "_token", lambda: pytest.fail("dotenv lookup"))
    root = tmp_path / "output with spaces"
    assert (
        validator.main(
            [
                "online",
                *TARGET,
                "--dry-run",
                "--output-dir",
                str(root),
                "--financial-start",
                "2025-01-01",
                "--financial-end",
                "2026-09-30",
                "--instruments",
                "XSHG:600000",
                "XSHE:000001",
            ]
        )
        == 0
    )
    assert not root.exists()
    text = capsys.readouterr().out
    for name in ("data_store", "runs", "qlib_data", "capabilities.yaml"):
        assert str(root / name) in text
    assert f"export QUANT_DATA_DIR={shlex.quote(str(root / 'data_store'))}" in text
    assert f"export QUANT_RUNS_DIR={shlex.quote(str(root / 'runs'))}" in text
    assert "--no-project --isolated --python 3.12 --with pyqlib" in text
    commands = [shlex.split(line) for line in text.splitlines() if line.startswith("uv ")]
    assert len(commands) == 7
    for command in commands:
        assert command[:7] == ["uv", "run", "--no-env-file", "--locked", "--extra", "sources", "qw"]
        assert not set(command) & {"--allow-unverified", "--skip-quality", "--skip-financial"}
    parser = build_parser()
    probe, history, update, financial, market_qa, financial_qa, export = [
        parser.parse_args(command[7:]) for command in commands
    ]
    assert probe.output == str(root / "capabilities.yaml")
    assert (history.start, history.end, history.index_ids) == (
        "2026-12-16",
        "2026-12-29",
        ["XSHG:000300"],
    )
    assert (update.date, update.index_ids) == ("2026-12-30", ["XSHG:000300"])
    assert (financial.datasets, financial.instruments) == (
        ["financial_pit"],
        ["XSHG:600000", "XSHE:000001"],
    )
    assert (financial.start, financial.end) == ("2025-01-01", "2026-09-30")
    assert (market_qa.scope, market_qa.layer) == ("market", "all")
    assert (financial_qa.scope, financial_qa.layer) == ("financial_pit", "1")
    assert (export.start, export.end, export.output) == (
        "2026-12-16",
        "2026-12-30",
        str(root / "qlib_data"),
    )


@pytest.mark.parametrize("placeholder", [None, "your_tushare_token_here", "<fixture-placeholder>"])
def test_missing_or_placeholder_token_never_runs_or_prints_values(
    validator: ModuleType,
    tmp_path: Path,
    placeholder: str | None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    contents = "UNRELATED=private-fixture-value\n"
    if placeholder is not None:
        contents += f"TUSHARE_TOKEN={placeholder}\n"
    (tmp_path / ".env").write_text(contents, encoding="utf-8")
    root = tmp_path / "output"
    assert validator.main(["online", *TARGET, "--output-dir", str(root)]) == 1
    assert not root.exists()
    out, err = capsys.readouterr()
    assert "copy .env.example to .env" in err
    assert "private-fixture-value" not in err + out
    if placeholder is not None:
        assert placeholder not in err + out


@pytest.mark.parametrize("mode", ["nonempty", "default", "configured", "symlink"])
def test_output_rejects_nonempty_and_protected_locations(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if mode == "nonempty":
        root = tmp_path / "existing"
        root.mkdir()
        (root / ".keep").touch()
    elif mode == "default":
        root = tmp_path / "data_store" / "nested"
    elif mode == "configured":
        root = tmp_path / "custom-runs"
        monkeypatch.setenv("QUANT_RUNS_DIR", str(root))
    else:
        root = tmp_path / "link"
        root.symlink_to(tmp_path / "runs", target_is_directory=True)
    monkeypatch.setattr(validator, "_token", lambda: pytest.fail("dotenv lookup"))
    assert validator.main(["online", *TARGET, "--output-dir", str(root)]) == 1
    assert "--output-dir" in capsys.readouterr().err
    if mode == "nonempty":
        assert [p.name for p in root.iterdir()] == [".keep"]


@pytest.fixture
def online_commands(
    validator: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[..., list[tuple[str, ...]]]:
    # Keep tests independent of the wall clock and the real checkout's .env.
    monkeypatch.setenv("TUSHARE_TOKEN", "synthetic-process-token")
    (tmp_path / ".env").mkdir()

    def install(
        root: Path,
        *,
        stop_at: int | None = None,
        exit_code: int = 2,
        financial_exported: bool = True,
        layer2_verified: bool = True,
    ) -> list[tuple[str, ...]]:
        commands: list[tuple[str, ...]] = []

        def run(
            args: Sequence[str], *, env: dict[str, str], **_: object
        ) -> subprocess.CompletedProcess[str]:
            assert env["TUSHARE_TOKEN"] == "synthetic-process-token"
            assert env["QUANT_DATA_DIR"] == str(root / "data_store")
            assert env["QUANT_RUNS_DIR"] == str(root / "runs")
            assert "--no-env-file" in args
            command = tuple(args[args.index("data") + 1 :])
            index = len(commands)
            commands.append(command)
            if index == stop_at:
                return subprocess.CompletedProcess(args, exit_code)
            stdout = ""
            if index == 4:
                report = QualityReport(
                    trade_date="2020-12-30",
                    layer="layer2",
                    scope="market",
                    status="pass" if layer2_verified else "warning",
                    checked_at="2020-12-30T16:30:00+08:00",
                    available_at="2020-12-30T16:30:00+08:00",
                    availability_basis="observed",
                    blocker_count=0,
                    warning_count=0 if layer2_verified else 1,
                    checks=[],
                    verified=layer2_verified,
                )
                stdout = _format_quality_summary(report) + "\n"
            if command[0] == "export-qlib":
                manifest = root / "qlib_data" / "export_manifest.json"
                manifest.parent.mkdir()
                manifest.write_text(json.dumps({"financial_exported": financial_exported}))
            return subprocess.CompletedProcess(args, 0, stdout)

        monkeypatch.setattr(validator.subprocess, "run", run)
        return commands

    return install


@pytest.mark.parametrize(("exit_code", "label"), [(2, "BLOCKED"), (17, "FAILED")])
def test_market_qa_failure_stops_before_financial_check_and_export(
    validator: ModuleType,
    tmp_path: Path,
    online_commands: Callable[..., list[tuple[str, ...]]],
    exit_code: int,
    label: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "online"
    commands = online_commands(root, stop_at=4, exit_code=exit_code)
    assert validator.main(["online", "--date", "2020-12-30", "--output-dir", str(root)]) == (
        2 if exit_code == 2 else 1
    )
    assert [command[0] for command in commands] == ["probe", "sync", "update", "sync", "check"]
    out, err = capsys.readouterr()
    assert label in out + err
    assert f"Retained validation root: {root}" in out
    assert root.is_dir()
    assert "synthetic-process-token" not in out + err


@pytest.mark.parametrize(
    ("financial_exported", "layer2_verified", "expected"),
    [(False, False, 1), (False, True, 1), (True, False, 0), (True, True, 0)],
)
def test_online_summary_distinguishes_market_degradation_and_incomplete_financial_export(
    validator: ModuleType,
    tmp_path: Path,
    online_commands: Callable[..., list[tuple[str, ...]]],
    financial_exported: bool,
    layer2_verified: bool,
    expected: int,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "online"
    root.mkdir()
    commands = online_commands(
        root,
        financial_exported=financial_exported,
        layer2_verified=layer2_verified,
    )
    assert validator.main(["online", "--date", "2020-12-30", "--output-dir", str(root)]) == expected
    assert len(commands) == 7
    assert commands[-1][0] == "export-qlib"
    out, err = capsys.readouterr()
    assert ("DEGRADED" in out) == (not layer2_verified)
    assert ("validation incomplete" in err) == (not financial_exported)
    assert ("PASS:" in out) == (financial_exported and layer2_verified)
    assert "synthetic-process-token" not in out + err


@pytest.mark.parametrize("explicit", [False, True])
def test_viz_passes_canonical_path_and_loopback_port(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    explicit: bool,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data = tmp_path / "canonical data"
    env_data = tmp_path / "env data"
    monkeypatch.setenv("QUANT_DATA_DIR", str(env_data))
    options = ["--data-dir", str(data), "--port", "8001"] if explicit else []
    expected_data, port = (data, "8001") if explicit else (env_data, "2718")

    def run(args: Sequence[str], **_: object) -> subprocess.CompletedProcess[str]:
        assert list(args) == [
            "uv",
            "run",
            "--no-env-file",
            "--extra",
            "viz",
            "qw",
            "viz",
            "data",
            "--data-dir",
            str(expected_data),
            "--port",
            port,
        ]
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(validator.subprocess, "run", run)
    assert validator.main(["viz", *options]) == 0
    text = capsys.readouterr().out
    assert f"http://127.0.0.1:{port}" in text
    assert "marimo run src/qw/viz/data_app.py" in text
