"""Tests for Phase 1 operator commands without touching either live source."""

import importlib.util
import shlex
import subprocess
from datetime import datetime
from pathlib import Path
from types import ModuleType

import pytest

from qw.__main__ import build_parser


@pytest.fixture
def validator() -> ModuleType:
    script = Path(__file__).resolve().parents[1] / "scripts" / "validate_phase1.py"
    spec = importlib.util.spec_from_file_location("validate_phase1", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_dry_run_does_not_execute_or_create_outputs(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(validator, "run_command", lambda *_: pytest.fail("unexpected child"))
    monkeypatch.setenv("TUSHARE_TOKEN", "synthetic-token-not-for-output")
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "formal"))
    root = tmp_path / "with spaces"
    assert (
        validator.main(
            [
                "online",
                "--start",
                "2026-03-19",
                "--date",
                "2026-03-23",
                "--financial-start",
                "2023-01-01",
                "--financial-end",
                "2025-12-31",
                "--instruments",
                "XSHE:000001",
                "--output-dir",
                str(root),
                "--dry-run",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    steps = [shlex.split(line[2:]) for line in out.splitlines() if line.startswith("+ ")]
    parser = build_parser()
    parsed = [parser.parse_args(step[step.index("qw") + 1 :]) for step in steps]
    assert [step.data_command for step in parsed] == [
        "probe",
        "sync",
        "update",
        "sync",
        "check",
        "check",
        "export-qlib",
    ]
    assert parsed[1].end == "2026-03-22"
    assert parsed[1].index_ids == parsed[2].index_ids == ["XSHG:000300"]
    assert parsed[3].instruments == ["XSHE:000001"]
    assert parsed[3].end == "2025-12-31"
    assert "synthetic-token-not-for-output" not in out
    assert not root.exists()


def test_rejects_output_under_inherited_formal_directory(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    formal_runs = tmp_path / "formal-runs"
    formal_runs.mkdir()
    monkeypatch.setenv("QUANT_RUNS_DIR", str(formal_runs))
    assert (
        validator.main(
            [
                "online",
                "--start",
                "2026-03-19",
                "--date",
                "2026-03-23",
                "--output-dir",
                str(formal_runs / "unsafe"),
                "--dry-run",
            ]
        )
        == 1
    )
    assert "overlaps" in capsys.readouterr().err
    assert not list(formal_runs.iterdir())


@pytest.mark.parametrize(("exit_code", "expected"), [(2, 2), (1, 1), (17, 1)])
def test_online_isolates_children_and_stops_before_export_on_block(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    exit_code: int,
    expected: int,
) -> None:
    monkeypatch.setattr(validator, "shanghai_now", lambda: datetime(2026, 3, 23, 16))
    monkeypatch.setenv("TUSHARE_TOKEN", "synthetic")
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "formal-data"))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(tmp_path / "formal-runs"))
    root = tmp_path / "test-output"
    steps = []

    def fake_run(
        argv: list[str], *, cwd: Path, env: dict[str, str], check: bool
    ) -> subprocess.CompletedProcess[str]:
        assert root.is_dir()
        assert env["QUANT_DATA_DIR"] == str(root / "data_store")
        assert env["QUANT_RUNS_DIR"] == str(root / "runs")
        assert argv[argv.index("--runs-dir") + 1] == env["QUANT_RUNS_DIR"]
        if "--data-dir" in argv:
            assert argv[argv.index("--data-dir") + 1] == env["QUANT_DATA_DIR"]
        steps.append(argv[argv.index("qw") + 2])
        return subprocess.CompletedProcess(argv, exit_code if "--scope" in argv else 0)

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert (
        validator.main(["online", "--start", "2026-03-19", "--output-dir", str(root)]) == expected
    )
    assert steps == ["probe", "sync", "update", "sync", "check"]
    out = capsys.readouterr().out
    assert f"Phase 1 online result: {expected}" in out
    assert str(root / "data_store") in out


def test_viz_explicit_data_dir_overrides_environment(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    directory = tmp_path / "isolated"
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "formal"))

    def fake_run(argv: list[str], env: dict[str, str]) -> int:
        args = build_parser().parse_args(argv[argv.index("qw") + 1 :])
        assert args.data_dir == str(directory)
        assert args.port == 2719
        assert args.headless
        return 0

    monkeypatch.setattr(validator, "run_command", fake_run)
    assert (
        validator.main(
            [
                "viz",
                "--data-dir",
                str(directory),
                "--port",
                "2719",
                "--headless",
            ]
        )
        == 0
    )
    assert "http://127.0.0.1:2719" in capsys.readouterr().out
