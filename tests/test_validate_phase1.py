"""Tests for Phase 1 operator commands without touching either live source."""

import importlib.util
import json
import shlex
import subprocess
from datetime import datetime
from pathlib import Path
from types import ModuleType

import pytest

from qw import _tushare_token
from qw.__main__ import build_parser


@pytest.fixture
def validator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    script = Path(__file__).resolve().parents[1] / "scripts" / "validate_phase1.py"
    spec = importlib.util.spec_from_file_location("validate_phase1", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    root = tmp_path / "checkout"
    (root / "config").mkdir(parents=True)
    (root / "config/sources.yaml").write_text("datasets: {}\n", encoding="utf-8")
    monkeypatch.setattr(module, "ROOT", root)
    return module


def test_dry_run_does_not_execute_or_create_outputs(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(validator, "run_command", lambda *_: pytest.fail("unexpected child"))
    (validator.ROOT / ".env").write_text("TUSHARE_TOKEN=dry-run-file-token\n", encoding="utf-8")
    monkeypatch.setattr(
        _tushare_token, "resolve_tushare_token", lambda *_, **_kw: pytest.fail("unexpected token")
    )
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
    assert "dry-run-file-token" not in out
    assert not root.exists()


def test_offline_neither_reads_dotenv_nor_passes_token(
    validator: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = validator.ROOT / ".env"
    env_file.write_text("TUSHARE_TOKEN=offline-file-token\n", encoding="utf-8")
    monkeypatch.setenv("UV_ENV_FILE", str(env_file))
    monkeypatch.setenv("TUSHARE_TOKEN", "offline-environment-token")
    monkeypatch.setenv("QW_RUN_ONLINE_TESTS", "1")
    monkeypatch.setattr(
        _tushare_token, "resolve_tushare_token", lambda *_, **_kw: pytest.fail("unexpected token")
    )
    commands = []

    def fake_run(argv: list[str], env: dict[str, str]) -> int:
        assert "--no-env-file" in argv and "--offline" in argv
        assert "TUSHARE_TOKEN" not in env and "QW_RUN_ONLINE_TESTS" not in env
        assert "UV_ENV_FILE" not in env
        commands.append(argv)
        return 0

    monkeypatch.setattr(validator, "run_command", fake_run)
    assert validator.main(["offline"]) == 0
    assert any(command[-3:] == ["pytest", "-m", "not online"] for command in commands)


def test_identity_audit_installs_scope_before_probe_and_stops_at_block(
    validator: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "scoped"
    monkeypatch.setattr(validator, "shanghai_now", lambda: datetime(2026, 12, 30, 16))
    monkeypatch.setenv("TUSHARE_TOKEN", "synthetic-token")
    steps = []

    def run(argv: list[str], env: dict[str, str]) -> int:
        scope_path = Path(env["QUANT_DATA_DIR"]) / "phase1-stock-identity-scope.json"
        assert scope_path == root / "data_store/phase1-stock-identity-scope.json"
        scope = json.loads(scope_path.read_text(encoding="utf-8"))
        assert scope["market_start"] == "2026-12-16"
        assert scope["market_target"] == "2026-12-30"
        assert scope["market_prior_sessions"] == 10
        assert scope["financial_instrument"] == "XSHG:600000"
        assert scope["financial_start"] == "2023-01-01"
        assert scope["financial_end"] == "2026-12-30"
        steps.append(argv[argv.index("qw") + 2])
        return 2 if steps[-1] == "sync" else 0

    monkeypatch.setattr(validator, "run_command", run)
    assert (
        validator.main(
            [
                "online",
                "--audit-t600018",
                "--start",
                "2026-12-16",
                "--output-dir",
                str(root),
            ]
        )
        == 2
    )
    assert steps == ["probe", "sync"]
    assert (
        validator.main(
            [
                "online",
                "--audit-t600018",
                "--start",
                "2026-12-16",
                "--instruments",
                "XSHE:000001",
                "--dry-run",
            ]
        )
        == 1
    )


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
    monkeypatch.setenv("TUSHARE_TOKEN", " ")
    (validator.ROOT / ".env").write_text(
        '\n# test-only fixture\nexport TUSHARE_TOKEN="dotenv-test-token" # comment\n'
        "QW_UNUSED_DOTENV_KEY=must-not-be-exported\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("QW_UNUSED_DOTENV_KEY", raising=False)
    monkeypatch.setenv("QUANT_DATA_DIR", str(tmp_path / "formal-data"))
    monkeypatch.setenv("QUANT_RUNS_DIR", str(tmp_path / "formal-runs"))
    root = tmp_path / "test-output"
    steps = []

    def fake_run(
        argv: list[str], *, cwd: Path, env: dict[str, str], check: bool
    ) -> subprocess.CompletedProcess[str]:
        assert root.is_dir()
        assert env["TUSHARE_TOKEN"] == "dotenv-test-token"
        assert "QW_UNUSED_DOTENV_KEY" not in env
        assert "--no-env-file" in argv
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
    assert "dotenv-test-token" not in out
    assert validator.os.environ["TUSHARE_TOKEN"] == " "


@pytest.mark.parametrize(
    ("assignment", "error"),
    [
        ("TUSHARE_TOKEN='' # fill in", "missing or empty"),
        ("TUSHARE_TOKEN=your_tushare_token_here", "placeholder"),
    ],
)
def test_online_rejects_incomplete_dotenv_before_running_children(
    validator: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    assignment: str,
    error: str,
) -> None:
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    env_file = validator.ROOT / ".env"
    env_file.write_text(f"{assignment}\n", encoding="utf-8")
    monkeypatch.setattr(validator, "run_command", lambda *_: pytest.fail("unexpected child"))
    root = tmp_path / "not-created"
    assert validator.main(["online", "--start", "2026-03-19", "--output-dir", str(root)]) == 1
    err = capsys.readouterr().err
    assert error in err and str(env_file) in err and ".env.example" in err
    assert assignment not in err
    assert not root.exists()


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
