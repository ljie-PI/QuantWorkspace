"""Offline CLI launcher and lazy-loading contract tests for ``qw viz data`` (Issue #87)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

import qw.__main__ as main_mod
import qw.viz.cli as viz_cli
from qw.core.errors import CFG_INVALID, QuantError


class TestLazyImportAndOptionalDependencies:
    def test_core_commands_do_not_import_marimo_or_plotly(self) -> None:
        script = (
            "import sys, qw.__main__ as m\n"
            "for argv in (['--help'], ['data', '--help'], ['viz', '--help']):\n"
            "    try:\n"
            "        m.main(argv)\n"
            "    except SystemExit as exc:\n"
            "        assert exc.code == 0, (argv, exc.code)\n"
            "assert 'marimo' not in sys.modules, 'marimo imported eagerly'\n"
            "assert 'plotly' not in sys.modules, 'plotly imported eagerly'\n"
            "print('OK')\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        assert "OK" in proc.stdout

    def test_missing_viz_deps_raises_cfg_invalid_and_exits_1_with_install_hint(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setitem(sys.modules, "marimo", None)
        monkeypatch.setitem(sys.modules, "plotly", None)
        monkeypatch.setattr(
            viz_cli.importlib.util,
            "find_spec",
            lambda name: None if name in ("marimo", "plotly") else object(),
        )

        with pytest.raises(QuantError) as exc_info:
            viz_cli.ensure_viz_dependencies()
        assert exc_info.value.code == CFG_INVALID
        assert "marimo" in exc_info.value.message
        assert "plotly" in exc_info.value.message

        rc = main_mod.main(["viz", "data", "--headless"])
        assert rc == 1
        err = capsys.readouterr().err
        assert CFG_INVALID in err
        assert "uv run --extra viz qw viz data" in err
        assert 'pip install "qw[viz]"' in err

    @pytest.mark.parametrize("bad_port", ["0", "-1", "65536", "notaport"])
    def test_invalid_port_exits_with_argparse_code_2(self, bad_port: str) -> None:
        with pytest.raises(SystemExit) as exc_info:
            main_mod.main(["viz", "data", "--port", bad_port])
        assert exc_info.value.code == 2

    def test_unknown_flag_exits_with_argparse_code_2(self) -> None:
        with pytest.raises(SystemExit) as exc_info:
            main_mod.main(["viz", "data", "--no-such-flag"])
        assert exc_info.value.code == 2


class TestDataDirResolutionAndSubprocessForwarding:
    def test_data_dir_resolution_precedence_and_spaces(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cli_dir = tmp_path / "cli data dir with spaces"
        env_dir = tmp_path / "env data dir with spaces"

        # 1) CLI overrides env
        monkeypatch.setenv("QUANT_DATA_DIR", str(env_dir))
        assert viz_cli.resolve_viz_data_dir(str(cli_dir)) == cli_dir.resolve()

        # 2) Env overrides default
        assert viz_cli.resolve_viz_data_dir(None) == env_dir.resolve()

        # 3) Default falls back to cwd/data_store when QUANT_DATA_DIR unset
        monkeypatch.delenv("QUANT_DATA_DIR", raising=False)
        monkeypatch.chdir(tmp_path)
        assert viz_cli.resolve_viz_data_dir(None) == (tmp_path / "data_store").resolve()
        # Resolution must NOT create directories
        assert not cli_dir.exists()
        assert not env_dir.exists()
        assert not (tmp_path / "data_store").exists()

    def test_build_marimo_command_handles_spaces_and_optional_flags(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "My Store With Spaces"
        app_path = tmp_path / "installed pkg" / "data_app.py"

        cmd_default = viz_cli.build_marimo_run_command(
            data_dir=data_dir,
            app_path=app_path,
            port=None,
            headless=False,
        )
        assert cmd_default == [
            sys.executable,
            "-m",
            "marimo",
            "run",
            str(app_path),
            "--host",
            "127.0.0.1",
            "--",
            "--data-dir",
            str(data_dir),
        ]

        cmd_full = viz_cli.build_marimo_run_command(
            data_dir=data_dir,
            app_path=app_path,
            port=27180,
            headless=True,
        )
        assert cmd_full == [
            sys.executable,
            "-m",
            "marimo",
            "run",
            str(app_path),
            "--host",
            "127.0.0.1",
            "--port",
            "27180",
            "--headless",
            "--",
            "--data-dir",
            str(data_dir),
        ]

    def test_launch_subprocess_stub_forwards_argv_without_shell_and_propagates_exit_code(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(viz_cli, "ensure_viz_dependencies", lambda **_kw: None)
        space_dir = tmp_path / "store with spaces"

        captured: dict[str, object] = {}

        class _FakeProc:
            def __init__(self, args: list[str], **kwargs: object) -> None:
                captured["args"] = args
                captured["kwargs"] = kwargs
                self.returncode: int | None = None

            def wait(self, timeout: float | None = None) -> int:
                self.returncode = 7
                return 7

            def poll(self) -> int | None:
                return self.returncode

            def terminate(self) -> None:
                pass

            def kill(self) -> None:
                pass

        monkeypatch.setattr(viz_cli.subprocess, "Popen", _FakeProc)

        rc = main_mod.main(
            ["viz", "data", "--data-dir", str(space_dir), "--port", "28888", "--headless"]
        )
        assert rc == 7
        args = captured["args"]
        assert isinstance(args, list)
        assert args[0] == sys.executable
        assert args[1:3] == ["-m", "marimo"]
        assert args[3] == "run"
        assert Path(args[4]).name == "data_app.py"
        assert Path(args[4]).is_file()
        assert "--host" in args and "127.0.0.1" in args
        assert "--port" in args and "28888" in args
        assert "--headless" in args
        assert args[-3:] == ["--", "--data-dir", str(space_dir.resolve())]
        # shell must NEVER be True
        kwargs = captured["kwargs"]
        assert isinstance(kwargs, dict)
        assert kwargs.get("shell", False) is False

    def test_keyboard_interrupt_waits_for_child_clean_exit(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(viz_cli, "ensure_viz_dependencies", lambda **_kw: None)
        wait_calls = 0

        class _InterruptingProc:
            def __init__(self, args: list[str], **kwargs: object) -> None:
                self.returncode: int | None = None

            def wait(self, timeout: float | None = None) -> int:
                nonlocal wait_calls
                wait_calls += 1
                if wait_calls == 1:
                    raise KeyboardInterrupt()
                self.returncode = 0
                return 0

            def poll(self) -> int | None:
                return self.returncode

            def terminate(self) -> None:
                self.returncode = 0

            def kill(self) -> None:
                raise AssertionError("child should exit cleanly without kill")

        monkeypatch.setattr(viz_cli.subprocess, "Popen", _InterruptingProc)
        rc = viz_cli.launch_viz_data(data_dir=str(tmp_path), port=27777, headless=True)
        assert rc == 0
        assert wait_calls >= 2
