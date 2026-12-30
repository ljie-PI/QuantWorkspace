"""Verify only explicit Tushare CLI use opts into the local dotenv file."""

import os
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from qw import _tushare_token
from qw.__main__ import main
from qw._tushare_token import TushareTokenError, resolve_tushare_token
from qw.core.errors import SOURCE_AUTH_FAILED, QuantError
from qw.data.sources import tushare
from qw.data.sources.tushare import TushareSource


@pytest.mark.parametrize(
    ("line", "token"),
    [
        ("TUSHARE_TOKEN=bare-test-token # trailing", "bare-test-token"),
        (" export TUSHARE_TOKEN = 'single#quoted' # trailing", "single#quoted"),
        ('TUSHARE_TOKEN="double#quoted"#trailing', "double#quoted"),
    ],
)
def test_dotenv_parses_only_literal_tushare_assignment(
    tmp_path: Path, line: str, token: str
) -> None:
    env_file = tmp_path / ".env"
    marker = tmp_path / "must-not-execute"
    env_file.write_text(
        f'# leading comment\n\nOTHER="$(touch {marker})"\n{line}\n',
        encoding="utf-8-sig",
    )
    assert resolve_tushare_token({"TUSHARE_TOKEN": " "}, env_file=env_file) == token
    assert not marker.exists()


def test_nonempty_process_value_wins_without_reading_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("TUSHARE_TOKEN=file-test-token\n", encoding="utf-8")
    monkeypatch.setattr(
        _tushare_token, "_read_assignment", lambda *_: pytest.fail("unexpected dotenv read")
    )
    assert resolve_tushare_token({"TUSHARE_TOKEN": " env-test-token "}, env_file=env_file) == (
        "env-test-token"
    )
    with pytest.raises(TushareTokenError, match="placeholder in the process environment"):
        resolve_tushare_token({"TUSHARE_TOKEN": "your_tushare_token_here"}, env_file=env_file)


def test_invalid_dotenv_quoting_does_not_echo_value(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("TUSHARE_TOKEN='unclosed-test-token\n", encoding="utf-8")
    with pytest.raises(TushareTokenError, match=r"Invalid quoting.*\.env") as exc:
        resolve_tushare_token({}, env_file=env_file)
    assert "unclosed-test-token" not in str(exc.value)


@pytest.mark.parametrize("auth_rejected", [False, True])
def test_direct_cli_uses_cwd_dotenv_and_redacts_provider_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    auth_rejected: bool,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    (tmp_path / ".env").write_text(
        "export TUSHARE_TOKEN='cli-file-test-token' # sample\n", encoding="utf-8"
    )
    config = tmp_path / "sources.yaml"
    config.write_text(
        "datasets:\n  trade_cal: {primary: tushare, fallback: []}\n", encoding="utf-8"
    )
    calls = []

    def https_client(token: str) -> SimpleNamespace:
        calls.append(token)
        if auth_rejected:
            raise RuntimeError(f"server rejected {token}")
        return SimpleNamespace(
            trade_cal=lambda **_: pd.DataFrame(
                [{"exchange": "SSE", "cal_date": "20260323", "is_open": 1}]
            )
        )

    monkeypatch.setitem(sys.modules, "tushare", SimpleNamespace())
    monkeypatch.setattr(tushare, "_TushareHttpsClient", https_client)
    rc = main(
        [
            "data",
            "sync",
            "--datasets",
            "trade_cal",
            "--skip-quality",
            "--start",
            "2026-03-23",
            "--end",
            "2026-03-23",
            "--sources-config",
            str(config),
            "--data-dir",
            str(tmp_path / "data"),
            "--runs-dir",
            str(tmp_path / "runs"),
        ]
    )
    assert rc == int(auth_rejected)
    assert calls == ["cli-file-test-token"]
    assert "TUSHARE_TOKEN" not in os.environ
    out = capsys.readouterr()
    assert "cli-file-test-token" not in out.out + out.err
    if auth_rejected:
        assert "SOURCE_AUTH_FAILED" in out.err and "***REDACTED***" in out.err


def test_local_checks_and_non_cli_adapters_do_not_read_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    (tmp_path / ".env").write_text("TUSHARE_TOKEN=must-not-be-read\n", encoding="utf-8")
    monkeypatch.setattr(
        _tushare_token, "_read_assignment", lambda *_: pytest.fail("unexpected dotenv read")
    )
    assert (
        main(
            [
                "data",
                "check",
                "--date",
                "2026-03-23",
                "--scope",
                "financial_pit",
                "--layer",
                "1",
                "--data-dir",
                str(tmp_path / "data"),
                "--runs-dir",
                str(tmp_path / "runs"),
            ]
        )
        == 0
    )
    with pytest.raises(QuantError) as exc:
        TushareSource().fetch_trade_cal(date(2026, 3, 23), date(2026, 3, 23))
    assert exc.value.code == SOURCE_AUTH_FAILED
