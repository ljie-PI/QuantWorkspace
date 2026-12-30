from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import pytest

from qw._tushare_token import TushareTokenError, resolve_tushare_token
from qw.core.errors import SOURCE_AUTH_FAILED, QuantError
from qw.data.sources.tushare import TushareSource


@pytest.fixture
def dotenv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    return tmp_path / ".env"


@pytest.mark.parametrize(
    ("assignment", "expected"),
    [
        ("TUSHARE_TOKEN=synthetic-bare # comment", "synthetic-bare"),
        ("export TUSHARE_TOKEN = 'synthetic#single' # comment", "synthetic#single"),
        ('TUSHARE_TOKEN="synthetic#double" # comment', "synthetic#double"),
    ],
)
def test_dotenv_only_reads_literal_token(dotenv: Path, assignment: str, expected: str) -> None:
    dotenv.write_text(
        f"\n# TUSHARE_TOKEN=ignored\nOTHER=$(touch unexpected-file)\n"
        f"OTHER_TUSHARE_TOKEN=ignored\n{assignment}\n",
        encoding="utf-8",
    )
    assert resolve_tushare_token() == expected
    assert "OTHER" not in os.environ
    assert not Path("unexpected-file").exists()


def test_nonempty_environment_wins_without_opening_dotenv(
    dotenv: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dotenv.mkdir()
    monkeypatch.setenv("TUSHARE_TOKEN", " synthetic-environment ")
    assert resolve_tushare_token() == "synthetic-environment"
    monkeypatch.setenv("TUSHARE_TOKEN", " ")
    with pytest.raises(TushareTokenError, match="regular file"):
        resolve_tushare_token()


@pytest.mark.parametrize("value", ["", '"  " # empty', "your_tushare_token_here", "<your-token>"])
def test_unfilled_dotenv_reports_where_to_set_token(dotenv: Path, value: str) -> None:
    dotenv.write_text(f"TUSHARE_TOKEN={value}\n", encoding="utf-8")
    with pytest.raises(QuantError, match=r"\.env\.example to \.env") as exc:
        TushareSource().fetch_daily_by_date(date(2026, 7, 6))
    assert exc.value.code == SOURCE_AUTH_FAILED


@pytest.mark.parametrize("kind", ["symlink", "fifo", "oversize"])
def test_dotenv_rejects_unsafe_files(dotenv: Path, kind: str) -> None:
    if kind == "symlink":
        target = dotenv.with_name("synthetic_target")
        target.write_text("TUSHARE_TOKEN=synthetic-not-for-reading\n", encoding="utf-8")
        dotenv.symlink_to(target)
    elif kind == "fifo":
        if not hasattr(os, "mkfifo"):
            pytest.skip("FIFO creation is unavailable")
        os.mkfifo(dotenv)
    else:
        prefix = b"TUSHARE_TOKEN=synthetic-at-limit\n#"
        text = prefix + b" " * (64 * 1024 - len(prefix))
        dotenv.write_bytes(text)
        assert resolve_tushare_token() == "synthetic-at-limit"
        dotenv.write_bytes(text + b" ")
    with pytest.raises(TushareTokenError, match="regular file.*64 KiB"):
        resolve_tushare_token()
