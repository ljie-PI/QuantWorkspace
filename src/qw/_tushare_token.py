"""Resolve the one Tushare credential without loading a shell or the rest of dotenv."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

TOKEN_ENV = "TUSHARE_TOKEN"
_ASSIGNMENT = re.compile(rf"^\s*(?:export[ \t]+)?{TOKEN_ENV}[ \t]*=[ \t]*(.*)$")
_QUOTED = re.compile(r"""(?:"([^"]*)"|'([^']*)')[ \t]*(?:#.*)?""")
_PLACEHOLDERS = {"your_tushare_token_here", "your_tushare_token", "your-token", "changeme"}
_HINT = f"Set {TOKEN_ENV} to your Tushare Pro token or copy .env.example to .env and fill it in."


class TushareTokenError(ValueError):
    """Credential configuration is missing, invalid, or unreadable."""


def _read_assignment(path: Path) -> str | None:
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError):
        raise TushareTokenError(f"Cannot read {path} as UTF-8. {_HINT}") from None

    raw: str | None = None
    for line in lines:
        if match := _ASSIGNMENT.fullmatch(line):
            raw = match[1].strip()
    if raw is None:
        return None

    if raw.startswith(("'", '"')):
        quoted = _QUOTED.fullmatch(raw)
        if quoted is None:
            raise TushareTokenError(f"Invalid quoting for {TOKEN_ENV} in {path}. {_HINT}")
        return quoted[1] if quoted[1] is not None else quoted[2]
    return "" if raw.startswith("#") else re.split(r"[ \t]+#", raw, maxsplit=1)[0]


def resolve_tushare_token(env: Mapping[str, str], *, env_file: Path | None = None) -> str:
    """Prefer a nonblank process value; only read a dotenv file when the caller opts in."""
    token = env.get(TOKEN_ENV, "").strip()
    location = "the process environment"
    if not token and env_file is not None:
        token = (_read_assignment(env_file) or "").strip()
        location = str(env_file)
    if not token:
        raise TushareTokenError(f"{TOKEN_ENV} is missing or empty in {location}. {_HINT}")
    if token.casefold() in _PLACEHOLDERS or (token.startswith("<") and token.endswith(">")):
        raise TushareTokenError(f"{TOKEN_ENV} is a placeholder in {location}. {_HINT}")
    if any(char.isspace() or not char.isprintable() for char in token):
        raise TushareTokenError(f"{TOKEN_ENV} must be a single token in {location}. {_HINT}")
    return token
