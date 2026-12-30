"""Read the single Tushare credential without evaluating dotenv contents."""

from __future__ import annotations

import os
import re
import stat
from pathlib import Path

TOKEN_ENV = "TUSHARE_TOKEN"
_ASSIGNMENT = re.compile(rf"^[ \t]*(?:export[ \t]+)?{TOKEN_ENV}[ \t]*=[ \t]*(.*)$")
_QUOTED = re.compile(r"""(?:"([^"]*)"|'([^']*)')[ \t]*(?:#.*)?""")
_PLACEHOLDERS = {"your_tushare_token_here", "your_tushare_token", "your-token", "changeme"}
_HINT = f"Set {TOKEN_ENV} or copy .env.example to .env and fill in your Tushare Pro token."
_MAX_BYTES = 64 * 1024


class TushareTokenError(ValueError):
    """The Tushare credential is missing, invalid, or unreadable."""


def _read_dotenv(path: Path) -> str:
    invalid_file = f".env must be a regular file (not a symlink) of at most 64 KiB. {_HINT}"
    try:
        before = path.lstat()
    except FileNotFoundError:
        return ""
    except OSError:
        raise TushareTokenError(f"Cannot access .env. {_HINT}") from None
    if not stat.S_ISREG(before.st_mode) or before.st_size > _MAX_BYTES:
        raise TushareTokenError(invalid_file)

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        with open(path, "rb", opener=lambda name, mode: os.open(name, mode | flags)) as fh:
            after = os.fstat(fh.fileno())
            if not stat.S_ISREG(after.st_mode) or not os.path.samestat(before, after):
                raise TushareTokenError(invalid_file)
            raw = fh.read(_MAX_BYTES + 1)
        if len(raw) > _MAX_BYTES:
            raise TushareTokenError(invalid_file)
        return raw.decode("utf-8-sig")
    except (OSError, UnicodeError):
        raise TushareTokenError(f"Cannot read .env as UTF-8. {_HINT}") from None


def _dotenv_token(path: Path) -> str:
    value = ""
    for line in _read_dotenv(path).splitlines():
        if match := _ASSIGNMENT.fullmatch(line):
            value = match[1].strip()
    if value.startswith(("'", '"')):
        quoted = _QUOTED.fullmatch(value)
        if quoted is None:
            raise TushareTokenError(f"Invalid quoting for {TOKEN_ENV} in .env. {_HINT}")
        return (quoted[1] or quoted[2] or "").strip()
    return "" if value.startswith("#") else re.split(r"[ \t]+#", value, maxsplit=1)[0].strip()


def resolve_tushare_token(explicit: str | None = None) -> str:
    """Resolve the explicit override, then the process environment, then cwd's .env."""
    token = (explicit or "").strip() or os.environ.get(TOKEN_ENV, "").strip()
    location = "the explicit token or process environment"
    if not token:
        token = _dotenv_token(Path(".env"))
        location = ".env"
    if not token:
        raise TushareTokenError(f"{TOKEN_ENV} is missing or empty in {location}. {_HINT}")
    if token.casefold() in _PLACEHOLDERS or (token.startswith("<") and token.endswith(">")):
        raise TushareTokenError(f"{TOKEN_ENV} is a placeholder in {location}. {_HINT}")
    if any(char.isspace() or not char.isprintable() for char in token):
        raise TushareTokenError(f"{TOKEN_ENV} must be a single token in {location}. {_HINT}")
    return token
