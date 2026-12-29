"""Local read-only data visualization package (optional ``[viz]`` extra).

This package root intentionally avoids importing ``marimo`` or ``plotly`` so
core CLI dispatch and read-only query modules remain usable without ``[viz]``.
"""

from __future__ import annotations

__all__: list[str] = []
