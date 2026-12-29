"""Offline contract tests for the neutral core atomic ``.fin`` package protocol."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from qw.core.atomic_package import (
    FinMarker,
    atomic_write_bytes,
    verify_fin_and_read_bytes,
    write_atomic_with_fin,
)
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, QuantError

SHANGHAI_TZ = timezone(timedelta(hours=8))


def _valid_payload(target: Path, raw: bytes) -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "file": target.name,
        "sha256": hashlib.sha256(raw).hexdigest(),
        "bytes": len(raw),
        "rows": 2,
        "exported_at": datetime(2026, 7, 6, 15, 5, 0, tzinfo=SHANGHAI_TZ).isoformat(),
        "producer": "quant_live",
        "terminal_version": "test-1.0",
    }


def _write_fin(target: Path, payload: dict[str, Any]) -> None:
    Path(f"{target}.fin").write_text(json.dumps(payload), encoding="utf-8")


def test_fin_marker_schema_validates_sha_optional_rows_and_legacy_producer() -> None:
    payload = {
        "schema_version": "1.0",
        "file": "package.json",
        "sha256": "A" * 64,
        "bytes": 10,
        "rows": None,
        "exported_at": datetime(2026, 7, 6, 15, 5, 0, tzinfo=SHANGHAI_TZ),
        "producer": "qmt_follower",
        "terminal_version": "1.0",
    }
    marker = FinMarker.model_validate(payload)
    assert marker.sha256 == "a" * 64
    assert marker.rows is None

    # qmt_exporter is a legacy producer accepted for backward-compatible packages.
    legacy = FinMarker.model_validate({**payload, "producer": "qmt_exporter", "rows": 0})
    assert legacy.producer == "qmt_exporter"
    assert legacy.rows == 0

    with pytest.raises(ValueError):
        FinMarker.model_validate({**payload, "sha256": "not-a-digest"})
    with pytest.raises(ValueError):
        FinMarker.model_validate({**payload, "schema_version": "9.9"})
    with pytest.raises(ValueError):
        FinMarker.model_validate({**payload, "rows": -1})
    with pytest.raises(ValueError):
        FinMarker.model_validate({**payload, "exported_at": "2026-07-06T15:05:00"})


def test_verify_returns_none_for_missing_or_unfinalized_half_written_file(tmp_path: Path) -> None:
    target = tmp_path / "daily.csv"
    assert verify_fin_and_read_bytes(target) is None
    assert verify_fin_and_read_bytes(target, require_fin_marker=False) is None

    # Half-written file with no .fin marker must be ignored under default contract.
    target.write_bytes(b"corrupt half written")
    assert verify_fin_and_read_bytes(target) is None

    # Explicit opt-out reads raw bytes when finalization is not required.
    result = verify_fin_and_read_bytes(target, require_fin_marker=False)
    assert result is not None
    raw, fin = result
    assert raw == b"corrupt half written"
    assert fin is None


def test_verify_returns_raw_bytes_and_marker_when_valid(tmp_path: Path) -> None:
    target = tmp_path / "daily.csv"
    raw = b"a,b\n1,2\n"
    target.write_bytes(raw)
    _write_fin(target, _valid_payload(target, raw))

    verified = verify_fin_and_read_bytes(target)
    assert verified is not None
    got_raw, marker = verified
    assert got_raw == raw
    assert marker is not None
    assert marker.file == "daily.csv"
    assert marker.rows == 2


@pytest.mark.parametrize(
    "corrupt_text",
    ["{not json", json.dumps({"schema_version": "9.9", "file": "daily.csv"})],
    ids=["invalid_json", "invalid_schema"],
)
def test_verify_raises_blocker_on_invalid_json_or_schema(
    tmp_path: Path, corrupt_text: str
) -> None:
    target = tmp_path / "daily.csv"
    target.write_bytes(b"content")
    Path(f"{target}.fin").write_text(corrupt_text, encoding="utf-8")

    with pytest.raises(QuantError) as exc_info:
        verify_fin_and_read_bytes(target)
    assert exc_info.value.code == DATA_QUALITY_BLOCKER


def test_verify_raises_blocker_on_invalid_utf8_marker(tmp_path: Path) -> None:
    target = tmp_path / "daily.csv"
    target.write_bytes(b"content")
    Path(f"{target}.fin").write_bytes(b"\xff\xfe")

    with pytest.raises(QuantError) as exc_info:
        verify_fin_and_read_bytes(target)
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert "invalid .fin marker schema" in exc_info.value.message


def test_verify_raises_blocker_on_file_mismatch_missing_target_and_byte_mismatch(
    tmp_path: Path,
) -> None:
    target = tmp_path / "daily.csv"
    raw = b"hello"
    target.write_bytes(raw)
    payload = _valid_payload(target, raw)

    # .fin declares another filename.
    _write_fin(target, {**payload, "file": "other.csv"})
    with pytest.raises(QuantError) as exc_file:
        verify_fin_and_read_bytes(target)
    assert exc_file.value.code == DATA_QUALITY_BLOCKER
    assert "mismatch" in exc_file.value.message

    # .fin exists but target file is missing.
    target.unlink()
    _write_fin(target, payload)
    with pytest.raises(QuantError) as exc_missing:
        verify_fin_and_read_bytes(target)
    assert exc_missing.value.code == DATA_QUALITY_BLOCKER

    # Byte length mismatch.
    target.write_bytes(raw + b"!")
    with pytest.raises(QuantError) as exc_bytes:
        verify_fin_and_read_bytes(target)
    assert exc_bytes.value.code == DATA_QUALITY_BLOCKER
    assert exc_bytes.value.details["expected_bytes"] == len(raw)
    assert exc_bytes.value.details["actual_bytes"] == len(raw) + 1


def test_verify_raises_blocker_on_sha256_tamper_with_same_byte_length(tmp_path: Path) -> None:
    target = tmp_path / "daily.csv"
    raw = b"close=10.2\n"
    target.write_bytes(raw)
    _write_fin(target, _valid_payload(target, raw))

    tampered = raw.replace(b"10.2", b"10.3")
    assert len(tampered) == len(raw)
    target.write_bytes(tampered)

    with pytest.raises(QuantError) as exc_info:
        verify_fin_and_read_bytes(target)
    assert exc_info.value.code == DATA_QUALITY_BLOCKER
    assert "sha256" in exc_info.value.message.lower()


def test_write_atomic_with_fin_roundtrip_and_atomic_temp_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[tuple[str, str]] = []
    real_fsync = os.fsync
    real_replace = os.replace

    def spy_fsync(fd: int) -> None:
        events.append(("fsync", str(fd)))
        real_fsync(fd)

    def spy_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        events.append(("replace", f"{Path(src).name}->{Path(dst).name}"))
        real_replace(src, dst)

    monkeypatch.setattr(os, "fsync", spy_fsync)
    monkeypatch.setattr(os, "replace", spy_replace)

    target = tmp_path / "package.json"
    exported_at = datetime(2026, 7, 6, 15, 5, 0, tzinfo=SHANGHAI_TZ)
    written = write_atomic_with_fin(
        target,
        b'{"a":1}\n',
        rows=None,
        producer="quant_live",
        terminal_version="live-1.0",
        exported_at=exported_at,
    )
    assert written == target
    assert [e[0] for e in events] == ["fsync", "replace", "fsync", "replace"]
    assert events[1] == ("replace", ".tmp-package.json->package.json")
    assert events[3] == ("replace", ".tmp-package.json.fin->package.json.fin")

    verified = verify_fin_and_read_bytes(target)
    assert verified is not None
    raw, marker = verified
    assert raw == b'{"a":1}\n'
    assert marker is not None
    assert marker.producer == "quant_live"
    assert marker.rows is None
    assert marker.exported_at == exported_at

    # No leftover temp files.
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(".tmp-")] == []

    # Failure during replace cleans up the temp file and leaves no partial target.
    def failing_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        raise OSError("simulated replace failure")

    monkeypatch.setattr(os, "replace", failing_replace)
    fail_target = tmp_path / "fail.json"
    with pytest.raises(OSError, match="simulated replace failure"):
        atomic_write_bytes(fail_target, b"partial")
    assert not (tmp_path / ".tmp-fail.json").exists()
    assert not fail_target.exists()


@pytest.mark.parametrize(
    ("invalid_option", "expected_cause"),
    [
        ({"exported_at": "2026-07-06T15:05:00"}, ValueError),
        ({"rows": -1}, ValueError),
        ({"terminal_version": "\ud800"}, UnicodeEncodeError),
    ],
    ids=["naive_time", "negative_rows", "utf8_encoding"],
)
def test_invalid_replay_preserves_verifiable_legacy_package(
    tmp_path: Path,
    invalid_option: dict[str, Any],
    expected_cause: type[Exception],
) -> None:
    target = tmp_path / "package.json"
    original_raw = b'{"version":"old"}\n'
    write_atomic_with_fin(
        target,
        original_raw,
        rows=1,
        producer="quant_live",
        terminal_version="live-1.0",
        exported_at="2026-07-06T15:05:00+08:00",
    )
    fin_path = Path(f"{target}.fin")
    original_bytes = (target.read_bytes(), fin_path.read_bytes())

    options: dict[str, Any] = {
        "rows": 2,
        "producer": "quant_live",
        "terminal_version": "live-2.0",
        "exported_at": "2026-07-06T16:05:00+08:00",
        **invalid_option,
    }
    with pytest.raises(QuantError) as exc_info:
        write_atomic_with_fin(target, b'{"version":"new"}\n', **options)

    assert exc_info.value.code == CFG_INVALID
    assert isinstance(exc_info.value.__cause__, expected_cause)
    assert (target.read_bytes(), fin_path.read_bytes()) == original_bytes
    verified = verify_fin_and_read_bytes(target)
    assert verified is not None
    assert verified[0] == original_raw


@pytest.mark.parametrize("existing_package", [False, True], ids=["new_directory", "replay"])
def test_retired_producer_cannot_create_or_modify_files(
    tmp_path: Path, existing_package: bool
) -> None:
    target = tmp_path / ("existing" if existing_package else "new") / "package.json"
    original_files: dict[str, bytes] = {}
    if existing_package:
        write_atomic_with_fin(
            target,
            b"old payload",
            rows=1,
            producer="quant_live",
            exported_at="2026-07-06T15:05:00+08:00",
        )
        target.parent.joinpath("unrelated.txt").write_bytes(b"keep me")
        original_files = {path.name: path.read_bytes() for path in target.parent.iterdir()}

    with pytest.raises(QuantError) as exc_info:
        write_atomic_with_fin(
            target,
            b"new payload",
            rows=1,
            producer="qmt_exporter",
            exported_at="2026-07-06T16:05:00+08:00",
        )

    assert exc_info.value.code == CFG_INVALID
    assert exc_info.value.__cause__ is not None
    if existing_package:
        assert {path.name: path.read_bytes() for path in target.parent.iterdir()} == original_files
    else:
        assert not target.parent.exists()


def test_verify_reads_legacy_qmt_exporter_package(tmp_path: Path) -> None:
    target = tmp_path / "legacy.csv"
    raw = b"legacy payload\n"
    target.write_bytes(raw)
    _write_fin(target, {**_valid_payload(target, raw), "producer": "qmt_exporter"})

    verified = verify_fin_and_read_bytes(target)
    assert verified is not None
    assert verified[0] == raw
    assert verified[1] is not None
    assert verified[1].producer == "qmt_exporter"


def test_write_atomic_with_fin_accepts_qmt_follower(tmp_path: Path) -> None:
    target = tmp_path / "follower.json"
    write_atomic_with_fin(
        target,
        b"payload",
        producer="qmt_follower",
        exported_at="2026-07-06T15:05:00+08:00",
    )

    verified = verify_fin_and_read_bytes(target)
    assert verified is not None
    assert verified[1] is not None
    assert verified[1].producer == "qmt_follower"


def test_verify_propagates_marker_io_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "package.json"
    raw = b"payload"
    target.write_bytes(raw)
    _write_fin(target, _valid_payload(target, raw))
    io_error = PermissionError("simulated marker permission failure")

    def fail_read_text(self: Path, *args: Any, **kwargs: Any) -> str:
        raise io_error

    monkeypatch.setattr(Path, "read_text", fail_read_text)
    with pytest.raises(PermissionError) as exc_info:
        verify_fin_and_read_bytes(target)

    assert exc_info.value is io_error
