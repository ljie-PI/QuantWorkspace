from __future__ import annotations

import json
import ssl
from collections.abc import Callable
from datetime import date
from http.client import HTTPResponse, HTTPSConnection
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest

from qw.__main__ import main
from qw.core.errors import (
    CFG_INVALID,
    SOURCE_AUTH_FAILED,
    SOURCE_RATE_LIMITED,
    SOURCE_UNSUPPORTED,
    QuantError,
)
from qw.data.sources import tushare
from qw.data.sources.tushare import TushareSource
from qw.data.store import DataStore

_DAY = date(2026, 7, 6)
_SECRET = "synthetic_tushare_secret_for_offline_tests"
_RAW_DETAIL = f"synthetic upstream diagnostic quoting {_SECRET}"


def _reply(payload: object, status: int = 200) -> MagicMock:
    response = MagicMock(spec=HTTPResponse)
    response.__enter__.return_value = response
    response.status = status
    response.read.return_value = json.dumps(payload).encode()
    return response


@pytest.fixture
def fake_https(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock]:
    # Even an unconfigured test double has no path to a real connection.
    conn = Mock(spec=HTTPSConnection)
    connect = Mock(return_value=conn)
    monkeypatch.setattr(tushare, "HTTPSConnection", connect)
    return connect, conn


def test_official_https_request_and_dataframe_shape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_https: tuple[Mock, Mock]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("SSLKEYLOGFILE", str(tmp_path / "must-not-exist"))
    source = TushareSource()
    (tmp_path / ".env").write_text(f"TUSHARE_TOKEN={_SECRET}\n", encoding="utf-8")
    connect, conn = fake_https
    conn.getresponse.return_value = _reply(
        {
            "code": 0,
            "data": {
                "fields": ["exchange", "cal_date", "is_open"],
                "items": [["SSE", "20260706", 1]],
            },
        }
    )
    df = source.fetch_trade_cal(_DAY, _DAY)
    assert df.to_dict("records") == [{"exchange": "XSHG", "trade_date": _DAY, "is_open": True}]

    assert connect.call_args.args == ("api.tushare.pro",)
    tls = connect.call_args.kwargs["context"]
    assert tls.minimum_version == ssl.TLSVersion.TLSv1_2
    assert tls.verify_mode == ssl.CERT_REQUIRED and tls.check_hostname
    assert not (tmp_path / "must-not-exist").exists()
    method, path = conn.request.call_args.args
    assert (method, path) == ("POST", "/")
    assert conn.request.call_args.kwargs["headers"] == {"Content-Type": "application/json"}
    assert json.loads(conn.request.call_args.kwargs["body"]) == {
        "api_name": "trade_cal",
        "token": _SECRET,
        "params": {"exchange": "SSE", "start_date": "20260706", "end_date": "20260706"},
        "fields": "exchange,cal_date,is_open",
    }
    conn.close.assert_called_once()


def test_https_pagination_uses_actual_page_length_and_stops_at_explicit_end(
    fake_https: tuple[Mock, Mock],
) -> None:
    _, conn = fake_https
    fields = ["ts_code", "trade_date", "adj_factor"]
    rows = [[f"{code}.SH", "20260706", 1.0] for code in range(600000, 600005)]
    conn.getresponse.side_effect = [
        _reply({"code": 0, "data": {"fields": fields, "items": rows[:2], "has_more": True}}),
        _reply({"code": 0, "data": {"fields": fields, "items": rows[2:], "has_more": False}}),
    ]

    df = TushareSource(token=_SECRET, daily_page_size=3).fetch_adj_factor_by_date(_DAY)

    assert df["instrument_id"].tolist() == [f"XSHG:{code}" for code in range(600000, 600005)]
    assert [json.loads(call.kwargs["body"])["params"] for call in conn.request.call_args_list] == [
        {"limit": 3, "offset": 0, "trade_date": "20260706"},
        {"limit": 3, "offset": 2, "trade_date": "20260706"},
    ]


@pytest.mark.parametrize("has_more", [True, "true"])
def test_https_pagination_handles_empty_page_with_has_more(
    fake_https: tuple[Mock, Mock], has_more: bool | str
) -> None:
    _, conn = fake_https
    conn.getresponse.return_value = _reply(
        {"code": 0, "data": {"fields": ["ts_code"], "items": [], "has_more": has_more}}
    )
    source = TushareSource(token=_SECRET)
    if has_more is True:
        with pytest.raises(QuantError) as exc:
            source.fetch_adj_factor_by_date(_DAY)
        assert exc.value.code == SOURCE_UNSUPPORTED
        assert exc.value.details["reason"] == "pagination_no_progress"
    else:
        assert source.fetch_adj_factor_by_date(_DAY).empty
    conn.request.assert_called_once()


@pytest.mark.parametrize(
    ("first_page", "last_page"),
    [(("S", "R"), ("S",)), (("S",), ("R", "S")), (("R",), ("S",))],
    ids=["overlap", "reverse-overlap", "resumption-first"],
)
def test_suspend_pagination_preserves_halts_in_the_canonical_store(
    fake_https: tuple[Mock, Mock],
    tmp_path: Path,
    first_page: tuple[str, ...],
    last_page: tuple[str, ...],
) -> None:
    _, conn = fake_https
    fields = ["ts_code", "trade_date", "suspend_type"]
    first_rows = [["600000.SH", "20260706", status] for status in first_page]
    last_rows = [["600000.SH", "20260706", status] for status in last_page] + [
        ["600001.SH", "20260706", "R"],
        ["600002.SH", "20260706", "RESUMED"],
        ["600002.SH", "20260706", "UNKNOWN"],
        ["600003.SH", "20260706", None],
    ]
    conn.getresponse.side_effect = [
        _reply({"code": 0, "data": {"fields": fields, "items": first_rows, "has_more": True}}),
        _reply({"code": 0, "data": {"fields": fields, "items": last_rows, "has_more": False}}),
    ]
    fetched = TushareSource(token=_SECRET, daily_page_size=6).fetch_suspend_by_date(_DAY)
    store = DataStore(tmp_path / "store")
    store.write_canonical("suspend", fetched, source="tushare")
    persisted = store.read_canonical("suspend")

    expected = [
        (_DAY, "XSHG:600000", "S", None, "tushare"),
        (_DAY, "XSHG:600001", "R", None, "tushare"),
        (_DAY, "XSHG:600002", "S", None, "tushare"),
        (_DAY, "XSHG:600003", "S", None, "tushare"),
    ]
    assert list(persisted.itertuples(index=False, name=None)) == expected
    assert list(fetched.itertuples(index=False, name=None)) == expected


def test_redirect_does_not_read_body_or_send_second_request(fake_https: tuple[Mock, Mock]) -> None:
    connect, conn = fake_https
    response = _reply(_RAW_DETAIL, status=307)
    response.getheader.return_value = "https://not-tushare.invalid/"
    conn.getresponse.return_value = response

    with pytest.raises(QuantError, match="redirect refused"):
        TushareSource(token=_SECRET, sleep_fn=Mock()).fetch_daily_by_date(_DAY)
    response.read.assert_not_called()
    connect.assert_called_once()
    conn.request.assert_called_once()


@pytest.mark.parametrize(
    ("replies", "code", "reason", "delays"),
    [
        (
            lambda: [_reply({"code": 40203, "msg": _RAW_DETAIL})],
            SOURCE_AUTH_FAILED,
            "auth_failed",
            [],
        ),
        (lambda: [_reply(_RAW_DETAIL, status=403)], SOURCE_AUTH_FAILED, "auth_failed", []),
        (
            lambda: [_reply({"code": -1, "msg": f"rate limit: {_RAW_DETAIL}"})] * 2,
            SOURCE_RATE_LIMITED,
            "rate_limit_exhausted",
            [5.0],
        ),
        (
            lambda: [TimeoutError(_RAW_DETAIL)] * 2,
            SOURCE_RATE_LIMITED,
            "network_error",
            [1.0],
        ),
        (
            lambda: [ssl.SSLCertVerificationError(_RAW_DETAIL)],
            SOURCE_RATE_LIMITED,
            "upstream_error",
            [],
        ),
    ],
)
def test_https_failure_classification_and_retry_are_safe(
    fake_https: tuple[Mock, Mock],
    replies: Callable[[], list[object]],
    code: str,
    reason: str,
    delays: list[float],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, conn = fake_https
    conn.getresponse.side_effect = replies()
    sleeps: list[float] = []
    source = TushareSource(token=_SECRET, retry_times=1, sleep_fn=sleeps.append)
    with pytest.raises(QuantError) as exc:
        source.fetch_daily_by_date(_DAY)
    assert exc.value.code == code
    assert exc.value.details["reason"] == reason
    assert sleeps == delays
    assert conn.request.call_count == len(delays) + 1
    assert _RAW_DETAIL not in f"{exc.value} {exc.value.details} {caplog.text}"
    assert _SECRET not in f"{exc.value} {exc.value.details} {caplog.text}"


@pytest.mark.parametrize(
    ("table", "code", "error"),
    [
        (
            {"fields": ["cal_date"], "items": [[_RAW_DETAIL, 1]]},
            SOURCE_RATE_LIMITED,
            "invalid fields or items",
        ),
        (
            {"fields": ["cal_date"], "items": [[_RAW_DETAIL]]},
            CFG_INVALID,
            "invalid Tushare row fields",
        ),
    ],
)
def test_bad_fields_raise_safe_domain_errors(
    fake_https: tuple[Mock, Mock], table: dict[str, object], code: str, error: str
) -> None:
    _, conn = fake_https
    conn.getresponse.return_value = _reply({"code": 0, "data": table})
    with pytest.raises(QuantError, match=error) as exc:
        TushareSource(token=_SECRET).fetch_trade_cal(_DAY, _DAY)
    assert exc.value.code == code
    assert _RAW_DETAIL not in f"{exc.value} {exc.value.details}"
    assert _SECRET not in f"{exc.value} {exc.value.details}"


@pytest.mark.parametrize("location", ["environment", "dotenv"])
def test_https_auth_failure_never_persists_credential(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_https: tuple[Mock, Mock],
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    location: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    if location == "environment":
        monkeypatch.setenv("TUSHARE_TOKEN", _SECRET)
    else:
        (tmp_path / ".env").write_text(f"export TUSHARE_TOKEN='{_SECRET}'\n", encoding="utf-8")
    _, conn = fake_https
    conn.getresponse.return_value = _reply({"code": 40203, "msg": _RAW_DETAIL})
    config = tmp_path / "sources.yaml"
    config.write_text("datasets:\n  stock_basic: {primary: tushare}\n", encoding="utf-8")
    day = _DAY.isoformat()

    assert (
        main(
            [
                "data",
                "sync",
                "--start",
                day,
                "--end",
                day,
                "--datasets",
                "stock_basic",
                "--sources-config",
                str(config),
                "--runs-dir",
                "runs",
                "--data-dir",
                "store",
            ],
            source_factory=lambda cfg, _: {"tushare": TushareSource(config=cfg.tushare)},
        )
        == 1
    )
    assert json.loads(conn.request.call_args.kwargs["body"])["token"] == _SECRET
    captured = capsys.readouterr()
    assert SOURCE_AUTH_FAILED in captured.err
    checkpoint = DataStore(tmp_path / "store").get_checkpoint("stock_basic", f"{day}_{day}")
    assert checkpoint is not None and checkpoint.status == "failed"
    assert checkpoint.note is not None and SOURCE_AUTH_FAILED in checkpoint.note
    meta = next((tmp_path / "runs").glob("*/run_meta.json")).read_text(encoding="utf-8")
    assert json.loads(meta)["error_code"] == SOURCE_AUTH_FAILED
    for output in (captured.err, captured.out, checkpoint.note, meta, caplog.text):
        assert _SECRET not in output
        assert _RAW_DETAIL not in output
