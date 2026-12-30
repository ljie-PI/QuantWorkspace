"""Contract tests for the real Tushare transport using only synthetic credentials."""

import json
import ssl
from collections import deque
from collections.abc import Callable
from datetime import date
from io import BytesIO

import pytest

from qw.core.errors import SOURCE_AUTH_FAILED, SOURCE_RATE_LIMITED, QuantError
from qw.data.sources import tushare

TOKEN = "synthetic-transport-fixture"
TRADE_DATE = date(2026, 12, 30)


class Response(BytesIO):
    def __init__(
        self, payload: dict[str, object] | bytes, *, status: int = 200, location: str = ""
    ) -> None:
        body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        super().__init__(body)
        self.status = status
        self.location = location

    def getheader(self, name: str) -> str:
        return self.location if name.lower() == "location" else ""


class FakeHTTPS:
    def __init__(self) -> None:
        self.targets: list[tuple[str, ssl.SSLContext]] = []
        self.requests: list[tuple[str, str, dict[str, object]]] = []
        self.responses: deque[Response | Exception] = deque()

    def connect(self, host: str, *, timeout: float, context: ssl.SSLContext) -> "FakeHTTPS":
        self.targets.append((host, context))
        return self

    def request(self, method: str, path: str, *, body: bytes, headers: dict[str, str]) -> None:
        self.requests.append((method, path, json.loads(body)))

    def getresponse(self) -> Response:
        result = self.responses.popleft()
        if isinstance(result, Exception):
            raise result
        return result

    def close(self) -> None:
        pass


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch) -> FakeHTTPS:
    transport = FakeHTTPS()
    monkeypatch.setattr(tushare, "HTTPSConnection", transport.connect)
    return transport


def source(*, sleep_fn: Callable[[float], None] = lambda _: None) -> tushare.TushareSource:
    return tushare.TushareSource(
        token=TOKEN, client=tushare._TushareHttpsClient(TOKEN), retry_times=1, sleep_fn=sleep_fn
    )


def calendar_response() -> Response:
    return Response(
        {
            "code": 0,
            "data": {
                "fields": ["exchange", "cal_date", "is_open"],
                "items": [["SSE", "20261230", 1]],
            },
        }
    )


def test_official_https_request_and_dataframe_contract(wire: FakeHTTPS) -> None:
    wire.responses.append(calendar_response())
    frame = source().fetch_trade_cal(TRADE_DATE, TRADE_DATE)
    assert frame.to_dict("records") == [
        {"exchange": "XSHG", "trade_date": TRADE_DATE, "is_open": True}
    ]
    ((host, tls),) = wire.targets
    assert host == "api.tushare.pro"
    assert tls.check_hostname and tls.verify_mode == ssl.CERT_REQUIRED
    assert tls.minimum_version >= ssl.TLSVersion.TLSv1_2
    assert wire.requests == [
        (
            "POST",
            "/",
            {
                "api_name": "trade_cal",
                "token": TOKEN,
                "params": {"exchange": "SSE", "start_date": "20261230", "end_date": "20261230"},
                "fields": "exchange,cal_date,is_open",
            },
        )
    ]


@pytest.mark.parametrize(
    "location", ["http://api.tushare.pro/", "https://other.invalid/", "https://api.tushare.pro/v2"]
)
def test_redirect_never_sends_a_second_request_or_echoes_response(
    wire: FakeHTTPS, location: str
) -> None:
    wire.responses.append(Response({"message": TOKEN}, status=307, location=location))
    with pytest.raises(QuantError, match="HTTPS redirect refused") as exc:
        source().fetch_trade_cal(TRADE_DATE, TRADE_DATE)
    assert len(wire.requests) == 1
    assert TOKEN not in str(exc.value) and location not in str(exc.value)


@pytest.mark.parametrize(
    ("code", "msg"), [(40101, "您的token不对，请确认。"), (40203, "没有接口访问权限")]
)
def test_auth_errors_are_not_retried_and_do_not_echo_provider_text(
    wire: FakeHTTPS, code: int, msg: str
) -> None:
    wire.responses.append(Response({"code": code, "msg": f"{msg}: {TOKEN}"}))
    with pytest.raises(QuantError, match=f"Tushare API code {code}") as exc:
        source().fetch_trade_cal(TRADE_DATE, TRADE_DATE)
    assert exc.value.code == SOURCE_AUTH_FAILED and len(wire.requests) == 1
    assert TOKEN not in str(exc.value) and msg not in str(exc.value)


def test_shared_permission_rate_code_retries_only_frequency_error(
    wire: FakeHTTPS, caplog: pytest.LogCaptureFixture
) -> None:
    wire.responses.extend(
        [Response({"code": 40203, "msg": f"每分钟最多访问1次: {TOKEN}"}), calendar_response()]
    )
    sleeps: list[float] = []
    assert len(source(sleep_fn=sleeps.append).fetch_trade_cal(TRADE_DATE, TRADE_DATE)) == 1
    assert sleeps == [1.0] and len(wire.requests) == 2
    assert "retrying" in caplog.text and TOKEN not in caplog.text


@pytest.mark.parametrize(
    ("response", "error"),
    [
        (ssl.SSLCertVerificationError(TOKEN), "certificate verification failed"),
        (Response(f"invalid JSON {TOKEN}".encode()), "invalid JSON"),
    ],
)
def test_transport_does_not_log_untrusted_exception_or_body(
    wire: FakeHTTPS, response: Response | Exception, error: str
) -> None:
    wire.responses.append(response)
    with pytest.raises(QuantError, match=error) as exc:
        source().fetch_trade_cal(TRADE_DATE, TRADE_DATE)
    assert exc.value.code == SOURCE_RATE_LIMITED and len(wire.requests) == 1
    assert TOKEN not in str(exc.value)
