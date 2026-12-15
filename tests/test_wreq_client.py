import asyncio
import threading
import typing
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from wreq import wreq as wreq_types

import telegrinder.client.wreq_client as wreq_client_module
from telegrinder.client.wreq_client import WreqClient


class _FakeStatus:
    def __init__(self, value: int) -> None:
        self._value = value

    def as_int(self) -> int:
        return self._value


class _FakeResponse:
    def __init__(self, body: bytes) -> None:
        self.status = _FakeStatus(HTTPStatus.OK)
        self._body = body

    async def bytes(self) -> memoryview:
        return memoryview(self._body)


class _FakeRequestContext:
    def __init__(self, body: bytes) -> None:
        self._response = _FakeResponse(body)

    async def __aenter__(self) -> _FakeResponse:
        return self._response

    async def __aexit__(self, *args: typing.Any) -> None:
        return None


class _RecordingWreqClient:
    def __init__(self, **config: typing.Any) -> None:
        self.config = config
        self.requests: list[dict[str, typing.Any]] = []

    def request(self, **kwargs: typing.Any) -> _FakeRequestContext:
        self.requests.append(kwargs)
        return _FakeRequestContext(b"ok")

    def close(self) -> None:
        return None


@pytest.fixture()
def created_wreq_clients(monkeypatch: pytest.MonkeyPatch) -> list[_RecordingWreqClient]:
    created: list[_RecordingWreqClient] = []

    def fake_client(**config: typing.Any) -> _RecordingWreqClient:
        client = _RecordingWreqClient(**config)
        created.append(client)
        return client

    monkeypatch.setattr(wreq_client_module.wreq, "Client", fake_client)
    return created


@pytest.mark.asyncio()
async def test_default_client_keeps_http2_only_and_forces_http2(
    created_wreq_clients: list[_RecordingWreqClient],
) -> None:
    client = WreqClient()

    wreq_client = created_wreq_clients[-1]
    assert wreq_client.config["http2_only"] is True

    await client.request("https://example.com")

    assert wreq_client.requests[-1]["version"] is wreq_types.Version.HTTP_2


@pytest.mark.asyncio()
async def test_http2_only_false_does_not_force_http2_version(
    created_wreq_clients: list[_RecordingWreqClient],
) -> None:
    client = WreqClient(http2_only=False)

    wreq_client = created_wreq_clients[-1]
    assert wreq_client.config["http2_only"] is False

    await client.request("http://example.com")

    assert "version" not in wreq_client.requests[-1]


@pytest.mark.asyncio()
async def test_explicit_request_version_is_still_respected(
    created_wreq_clients: list[_RecordingWreqClient],
) -> None:
    client = WreqClient(http2_only=False, request_version=wreq_types.Version.HTTP_11)

    await client.request("http://example.com")

    assert created_wreq_clients[-1].requests[-1]["version"] is wreq_types.Version.HTTP_11


@pytest.mark.asyncio()
async def test_http2_only_false_works_with_http1_server_without_h2c() -> None:
    requests: list[str] = []

    class Http1Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            requests.append(self.requestline)
            body = b"hello over http/1.1"
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: typing.Any) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Http1Handler)
    server.daemon_threads = True
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    try:
        client = WreqClient(http2_only=False)
        try:
            url = f"http://127.0.0.1:{server.server_port}/http1"
            response = await asyncio.wait_for(client.request(url), timeout=10.0)
        finally:
            await client.close()
    finally:
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=5.0)

    assert response.status == HTTPStatus.OK
    assert response.content == b"hello over http/1.1"
    assert response.response.version is wreq_types.Version.HTTP_11
    assert requests == ["GET /http1 HTTP/1.1"]
