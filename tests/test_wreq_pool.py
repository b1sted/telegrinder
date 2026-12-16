import asyncio
import datetime
import shutil
import ssl
import subprocess
import typing
from http import HTTPStatus
from pathlib import Path

import pytest
import wreq

import telegrinder.client.wreq_client as wreq_client_module
from telegrinder.client.wreq_client import WreqClient


@pytest.fixture()
def tls_cert(tmp_path: Path) -> tuple[Path, Path]:
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("openssl is not available")

    cert_path = tmp_path / "cert.pem"
    key_path = tmp_path / "key.pem"
    subprocess.run(
        [openssl, "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(key_path)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            openssl,
            "req",
            "-new",
            "-x509",
            "-key",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
        ],
        check=True,
        capture_output=True,
    )
    return cert_path, key_path


class _TlsKeepAliveServer:
    def __init__(self) -> None:
        self.tls_handshakes = 0
        self.requests = 0
        self._writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task[typing.Any]] = set()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.tls_handshakes += 1
        self._writers.add(writer)
        if (task := asyncio.current_task()) is not None:
            self._tasks.add(task)
        try:
            while True:
                await reader.readuntil(b"\r\n\r\n")
                self.requests += 1
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Length: 2\r\n"
                    b"Connection: keep-alive\r\n"
                    b"Content-Type: text/plain\r\n\r\n"
                    b"ok"
                )
                await writer.drain()
        except asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError:
            pass
        finally:
            writer.close()

    async def cleanup(self) -> None:
        for writer in tuple(self._writers):
            writer.close()
        for task in tuple(self._tasks):
            task.cancel()
        await asyncio.gather(*tuple(self._tasks), return_exceptions=True)
        self._writers.clear()
        self._tasks.clear()


def test_default_pool_idle_per_host_matches_max_size(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[dict[str, typing.Any]] = []

    class _FakeWreqClient:
        def __init__(self, **config: typing.Any) -> None:
            created.append(config)

        def close(self) -> None:
            return None

    monkeypatch.setattr(wreq_client_module.wreq, "Client", _FakeWreqClient)

    _ = WreqClient()
    assert created[-1]["pool_max_size"] == 64
    assert created[-1]["pool_max_idle_per_host"] == created[-1]["pool_max_size"]
    assert created[-1]["pool_idle_timeout"] == datetime.timedelta(seconds=60)

    _ = WreqClient(pool_max_size=128)
    assert created[-1]["pool_max_size"] == 128
    assert created[-1]["pool_max_idle_per_host"] == 128

    _ = WreqClient(pool_max_size=128, pool_max_idle_per_host=16)
    assert created[-1]["pool_max_idle_per_host"] == 16


@pytest.mark.parametrize(("concurrency", "total"), [(5, 25), (64, 320)])
async def test_tls_connections_reused_across_concurrent_requests(
    tls_cert: tuple[Path, Path],
    concurrency: int,
    total: int,
) -> None:
    cert_path, key_path = tls_cert
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_context.load_cert_chain(certfile=cert_path, keyfile=key_path)

    server_state = _TlsKeepAliveServer()
    server = await asyncio.start_server(server_state.handle, "127.0.0.1", 0, ssl=ssl_context)
    port = server.sockets[0].getsockname()[1]
    url = f"https://127.0.0.1:{port}/"

    client = WreqClient(
        request_version=wreq.Version.HTTP_11,
        http2_only=False,
        tls_verify=False,
    )
    semaphore = asyncio.Semaphore(concurrency)

    async def request_once() -> HTTPStatus:
        async with semaphore:
            return (await client.request(url)).status

    try:
        statuses = await asyncio.wait_for(
            asyncio.gather(*(request_once() for _ in range(total))),
            timeout=30.0,
        )
    finally:
        await client.close()
        server.close()
        await server_state.cleanup()
        await server.wait_closed()

    assert statuses == [HTTPStatus.OK] * total
    assert server_state.requests == total
    assert server_state.tls_handshakes <= concurrency
