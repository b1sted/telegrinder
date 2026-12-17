import asyncio
import contextlib
import gc
import json
import os
import pathlib
import re
import typing

import pytest
import wreq

from telegrinder.api import API, Token
from telegrinder.client import WreqClient
from telegrinder.types.input_file import InputFile

from .test_utils import MockedHttpClient

type RequestHandler = typing.Callable[
    [asyncio.StreamReader, asyncio.StreamWriter, str, str, dict[str, str]],
    typing.Awaitable[None],
]


@contextlib.asynccontextmanager
async def serve_http(handler: RequestHandler) -> typing.AsyncIterator[str]:
    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            request_line, *header_lines = head.split(b"\r\n")
            method_bytes, path_bytes, _ = request_line.split(b" ")
            headers: dict[str, str] = {}
            for line in header_lines:
                if b":" in line:
                    key, value = line.split(b":", 1)
                    headers[key.decode().lower()] = value.decode().strip()
            await handler(
                reader,
                writer,
                method_bytes.decode(),
                path_bytes.decode(),
                headers,
            )
        except asyncio.IncompleteReadError, ConnectionError:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    assert server.sockets
    port = server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.close()
        await server.wait_closed()


async def read_request_body(reader: asyncio.StreamReader, headers: dict[str, str]) -> bytes:
    if "content-length" in headers:
        return await reader.readexactly(int(headers["content-length"]))

    assert headers.get("transfer-encoding", "").lower() == "chunked"
    chunks: list[bytes] = []
    while True:
        size_line = await reader.readline()
        size = int(size_line.strip(), 16)
        if size == 0:
            await reader.readline()
            break
        chunks.append(await reader.readexactly(size))
        await reader.readexactly(2)
    return b"".join(chunks)


async def write_response(
    writer: asyncio.StreamWriter,
    status: int,
    body: bytes,
    *,
    reason: str = "OK",
    headers: dict[str, str] | None = None,
) -> None:
    raw_headers = {
        "Content-Length": str(len(body)),
        "Connection": "close",
        **(headers or {}),
    }
    head = f"HTTP/1.1 {status} {reason}\r\n" + "".join(f"{key}: {value}\r\n" for key, value in raw_headers.items())
    writer.write(head.encode() + b"\r\n" + body)
    await writer.drain()


async def write_json(writer: asyncio.StreamWriter, payload: typing.Any, status: int = 200) -> None:
    await write_response(
        writer,
        status,
        json.dumps(payload).encode(),
        reason="OK" if status == 200 else "Not Found",
        headers={"Content-Type": "application/json"},
    )


def make_local_api(base_url: str) -> API:
    http = WreqClient(
        http2_only=False,
        request_version=wreq.Version.HTTP_11,
        tls_verify=False,
    )
    api = API(Token("123:ABCdef"), http=http, retryer=False)
    setattr(api, "API_URL", f"{base_url}/")  # noqa: B010
    setattr(api, "API_FILE_URL", f"{base_url}/file/")  # noqa: B010
    return api


def extract_multipart_part(body: bytes, content_type: str, marker: bytes) -> tuple[bytes, bytes]:
    boundary = content_type.split("boundary=", 1)[1].encode()
    for part in body.split(b"--" + boundary):
        if marker not in part:
            continue
        part_headers, data = part.split(b"\r\n\r\n", 1)
        return part_headers, data[:-2] if data.endswith(b"\r\n") else data
    raise AssertionError(f"Multipart part with marker {marker!r} not found")


def current_rss_mib() -> float:
    with open("/proc/self/statm") as statm:
        pages = int(statm.read().split()[1])
    return pages * os.sysconf("SC_PAGE_SIZE") / (1024 * 1024)


@pytest.mark.asyncio()
async def test_download_file_to_path_streams_to_disk(tmp_path: pathlib.Path):
    payload = bytes(range(256)) * 8192  # 2 MiB
    server_chunks = 0

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        nonlocal server_chunks
        writer.write(
            f"HTTP/1.1 200 OK\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode(),
        )
        await writer.drain()
        for offset in range(0, len(payload), 32 * 1024):
            writer.write(payload[offset : offset + 32 * 1024])
            await writer.drain()
            server_chunks += 1

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            destination = tmp_path / "downloaded.bin"
            result = await api.download_file_to_path("documents/file.bin", destination)

            assert result
            assert result.unwrap() == destination
            assert destination.read_bytes() == payload
            assert server_chunks == 64
        finally:
            await api.http.close()


@pytest.mark.asyncio()
async def test_download_file_still_returns_bytes():
    payload = b"legacy download"

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        await write_response(writer, 200, payload)

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            result = await api.download_file("documents/file.bin")

            assert result
            assert type(result.unwrap()) is bytes
            assert result.unwrap() == payload
        finally:
            await api.http.close()


@pytest.mark.asyncio()
async def test_download_file_to_path_removes_partial_file_on_interrupt(tmp_path: pathlib.Path):
    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\nConnection: close\r\n\r\n" + b"x" * 1024)
        await writer.drain()

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            destination = tmp_path / "partial.bin"
            with pytest.raises(Exception):
                await api.download_file_to_path("documents/file.bin", destination)
            assert not destination.exists()
        finally:
            await api.http.close()


@pytest.mark.asyncio()
async def test_download_file_to_path_returns_api_error(tmp_path: pathlib.Path):
    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        await write_json(
            writer,
            {"ok": False, "error_code": 404, "description": "Not Found"},
            status=404,
        )

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            destination = tmp_path / "missing.bin"
            result = await api.download_file_to_path("documents/missing.bin", destination)

            assert not result
            assert result.error.code == 404
            assert result.error.error == "Not Found"
            assert result.error.is_download_file is True
            assert not destination.exists()
        finally:
            await api.http.close()


@pytest.mark.asyncio()
async def test_download_file_to_path_falls_back_to_buffered_client(tmp_path: pathlib.Path):
    api = API(Token("123:ABCdef"), http=MockedHttpClient(b"fallback-content"))
    destination = tmp_path / "fallback.bin"

    result = await api.download_file_to_path("documents/file.bin", destination)

    assert result
    assert result.unwrap() == destination
    assert destination.read_bytes() == b"fallback-content"


@pytest.mark.asyncio()
async def test_upload_streaming_file_from_path(tmp_path: pathlib.Path):
    file_data = bytes(range(256)) * 2048  # 512 KiB
    source = tmp_path / "document.bin"
    source.write_bytes(file_data)
    captured: dict[str, typing.Any] = {}

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        captured["headers"] = headers
        captured["body"] = await read_request_body(reader, headers)
        await write_json(writer, {"ok": True, "result": {"ok": 1}})

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            result = await api.request(
                "sendDocument",
                data={
                    "chat_id": 123,
                    "document": InputFile.from_path_streaming(source),
                },
            )

            assert result
            assert result.unwrap() == {"ok": 1}
            headers = captured["headers"]
            assert "content-length" in headers
            part_headers, part_data = extract_multipart_part(
                captured["body"],
                headers["content-type"],
                b'filename="document.bin"',
            )
            name_match = re.search(rb'name="([^"]+)"', part_headers)
            assert name_match is not None
            attach_name = name_match.group(1)
            assert b"attach://" + attach_name + b"\r\n" in captured["body"]
            assert part_data == file_data
        finally:
            await api.http.close()


@pytest.mark.asyncio()
async def test_upload_streaming_file_closes_source_on_interrupt():
    class Source:
        closed = False

        def __iter__(self) -> typing.Iterator[bytes]:
            while True:
                yield b"x" * (64 * 1024)

        def close(self) -> None:
            self.closed = True

    sources: list[Source] = []

    def source_factory() -> Source:
        sources.append(Source())
        return sources[-1]

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        await reader.read(1024)

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            with pytest.raises(Exception):
                await api.request(
                    "sendDocument",
                    data={
                        "chat_id": 123,
                        "document": InputFile.from_stream(
                            "stream.bin",
                            source_factory,
                            length=16 * 1024 * 1024,
                        ),
                    },
                )
            assert sources
            assert all(source.closed for source in sources)
        finally:
            await api.http.close()


@pytest.mark.asyncio()
async def test_upload_streaming_file_from_async_generator():
    block = bytes(range(256)) * 256  # 64 KiB
    expected = block * 16  # 1 MiB
    captured: dict[str, typing.Any] = {}

    async def chunks() -> typing.AsyncIterator[bytes]:
        for _ in range(16):
            yield block

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        captured["headers"] = headers
        captured["body"] = await read_request_body(reader, headers)
        await write_json(writer, {"ok": True, "result": {"ok": 1}})

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            result = await api.request(
                "sendDocument",
                data={
                    "chat_id": 123,
                    "document": InputFile.from_stream(
                        "stream.bin",
                        chunks,
                        length=len(expected),
                        mime="application/octet-stream",
                    ),
                },
            )

            assert result
            assert result.unwrap() == {"ok": 1}
            headers = captured["headers"]
            assert "content-length" in headers
            part_headers, part_data = extract_multipart_part(
                captured["body"],
                headers["content-type"],
                b'filename="stream.bin"',
            )
            assert b"Content-Type: application/octet-stream" in part_headers
            assert part_data == expected
        finally:
            await api.http.close()


@pytest.mark.skipif(not pathlib.Path("/proc/self/statm").exists(), reason="Requires Linux /proc")
@pytest.mark.asyncio()
async def test_streaming_download_memory_is_bounded(tmp_path: pathlib.Path):
    size = 5 * 1024 * 1024
    block = b"x" * 65536
    iterations = 32

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        writer.write(
            f"HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n".encode(),
        )
        await writer.drain()
        for _ in range(size // len(block)):
            writer.write(block)
            await writer.drain()

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            destination = tmp_path / "large.bin"
            warmup = await api.download_file_to_path("warmup.bin", destination)
            assert warmup

            gc.collect()
            baseline = current_rss_mib()
            for index in range(iterations):
                result = await api.download_file_to_path(f"file-{index}.bin", destination)
                assert result
            gc.collect()
            delta = current_rss_mib() - baseline

            assert destination.stat().st_size == size
            assert delta < 64, f"post-GC RSS grew by {delta:.1f} MiB during streaming download"
        finally:
            await api.http.close()


@pytest.mark.skipif(not pathlib.Path("/proc/self/statm").exists(), reason="Requires Linux /proc")
@pytest.mark.asyncio()
async def test_streaming_upload_memory_is_bounded(tmp_path: pathlib.Path):
    size = 5 * 1024 * 1024
    block = b"x" * 65536
    iterations = 32
    source = tmp_path / "large-upload.bin"
    with source.open("wb") as file:
        for _ in range(size // len(block)):
            file.write(block)

    async def chunks() -> typing.AsyncIterator[bytes]:
        for _ in range(size // len(block)):
            yield block

    async def handler(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        headers: dict[str, str],
    ) -> None:
        remaining = int(headers["content-length"])
        while remaining:
            chunk = await reader.readexactly(min(remaining, 65536))
            remaining -= len(chunk)
        await write_json(writer, {"ok": True, "result": {"ok": 1}})

    async with serve_http(handler) as base_url:
        api = make_local_api(base_url)
        try:
            for document in (
                InputFile.from_path_streaming(source),
                InputFile.from_stream("stream.bin", chunks, length=size),
            ):
                warmup = await api.request(
                    "sendDocument",
                    data={"chat_id": 123, "document": document},
                )
                assert warmup

            gc.collect()
            baseline = current_rss_mib()
            for index in range(iterations):
                document = (
                    InputFile.from_path_streaming(source)
                    if index % 2 == 0
                    else InputFile.from_stream("stream.bin", chunks, length=size)
                )
                result = await api.request(
                    "sendDocument",
                    data={"chat_id": 123, "document": document},
                )
                assert result
            gc.collect()
            delta = current_rss_mib() - baseline

            assert delta < 64, f"post-GC RSS grew by {delta:.1f} MiB during streaming upload"
        finally:
            await api.http.close()
