import dataclasses
import pathlib
import secrets
import typing

from msgspex import encoder

type ChunkStream = typing.AsyncIterable[bytes] | typing.Iterable[bytes]
type ChunkStreamFactory = typing.Callable[[], ChunkStream]


@dataclasses.dataclass(frozen=True, slots=True)
class StreamingFile:
    """Source of bytes that can be streamed into a multipart upload."""

    path: pathlib.Path | None = None
    factory: ChunkStreamFactory | None = None
    length: int | None = None
    mime: str | None = None

    def __post_init__(self) -> None:
        if (self.path is None) == (self.factory is None):
            raise ValueError("Either `path` or `factory` must be provided, but not both.")


type Files = dict[str, tuple[str, bytes | StreamingFile]]


class InputFile:
    """Object `InputFile`, see the [documentation](https://core.telegram.org/bots/api#inputfile).

    This object represents the contents of a file to be uploaded. Must be posted using `multipart/form-data` in the usual way that files are uploaded via the browser.
    """

    __slots__ = ("filename", "data")

    filename: str
    """File name."""

    data: bytes | StreamingFile
    """Bytes of file or a streaming source."""

    def __init__(self, filename: str, data: bytes | StreamingFile) -> None:
        self.filename = filename
        self.data = data

    def __repr__(self) -> str:
        if isinstance(self.data, StreamingFile):
            return "{}(filename={!r}, data={!r})".format(
                type(self).__name__,
                self.filename,
                self.data,
            )
        return "{}(filename={!r}, data={!r})".format(
            type(self).__name__,
            self.filename,
            (self.data[:30] + b"...") if len(self.data) > 30 else self.data,
        )

    @classmethod
    def from_path(cls, path: str | pathlib.Path, /) -> typing.Self:
        path = pathlib.Path(path)
        return cls(path.name, path.read_bytes())

    @classmethod
    def from_path_streaming(cls, path: str | pathlib.Path, /) -> typing.Self:
        """Create an `InputFile` that is streamed from disk instead of being read into memory."""
        path = pathlib.Path(path)
        return cls(path.name, StreamingFile(path=path, length=path.stat().st_size))

    @classmethod
    def from_stream(
        cls,
        filename: str,
        chunks: ChunkStream | ChunkStreamFactory,
        *,
        length: int | None = None,
        mime: str | None = None,
    ) -> typing.Self:
        """Create an `InputFile` uploaded from a sync/async chunk stream.

        Pass a callable returning a fresh stream when the upload may be retried.
        """
        factory: ChunkStreamFactory = chunks if callable(chunks) else lambda: chunks
        return cls(filename, StreamingFile(factory=factory, length=length, mime=mime))

    def _to_multipart(self, files: Files, /) -> str:
        attach_name = secrets.token_urlsafe(16)
        files[attach_name] = (self.filename, self.data)
        return f"attach://{attach_name}"


@encoder.add_enc_hook(InputFile)
def encode_input_file(input_file: InputFile, files: Files) -> str:
    return input_file._to_multipart(files)


__all__ = ("InputFile", "StreamingFile")
