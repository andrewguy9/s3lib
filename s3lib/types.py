from typing import Literal, Protocol, runtime_checkable

HTTP_METHOD = Literal["GET", "PUT", "DELETE", "HEAD", "POST"]


@runtime_checkable
class Readable(Protocol):
    """Minimum a stream needs for http.client to send it as a request body."""

    def read(self, size: int = -1, /) -> bytes: ...


@runtime_checkable
class SeekTell(Readable, Protocol):
    """Readable stream whose length can be measured by seeking (BytesIO, files)."""

    def seek(self, offset: int, whence: int = 0, /) -> int: ...
    def tell(self) -> int: ...


@runtime_checkable
class HasFileno(Readable, Protocol):
    """Readable stream backed by a file descriptor (open files, pipes)."""

    def fileno(self) -> int: ...


CONTENT = str | bytes | Readable
