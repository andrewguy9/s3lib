from collections.abc import Callable
from os import PathLike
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


# What callers may hand to put_object: text is accepted and coerced at the top
# of the put path by _prepare_content; a Path is opened 'rb' and closed for
# the caller. A plain str is always text, never a path.
CONTENT = str | bytes | Readable | PathLike[str]

# What travels below _prepare_content: bytes already in memory, or a binary
# stream. No text, so no encoding decisions are made down there.
WIRE_CONTENT = bytes | Readable

# Decides a Content-Type from the key and the content as the caller passed it;
# None means "no opinion". See guess_content_type for the extension-based one.
ContentTyper = Callable[[str, CONTENT], str | None]
