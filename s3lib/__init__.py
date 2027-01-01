import codecs
import io
import mimetypes
import ssl
import zlib
from binascii import b2a_base64
from collections.abc import Generator, Iterable
from hashlib import md5, sha1, sha256
from hmac import new as hmac_new
from http.client import (
    NO_CONTENT,
    OK,
    HTTPConnection,
    HTTPException,
    HTTPResponse,
    HTTPSConnection,
    IncompleteRead,
    RemoteDisconnected,
)
from logging import DEBUG, getLogger
from logging import basicConfig as logging_basicConfig
import os
from contextlib import suppress
from os import PathLike, environ, fstat
from tempfile import TemporaryFile
from stat import S_ISREG, ST_SIZE
from sys import stderr
from time import time
from dataclasses import dataclass, field
from datetime import datetime
from email.utils import parsedate_to_datetime
from enum import Enum
from typing import IO, Generic, NamedTuple, TypedDict, TypeVar, cast, overload
from urllib.parse import quote
from xml.etree.ElementTree import Element, SubElement, tostring
from xml.etree.ElementTree import fromstring as parse

from .pool import ConnectionLease, ConnectionPool  # noqa: F401
from .sigv4 import HTTP_METHOD, get_timestamp, hash_str_payload, sign_request_v4
from .utils import batchify, raise_http_resp_error
from .errors import (  # noqa: F401  re-exported
    S3Error,
    NotFound,
    NoSuchKey,
    NoSuchBucket,
    AccessDenied,
    BadDigest,
    BodyMismatch,
    Sha256Mismatch,
    PreconditionFailed,
    precondition_failed_from_response,
    request_ids,
)

__all__ = [
    # connections
    "Connection",
    "ConnectionPool",
    "ConnectionLease",
    "DEFAULT_RETRIES",
    # results and payload types
    "CommonPrefix",
    "S3ByteStream",
    "PutResult",
    "GetResult",
    "GetOutcome",
    "Checksum",
    "DeleteOutcome",
    "CONTENT",
    "ContentTyper",
    "guess_content_type",
    "request_ids",
    # list_bucket2 attribute names
    "LIST_BUCKET_KEY",
    "LIST_BUCKET_ATTRIBUTES",
    "LIST_BUCKET_CHECKSUM_ATTRIBUTES",
    "LIST_BUCKET_ALL_ATTRIBUTES",
    # errors
    "S3Error",
    "NotFound",
    "NoSuchKey",
    "NoSuchBucket",
    "AccessDenied",
    "BadDigest",
    "BodyMismatch",
    "Sha256Mismatch",
    "PreconditionFailed",
    "ChecksumMismatch",
    "TruncatedBody",
    "ConnectionLifecycleError",
]
from .types import CONTENT, WIRE_CONTENT, ContentTyper, Readable, SeekTell, HasFileno


@dataclass(frozen=True)
class CommonPrefix:
    """A service-grouped prefix from a delimited listing, with no object metadata."""

    prefix: str


# Configure module-level logger
logger = getLogger(__name__)

# Attempts after the first on connection errors, unless a call says otherwise.
DEFAULT_RETRIES = 2

# Enable debug logging via S3LIB_DEBUG environment variable
if environ.get("S3LIB_DEBUG"):
    logging_basicConfig(
        level=DEBUG,
        format="[%(asctime)s] %(levelname)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=stderr,
    )
    logger.setLevel(DEBUG)


class PutResult(TypedDict):
    """
    Result of a successful put_object2() call.

    etag:       ETag of the stored object (use with if_match for consistency checks)
    version_id: Version ID if bucket versioning is enabled, otherwise None
    checksum:   Server-confirmed checksum value if one was sent, otherwise None
    """

    etag: str
    version_id: str | None
    checksum: str | None


class DeleteOutcome(NamedTuple):
    """One key's result from delete_objects2().

    key:     The key, as given.
    deleted: True if S3 reports it gone (whether or not it existed).
    code:    S3's error code when not deleted, e.g. "AccessDenied"; else None.
    message: S3's error message when not deleted; else None.
    """

    key: str
    deleted: bool
    code: str | None
    message: str | None


class GetOutcome(Enum):
    """What a get_object3() call did, in the caller's terms."""

    DOWNLOADED = "downloaded"
    UNCHANGED = "unchanged"  # if_none_match matched: you already have this version
    CHANGED = "changed"  # if_match failed: the object is no longer the version you saw


@dataclass(frozen=True)
class Checksum:
    """The checksum S3 holds for an object: algorithm (e.g. "SHA256"), base64
    value, and type ("FULL_OBJECT", or "COMPOSITE" for a multipart upload,
    which is not a hash of the bytes)."""

    algorithm: str
    value: str
    type: str


BodyT = TypeVar("BodyT")


@dataclass(frozen=True)
class GetResult(Generic[BodyT]):
    """
    Result of get_object3(): the body in the form asked for, and the object's
    metadata as named fields instead of HTTP headers.

    body:          S3ByteStream, bytes, str or the byte count written, per
                   ``into``; None when a condition stopped the download.
    outcome:       DOWNLOADED, UNCHANGED (if_none_match matched) or CHANGED
                   (if_match failed). ``downloaded`` is the boolean form.
    etag:          Without quotes; feed it back to if_match / if_none_match.
    version_id:    On a versioned bucket, else None.
    size:          Content-Length of what was sent: the whole object, or the
                   range asked for.
    content_type:  As stored, charset parameter included.
    charset:       The charset parameter of content_type, or None.
    last_modified: An aware datetime.
    storage_class: "STANDARD" when S3 does not say.
    metadata:      User metadata, the x-amz-meta- prefix removed.
    checksum:      What S3 holds for the object, or None (ranges carry none).
    verified:      True if the body was checked against ``checksum`` before
                   this result was returned. False for the stream form, which
                   verifies itself as it is read, and whenever there was
                   nothing to check.
    headers:       The raw response headers, for anything not lifted above.
    request_id:    S3's request id, for support tickets.
    """

    body: BodyT | None
    outcome: GetOutcome
    etag: str | None
    version_id: str | None
    size: int | None
    content_type: str | None
    charset: str | None
    last_modified: datetime | None
    storage_class: str
    metadata: dict[str, str]
    checksum: Checksum | None
    verified: bool
    headers: dict[str, str] = field(repr=False)
    request_id: str | None

    @property
    def downloaded(self) -> bool:
        return self.outcome is GetOutcome.DOWNLOADED


class ConnectionLifecycleError(Exception):
    """Raised when attempting to reuse a connection with an unconsumed response."""


class TruncatedBody(ValueError):
    """The connection ended before Content-Length bytes of the body arrived.

    Raised from S3ByteStream.read() so a caller streaming to a file learns
    about the short download inside the ``with`` block, before any rename.
    """

    def __init__(self, received: int, expected: int):
        self.received = received
        self.expected = expected
        super().__init__(f"body truncated: received {received} of {expected} bytes")


class ChecksumMismatch(ValueError):
    """The bytes received for an object do not match the checksum S3 holds for it.

    Raised by get_object2 at the end of the body: before any value is returned
    for into=bytes/str/Path/writable, and from the final read() of a stream.
    """

    def __init__(self, algorithm: str, expected: str, actual: str):
        self.algorithm = algorithm
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"{algorithm} checksum mismatch: S3 holds {expected}, received {actual}"
        )


class S3ByteStream:
    """
    A streaming byte source wrapping an S3 HTTP response.

    Returned by get_object2() when data is available. Supports incremental
    reading via read() and MUST be used as a context manager to ensure the
    underlying connection is cleaned up correctly.

    Connection hygiene on __exit__:
      - If the stream was fully exhausted by read(), the HTTP connection is
        already clean and remains open for reuse (keep-alive).
      - If the stream was not fully consumed (early exit), the underlying
        response is closed without draining it, and the Connection drops its
        socket so the next request reconnects. This avoids draining
        potentially large amounts of unwanted data.

    An optional on_close callback fires in __exit__ after cleanup, allowing
    callers to track stream lifetime and enforce handle discipline.

    With a verifier, every chunk is hashed as it is read and the read() that
    completes the body raises ChecksumMismatch if the bytes do not match the
    checksum S3 sent. The body is complete when read() returns b"", or as soon
    as Content-Length bytes have been read, so a single read() with no size
    is verified too. Verification therefore always happens inside the ``with``
    block, before any code after it runs: write to a temp file inside the
    block and rename after it, and a corrupt download never gets renamed. A
    body cut short in transit raises TruncatedBody from read(), whether or not
    a checksum was available. A stream that is not read to the end is not
    verified.

    Usage:
        stream, headers = conn.get_object2(bucket, key)
        if stream is not None:
            with stream:
                while chunk := stream.read(65536):
                    process(chunk)
    """

    def __init__(
        self,
        response: HTTPResponse,
        on_close=None,
        verifier: "_Verifier | None" = None,
        length: int | None = None,
    ):
        self._response = response
        self._exhausted = False
        self._on_close = on_close
        self._verifier = verifier
        self._length = length  # Content-Length, when known
        self._bytes_read = 0

    @property
    def exhausted(self) -> bool:
        """True once the body is fully consumed: read() returned b"", or
        Content-Length bytes have been read."""
        return self._exhausted

    def read(self, size: int = -1) -> bytes:
        try:
            buf = self._response.read(size)
        except IncompleteRead as e:
            # http.client raises this for an unsized read of a short body, but
            # a sized read just returns b"" early; report both the same way.
            self._bytes_read += len(e.partial)
            raise TruncatedBody(self._bytes_read, self._length or self._bytes_read) from e
        if buf:
            self._bytes_read += len(buf)
            if self._verifier is not None:
                self._verifier.update(buf)
            if self._length is not None and self._bytes_read >= self._length:
                self._finish()
        elif not self._exhausted:
            if self._length is not None and self._bytes_read < self._length:
                raise TruncatedBody(self._bytes_read, self._length)
            self._finish()
        return buf

    def _finish(self) -> None:
        """The body is complete; verify it once."""
        self._exhausted = True
        if self._verifier is not None:
            self._verifier.check()  # raises ChecksumMismatch

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if not self._exhausted:
            # Not fully consumed — close to avoid draining a potentially large body.
            # Closing the response alone does not free the socket of the unread
            # bytes; the on_close hook is where the Connection drops the socket.
            self._response.close()
        if self._on_close:
            self._on_close()
        return False


class Connection:
    """
    An S3 connection for making requests against a single endpoint.

    Accepts connection configuration and exposes high-level Pythonic methods
    for S3 operations — no HTTP knowledge required.

    Connection is a context manager. On entry, the connection is prepared for
    use. On exit, the underlying socket is closed and all resources are
    released. Always use Connection as a context manager to ensure clean
    resource cleanup:

        with Connection(access_id, secret) as conn:
            result = conn.put_object2(bucket, key, data)
            stream, headers = conn.get_object2(bucket, key)
            with stream:
                data = stream.read()

    Connections can be reused across multiple requests. Once a request's
    response payload has been fully consumed, the connection is ready for
    the next request. Use is_ready() to check before reusing.
    """

    def __init__(
        self,
        access_id: str,
        secret: bytes,
        host: str | None = None,
        port: int | None = None,
        conn_timeout: float | None = None,
        region: str | None = None,
        use_ssl: bool = True,
    ):
        """
        Initialize a new S3 connection.

        Args:
            access_id: AWS access key ID
            secret: AWS secret access key
            host: S3 endpoint hostname (optional)
            port: Port number (optional)
            conn_timeout: Connection timeout in seconds (optional, default 10)
            region: AWS region (optional)
            use_ssl: Use HTTPS if True (default), HTTP if False
        """
        assert isinstance(secret, bytes)
        self.access_id = access_id
        self.secret = secret
        self.use_ssl = use_ssl
        self.port = port or (443 if use_ssl else 80)
        self.host = host or "s3.amazonaws.com"
        self.conn_timeout = conn_timeout if conn_timeout is not None else 4
        self.conn: HTTPConnection | HTTPSConnection | None = None
        self._entered = False
        self._outstanding_response: HTTPResponse | None = None
        self._server_requested_close = False
        # Default region: env var > us-east-1 (matches boto3 behavior)
        self.region = region or environ.get("AWS_DEFAULT_REGION") or "us-east-1"
        self._current_endpoint: str | None = None
        self._bucket_regions: dict[str, str] = {}
        # Track socket identity even after socket closes
        self._socket_identity: str | None = (
            None  # Will be set to "fd=X local_port=Y" when connected
        )
        # Statistics counters for monitoring performance
        self._connects = 0  # Number of TCP connections established
        self._requests = 0  # Number of HTTP requests made
        self._redirects = 0  # Number of S3 redirects (301/307) encountered

    def __enter__(self):
        """Activate the connection for use. Must be called before making requests."""
        self._entered = True
        return self

    def __exit__(self, type, value, traceback):
        """
        Close the connection and release all resources.

        Raises ConnectionLifecycleError if the connection exits with an
        unconsumed response and no exception is already in flight. This catches
        leaked handles — e.g. a get_object2 stream that was never closed.
        """
        self._entered = False
        if (
            value is None
            and self._outstanding_response is not None
            and not self._is_response_consumed(self._outstanding_response)
        ):
            self._disconnect()
            raise ConnectionLifecycleError(
                "Connection exited with unconsumed response. "
                "Close the stream with 'with stream:' before exiting the connection."
            )
        self._disconnect()

    def stats(self):
        """
        Get connection statistics.

        Useful for monitoring performance and detecting unexpected redirects.
        S3 uses redirects for region discovery; frequent redirects indicate
        suboptimal configuration that hurts performance.

        Returns:
            dict: Connection statistics with keys:
                - connects: Number of TCP connections established
                - requests: Number of HTTP requests made
                - redirects: Number of S3 redirects (301/307) encountered
        """
        return {
            "connects": self._connects,
            "requests": self._requests,
            "redirects": self._redirects,
        }

    def is_ready(self) -> bool:
        """
        Returns True if this connection is ready to accept a new request.

        A connection is ready when it has no outstanding response payload
        waiting to be consumed. It does not need an open socket — the
        connection will be established automatically on the next request.

        Use this to check whether a connection can be reused:

            if conn.is_ready():
                stream, headers = conn.get_object2(bucket, key)
        """
        if self._outstanding_response is None:
            return True
        return self._is_response_consumed(self._outstanding_response)

    #######################
    # Interface Functions #
    #######################
    def list_buckets(self) -> Generator[str, None, None]:
        """list all buckets in account"""
        xml = self._s3_get_service_request()
        buckets = _parse_get_service_response(xml)
        yield from buckets

    @overload
    def list_bucket2(
        self,
        bucket: str,
        start: str | None = None,
        prefix: str | None = None,
        batch_size: int | None = None,
        *,
        delimiter: None = None,
    ) -> Generator[dict[str, str | None], None, None]: ...

    @overload
    def list_bucket2(
        self,
        bucket: str,
        start: str | None = None,
        prefix: str | None = None,
        batch_size: int | None = None,
        *,
        delimiter: str | None,
    ) -> Generator[dict[str, str | None] | CommonPrefix, None, None]: ...

    def list_bucket2(
        self,
        bucket: str,
        start: str | None = None,
        prefix: str | None = None,
        batch_size: int | None = None,
        *,
        delimiter: str | None = None,
    ) -> Generator[dict[str, str | None] | CommonPrefix, None, None]:
        """Yield object metadata; with a delimiter, also yield CommonPrefix values."""
        continuation_token = None
        more = True
        while more:
            xml = self._s3_list_request(
                bucket, continuation_token, start, prefix, batch_size, delimiter=delimiter
            )
            objects, next_token = _parse_list_response(xml, include_common_prefixes=delimiter is not None)
            yield from objects
            # For v2 API, use continuation token from response (not last key)
            continuation_token = next_token
            more = next_token is not None
            # After first request, start parameter is no longer used (v2 uses continuation token)
            start = None

    @overload
    def list_bucket(
        self,
        bucket: str,
        start: str | None = None,
        prefix: str | None = None,
        batch_size: int | None = None,
        *,
        delimiter: None = None,
    ) -> Generator[str, None, None]: ...

    @overload
    def list_bucket(
        self,
        bucket: str,
        start: str | None = None,
        prefix: str | None = None,
        batch_size: int | None = None,
        *,
        delimiter: str | None,
    ) -> Generator[str | CommonPrefix, None, None]: ...

    def list_bucket(
        self,
        bucket: str,
        start: str | None = None,
        prefix: str | None = None,
        batch_size: int | None = None,
        *,
        delimiter: str | None = None,
    ) -> Generator[str | CommonPrefix, None, None]:
        """Yield object keys; with a delimiter, also yield CommonPrefix values."""
        for obj in self.list_bucket2(bucket, start, prefix, batch_size, delimiter=delimiter):
            if isinstance(obj, CommonPrefix):
                yield obj
                continue
            key = obj[LIST_BUCKET_KEY]
            assert key is not None  # S3 always sends <Key> for every <Contents>
            yield key

    def get_object(
        self,
        bucket: str,
        key: str,
        headers: dict[str, str] | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
    ):
        """
        Pull down bucket object by key with optional conditional checks.

        Args:
            bucket: S3 bucket name
            key: Object key
            headers: Optional dict of additional request headers
            if_match: ETag string (without quotes) - only download if current ETag matches
                      Example: 'abc123def456'
            if_none_match: ETag string (without quotes) - skip download if current ETag matches
                           Example: 'abc123def456'
            byte_range: (start, end), mapped directly onto the HTTP Range header
                        with HTTP's own rules (RFC 9110 s14.1.2): positions are
                        inclusive and 0-based, None at the end means "to the end
                        of the object", and None at the START turns the tuple
                        into a suffix range, where end is a LENGTH counted from
                        the end. Do not pass (None, None); omit byte_range.
                        Examples:
                          (0, 499)     - bytes=0-499:   first 500 bytes
                          (500, 999)   - bytes=500-999: bytes 500 through 999
                          (500, None)  - bytes=500-:    byte 500 to the end
                          (None, 500)  - bytes=-500:    the LAST 500 bytes
                          (0, None)    - bytes=0-:      entire object, as a 206

        Returns:
            HTTPResponse object with status:
            - 200: Success, full object downloaded
            - 206: Partial Content, byte range returned
            - 304: Not Modified (if_none_match matched, object unchanged)
            - 412: Precondition Failed (if_match didn't match, object changed)

        Examples:
            # Basic download
            response = conn.get_object(bucket, key)
            data = response.read()

            # First 1024 bytes
            response = conn.get_object(bucket, key, byte_range=(0, 1023))
            data = response.read()

            # From byte 4096 to end
            response = conn.get_object(bucket, key, byte_range=(4096, None))
            data = response.read()

            # The last 1024 bytes (HTTP suffix range)
            response = conn.get_object(bucket, key, byte_range=(None, 1024))
            data = response.read()

            # Only download if changed (caching)
            headers = conn.head_object(bucket, key)
            cached_etag = dict(headers)['ETag'].strip('"')  # Remove quotes
            response = conn.get_object(bucket, key, if_none_match=cached_etag)
            if response.status == 304:
                # Use cached version
            else:
                # Download new version
                data = response.read()

            # Ensure object hasn't changed
            response = conn.get_object(bucket, key, if_match=expected_etag)
            if response.status == 412:
                # Object was modified
            else:
                data = response.read()
        """
        # TODO Want to replace with some enter, exit struct.
        response, _ = self._s3_get_request(
            bucket,
            key,
            if_match=if_match,
            if_none_match=if_none_match,
            byte_range=byte_range,
            extra_headers=headers,
        )
        return response

    @overload
    def get_object2(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        *,
        into: None = None,
        charset: str | None = None,
        verify: bool = True,
    ) -> tuple["S3ByteStream", dict[str, str]] | tuple[None, dict[str, str]]: ...

    @overload
    def get_object2(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        *,
        into: type[bytes],
        charset: str | None = None,
        verify: bool = True,
    ) -> tuple[bytes | None, dict[str, str]]: ...

    @overload
    def get_object2(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        *,
        into: type[str],
        charset: str | None = None,
        verify: bool = True,
    ) -> tuple[str | None, dict[str, str]]: ...

    @overload
    def get_object2(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        *,
        into: "PathLike[str] | IO[bytes] | IO[str]",
        charset: str | None = None,
        verify: bool = True,
    ) -> tuple[int | None, dict[str, str]]: ...

    def get_object2(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        *,
        into: "type[bytes] | type[str] | PathLike[str] | IO[bytes] | IO[str] | None" = None,
        charset: str | None = None,
        verify: bool = True,
    ) -> tuple["S3ByteStream | bytes | str | int | None", dict[str, str]]:
        """
        Fetch an S3 object, returning its body and headers.

        Unlike get_object(), this method hides all HTTP complexity. The caller
        receives either the body in the form they asked for, or None if the
        server returned no body.

        Args:
            bucket: S3 bucket name
            key: Object key
            if_match: ETag (without quotes) — if the object's ETag no longer
                      matches, returns (None, headers) with the server's 412 response
            if_none_match: ETag (without quotes) — if the object is unchanged,
                           returns (None, headers) with the server's 304 response
            byte_range: (start, end), mapped directly onto the HTTP Range header
                        with HTTP's own rules: positions are inclusive and
                        0-based, (500, None) is byte 500 to the end, and
                        (None, 500) is a suffix range, the LAST 500 bytes.
                        Do not pass (None, None); omit byte_range instead.
            into: What to turn the body into. The default, None, returns an
                  S3ByteStream and never holds the object in memory. ``bytes``
                  reads the whole body and returns it. ``str`` reads the whole
                  body and decodes it; the charset comes from the object's
                  stored Content-Type or from ``charset``. Never guessed.
                  A ``pathlib.Path`` is opened "wb", written to in chunks and
                  closed; an existing file is overwritten. A binary writable
                  (``open(p, "wb")``, ``sys.stdout.buffer``) receives the bytes
                  in chunks and is left open. A text-mode writable receives the
                  stored bytes through its ``.buffer``, so its ``encoding`` must
                  agree with the object's charset if both are known; the object
                  is never transcoded. A ``StringIO`` is treated like ``str``.
            charset: The encoding of the text, when ``into`` is ``str`` or a text
                     writable. Required if the stored Content-Type carries no
                     charset and the destination declares none; all sources that
                     are present must agree. Not allowed with the other forms.
            verify: Check the body against the checksum S3 returns for the
                    object (SHA256, SHA1 or CRC32; others are skipped, as are
                    byte-range fetches, which carry no checksum). Costs no
                    memory. A mismatch raises ChecksumMismatch before any value
                    is returned, or from the final read() of a stream.

        Returns:
            (S3ByteStream, headers) — into=None. Caller MUST always use
                the stream as a context manager. If the stream is fully consumed,
                the underlying connection may be reused. If the stream is not fully
                consumed, the connection will be force-closed on exit, preventing reuse.
            (bytes, headers) — into=bytes. The body has been read in full.
            (str, headers) — into=str. The body has been read and decoded.
            (int, headers) — into=Path or a writable. The number of bytes written.
            (None, headers) — no body, whatever ``into`` was. Either:
                - 304: if_none_match matched, object unchanged
                - 412: if_match failed, object has changed

        Raises:
            S3Error: On any unexpected HTTP response status (NoSuchKey for a
                     missing object). A ValueError, as are the following.
            ValueError: With into=str, when no charset is known or two
                        sources disagree.
            ChecksumMismatch: The body does not match S3's checksum (a ValueError).

        Examples:
            # Basic streaming download — always use as context manager
            stream, headers = conn.get_object2(bucket, key)
            with stream:
                while chunk := stream.read(65536):
                    process(chunk)

            # Small objects: ask for the body as bytes or text
            data, headers = conn.get_object2(bucket, key, into=bytes)
            text, headers = conn.get_object2(bucket, key, into=str)  # charset from Content-Type
            text, headers = conn.get_object2(bucket, key, into=str, charset="utf-8")

            # Large objects: stream to a file or a writable, O(1) memory
            n, headers = conn.get_object2(bucket, key, into=Path("download.bin"))
            n, headers = conn.get_object2(bucket, key, into=sys.stdout.buffer)

            # Caching — skip download if unchanged
            stream, headers = conn.get_object2(bucket, key, if_none_match=cached_etag)
            if stream is None:
                use_cache()  # 304 — object unchanged
            else:
                with stream:
                    data = stream.read()

            # Optimistic read — caller decides if 412 is an error
            stream, headers = conn.get_object2(bucket, key, if_match=expected_etag)
            if stream is None:
                handle_changed()  # 412 — object has changed, no data returned
            else:
                with stream:
                    data = stream.read()

            # Byte range fetch: first 1024 bytes, then the last 1024
            stream, headers = conn.get_object2(bucket, key, byte_range=(0, 1023))
            with stream:
                header_bytes = stream.read()
            stream, headers = conn.get_object2(bucket, key, byte_range=(None, 1024))
            with stream:
                trailer_bytes = stream.read()
        """
        _check_into(into, charset)
        response, resp_headers = self._s3_get_request(
            bucket,
            key,
            if_match=if_match,
            if_none_match=if_none_match,
            byte_range=byte_range,
        )
        if response is None:
            return (None, resp_headers)
        return (self._deliver_body(response, resp_headers, into, charset, verify), resp_headers)

    def _deliver_body(self, response: HTTPResponse, resp_headers: dict[str, str], into, charset, verify):
        """Hand a GET's body over in the form ``into`` asks for (see get_object2)."""

        def _on_close():
            self._outstanding_response = None
            if not stream.exhausted:
                # The body was abandoned and the socket still holds the rest of
                # it. Drop the socket so the next request reconnects instead of
                # reading stale body bytes as its status line.
                self._disconnect()

        verifier = _verifier_for(resp_headers) if verify else None
        length_header = _header(resp_headers, "content-length")
        length = int(length_header) if length_header and length_header.isdigit() else None
        stream = S3ByteStream(response, on_close=_on_close, verifier=verifier, length=length)
        if into is None:
            return stream

        # Everything below runs inside the stream's context: an error raised
        # before the body is read then closes the response without draining it.
        with stream:
            if into is bytes:
                return _read_all(stream)
            if into is str:
                decode_with = _resolve_get_charset(resp_headers, charset)
                return _read_all(stream).decode(decode_with)
            if isinstance(into, PathLike):
                return _copy_to_path(stream, into)
            if isinstance(into, io.TextIOBase):
                return _copy_to_text(stream, into, resp_headers, charset)
            return _copy_to(stream, cast("IO[bytes]", into))

    @overload
    def get_object3(
        self, bucket: str, key: str, *,
        if_match: str | None = None, if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        into: None = None, charset: str | None = None, verify: bool = True,
    ) -> "GetResult[S3ByteStream]": ...

    @overload
    def get_object3(
        self, bucket: str, key: str, *,
        if_match: str | None = None, if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        into: type[bytes], charset: str | None = None, verify: bool = True,
    ) -> "GetResult[bytes]": ...

    @overload
    def get_object3(
        self, bucket: str, key: str, *,
        if_match: str | None = None, if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        into: type[str], charset: str | None = None, verify: bool = True,
    ) -> "GetResult[str]": ...

    @overload
    def get_object3(
        self, bucket: str, key: str, *,
        if_match: str | None = None, if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        into: "PathLike[str] | IO[bytes] | IO[str]", charset: str | None = None, verify: bool = True,
    ) -> "GetResult[int]": ...

    def get_object3(
        self,
        bucket: str,
        key: str,
        *,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        into=None,
        charset: str | None = None,
        verify: bool = True,
    ) -> "GetResult":
        """
        Download an object and describe it: a GetResult instead of (body, headers).

        The body forms, conditions, byte ranges, charset rules and verification
        are exactly those of get_object2(); see it for the details. What
        changes is the answer: one object whose fields are the object's
        metadata in the caller's terms (etag, size, content_type, charset,
        last_modified, metadata, checksum, ...) rather than HTTP headers, and
        whose ``outcome`` says which condition stopped a download instead of
        a None that could mean either.

        Examples:
            r = conn.get_object3(bucket, key, into=str)
            r.body, r.etag, r.content_type, r.charset, r.metadata

            r = conn.get_object3(bucket, key, into=Path("local.bin"), if_none_match=etag)
            if r.outcome is GetOutcome.UNCHANGED:
                ...  # the file was not touched

            r = conn.get_object3(bucket, key)        # stream; verifies itself on completion
            with r.body:
                for chunk in iter(lambda: r.body.read(1 << 20), b""):
                    ...
        """
        _check_into(into, charset)
        response, resp_headers, status = self._s3_get_response(
            bucket, key, if_match, if_none_match, byte_range
        )
        if response is None:
            outcome = GetOutcome.UNCHANGED if status == 304 else GetOutcome.CHANGED
            body = None
            verified = False
        else:
            outcome = GetOutcome.DOWNLOADED
            body = self._deliver_body(response, resp_headers, into, charset, verify)
            # A stream verifies itself as it is read; every other form was read
            # in full above, so a verifier that existed has run.
            verified = verify and into is not None and _verifier_for(resp_headers) is not None
        return _get_result(body, outcome, resp_headers, verified)

    def get_object_url(self, bucket: str, key: str, proto="https") -> str:
        """get a public url for the object in the bucket."""
        return proto + "://" + self.host + "/" + bucket + "/" + key

    def head_object(self, bucket: str, key: str) -> list[tuple[str, str]]:
        # TODO head is not returning status.
        """Get object metadata for key in bucket.

        Returns the response headers as a list of (name, value) pairs.
        """
        _status, headers = self._s3_head_request(bucket, key)
        return headers

    def delete_object(
        self, bucket: str, key: str, if_match: str | None = None
    ) -> tuple[int, list[tuple[str, str]]]:
        """Delete key from bucket.

        Without ``if_match``, S3 deletes are idempotent: a key that does not
        exist is reported exactly like one that did, so this cannot tell you
        whether anything was there. The status is 204 whenever the call
        returns; any other response raises S3Error.

        With ``if_match`` (an ETag without quotes), the delete only happens if
        the object's current ETag matches, and the answer changes: you asked
        "is it still what I saw?", so a mismatch raises PreconditionFailed
        with the object kept, and a key that is no longer there raises
        NoSuchKey instead of succeeding silently.

        Returns (status, headers) where headers is a list of (name, value) pairs.
        """
        status, headers = self._s3_delete_request(bucket, key, if_match)
        return (status, headers)

    def delete_objects(
        self, bucket: str, keys: Iterable[str], batch_size: int = 1000, quiet: bool = False
    ) -> Generator[tuple[str, str], None, None]:
        """Delete keys from bucket in batches, yielding (key, result) per key.

        This is a generator: nothing is sent until it is iterated, and keys are
        consumed lazily, one batch at a time, so ``keys`` may be unbounded.

        ``result`` is the string "Deleted" or "Error". A key that did not
        exist is "Deleted" like any other (S3 deletes are idempotent). An
        "Error" is a per-key failure such as AccessDenied inside an otherwise
        successful batch; the reason is not available here, see
        delete_objects2(). With ``quiet=True`` S3 omits the "Deleted" entries
        and only errors are yielded.

        A batch that fails as a whole raises S3Error from the iteration;
        batches already yielded were deleted. ``batch_size`` may not exceed
        1000, the S3 limit per request.
        """
        for outcome in self.delete_objects2(bucket, keys, batch_size=batch_size, quiet=quiet):
            yield (outcome.key, "Deleted" if outcome.deleted else "Error")

    def delete_objects2(
        self,
        bucket: str,
        keys: Iterable[str | tuple[str, str]],
        *,
        batch_size: int = 1000,
        quiet: bool = False,
    ) -> Generator[DeleteOutcome, None, None]:
        """Delete keys from bucket in batches, yielding a DeleteOutcome per key.

        Like delete_objects() this is a lazy generator: nothing is sent until
        it is iterated, keys are consumed one batch at a time, and ``keys`` may
        be unbounded. Unlike delete_objects() a per-key failure carries S3's
        error code and message.

        An item is a key, or a ``(key, etag)`` pair (ETag without quotes) to
        delete that key only if its ETag still matches. A mismatch is yielded
        as ``deleted=False`` with code "PreconditionFailed" and the object is
        kept. Items may be mixed. An empty etag raises ValueError before
        anything is sent.

        A key that did not exist is ``deleted`` like any other (S3 deletes are
        idempotent, with or without an etag). With ``quiet=True`` S3 omits the
        deleted entries and only failures are yielded. A batch that fails as a
        whole raises S3Error from the iteration; batches already yielded
        were deleted. ``batch_size`` may not exceed 1000, the S3 limit per
        request.

        Example:
            for o in conn.delete_objects2(bucket, [("a.txt", etag_a), "b.txt"]):
                if not o.deleted:
                    log.error("%s: %s %s", o.key, o.code, o.message)
        """
        for batch in batchify(batch_size, keys):
            xml = self._s3_delete_bulk_request(bucket, batch, quiet)
            yield from _parse_delete_bulk_outcomes(xml)

    def copy_object(
        self,
        src_bucket: str,
        src_key: str,
        dst_bucket: str,
        dst_key: str,
        headers: dict[str, str] | None = None,
        *,
        src_if_match: str | None = None,
        src_if_none_match: str | None = None,
        if_none_match: bool = False,
        if_match: str | None = None,
    ) -> tuple[int, list[tuple[str, str]]]:
        """Copy key from one bucket to another.

        ``headers`` decides what metadata the copy gets (S3's
        x-amz-metadata-directive):

          None  - COPY: the destination keeps the source's Content-Type,
                  charset and user metadata. The default.
          {}    - REPLACE with nothing: the destination has no metadata
                  (S3 records binary/octet-stream).
          {...} - REPLACE: the given headers become the destination's whole
                  metadata; nothing is carried over from the source.

        Conditions (ETags without quotes). Any that fails raises
        PreconditionFailed and nothing is written; its ``condition`` names the
        HTTP header S3 says did not hold, e.g. ``x-amz-copy-source-If-Match``.

          src_if_match:      copy only if the source's ETag still matches,
                             i.e. copy exactly the version you looked at.
          src_if_none_match: copy only if the source has changed since this
                             ETag (refresh-if-changed).
          if_none_match:     True: create the destination only if it does not
                             exist yet.
          if_match:          replace the destination only if its ETag still
                             matches. A destination that is no longer there
                             raises NoSuchKey, the same rule as
                             delete_object(if_match=).

        Returns (status, headers) where headers is a list of (name, value) pairs.
        """
        directive = "COPY" if headers is None else "REPLACE"
        headers, conditions = _copy_condition_headers(
            dict(headers or {}), src_if_match, src_if_none_match, if_none_match, if_match
        )
        (status, resp_headers, _body) = self._s3_copy_request(
            src_bucket, src_key, dst_bucket, dst_key, headers, directive, conditions
        )
        return (status, resp_headers)

    def copy_object2(
        self,
        src_bucket: str,
        src_key: str,
        dst_bucket: str,
        dst_key: str,
        *,
        content_type: str | None = None,
        charset: str | None = None,
        metadata: dict[str, str] | None = None,
        src_if_match: str | None = None,
        src_if_none_match: str | None = None,
        if_none_match: bool = False,
        if_match: str | None = None,
    ) -> "PutResult | None":
        """
        Copy an object, returning a PutResult for the destination like put_object2.

        The copy keeps the source's metadata (Content-Type, charset and user
        metadata) unless ``content_type``, ``charset`` or ``metadata`` is
        given, in which case the destination's metadata is replaced by exactly
        what was given and nothing else is carried over: S3's directive is
        all-or-nothing. So ``metadata=`` alone leaves the copy with no
        Content-Type; pass ``content_type=`` with it to keep one. ``charset``
        alone gives ``text/plain; charset=X``; with ``content_type`` it is
        appended, and must agree with any charset already in it. ``metadata``
        follows put_object2's rules: plain names, ASCII, sent lowercase.

        The conditions are those of copy_object(). When one does not hold,
        None is returned and nothing is written, as put_object2 does; the
        destination no longer existing under ``if_match`` raises NoSuchKey.

        Returns:
            PutResult with the destination's etag, version_id and the
            checksum S3 recorded for it, or None if a condition stopped the copy.
        """
        headers: dict[str, str] = {}
        if content_type is not None or charset is not None or metadata is not None:
            directive = "REPLACE"
            if content_type is not None or charset is not None:
                headers["Content-Type"] = _content_type_with_charset(content_type, charset)
            if metadata:
                headers.update(_metadata_headers(metadata))
        else:
            directive = "COPY"
        headers, conditions = _copy_condition_headers(
            headers, src_if_match, src_if_none_match, if_none_match, if_match
        )
        try:
            (_status, resp_headers, body) = self._s3_copy_request(
                src_bucket, src_key, dst_bucket, dst_key, headers, directive, conditions
            )
        except PreconditionFailed:
            return None
        etag, checksum = _parse_copy_result(body)
        return PutResult(
            etag=etag,
            version_id=_header(dict(resp_headers), "x-amz-version-id"),
            checksum=checksum,
        )

    def put_object(
        self,
        bucket: str,
        key: str,
        data: CONTENT,
        headers: dict[str, str] | None = None,
        sha256_hint: bytes | None = None,
        checksum_algorithm: str | None = None,
        if_none_match: bool = False,
        if_match: str | None = None,
        charset: str | None = None,
        md5_hint: bytes | None = None,
    ) -> tuple[int, list[tuple[str, str]]]:
        """
        Push object from local to bucket with optional integrity and conditional checks.

        Args:
            bucket: S3 bucket name
            key: Object key
            data: Data to upload: bytes, a binary stream (sent from its current
                position), a pathlib.Path, text (str or text-mode file; see
                charset), or an unmeasurable stream, which is spooled to disk
            headers: Optional dict of additional headers
            sha256_hint: Pre-calculated SHA256 digest as bytes (32 bytes) to skip recalculation.
                         Used for signature authentication and reused for integrity if
                         checksum_algorithm='SHA256'.
            md5_hint: The body's MD5 digest as 16 bytes, sent as Content-MD5 so S3
                      checks the body it received and rejects a mismatch with
                      BadDigest instead of storing it. The one way to get an
                      end-to-end integrity check on a stream, whose bytes the
                      library cannot hash without reading them twice; content-
                      addressed stores already hold this digest. Computed for
                      bytes when not given.
            checksum_algorithm: Algorithm for integrity check: 'SHA256', 'SHA1', 'MD5', or None.
                               Default is 'SHA256' for str/bytes data. Set to None to disable.
            if_none_match: If True, upload only succeeds if object doesn't exist (create-only).
            if_match: ETag string (without quotes) for optimistic concurrency control.
            charset: Encoding of the payload. Required for str data, which is
                encoded with it before sending. Recorded as the Content-Type
                charset when no Content-Type header is supplied.
                      Example: 'abc123def456'

        Returns:
            (status, headers) tuple
            Response headers include x-amz-checksum-{algorithm} if used

        Raises:
            ValueError: If checksum auto-calculation requested but not possible (streaming data)
            PreconditionFailed: If if_none_match=True and object already exists
            PreconditionFailed: If if_match provided and ETag doesn't match
            ValueError: If checksum value doesn't match uploaded data (HTTP 400)

        Examples:
            # Basic upload with default SHA256 integrity (str/bytes only)
            conn.put_object(bucket, key, b"data")

            # Disable checksum
            conn.put_object(bucket, key, data, checksum_algorithm=None)

            # Create-only (prevent overwrites)
            conn.put_object(bucket, key, data, if_none_match=True)

            # User-provided checksum hint (farmfs: pre-computed SHA256)
            digest = sha256(blob_data).digest()
            conn.put_object(bucket, key, blob_data, sha256_hint=digest)

            # Safe overwrite with optimistic locking
            headers_resp = conn.head_object(bucket, key)
            etag = dict(headers_resp)['ETag'].strip('"')  # Remove quotes
            conn.put_object(bucket, key, new_data, if_match=etag)
        """
        return self._s3_put_request(
            bucket,
            key,
            data,
            sha256_hint=sha256_hint,
            checksum_algorithm=checksum_algorithm,
            if_none_match=if_none_match,
            if_match=if_match,
            extra_headers=headers,
            md5_hint=md5_hint,
            charset=charset,
        )

    def put_object2(
        self,
        bucket: str,
        key: str,
        data: CONTENT,
        sha256_hint: bytes | None = None,
        checksum_algorithm: str | None = None,
        if_none_match: bool = False,
        if_match: str | None = None,
        charset: str | None = None,
        *,
        content_type: str | ContentTyper | None = None,
        metadata: dict[str, str] | None = None,
        md5_hint: bytes | None = None,
        size: int | None = None,
        retries: int | None = None,
    ) -> "PutResult | None":
        """
        Upload an object, returning a PutResult with fields useful for consistency checks.

        Unlike put_object(), this method extracts the meaningful fields from the
        HTTP response so the caller never has to parse headers. Conditional failures
        (412) are returned as None rather than raised as exceptions.

        Args:
            bucket: S3 bucket name
            key: Object key
            data: Data to upload: bytes, a binary stream, a pathlib.Path (opened
                and closed for you), or text (str or text-mode file; see charset)
            sha256_hint: The body's SHA-256 digest as 32 bytes. Used to sign the
                request and, unless checksum_algorithm says otherwise, sent as
                the object's checksum too, so S3 verifies the body it received
                (raising Sha256Mismatch and storing nothing on a difference),
                records the digest, and get_object2/3 verify downloads against
                it. The way to get a confirmed checksum on a stream.
            md5_hint: The body's MD5 digest as 16 bytes, sent as Content-MD5 so
                S3 verifies the body it received and raises BadDigest on a
                mismatch instead of storing it. This is the only end-to-end
                integrity check available for a stream, since the library
                does not read a stream twice to hash it. For a single-part
                upload the stored ETag equals this digest in hex.
            checksum_algorithm: 'SHA256', 'SHA1', 'MD5', or None. Defaults to 'SHA256'
                                for str/bytes data.
            if_none_match: If True, only upload if object does not already exist
            if_match: ETag (without quotes) — only upload if current ETag matches
            charset: Encoding of the payload. Required for str data, which is
                encoded with it before sending. Recorded as the Content-Type
                charset when no Content-Type header is supplied.
            content_type: The object's Content-Type. A str is sent verbatim. A
                callable (key, data) -> str | None decides it; pass
                s3lib.guess_content_type to infer from the key's extension. If
                it returns text/* without a charset and one is known, the charset
                is appended. None (default) sends none and S3 records
                binary/octet-stream, unless a charset is known, in which case
                text/plain; charset=X is sent.
            metadata: User metadata to store with the object, as plain names
                without the x-amz-meta- prefix: {"owner": "andrew"}. Names and
                values must be ASCII; S3 treats names case-insensitively and
                hands them back lowercase, so they are sent lowercase. Read it
                back with get_object3().metadata.
            size: Byte length of a stream that cannot be measured (pipe, socket).
                Without it such a stream is spooled to a temp file, hashed and
                sent with retries. With it the stream is sent directly, once,
                with no checksum unless sha256_hint is given; requires retries=0.
            retries: Attempts after the first on connection errors. Default 2.
                0 sends the body exactly once and does not follow redirects.

        Returns:
            PutResult with:
                etag:       ETag of the stored object — use with if_match on future
                            get_object2/put_object2 calls for consistency checks
                version_id: Version ID if bucket versioning is enabled, otherwise None
                checksum:   Server-confirmed checksum if one was sent, otherwise None
            None if the conditional check failed (object exists when if_none_match=True,
                or ETag mismatch when if_match was provided)

        Raises:
            ValueError: If checksum calculation was requested but not possible

        Examples:
            # Basic upload
            result = conn.put_object2(bucket, key, b"data")
            print(result['etag'])

            # Write then read with consistency check
            result = conn.put_object2(bucket, key, b"data")
            stream, headers = conn.get_object2(bucket, key, if_match=result['etag'])
            if stream is None:
                raise RuntimeError("object was modified between write and read")

            # Create-only (prevent overwrites) — None means object already existed
            result = conn.put_object2(bucket, key, data, if_none_match=True)
            if result is None:
                pass  # object already exists, upload skipped

            # Optimistic locking — None means ETag changed (concurrent write)
            result = conn.put_object2(bucket, key, new_data, if_match=old_etag)
            if result is None:
                pass  # conflict, retry with fresh ETag
        """
        try:
            _, resp_headers = self._s3_put_request(
                bucket,
                key,
                data,
                sha256_hint=sha256_hint,
                checksum_algorithm=checksum_algorithm,
                if_none_match=if_none_match,
                if_match=if_match,
                charset=charset,
                content_type=content_type,
                extra_headers=_metadata_headers(metadata) if metadata else None,
                md5_hint=md5_hint,
                size=size,
                retries=retries,
            )
        except PreconditionFailed:
            return None
        # Header names are matched case-insensitively: S3 sends "ETag".
        h = dict(resp_headers)

        # Strip surrounding quotes S3 wraps ETags in
        etag = (_header(h, "etag") or "").strip('"')

        # checksum confirmation — S3 echoes back whichever algorithm was used
        checksum = (
            _header(h, "x-amz-checksum-sha256")
            or _header(h, "x-amz-checksum-sha1")
            or _header(h, "x-amz-checksum-md5")
        )

        return PutResult(
            etag=etag,
            version_id=_header(h, "x-amz-version-id"),
            checksum=checksum,
        )

    ##########################
    # Http request Functions #
    ##########################

    def _s3_get_service_request(self) -> bytes:
        resp = self._s3_request("GET", None, None, {}, {}, b"")
        if resp.status != OK:
            raise_http_resp_error(resp)
        data = resp.read()  # TODO HAS A PAYLOAD, MAYBE NOT BEST READ CANDIDATE.
        self._outstanding_response = None  # Response consumed
        return data

    def _s3_list_request(
        self,
        bucket: str,
        continuation_token: str | None = None,
        start_after: str | None = None,
        prefix: str | None = None,
        max_keys: int | None = None,
        *,
        delimiter: str | None = None,
    ) -> bytes:
        """List bucket using ListObjectsV2 API."""
        args: dict[str, str | None] = {}
        # v2 API requires list-type=2
        args["list-type"] = "2"

        if continuation_token:
            # Subsequent requests use continuation token
            args["continuation-token"] = continuation_token
        elif start_after:
            # First request can use start-after to begin listing after a specific key
            args["start-after"] = start_after

        if delimiter is not None:
            args["delimiter"] = delimiter
        if prefix:
            args["prefix"] = prefix
        if max_keys:
            args["max-keys"] = str(max_keys)

        for _read_attempt in range(3):
            resp = self._s3_request("GET", bucket, None, args, {}, b"")
            if resp.status != OK:
                raise_http_resp_error(resp)
            try:
                data = resp.read()
            except (
                ssl.SSLError,
                RemoteDisconnected,
                EOFError,
                ConnectionResetError,
                TimeoutError,
            ):
                self._disconnect()
                continue
            self._outstanding_response = None  # Response consumed
            return data
        raise ConnectionError("Failed to read list response after retries")

    def _s3_get_request(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[HTTPResponse | None, dict[str, str]]:
        """
        Execute a GET request against S3, handling all header construction and
        status validation.

        Returns:
            (HTTPResponse, headers) on success (200 or 206)
            (None, headers) for conditional responses (304 or 412) — body consumed internally

        Raises:
            S3Error: On unexpected HTTP status
        """
        response, resp_headers, _status = self._s3_get_response(
            bucket, key, if_match, if_none_match, byte_range, extra_headers
        )
        return (response, resp_headers)

    def _s3_get_response(
        self,
        bucket: str,
        key: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
        byte_range: tuple[int | None, int | None] | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[HTTPResponse | None, dict[str, str], int]:
        """_s3_get_request with the status as well, so 304 and 412 can be told apart."""
        headers: dict[str, str] = dict(extra_headers) if extra_headers else {}

        # Request checksums in response headers
        headers["x-amz-checksum-mode"] = "ENABLED"

        # Conditional request headers — quotes required by HTTP protocol
        if if_match:
            headers["If-Match"] = f'"{if_match}"'
        if if_none_match:
            headers["If-None-Match"] = f'"{if_none_match}"'

        # Byte range header, with HTTP's omission rules: an empty end means
        # "to the end", an empty start makes it a suffix range (last N bytes).
        if byte_range is not None:
            start, end = byte_range
            start_str = "" if start is None else str(start)
            end_str = "" if end is None else str(end)
            headers["Range"] = f"bytes={start_str}-{end_str}"

        # 206 when a range was requested, 200 for a full object fetch.
        expected_success = 206 if byte_range is not None else 200

        resp = self._s3_request("GET", bucket, key, {}, headers, b"")
        resp_headers = dict(resp.getheaders())

        if resp.status in (304, 412):
            # 304 Not Modified: if_none_match matched, object unchanged.
            # 412 Precondition Failed: if_match failed, object has changed.
            # Both have no body — consume to keep the connection clean.
            resp.read()
            self._outstanding_response = None
            return (None, resp_headers, resp.status)

        if resp.status != expected_success:
            raise_http_resp_error(resp)

        return (resp, resp_headers, resp.status)

    def _s3_head_request(self, bucket: str, key: str) -> tuple[int, list[tuple[str, str]]]:
        # Request checksums in response headers
        headers = {"x-amz-checksum-mode": "ENABLED"}
        resp = self._s3_request("HEAD", bucket, key, {}, headers, b"")
        if resp.status != OK:
            raise_http_resp_error(resp)
        resp.read()  # NOTE: Should be zero size response. Required to reset the connection.
        self._outstanding_response = None  # Response consumed
        return (resp.status, resp.getheaders())

    def _s3_delete_request(
        self, bucket: str, key: str, if_match: str | None = None
    ) -> tuple[int, list[tuple[str, str]]]:
        headers: dict[str, str] = {}
        if if_match:
            headers["If-Match"] = f'"{if_match}"'  # quotes required by HTTP
        resp = self._s3_request("DELETE", bucket, key, {}, headers, b"")
        if resp.status == 412:
            body = resp.read()
            self._outstanding_response = None
            raise precondition_failed_from_response(
                resp, body, f"Precondition failed: ETag of {key!r} no longer matches {if_match!r}"
            )
        if resp.status != NO_CONTENT:
            raise_http_resp_error(resp)
        resp.read()  # NOTE: Should be zero size response. Required to reset the connection
        self._outstanding_response = None  # Response consumed
        return (resp.status, resp.getheaders())

    def _s3_delete_bulk_request(self, bucket, keys, quiet):
        content = _render_delete_bulk_content(keys, quiet)
        resp = self._s3_request("POST", bucket, None, {"delete": None}, {}, content)
        if resp.status != OK:
            raise_http_resp_error(resp)
        results = resp.read()  # TODO HAS A PAYLOAD, MAYBE NOT BEST READ CANDIDATE.
        self._outstanding_response = None  # Response consumed
        return results

    def _s3_copy_request(
        self,
        src_bucket: str,
        src_key: str,
        dst_bucket: str,
        dst_key: str,
        headers: dict[str, str],
        directive: str,
        conditions: list[str] | None = None,
    ) -> tuple[int, list[tuple[str, str]], bytes]:
        headers["x-amz-copy-source"] = f"/{src_bucket}/{src_key}"
        headers["x-amz-metadata-directive"] = directive
        resp = self._s3_request("PUT", dst_bucket, dst_key, {}, headers, b"")
        if resp.status == 412:
            body = resp.read()
            self._outstanding_response = None
            raise precondition_failed_from_response(
                resp,
                body,
                "Precondition failed copying "
                f"/{src_bucket}/{src_key} to /{dst_bucket}/{dst_key}: "
                "one of " + ", ".join(conditions or []) + " did not hold",
            )
        if resp.status != OK:
            raise_http_resp_error(resp)
        body = resp.read()  # <CopyObjectResult> with the destination's ETag and checksum
        self._outstanding_response = None  # Response consumed
        return (resp.status, resp.getheaders(), body)

    def _s3_put_request(
        self,
        bucket: str,
        key: str,
        data: CONTENT,
        sha256_hint: bytes | None = None,
        checksum_algorithm: str | None = None,
        if_none_match: bool = False,
        if_match: str | None = None,
        extra_headers: dict[str, str] | None = None,
        md5_hint=None,
        charset: str | None = None,
        content_type: str | ContentTyper | None = None,
        size: int | None = None,
        retries: int | None = None,
    ) -> tuple[int, list[tuple[str, str]]]:
        """
        Execute a PUT request against S3, handling all header construction and
        checksum logic.

        Returns:
            (status, resp_headers)

        Raises:
            ValueError: If checksum calculation requested but not possible for streaming data
        """
        headers: dict[str, str] = dict(extra_headers) if extra_headers else {}

        # A Path is ours to open and close; a str is text, never a path.
        opened: IO[bytes] | None = None
        if isinstance(data, PathLike):
            opened = open(data, "rb")
            data = opened
        try:
            return self._s3_put_content(
                bucket,
                key,
                data,
                headers,
                sha256_hint,
                checksum_algorithm,
                if_none_match,
                if_match,
                md5_hint,
                charset,
                content_type,
                size,
                retries,
            )
        finally:
            if opened is not None:
                opened.close()

    def _s3_put_content(
        self,
        bucket: str,
        key: str,
        data: CONTENT,
        headers: dict[str, str],
        sha256_hint: bytes | None,
        checksum_algorithm: str | None,
        if_none_match: bool,
        if_match: str | None,
        md5_hint: bytes | None,
        charset: str | None,
        content_type: str | ContentTyper | None,
        size: int | None,
        retries: int | None,
    ) -> tuple[int, list[tuple[str, str]]]:
        """Middle of _s3_put_request: coerce text, measure or spool, then send."""
        inferred = False
        if callable(content_type):
            content_type = content_type(key, data)
            inferred = True
        if content_type is not None:
            existing = _header(headers, "content-type")
            if existing is not None and existing != content_type:
                raise ValueError(
                    f"content_type {content_type!r} disagrees with the Content-Type "
                    f"header {existing!r}"
                )
            headers["Content-Type"] = content_type
        content: WIRE_CONTENT = _prepare_content(
            data, charset, headers, append_charset=inferred
        )

        # S3 needs Content-Length up front and a retry needs to re-send the
        # same bytes. A stream we cannot measure (pipe, socket, bare reader)
        # is spooled to a temp file, hashed on the way through, so it gets
        # both, at O(1) memory.
        spool: IO[bytes] | None = None
        content_length = _content_length(content)
        if size is not None and content_length is not None and size != content_length:
            raise ValueError(f"size={size} but the content measures {content_length} bytes")
        if content_length is None:
            assert isinstance(content, Readable)
            if size is not None:
                # Direct streaming: the body is read once as it is sent and can
                # never be re-sent, so the caller must have turned retries off.
                if retries != 0:
                    raise ValueError(
                        "size= streams the body directly and it cannot be re-sent: "
                        "pass retries=0 to accept a single attempt, or omit size "
                        "to spool the stream to a temp file"
                    )
                content_length = size
            else:
                spool, content_length, digest = _spool(content)
                content = spool
                if sha256_hint is None:
                    sha256_hint = digest
                    if checksum_algorithm is None:
                        checksum_algorithm = "SHA256"
        try:
            return self._s3_put_prepared(
                bucket,
                key,
                content,
                content_length,
                headers,
                sha256_hint,
                checksum_algorithm,
                if_none_match,
                if_match,
                md5_hint,
                retries,
            )
        finally:
            if spool is not None:
                spool.close()

    def _s3_put_prepared(
        self,
        bucket: str,
        key: str,
        content: WIRE_CONTENT,
        content_length: int,
        headers: dict[str, str],
        sha256_hint: bytes | None,
        checksum_algorithm: str | None,
        if_none_match: bool,
        if_match: str | None,
        md5_hint: bytes | None,
        retries: int | None,
    ) -> tuple[int, list[tuple[str, str]]]:
        """Second half of _s3_put_request: content is measured and in wire form."""
        # Determine which checksum algorithm to use.
        # Default to SHA256 for bytes, and whenever the caller supplied the
        # digest: a hint on a stream would otherwise only sign the request,
        # leaving S3 to record its own CRC rather than the SHA-256 we hold.
        user_requested_algo = checksum_algorithm is not None
        if checksum_algorithm is None and (isinstance(content, bytes) or sha256_hint is not None):
            checksum_algorithm = "SHA256"

        if checksum_algorithm:
            if checksum_algorithm == "SHA256" and sha256_hint is not None:
                # Reuse pre-computed digest — convert bytes to base64
                checksum_value = b2a_base64(sha256_hint).strip().decode("ascii")
            else:
                checksum_value = calculate_checksum_if_possible(
                    content, checksum_algorithm
                )
                if not checksum_value:
                    if user_requested_algo:
                        raise ValueError(
                            f"Cannot calculate {checksum_algorithm} checksum for streaming content. "
                            "Provide sha256_hint or use bytes content."
                        )
                    else:
                        checksum_algorithm = None

                # Derive sha256_hint from content so _s3_request can reuse it for signing
                if (
                    checksum_value
                    and checksum_algorithm == "SHA256"
                    and sha256_hint is None
                    and isinstance(content, bytes)
                ):
                    sha256_hint = sha256(content).digest()

            if checksum_algorithm and checksum_value:
                headers["x-amz-checksum-algorithm"] = checksum_algorithm
                headers[f"x-amz-checksum-{checksum_algorithm.lower()}"] = checksum_value

        # Conditional request headers
        if if_none_match:
            headers["If-None-Match"] = "*"
        if if_match:
            headers["If-Match"] = f'"{if_match}"'

        headers["content-length"] = str(content_length)

        resp = self._s3_request(
            "PUT",
            bucket,
            key,
            {},
            headers,
            content,
            sha256_hint=sha256_hint,
            md5_hint=md5_hint,
            retries=retries,
        )
        if resp.status == 412:
            body = resp.read()  # consume response body before raising
            self._outstanding_response = None
            raise precondition_failed_from_response(
                resp,
                body,
                "Precondition failed: object exists (if_none_match) or ETag mismatch (if_match)",
            )
        if resp.status != OK:
            raise_http_resp_error(resp)
        resp.read()  # NOTE: Should be zero length response. Required to reset the connection.
        self._outstanding_response = None  # Response consumed
        return (resp.status, resp.getheaders())

    def _s3_request(
        self,
        method: HTTP_METHOD,
        bucket: str | None,
        key: str | None,
        args: dict[str, str | None],
        headers: dict[str, str],
        content: WIRE_CONTENT,
        sha256_hint: bytes | None = None,
        md5_hint: bytes | None = None,
        retries: int | None = None,
    ) -> HTTPResponse:
        """
        Make an S3 request using AWS Signature Version 4.

        Automatically handles region discovery from 307 redirects.

        Args:
            method: HTTP method
            bucket: S3 bucket name
            key: Object key
            args: Query arguments dict
            headers: Request headers dict
            content: Request body (str, bytes, or file-like object)
            sha256_hint: Pre-calculated SHA256 digest (bytes) to skip recalculation
            md5_hint: Pre-calculated MD5 digest (bytes) to skip recalculation
            retries: Attempts after the first on connection errors; None means
                     DEFAULT_RETRIES. 0 sends the body exactly once: no retry
                     and no redirect re-send, for a body that cannot be re-read.
        """

        # Validate that previous response was consumed before making a new request
        self._validate_connection_ready()

        # Use cached region for this bucket if available
        if bucket and bucket in self._bucket_regions:
            self.region = self._bucket_regions[bucket]

        # Try the request, handling redirects for region discovery and connection errors
        attempts = 1 + (DEFAULT_RETRIES if retries is None else retries)
        max_redirects = 2 if attempts > 1 else 1
        max_retries = attempts  # Attempts on connection errors
        last_error = None

        # A seekable body uploads from its current position. Remember where that
        # is so a retry or redirect re-sends exactly the same bytes.
        content_start: int | None = None
        if isinstance(content, SeekTell) and _can_tell(content):
            content_start = content.tell()

        for attempt in range(max_redirects):
            for retry in range(max_retries):
                try:
                    # Ensure connection is established before attempting request
                    self._connect()

                    resp = self._s3_request_inner(
                        method,
                        bucket,
                        key,
                        args,
                        headers.copy(),
                        content,
                        sha256_hint=sha256_hint,
                        md5_hint=md5_hint,
                        content_start=content_start,
                    )
                    break  # Success, exit retry loop
                except (
                    ConnectionResetError,
                    BrokenPipeError,
                    ConnectionAbortedError,
                    ValueError,
                    RemoteDisconnected,
                    ssl.SSLError,
                    EOFError,
                    TimeoutError,
                ) as e:
                    last_error = e
                    # Connection may be in bad state, disconnect before retry
                    self._disconnect()
                    if retry == max_retries - 1:
                        # Exhausted retries, re-raise the error
                        raise
                    # Otherwise, retry the request
                    continue

            # If we got here, we either succeeded or re-raised, so we have a response
            if last_error and retry < max_retries - 1:
                # Reset error flag since we recovered
                last_error = None

            # Check for redirect responses (301 or 307)
            if resp.status in (301, 307):
                self._redirects += 1
                # Read the response body to reset the connection
                resp.read()

                # Extract the correct region from response headers
                resp_headers = dict(resp.getheaders())
                discovered_region = resp_headers.get("x-amz-bucket-region")

                if discovered_region and bucket:
                    # Cache the discovered region for this bucket
                    self._bucket_regions[bucket] = discovered_region
                    self.region = discovered_region
                    # Disconnect so we reconnect with the new region
                    self._disconnect()
                    # Retry the request with the correct region
                    continue

            # Not a redirect, return the response
            return resp

        # If we exhausted retries, return the last response
        return resp

    def _s3_request_inner(
        self,
        method: HTTP_METHOD,
        bucket: str | None,
        key: str | None,
        args: dict[str, str | None],
        headers: dict[str, str],
        content: WIRE_CONTENT,
        sha256_hint: bytes | None = None,
        md5_hint: bytes | None = None,
        content_start: int | None = None,
    ) -> HTTPResponse:
        """
        Inner request method that performs a single S3 request.
        Called by _s3_request which handles redirect retries.

        Args:
            method: HTTP method
            bucket: S3 bucket name
            key: Object key
            args: Query arguments dict
            headers: Request headers dict
            content: Request body (str, bytes, or file-like object)
            sha256_hint: Pre-calculated SHA256 digest as bytes (32 bytes) to skip recalculation.
                         Converts to hex for x-amz-content-sha256 header (signature).
            md5_hint: Pre-calculated MD5 digest as bytes (16 bytes) to skip recalculation.
                      Converts to base64 for Content-MD5 header.
            content_start: Position a seekable body started at; each attempt
                           rewinds to it so retries re-send the same bytes.
        """
        # Build the URI path and host for the request
        # Use regional endpoints for non us-east-1 to avoid redirects
        if bucket:
            # Build regional endpoint if not using default host
            if self.host == "s3.amazonaws.com" and self.region != "us-east-1":
                # Use regional endpoint format: bucket.s3-REGION.amazonaws.com
                # This format works for all regions and avoids 301 redirects
                host = f"{bucket}.s3-{self.region}.amazonaws.com"
                # Only reconnect if we're not already connected to this endpoint
                if self._current_endpoint != host:
                    self._disconnect()
                    cls = HTTPSConnection if self.use_ssl else HTTPConnection
                    self.conn = cls(host, self.port, timeout=self.conn_timeout)
                    self._current_endpoint = host
            else:
                host = bucket + "." + self.host
            uri = "/"
            if key:
                uri += key
        else:
            host = self.host
            uri = "/"

        # URI-encode the path (already done by sign_request_v4, but we need it for the HTTP request)
        resource = quote(uri, safe="/")

        # Build query string from args
        # For SigV4, subresources (like ?delete) must have = even with no value
        if args:
            query_parts = []
            for arg, value in sorted(args.items()):  # Sort for consistent ordering
                if value is not None:
                    query_parts.append(f"{quote(arg, safe='')}={quote(value, safe='')}")
                else:
                    query_parts.append(f"{quote(arg, safe='')}=")  # Subresource with =
            query_string = "&".join(query_parts)
            resource += "?" + query_string
        else:
            query_string = ""

        # Calculate payload hash for SigV4
        if sha256_hint is not None:
            # Use provided pre-calculated digest (bytes)
            # Convert to hex for x-amz-content-sha256 header
            payload_hash = sha256_hint.hex()
        elif isinstance(content, bytes):
            # Calculate hash (returns hex-encoded string)
            payload_hash = hash_str_payload(content)
        else:
            # For file-like objects, we can't hash without reading the entire content
            # S3 allows UNSIGNED-PAYLOAD for this case
            payload_hash = "UNSIGNED-PAYLOAD"

        # Get current timestamp in ISO 8601 format for SigV4
        timestamp = get_timestamp()

        # Add required SigV4 headers
        headers["Host"] = host
        headers["x-amz-date"] = timestamp
        headers["x-amz-content-sha256"] = payload_hash
        headers["Connection"] = "keep-alive"

        # Optionally add Content-MD5 header
        if md5_hint is not None:
            if not isinstance(md5_hint, bytes) or len(md5_hint) != 16:
                raise ValueError(
                    "md5_hint must be the 16-byte MD5 digest, as hashlib.md5(...).digest() gives it"
                )
            # Use provided pre-calculated MD5 digest (bytes)
            # Convert to base64 for Content-MD5 header
            content_md5 = b2a_base64(md5_hint).strip().decode("ascii")
            headers["Content-MD5"] = content_md5
        else:
            # Try to auto-calculate if content can be signed
            content_md5 = sign_content_if_possible(content)
            if content_md5 != "":
                headers["Content-MD5"] = content_md5

        # Sign the request using SigV4
        authorization_header = sign_request_v4(
            method=method,
            uri=uri,
            query_string=query_string,
            headers=headers,
            payload_hash=payload_hash,
            access_key_id=self.access_id,
            secret_key=self.secret,
            region=self.region,
            service="s3",
            timestamp=timestamp,
        )

        headers["Authorization"] = authorization_header

        # Make the HTTP request
        request_start = time()

        # Helper to get socket info
        assert self.conn is not None
        _conn = self.conn

        def get_sock_info() -> str:
            if hasattr(_conn, "sock") and _conn.sock is not None:
                try:
                    fd = _conn.sock.fileno()
                    local_port = _conn.sock.getsockname()[1]
                    remote_addr = _conn.sock.getpeername()
                    return f"fd={fd} local_port={local_port} remote={remote_addr}"
                except Exception as e:
                    # Socket is broken, use cached identity if available
                    if self._socket_identity:
                        return f"{self._socket_identity} (disconnected: {type(e).__name__})"
                    return f"error: {e}"
            # Socket doesn't exist, check if we had one before
            if self._socket_identity:
                return f"{self._socket_identity} (closed)"
            return "not connected"

        # Track file position for debug logging
        file_pos_before = None

        # Debug logging
        if logger.isEnabledFor(DEBUG):
            sock_info = get_sock_info()

            # Log content info
            content_info = "empty"
            if content:
                if isinstance(content, HasFileno):
                    try:
                        filestat = fstat(content.fileno())
                        content_info = f"file ({filestat.st_size} bytes)"
                    except Exception:
                        content_info = "file (size unknown)"
                elif isinstance(content, bytes):
                    content_info = f"bytes ({len(content)} bytes)"

            logger.debug(
                "Starting %s request to %s, content: %s, socket: %s",
                method,
                resource,
                content_info,
                sock_info,
            )
            logger.debug("Request headers: %s", dict(headers))

            # Log file position before request if it's a file
            if isinstance(content, SeekTell):
                try:
                    file_pos_before = content.tell()
                    file_id = id(content)  # Python object ID
                    logger.debug(
                        "File object id=%s, position before request: %s",
                        file_id,
                        file_pos_before,
                    )
                except Exception:
                    pass

        try:
            # Rewind a seekable body to where it started, so a retry after a
            # partially sent attempt re-sends the same bytes. Uploads go from the
            # stream's position at call time, not from 0. Non-seekable streams
            # (pipes) cannot be rewound; callers retry with a fresh handle.
            if content_start is not None and isinstance(content, SeekTell):
                try:
                    current_pos = content.tell()
                    if current_pos != content_start:
                        logger.debug(
                            "Body was at position %s, seeking back to %s",
                            current_pos,
                            content_start,
                        )
                        content.seek(content_start)
                except OSError:
                    pass

            request_call_start = time()
            self.conn.request(method, resource, content, headers, encode_chunked=False)
            self._requests += 1
            request_call_duration = time() - request_call_start

            # Log file position after request
            if (
                logger.isEnabledFor(DEBUG)
                and file_pos_before is not None
                and isinstance(content, SeekTell)
            ):
                try:
                    file_pos_after = content.tell()
                    logger.debug(
                        "File position after request: %s (read %s bytes)",
                        file_pos_after,
                        file_pos_after - file_pos_before,
                    )
                except Exception:
                    pass

            if logger.isEnabledFor(DEBUG):
                # Check socket status AFTER conn.request() to see if it connected
                sock_after_request = get_sock_info()
                if sock_after_request == "not connected":
                    logger.warning("Socket still not connected after conn.request()!")
                if request_call_duration > 1.0:
                    logger.warning("conn.request() took %.2fs", request_call_duration)

            getresponse_start = time()
            resp = self.conn.getresponse()
            getresponse_duration = time() - getresponse_start

            if logger.isEnabledFor(DEBUG):
                total_duration = time() - request_start
                sock_info_after = get_sock_info()
                rid, xid = request_ids(resp.getheaders())
                logger.debug(
                    "Request completed in %.2fs (request: %.2fs, getresponse: %.2fs), status: %s, "
                    "x-amz-request-id: %s, x-amz-id-2: %s, socket: %s",
                    total_duration,
                    request_call_duration,
                    getresponse_duration,
                    resp.status,
                    rid,
                    xid,
                    sock_info_after,
                )
        except (
            ConnectionResetError,
            BrokenPipeError,
            ConnectionAbortedError,
            OSError,
            HTTPException,
        ) as e:
            # Log socket info before disconnect for debugging
            logger.debug(
                "Request failed with %s: %s, socket: %s",
                type(e).__name__,
                e,
                get_sock_info(),
            )

            # Connection is broken, clean it up so next call will reconnect
            self._disconnect()
            raise  # Re-raise for caller to handle/retry
        except Exception as e:
            # Log socket info before disconnect for debugging
            logger.debug(
                "Request failed with %s: %s, socket: %s",
                type(e).__name__,
                e,
                get_sock_info(),
            )

            # For any other exception, also disconnect to ensure clean state
            self._disconnect()
            raise

        # Check if server wants us to close the connection
        connection_header = resp.getheader("Connection", "").lower()
        if connection_header == "close":
            logger.debug(
                "Server sent 'Connection: close', will disconnect after response consumed"
            )
            # Mark that we need to disconnect after consuming this response
            # We can't disconnect now because caller needs to read the response body
            self._server_requested_close = True
        else:
            self._server_requested_close = False

        # Track this response so we can validate it's consumed before the next request
        self._outstanding_response = resp

        return resp

    ###########################
    # S3 Connection Functions #
    ###########################
    def _is_response_consumed(self, resp: HTTPResponse) -> bool:
        """Check if an HTTPResponse has been fully consumed."""
        return resp.isclosed()

    def _validate_connection_ready(self):
        """
        Ensure connection is in a valid state for a new request.
        Raises ConnectionLifecycleError if used outside a context manager or
        if a previous response hasn't been consumed.
        """
        if not self._entered:
            raise ConnectionLifecycleError(
                "Connection must be used as a context manager. "
                "Use 'with Connection(...) as conn:' before making requests."
            )
        if self._outstanding_response is not None:
            if not self._is_response_consumed(self._outstanding_response):
                raise ConnectionLifecycleError(
                    "Previous response not fully consumed. "
                    "You must read the entire response body before making another request. "
                    "Call response.read() to consume the data."
                )
            self._outstanding_response = None

            # If server requested close on the last response, disconnect now
            if self._server_requested_close:
                logger.debug(
                    "Disconnecting as requested by server in previous response"
                )
                self._disconnect()
                self._server_requested_close = False

    def _connect(self):
        if self.conn is None:
            _transient = (
                ConnectionResetError,
                ConnectionRefusedError,
                ssl.SSLError,
                TimeoutError,
                OSError,
            )
            for attempt in range(3):
                cls = HTTPSConnection if self.use_ssl else HTTPConnection
                self.conn = cls(self.host, self.port, timeout=self.conn_timeout)
                self._current_endpoint = self.host
                try:
                    self.conn.connect()
                    self._connects += 1
                    # Capture socket identity now while it's valid
                    if hasattr(self.conn, "sock") and self.conn.sock is not None:
                        try:
                            fd = self.conn.sock.fileno()
                            local_port = self.conn.sock.getsockname()[1]
                            self._socket_identity = f"fd={fd} local_port={local_port}"
                        except Exception:
                            self._socket_identity = "connected (info unavailable)"
                    return  # Connected successfully
                except _transient as e:
                    logger.debug(
                        "conn.connect() failed (attempt %d): %s: %s",
                        attempt + 1,
                        type(e).__name__,
                        e,
                    )
                    self.conn = None
                    self._socket_identity = None
                    if attempt == 2:
                        raise
        else:
            assert self._current_endpoint is not None

    def _disconnect(self) -> None:
        if self.conn is not None:
            # Debug logging
            if logger.isEnabledFor(DEBUG):
                endpoint = (
                    self._current_endpoint
                    if hasattr(self, "_current_endpoint")
                    else "unknown"
                )

                # Get socket identity before closing
                if hasattr(self.conn, "sock") and self.conn.sock is not None:
                    try:
                        fd = self.conn.sock.fileno()
                        local_port = self.conn.sock.getsockname()[1]
                        logger.debug(
                            "Closing connection to %s - fd=%s local_port=%s",
                            endpoint,
                            fd,
                            local_port,
                        )
                    except Exception as e:
                        logger.debug(
                            "Closing connection to %s (socket info: %s)", endpoint, e
                        )
                else:
                    logger.debug(
                        "Closing connection to %s (socket already closed)", endpoint
                    )

            try:
                self.conn.close()
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
                # Connection already broken by remote, nothing to close
                pass
            except AttributeError:
                # conn object is in an invalid state (shouldn't happen, but be defensive)
                pass
            self.conn = None
        self._outstanding_response = None
        self._socket_identity = None  # Clear cached identity
        self._server_requested_close = False  # Reset flag


def sign(secret, string_to_sign):
    """
    secret is a str?
    string_to_sign is a str.
    return bytes signature.
    """
    hashed = hmac_new(secret, string_to_sign, sha1)
    return b2a_base64(hashed.digest()).strip()


def sign_content_if_possible(content: WIRE_CONTENT) -> str:
    # TODO if the content is a proper file, it would also be possible.
    if isinstance(content, bytes) and content != b"":
        return sign_content(content)
    return ""


def sign_content(content: bytes | str) -> str:
    if isinstance(content, str):
        content = content.encode("utf-8")
    return b2a_base64(md5(content).digest()).strip().decode("ascii")


###############################
# Content Preparation         #
###############################


def _can_tell(stream: SeekTell) -> bool:
    """True if tell() works. Pipes and sockets have seek/tell but raise."""
    try:
        stream.tell()
    except OSError:
        return False
    return True


def _content_length(content: WIRE_CONTENT) -> int | None:
    """
    Byte length of content from its current position, measured without
    reading it; None if that is not possible (pipe, socket, bare reader).
    """
    if isinstance(content, bytes):
        return len(content)
    if isinstance(content, SeekTell) and _can_tell(content):
        pos = content.tell()
        content.seek(0, 2)
        end = content.tell()
        content.seek(pos)
        return end - pos
    if isinstance(content, HasFileno):
        try:
            filestat = fstat(content.fileno())
        except OSError:
            return None
        if S_ISREG(filestat.st_mode):
            return filestat[ST_SIZE]
    return None


def guess_content_type(key: str, data: CONTENT) -> str | None:
    """
    Infer a Content-Type from the key's extension with the mimetypes module.

    Pass as put_object2(content_type=s3lib.guess_content_type). Returns None
    when the extension is unknown, or when it implies a content encoding such
    as .gz, where naming the inner type would mislabel the object. The data
    is not examined. Results depend on the machine's mime.types files.
    """
    content_type, encoding = mimetypes.guess_type(key)
    if encoding is not None:
        return None
    return content_type


SPOOL_CHUNK = 1 << 20  # 1 MiB


def _spool(content: Readable) -> tuple[IO[bytes], int, bytes]:
    """
    Copy a stream we cannot measure into a temp file, hashing it on the way.

    Returns (file positioned at 0, length, sha256 digest). O(1) memory,
    O(n) disk; the result is seekable so retries work. Caller closes it.
    """
    spool = TemporaryFile()
    hasher = sha256()
    length = 0
    while chunk := content.read(SPOOL_CHUNK):
        spool.write(chunk)
        hasher.update(chunk)
        length += len(chunk)
    spool.seek(0)
    return spool, length, hasher.digest()


def _content_type_charset(content_type: str) -> str | None:
    """Return the charset parameter of a Content-Type value, or None."""
    for param in content_type.split(";")[1:]:
        name, _, value = param.strip().partition("=")
        if name.strip().lower() == "charset":
            return value.strip().strip('"') or None
    return None


def _same_charset(a: str, b: str) -> bool:
    """True if two charset names refer to the same codec (utf8 == UTF-8)."""
    try:
        return codecs.lookup(a).name == codecs.lookup(b).name
    except LookupError:
        return a.lower() == b.lower()


def _header(headers: dict[str, str], name: str) -> str | None:
    """Case-insensitive header lookup."""
    return next((v for k, v in headers.items() if k.lower() == name.lower()), None)


_META_PREFIX = "x-amz-meta-"


def _metadata_headers(metadata: dict[str, str]) -> dict[str, str]:
    """
    Turn user metadata into x-amz-meta- headers, refusing what S3 would mangle
    or reject: non-ASCII (fails as a signature mismatch), control characters,
    names with whitespace or a colon, and names already carrying the prefix.
    """
    headers: dict[str, str] = {}
    for name, value in metadata.items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise TypeError(f"metadata names and values must be str: {name!r}: {value!r}")
        if not name or not name.isascii() or any(c.isspace() or c == ":" for c in name):
            raise ValueError(f"metadata name must be non-empty ASCII without whitespace or ':': {name!r}")
        if name.lower().startswith(_META_PREFIX):
            raise ValueError(f"metadata names are given without the {_META_PREFIX} prefix: {name!r}")
        if not value.isascii() or not value.isprintable():
            raise ValueError(f"metadata value for {name!r} must be printable ASCII: {value!r}")
        headers[_META_PREFIX + name.lower()] = value
    return headers


def _check_into(into, charset: str | None) -> None:
    """Validate get_object2/3's into= and charset= arguments."""
    text_sink = isinstance(into, io.TextIOBase)
    if into not in (None, bytes, str) and not (
        isinstance(into, PathLike) or text_sink or hasattr(into, "write")
    ):
        raise TypeError(f"into must be None, bytes, str, a Path or a writable, not {into!r}")
    if charset is not None and into is not str and not text_sink:
        raise ValueError("charset= is only meaningful with into=str or a text writable")


def _checksum_from_headers(headers: dict[str, str]) -> Checksum | None:
    for name, value in headers.items():
        lname = name.lower()
        if lname.startswith("x-amz-checksum-") and lname != "x-amz-checksum-type" and value:
            return Checksum(
                algorithm=lname[len("x-amz-checksum-"):].upper(),
                value=value,
                type=_header(headers, "x-amz-checksum-type") or "FULL_OBJECT",
            )
    return None


def _get_result(body, outcome: GetOutcome, headers: dict[str, str], verified: bool) -> GetResult:
    """Lift a GET's response headers into a GetResult."""
    etag = _header(headers, "etag")
    size = _header(headers, "content-length")
    content_type = _header(headers, "content-type")
    last_modified_header = _header(headers, "last-modified")
    last_modified = None
    if last_modified_header:
        with suppress(TypeError, ValueError):
            last_modified = parsedate_to_datetime(last_modified_header)
    request_id, _ = request_ids(headers)
    return GetResult(
        body=body,
        outcome=outcome,
        etag=etag.strip('"') if etag else None,
        version_id=_header(headers, "x-amz-version-id"),
        size=int(size) if size and size.isdigit() else None,
        content_type=content_type,
        charset=_content_type_charset(content_type) if content_type else None,
        last_modified=last_modified,
        storage_class=_header(headers, "x-amz-storage-class") or "STANDARD",
        metadata={
            name[len("x-amz-meta-"):]: value
            for name, value in headers.items()
            if name.lower().startswith("x-amz-meta-")
        },
        checksum=_checksum_from_headers(headers),
        verified=verified,
        headers=headers,
        request_id=request_id,
    )


def _copy_condition_headers(
    headers: dict[str, str],
    src_if_match: str | None,
    src_if_none_match: str | None,
    if_none_match: bool,
    if_match: str | None,
) -> tuple[dict[str, str], list[str]]:
    """Add CopyObject's four ETag conditions to headers; also return them
    spelled out for the PreconditionFailed message."""
    conditions = []
    if src_if_match:
        headers["x-amz-copy-source-if-match"] = f'"{src_if_match}"'
        conditions.append(f"src_if_match={src_if_match!r}")
    if src_if_none_match:
        headers["x-amz-copy-source-if-none-match"] = f'"{src_if_none_match}"'
        conditions.append(f"src_if_none_match={src_if_none_match!r}")
    if if_none_match:
        headers["If-None-Match"] = "*"
        conditions.append("if_none_match=True")
    if if_match:
        headers["If-Match"] = f'"{if_match}"'
        conditions.append(f"if_match={if_match!r}")
    return headers, conditions


def _content_type_with_charset(content_type: str | None, charset: str | None) -> str:
    """The Content-Type to store for an explicit content_type and/or charset,
    with the same rules as a put: charset alone means text/plain; a charset
    already in content_type must agree with the one given."""
    if content_type is None:
        assert charset is not None
        return f"text/plain; charset={charset}"
    if charset is None:
        return content_type
    existing = _content_type_charset(content_type)
    if existing is None:
        return f"{content_type}; charset={charset}"
    if existing.lower() != charset.lower():
        raise ValueError(f"charset={charset!r} disagrees with Content-Type {content_type!r}")
    return content_type


class _Verifier:
    """Hashes a body as it streams past and compares it to S3's checksum."""

    def __init__(self, algorithm: str, expected: str):
        if algorithm not in ("SHA256", "SHA1", "CRC32"):
            raise ValueError(f"cannot verify {algorithm}")
        self.algorithm = algorithm
        self.expected = expected
        self._hasher = sha256() if algorithm == "SHA256" else sha1()
        self._crc = 0

    def update(self, chunk: bytes) -> None:
        if self.algorithm == "CRC32":
            self._crc = zlib.crc32(chunk, self._crc)
        else:
            self._hasher.update(chunk)

    def check(self) -> None:
        digest = self._crc.to_bytes(4, "big") if self.algorithm == "CRC32" else self._hasher.digest()
        actual = b2a_base64(digest).strip().decode("ascii")
        if actual != self.expected:
            raise ChecksumMismatch(self.algorithm, self.expected, actual)


# Checksums we can verify, strongest first. S3 also sends CRC32C and CRC64NVME,
# which need a native library to compute at streaming speed, so they are skipped.
_VERIFIABLE = (("x-amz-checksum-sha256", "SHA256"), ("x-amz-checksum-sha1", "SHA1"),
               ("x-amz-checksum-crc32", "CRC32"))


def _verifier_for(headers: dict[str, str]) -> "_Verifier | None":
    """Pick a verifier from a GET's response headers, or None if there is nothing
    we can check: no checksum, an algorithm we skip, a byte range (S3 sends no
    checksum for those) or a COMPOSITE checksum of a multipart upload, which is
    not a hash of the bytes."""
    if (_header(headers, "x-amz-checksum-type") or "FULL_OBJECT").upper() != "FULL_OBJECT":
        return None
    for name, algorithm in _VERIFIABLE:
        expected = _header(headers, name)
        if expected:
            return _Verifier(algorithm, expected)
    return None


def _read_all(stream: "S3ByteStream") -> bytes:
    """Read a stream to the end in chunks, so it registers as exhausted."""
    buf = bytearray()
    while chunk := stream.read(SPOOL_CHUNK):
        buf += chunk
    return bytes(buf)


def _resolve_get_charset(headers: dict[str, str], charset: str | None) -> str:
    """Decide how to decode a fetched body. Never guess.

    Sources are the stored Content-Type's charset parameter and the caller's
    ``charset``. One source is used; two must agree; none is an error.
    """
    content_type = _header(headers, "Content-Type")
    stored = _content_type_charset(content_type) if content_type else None
    if stored is not None and charset is not None and not _same_charset(stored, charset):
        raise ValueError(
            f"charset {charset!r} disagrees with the stored Content-Type {content_type!r}"
        )
    resolved = charset or stored
    if resolved is None:
        raise ValueError(
            "into=str needs a charset: the stored Content-Type "
            f"{content_type!r} has none, so pass charset="
        )
    return resolved


def _copy_to(stream: "S3ByteStream", sink: "IO[bytes]") -> int:
    """Copy a stream to a binary writable in chunks. Returns bytes written."""
    written = 0
    while chunk := stream.read(SPOOL_CHUNK):
        sink.write(chunk)
        written += len(chunk)
    return written


def _copy_to_path(stream: "S3ByteStream", path: "PathLike[str]") -> int:
    """Write a stream to path, overwriting. A failed copy leaves no partial file."""
    try:
        with open(path, "wb") as f:
            return _copy_to(stream, f)
    except BaseException:
        with suppress(OSError):
            os.unlink(path)
        raise


def _copy_to_text(
    stream: "S3ByteStream",
    sink: io.TextIOBase,
    headers: dict[str, str],
    charset: str | None,
) -> int:
    """Write a stream to a text-mode writable without transcoding.

    A text file handle has a binary ``.buffer``: the stored bytes go there
    untouched, and the handle's encoding counts as a charset source that must
    agree with the others. A StringIO has no buffer, so the body is decoded
    like ``into=str`` and written as text.
    """
    sink_encoding = getattr(sink, "encoding", None)
    buffer = getattr(sink, "buffer", None)
    if buffer is not None and sink_encoding is not None:
        if charset is not None and not _same_charset(charset, sink_encoding):
            raise ValueError(
                f"charset {charset!r} disagrees with the destination's encoding "
                f"{sink_encoding!r}"
            )
        _resolve_get_charset(headers, sink_encoding)  # must agree with what is stored
        sink.flush()  # pending text writes go before our bytes
        return _copy_to(stream, buffer)
    text = _read_all(stream).decode(_resolve_get_charset(headers, charset))
    sink.write(text)
    return len(text)


def _prepare_content(
    data: CONTENT,
    charset: str | None,
    headers: dict[str, str],
    *,
    append_charset: bool = False,
) -> WIRE_CONTENT:
    """
    Coerce text content to bytes and record its charset, without rewriting
    any header the caller supplied.

    ``charset`` states what encoding the payload bytes are in. For str it is
    also what we encode with, once, here, so content-length, the checksums and
    the wire body all see the same bytes. S3 stores bytes; the charset is
    metadata about them. The charset may come from the ``charset`` argument, a
    text file's own encoding, or the charset parameter of a caller-supplied
    Content-Type; any two of these that are both present must agree.

    A text-mode file (``open(path, "r")``, ``sys.stdin``) is replaced by its
    underlying binary buffer so the bytes on disk are streamed unchanged at
    O(1) memory; its ``encoding`` supplies the charset. We never transcode a
    stream: re-encoding decoded text does not reproduce the file (newline
    translation, BOM handling) and would need a full pass to learn the length.
    A text stream with no buffer (``StringIO``) is treated like str.

    Content-Type handling:
      - A caller-supplied Content-Type is sent verbatim. If it names a charset
        that disagrees with ``charset``, raise ValueError. With
        ``append_charset`` (the Content-Type was inferred by us, not written
        by the caller) a text/* type gains ``; charset=X`` when one is known.
      - No Content-Type and a known charset: send ``text/plain; charset=X``.
      - Nothing known: send no Content-Type and let S3 apply its default.

    Raises:
        TypeError: str content with no charset (we cannot produce bytes).
        LookupError: charset is not a known codec.
        ValueError: charset disagrees with the caller's Content-Type or with a
            text file's own encoding; or a text file has already been read from.
    """
    if isinstance(data, PathLike):
        raise TypeError("Path must be opened before _prepare_content")
    if isinstance(data, io.TextIOWrapper):
        try:
            consumed = data.tell() != 0
        except OSError:
            consumed = False  # unseekable (pipe): cannot check, assume fresh
        if consumed:
            raise ValueError(
                "text-mode file has already been read from; seek(0) first "
                "or open it with 'rb'"
            )
        if charset is not None and not _same_charset(charset, data.encoding):
            raise ValueError(
                f"charset {charset!r} disagrees with the file's encoding "
                f"{data.encoding!r}"
            )
        charset = data.encoding
        data = data.buffer
    elif isinstance(data, io.TextIOBase):
        data = data.read()  # in-memory text (StringIO): no bytes exist yet

    content_type = _header(headers, "content-type")
    declared = _content_type_charset(content_type) if content_type else None
    if charset is not None:
        codecs.lookup(charset)  # fail fast on an unknown charset
        if declared is not None and not _same_charset(declared, charset):
            raise ValueError(
                f"charset {charset!r} disagrees with Content-Type {content_type!r}"
            )
        if content_type is None:
            headers["Content-Type"] = f"text/plain; charset={charset}"
        elif (
            append_charset
            and declared is None
            and content_type.lower().startswith("text/")
        ):
            headers["Content-Type"] = f"{content_type}; charset={charset}"
    elif declared is not None:
        charset = declared  # the caller's Content-Type told us the encoding
    if isinstance(data, str):
        if charset is None:
            raise TypeError(
                "str content requires charset= so it can be encoded to bytes"
            )
        return data.encode(charset)
    return data


###############################
# Modern Checksum Utilities   #
###############################


def calculate_checksum(content, algorithm):
    """
    Calculate checksum for content using specified algorithm.

    Args:
        content: str or bytes to hash
        algorithm: 'SHA256', 'SHA1', or 'MD5'

    Returns:
        Base64-encoded checksum string

    Raises:
        ValueError: If algorithm not supported
        TypeError: If content is not str/bytes
    """
    if not isinstance(content, (str, bytes)):
        raise TypeError("Content must be str or bytes for checksum calculation")

    if isinstance(content, str):
        content = content.encode("utf-8")

    if algorithm == "SHA256":
        from hashlib import sha256

        digest = sha256(content).digest()
    elif algorithm == "SHA1":
        digest = sha1(content).digest()
    elif algorithm == "MD5":
        digest = md5(content).digest()
    else:
        raise ValueError(
            f"Unsupported algorithm: {algorithm}. Use SHA256, SHA1, or MD5"
        )

    return b2a_base64(digest).strip().decode("ascii")


def calculate_checksum_if_possible(content: WIRE_CONTENT, algorithm: str) -> str:
    """
    Calculate checksum if content is in-memory bytes, otherwise return empty string.

    Text must already be encoded (see charset= on put_object); str is not hashed.

    Args:
        content: Data to hash
        algorithm: 'SHA256', 'SHA1', or 'MD5'

    Returns:
        Base64-encoded checksum, or '' if content is not bytes
    """
    if isinstance(content, bytes) and content != b"":
        return calculate_checksum(content, algorithm)
    return ""


def sha256_hex_to_base64(hex_string):
    """
    Convert hex-encoded SHA256 to base64-encoded.

    Utility for converting signature hash format (hex) to integrity
    checksum format (base64).

    Args:
        hex_string: Hex-encoded SHA256 (64 chars, lowercase)

    Returns:
        Base64-encoded SHA256 (44 chars)

    Example:
        hex_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        b64_hash = sha256_hex_to_base64(hex_hash)
        # Returns: "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
    """
    digest_bytes = bytes.fromhex(hex_string)
    return b2a_base64(digest_bytes).strip().decode("ascii")


#################################
# XML Render Handling Functions #
#################################


def _render_delete_bulk_content(keys: Iterable[str | tuple[str, str]], quiet: bool) -> bytes:
    delete = Element("Delete")
    if quiet:
        quiet_element = SubElement(delete, "Quiet")
        quiet_element.text = "true"
    for item in keys:
        obj = SubElement(delete, "Object")
        if isinstance(item, tuple):
            name, etag = item
            if not etag:
                raise ValueError(f"empty etag for key {name!r}")
            SubElement(obj, "Key").text = name
            SubElement(obj, "ETag").text = f'"{etag}"'
        else:
            SubElement(obj, "Key").text = item
    # Keys are UTF-8 on the wire (S3's rule); be explicit rather than let
    # ElementTree pick us-ascii with character references for non-ASCII keys.
    return tostring(delete, encoding="utf-8", xml_declaration=False)


####################################
# Http Response Handling Functions #
####################################

LIST_BUCKET_KEY = "Key"
# Standard attributes always present in ListObjectsV2
LIST_BUCKET_ATTRIBUTES = ["Key", "LastModified", "ETag", "Size", "StorageClass"]
# Additional checksum attributes (present if object was uploaded with checksums)
LIST_BUCKET_CHECKSUM_ATTRIBUTES = [
    "ChecksumAlgorithm",  # Which algorithm was used (only field actually returned by ListObjectsV2)
    "ChecksumType",  # Whether checksum is for full object or composite
    # Note: ListObjectsV2 does NOT return actual checksum values (SHA256, CRC32, etc)
    # Use s3head or s3get to retrieve actual checksum values
]
# All possible attributes
LIST_BUCKET_ALL_ATTRIBUTES = LIST_BUCKET_ATTRIBUTES + LIST_BUCKET_CHECKSUM_ATTRIBUTES


def _parse_list_response(
    xml: bytes, *, include_common_prefixes: bool = False,
) -> tuple[list[dict[str, str | None] | CommonPrefix], str | None]:
    """Parse ListObjectsV2 response."""
    ns = {"ListBucketResult": "http://s3.amazonaws.com/doc/2006-03-01/"}
    ns_str = "{http://s3.amazonaws.com/doc/2006-03-01/}"
    next_token_path = "ListBucketResult:NextContinuationToken"
    tree = parse(xml)

    # v2 API returns NextContinuationToken when there are more results
    next_token_elem = tree.find(next_token_path, ns)
    next_token = next_token_elem.text if next_token_elem is not None else None

    items: list[dict[str, str | None] | CommonPrefix] = []
    for entry in tree:
        if entry.tag == f"{ns_str}Contents":
            items.append({child.tag.replace(ns_str, ""): child.text for child in entry})
        elif include_common_prefixes and entry.tag == f"{ns_str}CommonPrefixes":
            prefix = entry.find(f"{ns_str}Prefix")
            if prefix is not None:
                items.append(CommonPrefix(prefix.text or ""))
    return (items, next_token)


API_VERSION = "http://s3.amazonaws.com/doc/2006-03-01/"


def _parse_copy_result(xml: bytes) -> tuple[str, str | None]:
    """Parse a <CopyObjectResult>: (ETag without quotes, checksum value or None)."""
    root = parse(xml)
    ns = f"{{{API_VERSION}}}"
    etag_elem = root.find(f"{ns}ETag")
    etag = (etag_elem.text or "").strip('"') if etag_elem is not None else ""
    checksum = None
    for child in root:
        tag = child.tag.removeprefix(ns)
        if tag.startswith("Checksum") and tag != "ChecksumType" and child.text:
            checksum = child.text
            break
    return etag, checksum


def _parse_get_service_response(xml: bytes) -> list[str]:
    bucket_path = (
        f"{{{API_VERSION}}}Buckets/{{{API_VERSION}}}Bucket/{{{API_VERSION}}}Name"
    )
    tree = parse(xml)
    buckets = tree.findall(bucket_path)
    names = [str(b.text) for b in buckets]
    return names


KEY_PATH = f"{{{API_VERSION}}}Key"


def _tag_normalize(name: str) -> str:
    if name[0] == "{":
        _, tag = name[1:].split("}")
        return tag
    else:
        return name


def _parse_delete_bulk_outcomes(xml: bytes) -> Generator[DeleteOutcome, None, None]:
    """Yield a DeleteOutcome per <Deleted> or <Error> element of a DeleteResult."""
    for action in parse(xml):
        key_elem = action.find(KEY_PATH)
        if key_elem is None or key_elem.text is None:
            raise ValueError("DeleteResult entry without a Key")
        tag = _tag_normalize(action.tag)
        if tag == "Deleted":
            yield DeleteOutcome(key_elem.text, True, None, None)
        elif tag == "Error":
            code = action.find(f"{{{API_VERSION}}}Code")
            message = action.find(f"{{{API_VERSION}}}Message")
            yield DeleteOutcome(
                key_elem.text,
                False,
                code.text if code is not None else None,
                message.text if message is not None else None,
            )
        else:
            raise ValueError(f"Unexpected DeleteResult entry: {tag}")


def _parse_delete_bulk_response(xml: bytes) -> Generator[tuple[str, str], None, None]:
    for o in _parse_delete_bulk_outcomes(xml):
        yield (o.key, "Deleted" if o.deleted else "Error")


def _calculate_query_arg_str(args: dict[str, str | None]) -> str:
    """
    Produces a query arg string like "/?flag_name&argName=argValue..."
    always returns a string. If no args are present produces the empty string.
    """
    value_args = [
        f"{quote(arg)}={quote(value)}"
        for (arg, value) in list(args.items())
        if value is not None
    ]
    flag_args = [
        f"{quote(arg)}" for (arg, value) in list(args.items()) if value is None
    ]
    args_str = "&".join(flag_args + value_args)
    if args_str:
        args_str = "?" + args_str
    return args_str
