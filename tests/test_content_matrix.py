"""
Round-trip matrix: encodings x handle types x charset= x Content-Type.

The wire tests drive the real put_object through the real http.client
serializer against a fake socket, then assert the body bytes that would reach
S3 are exactly the expected encoding of the text, and that the headers follow
the Content-Type rules. The S3 tests repeat a slice of the matrix for real.
"""

import io
import os
from binascii import b2a_base64
from hashlib import md5, sha256
from http.client import HTTPConnection

import pytest

import s3lib

# Each encoding gets a text it can represent, with CRLF so newline translation
# would show up as damage.
ENCODINGS = {
    "utf-8": "café €\r\n日本\n",
    "utf-8-sig": "café €\r\n日本\n",
    "utf-16": "café €\r\n日本\n",
    "cp1252": "café €\r\n",
    "latin-1": "café\r\n",
    "ascii": "plain text\r\n",
}
TEXT_HANDLES = ("str", "stringio", "r_file")
BINARY_HANDLES = ("bytes", "bytesio", "rb_file", "path")
HANDLES = BINARY_HANDLES + TEXT_HANDLES
IN_MEMORY = {"bytes", "str", "stringio"}
CONTENT_TYPES = (None, "text/plain", "application/octet-stream", "with-charset")

RESPONSE = b'HTTP/1.1 200 OK\r\nETag: "abc"\r\nContent-Length: 0\r\n\r\n'


class FakeSock:
    def __init__(self):
        self.sent = bytearray()

    def sendall(self, data):
        self.sent += data

    def makefile(self, mode, *args, **kwargs):
        return io.BytesIO(RESPONSE)

    def close(self):
        pass

    def fileno(self):
        raise OSError("fake socket")

    def settimeout(self, timeout):
        pass


def _parse_request(raw: bytes):
    head, body = raw.split(b"\r\n\r\n", 1)
    lines = head.decode("latin-1").split("\r\n")
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    return lines[0], headers, body


def _capture(call):
    """Run call(conn) against a fake socket; return (request headers, body)."""
    sock = FakeSock()
    with s3lib.Connection("someaccess", b"somesecret", region="us-east-1") as conn:
        http = HTTPConnection("s3.amazonaws.com", 443)
        http.sock = sock  # type: ignore[assignment]
        conn.conn = http
        conn._current_endpoint = conn.host
        call(conn)
    _, req_headers, body = _parse_request(bytes(sock.sent))
    return req_headers, body


def wire_put(data, charset=None, headers=None):
    return _capture(
        lambda c: c.put_object("bucket", "key", data, headers=headers, charset=charset)
    )


def wire_put2(data, key="key", **kwargs):
    return _capture(lambda c: c.put_object2("bucket", key, data, **kwargs))


def make_handle(kind, text, enc, tmp_path):
    raw = text.encode(enc)
    if kind == "bytes":
        return raw
    if kind == "bytesio":
        return io.BytesIO(raw)
    if kind == "str":
        return text
    if kind == "stringio":
        return io.StringIO(text)
    path = tmp_path / f"payload.{enc}"
    path.write_bytes(raw)
    if kind == "path":
        return path
    if kind == "rb_file":
        return open(path, "rb")
    if kind == "r_file":
        return open(path, "r", encoding=enc)
    raise AssertionError(kind)


def expected_content_type(kind, enc, charset, content_type):
    if content_type is not None:
        return content_type
    if charset is not None or kind == "r_file":
        return f"text/plain; charset={enc}"
    return None


def b64(digest: bytes) -> str:
    return b2a_base64(digest).strip().decode("ascii")


@pytest.mark.parametrize("content_type", CONTENT_TYPES)
@pytest.mark.parametrize("charset", (None, "match"))
@pytest.mark.parametrize("kind", HANDLES)
@pytest.mark.parametrize("enc", ENCODINGS)
def test_wire_matrix(enc, kind, charset, content_type, tmp_path):
    text = ENCODINGS[enc]
    raw = text.encode(enc)
    charset = enc if charset == "match" else None
    ct = f"text/plain; charset={enc}" if content_type == "with-charset" else content_type
    headers = {"Content-Type": ct} if ct else None
    handle = make_handle(kind, text, enc, tmp_path)
    try:
        # A text payload with no encoding from any source cannot be sent.
        no_source = charset is None and content_type != "with-charset"
        if kind in ("str", "stringio") and no_source:
            with pytest.raises(TypeError, match="charset"):
                wire_put(handle, charset, headers)
            return

        req, body = wire_put(handle, charset, headers)
    finally:
        if hasattr(handle, "close"):
            handle.close()

    # Payload reaches the wire undamaged.
    assert body == raw
    assert req["content-length"] == str(len(raw))

    # Content-Type rules.
    assert req.get("content-type") == expected_content_type(kind, enc, charset, ct)

    # Integrity headers are computed over the same bytes that were sent.
    if kind in IN_MEMORY:
        assert req["x-amz-content-sha256"] == sha256(raw).hexdigest()
        assert req["x-amz-checksum-sha256"] == b64(sha256(raw).digest())
        assert req["content-md5"] == b64(md5(raw).digest())
    else:
        assert req["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD"
        assert "content-md5" not in req
        assert "x-amz-checksum-sha256" not in req


@pytest.mark.parametrize(
    "kind, charset, content_type",
    [
        ("bytes", "latin-1", "text/plain; charset=utf-8"),
        ("str", "utf-8", "text/plain; charset=latin-1"),
        ("r_file", "latin-1", None),  # file opened as utf-8
        ("r_file", None, "text/plain; charset=latin-1"),  # file opened as utf-8
    ],
)
def test_wire_disagreeing_charsets_raise(kind, charset, content_type, tmp_path):
    handle = make_handle(kind, ENCODINGS["utf-8"], "utf-8", tmp_path)
    headers = {"Content-Type": content_type} if content_type else None
    try:
        with pytest.raises(ValueError, match="disagrees"):
            wire_put(handle, charset, headers)
    finally:
        if hasattr(handle, "close"):
            handle.close()


def _pipe_of(raw: bytes):
    r, w = os.pipe()
    os.write(w, raw)
    os.close(w)
    return os.fdopen(r, "rb")


class BareReader:
    """A Readable with nothing but read(): no seek, tell or fileno."""

    def __init__(self, raw: bytes):
        self._buf = io.BytesIO(raw)

    def read(self, size: int = -1) -> bytes:
        return self._buf.read(size)


@pytest.mark.parametrize("make", (_pipe_of, BareReader))
def test_wire_unmeasurable_stream_is_spooled_and_hashed(make):
    raw = ENCODINGS["utf-8"].encode("utf-8")
    stream = make(raw)
    try:
        req, body = wire_put(stream)
    finally:
        if hasattr(stream, "close"):
            stream.close()
    assert body == raw
    assert req["content-length"] == str(len(raw))
    # Spooling hashes the bytes as they pass, so a pipe gets integrity for free.
    assert req["x-amz-content-sha256"] == sha256(raw).hexdigest()
    assert req["x-amz-checksum-sha256"] == b64(sha256(raw).digest())


def test_wire_retry_resends_a_spooled_pipe():
    raw = b"piped bytes"
    with _pipe_of(raw) as pipe:
        requests = wire_put_retrying([FailOnceSock(), FakeSock()], pipe)
    assert [body for _, _, body in requests] == [raw, raw]


# --- Against S3 (skips without credentials) ------------------------------------


def _creds():
    try:
        from s3lib.ui import load_creds

        return load_creds(None)
    except Exception:
        pytest.skip("No AWS credentials available")


BUCKET = "s3libtestbucket"


def _get(conn, key):
    stream, headers = conn.get_object2(BUCKET, key)
    assert stream is not None
    return stream.read(), headers.get("Content-Type")


@pytest.mark.parametrize("kind", ("bytes", "str", "r_file", "path"))
@pytest.mark.parametrize("enc", ENCODINGS)
def test_s3_round_trip_matrix(enc, kind, tmp_path):
    access_id, secret_key = _creds()
    text = ENCODINGS[enc]
    raw = text.encode(enc)
    key = f"test_matrix_{enc}_{kind}"
    handle = make_handle(kind, text, enc, tmp_path)
    charset = None if kind == "r_file" else enc  # the text file supplies its own
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            assert conn.put_object2(BUCKET, key, handle, charset=charset)
            assert _get(conn, key) == (raw, f"text/plain; charset={enc}")
            # The stored charset is enough to get the text back untouched.
            assert conn.get_object2(BUCKET, key, into=str)[0] == text
            assert conn.get_object2(BUCKET, key, into=bytes)[0] == raw
            # Streamed destinations reproduce the stored bytes exactly.
            dest = tmp_path / "down.bin"
            assert conn.get_object2(BUCKET, key, into=dest)[0] == len(raw)
            assert dest.read_bytes() == raw
            with open(tmp_path / "down.txt", "w", encoding=enc, newline="") as f:
                conn.get_object2(BUCKET, key, into=f)
            assert (tmp_path / "down.txt").read_bytes() == raw
        finally:
            if hasattr(handle, "close"):
                handle.close()
            conn.delete_object(BUCKET, key)


def test_s3_get_verifies_against_the_stored_sha256():
    """put_object2 sends a SHA256 by default; the GET checks the body against it."""
    access_id, secret_key = _creds()
    raw = bytes(range(256)) * 64
    key = "test_matrix_verify"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            result = conn.put_object2(BUCKET, key, raw)
            assert result and result["checksum"]
            _, headers = conn.get_object2(BUCKET, key, into=bytes)
            assert headers["x-amz-checksum-sha256"] == result["checksum"]
            # S3 spells the header "ETag"; the result must still carry it, unquoted.
            assert result["etag"] and '"' not in result["etag"]
            assert headers["ETag"] == f'"{result["etag"]}"'
            # The verifier ran: a stream whose bytes we tamper with is rejected.
            stream, headers = conn.get_object2(BUCKET, key)
            with stream:
                assert stream._verifier is not None and stream._verifier.algorithm == "SHA256"
                stream._verifier.update(b"tamper")
                # The check fires on the read that completes Content-Length bytes.
                with pytest.raises(s3lib.ChecksumMismatch):
                    stream.read(len(raw))
        finally:
            conn.delete_object(BUCKET, key)


def test_s3_bytes_without_charset_get_s3_default_content_type():
    access_id, secret_key = _creds()
    raw = b"\x00\x01binary\xff"
    key = "test_matrix_default_ct"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            assert conn.put_object2(BUCKET, key, raw)
            assert _get(conn, key) == (raw, "binary/octet-stream")
            with pytest.raises(ValueError, match="pass charset="):
                conn.get_object2(BUCKET, key, into=str)
            assert conn.get_object2(BUCKET, key, into=str, charset="latin-1")[0] == raw.decode("latin-1")
        finally:
            conn.delete_object(BUCKET, key)


# --- Streams at an offset --------------------------------------------------------


class FailOnceSock(FakeSock):
    """Accepts the headers and the body, then drops the connection.

    http.client sends the headers in one sendall and a readable body in the
    next, so failing on the second call leaves the stream fully consumed.
    """

    def __init__(self):
        super().__init__()
        self.calls = 0

    def sendall(self, data):
        super().sendall(data)
        self.calls += 1
        if self.calls == 2:
            raise ConnectionResetError("dropped")


def wire_put_retrying(socks, data, **kwargs):
    """Each (re)connect takes the next socket. Returns parsed requests per socket."""
    pending = iter(socks)
    with s3lib.Connection("someaccess", b"somesecret", region="us-east-1") as conn:

        def connect():
            if conn.conn is None:
                http = HTTPConnection("s3.amazonaws.com", 443)
                http.sock = next(pending)  # type: ignore[assignment]
                conn.conn = http
                conn._current_endpoint = conn.host

        conn._connect = connect  # type: ignore[method-assign]
        conn.put_object2("bucket", "key", data, **kwargs)
    return [_parse_request(bytes(s.sent)) for s in socks if b"\r\n\r\n" in s.sent]


@pytest.mark.parametrize("kind", ("bytesio", "rb_file"))
def test_wire_stream_uploads_from_its_current_position(kind, tmp_path):
    raw = ENCODINGS["utf-8"].encode("utf-8")
    handle = make_handle(kind, ENCODINGS["utf-8"], "utf-8", tmp_path)
    try:
        handle.seek(4)
        req, body = wire_put(handle)
    finally:
        handle.close()
    assert body == raw[4:]
    assert req["content-length"] == str(len(raw) - 4)


def test_wire_retry_resends_the_same_bytes_from_the_offset():
    raw = b"0123456789"
    stream = io.BytesIO(raw)
    stream.seek(4)
    requests = wire_put_retrying([FailOnceSock(), FakeSock()], stream)
    assert len(requests) == 2
    for _, req, body in requests:
        assert body == raw[4:]
        assert req["content-length"] == "6"


# --- Direct streaming with size= and retries=0 -------------------------------------


def test_wire_pipe_with_size_streams_directly_once():
    raw = ENCODINGS["utf-8"].encode("utf-8")
    with _pipe_of(raw) as pipe:
        req, body = wire_put2(pipe, size=len(raw), retries=0)
    assert body == raw
    assert req["content-length"] == str(len(raw))
    # Not spooled: nothing could hash it, so the payload goes unsigned.
    assert req["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD"
    assert "x-amz-checksum-sha256" not in req


def test_wire_size_requires_retries_off():
    with _pipe_of(b"x") as pipe:
        with pytest.raises(ValueError, match="retries=0"):
            wire_put2(pipe, size=1)


def test_wire_size_must_match_measurable_content():
    with pytest.raises(ValueError, match="measures 3 bytes"):
        wire_put2(b"abc", size=2, retries=0)


def test_wire_retries_zero_makes_exactly_one_attempt():
    socks = [FailOnceSock(), FakeSock()]
    with pytest.raises(ConnectionResetError):
        wire_put_retrying(socks, b"abc", retries=0)
    assert socks[1].sent == b""


def test_s3_pipe_with_size_round_trips():
    access_id, secret_key = _creds()
    raw = ENCODINGS["utf-8"].encode("utf-8")
    key = "test_matrix_pipe_size"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            with _pipe_of(raw) as pipe:
                assert conn.put_object2(BUCKET, key, pipe, size=len(raw), retries=0)
            assert _get(conn, key) == (raw, "binary/octet-stream")
        finally:
            conn.delete_object(BUCKET, key)


# --- Path ----------------------------------------------------------------------------


def test_wire_path_is_opened_and_closed_for_the_caller(tmp_path):
    raw = ENCODINGS["utf-8"].encode("utf-8")
    path = tmp_path / "blob.bin"
    path.write_bytes(raw)
    fds_before = len(os.listdir("/dev/fd"))
    req, body = wire_put2(path)
    assert body == raw
    assert req["content-length"] == str(len(raw))
    assert req.get("content-type") is None
    assert len(os.listdir("/dev/fd")) == fds_before


def test_str_is_text_not_a_path(tmp_path):
    path = tmp_path / "blob.bin"
    path.write_bytes(b"file contents")
    req, body = wire_put2(str(path), charset="utf-8")
    assert body == str(path).encode("utf-8")


# --- content_type ----------------------------------------------------------------------

guess = s3lib.guess_content_type


def test_wire_content_type_str_is_sent_verbatim_even_with_charset():
    req, _ = wire_put2(b"a,b", content_type="text/csv", charset="utf-8")
    assert req["content-type"] == "text/csv"


def test_wire_default_does_not_infer():
    req, _ = wire_put2(b"<p>", key="page.html")
    assert "content-type" not in req


@pytest.mark.parametrize(
    "key, data, charset, want",
    [
        ("img.png", b"\x89PNG", None, "image/png"),
        ("page.html", b"<p>", None, "text/html"),
        ("page.html", b"<p>", "utf-8", "text/html; charset=utf-8"),
        ("page.html", "<p>", "utf-8", "text/html; charset=utf-8"),
        ("data.json", b"{}", "utf-8", "application/json"),  # not text/*: no append
        ("blob.tar.gz", b"\x1f\x8b", None, None),  # encoding implied: no opinion
        ("noext", b"x", None, None),
        ("noext", b"x", "utf-8", "text/plain; charset=utf-8"),  # falls through
    ],
)
def test_wire_guess_content_type(key, data, charset, want):
    req, _ = wire_put2(data, key=key, charset=charset, content_type=guess)
    assert req.get("content-type") == want


def test_wire_guess_content_type_with_text_file(tmp_path):
    path = tmp_path / "notes.md"
    path.write_bytes(b"# hi\n")
    with open(path, "r", encoding="utf-8") as f:
        req, body = wire_put2(f, key="notes.md", content_type=guess)
    assert body == b"# hi\n"
    assert req["content-type"] == "text/markdown; charset=utf-8"


def test_wire_custom_content_typer_receives_key_and_data():
    seen = []

    def typer(key, data):
        seen.append((key, data))
        return "application/x-custom"

    req, _ = wire_put2(b"payload", key="k", content_type=typer)
    assert seen == [("k", b"payload")]
    assert req["content-type"] == "application/x-custom"


def test_wire_content_typer_returning_none_falls_through():
    req, _ = wire_put2(b"x", content_type=lambda k, d: None)
    assert "content-type" not in req
    req, _ = wire_put2(b"x", charset="utf-8", content_type=lambda k, d: None)
    assert req["content-type"] == "text/plain; charset=utf-8"


def test_wire_content_typer_charset_must_agree():
    with pytest.raises(ValueError, match="disagrees"):
        wire_put2(b"x", charset="utf-8", content_type=lambda k, d: "text/plain; charset=latin-1")
