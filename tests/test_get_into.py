"""get_object2(into=...): turning a fetched body into bytes or str.

Mirrors the put rules: bytes are handed back untouched, str needs a charset
from the stored Content-Type or from charset=, and nothing is guessed.
"""

import zlib
from binascii import b2a_base64
from hashlib import sha1, sha256
import os
from unittest import mock

import pytest

import s3lib
from s3lib import Connection

CRLF_TEXT = "café €\r\nline two\r\n"


def _conn_returning(body: bytes, headers: dict[str, str]) -> Connection:
    """A Connection whose GET yields body in two chunks, then headers."""
    conn = Connection("someaccess", b"somesecret")
    resp = mock.Mock()
    half = len(body) // 2
    resp.read.side_effect = [body[:half], body[half:], b""]
    conn._s3_get_request = lambda *a, **kw: (resp, dict(headers))
    return conn


def _conn_no_body(headers: dict[str, str]) -> Connection:
    conn = Connection("someaccess", b"somesecret")
    conn._s3_get_request = lambda *a, **kw: (None, dict(headers))
    return conn


# --- into=bytes --------------------------------------------------------------


def test_into_bytes_returns_whole_body():
    raw = b"\x00\x01binary\xff" * 3
    conn = _conn_returning(raw, {"Content-Type": "binary/octet-stream"})
    data, headers = conn.get_object2("b", "k", into=bytes)
    assert data == raw
    assert headers["Content-Type"] == "binary/octet-stream"


def test_into_bytes_exhausts_stream_so_connection_is_reusable():
    raw = b"0123456789"
    conn = _conn_returning(raw, {})
    conn.get_object2("b", "k", into=bytes)
    resp = conn._s3_get_request()[0]
    resp.close.assert_not_called()


def test_into_bytes_ignores_content_type_charset():
    raw = CRLF_TEXT.encode("utf-16")
    conn = _conn_returning(raw, {"Content-Type": "text/plain; charset=utf-16"})
    data, _ = conn.get_object2("b", "k", into=bytes)
    assert data == raw


# --- into=str ----------------------------------------------------------------


TEXTS = {
    "utf-8": CRLF_TEXT + "\u65e5\u672c",
    "utf-8-sig": CRLF_TEXT,
    "utf-16": CRLF_TEXT + "\u65e5\u672c",
    "cp1252": CRLF_TEXT,
    "latin-1": "caf\u00e9 \u00a3\r\nline two\r\n",
    "ascii": "plain\r\nline two\r\n",
}


@pytest.mark.parametrize("enc", sorted(TEXTS))
def test_into_str_decodes_with_stored_charset(enc):
    text = TEXTS[enc]
    conn = _conn_returning(text.encode(enc), {"Content-Type": f"text/plain; charset={enc}"})
    got, _ = conn.get_object2("b", "k", into=str)
    assert got == text  # CRLF preserved: no newline translation


def test_into_str_decodes_with_caller_charset_when_stored_has_none():
    raw = CRLF_TEXT.encode("cp1252")
    conn = _conn_returning(raw, {"Content-Type": "binary/octet-stream"})
    text, _ = conn.get_object2("b", "k", into=str, charset="cp1252")
    assert text == CRLF_TEXT


def test_into_str_accepts_agreeing_charsets():
    raw = CRLF_TEXT.encode("utf-8")
    conn = _conn_returning(raw, {"Content-Type": "text/plain; charset=UTF-8"})
    text, _ = conn.get_object2("b", "k", into=str, charset="utf8")
    assert text == CRLF_TEXT


def test_into_str_without_any_charset_raises():
    conn = _conn_returning(b"hello", {"Content-Type": "binary/octet-stream"})
    with pytest.raises(ValueError, match="pass charset="):
        conn.get_object2("b", "k", into=str)


def test_into_str_without_content_type_raises():
    conn = _conn_returning(b"hello", {})
    with pytest.raises(ValueError, match="pass charset="):
        conn.get_object2("b", "k", into=str)


def test_into_str_disagreeing_charsets_raise_before_reading():
    conn = _conn_returning(b"hello", {"Content-Type": "text/plain; charset=utf-8"})
    with pytest.raises(ValueError, match="disagrees"):
        conn.get_object2("b", "k", into=str, charset="latin-1")
    resp = conn._s3_get_request()[0]
    resp.read.assert_not_called()
    # The unread response is closed so the connection is not left dirty.
    resp.close.assert_called_once()


# --- argument rules ----------------------------------------------------------


def test_charset_without_into_str_is_rejected():
    conn = _conn_returning(b"hello", {})
    with pytest.raises(ValueError, match="into=str"):
        conn.get_object2("b", "k", charset="utf-8")
    with pytest.raises(ValueError, match="into=str"):
        conn.get_object2("b", "k", into=bytes, charset="utf-8")


def test_unknown_into_is_rejected():
    conn = _conn_returning(b"hello", {})
    with pytest.raises(TypeError):
        conn.get_object2("b", "k", into=int)  # type: ignore[call-overload]


def test_default_still_returns_a_stream():
    conn = _conn_returning(b"hello", {})
    stream, _ = conn.get_object2("b", "k")
    assert isinstance(stream, s3lib.S3ByteStream)
    with stream:
        assert stream.read() == b"he"


# --- conditional responses ---------------------------------------------------


@pytest.mark.parametrize("into", [None, bytes, str])
def test_no_body_returns_none_for_every_into(into):
    conn = _conn_no_body({"ETag": '"abc"'})
    body, headers = conn.get_object2("b", "k", if_none_match="abc", into=into)
    assert body is None
    assert headers == {"ETag": '"abc"'}


# --- destinations: Path, binary writable, text writable ------------------------


def test_into_path_writes_file_and_returns_count(tmp_path):
    raw = b"\x00\x01binary\xff" * 1000
    conn = _conn_returning(raw, {})
    dest = tmp_path / "out.bin"
    n, _ = conn.get_object2("b", "k", into=dest)
    assert n == len(raw)
    assert dest.read_bytes() == raw


def test_into_path_overwrites_existing_file(tmp_path):
    dest = tmp_path / "out.bin"
    dest.write_bytes(b"old content that is longer")
    conn = _conn_returning(b"new", {})
    conn.get_object2("b", "k", into=dest)
    assert dest.read_bytes() == b"new"


def test_into_path_failed_copy_leaves_no_partial_file(tmp_path):
    conn = Connection("someaccess", b"somesecret")
    resp = mock.Mock()
    resp.read.side_effect = [b"first chunk", OSError("socket died")]
    conn._s3_get_request = lambda *a, **kw: (resp, {})
    dest = tmp_path / "out.bin"
    with pytest.raises(OSError, match="socket died"):
        conn.get_object2("b", "k", into=dest)
    assert not dest.exists()


def test_into_binary_writable_streams_and_leaves_it_open(tmp_path):
    raw = b"0123456789" * 500
    conn = _conn_returning(raw, {})
    with open(tmp_path / "out.bin", "wb") as f:
        f.write(b"prefix:")
        n, _ = conn.get_object2("b", "k", into=f)
        assert n == len(raw)
        assert not f.closed
        f.write(b":suffix")
    assert (tmp_path / "out.bin").read_bytes() == b"prefix:" + raw + b":suffix"


def test_into_bytesio_works_as_a_binary_writable():
    import io

    raw = b"hello bytes"
    conn = _conn_returning(raw, {})
    sink = io.BytesIO()
    n, _ = conn.get_object2("b", "k", into=sink)
    assert (n, sink.getvalue()) == (len(raw), raw)


@pytest.mark.parametrize("enc", sorted(TEXTS))
def test_into_text_file_writes_stored_bytes_untouched(enc, tmp_path):
    text = TEXTS[enc]
    raw = text.encode(enc)
    conn = _conn_returning(raw, {"Content-Type": f"text/plain; charset={enc}"})
    dest = tmp_path / "out.txt"
    with open(dest, "w", encoding=enc, newline="") as f:
        n, _ = conn.get_object2("b", "k", into=f)
    assert n == len(raw)
    assert dest.read_bytes() == raw  # CRLF and BOM exactly as stored


def test_into_text_file_flushes_pending_text_first(tmp_path):
    raw = "body\r\n".encode("utf-8")
    conn = _conn_returning(raw, {"Content-Type": "text/plain; charset=utf-8"})
    dest = tmp_path / "out.txt"
    with open(dest, "w", encoding="utf-8", newline="") as f:
        f.write("head\r\n")
        conn.get_object2("b", "k", into=f)
        f.write("tail\r\n")
    assert dest.read_bytes() == b"head\r\nbody\r\ntail\r\n"


def test_into_text_file_supplies_charset_when_object_has_none(tmp_path):
    raw = "café\r\n".encode("cp1252")
    conn = _conn_returning(raw, {"Content-Type": "binary/octet-stream"})
    dest = tmp_path / "out.txt"
    with open(dest, "w", encoding="cp1252") as f:
        conn.get_object2("b", "k", into=f)
    assert dest.read_bytes() == raw


def test_into_text_file_encoding_must_agree_with_stored_charset(tmp_path):
    conn = _conn_returning(b"hello", {"Content-Type": "text/plain; charset=utf-16"})
    with open(tmp_path / "out.txt", "w", encoding="utf-8") as f:
        with pytest.raises(ValueError, match="disagrees"):
            conn.get_object2("b", "k", into=f)
    assert (tmp_path / "out.txt").read_bytes() == b""  # nothing was written


def test_into_text_file_encoding_must_agree_with_charset_argument(tmp_path):
    conn = _conn_returning(b"hello", {})
    with open(tmp_path / "out.txt", "w", encoding="utf-8") as f:
        with pytest.raises(ValueError, match="destination's encoding"):
            conn.get_object2("b", "k", into=f, charset="latin-1")


def test_into_stringio_decodes_like_str():
    import io

    text = TEXTS["utf-16"]
    conn = _conn_returning(text.encode("utf-16"), {"Content-Type": "text/plain; charset=utf-16"})
    sink = io.StringIO()
    n, _ = conn.get_object2("b", "k", into=sink)
    assert (n, sink.getvalue()) == (len(text), text)


def test_into_stringio_without_charset_raises():
    import io

    conn = _conn_returning(b"hello", {})
    with pytest.raises(ValueError, match="pass charset="):
        conn.get_object2("b", "k", into=io.StringIO())


def test_charset_with_binary_destination_is_rejected(tmp_path):
    conn = _conn_returning(b"hello", {})
    with pytest.raises(ValueError, match="text writable"):
        conn.get_object2("b", "k", into=tmp_path / "x", charset="utf-8")


@pytest.mark.parametrize("make_into", [lambda p: p / "x", lambda p: open(p / "y", "wb")])
def test_no_body_returns_none_for_destinations(make_into, tmp_path):
    conn = _conn_no_body({"ETag": '"abc"'})
    into = make_into(tmp_path)
    try:
        body, _ = conn.get_object2("b", "k", if_none_match="abc", into=into)
    finally:
        if hasattr(into, "close"):
            into.close()
    assert body is None
    assert not (tmp_path / "x").exists()


# --- verification ---------------------------------------------------------------

def _b64(digest: bytes) -> str:
    return b2a_base64(digest).strip().decode("ascii")


RAW = b"0123456789" * 1000
SHA256_OK = {"x-amz-checksum-sha256": _b64(sha256(RAW).digest()), "x-amz-checksum-type": "FULL_OBJECT"}
SHA256_BAD = {"x-amz-checksum-sha256": _b64(sha256(b"other").digest()), "x-amz-checksum-type": "FULL_OBJECT"}


@pytest.mark.parametrize("into", [bytes, str, "path", "writable"])
def test_verify_passes_for_matching_body(into, tmp_path):
    headers = dict(SHA256_OK, **{"Content-Type": "text/plain; charset=ascii"})
    conn = _conn_returning(RAW, headers)
    if into == "path":
        into = tmp_path / "out"
    elif into == "writable":
        into = open(tmp_path / "out2", "wb")
    try:
        body, _ = conn.get_object2("b", "k", into=into)
    finally:
        if hasattr(into, "close"):
            into.close()
    assert body is not None


@pytest.mark.parametrize("into", [bytes, str, "path", "writable"])
def test_verify_raises_before_returning_a_value(into, tmp_path):
    headers = dict(SHA256_BAD, **{"Content-Type": "text/plain; charset=ascii"})
    conn = _conn_returning(RAW, headers)
    if into == "path":
        into = tmp_path / "out"
    elif into == "writable":
        into = open(tmp_path / "out2", "wb")
    try:
        with pytest.raises(s3lib.ChecksumMismatch) as e:
            conn.get_object2("b", "k", into=into)
    finally:
        if hasattr(into, "close"):
            into.close()
    assert e.value.algorithm == "SHA256"
    assert e.value.expected == SHA256_BAD["x-amz-checksum-sha256"]
    assert e.value.actual == SHA256_OK["x-amz-checksum-sha256"]
    assert isinstance(e.value, ValueError)  # existing except ValueError still catches it
    assert not (tmp_path / "out").exists()  # no corrupt file left behind


def test_verify_stream_raises_on_the_final_read():
    conn = _conn_returning(RAW, SHA256_BAD)
    stream, _ = conn.get_object2("b", "k")
    with stream:
        first = stream.read(len(RAW) // 2)
        second = stream.read(len(RAW))
        assert first + second == RAW  # the bytes are handed out first
        with pytest.raises(s3lib.ChecksumMismatch):
            stream.read()


def _conn_whole_body(body: bytes, headers: dict[str, str]) -> Connection:
    """A Connection whose GET hands the whole body back from one read()."""
    conn = Connection("someaccess", b"somesecret")
    resp = mock.Mock()
    resp.read.side_effect = [body, b""]
    conn._s3_get_request = lambda *a, **kw: (resp, dict(headers))
    conn._disconnect = mock.Mock()
    return conn


def test_verify_stream_single_read_of_whole_body_is_checked_by_content_length():
    """read() with no size returns everything and never returns b"", so the
    check must fire when Content-Length bytes have arrived."""
    headers = dict(SHA256_BAD, **{"Content-Length": str(len(RAW))})
    stream, _ = _conn_whole_body(RAW, headers).get_object2("b", "k")
    with pytest.raises(s3lib.ChecksumMismatch):
        with stream:
            stream.read()
    assert stream.exhausted


def test_verify_stream_single_read_passes_and_keeps_the_connection():
    headers = dict(SHA256_OK, **{"Content-Length": str(len(RAW))})
    conn = _conn_whole_body(RAW, headers)
    stream, _ = conn.get_object2("b", "k")
    with stream:
        assert stream.read() == RAW
    assert stream.exhausted
    conn._disconnect.assert_not_called()  # body complete: socket stays for reuse


def test_verify_tempfile_pattern_never_renames_a_corrupt_body(tmp_path):
    """Write inside the with block, rename after it: a mismatch raises inside
    the block so the rename is never reached."""
    headers = dict(SHA256_BAD, **{"Content-Length": str(len(RAW))})
    tmp, final = tmp_path / "part", tmp_path / "final"
    stream, _ = _conn_whole_body(RAW, headers).get_object2("b", "k")
    with pytest.raises(s3lib.ChecksumMismatch):
        with open(tmp, "wb") as f, stream:
            f.write(stream.read())
        os.replace(tmp, final)
    assert tmp.exists() and not final.exists()


def test_stream_without_content_length_still_finishes_on_the_empty_read():
    stream, _ = _conn_whole_body(RAW, SHA256_OK).get_object2("b", "k")
    with stream:
        assert stream.read() == RAW
        assert not stream.exhausted  # length unknown: only b"" can tell us
        assert stream.read() == b""
    assert stream.exhausted


def test_verify_stream_not_read_to_the_end_is_not_checked():
    conn = _conn_returning(RAW, SHA256_BAD)
    conn._disconnect = mock.Mock()
    stream, _ = conn.get_object2("b", "k")
    with stream:
        stream.read(10)  # early exit: no verdict, no exception


def test_verify_false_skips_the_check():
    conn = _conn_returning(RAW, SHA256_BAD)
    data, _ = conn.get_object2("b", "k", into=bytes, verify=False)
    assert data == RAW


def test_verify_sha1_and_crc32():
    sha1_hdr = {"x-amz-checksum-sha1": _b64(sha1(RAW).digest())}
    crc_hdr = {"x-amz-checksum-crc32": _b64(zlib.crc32(RAW).to_bytes(4, "big"))}
    assert _conn_returning(RAW, sha1_hdr).get_object2("b", "k", into=bytes)[0] == RAW
    assert _conn_returning(RAW, crc_hdr).get_object2("b", "k", into=bytes)[0] == RAW
    bad_crc = {"x-amz-checksum-crc32": _b64(b"\x00\x00\x00\x00")}
    with pytest.raises(s3lib.ChecksumMismatch, match="CRC32"):
        _conn_returning(RAW, bad_crc).get_object2("b", "k", into=bytes)


def test_verify_prefers_the_strongest_checksum_present():
    headers = dict(SHA256_BAD, **{"x-amz-checksum-crc32": _b64(zlib.crc32(RAW).to_bytes(4, "big"))})
    with pytest.raises(s3lib.ChecksumMismatch, match="SHA256"):
        _conn_returning(RAW, headers).get_object2("b", "k", into=bytes)


def test_verify_skips_algorithms_we_cannot_compute():
    headers = {"x-amz-checksum-crc64nvme": "Ud+uipeW0Sg=", "x-amz-checksum-type": "FULL_OBJECT"}
    assert _conn_returning(RAW, headers).get_object2("b", "k", into=bytes)[0] == RAW


def test_verify_skips_composite_checksums():
    headers = dict(SHA256_BAD, **{"x-amz-checksum-type": "COMPOSITE"})
    assert _conn_returning(RAW, headers).get_object2("b", "k", into=bytes)[0] == RAW


def test_verify_with_no_checksum_headers_is_a_plain_read():
    assert _conn_returning(RAW, {}).get_object2("b", "k", into=bytes)[0] == RAW


# --- Truncation on the wire ---------------------------------------------------
#
# A real HTTPResponse over a fake socket, so http.client's own behaviour is
# exercised: an unsized read() of a short body raises IncompleteRead, while a
# sized read() just returns b"" early. Both must surface as TruncatedBody.


class _ServingSock:
    def __init__(self, raw: bytes):
        self._raw = raw
        self.sent = bytearray()

    def sendall(self, data):
        self.sent += data

    def makefile(self, mode, *args, **kwargs):
        import io

        return io.BytesIO(self._raw)

    def close(self):
        pass

    def fileno(self):
        raise OSError("fake socket")

    def settimeout(self, timeout):
        pass


def _wire_get(body: bytes, claimed_length: int, extra_headers: dict[str, str] | None = None):
    """Return (conn, stream) for a GET whose response claims claimed_length
    bytes but carries only body. The conn is already entered."""
    from http.client import HTTPConnection

    head = f"HTTP/1.1 200 OK\r\nContent-Length: {claimed_length}\r\n"
    for k, v in (extra_headers or {}).items():
        head += f"{k}: {v}\r\n"
    sock = _ServingSock(head.encode() + b"\r\n" + body)
    conn = Connection("someaccess", b"somesecret", region="us-east-1")
    conn.__enter__()
    http = HTTPConnection("s3.amazonaws.com", 443)
    http.sock = sock  # type: ignore[assignment]
    conn.conn = http
    conn._current_endpoint = conn.host
    stream, headers = conn.get_object2("bucket", "key")
    assert headers["Content-Length"] == str(claimed_length)
    return conn, stream


def test_wire_truncated_body_sized_reads_raise_truncated_body():
    conn, stream = _wire_get(b"abc", 10, SHA256_OK)
    with pytest.raises(s3lib.TruncatedBody) as e:
        with stream:
            while stream.read(2):
                pass
    assert (e.value.received, e.value.expected) == (3, 10)
    assert not stream.exhausted
    assert conn.conn is None  # socket dropped: it is not reusable


def test_wire_truncated_body_single_read_raises_truncated_body():
    """http.client raises IncompleteRead here; we translate it."""
    _, stream = _wire_get(b"abc", 10)
    with pytest.raises(s3lib.TruncatedBody) as e:
        with stream:
            stream.read()
    assert (e.value.received, e.value.expected) == (3, 10)
    assert isinstance(e.value.__cause__, __import__("http.client").client.IncompleteRead)


def test_wire_truncation_is_caught_even_without_a_checksum():
    _, stream = _wire_get(b"abc", 10)
    with pytest.raises(s3lib.TruncatedBody):
        with stream:
            while stream.read(1 << 20):
                pass


def test_wire_complete_body_is_fine_and_exhausted():
    conn, stream = _wire_get(RAW, len(RAW), SHA256_OK)
    with stream:
        assert stream.read() == RAW
    assert stream.exhausted
    assert conn.conn is not None  # kept for reuse
