"""get_object2(into=...): turning a fetched body into bytes or str.

Mirrors the put rules: bytes are handed back untouched, str needs a charset
from the stored Content-Type or from charset=, and nothing is guessed.
"""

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
