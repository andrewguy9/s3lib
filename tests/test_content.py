"""Tests for charset handling and Content-Type fallback in the put path."""

import pytest

import s3lib
from s3lib import _prepare_content


def test_bytes_without_charset_sends_no_content_type():
    headers: dict[str, str] = {}
    assert _prepare_content(b"mp3 bytes", None, headers) == b"mp3 bytes"
    assert headers == {}


def test_caller_content_type_is_sent_verbatim():
    headers = {"Content-Type": "audio/mpeg"}
    _prepare_content(b"mp3 bytes", None, headers)
    assert headers == {"Content-Type": "audio/mpeg"}


def test_bytes_with_charset_and_no_content_type_gets_text_plain():
    headers: dict[str, str] = {}
    assert _prepare_content(b"caf\xc3\xa9", "utf-8", headers) == b"caf\xc3\xa9"
    assert headers == {"Content-Type": "text/plain; charset=utf-8"}


def test_charset_does_not_append_to_caller_content_type():
    headers = {"content-type": "text/csv"}
    _prepare_content(b"a,b", "utf-8", headers)
    assert headers == {"content-type": "text/csv"}


def test_charset_agreeing_with_content_type_is_accepted():
    headers = {"Content-Type": 'text/html; charset="UTF8"'}
    _prepare_content(b"<p>", "utf-8", headers)
    assert headers == {"Content-Type": 'text/html; charset="UTF8"'}


def test_charset_disagreeing_with_content_type_raises():
    headers = {"Content-Type": "text/plain; charset=latin-1"}
    with pytest.raises(ValueError, match="disagrees"):
        _prepare_content(b"x", "utf-8", headers)


def test_unknown_charset_raises():
    with pytest.raises(LookupError):
        _prepare_content(b"x", "not-a-codec", {})


def test_str_requires_charset():
    with pytest.raises(TypeError, match="charset"):
        _prepare_content("text", None, {})


def test_str_is_encoded_with_charset():
    headers: dict[str, str] = {}
    assert _prepare_content("café €", "utf-8", headers) == b"caf\xc3\xa9 \xe2\x82\xac"
    assert headers == {"Content-Type": "text/plain; charset=utf-8"}
    assert _prepare_content("café", "latin-1", {}) == b"caf\xe9"


def test_put_object_str_without_charset_fails_before_connecting():
    conn = s3lib.Connection("someaccess", b"somesecret")
    with pytest.raises(TypeError, match="charset"):
        conn.put_object("bucket", "key", "text")
    assert conn.conn is None


# --- Integration (skips without credentials) ---------------------------------


def _creds():
    try:
        from s3lib.ui import load_creds

        return load_creds(None)
    except Exception:
        pytest.skip("No AWS credentials available")


BUCKET = "s3libtestbucket"


def test_put_str_round_trips_as_utf8_with_content_type():
    access_id, secret_key = _creds()
    text = "café €"
    key = "test_charset_str"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            result = conn.put_object2(BUCKET, key, text, charset="utf-8")
            assert result is not None
            stream, headers = conn.get_object2(BUCKET, key)
            assert stream is not None
            assert stream.read() == text.encode("utf-8")
            assert headers.get("Content-Type") == "text/plain; charset=utf-8"
        finally:
            conn.delete_object(BUCKET, key)
