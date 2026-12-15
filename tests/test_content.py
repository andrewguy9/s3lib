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


# --- Text-mode file handles ----------------------------------------------------

import io  # noqa: E402

CRLF_UTF8 = b"caf\xc3\xa9\r\nline2\r\n"


def _write(tmp_path, name, raw):
    path = tmp_path / name
    path.write_bytes(raw)
    return path


def test_text_file_streams_raw_bytes_and_uses_its_encoding(tmp_path):
    path = _write(tmp_path, "crlf.txt", CRLF_UTF8)
    headers: dict[str, str] = {}
    with open(path, "r", encoding="utf-8") as f:
        out = _prepare_content(f, None, headers)
        assert out is f.buffer
        assert out.read() == CRLF_UTF8  # not newline-translated, not re-encoded
    assert headers == {"Content-Type": "text/plain; charset=utf-8"}


def test_text_file_charset_agreeing_with_encoding_is_accepted(tmp_path):
    path = _write(tmp_path, "a.txt", b"hi")
    with open(path, "r", encoding="UTF8") as f:
        _prepare_content(f, "utf-8", {})


def test_text_file_charset_disagreeing_with_encoding_raises(tmp_path):
    path = _write(tmp_path, "a.txt", b"hi")
    with open(path, "r", encoding="latin-1") as f:
        with pytest.raises(ValueError, match="file's encoding"):
            _prepare_content(f, "utf-8", {})


def test_text_file_already_read_raises(tmp_path):
    path = _write(tmp_path, "a.txt", b"hello")
    with open(path, "r", encoding="utf-8") as f:
        f.read(2)
        with pytest.raises(ValueError, match="already been read"):
            _prepare_content(f, None, {})
        f.seek(0)
        assert _prepare_content(f, None, {}).read() == b"hello"


def test_text_file_keeps_caller_content_type(tmp_path):
    path = _write(tmp_path, "a.csv", b"a,b")
    headers = {"Content-Type": "text/csv"}
    with open(path, "r", encoding="utf-8") as f:
        _prepare_content(f, None, headers)
    assert headers == {"Content-Type": "text/csv"}


def test_stringio_is_treated_like_str():
    headers: dict[str, str] = {}
    assert _prepare_content(io.StringIO("café"), "utf-8", headers) == b"caf\xc3\xa9"
    assert headers == {"Content-Type": "text/plain; charset=utf-8"}
    with pytest.raises(TypeError, match="charset"):
        _prepare_content(io.StringIO("x"), None, {})


def test_put_text_file_round_trips_exact_bytes(tmp_path):
    access_id, secret_key = _creds()
    path = _write(tmp_path, "crlf.txt", CRLF_UTF8)
    key = "test_charset_textfile"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            with open(path, "r", encoding="utf-8") as f:
                result = conn.put_object2(BUCKET, key, f)
            assert result is not None
            stream, headers = conn.get_object2(BUCKET, key)
            assert stream is not None
            assert stream.read() == CRLF_UTF8
            assert headers.get("Content-Type") == "text/plain; charset=utf-8"
        finally:
            conn.delete_object(BUCKET, key)


# --- Content-Type charset as a source --------------------------------------------


def test_str_uses_charset_from_caller_content_type():
    headers = {"Content-Type": "text/html; charset=latin-1"}
    assert _prepare_content("café", None, headers) == b"caf\xe9"
    assert headers == {"Content-Type": "text/html; charset=latin-1"}


def test_text_file_encoding_must_agree_with_caller_content_type(tmp_path):
    path = _write(tmp_path, "a.txt", b"hi")
    with open(path, "r", encoding="utf-8") as f:
        with pytest.raises(ValueError, match="disagrees"):
            _prepare_content(f, None, {"Content-Type": "text/plain; charset=latin-1"})
