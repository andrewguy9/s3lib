"""s3put: streams files, spools stdin, prints the ETag, exits 3 on a failed condition."""

import json
import os
from binascii import b2a_base64
from hashlib import sha256
from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection

RAW = b"payload bytes\r\n" * 50


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


class _Capture:
    """Stands in for Connection._s3_request on a PUT: records the request and
    answers 200 (or the given status)."""

    def __init__(self, status=200, body=b"", resp_headers=None):
        self.status, self.body = status, body
        self.resp_headers = resp_headers or [("ETag", '"e1"'), ("x-amz-request-id", "RID")]
        self.headers: dict[str, str] = {}
        self.sent = b""

    def __call__(self, method, bucket, key, args, headers, content, **kw):
        self.method, self.bucket, self.key = method, bucket, key
        self.headers = dict(headers)
        self.kw = kw
        self.sent = content if isinstance(content, bytes) else content.read()
        resp = mock.Mock()
        resp.status = self.status
        resp.reason = {200: "OK", 400: "Bad Request", 412: "Precondition Failed", 403: "Forbidden"}[self.status]
        resp.read.return_value = self.body
        resp.getheaders.return_value = self.resp_headers
        return resp


def _patched(cap):
    # A plain function so it binds like a method; the instance is not needed.
    return mock.patch.object(Connection, "_s3_request", lambda self, *a, **kw: cap(*a, **kw))


def _file(tmp_path, data=b"x"):
    path = tmp_path / "f"
    path.write_bytes(data)
    return str(path)


def test_s3put_file_is_streamed_and_the_etag_is_printed(creds, tmp_path, capsys):
    path = _file(tmp_path, RAW)
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["bucket", "key", path])
    assert (cap.method, cap.bucket, cap.key) == ("PUT", "bucket", "key")
    assert cap.sent == RAW
    assert cap.headers["content-length"] == str(len(RAW))
    assert "Content-Type" not in cap.headers  # nothing guessed
    assert capsys.readouterr() == ("e1\n", "")


def test_s3put_stdin_pipe_is_spooled_not_slurped(creds, monkeypatch):
    """stdin reaches the library as the unseekable stream it is; the library
    spools it to a temp file, measuring and hashing on the way."""
    r, w = os.pipe()
    with os.fdopen(w, "wb") as wf:
        wf.write(RAW)
    with os.fdopen(r, "r") as text_stdin:  # text mode, like a real sys.stdin
        monkeypatch.setattr("sys.stdin", text_stdin)
        cap = _Capture()
        with _patched(cap):
            s3lib.ui.put_main(["bucket", "key"])
        assert not text_stdin.closed  # stdin is not ours to close
    assert cap.sent == RAW
    assert cap.headers["content-length"] == str(len(RAW))
    expected = b2a_base64(sha256(RAW).digest()).strip().decode("ascii")
    assert cap.headers["x-amz-checksum-sha256"] == expected


def test_s3put_json_output(creds, tmp_path, capsys):
    path = _file(tmp_path)
    resp_headers = [("ETag", '"e1"'), ("x-amz-version-id", "v7"), ("x-amz-checksum-sha256", "abc=")]
    with _patched(_Capture(resp_headers=resp_headers)):
        s3lib.ui.put_main(["--json", "--content-type", "text/csv", "bucket", "key", path])
    out, err = capsys.readouterr()
    assert json.loads(out) == {
        "bucket": "bucket", "key": "key", "etag": "e1", "version_id": "v7",
        "checksum": "abc=", "content_type": "text/csv",
    }
    assert err == ""


def test_s3put_content_type_sources(creds, tmp_path):
    path = _file(tmp_path)
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--content-type", "audio/mpeg", "bucket", "key", path])
    assert cap.headers["Content-Type"] == "audio/mpeg"
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--guess-content-type", "bucket", "report.json", path])
    assert cap.headers["Content-Type"] == "application/json"
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--guess-content-type", "bucket", "noext", path])
    assert "Content-Type" not in cap.headers
    with pytest.raises(ValueError, match="cannot be combined"):
        s3lib.ui.put_main(["--guess-content-type", "--content-type", "text/plain", "bucket", "key", path])


def test_s3put_charset_records_the_text_encoding(creds, tmp_path):
    path = _file(tmp_path, "caf\u00e9".encode("utf-8"))
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--charset", "utf-8", "bucket", "key", path])
    assert cap.headers["Content-Type"] == "text/plain; charset=utf-8"


def test_s3put_conditions_are_sent(creds, tmp_path):
    path = _file(tmp_path)
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--create-only", "--if-match", '"abc"', "bucket", "key", path])
    assert (cap.headers["If-None-Match"], cap.headers["If-Match"]) == ("*", '"abc"')


@pytest.mark.parametrize("flags, reason", [
    (["--create-only"], "object already exists"),
    (["--if-match", "abc"], "object has changed"),
])
def test_s3put_failed_condition_exits_3_and_prints_nothing_on_stdout(creds, tmp_path, capsys, flags, reason):
    path = _file(tmp_path)
    with _patched(_Capture(412, b"<Error><Code>PreconditionFailed</Code></Error>")), pytest.raises(SystemExit) as e:
        s3lib.ui.put_main(flags + ["bucket", "key", path])
    assert e.value.code == 3
    out, err = capsys.readouterr()
    assert out == "" and err == f"Not stored: {reason}\n"


def test_s3put_s3_error_prints_one_line_and_exits_1(creds, tmp_path, capsys):
    path = _file(tmp_path)
    body = b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
    with _patched(_Capture(403, body)), pytest.raises(SystemExit) as e:
        s3lib.ui.put_main(["bucket", "key", path])
    assert e.value.code == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err.count("\n") == 1 and "403 Forbidden AccessDenied: Access Denied" in err


def test_s3put_directory_still_raises_ioerror(creds, tmp_path):
    with pytest.raises(IOError):
        s3lib.ui.put_main(["bucket", "key", str(tmp_path)])


def test_s3put_dropped_flags_are_rejected(creds, tmp_path):
    path = _file(tmp_path)
    for flag in (["--header", "A:b"], ["--no-checksum"]):
        with pytest.raises(SystemExit):
            s3lib.ui.put_main(flag + ["bucket", "key", path])


def test_s3put_md5_reaches_the_request_as_the_raw_digest(creds, tmp_path):
    """Content-MD5 itself is built one layer below the patched request, from this hint."""
    from hashlib import md5

    path = _file(tmp_path, RAW)
    digest = md5(RAW).digest()
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--md5", digest.hex(), "bucket", "key", path])
    assert cap.kw["md5_hint"] == digest
    # Quoted, as an ETag copied from s3head would be, is accepted too.
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--md5", f'"{digest.hex()}"', "bucket", "key", path])
    assert cap.kw["md5_hint"] == digest
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["bucket", "key", path])
    assert cap.kw.get("md5_hint") is None


@pytest.mark.parametrize("bad", ["abc", "zz" * 16, "00" * 15, "00" * 17])
def test_s3put_md5_that_is_not_32_hex_digits_is_a_usage_error(creds, tmp_path, capsys, bad):
    path = _file(tmp_path, RAW)
    with _patched(_Capture()), pytest.raises(SystemExit) as info:
        s3lib.ui.put_main(["--md5", bad, "bucket", "key", path])
    assert info.value.code == s3lib.ui.EXIT_USAGE
    assert "32 hex digits" in capsys.readouterr().err


def test_s3put_bad_digest_from_s3_exits_1_with_a_plain_message(creds, tmp_path, capsys):
    path = _file(tmp_path, RAW)
    body = (
        b"<Error><Code>BadDigest</Code>"
        b"<Message>The Content-MD5 you specified did not match what we received.</Message></Error>"
    )
    cap = _Capture(status=400, body=body)
    with _patched(cap), pytest.raises(SystemExit) as info:
        s3lib.ui.put_main(["--md5", "00" * 16, "bucket", "key", path])
    assert info.value.code == s3lib.ui.EXIT_FAILURE
    out, err = capsys.readouterr()
    assert out == "" and err == "Not stored: the body did not match --md5\n"


def test_s3put_sha256_reaches_the_request_as_the_raw_digest(creds, tmp_path):
    from hashlib import sha256

    path = _file(tmp_path, RAW)
    digest = sha256(RAW).digest()
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--sha256", digest.hex(), "bucket", "key", path])
    assert cap.kw["sha256_hint"] == digest
    assert cap.headers["x-amz-checksum-sha256"]  # built above the patched layer, so visible here


@pytest.mark.parametrize("bad", ["abc", "00" * 16, "zz" * 32])
def test_s3put_sha256_that_is_not_64_hex_digits_is_a_usage_error(creds, tmp_path, capsys, bad):
    path = _file(tmp_path, RAW)
    with _patched(_Capture()), pytest.raises(SystemExit) as info:
        s3lib.ui.put_main(["--sha256", bad, "bucket", "key", path])
    assert info.value.code == s3lib.ui.EXIT_USAGE
    assert "64 hex digits" in capsys.readouterr().err


def test_s3put_sha256_mismatch_from_s3_names_the_flag(creds, tmp_path, capsys):
    path = _file(tmp_path, RAW)
    body = b"<Error><Code>XAmzContentSHA256Mismatch</Code><Message>no</Message></Error>"
    with _patched(_Capture(status=400, body=body)), pytest.raises(SystemExit) as info:
        s3lib.ui.put_main(["--sha256", "00" * 32, "bucket", "key", path])
    assert info.value.code == s3lib.ui.EXIT_FAILURE
    assert capsys.readouterr().err == "Not stored: the body did not match --sha256\n"
