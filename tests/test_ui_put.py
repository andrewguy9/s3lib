"""s3put: streams files, spools stdin, and sets Content-Type only when told to."""

import os
from binascii import b2a_base64
from hashlib import sha256
from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection
from s3lib.errors import AccessDenied

RAW = b"payload bytes\r\n" * 50


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


class _Capture:
    """Stands in for Connection._s3_request on a PUT: records the request and
    answers 200 (or the given status)."""

    def __init__(self, status=200, body=b""):
        self.status, self.body = status, body
        self.headers: dict[str, str] = {}
        self.sent = b""

    def __call__(self, method, bucket, key, args, headers, content, **kw):
        self.method, self.bucket, self.key = method, bucket, key
        self.headers = dict(headers)
        self.sha256_hint = kw.get("sha256_hint")
        self.sent = content if isinstance(content, bytes) else content.read()
        resp = mock.Mock()
        resp.status = self.status
        resp.reason = {200: "OK", 412: "Precondition Failed", 403: "Forbidden"}[self.status]
        resp.read.return_value = self.body
        resp.getheaders.return_value = [("ETag", '"e1"'), ("x-amz-request-id", "RID")]
        return resp


def _patched(cap):
    # A plain function so it binds like a method; the instance is not needed.
    return mock.patch.object(Connection, "_s3_request", lambda self, *a, **kw: cap(*a, **kw))


def test_s3put_file_is_streamed_with_its_length_and_output_is_unchanged(creds, tmp_path, capsys):
    path = tmp_path / "f.bin"
    path.write_bytes(RAW)
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["bucket", "key", str(path)])
    assert (cap.method, cap.bucket, cap.key) == ("PUT", "bucket", "key")
    assert cap.sent == RAW
    assert cap.headers["content-length"] == str(len(RAW))
    assert "Content-Type" not in cap.headers  # nothing guessed
    out, err = capsys.readouterr()
    assert out.splitlines() == ["HTTP Code:  200", 'ETag: "e1"', "x-amz-request-id: RID"]
    assert err == ""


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


def test_s3put_content_type_flag_sets_the_header(creds, tmp_path):
    path = tmp_path / "f"
    path.write_bytes(b"x")
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--content-type", "audio/mpeg", "bucket", "key", str(path)])
    assert cap.headers["Content-Type"] == "audio/mpeg"


def test_s3put_guess_content_type_uses_the_key_extension(creds, tmp_path):
    path = tmp_path / "f"
    path.write_bytes(b"x")
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--guess-content-type", "bucket", "report.json", str(path)])
    assert cap.headers["Content-Type"] == "application/json"
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--guess-content-type", "bucket", "noext", str(path)])
    assert "Content-Type" not in cap.headers


def test_s3put_charset_records_the_text_encoding(creds, tmp_path):
    path = tmp_path / "f.txt"
    path.write_bytes("caf\u00e9".encode("utf-8"))
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--charset", "utf-8", "bucket", "key", str(path)])
    assert cap.headers["Content-Type"] == "text/plain; charset=utf-8"


def test_s3put_header_content_type_still_works_and_conflicts_are_refused(creds, tmp_path):
    path = tmp_path / "f"
    path.write_bytes(b"x")
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--header", "Content-Type:text/csv", "bucket", "key", str(path)])
    assert cap.headers["Content-Type"] == "text/csv"
    with pytest.raises(ValueError, match="disagrees"):
        s3lib.ui.put_main(
            ["--header", "Content-Type:text/csv", "--content-type", "text/plain", "bucket", "key", str(path)]
        )
    with pytest.raises(ValueError, match="cannot be combined"):
        s3lib.ui.put_main(["--header", "Content-Type:text/csv", "--guess-content-type", "bucket", "key", str(path)])


def test_s3put_conditions_are_sent_and_412_exits_1(creds, tmp_path, capsys):
    path = tmp_path / "f"
    path.write_bytes(b"x")
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.put_main(["--create-only", "--if-match", '"abc"', "bucket", "key", str(path)])
    assert (cap.headers["If-None-Match"], cap.headers["If-Match"]) == ("*", '"abc"')
    body = (b"<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you "
            b"specified did not hold</Message><Condition>If-None-Match</Condition></Error>")
    with _patched(_Capture(412, body)), pytest.raises(SystemExit) as e:
        s3lib.ui.put_main(["--create-only", "bucket", "key", str(path)])
    assert e.value.code == 1
    assert capsys.readouterr().err.startswith("412 Precondition Failed - Precondition failed")


def test_s3put_s3_error_prints_one_line_and_exits_1(creds, tmp_path, capsys):
    path = tmp_path / "f"
    path.write_bytes(b"x")
    body = b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
    with _patched(_Capture(403, body)), pytest.raises(SystemExit) as e:
        s3lib.ui.put_main(["bucket", "key", str(path)])
    assert e.value.code == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1 and "403 Forbidden AccessDenied: Access Denied" in err
    assert AccessDenied  # the class the library raised for this


def test_s3put_directory_still_raises_ioerror(creds, tmp_path):
    with pytest.raises(IOError):
        s3lib.ui.put_main(["bucket", "key", str(tmp_path)])
