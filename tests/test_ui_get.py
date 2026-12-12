"""s3get on top of get_object2(into=, verify=)."""

from binascii import b2a_base64
from hashlib import sha256
from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection

RAW = b"hello, world\r\n" * 100


def _b64(d: bytes) -> str:
    return b2a_base64(d).strip().decode("ascii")


GOOD = {"Content-Length": str(len(RAW)), "x-amz-checksum-sha256": _b64(sha256(RAW).digest()), "ETag": '"e1"'}
BAD = dict(GOOD, **{"x-amz-checksum-sha256": _b64(sha256(b"other").digest())})


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


def _serve(body: bytes | None, headers: dict[str, str]):
    """Patch every Connection's GET to hand back body (in two chunks) and headers."""
    def fake(self, *a, **kw):
        if body is None:
            return (None, dict(headers))
        resp = mock.Mock()
        half = len(body) // 2
        resp.read.side_effect = [body[:half], body[half:], b""]
        return (resp, dict(headers))
    return mock.patch.object(Connection, "_s3_get_request", fake)


def test_s3get_writes_the_body_to_stdout(creds, capsysbinary):
    with _serve(RAW, GOOD):
        s3lib.ui.get_main(["bucket", "key"])
    out, err = capsysbinary.readouterr()
    assert out == RAW and err == b""


def test_s3get_writes_the_body_to_a_file_and_prints_the_etag(creds, tmp_path, capsys):
    target = tmp_path / "out.bin"
    with _serve(RAW, GOOD):
        s3lib.ui.get_main(["bucket", "key", str(target)])
    assert target.read_bytes() == RAW
    assert capsys.readouterr() == ("e1\n", "")  # unquoted, ready for --if-match


def test_s3get_etag_file_captures_the_etag_in_stdout_mode(creds, tmp_path, capsysbinary):
    etag_path = tmp_path / "etag"
    with _serve(RAW, GOOD):
        s3lib.ui.get_main(["--etag-file", str(etag_path), "bucket", "key"])
    out, _ = capsysbinary.readouterr()
    assert out == RAW  # stdout is the body alone
    assert etag_path.read_text() == "e1\n"


def test_s3get_removes_the_file_and_exits_1_on_checksum_mismatch(creds, tmp_path, capsys):
    target = tmp_path / "out.bin"
    with _serve(RAW, BAD), pytest.raises(SystemExit) as e:
        s3lib.ui.get_main(["bucket", "key", str(target)])
    assert e.value.code == 1
    assert not target.exists()
    assert "Download failed: SHA256 checksum mismatch" in capsys.readouterr().err


def test_s3get_no_verify_checksum_skips_the_check(creds, tmp_path):
    target = tmp_path / "out.bin"
    with _serve(RAW, BAD):
        s3lib.ui.get_main(["--no-verify-checksum", "bucket", "key", str(target)])
    assert target.read_bytes() == RAW


def test_s3get_reports_a_truncated_download(creds, tmp_path, capsys):
    target = tmp_path / "out.bin"
    short = dict(GOOD, **{"Content-Length": str(len(RAW) + 5)})
    with _serve(RAW, short), pytest.raises(SystemExit) as e:
        s3lib.ui.get_main(["bucket", "key", str(target)])
    assert e.value.code == 1
    assert not target.exists()
    assert f"received {len(RAW)} of {len(RAW) + 5} bytes" in capsys.readouterr().err


def test_s3get_if_none_match_unchanged_exits_3_and_leaves_the_file_alone(creds, tmp_path, capsys):
    """The cache-refresh pattern: the script keeps using the file it has."""
    target = tmp_path / "config.json"
    target.write_bytes(b"what I already have")
    with _serve(None, {"ETag": '"e1"', "Last-Modified": "x"}), pytest.raises(SystemExit) as e:
        s3lib.ui.get_main(["--if-none-match", '"e1"', "bucket", "key", str(target)])
    assert e.value.code == 3
    assert target.read_bytes() == b"what I already have"
    assert capsys.readouterr() == ("", "Not downloaded: object unchanged\n")


def test_s3get_if_match_changed_exits_3(creds, tmp_path, capsys):
    target = tmp_path / "out"
    with _serve(None, {"Content-Type": "application/xml"}), pytest.raises(SystemExit) as e:
        s3lib.ui.get_main(["--if-match", "old", "bucket", "key", str(target)])
    assert e.value.code == 3
    assert not target.exists()
    assert capsys.readouterr() == ("", "Not downloaded: object has changed\n")


def test_s3get_etag_quotes_are_stripped_before_the_library_sees_them(creds):
    seen = {}

    def fake(self, bucket, key, **kw):
        seen.update(kw)
        return (None, {"ETag": '"e1"'})

    with mock.patch.object(Connection, "_s3_get_request", fake), pytest.raises(SystemExit) as e:
        s3lib.ui.get_main(["--if-none-match", '"e1"', "--if-match", '"e2"', "bucket", "key"])
    assert e.value.code == 3  # the fake answered 304
    assert (seen["if_none_match"], seen["if_match"]) == ("e1", "e2")


def test_s3get_missing_key_prints_one_line_and_exits_1(creds, capsys):
    from s3lib.errors import NoSuchKey

    def fake(self, *a, **kw):
        raise NoSuchKey(404, "Not Found", "NoSuchKey", "The specified key does not exist.", "RID", {}, b"")

    with mock.patch.object(Connection, "_s3_get_request", fake), pytest.raises(SystemExit) as e:
        s3lib.ui.get_main(["bucket", "key"])
    assert e.value.code == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert err.startswith("S3 request failed with: 404 Not Found NoSuchKey: The specified key does not exist.")
