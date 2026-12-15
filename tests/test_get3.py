"""get_object3: a GetResult with the object's metadata as fields, and an outcome instead of None."""

from binascii import b2a_base64
from datetime import datetime, timezone
from hashlib import sha256
from unittest import mock

import pytest

import s3lib
from s3lib import Checksum, Connection, GetOutcome, GetResult, S3ByteStream

BUCKET = "s3libtestbucket"
RAW = b"caf\xc3\xa9 \xe2\x82\xac\r\nline two\r\n"


def _b64(d: bytes) -> str:
    return b2a_base64(d).strip().decode("ascii")


HEADERS = {
    "x-amz-id-2": "zzz",
    "x-amz-request-id": "RID",
    "Date": "Wed, 10 Dec 2026 10:00:00 GMT",
    "Last-Modified": "Tue, 09 Dec 2026 09:00:00 GMT",
    "ETag": '"b1d1ee6db4a7a9c3150ed9c41ed4c891"',
    "x-amz-checksum-sha256": _b64(sha256(RAW).digest()),
    "x-amz-checksum-type": "FULL_OBJECT",
    "x-amz-meta-owner": "andrew",
    "x-amz-meta-run": "17",
    "x-amz-version-id": "v3",
    "Content-Type": "text/plain; charset=utf-8",
    "Content-Length": str(len(RAW)),
    "Server": "AmazonS3",
}


def _conn(body: bytes | None, headers: dict[str, str], status: int = 200) -> Connection:
    conn = Connection("someaccess", b"somesecret")
    seen = {}

    def fake(bucket, key, if_match=None, if_none_match=None, byte_range=None, extra_headers=None):
        seen.update(bucket=bucket, key=key, if_match=if_match, if_none_match=if_none_match, byte_range=byte_range)
        if body is None:
            return (None, dict(headers), status)
        resp = mock.Mock()
        half = len(body) // 2
        resp.read.side_effect = [body[:half], body[half:], b""]
        return (resp, dict(headers), status)

    conn._s3_get_response = fake
    conn._disconnect = mock.Mock()
    conn.seen = seen  # type: ignore[attr-defined]
    return conn


def test_fields_are_lifted_from_the_headers():
    r = _conn(RAW, HEADERS).get_object3("b", "k", into=bytes)
    assert isinstance(r, GetResult)
    assert r.body == RAW
    assert r.outcome is GetOutcome.DOWNLOADED and r.downloaded
    assert r.etag == "b1d1ee6db4a7a9c3150ed9c41ed4c891"  # unquoted
    assert r.version_id == "v3"
    assert r.size == len(RAW)
    assert r.content_type == "text/plain; charset=utf-8" and r.charset == "utf-8"
    assert r.last_modified == datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc)
    assert r.storage_class == "STANDARD"
    assert r.metadata == {"owner": "andrew", "run": "17"}
    assert r.checksum == Checksum("SHA256", _b64(sha256(RAW).digest()), "FULL_OBJECT")
    assert r.verified is True
    assert r.request_id == "RID"
    assert r.headers["Server"] == "AmazonS3"  # the raw headers are still there


def test_into_str_uses_the_stored_charset():
    r = _conn(RAW, HEADERS).get_object3("b", "k", into=str)
    assert r.body == RAW.decode("utf-8") and r.charset == "utf-8"


def test_into_path_returns_the_byte_count_and_writes_the_file(tmp_path):
    target = tmp_path / "out"
    r = _conn(RAW, HEADERS).get_object3("b", "k", into=target)
    assert r.body == len(RAW) and target.read_bytes() == RAW and r.verified


def test_stream_form_is_not_verified_up_front_but_verifies_itself():
    bad = dict(HEADERS, **{"x-amz-checksum-sha256": _b64(sha256(b"other").digest())})
    r = _conn(RAW, bad).get_object3("b", "k")
    assert isinstance(r.body, S3ByteStream) and r.verified is False
    with pytest.raises(s3lib.ChecksumMismatch):
        with r.body:
            while r.body.read(1 << 20):  # the fake serves two chunks, then b""
                pass


def test_verified_is_false_when_there_is_nothing_to_check():
    plain = {k: v for k, v in HEADERS.items() if not k.startswith("x-amz-checksum")}
    r = _conn(RAW, plain).get_object3("b", "k", into=bytes)
    assert r.checksum is None and r.verified is False
    r = _conn(RAW, HEADERS).get_object3("b", "k", into=bytes, verify=False)
    assert r.checksum is not None and r.verified is False


def test_if_none_match_matched_is_unchanged_with_the_etag_still_known():
    conn = _conn(None, {"ETag": '"e1"', "Last-Modified": HEADERS["Last-Modified"]}, status=304)
    r = conn.get_object3("b", "k", if_none_match="e1", into=bytes)
    assert r.outcome is GetOutcome.UNCHANGED and not r.downloaded
    assert r.body is None and r.etag == "e1" and r.size is None
    assert conn.seen["if_none_match"] == "e1"


def test_if_match_failed_is_changed():
    r = _conn(None, {"Content-Type": "application/xml"}, status=412).get_object3("b", "k", if_match="old")
    assert r.outcome is GetOutcome.CHANGED and r.body is None and r.etag is None


def test_defaults_when_s3_omits_headers():
    r = _conn(b"xy", {"Content-Length": "2"}).get_object3("b", "k", into=bytes)
    assert (r.etag, r.version_id, r.content_type, r.charset, r.last_modified) == (None, None, None, None, None)
    assert (r.storage_class, r.metadata, r.checksum, r.request_id) == ("STANDARD", {}, None, None)


def test_bad_into_and_charset_are_rejected_like_get_object2():
    conn = _conn(RAW, HEADERS)
    with pytest.raises(TypeError):
        conn.get_object3("b", "k", into=42)  # type: ignore[call-overload]
    with pytest.raises(ValueError, match="charset="):
        conn.get_object3("b", "k", into=bytes, charset="utf-8")


def test_s3_get_object3_round_trip():
    from s3lib.ui import load_creds

    access_id, secret_key = load_creds(None)
    key = "test_get3_round_trip"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            conn.put_object(
                BUCKET, key, RAW,
                {"Content-Type": "text/plain; charset=utf-8", "x-amz-meta-owner": "andrew"},
            )
            r = conn.get_object3(BUCKET, key, into=str)
            assert r.body == RAW.decode("utf-8")
            assert r.downloaded and r.size == len(RAW)
            assert r.content_type == "text/plain; charset=utf-8" and r.charset == "utf-8"
            assert r.metadata == {"owner": "andrew"}
            assert r.checksum and r.checksum.algorithm == "SHA256" and r.verified
            assert r.last_modified and r.last_modified.tzinfo is not None
            assert r.request_id

            unchanged = conn.get_object3(BUCKET, key, if_none_match=r.etag, into=bytes)
            assert unchanged.outcome is GetOutcome.UNCHANGED and unchanged.body is None
            assert unchanged.etag == r.etag

            changed = conn.get_object3(BUCKET, key, if_match="stale", into=bytes)
            assert changed.outcome is GetOutcome.CHANGED and changed.body is None

            part = conn.get_object3(BUCKET, key, byte_range=(0, 3), into=bytes)
            assert part.body == RAW[:4] and part.size == 4
            assert part.checksum is None and part.verified is False  # ranges carry no checksum
        finally:
            conn.delete_object(BUCKET, key)
