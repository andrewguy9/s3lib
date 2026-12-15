"""sha256_hint on a stream: signs the request and, by default, records the checksum S3 verifies."""

import io
from binascii import b2a_base64
from hashlib import sha256

import pytest

import s3lib
from test_content_matrix import _capture

BUCKET = "s3libtestbucket"
BODY = b"hello sha"
DIGEST = sha256(BODY).digest()
B64 = b2a_base64(DIGEST).strip().decode("ascii")


def test_stream_with_hint_is_signed_and_carries_the_checksum_header():
    headers, body = _capture(lambda c: c.put_object2("b", "k", io.BytesIO(BODY), sha256_hint=DIGEST))
    assert body == BODY
    assert headers["x-amz-content-sha256"] == DIGEST.hex()  # signed payload, not UNSIGNED-PAYLOAD
    assert headers["x-amz-checksum-sha256"] == B64
    assert headers["x-amz-checksum-algorithm"] == "SHA256"


def test_stream_without_hint_is_unsigned_and_carries_no_checksum():
    headers, _ = _capture(lambda c: c.put_object2("b", "k", io.BytesIO(BODY)))
    assert headers["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD"
    assert not [h for h in headers if h.startswith("x-amz-checksum-")]


def test_explicit_other_algorithm_is_respected_with_a_hint():
    headers, _ = _capture(lambda c: c.put_object2("b", "k", BODY, sha256_hint=DIGEST, checksum_algorithm="SHA1"))
    assert headers["x-amz-content-sha256"] == DIGEST.hex()
    assert "x-amz-checksum-sha1" in headers and "x-amz-checksum-sha256" not in headers


def test_legacy_put_object_gets_the_same_default():
    headers, _ = _capture(lambda c: c.put_object("b", "k", io.BytesIO(BODY), sha256_hint=DIGEST))
    assert headers["x-amz-checksum-sha256"] == B64


def test_s3_wrong_hint_is_refused_and_right_hint_is_recorded():
    from s3lib.ui import load_creds

    access_id, secret_key = load_creds(None)
    key = "test_sha256_hint"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            with pytest.raises(s3lib.Sha256Mismatch) as info:
                conn.put_object2(BUCKET, key, io.BytesIO(BODY), sha256_hint=sha256(b"other").digest())
            assert info.value.status == 400 and info.value.code == "XAmzContentSHA256Mismatch"
            assert isinstance(info.value, s3lib.BodyMismatch) and isinstance(info.value, ValueError)
            with pytest.raises(s3lib.NotFound):
                conn.head_object(BUCKET, key)

            r = conn.put_object2(BUCKET, key, io.BytesIO(BODY), sha256_hint=DIGEST)
            assert r is not None and r["checksum"] == B64
            got = conn.get_object3(BUCKET, key, into=bytes)
            assert got.body == BODY
            assert got.checksum is not None and got.checksum.algorithm == "SHA256" and got.checksum.value == B64
            assert got.verified
        finally:
            conn.delete_object(BUCKET, key)
