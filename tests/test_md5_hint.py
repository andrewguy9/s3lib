"""md5_hint on put_object and put_object2: Content-MD5 so S3 checks the body it received."""

import io
from binascii import b2a_base64
from hashlib import md5

import pytest

import s3lib
from test_content_matrix import _capture

BUCKET = "s3libtestbucket"
BODY = b"hello"
DIGEST = md5(BODY).digest()
B64 = b2a_base64(DIGEST).strip().decode("ascii")


def test_put_object_sends_the_hint_as_content_md5_and_signs_it():
    headers, body = _capture(lambda c: c.put_object("b", "k", io.BytesIO(BODY), md5_hint=DIGEST))
    assert body == BODY
    assert headers["content-md5"] == B64
    assert "content-md5" in headers["authorization"]


def test_put_object2_sends_the_hint_as_content_md5():
    headers, _ = _capture(lambda c: c.put_object2("b", "k", io.BytesIO(BODY), md5_hint=DIGEST))
    assert headers["content-md5"] == B64


def test_a_stream_without_a_hint_has_no_content_md5():
    headers, _ = _capture(lambda c: c.put_object2("b", "k", io.BytesIO(BODY)))
    assert "content-md5" not in headers


def test_bytes_get_content_md5_computed_when_no_hint_is_given():
    headers, _ = _capture(lambda c: c.put_object2("b", "k", BODY))
    assert headers["content-md5"] == B64


def test_the_hint_wins_over_the_computed_value_for_bytes():
    other = md5(b"other").digest()
    headers, _ = _capture(lambda c: c.put_object2("b", "k", BODY, md5_hint=other))
    assert headers["content-md5"] == b2a_base64(other).strip().decode("ascii")


@pytest.mark.parametrize("bad", [b"", b"short", DIGEST + b"x", DIGEST.hex(), B64])
def test_a_hint_that_is_not_a_16_byte_digest_is_refused(bad):
    with pytest.raises(ValueError, match="16-byte"):
        _capture(lambda c: c.put_object2("b", "k", BODY, md5_hint=bad))


def test_s3_rejects_a_wrong_hint_with_bad_digest_and_accepts_the_right_one():
    from s3lib.ui import load_creds

    access_id, secret_key = load_creds(None)
    key = "test_md5_hint"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            with pytest.raises(s3lib.BadDigest) as info:
                conn.put_object2(BUCKET, key, io.BytesIO(BODY), md5_hint=md5(b"other").digest())
            assert info.value.status == 400 and info.value.code == "BadDigest"
            assert isinstance(info.value, ValueError)
            with pytest.raises(s3lib.NotFound):  # HEAD 404s carry no body, so no NoSuchKey code
                conn.head_object(BUCKET, key)  # nothing was stored

            r = conn.put_object2(BUCKET, key, io.BytesIO(BODY), md5_hint=DIGEST, if_none_match=True)
            assert r is not None and r["etag"] == DIGEST.hex()
            assert conn.put_object2(BUCKET, key, io.BytesIO(BODY), md5_hint=DIGEST, if_none_match=True) is None

            status, _ = conn.put_object(BUCKET, key, io.BytesIO(BODY), md5_hint=DIGEST)
            assert status == 200
        finally:
            conn.delete_object(BUCKET, key)
