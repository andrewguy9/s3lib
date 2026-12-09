"""S3Error hierarchy raised for failed requests."""

from unittest import mock

import pytest

import s3lib
from s3lib import Connection
from s3lib.errors import s3_error_from_response

BUCKET = "s3libtestbucket"


def _resp(status, reason, body=b"", headers=()):
    resp = mock.Mock()
    resp.status = status
    resp.reason = reason
    resp.read.return_value = body
    resp.getheaders.return_value = list(headers)
    return resp


NOSUCHKEY = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>NoSuchKey</Code>'
    b"<Message>The specified key does not exist.</Message><Key>missing</Key>"
    b"<RequestId>RFDS4H74Z3RGQGFC</RequestId><HostId>abc</HostId></Error>"
)


def test_nosuchkey_is_parsed_into_fields():
    resp = _resp(404, "Not Found", NOSUCHKEY, [("x-amz-request-id", "RFDS4H74Z3RGQGFC")])
    e = s3_error_from_response(resp, NOSUCHKEY)
    assert type(e) is s3lib.NoSuchKey
    assert isinstance(e, s3lib.NotFound) and isinstance(e, s3lib.S3Error) and isinstance(e, ValueError)
    assert (e.status, e.reason, e.code) == (404, "Not Found", "NoSuchKey")
    assert e.message == "The specified key does not exist."
    assert e.request_id == "RFDS4H74Z3RGQGFC"
    assert e.headers == {"x-amz-request-id": "RFDS4H74Z3RGQGFC"}
    assert e.body == NOSUCHKEY


def test_str_keeps_the_old_prefix_and_dump_with_a_summary_first():
    e = s3_error_from_response(_resp(404, "Not Found", NOSUCHKEY, [("Server", "AmazonS3")]), NOSUCHKEY)
    text = str(e)
    assert text.startswith("S3 request failed with: 404 Not Found NoSuchKey: The specified key does not exist.")
    assert "Server: AmazonS3" in text
    assert "<Code>NoSuchKey</Code>" in text


@pytest.mark.parametrize(
    "status, code, cls",
    [
        (404, "NoSuchBucket", s3lib.NoSuchBucket),
        (403, "AccessDenied", s3lib.AccessDenied),
        (400, "InvalidArgument", s3lib.S3Error),
        (503, "SlowDown", s3lib.S3Error),
    ],
)
def test_class_is_chosen_by_s3_code(status, code, cls):
    body = f"<Error><Code>{code}</Code><Message>m</Message></Error>".encode()
    e = s3_error_from_response(_resp(status, "x", body), body)
    assert type(e) is cls
    assert e.code == code


def test_head_404_has_no_body_and_raises_notfound():
    e = s3_error_from_response(_resp(404, "Not Found"), b"")
    assert type(e) is s3lib.NotFound
    assert (e.code, e.message, e.request_id) == (None, None, None)


def test_unparseable_body_falls_back_to_status():
    e = s3_error_from_response(_resp(403, "Forbidden", b"<html>nope"), b"<html>nope")
    assert type(e) is s3lib.AccessDenied
    assert e.code is None
    e = s3_error_from_response(_resp(500, "Internal Server Error", b"not xml"), b"not xml")
    assert type(e) is s3lib.S3Error


def test_get_object2_raises_nosuchkey_through_the_library():
    conn = Connection("someaccess", b"somesecret")
    conn._s3_request = lambda *a, **kw: _resp(404, "Not Found", NOSUCHKEY)
    with pytest.raises(s3lib.NoSuchKey) as e:
        conn.get_object2("b", "missing")
    assert e.value.code == "NoSuchKey"
    with pytest.raises(ValueError):  # the old contract still holds
        conn.get_object2("b", "missing")


# --- against S3 -----------------------------------------------------------------


def _creds():
    try:
        from s3lib.ui import load_creds

        return load_creds(None)
    except Exception:
        pytest.skip("No AWS credentials available")


def test_s3_missing_key_bucket_and_head():
    access_id, secret_key = _creds()
    with s3lib.Connection(access_id, secret_key) as conn:
        with pytest.raises(s3lib.NoSuchKey) as e:
            conn.get_object2(BUCKET, "test_errors_never_existed")
        assert e.value.request_id
        assert conn.is_ready()  # the failed response was consumed
        with pytest.raises(s3lib.NoSuchBucket):
            conn.get_object2("s3libtestbucket-no-such-bucket-zzz", "k")
        with pytest.raises(s3lib.NotFound) as e:
            conn.head_object(BUCKET, "test_errors_never_existed")
        assert type(e.value) is s3lib.NotFound  # HEAD carries no body to say which
