"""S3Error hierarchy raised for failed requests."""

from unittest import mock

import pytest

import s3lib
from s3lib import Connection
from s3lib.errors import precondition_failed_from_response, request_ids, s3_error_from_response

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
    assert (e.code, e.message, e.request_id, e.extended_request_id) == (None, None, None, None)


IDS = [("x-amz-request-id", "K1GAZ30JB41M28NQ"), ("x-amz-id-2", "QOL1NY4L9Yi7Kjzg/2amCDg4OxeKMkm0")]


def test_request_ids_reads_both_headers_case_insensitively():
    assert request_ids(IDS) == ("K1GAZ30JB41M28NQ", "QOL1NY4L9Yi7Kjzg/2amCDg4OxeKMkm0")
    assert request_ids({"X-Amz-Request-Id": "a", "X-Amz-Id-2": "b"}) == ("a", "b")
    assert request_ids([("Server", "AmazonS3")]) == (None, None)


def test_head_404_takes_request_ids_from_the_headers():
    """HEAD failures have no body, but S3 still sends the ids as headers."""
    e = s3_error_from_response(_resp(404, "Not Found", headers=IDS), b"")
    assert e.request_id == "K1GAZ30JB41M28NQ"
    assert e.extended_request_id == "QOL1NY4L9Yi7Kjzg/2amCDg4OxeKMkm0"
    first_line = str(e).splitlines()[0]
    assert first_line.endswith(
        "(request id K1GAZ30JB41M28NQ, x-amz-id-2 QOL1NY4L9Yi7Kjzg/2amCDg4OxeKMkm0)"
    )


def test_body_request_id_wins_over_header_and_extended_id_always_comes_from_header():
    headers = [("x-amz-request-id", "HEADERID"), ("x-amz-id-2", "EXT")]
    e = s3_error_from_response(_resp(404, "Not Found", NOSUCHKEY, headers), NOSUCHKEY)
    assert (e.request_id, e.extended_request_id) == ("RFDS4H74Z3RGQGFC", "EXT")


PRECONDITION = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>PreconditionFailed</Code>'
    b"<Message>At least one of the pre-conditions you specified did not hold</Message>"
    b"<Condition>If-Match</Condition><RequestId>K1GBKSTT1PRYNY4E</RequestId>"
    b"<HostId>jcRE68ZJ</HostId></Error>"
)


def test_precondition_failed_carries_condition_and_request_ids():
    headers = [("x-amz-request-id", "K1GBKSTT1PRYNY4E"), ("x-amz-id-2", "jcRE68ZJ")]
    resp = _resp(412, "Precondition Failed", PRECONDITION, headers)
    e = precondition_failed_from_response(
        resp, PRECONDITION, "Precondition failed: ETag of 'k' no longer matches 'abc'"
    )
    assert type(e) is s3lib.PreconditionFailed
    assert isinstance(e, s3lib.S3Error) and isinstance(e, ValueError)
    assert (e.status, e.reason, e.code, e.condition) == (412, "Precondition Failed", "PreconditionFailed", "If-Match")
    assert e.what == "Precondition failed: ETag of 'k' no longer matches 'abc'"
    assert e.message == "At least one of the pre-conditions you specified did not hold"
    assert (e.request_id, e.extended_request_id) == ("K1GBKSTT1PRYNY4E", "jcRE68ZJ")
    assert e.body == PRECONDITION
    first, rest = str(e).split("\n", 1)
    assert first == (
        "Precondition failed: ETag of 'k' no longer matches 'abc'; S3 says If-Match did not hold "
        "(request id K1GBKSTT1PRYNY4E, x-amz-id-2 jcRE68ZJ)"
    )
    assert "<Condition>If-Match</Condition>" in rest  # the usual dump follows


def test_a_412_through_the_generic_path_is_also_a_precondition_failed():
    e = s3_error_from_response(_resp(412, "Precondition Failed", PRECONDITION), PRECONDITION)
    assert type(e) is s3lib.PreconditionFailed
    assert (e.condition, e.what) == ("If-Match", None)
    assert str(e).startswith("S3 request failed with: 412 Precondition Failed PreconditionFailed: At least one")


def test_precondition_failed_without_a_body_keeps_the_plain_message():
    e = precondition_failed_from_response(_resp(412, "Precondition Failed"), b"", "what")
    assert str(e).split("\n", 1)[0] == "what"
    assert e.code == "PreconditionFailed"
    assert (e.condition, e.message, e.request_id, e.extended_request_id) == (None, None, None, None)


def test_put_delete_copy_412s_carry_request_ids_through_the_library():
    """The body's RequestId wins; x-amz-id-2 only exists as a header."""
    headers = [("x-amz-request-id", "RID"), ("x-amz-id-2", "XID")]

    def run(call):
        with Connection("a", b"s") as c:
            c._entered = True
            resp = _resp(412, "Precondition Failed", PRECONDITION, headers)
            with mock.patch.object(c, "_s3_request", return_value=resp):
                with pytest.raises(s3lib.PreconditionFailed) as info:
                    call(c)
        return info.value

    for e in (
        run(lambda c: c.put_object(BUCKET, "k", b"x", if_match="abc")),
        run(lambda c: c.delete_object(BUCKET, "k", if_match="abc")),
        run(lambda c: c.copy_object(BUCKET, "s", BUCKET, "d", if_match="abc")),
    ):
        assert (e.request_id, e.extended_request_id, e.condition) == ("K1GBKSTT1PRYNY4E", "XID", "If-Match")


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
