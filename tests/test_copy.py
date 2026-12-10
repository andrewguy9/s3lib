"""copy_object: the headers argument decides the metadata directive.

None keeps the source's metadata (COPY). A dict, even an empty one, replaces
it (REPLACE) with exactly the headers given.
"""

from unittest import mock

import pytest

import s3lib
from s3lib import Connection

BUCKET = "s3libtestbucket"


def _capture_copy(headers):
    conn = Connection("someaccess", b"somesecret")
    captured = {}

    def fake_request(method, bucket, key, args, req_headers, content, **kw):
        captured.update(method=method, bucket=bucket, key=key, headers=dict(req_headers))
        resp = mock.Mock()
        resp.status = 200
        resp.getheaders.return_value = [("ETag", '"abc"')]
        resp.read.return_value = b""
        return resp

    conn._s3_request = fake_request
    status, resp_headers = conn.copy_object("src", "a.txt", "dst", "b.txt", headers)
    assert (status, resp_headers) == (200, [("ETag", '"abc"')])
    return captured


def test_no_headers_copies_metadata():
    c = _capture_copy(None)
    assert c["method"] == "PUT"
    assert (c["bucket"], c["key"]) == ("dst", "b.txt")
    assert c["headers"]["x-amz-copy-source"] == "/src/a.txt"
    assert c["headers"]["x-amz-metadata-directive"] == "COPY"
    assert set(c["headers"]) == {"x-amz-copy-source", "x-amz-metadata-directive"}


def test_empty_dict_replaces_metadata_with_nothing():
    c = _capture_copy({})
    assert c["headers"]["x-amz-metadata-directive"] == "REPLACE"
    assert set(c["headers"]) == {"x-amz-copy-source", "x-amz-metadata-directive"}


def test_headers_replace_metadata_with_exactly_those():
    given = {"Content-Type": "text/csv; charset=utf-8", "x-amz-meta-owner": "me"}
    c = _capture_copy(given)
    assert c["headers"]["x-amz-metadata-directive"] == "REPLACE"
    for k, v in given.items():
        assert c["headers"][k] == v
    assert given == {"Content-Type": "text/csv; charset=utf-8", "x-amz-meta-owner": "me"}  # not mutated


# --- conditions ----------------------------------------------------------------


def _capture_copy_kw(status=200, **kw):
    conn = Connection("someaccess", b"somesecret")
    captured = {}

    def fake_request(method, bucket, key, args, req_headers, content, **_):
        captured["headers"] = dict(req_headers)
        resp = mock.Mock()
        resp.status = status
        resp.getheaders.return_value = []
        resp.read.return_value = b""
        return resp

    conn._s3_request = fake_request
    result = conn.copy_object("src", "a", "dst", "b", **kw)
    return captured["headers"], result


def test_conditions_become_the_right_headers():
    h, _ = _capture_copy_kw(src_if_match="s1", src_if_none_match="s2", if_none_match=True, if_match="d1")
    assert h["x-amz-copy-source-if-match"] == '"s1"'
    assert h["x-amz-copy-source-if-none-match"] == '"s2"'
    assert h["If-None-Match"] == "*"
    assert h["If-Match"] == '"d1"'
    assert h["x-amz-metadata-directive"] == "COPY"  # conditions do not change the directive


def test_no_conditions_sends_no_condition_headers():
    h, _ = _capture_copy_kw()
    assert set(h) == {"x-amz-copy-source", "x-amz-metadata-directive"}


def test_failed_condition_raises_precondition_failed_naming_the_conditions():
    with pytest.raises(s3lib.PreconditionFailed, match="src_if_match='s1'.*if_match='d1'"):
        _capture_copy_kw(status=412, src_if_match="s1", if_match="d1")


def test_missing_destination_with_if_match_raises():
    with pytest.raises(ValueError):
        _capture_copy_kw(status=404, if_match="d1")


# --- against S3 ----------------------------------------------------------------


def _creds():
    try:
        from s3lib.ui import load_creds

        return load_creds(None)
    except Exception:
        pytest.skip("No AWS credentials available")


def _content_type(conn, key):
    return dict(conn.head_object(BUCKET, key)).get("Content-Type")


@pytest.mark.parametrize(
    "headers, expected",
    [
        (None, "text/plain; charset=utf-8"),
        ({}, "binary/octet-stream"),
        ({"Content-Type": "text/csv; charset=utf-8"}, "text/csv; charset=utf-8"),
    ],
    ids=["copy", "replace-with-nothing", "replace"],
)
def test_s3_copy_metadata_directive(headers, expected):
    access_id, secret_key = _creds()
    src, dst = "test_copy_src", "test_copy_dst"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            conn.put_object2(BUCKET, src, "a,b\r\n1,2\r\n", charset="utf-8")
            assert _content_type(conn, src) == "text/plain; charset=utf-8"
            status, _ = conn.copy_object(BUCKET, src, BUCKET, dst, headers)
            assert status == 200
            assert _content_type(conn, dst) == expected
            assert conn.get_object2(BUCKET, dst, into=bytes)[0] == b"a,b\r\n1,2\r\n"
        finally:
            conn.delete_object(BUCKET, src)
            conn.delete_object(BUCKET, dst)


def test_s3_conditional_copy():
    access_id, secret_key = _creds()
    src, dst = "test_ccopy_src", "test_ccopy_dst"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            r = conn.put_object2(BUCKET, src, b"v1")
            assert r
            src_etag = r["etag"]
            conn.delete_object(BUCKET, dst)

            # Source conditions
            with pytest.raises(s3lib.PreconditionFailed):
                conn.copy_object(BUCKET, src, BUCKET, dst, src_if_match="0" * 32)
            with pytest.raises(s3lib.PreconditionFailed):
                conn.copy_object(BUCKET, src, BUCKET, dst, src_if_none_match=src_etag)
            assert conn.copy_object(BUCKET, src, BUCKET, dst, src_if_match=src_etag)[0] == 200
            assert conn.get_object2(BUCKET, dst, into=bytes)[0] == b"v1"

            # Destination conditions: dst exists now
            with pytest.raises(s3lib.PreconditionFailed):
                conn.copy_object(BUCKET, src, BUCKET, dst, if_none_match=True)
            dst_etag = dict(conn.head_object(BUCKET, dst))["ETag"].strip('"')
            with pytest.raises(s3lib.PreconditionFailed):
                conn.copy_object(BUCKET, src, BUCKET, dst, if_match="0" * 32)
            assert conn.copy_object(BUCKET, src, BUCKET, dst, if_match=dst_etag)[0] == 200

            conn.delete_object(BUCKET, dst)
            with pytest.raises(s3lib.NoSuchKey):
                conn.copy_object(BUCKET, src, BUCKET, dst, if_match=dst_etag)
            assert conn.copy_object(BUCKET, src, BUCKET, dst, if_none_match=True)[0] == 200
        finally:
            conn.delete_object(BUCKET, src)
            conn.delete_object(BUCKET, dst)


# --- copy_object2 ------------------------------------------------------------------

COPY_RESULT = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n<CopyObjectResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
    b"<LastModified>2026-12-10T00:49:47.000Z</LastModified>"
    b'<ETag>"5d41402abc4b2a76b9719d911017c592"</ETag>'
    b"<ChecksumSHA256>LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=</ChecksumSHA256>"
    b"<ChecksumType>FULL_OBJECT</ChecksumType></CopyObjectResult>"
)


def _capture_copy2(status=200, body=COPY_RESULT, resp_headers=(), **kwargs):
    conn = Connection("someaccess", b"somesecret")
    captured = {}

    def fake_request(method, bucket, key, args, req_headers, content, **kw):
        captured.update(method=method, bucket=bucket, key=key, headers=dict(req_headers))
        resp = mock.Mock()
        resp.status = status
        resp.reason = "OK" if status == 200 else "Precondition Failed"
        resp.getheaders.return_value = list(resp_headers)
        resp.read.return_value = body
        return resp

    conn._s3_request = fake_request
    result = conn.copy_object2("src", "a.txt", "dst", "b.txt", **kwargs)
    return captured, result


def test_copy_object2_returns_a_put_result_from_the_body():
    captured, result = _capture_copy2(resp_headers=[("x-amz-version-id", "v3")])
    assert captured["headers"]["x-amz-metadata-directive"] == "COPY"
    assert result == {
        "etag": "5d41402abc4b2a76b9719d911017c592",
        "version_id": "v3",
        "checksum": "LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=",
    }


def test_copy_object2_without_checksum_or_version():
    body = b'<CopyObjectResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ETag>"e"</ETag></CopyObjectResult>'
    _, result = _capture_copy2(body=body)
    assert result == {"etag": "e", "version_id": None, "checksum": None}


@pytest.mark.parametrize("kwargs, expected", [
    ({"content_type": "audio/mpeg"}, "audio/mpeg"),
    ({"charset": "utf-8"}, "text/plain; charset=utf-8"),
    ({"content_type": "text/csv", "charset": "utf-8"}, "text/csv; charset=utf-8"),
    ({"content_type": "text/csv; charset=UTF-8", "charset": "utf-8"}, "text/csv; charset=UTF-8"),
])
def test_copy_object2_content_type_replaces_metadata(kwargs, expected):
    captured, _ = _capture_copy2(**kwargs)
    assert captured["headers"]["x-amz-metadata-directive"] == "REPLACE"
    assert captured["headers"]["Content-Type"] == expected


def test_copy_object2_metadata_replaces_and_is_sent_lowercase():
    captured, _ = _capture_copy2(metadata={"Owner": "andrew"})
    assert captured["headers"]["x-amz-metadata-directive"] == "REPLACE"
    assert captured["headers"]["x-amz-meta-owner"] == "andrew"
    assert "Content-Type" not in captured["headers"]  # metadata alone: no Content-Type on the copy


def test_copy_object2_metadata_with_content_type_sends_both():
    captured, _ = _capture_copy2(content_type="text/csv", metadata={"run": "17"})
    assert captured["headers"]["Content-Type"] == "text/csv"
    assert captured["headers"]["x-amz-meta-run"] == "17"


def test_copy_object2_empty_metadata_still_replaces():
    captured, _ = _capture_copy2(metadata={})
    assert captured["headers"]["x-amz-metadata-directive"] == "REPLACE"
    assert not [h for h in captured["headers"] if h.startswith("x-amz-meta-")]


def test_copy_object2_bad_metadata_is_refused_before_the_request():
    with pytest.raises(ValueError, match="printable ASCII"):
        _capture_copy2(metadata={"city": "Zürich"})


def test_copy_object2_charset_disagreeing_with_content_type_raises():
    with pytest.raises(ValueError, match="disagrees"):
        _capture_copy2(content_type="text/csv; charset=latin-1", charset="utf-8")


def test_copy_object2_failed_condition_returns_none():
    body = b"<Error><Code>PreconditionFailed</Code><Condition>If-Match</Condition></Error>"
    captured, result = _capture_copy2(status=412, body=body, if_match="abc", src_if_match="s")
    assert result is None
    assert captured["headers"]["If-Match"] == '"abc"'
    assert captured["headers"]["x-amz-copy-source-if-match"] == '"s"'


def test_s3_copy_object2_round_trip():
    access_id, secret_key = _creds()
    src, dst = "test_copy2_src", "test_copy2_dst"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            put = conn.put_object2(BUCKET, src, b"hello", content_type="text/plain")
            assert put
            r = conn.copy_object2(BUCKET, src, BUCKET, dst)
            assert r and r["etag"] == put["etag"] and r["checksum"] == put["checksum"]
            assert dict(conn.head_object(BUCKET, dst))["Content-Type"] == "text/plain"
            r = conn.copy_object2(BUCKET, src, BUCKET, dst, content_type="text/csv", charset="utf-8")
            assert r and r["etag"] == put["etag"]
            assert dict(conn.head_object(BUCKET, dst))["Content-Type"] == "text/csv; charset=utf-8"
            r = conn.copy_object2(BUCKET, src, BUCKET, dst, content_type="text/csv", metadata={"Owner": "andrew"})
            assert r
            got = conn.get_object3(BUCKET, dst, into=bytes)
            assert got.metadata == {"owner": "andrew"} and got.content_type == "text/csv"
            assert conn.copy_object2(BUCKET, src, BUCKET, dst, src_if_match="stale") is None
            assert conn.copy_object2(BUCKET, src, BUCKET, dst, if_none_match=True) is None
        finally:
            conn.delete_object(BUCKET, src)
            conn.delete_object(BUCKET, dst)
