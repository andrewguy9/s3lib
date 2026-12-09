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
            with pytest.raises(ValueError, match="NoSuchKey"):
                conn.copy_object(BUCKET, src, BUCKET, dst, if_match=dst_etag)
            assert conn.copy_object(BUCKET, src, BUCKET, dst, if_none_match=True)[0] == 200
        finally:
            conn.delete_object(BUCKET, src)
            conn.delete_object(BUCKET, dst)
