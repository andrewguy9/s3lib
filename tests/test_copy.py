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
