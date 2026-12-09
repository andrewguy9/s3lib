"""delete_object and delete_objects."""

from unittest import mock

import pytest

import s3lib
from s3lib import Connection, _parse_delete_bulk_response

BUCKET = "s3libtestbucket"
NS = "http://s3.amazonaws.com/doc/2006-03-01/"


def _bulk_response(*entries: str) -> bytes:
    body = "".join(entries)
    return f'<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="{NS}">{body}</DeleteResult>'.encode()


def _deleted(key: str) -> str:
    return f"<Deleted><Key>{key}</Key></Deleted>"


def _error(key: str, code: str, message: str) -> str:
    return f"<Error><Key>{key}</Key><Code>{code}</Code><Message>{message}</Message></Error>"


# --- parser ---------------------------------------------------------------------


def test_parse_yields_key_and_tag():
    xml = _bulk_response(_deleted("a"), _error("b", "AccessDenied", "Access Denied"), _deleted("c"))
    assert list(_parse_delete_bulk_response(xml)) == [("a", "Deleted"), ("b", "Error"), ("c", "Deleted")]


def test_parse_quiet_response_is_empty():
    assert list(_parse_delete_bulk_response(_bulk_response())) == []


# --- delete_object --------------------------------------------------------------


def _conn_with_fake_request(status=204, body=b"", headers=()):
    conn = Connection("someaccess", b"somesecret")
    calls = []

    def fake_request(method, bucket, key, args, req_headers, content, **kw):
        calls.append(dict(method=method, bucket=bucket, key=key, args=dict(args), content=content))
        resp = mock.Mock()
        resp.status = status
        resp.getheaders.return_value = list(headers)
        resp.read.return_value = body
        return resp

    conn._s3_request = fake_request
    return conn, calls


def test_delete_object_sends_delete_and_returns_status_and_headers():
    conn, calls = _conn_with_fake_request(headers=[("x-amz-request-id", "r1")])
    assert conn.delete_object("b", "k") == (204, [("x-amz-request-id", "r1")])
    assert calls == [dict(method="DELETE", bucket="b", key="k", args={}, content=b"")]


def test_delete_object_raises_on_unexpected_status():
    conn, _ = _conn_with_fake_request(status=403)
    with pytest.raises(ValueError):
        conn.delete_object("b", "k")


# --- delete_objects -------------------------------------------------------------


def test_delete_objects_is_lazy_and_batches_keys():
    conn, calls = _conn_with_fake_request(status=200, body=_bulk_response(_deleted("k")))
    gen = conn.delete_objects("b", ["k1", "k2", "k3", "k4", "k5"], batch_size=2)
    assert calls == []  # nothing sent until iterated
    results = list(gen)
    assert len(calls) == 3
    assert [c["method"] for c in calls] == ["POST"] * 3
    assert all(c["args"] == {"delete": None} and c["key"] is None for c in calls)
    assert b"<Key>k1</Key>" in calls[0]["content"] and b"<Key>k2</Key>" in calls[0]["content"]
    assert b"<Key>k5</Key>" in calls[2]["content"] and b"<Key>k4</Key>" not in calls[2]["content"]
    assert results == [("k", "Deleted")] * 3


def test_delete_objects_quiet_flag_is_sent():
    conn, calls = _conn_with_fake_request(status=200, body=_bulk_response())
    assert list(conn.delete_objects("b", ["k"], quiet=True)) == []
    assert b"<Quiet>true</Quiet>" in calls[0]["content"]
    conn, calls = _conn_with_fake_request(status=200, body=_bulk_response())
    list(conn.delete_objects("b", ["k"]))
    assert b"Quiet" not in calls[0]["content"]


def test_delete_objects_failed_batch_raises_after_earlier_batches():
    conn = Connection("someaccess", b"somesecret")
    statuses = iter([200, 400])

    def fake_request(method, bucket, key, args, req_headers, content, **kw):
        resp = mock.Mock()
        resp.status = next(statuses)
        resp.getheaders.return_value = []
        resp.read.return_value = _bulk_response(_deleted("k1"))
        return resp

    conn._s3_request = fake_request
    gen = conn.delete_objects("b", ["k1", "k2"], batch_size=1)
    assert next(gen) == ("k1", "Deleted")
    with pytest.raises(ValueError):
        next(gen)


# --- against S3 -----------------------------------------------------------------


def _creds():
    try:
        from s3lib.ui import load_creds

        return load_creds(None)
    except Exception:
        pytest.skip("No AWS credentials available")


def test_s3_delete_is_idempotent():
    access_id, secret_key = _creds()
    with s3lib.Connection(access_id, secret_key) as conn:
        conn.put_object2(BUCKET, "test_delete_a", b"a")
        assert conn.delete_object(BUCKET, "test_delete_a")[0] == 204
        assert conn.delete_object(BUCKET, "test_delete_a")[0] == 204  # already gone
        conn.put_object2(BUCKET, "test_delete_b", b"b")
        results = set(conn.delete_objects(BUCKET, ["test_delete_b", "test_delete_never"]))
        # S3 does not promise the order of entries in the response.
        assert results == {("test_delete_b", "Deleted"), ("test_delete_never", "Deleted")}
        assert list(conn.delete_objects(BUCKET, ["test_delete_never"], quiet=True)) == []
