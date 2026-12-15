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


def test_delete_object_if_match_sends_quoted_etag():
    conn = Connection("someaccess", b"somesecret")
    captured = {}

    def fake_request(method, bucket, key, args, headers, content, **kw):
        captured["headers"] = dict(headers)
        resp = mock.Mock()
        resp.status = 204
        resp.getheaders.return_value = []
        resp.read.return_value = b""
        return resp

    conn._s3_request = fake_request
    conn.delete_object("b", "k", if_match="abc123")
    assert captured["headers"] == {"If-Match": '"abc123"'}
    conn.delete_object("b", "k")
    assert captured["headers"] == {}


def test_delete_object_if_match_mismatch_raises_precondition_failed():
    conn, _ = _conn_with_fake_request(status=412)
    with pytest.raises(s3lib.PreconditionFailed, match="no longer matches 'abc'"):
        conn.delete_object("b", "k", if_match="abc")


def test_delete_object_if_match_missing_key_raises():
    conn, _ = _conn_with_fake_request(status=404)
    with pytest.raises(ValueError):
        conn.delete_object("b", "k", if_match="abc")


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


# --- delete_objects2 ------------------------------------------------------------


def test_outcomes_carry_error_code_and_message():
    from s3lib import DeleteOutcome, _parse_delete_bulk_outcomes

    xml = _bulk_response(_deleted("a"), _error("b", "AccessDenied", "Access Denied"))
    assert list(_parse_delete_bulk_outcomes(xml)) == [
        DeleteOutcome("a", True, None, None),
        DeleteOutcome("b", False, "AccessDenied", "Access Denied"),
    ]


def test_outcome_unpacks_and_has_named_fields():
    from s3lib import DeleteOutcome

    o = DeleteOutcome("k", False, "InternalError", "We encountered an internal error")
    key, deleted, code, message = o
    assert (key, deleted, code, message) == (o.key, o.deleted, o.code, o.message)


def test_parse_rejects_unknown_entry():
    from s3lib import _parse_delete_bulk_outcomes

    with pytest.raises(ValueError, match="Unexpected"):
        list(_parse_delete_bulk_outcomes(_bulk_response("<Other><Key>k</Key></Other>")))


def test_delete_objects2_is_lazy_and_batches_like_delete_objects():
    body = _bulk_response(_deleted("k1"), _error("k2", "AccessDenied", "Access Denied"))
    conn, calls = _conn_with_fake_request(status=200, body=body)
    gen = conn.delete_objects2("b", ["k1", "k2", "k3"], batch_size=2)
    assert calls == []
    outcomes = list(gen)
    assert len(calls) == 2
    assert [(o.key, o.deleted, o.code) for o in outcomes] == [
        ("k1", True, None), ("k2", False, "AccessDenied"),
        ("k1", True, None), ("k2", False, "AccessDenied"),
    ]


def test_delete_objects_is_built_on_delete_objects2():
    body = _bulk_response(_deleted("k1"), _error("k2", "AccessDenied", "Access Denied"))
    conn, _ = _conn_with_fake_request(status=200, body=body)
    assert list(conn.delete_objects("b", ["k1", "k2"])) == [("k1", "Deleted"), ("k2", "Error")]


def test_delete_objects2_renders_etag_per_key():
    conn, calls = _conn_with_fake_request(status=200, body=_bulk_response())
    list(conn.delete_objects2("b", ["plain", ("cond", "abc123")]))
    body = calls[0]["content"]
    assert b"<Object><Key>plain</Key></Object>" in body
    assert b'<Object><Key>cond</Key><ETag>"abc123"</ETag></Object>' in body


def test_delete_objects2_rejects_empty_etag_before_sending():
    conn, calls = _conn_with_fake_request(status=200, body=_bulk_response())
    with pytest.raises(ValueError, match="empty etag"):
        list(conn.delete_objects2("b", [("k", "")]))
    assert calls == []


def test_delete_objects2_mismatch_is_an_outcome_not_an_exception():
    body = _bulk_response(
        _error("k", "PreconditionFailed", "At least one of the pre-conditions you specified did not hold")
    )
    conn, _ = _conn_with_fake_request(status=200, body=body)
    (o,) = conn.delete_objects2("b", [("k", "stale")])
    assert (o.key, o.deleted, o.code) == ("k", False, "PreconditionFailed")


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
        conn.put_object2(BUCKET, "test_delete_c", b"c")
        outcomes = set(conn.delete_objects2(BUCKET, ["test_delete_c", "test_delete_never"]))
        assert outcomes == {
            s3lib.DeleteOutcome("test_delete_c", True, None, None),
            s3lib.DeleteOutcome("test_delete_never", True, None, None),
        }


def test_s3_conditional_delete():
    access_id, secret_key = _creds()
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            result = conn.put_object2(BUCKET, "test_cdel_a", b"hello")
            assert result
            etag = result["etag"]
            # Stale etag: kept, and the caller is told.
            with pytest.raises(s3lib.PreconditionFailed):
                conn.delete_object(BUCKET, "test_cdel_a", if_match="0" * 32)
            assert conn.get_object2(BUCKET, "test_cdel_a", into=bytes)[0] == b"hello"
            # Current etag: gone.
            assert conn.delete_object(BUCKET, "test_cdel_a", if_match=etag)[0] == 204
            # Conditional delete of a key that is no longer there is not silent.
            with pytest.raises(s3lib.NoSuchKey):
                conn.delete_object(BUCKET, "test_cdel_a", if_match=etag)

            conn.put_object2(BUCKET, "test_cdel_b", b"hello")
            conn.put_object2(BUCKET, "test_cdel_c", b"hello")
            outcomes = {
                o.key: o for o in conn.delete_objects2(
                    BUCKET, [("test_cdel_b", "0" * 32), ("test_cdel_c", etag), "test_cdel_never"]
                )
            }
            assert outcomes["test_cdel_b"].deleted is False
            assert outcomes["test_cdel_b"].code == "PreconditionFailed"
            assert outcomes["test_cdel_c"].deleted is True
            assert outcomes["test_cdel_never"].deleted is True
            assert conn.get_object2(BUCKET, "test_cdel_b", into=bytes)[0] == b"hello"
        finally:
            for k in ("test_cdel_a", "test_cdel_b", "test_cdel_c"):
                conn.delete_object(BUCKET, k)


def test_delete_xml_sends_non_ascii_keys_as_utf8():
    """S3 keys are UTF-8 on the wire; the request body must not fall back to
    us-ascii character references."""
    from s3lib import _render_delete_bulk_content

    out = _render_delete_bulk_content(["café", ("k€", "e1")], quiet=False)
    assert out == (
        b"<Delete><Object><Key>caf\xc3\xa9</Key></Object>"
        b'<Object><Key>k\xe2\x82\xac</Key><ETag>"e1"</ETag></Object></Delete>'
    )
