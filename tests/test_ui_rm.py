"""s3rm: bulk deletes with per-key reasons, --if-match for a single object."""

from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection

NS = "http://s3.amazonaws.com/doc/2006-03-01/"


def _bulk(*entries: str) -> bytes:
    body = "".join(entries)
    return f'<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="{NS}">{body}</DeleteResult>'.encode()


def _deleted(key):
    return f"<Deleted><Key>{key}</Key></Deleted>"


def _error(key, code, message):
    return f"<Error><Key>{key}</Key><Code>{code}</Code><Message>{message}</Message></Error>"


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


class _Capture:
    def __init__(self, status=200, body=b"", reason="OK"):
        self.status, self.body, self.reason = status, body, reason
        self.calls: list[tuple] = []

    def __call__(self, method, bucket, key, args, headers, content, **kw):
        self.calls.append((method, bucket, key, dict(args), dict(headers), content))
        resp = mock.Mock()
        resp.status, resp.reason = self.status, self.reason
        resp.read.return_value = self.body
        resp.getheaders.return_value = [("x-amz-request-id", "RID")]
        return resp


def _patched(cap):
    return mock.patch.object(Connection, "_s3_request", lambda self, *a, **kw: cap(*a, **kw))


def test_s3rm_quiet_bulk_delete_prints_nothing(creds, capsys):
    cap = _Capture(body=_bulk())
    with _patched(cap):
        s3lib.ui.rm_main(["bucket", "a", "b"])
    (method, bucket, key, args, headers, content), = cap.calls
    assert (method, bucket, key, args) == ("POST", "bucket", None, {"delete": None})
    assert b"<Quiet>true</Quiet>" in content and b"<Key>a</Key>" in content and b"<Key>b</Key>" in content
    assert capsys.readouterr() == ("", "")


def test_s3rm_verbose_prints_each_deleted_key(creds, capsys):
    cap = _Capture(body=_bulk(_deleted("a"), _deleted("b")))
    with _patched(cap):
        s3lib.ui.rm_main(["-v", "bucket", "a", "b"])
    assert b"<Quiet>" not in cap.calls[0][5]
    assert capsys.readouterr() == ("a\nb\n", "")


def test_s3rm_refused_key_is_reported_with_s3s_reason_and_exit_is_1(creds, capsys):
    cap = _Capture(body=_bulk(_error("b", "AccessDenied", "Access Denied")))
    with _patched(cap), pytest.raises(SystemExit) as e:
        s3lib.ui.rm_main(["bucket", "a", "b"])
    assert e.value.code == 1
    assert capsys.readouterr() == ("", "b: AccessDenied: Access Denied\n")


def test_s3rm_batch_size_splits_requests(creds):
    cap = _Capture(body=_bulk())
    with _patched(cap):
        s3lib.ui.rm_main(["--batch", "2", "bucket", "a", "b", "c"])
    assert len(cap.calls) == 2


def test_s3rm_if_match_sends_a_single_conditional_delete(creds, capsys):
    cap = _Capture(status=204, body=b"", reason="No Content")
    with _patched(cap):
        s3lib.ui.rm_main(["--if-match", '"abc"', "-v", "bucket", "a"])
    (method, bucket, key, args, headers, content), = cap.calls
    assert (method, bucket, key) == ("DELETE", "bucket", "a")
    assert headers["If-Match"] == '"abc"'
    assert capsys.readouterr() == ("a\n", "")


def test_s3rm_if_match_changed_exits_3(creds, capsys):
    body = b"<Error><Code>PreconditionFailed</Code><Message>m</Message><Condition>If-Match</Condition></Error>"
    with _patched(_Capture(412, body, "Precondition Failed")), pytest.raises(SystemExit) as e:
        s3lib.ui.rm_main(["--if-match", "abc", "bucket", "a"])
    assert e.value.code == 3
    assert capsys.readouterr() == ("", "Not deleted: a has changed\n")


def test_s3rm_if_match_on_a_missing_object_exits_3(creds, capsys):
    body = b"<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>"
    with _patched(_Capture(404, body, "Not Found")), pytest.raises(SystemExit) as e:
        s3lib.ui.rm_main(["--if-match", "abc", "bucket", "a"])
    assert e.value.code == 3
    assert capsys.readouterr() == ("", "Not deleted: a no longer exists\n")


def test_s3rm_if_match_with_several_objects_is_a_usage_error(creds, capsys):
    with pytest.raises(SystemExit) as e:
        s3lib.ui.rm_main(["--if-match", "abc", "bucket", "a", "b"])
    assert e.value.code == 2
    assert "exactly one" in capsys.readouterr().err


def test_s3rm_request_level_failure_exits_1(creds, capsys):
    body = b"<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>"
    with _patched(_Capture(404, body, "Not Found")), pytest.raises(SystemExit) as e:
        s3lib.ui.rm_main(["nobucket", "a"])
    assert e.value.code == 1
    assert "404 Not Found NoSuchBucket" in capsys.readouterr().err
