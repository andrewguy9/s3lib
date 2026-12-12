"""s3cp on copy_object2: keeps metadata by default, prints the ETag, exits 3 on a failed condition."""

import json
from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection

COPY_RESULT = (
    b'<CopyObjectResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
    b'<ETag>"5d41402abc4b2a76b9719d911017c592"</ETag><ChecksumSHA256>LPJN=</ChecksumSHA256>'
    b"<ChecksumType>FULL_OBJECT</ChecksumType></CopyObjectResult>"
)


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


class _Capture:
    def __init__(self, status=200, body=COPY_RESULT, resp_headers=()):
        self.status, self.body, self.resp_headers = status, body, list(resp_headers)
        self.headers: dict[str, str] = {}

    def __call__(self, method, bucket, key, args, headers, content, **kw):
        self.method, self.bucket, self.key, self.headers = method, bucket, key, dict(headers)
        resp = mock.Mock()
        resp.status = self.status
        resp.reason = {200: "OK", 412: "Precondition Failed", 404: "Not Found"}[self.status]
        resp.read.return_value = self.body
        resp.getheaders.return_value = self.resp_headers
        return resp


def _patched(cap):
    return mock.patch.object(Connection, "_s3_request", lambda self, *a, **kw: cap(*a, **kw))


def test_s3cp_keeps_metadata_and_prints_the_etag(creds, capsys):
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.cp_main(["b1", "src.txt", "b2", "dst.txt"])
    assert (cap.method, cap.bucket, cap.key) == ("PUT", "b2", "dst.txt")
    assert cap.headers["x-amz-copy-source"] == "/b1/src.txt"
    assert cap.headers["x-amz-metadata-directive"] == "COPY"
    assert "Content-Type" not in cap.headers
    assert capsys.readouterr() == ("5d41402abc4b2a76b9719d911017c592\n", "")


@pytest.mark.parametrize("flags, expected", [
    (["--content-type", "audio/mpeg"], "audio/mpeg"),
    (["--charset", "utf-8"], "text/plain; charset=utf-8"),
    (["--content-type", "text/csv", "--charset", "utf-8"], "text/csv; charset=utf-8"),
])
def test_s3cp_content_type_replaces_metadata(creds, flags, expected):
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.cp_main(flags + ["b", "s", "b", "d"])
    assert cap.headers["x-amz-metadata-directive"] == "REPLACE"
    assert cap.headers["Content-Type"] == expected


def test_s3cp_conditions_are_sent(creds):
    cap = _Capture()
    with _patched(cap):
        s3lib.ui.cp_main([
            "--src-if-match", '"s1"', "--src-if-none-match", "s2", "--create-only", "--if-match", "d1",
            "b", "s", "b", "d",
        ])
    assert cap.headers["x-amz-copy-source-if-match"] == '"s1"'
    assert cap.headers["x-amz-copy-source-if-none-match"] == '"s2"'
    assert cap.headers["If-None-Match"] == "*"
    assert cap.headers["If-Match"] == '"d1"'


def test_s3cp_failed_condition_exits_3(creds, capsys):
    body = b"<Error><Code>PreconditionFailed</Code><Condition>If-Match</Condition></Error>"
    with _patched(_Capture(412, body)), pytest.raises(SystemExit) as e:
        s3lib.ui.cp_main(["--if-match", "old", "b", "s", "b", "d"])
    assert e.value.code == 3
    assert capsys.readouterr() == ("", "Not copied: a condition did not hold\n")


def test_s3cp_json_output(creds, capsys):
    with _patched(_Capture(resp_headers=[("x-amz-version-id", "v9")])):
        s3lib.ui.cp_main(["--json", "--content-type", "text/csv", "b1", "s", "b2", "d"])
    assert json.loads(capsys.readouterr().out) == {
        "src_bucket": "b1", "src_key": "s", "dst_bucket": "b2", "dst_key": "d",
        "etag": "5d41402abc4b2a76b9719d911017c592", "version_id": "v9",
        "checksum": "LPJN=", "content_type": "text/csv",
    }


def test_s3cp_json_content_type_is_null_when_the_sources_is_kept(creds, capsys):
    with _patched(_Capture()):
        s3lib.ui.cp_main(["--json", "b1", "s", "b2", "d"])
    assert json.loads(capsys.readouterr().out)["content_type"] is None


def test_s3cp_missing_source_prints_one_line_and_exits_1(creds, capsys):
    body = b"<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>"
    with _patched(_Capture(404, body)), pytest.raises(SystemExit) as e:
        s3lib.ui.cp_main(["b", "nope", "b", "d"])
    assert e.value.code == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1 and "404 Not Found NoSuchKey" in err


def test_s3cp_header_flag_is_gone(creds):
    with pytest.raises(SystemExit):
        s3lib.ui.cp_main(["--header", "A:b", "b", "s", "b", "d"])
