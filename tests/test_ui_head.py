"""s3head: named fields by default, --etag for scripts, --json with the raw headers too."""

import json
from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection

HEADERS = [
    ("x-amz-id-2", "zzz"),
    ("x-amz-request-id", "RID"),
    ("Date", "Tue, 09 Dec 2026 10:00:00 GMT"),
    ("Last-Modified", "Mon, 08 Dec 2026 09:00:00 GMT"),
    ("ETag", '"b1d1ee6db4a7a9c3150ed9c41ed4c891"'),
    ("x-amz-checksum-sha256", "abc="),
    ("x-amz-checksum-type", "FULL_OBJECT"),
    ("x-amz-meta-owner", "andrew"),
    ("x-amz-meta-run", "17"),
    ("Content-Type", "application/json"),
    ("Content-Length", "9"),
    ("Server", "AmazonS3"),
]


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


def _head(answers: dict[str, list[tuple[str, str]] | int]):
    """Patch _s3_request: per key, either headers (200) or a status to fail with."""
    def fake(self, method, bucket, key, args, headers, content, **kw):
        assert method == "HEAD" and headers["x-amz-checksum-mode"] == "ENABLED"
        resp = mock.Mock()
        answer = answers[key]
        if isinstance(answer, int):
            resp.status, resp.reason = answer, "Not Found"
            resp.getheaders.return_value = [("x-amz-request-id", "RID404")]
        else:
            resp.status, resp.reason = 200, "OK"
            resp.getheaders.return_value = answer
        resp.read.return_value = b""
        return resp
    return mock.patch.object(Connection, "_s3_request", fake)


def test_s3head_default_prints_named_fields(creds, capsys):
    with _head({"config.json": HEADERS}):
        s3lib.ui.head_main(["bucket", "config.json"])
    out, err = capsys.readouterr()
    assert err == ""
    assert out.splitlines() == [
        "key:           config.json",
        "etag:          b1d1ee6db4a7a9c3150ed9c41ed4c891",
        "size:          9",
        "content-type:  application/json",
        "last-modified: Mon, 08 Dec 2026 09:00:00 GMT",
        "storage-class: STANDARD",
        "checksum:      SHA256 abc= (FULL_OBJECT)",
        "meta owner:    andrew",
        "meta run:      17",
    ]


def test_s3head_etag_only(creds, capsys):
    with _head({"a": HEADERS, "b": [("ETag", '"e2"')]}):
        s3lib.ui.head_main(["--etag", "bucket", "a", "b"])
    assert capsys.readouterr().out == "b1d1ee6db4a7a9c3150ed9c41ed4c891\ne2\n"


def test_s3head_json_has_the_fields_and_the_raw_headers(creds, capsys):
    with _head({"config.json": HEADERS}):
        s3lib.ui.head_main(["--json", "bucket", "config.json"])
    d = json.loads(capsys.readouterr().out)
    assert d["bucket"] == "bucket" and d["key"] == "config.json"
    assert d["etag"] == "b1d1ee6db4a7a9c3150ed9c41ed4c891" and d["size"] == 9
    assert d["content_type"] == "application/json" and d["version_id"] is None
    assert d["checksum"] == {"algorithm": "SHA256", "value": "abc=", "type": "FULL_OBJECT"}
    assert d["metadata"] == {"owner": "andrew", "run": "17"}
    assert d["headers"]["ETag"] == '"b1d1ee6db4a7a9c3150ed9c41ed4c891"'  # raw, as S3 sent it


def test_s3head_raw_prints_the_headers_as_before(creds, capsys):
    with _head({"k": HEADERS}):
        s3lib.ui.head_main(["--raw", "bucket", "k"])
    assert capsys.readouterr().out.splitlines() == [f"{n}: {v}" for n, v in HEADERS]


def test_s3head_multiple_objects_are_separated_by_a_blank_line(creds, capsys):
    with _head({"a": HEADERS, "b": HEADERS}):
        s3lib.ui.head_main(["bucket", "a", "b"])
    out = capsys.readouterr().out
    assert out.count("key:") == 2 and "\n\nkey:" in out and not out.startswith("\n")


def test_s3head_missing_object_is_reported_and_the_rest_still_print(creds, capsys):
    with _head({"a": 404, "b": HEADERS}), pytest.raises(SystemExit) as e:
        s3lib.ui.head_main(["--etag", "bucket", "a", "b"])
    assert e.value.code == 1
    out, err = capsys.readouterr()
    assert out == "b1d1ee6db4a7a9c3150ed9c41ed4c891\n"
    assert err.startswith("a: S3 request failed with: 404 Not Found (request id RID404")


def test_s3head_without_checksum_or_metadata_omits_those_rows(creds, capsys):
    with _head({"k": [("ETag", '"e"'), ("Content-Length", "0")]}):
        s3lib.ui.head_main(["bucket", "k"])
    assert capsys.readouterr().out.splitlines() == [
        "key:           k", "etag:          e", "size:          0", "storage-class: STANDARD",
    ]
