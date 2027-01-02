"""s3ls: unquoted ETags, validated fields, --json, quiet on a closed pipe, one-line S3 errors."""

import json
from contextlib import contextmanager
from unittest import mock

import pytest

import s3lib.ui
from s3lib import Connection
from s3lib.errors import NoSuchBucket

OBJS = [
    {"Key": "a.txt", "Type": "object", "LastModified": "2026-12-10T00:00:00.000Z", "ETag": '"e1"', "Size": "12",
     "StorageClass": "STANDARD", "ChecksumAlgorithm": "SHA256", "ChecksumType": "FULL_OBJECT"},
    {"Key": "dir/b\tc.bin", "Type": "object", "LastModified": "2026-12-10T00:00:01.000Z", "ETag": '"e2"', "Size": "0",
     "StorageClass": "STANDARD"},
]


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(s3lib.ui, "load_creds", lambda path: ("someaccess", b"somesecret"))


def _listing(objs=OBJS):
    seen = {}

    def fake(self, bucket, start=None, prefix=None, batch_size=None, delimiter=None):
        seen.update(bucket=bucket, start=start, prefix=prefix, batch_size=batch_size, delimiter=delimiter)
        yield from objs

    return mock.patch.object(Connection, "list_bucket2", fake), seen


def test_s3ls_default_prints_keys(creds, capsys):
    patch, seen = _listing()
    with patch:
        s3lib.ui.ls_main(["bucket", "--prefix", "dir/", "--mark", "a", "--batch", "7"])
    assert capsys.readouterr() == ("a.txt\ndir/b\tc.bin\n", "")
    assert seen == {
        "bucket": "bucket", "start": "a", "prefix": "dir/", "batch_size": 7, "delimiter": None,
    }


def test_s3ls_fields_are_tab_separated_with_etag_unquoted(creds, capsys):
    patch, _ = _listing()
    with patch:
        s3lib.ui.ls_main(["bucket", "--fields", "Key", "ETag", "Size", "ChecksumAlgorithm"])
    assert capsys.readouterr().out.splitlines() == [
        "a.txt\te1\t12\tSHA256",
        "dir/b\tc.bin\te2\t0\t",  # no checksum: empty column
    ]


def test_s3ls_unknown_field_is_a_usage_error(creds, capsys):
    patch, _ = _listing()
    with patch, pytest.raises(SystemExit) as e:
        s3lib.ui.ls_main(["bucket", "--fields", "Key", "Etag"])
    assert e.value.code == 2
    err = capsys.readouterr().err
    assert err.startswith("Unknown field(s): Etag.") and "ETag" in err


def test_s3ls_json_one_object_per_line(creds, capsys):
    patch, _ = _listing()
    with patch:
        s3lib.ui.ls_main(["--json", "bucket"])
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert lines[0] == {
        "Key": "a.txt", "LastModified": "2026-12-10T00:00:00.000Z", "ETag": "e1", "Size": 12,
        "StorageClass": "STANDARD", "ChecksumAlgorithm": "SHA256", "ChecksumType": "FULL_OBJECT",
    }
    assert lines[1]["Key"] == "dir/b\tc.bin"  # a tab in a key survives JSON


def test_s3ls_lists_buckets_without_an_argument(creds, capsys):
    with mock.patch.object(Connection, "list_buckets", lambda self: iter(["one", "two"])):
        s3lib.ui.ls_main([])
    assert capsys.readouterr().out == "one\ntwo\n"


def test_s3ls_missing_bucket_prints_one_line_and_exits_1(creds, capsys):
    def fake(self, *a, **kw):
        raise NoSuchBucket(404, "Not Found", "NoSuchBucket", "The specified bucket does not exist", "R", {}, b"")
        yield  # pragma: no cover  (makes this a generator like the real one)

    with mock.patch.object(Connection, "list_bucket2", fake), pytest.raises(SystemExit) as e:
        s3lib.ui.ls_main(["nobucket"])
    assert e.value.code == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1 and "404 Not Found NoSuchBucket" in err


def test_s3ls_closed_pipe_exits_quietly(creds, capsys):
    """s3ls bucket | head: the reader goes away; no traceback, no flush complaint."""

    class Closed:
        def write(self, data):
            raise BrokenPipeError

    @contextmanager
    def fake_open(dst=None, *a, **kw):
        yield Closed()

    patch, _ = _listing()
    with patch, mock.patch.object(s3lib.ui, "safeopen", fake_open), pytest.raises(SystemExit) as e:
        s3lib.ui.ls_main(["bucket"])
    assert e.value.code == 1
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize('delimiter', ['/', '::'])
def test_s3ls_delimiter_labels_rows(creds, capsys, delimiter):
    prefix = {'Key': 'dir' + delimiter, 'Type': 'prefix'}
    patch, seen = _listing([prefix, OBJS[0]])
    with patch:
        s3lib.ui.ls_main(['bucket', '--delimiter', delimiter])
    assert seen['delimiter'] == delimiter
    assert capsys.readouterr() == (f'PREFIX\tdir{delimiter}\nOBJECT\ta.txt\n', '')


def test_s3ls_delimiter_fields_apply_only_to_objects(creds, capsys):
    patch, _ = _listing([{'Key': 'dir/', 'Type': 'prefix'}, OBJS[0]])
    with patch:
        s3lib.ui.ls_main(['bucket', '--delimiter', '/', '--fields', 'Size', 'ETag'])
    assert capsys.readouterr().out == 'PREFIX\tdir/\nOBJECT\t12\te1\n'


def test_s3ls_delimiter_json_distinguishes_types(creds, capsys):
    patch, _ = _listing([{'Key': 'dir/', 'Type': 'prefix'}, OBJS[1]])
    with patch:
        s3lib.ui.ls_main(['bucket', '--delimiter', '/', '--json'])
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert records[0] == {'Type': 'prefix', 'Key': 'dir/'}
    assert records[1]['Type'] == 'object'
    assert records[1]['Size'] == 0
    assert records[1]['Key'] == 'dir/b\tc.bin'


def test_s3ls_delimiter_requires_bucket(creds, capsys):
    with pytest.raises(SystemExit) as exc:
        s3lib.ui.ls_main(['--delimiter', '/'])
    assert exc.value.code == 2
    assert capsys.readouterr().err == '--delimiter requires a bucket.\n'


def test_s3ls_type_field_is_selectable_without_delimiter(creds, capsys):
    patch, _ = _listing()
    with patch:
        s3lib.ui.ls_main(['bucket', '--fields', 'Key', 'Type'])
    assert capsys.readouterr().out == 'a.txt\tobject\ndir/b\tc.bin\tobject\n'
