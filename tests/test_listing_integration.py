"""Delimiter browsing against real S3, using isolated keys and both test regions."""
import json
from uuid import uuid4
from unittest.mock import patch

import pytest

from s3lib import CommonPrefix, Connection
from s3lib.ui import load_creds, ls_main


@pytest.mark.timeout(60)
@pytest.mark.parametrize('region,bucket', [
    ('us-east-1', 's3libtestbucket'),
    ('us-west-1', 's3libtestbucket2'),
])
@pytest.mark.parametrize('delimiter', ['/', '::'])
def test_s3_delimiter_browsing(region, bucket, delimiter, monkeypatch, capsys):
    try:
        access_id, secret_key = load_creds(None)
    except (OSError, ValueError):
        pytest.skip('No AWS credentials available')
    monkeypatch.setenv('AWS_DEFAULT_REGION', region)
    prefix = f's3lib-delimiter-{uuid4().hex}' + delimiter
    groups = [prefix + name + delimiter for name in ['2025', '2026']]
    keys = [prefix, groups[0] + 'january.jpg', groups[0] + 'february.jpg',
            groups[1] + 'january.jpg', prefix + 'index.json']
    expected_prefixes = set(groups)
    expected_objects = {prefix, prefix + 'index.json'}
    with Connection(access_id, secret_key) as conn:
        uploaded = []
        try:
            for key in keys:
                uploaded.append(key)
                conn.put_object(bucket, key, b'delimiter integration test')

            assert set(conn.list_bucket(bucket, prefix=prefix, batch_size=1)) == set(keys)
            with patch.object(conn, '_s3_list_request', wraps=conn._s3_list_request) as request:
                entries = list(conn.list_bucket2(bucket, prefix=prefix, batch_size=1, delimiter=delimiter))
            # Four results with MaxKeys=1 require multiple pages, including prefix-only pages.
            assert request.call_count == 4
            assert {entry.prefix for entry in entries if isinstance(entry, CommonPrefix)} == expected_prefixes
            assert {entry['Key'] for entry in entries if isinstance(entry, dict)} == expected_objects
            assert len(entries) == 4
            assert all(entry['Size'] == '26' for entry in entries if isinstance(entry, dict))

            entries = list(conn.list_bucket(bucket, prefix=prefix, batch_size=1, delimiter=delimiter))
            assert {entry.prefix for entry in entries if isinstance(entry, CommonPrefix)} == expected_prefixes
            assert {entry for entry in entries if isinstance(entry, str)} == expected_objects
            assert len(entries) == 4
            assert set(conn.list_bucket(bucket, prefix=groups[0], delimiter=delimiter)) == set(keys[1:3])
            assert list(conn.list_bucket2(bucket, prefix=prefix + 'missing', delimiter=delimiter)) == []

            argv = [bucket, '--prefix', prefix, '--delimiter', delimiter, '--batch', '1']
            ls_main(argv)
            rows = capsys.readouterr().out.splitlines()
            assert set(rows) == ({'PREFIX\t' + value for value in groups}
                                 | {'OBJECT\t' + value for value in expected_objects})
            ls_main(argv + ['--json'])
            records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
            assert {r['Prefix'] for r in records if r['Type'] == 'common_prefix'} == expected_prefixes
            assert {r['Key'] for r in records if r['Type'] == 'object'} == expected_objects
            assert len(records) == 4
        finally:
            for key in uploaded:
                conn.delete_object(bucket, key)
