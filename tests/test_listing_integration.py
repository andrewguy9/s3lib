"""Ordered delimiter browsing against real S3, with isolated keys in both regions."""
import json
from math import ceil
from uuid import uuid4
from unittest.mock import patch

import pytest

from s3lib import Connection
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
    nested_keys = [groups[0] + 'january.jpg', groups[0] + 'february.jpg', groups[1] + 'january.jpg']
    object_keys = [prefix, prefix + '00-index.json', prefix + '2025a.json', prefix + 'index.json']
    keys = nested_keys + object_keys
    expected = sorted([{'Prefix': key} for key in groups] + [{'Key': key} for key in object_keys],
                      key=lambda r: r.get('Key', r.get('Prefix')))
    with Connection(access_id, secret_key) as conn:
        uploaded = []
        try:
            for key in keys:
                uploaded.append(key)
                conn.put_object(bucket, key, b'delimiter integration test')

            assert list(conn.list_bucket(bucket, prefix=prefix, batch_size=1)) == sorted(keys)
            plain = list(conn.list_bucket2(bucket, prefix=prefix))
            assert [entry['Key'] for entry in plain] == sorted(keys)
            assert all('Key' in entry and 'Type' not in entry and 'Prefix' not in entry for entry in plain)
            # Check both within-page merging and ordering across continuation boundaries.
            for batch_size in [1, 3, 1000]:
                with patch.object(conn, '_s3_list_request', wraps=conn._s3_list_request) as request:
                    entries = list(conn.list_bucket2(bucket, prefix=prefix,
                                                     batch_size=batch_size, delimiter=delimiter))
                assert request.call_count == ceil(len(expected) / batch_size)
                assert [{k: v for k, v in entry.items() if k in ('Key', 'Prefix')} for entry in entries] == expected
                for entry in entries:
                    if 'Prefix' in entry:
                        assert set(entry) == {'Prefix'}
                    else:
                        assert entry['Size'] == '26'
                assert list(conn.list_bucket(bucket, prefix=prefix, batch_size=batch_size,
                                             delimiter=delimiter)) == [r.get('Key', r.get('Prefix')) for r in expected]
            assert list(conn.list_bucket(bucket, prefix=groups[0], delimiter=delimiter)) == sorted(nested_keys[:2])
            assert list(conn.list_bucket2(bucket, prefix=prefix + 'missing', delimiter=delimiter)) == []

            argv = [bucket, '--prefix', prefix, '--delimiter', delimiter, '--batch', '3']
            ls_main(argv)
            rows = capsys.readouterr().out.splitlines()
            assert rows == [('PREFIX\t' + r['Prefix'] if 'Prefix' in r else 'OBJECT\t' + r['Key']) for r in expected]
            ls_main(argv + ['--json'])
            records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
            assert [{k: v for k, v in r.items() if k in ('Key', 'Prefix')} for r in records] == expected
            assert all('Type' not in r for r in records)
        finally:
            for key in uploaded:
                conn.delete_object(bucket, key)
