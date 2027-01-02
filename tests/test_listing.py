"""Native delimiter grouping, ordered results, and V2 pagination without AWS."""
from io import BytesIO
from unittest.mock import Mock
from xml.etree.ElementTree import Element, SubElement, tostring

import pytest

from s3lib import Connection, _parse_list_response


def page(entries=(), token=None, prefixes_first=False):
    root = Element('ListBucketResult', xmlns='http://s3.amazonaws.com/doc/2006-03-01/')
    SubElement(root, 'IsTruncated').text = 'true' if token else 'false'
    # S3 returns two separately sorted collections, not an interleaved sequence.
    objects = sorted((entry for entry in entries if isinstance(entry, dict)), key=lambda entry: entry['Key'])
    prefixes = sorted(entry for entry in entries if isinstance(entry, str))
    ordered = prefixes + objects if prefixes_first else objects + prefixes
    for entry in ordered:
        if isinstance(entry, str):
            SubElement(SubElement(root, 'CommonPrefixes'), 'Prefix').text = entry
        else:
            obj = SubElement(root, 'Contents')
            for key, value in entry.items():
                SubElement(obj, key).text = value
    if token:
        SubElement(root, 'NextContinuationToken').text = token
    return tostring(root)


def connection(monkeypatch, pages):
    conn = Connection('access', b'secret')
    responses = []
    for xml in pages:
        resp = BytesIO(xml)
        resp.status = 200
        responses.append(resp)
    request = Mock(side_effect=responses)
    monkeypatch.setattr(conn, '_s3_request', request)
    return conn, request


@pytest.mark.parametrize('method', ['list_bucket', 'list_bucket2'])
@pytest.mark.parametrize('delimiter', ['/', '::', ' ', ''])
@pytest.mark.parametrize('positional', [False, True])
def test_delimited_listing_and_pagination(monkeypatch, method, delimiter, positional):
    prefix = 'root' + delimiter
    ending = {'Key': prefix, 'Size': '0'}
    first_group = prefix + 'a' + delimiter
    second_group = prefix + 'b' + delimiter
    third_group = prefix + 'c' + delimiter
    obj = {'Key': prefix + 'd-object', 'Size': '12'}
    conn, request = connection(monkeypatch, [
        page([ending, first_group], 'opaque+/=token'),
        page([second_group, third_group], 'second-token'),
        page([obj]),
    ])
    listing = getattr(conn, method)
    if positional:
        actual = list(listing('bucket', 'start', prefix, 2, delimiter))
    else:
        actual = list(listing('bucket', 'start', prefix, 2, delimiter=delimiter))
    expected = [dict(ending, Type='object'), {'Key': first_group, 'Type': 'prefix'},
                {'Key': second_group, 'Type': 'prefix'}, {'Key': third_group, 'Type': 'prefix'},
                dict(obj, Type='object')]
    assert actual == (expected if method == 'list_bucket2' else [entry['Key'] for entry in expected])
    queries = [call.args[3] for call in request.call_args_list]
    common = {'list-type': '2', 'prefix': prefix, 'max-keys': '2', 'delimiter': delimiter}
    assert queries == [dict(common, **{'start-after': 'start'}),
                       dict(common, **{'continuation-token': 'opaque+/=token'}),
                       dict(common, **{'continuation-token': 'second-token'})]


@pytest.mark.parametrize('method', ['list_bucket', 'list_bucket2'])
@pytest.mark.parametrize('delimiter', [None, '/'])
def test_empty_listing(monkeypatch, method, delimiter):
    conn, request = connection(monkeypatch, [page()])
    assert list(getattr(conn, method)('bucket', delimiter=delimiter)) == []
    assert request.call_count == 1


@pytest.mark.parametrize('method', ['list_bucket', 'list_bucket2'])
def test_undelimited_listing_preserves_values_and_adds_object_type(monkeypatch, method):
    objects = [{'Key': 'a/b', 'Size': '1'}, {'Key': 'a/c', 'Size': '0'}]
    conn, request = connection(monkeypatch, [page(objects[:1], 'token'), page(objects[1:])])
    assert list(getattr(conn, method)('bucket')) == (
        [dict(obj, Type='object') for obj in objects] if method == 'list_bucket2' else ['a/b', 'a/c']
    )
    assert all('delimiter' not in call.args[3] for call in request.call_args_list)


@pytest.mark.parametrize('prefixes_first', [False, True])
def test_parser_merges_collections_in_key_order(prefixes_first):
    obj = {'Key': 'b.json', 'Size': '0', 'ETag': '"etag"'}
    xml = page(['a/', obj, 'c/', {'Key': 'z.json'}], prefixes_first=prefixes_first)
    assert _parse_list_response(xml) == ([
        {'Key': 'a/', 'Type': 'prefix'}, dict(obj, Type='object'),
        {'Key': 'c/', 'Type': 'prefix'}, {'Key': 'z.json', 'Type': 'object'},
    ], None)


@pytest.mark.parametrize('method', ['list_bucket', 'list_bucket2'])
def test_merged_order_across_pages_with_unicode_and_non_slash_delimiter(monkeypatch, method):
    conn, _ = connection(monkeypatch, [
        page(['a::', {'Key': 'b'}, 'c::'], 'next'),
        page([{'Key': 'd'}, 'é::', {'Key': '日'}]),
    ])
    actual = list(getattr(conn, method)('bucket', delimiter='::'))
    keys = [entry['Key'] for entry in actual] if method == 'list_bucket2' else actual
    assert keys == ['a::', 'b', 'c::', 'd', 'é::', '日']


def test_object_ending_in_delimiter_is_still_an_object():
    assert _parse_list_response(page([{'Key': 'a/', 'Size': '0'}, 'b/']))[0] == [
        {'Key': 'a/', 'Size': '0', 'Type': 'object'}, {'Key': 'b/', 'Type': 'prefix'},
    ]
