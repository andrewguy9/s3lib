"""Native delimiter grouping and V2 pagination without AWS credentials."""
from io import BytesIO
from unittest.mock import Mock
from xml.etree.ElementTree import Element, SubElement, tostring

import pytest

from s3lib import CommonPrefix, Connection, _parse_list_response


def page(entries=(), token=None):
    root = Element('ListBucketResult', xmlns='http://s3.amazonaws.com/doc/2006-03-01/')
    SubElement(root, 'IsTruncated').text = 'true' if token else 'false'
    for entry in entries:
        if isinstance(entry, CommonPrefix):
            SubElement(SubElement(root, 'CommonPrefixes'), 'Prefix').text = entry.prefix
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
    grouped = CommonPrefix(prefix + 'group' + delimiter)
    obj = {'Key': prefix + 'object', 'Size': '12'}
    ending = {'Key': prefix, 'Size': '0'}
    conn, request = connection(monkeypatch, [
        page([grouped], 'opaque+/=token'),
        page([obj, grouped], 'second-token'),
        page([ending]),
    ])
    listing = getattr(conn, method)
    if positional:
        actual = list(listing('bucket', 'start', prefix, 2, delimiter))
    else:
        actual = list(listing('bucket', 'start', prefix, 2, delimiter=delimiter))
    assert actual == [grouped, obj if method == 'list_bucket2' else obj['Key'],
                      grouped, ending if method == 'list_bucket2' else ending['Key']]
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
def test_undelimited_listing_is_unchanged(monkeypatch, method):
    objects = [{'Key': 'a/b', 'Size': '1'}, {'Key': 'a/c', 'Size': '0'}]
    conn, request = connection(monkeypatch, [page(objects[:1], 'token'), page(objects[1:])])
    assert list(getattr(conn, method)('bucket')) == (
        objects if method == 'list_bucket2' else ['a/b', 'a/c']
    )
    assert all('delimiter' not in call.args[3] for call in request.call_args_list)


def test_parser_preserves_response_order_and_metadata():
    obj = {'Key': 'a/', 'Size': '0', 'ETag': '"etag"'}
    prefix = CommonPrefix('a/b/')
    xml = page([obj, prefix, {'Key': 'c'}])
    assert _parse_list_response(xml) == ([obj, prefix, {'Key': 'c'}], None)
