"""put_object2(metadata=): user metadata as a plain dict, validated before it reaches S3."""

import pytest

import s3lib
from test_content_matrix import wire_put2

BUCKET = "s3libtestbucket"


def test_metadata_is_sent_as_lowercase_x_amz_meta_headers():
    headers, _ = wire_put2(b"x", metadata={"Owner-Name": "Andrew", "run": "17"})
    assert headers["x-amz-meta-owner-name"] == "Andrew"
    assert headers["x-amz-meta-run"] == "17"
    # The SigV4 signed-headers list must cover them, or S3 rejects the request.
    assert "x-amz-meta-owner-name" in headers["authorization"]


def test_no_metadata_sends_no_meta_headers():
    headers, _ = wire_put2(b"x")
    assert not [h for h in headers if h.startswith("x-amz-meta-")]
    headers, _ = wire_put2(b"x", metadata={})
    assert not [h for h in headers if h.startswith("x-amz-meta-")]


@pytest.mark.parametrize(
    "metadata, message",
    [
        ({"city": "Zürich"}, "printable ASCII"),
        ({"note": "line\nbreak"}, "printable ASCII"),
        ({"": "v"}, "non-empty ASCII"),
        ({"has space": "v"}, "non-empty ASCII"),
        ({"has:colon": "v"}, "non-empty ASCII"),
        ({"naïve": "v"}, "non-empty ASCII"),
        ({"x-amz-meta-owner": "v"}, "without the x-amz-meta- prefix"),
        ({"X-Amz-Meta-Owner": "v"}, "without the x-amz-meta- prefix"),
    ],
)
def test_metadata_s3_would_mangle_or_reject_is_refused_up_front(metadata, message):
    with pytest.raises(ValueError, match=message):
        wire_put2(b"x", metadata=metadata)


def test_metadata_must_be_str_to_str():
    with pytest.raises(TypeError):
        wire_put2(b"x", metadata={"run": 17})  # type: ignore[dict-item]


def test_s3_metadata_round_trips_through_get_object3():
    from s3lib.ui import load_creds

    access_id, secret_key = load_creds(None)
    key = "test_metadata_round_trip"
    with s3lib.Connection(access_id, secret_key) as conn:
        try:
            result = conn.put_object2(
                BUCKET, key, b"payload",
                content_type="application/octet-stream",
                metadata={"Owner": "andrew", "run": "17"},
            )
            assert result is not None
            got = conn.get_object3(BUCKET, key, into=bytes)
            assert got.body == b"payload"
            assert got.metadata == {"owner": "andrew", "run": "17"}  # S3 lowercases names
            assert got.content_type == "application/octet-stream"
        finally:
            conn.delete_object(BUCKET, key)
