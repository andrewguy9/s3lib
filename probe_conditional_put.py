"""Probe undocumented S3 conditional PUT behavior on disposable keys.

Usage:
    probe_conditional_put.py <bucket> [--creds=<path>] [--region=<region>]

Options:
    --creds=<path>     s3lib credentials file (default: environment or ~/.s3).
    --region=<region>  AWS region of the test bucket.

Use a real, disposable S3 general-purpose test bucket. The probe creates
unique keys and deletes them on exit. Versioned buckets retain versions.
"""

from uuid import uuid4

from docopt import docopt

from s3lib import Connection
from s3lib.ui import load_creds


OLD = b"old"
NEW = b"new"


def request(conn, bucket, key, method, headers=None, body=b""):
    headers = dict(headers or {})
    if method == "PUT":
        headers["content-length"] = str(len(body))
    response = conn._s3_request(method, bucket, key, {}, headers, body)
    data = response.read()  # Complete the response before reusing the connection.
    return response.status, dict(response.getheaders()), data


def probe(conn, bucket, prefix, name, condition, present):
    key = f"{prefix}/{name}-{'present' if present else 'absent'}"
    try:
        if present:
            status, _, data = request(conn, bucket, key, "PUT", body=OLD)
            if status != 200:
                raise RuntimeError(f"Setup PUT failed: {status} {data!r}")

        before, headers, data = request(conn, bucket, key, "GET")
        if before != (200 if present else 404) or (present and data != OLD):
            raise RuntimeError(f"Unexpected initial state: {before} {data!r}")

        # Use the actual server-returned ETag as a positive control.
        if condition is None:
            condition = {"If-Match": next(v for k, v in headers.items()
                                         if k.lower() == "etag")}

        status, headers, data = request(conn, bucket, key, "PUT", condition, NEW)
        request_id = next((v for k, v in headers.items()
                           if k.lower() == "x-amz-request-id"), None)

        after, _, final = request(conn, bucket, key, "GET")
        if after == 404:
            state = "absent"
        elif after == 200 and final == OLD:
            state = "old"
        elif after == 200 and final == NEW:
            state = "new"
        else:
            raise RuntimeError(f"Unexpected final state: {after} {final!r}")

        print(f"{name:20} {'present' if present else 'absent':7} "
              f"PUT={status} final={state:6} request_id={request_id}")
        if status != 200:
            print(f"  {data.decode('utf-8', errors='replace')}")
        return status, state
    finally:
        status, _, data = request(conn, bucket, key, "DELETE")
        if status not in (200, 204):
            print(f"Cleanup failed for {key}: {status} {data!r}")


def main():
    args = docopt(__doc__)
    bucket = args["<bucket>"]
    access_id, secret = load_creds(args["--creds"])
    prefix = f"s3lib-probe/{uuid4().hex}"
    print(f"Test prefix: {prefix}")

    with Connection(access_id, secret, region=args["--region"]) as conn:
        control = probe(conn, bucket, prefix, "exact-match-control", None, True)
        if control != (200, "new"):
            raise RuntimeError("Known-supported If-Match control failed; probe inconclusive.")

        wildcard = {"If-Match": "*"}  # Deliberately NOT quoted.
        synthetic = {"If-None-Match": '"s3lib-probe-impossible-etag"'}

        present = probe(conn, bucket, prefix, "if-match-star", wildcard, True)
        absent = probe(conn, bucket, prefix, "if-match-star", wildcard, False)
        probe(conn, bucket, prefix, "if-none-match-fake", synthetic, True)
        probe(conn, bucket, prefix, "if-none-match-fake", synthetic, False)

        print(f"Connection stats: {conn.stats()}")
        if present == (200, "new") and absent[0] in (404, 412) and absent[1] == "absent":
            print("If-Match: * behaves as set-only-if-present in this probe.")
        else:
            print("If-Match: * did not demonstrate set-only-if-present behavior.")


if __name__ == "__main__":
    main()
