import sys
from base64 import b64encode
from contextlib import nullcontext
from json import dumps
from os import PathLike, environ
from os.path import expanduser
from pathlib import Path
from typing import BinaryIO, cast

from docopt import docopt
from safeoutput import open as safeopen

from . import (
    LIST_BUCKET_ATTRIBUTES,
    LIST_BUCKET_CHECKSUM_ATTRIBUTES,
    LIST_BUCKET_KEY,
    ChecksumMismatch,
    Connection,
    PreconditionFailed,
    S3Error,
    TruncatedBody,
    guess_content_type,
    sign,
)


def load_creds_from_file(path: PathLike) -> tuple[str, bytes]:
    with open(path, "r") as f:
        access_id = f.readline().strip()
        secret_key = f.readline().strip().encode("ascii")
        return (access_id, secret_key)


def load_creds_from_vars() -> tuple[str, bytes] | None:
    access_id = environ.get("AWS_ACCESS_KEY_ID")
    secret_key = environ.get("AWS_SECRET_ACCESS_KEY")
    if access_id is not None and secret_key is not None:
        return (access_id, secret_key.encode("ascii"))
    else:
        return None


def load_creds(path: PathLike | None) -> tuple[str, bytes]:
    """
    returns (access_id, secret) with types (str, bytes)
    """
    # Use the path if provided.
    if path is not None:
        return load_creds_from_file(path)
    # Use env vars if provided
    creds = load_creds_from_vars()
    if creds is not None:
        return creds
    # Use home dir if provided
    home_cred_path = Path(expanduser("~/.s3"))
    return load_creds_from_file(home_cred_path)


LIST_BUCKET_ATTRIBUTES_STR = ",".join(LIST_BUCKET_ATTRIBUTES)
LIST_BUCKET_CHECKSUM_ATTRIBUTES_STR = ",".join(LIST_BUCKET_CHECKSUM_ATTRIBUTES)

LS_USAGE = f"""
s3ls -- Program lists all the objects in an s3 bucket. Works on really big buckets

Usage:
    s3ls [options] [<bucket>] [--fields <field>...]

Options:
    --host=<host>       Name of host.
    --port=<port>       Port to connect to.
    --output=<output>   Name of output.
    --creds=<creds>     Name of file to find aws access id and secret key.
    --mark=<mark>       Starting point for enumeration.
    --prefix=<prefix>   Prefix to match on.
    --batch=<batch>     Batch size for s3 queries [default: 1000].
    --http              Use HTTP instead of HTTPS (useful in VPCs).

Available fields:
    Standard: {LIST_BUCKET_ATTRIBUTES_STR}
    Checksums: {LIST_BUCKET_CHECKSUM_ATTRIBUTES_STR}

    Note: List only returns ChecksumAlgorithm and ChecksumType.
          Use s3head to get actual checksum values (SHA256, CRC64NVME, etc).
"""


def ls_main(argv=None) -> None:
    args = docopt(LS_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    with (
        Connection(
            access_id,
            secret_key,
            args.get("--host"),
            args.get("--port"),
            use_ssl=use_ssl,
        ) as s3,
        safeopen(args.get("--output")) as outfile,
    ):
        bucket = args.get("<bucket>")
        if bucket:
            objs = s3.list_bucket2(
                bucket,
                start=args.get("--mark"),
                prefix=args.get("--prefix"),
                batch_size=args.get("--batch"),
            )
            fields = args.get("<field>") or [LIST_BUCKET_KEY]
            for obj in objs:
                #  Use empty string for missing fields (e.g., checksums not present)
                selected = [obj.get(field) or "" for field in fields]
                print("\t".join(selected), file=outfile)
        else:
            buckets = s3.list_buckets()
            for bucket in buckets:
                print(bucket, file=outfile)


GET_USAGE = """
s3get -- Program reads an object in an s3 bucket.

Usage:
    s3get [options] <bucket> <key> [<file>]

Options:
    --host=<host>           Name of host.
    --port=<port>           Port to connect to.
    --creds=<creds>         Name of file to find aws access id and secret key.
    --no-verify-checksum    Disable checksum verification
    --if-match=<etag>       Only download if ETag matches (exit 1 if changed)
    --if-none-match=<etag>  Skip download if ETag matches (for caching)
    --range=<range>         Byte range to fetch, e.g. 0-499, 500-, -999
    --http                  Use HTTP instead of HTTPS (useful in VPCs).

The body is checked against the checksum S3 holds for the object as it is
written. On a mismatch or a truncated download <file> is removed and the exit
status is 1; when writing to stdout, whatever was already written stays.
Byte ranges carry no checksum and are not checked.
"""


def _parse_range(range_str: str) -> tuple[int | None, int | None]:
    """Parse a range string like '0-499', '500-', or '-999' into a (start, end) tuple."""
    parts = range_str.split("-", 1)
    if len(parts) != 2:
        raise ValueError(
            f"Invalid range '{range_str}': expected START-END, START-, or -END"
        )
    start = int(parts[0]) if parts[0] else None
    end = int(parts[1]) if parts[1] else None
    return (start, end)


def get_main(argv=None) -> None:
    args = docopt(GET_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    bucket = args.get("<bucket>")
    key = args.get("<key>")
    file_path = args.get("<file>")
    verify = not args.get("--no-verify-checksum")
    use_ssl = not args.get("--http")

    byte_range = None
    if args.get("--range"):
        byte_range = _parse_range(args["--range"])

    # ETags from the command line may or may not carry their quotes.
    if_match = (args.get("--if-match") or "").strip('"') or None
    if_none_match = (args.get("--if-none-match") or "").strip('"') or None

    # Where the body goes. A Path is written by the library, which removes
    # it again if the download fails verification; stdout is written as is.
    into: Path | BinaryIO = Path(file_path) if file_path is not None else sys.stdout.buffer

    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        try:
            body, headers = s3.get_object2(
                bucket,
                key,
                into=into,
                if_match=if_match,
                if_none_match=if_none_match,
                byte_range=byte_range,
                verify=verify,
            )
        except (ChecksumMismatch, TruncatedBody) as e:
            print(f"Download failed: {e}", file=sys.stderr)
            sys.exit(1)
        except S3Error as e:
            print(str(e).splitlines()[0], file=sys.stderr)
            sys.exit(1)

    if body is None:
        # The library reports both conditional outcomes as None. A 304 carries
        # the object's ETag; a 412 is an error response and does not.
        if "ETag" in headers:
            print("304 Not Modified - object unchanged", file=sys.stderr)
            return
        print("412 Precondition Failed - ETag mismatch", file=sys.stderr)
        sys.exit(1)


CP_USAGE = """
s3cp -- Program copies an object from one location to another.

Usage:
    s3cp [options] <src_bucket> <src_object> <dst_bucket> <dst_object> [--header=<header>]...

Without --header the copy keeps the source's metadata (Content-Type and the
like). With any --header, the given headers replace that metadata entirely.

Options:
    --host=<host>       Name of host.
    --port=<port>       Port to connect to.
    --creds=<creds>     Name of file to find aws access id and secret key.
    --http              Use HTTP instead of HTTPS (useful in VPCs).
"""


def cp_main(argv=None) -> None:
    args = docopt(CP_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        # No --header: copy the source's metadata along. Any --header: the
        # given headers replace the metadata entirely.
        req_headers: dict[str, str] | None = None
        for header in args.get("--header", []):
            try:
                (key, value) = header.split(":", 1)
            except ValueError:
                raise ValueError(f"Header '{header}' is not of form key:value")
            if req_headers is None:
                req_headers = {}
            req_headers[key] = value
        (status, headers) = s3.copy_object(
            args.get("<src_bucket>"),
            args.get("<src_object>"),
            args.get("<dst_bucket>"),
            args.get("<dst_object>"),
            req_headers,
        )
        print("HTTP Code: ", status)
        for header, value in headers:
            print(f"{header}: {value}")


HEAD_USAGE = """
s3head -- Program gets metadata on s3 object.

Usage:
    s3head [options] <bucket> <object>...

Options:
    --host=<host>       Name of host.
    --port=<port>       Port to connect to.
    --creds=<creds>     Name of file to find aws access id and secret key.
    --json              Print in json format.
    --http              Use HTTP instead of HTTPS (useful in VPCs).
"""


def head_main(argv=None) -> None:
    args = docopt(HEAD_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        for obj in args.get("<object>", []):
            headers = s3.head_object(args.get("<bucket>"), obj)
            if args.get("--json"):
                print(dumps({"object": obj, "headers": dict(headers)}))
            else:
                for header, value in headers:
                    print(f"{header}: {value}")


PUT_USAGE = """
s3put -- Program puts an object into s3.

Usage:
    s3put [options] [--header=<header>]... <bucket> <object> [<file>]

Options:
    --host=<host>           Name of host.
    --port=<port>           Port to connect to.
    --creds=<creds>         Name of file to find aws access id and secret key.
    --content-type=<type>   Content-Type to store with the object.
    --guess-content-type    Infer the Content-Type from <object>'s extension.
    --charset=<charset>     Record the text encoding of the bytes being sent,
                            e.g. utf-8. Stored as the charset of the Content-Type.
    --header=<header>       Extra header as key:value (repeatable).
    --no-checksum           Accepted for compatibility; has no effect. The body
                            is always sent with a SHA-256 checksum unless it is
                            a regular file, which S3 checks by Content-MD5.
    --create-only           Only upload if object doesn't exist (exit 1 if it does)
    --if-match=<etag>       Only upload if current ETag matches (optimistic locking)
    --http                  Use HTTP instead of HTTPS (useful in VPCs).

<file> is streamed from disk. Without <file> the body is read from stdin and
spooled to a temp file so it can be measured, hashed and retried; memory use
stays constant either way. Nothing about the content type is guessed without
the --guess-content-type flag.
"""


def get_input_fd(path: PathLike | None) -> BinaryIO:
    if path is None:
        return cast(
            BinaryIO, sys.stdin.buffer if hasattr(sys.stdin, "buffer") else sys.stdin
        )
    else:
        return open(path, "rb")


def put_main(argv=None) -> None:
    args = docopt(PUT_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    bucket: str = args["<bucket>"]
    key: str = args["<object>"]
    file_path = args.get("<file>")

    headers: dict[str, str] = {}
    for header in args.get("--header", []):
        try:
            (name, value) = header.split(":", 1)
            headers[name] = value
        except ValueError:
            raise ValueError(f"Header '{header}' is not of form key:value")

    # Content-Type has three sources; they must not disagree.
    content_type = args.get("--content-type")
    header_ct = next((v for k, v in headers.items() if k.lower() == "content-type"), None)
    if content_type and header_ct and content_type.strip() != header_ct.strip():
        raise ValueError(
            f"--content-type {content_type!r} disagrees with --header Content-Type {header_ct!r}"
        )
    if args.get("--guess-content-type"):
        if content_type or header_ct:
            raise ValueError("--guess-content-type cannot be combined with an explicit Content-Type")
        content_type = guess_content_type(key, b"")
    if content_type and not header_ct:
        headers["Content-Type"] = content_type

    # ETags from the command line may or may not carry their quotes.
    if_match = (args.get("--if-match") or "").strip('"') or None

    # A file is streamed from disk; stdin is handed to the library, which
    # spools it to a temp file so it can be measured, hashed and retried.
    source = open(file_path, "rb") if file_path is not None else nullcontext(get_input_fd(None))

    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3, source as data:
        try:
            (status, resp_headers) = s3.put_object(
                bucket,
                key,
                data,
                headers,
                if_none_match=bool(args.get("--create-only")),
                if_match=if_match,
                charset=args.get("--charset"),
            )
        except PreconditionFailed as e:
            print(f"412 Precondition Failed - {e.what or e.message}", file=sys.stderr)
            sys.exit(1)
        except S3Error as e:
            print(str(e).splitlines()[0], file=sys.stderr)
            sys.exit(1)
    print("HTTP Code: ", status)
    for header, value in resp_headers:
        print(f"{header}: {value}")


RM_USAGE = """
s3rm -- Program deletes s3 keys.

Usage:
    s3rm [options] <bucket> <object>...

Options:
    --host=<host>       Name of host.
    --port=<port>       Port to connect to.
    --creds=<creds>     Name of file to find aws access id and secret key.
    -v, --verbose       Be verbose when deleting files, showing them as they are removed.
    --batch=<batch>     Batch size for s3 queries [default: 500].
    --http              Use HTTP instead of HTTPS (useful in VPCs).
"""


def rm_main(argv=None) -> None:
    args = docopt(RM_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        batch_size_str = args.get("--batch")
        assert batch_size_str is not None  # docopt provides default string.
        for key, result in s3.delete_objects(
            args.get("<bucket>"),
            args.get("<object>"),
            int(batch_size_str),
            not args.get("--verbose"),
        ):
            print(key, result)


SIGN_USAGE = """
s3sign -- Sign an S3 form.

Usage:
    s3sign [options] <file>

Options:
    --creds=<creds>     Name of file to find aws access id and secret key.
"""


def sign_main(argv=None) -> None:
    args = docopt(SIGN_USAGE, argv)
    (_, secret_key) = load_creds(args.get("--creds"))
    file_path = args.get("<file>")
    assert file_path is not None  # docopt ensures required arg
    with open(file_path, "rb") as f:
        policy_document = f.read()
    policy = b64encode(policy_document)
    signature = sign(secret_key, policy)
    print(policy.decode())
    print(signature.decode())
