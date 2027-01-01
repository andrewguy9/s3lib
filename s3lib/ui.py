import os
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
    LIST_BUCKET_ALL_ATTRIBUTES,
    LIST_BUCKET_ATTRIBUTES,
    LIST_BUCKET_CHECKSUM_ATTRIBUTES,
    LIST_BUCKET_KEY,
    BadDigest,
    BodyMismatch,
    ChecksumMismatch,
    Connection,
    CommonPrefix,
    NotFound,
    PreconditionFailed,
    S3Error,
    TruncatedBody,
    _content_type_with_charset,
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
    --delimiter=<delimiter>  Group keys using this delimiter (requires a bucket).
    --batch=<batch>     Batch size for s3 queries [default: 1000].
    --json              One JSON object per line with every field S3 returned.
    --http              Use HTTP instead of HTTPS (useful in VPCs).

Without --fields each line is the key. With --fields the chosen fields are
tab-separated, in the order given; ETag is printed without its quotes, like
every other command. Keys may contain tabs and newlines, which the
tab-separated form cannot represent; use --json when that matters.

With --delimiter, text rows begin with PREFIX or OBJECT. Prefix rows contain
only the prefix; --fields applies to object rows. JSON rows include Type
(object or common_prefix), with Prefix for common prefixes.

Available fields:
    Standard: {LIST_BUCKET_ATTRIBUTES_STR}
    Checksums: {LIST_BUCKET_CHECKSUM_ATTRIBUTES_STR}

    Note: List only returns ChecksumAlgorithm and ChecksumType.
          Use s3head to get actual checksum values (SHA256, CRC64NVME, etc).

Exit status: 0; 1 on an S3 error or when the reader closed the pipe early
(s3ls bucket | head); 2 for an unknown field.
"""

# Exit statuses shared by the commands. 1 is any failure; 3 says a condition
# the caller asked for stopped the transfer, so scripts can tell a lost race
# from an error without parsing stderr.
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_CONDITION = 3


def _ls_record(obj: dict[str, str | None]) -> dict:
    """A listed object's fields as a script wants them: ETag unquoted, Size an int."""
    record: dict = dict(obj)
    if record.get("ETag"):
        record["ETag"] = record["ETag"].strip('"')
    size = record.get("Size")
    if isinstance(size, str) and size.isdigit():
        record["Size"] = int(size)
    return record


def _exit_on_broken_pipe() -> None:
    """The reader went away (s3ls bucket | head). Leave quietly: point stdout at
    /dev/null so the interpreter's final flush does not complain, and exit 1."""
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
    except (OSError, ValueError, AttributeError):
        pass
    sys.exit(EXIT_FAILURE)


def ls_main(argv=None) -> None:
    args = docopt(LS_USAGE, argv)
    delimiter = args.get("--delimiter")
    if delimiter is not None and not args.get("<bucket>"):
        print("--delimiter requires a bucket.", file=sys.stderr)
        sys.exit(EXIT_USAGE)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    fields: list[str] = args.get("<field>") or [LIST_BUCKET_KEY]
    unknown = [f for f in fields if f not in LIST_BUCKET_ALL_ATTRIBUTES]
    if unknown:
        print(
            f"Unknown field(s): {', '.join(unknown)}. "
            f"Available: {', '.join(LIST_BUCKET_ALL_ATTRIBUTES)}",
            file=sys.stderr,
        )
        sys.exit(EXIT_USAGE)

    try:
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
                    batch_size=int(args["--batch"]),
                    delimiter=delimiter,
                )
                for obj in objs:
                    if isinstance(obj, CommonPrefix):
                        if args.get("--json"):
                            print(dumps({"Type": "common_prefix", "Prefix": obj.prefix}), file=outfile)
                        else:
                            print(f"PREFIX\t{obj.prefix}", file=outfile)
                        continue
                    record = _ls_record(obj)
                    if delimiter is not None:
                        record["Type"] = "object"
                    if args.get("--json"):
                        print(dumps(record), file=outfile)
                    else:
                        # Empty string for a field S3 did not send (e.g. no checksum);
                        # a Size of 0 is still "0".
                        cells = ["" if record.get(f) is None else str(record[f]) for f in fields]
                        if delimiter is not None:
                            cells.insert(0, "OBJECT")
                        print("\t".join(cells), file=outfile)
            else:
                for name in s3.list_buckets():
                    print(name, file=outfile)
    except S3Error as e:
        print(str(e).splitlines()[0], file=sys.stderr)
        sys.exit(EXIT_FAILURE)
    except BrokenPipeError:
        _exit_on_broken_pipe()


GET_USAGE = """
s3get -- Program reads an object in an s3 bucket.

Usage:
    s3get [options] <bucket> <key> [<file>]

Options:
    --host=<host>           Name of host.
    --port=<port>           Port to connect to.
    --creds=<creds>         Name of file to find aws access id and secret key.
    --no-verify-checksum    Disable checksum verification
    --if-match=<etag>       Only download if the object's ETag still matches.
    --if-none-match=<etag>  Only download if the object's ETag differs (refresh).
    --etag-file=<path>      Also write the object's ETag, unquoted, to this file.
    --range=<range>         Byte range to fetch, e.g. 0-499, 500-, -999
    --http                  Use HTTP instead of HTTPS (useful in VPCs).

With <file> the body is written there and the object's ETag is printed on
stdout, unquoted, ready for a later --if-match or --if-none-match. Without
<file> the body itself goes to stdout; use --etag-file to capture the ETag.

Exit status: 0 downloaded; 3 the condition stopped the download and nothing
was written, because the object has changed (--if-match) or has not
(--if-none-match); 1 any other failure.

The body is checked against the checksum S3 holds for the object as it is
written. On a mismatch or a truncated download <file> is removed and the exit
status is 1; when writing to stdout, whatever was already written stays.
Byte ranges carry no checksum and are not checked.
"""


def _etag_arg(value: str | None) -> str | None:
    """ETags from the command line may or may not carry their quotes."""
    return (value or "").strip('"') or None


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

    if_match = _etag_arg(args.get("--if-match"))
    if_none_match = _etag_arg(args.get("--if-none-match"))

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
            sys.exit(EXIT_FAILURE)
        except S3Error as e:
            print(str(e).splitlines()[0], file=sys.stderr)
            sys.exit(EXIT_FAILURE)

    if body is None:
        # The library reports both conditional outcomes as None. A 304 carries
        # the object's ETag; a 412 is an error response and does not.
        if "ETag" in headers:
            print("Not downloaded: object unchanged", file=sys.stderr)
        else:
            print("Not downloaded: object has changed", file=sys.stderr)
        sys.exit(EXIT_CONDITION)

    etag = headers.get("ETag", "").strip('"')
    if args.get("--etag-file"):
        Path(args["--etag-file"]).write_text(etag + "\n")
    if file_path is not None:
        print(etag)


CP_USAGE = """
s3cp -- Program copies an object from one location to another.

Usage:
    s3cp [options] <src_bucket> <src_object> <dst_bucket> <dst_object>

Options:
    --host=<host>               Name of host.
    --port=<port>               Port to connect to.
    --creds=<creds>             Name of file to find aws access id and secret key.
    --content-type=<type>       Store this Content-Type on the copy instead of the source's.
    --charset=<charset>         Record this text encoding on the copy.
    --src-if-match=<etag>       Copy only if the source's ETag still matches.
    --src-if-none-match=<etag>  Copy only if the source has changed since this ETag.
    --create-only               Copy only if the destination does not exist.
    --if-match=<etag>           Replace the destination only if its ETag still matches.
    --json                      Print the result as one JSON object instead of the ETag.
    --http                      Use HTTP instead of HTTPS (useful in VPCs).

The copy keeps the source's metadata (Content-Type, charset, user metadata)
unless --content-type or --charset is given, in which case the copy's metadata
is exactly that Content-Type and nothing else is carried over.

On success the copy's ETag is printed on stdout, unquoted. With --json the
line is an object with src_bucket, src_key, dst_bucket, dst_key, etag,
version_id, checksum and content_type.

Exit status: 0 copied; 3 a condition stopped the copy and nothing was
written; 1 any other failure.
"""


def cp_main(argv=None) -> None:
    args = docopt(CP_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    src_bucket, src_key = args["<src_bucket>"], args["<src_object>"]
    dst_bucket, dst_key = args["<dst_bucket>"], args["<dst_object>"]
    content_type = args.get("--content-type")
    charset = args.get("--charset")

    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        try:
            result = s3.copy_object2(
                src_bucket,
                src_key,
                dst_bucket,
                dst_key,
                content_type=content_type,
                charset=charset,
                src_if_match=_etag_arg(args.get("--src-if-match")),
                src_if_none_match=_etag_arg(args.get("--src-if-none-match")),
                if_none_match=bool(args.get("--create-only")),
                if_match=_etag_arg(args.get("--if-match")),
            )
        except S3Error as e:
            print(str(e).splitlines()[0], file=sys.stderr)
            sys.exit(EXIT_FAILURE)

    if result is None:
        print("Not copied: a condition did not hold", file=sys.stderr)
        sys.exit(EXIT_CONDITION)
    if args.get("--json"):
        stored_type = None
        if content_type is not None or charset is not None:
            stored_type = _content_type_with_charset(content_type, charset)
        print(dumps({
            "src_bucket": src_bucket,
            "src_key": src_key,
            "dst_bucket": dst_bucket,
            "dst_key": dst_key,
            "etag": result["etag"],
            "version_id": result["version_id"],
            "checksum": result["checksum"],
            "content_type": stored_type,  # None: the source's was kept
        }))
    else:
        print(result["etag"])


HEAD_USAGE = """
s3head -- Program gets metadata on s3 object.

Usage:
    s3head [options] <bucket> <object>...

Options:
    --host=<host>       Name of host.
    --port=<port>       Port to connect to.
    --creds=<creds>     Name of file to find aws access id and secret key.
    --etag              Print only each object's ETag, unquoted, one per line.
    --json              Print one JSON object per line.
    --raw               Print the raw response headers instead.
    --http              Use HTTP instead of HTTPS (useful in VPCs).

By default each object is described in named fields: key, etag, size,
content-type, last-modified, version-id, storage-class, checksum and any
user metadata (x-amz-meta-*), with a blank line between objects. --json gives
the same fields plus "headers", the raw response headers.

Exit status: 0 all objects described; 1 if any was missing or failed, after
the rest have been printed.
"""


def _describe_object(bucket: str, key: str, headers: list[tuple[str, str]]) -> dict:
    """Lift an object's HEAD headers into named fields."""
    h = {name.lower(): value for name, value in headers}
    checksum = None
    for name, value in h.items():
        if name.startswith("x-amz-checksum-") and name != "x-amz-checksum-type":
            checksum = {
                "algorithm": name[len("x-amz-checksum-"):].upper(),
                "value": value,
                "type": h.get("x-amz-checksum-type", "FULL_OBJECT"),
            }
            break
    size = h.get("content-length")
    return {
        "bucket": bucket,
        "key": key,
        "etag": h.get("etag", "").strip('"'),
        "size": int(size) if size is not None and size.isdigit() else None,
        "content_type": h.get("content-type"),
        "last_modified": h.get("last-modified"),
        "version_id": h.get("x-amz-version-id"),
        "storage_class": h.get("x-amz-storage-class", "STANDARD"),
        "checksum": checksum,
        "metadata": {
            name[len("x-amz-meta-"):]: value
            for name, value in h.items()
            if name.startswith("x-amz-meta-")
        },
    }


def _print_description(d: dict) -> None:
    checksum = d["checksum"]
    rows = [
        ("key", d["key"]),
        ("etag", d["etag"]),
        ("size", d["size"]),
        ("content-type", d["content_type"]),
        ("last-modified", d["last_modified"]),
        ("version-id", d["version_id"]),
        ("storage-class", d["storage_class"]),
        ("checksum", f"{checksum['algorithm']} {checksum['value']} ({checksum['type']})" if checksum else None),
    ]
    for name, value in rows:
        if value is not None:
            print(f"{name + ':':<15}{value}")
    for name, value in sorted(d["metadata"].items()):
        print(f"{'meta ' + name + ':':<15}{value}")


def head_main(argv=None) -> None:
    args = docopt(HEAD_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    bucket: str = args["<bucket>"]
    failed = False
    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        for i, key in enumerate(args["<object>"]):
            try:
                headers = s3.head_object(bucket, key)
            except S3Error as e:
                print(f"{key}: {str(e).splitlines()[0]}", file=sys.stderr)
                failed = True
                continue
            d = _describe_object(bucket, key, headers)
            if args.get("--etag"):
                print(d["etag"])
            elif args.get("--json"):
                print(dumps(dict(d, headers=dict(headers))))
            elif args.get("--raw"):
                for name, value in headers:
                    print(f"{name}: {value}")
            else:
                if i:
                    print()
                _print_description(d)
    if failed:
        sys.exit(EXIT_FAILURE)


PUT_USAGE = """
s3put -- Program puts an object into s3.

Usage:
    s3put [options] <bucket> <object> [<file>]

Options:
    --host=<host>           Name of host.
    --port=<port>           Port to connect to.
    --creds=<creds>         Name of file to find aws access id and secret key.
    --content-type=<type>   Content-Type to store with the object.
    --guess-content-type    Infer the Content-Type from <object>'s extension.
    --charset=<charset>     Record the text encoding of the bytes being sent,
                            e.g. utf-8. Stored as the charset of the Content-Type.
    --md5=<hex>             The body's MD5 as 32 hex digits, as md5 -q prints it.
                            S3 checks the bytes it received against it and
                            stores nothing if they differ.
    --sha256=<hex>          The body's SHA-256 as 64 hex digits, as shasum -a 256
                            prints it. Checked like --md5, and also recorded as
                            the object's checksum, which s3get verifies.
    --create-only           Only upload if the object doesn't exist.
    --if-match=<etag>       Only upload if the object's ETag still matches.
    --json                  Print the result as one JSON object instead of the ETag.
    --http                  Use HTTP instead of HTTPS (useful in VPCs).

On success the new object's ETag is printed on stdout, without quotes, ready
for a later --if-match. For a single-part upload the ETag is the body's MD5,
so with --md5 it equals the value given. With --json the line is instead an object with bucket,
key, etag, version_id, checksum (SHA-256, base64; null for a file upload
without --sha256)
and content_type.

Exit status: 0 stored; 3 the object exists (--create-only) or has changed
(--if-match) and nothing was written; 1 any other failure, including a body
that did not match --md5 or --sha256.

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


def _digest_arg(args, flag: str, size: int, tool: str) -> bytes | None:
    """A digest given on the command line as hex, quotes optional; None if absent.
    Anything but exactly ``size`` bytes of hex is a usage error."""
    if not args.get(flag):
        return None
    try:
        digest = bytes.fromhex(_etag_arg(args[flag]) or "")
    except ValueError:
        digest = b""
    if len(digest) != size:
        print(f"{flag} must be {size * 2} hex digits, as {tool} prints: {args[flag]!r}", file=sys.stderr)
        sys.exit(EXIT_USAGE)
    return digest


def put_main(argv=None) -> None:
    args = docopt(PUT_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    bucket: str = args["<bucket>"]
    key: str = args["<object>"]
    file_path = args.get("<file>")

    content_type = args.get("--content-type")
    if args.get("--guess-content-type"):
        if content_type:
            raise ValueError("--guess-content-type cannot be combined with --content-type")
        content_type = guess_content_type(key, b"")

    md5_hint = _digest_arg(args, "--md5", 16, "md5 -q")
    sha256_hint = _digest_arg(args, "--sha256", 32, "shasum -a 256")

    # A file is streamed from disk; stdin is handed to the library, which
    # spools it to a temp file so it can be measured, hashed and retried.
    source = open(file_path, "rb") if file_path is not None else nullcontext(get_input_fd(None))

    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3, source as data:
        try:
            result = s3.put_object2(
                bucket,
                key,
                data,
                if_none_match=bool(args.get("--create-only")),
                if_match=_etag_arg(args.get("--if-match")),
                charset=args.get("--charset"),
                content_type=content_type,
                md5_hint=md5_hint,
                sha256_hint=sha256_hint,
            )
        except BodyMismatch as e:
            flag = "--md5" if isinstance(e, BadDigest) else "--sha256"
            print(f"Not stored: the body did not match {flag}", file=sys.stderr)
            sys.exit(EXIT_FAILURE)
        except S3Error as e:
            print(str(e).splitlines()[0], file=sys.stderr)
            sys.exit(EXIT_FAILURE)

    if result is None:
        what = "object already exists" if args.get("--create-only") else "object has changed"
        print(f"Not stored: {what}", file=sys.stderr)
        sys.exit(EXIT_CONDITION)
    if args.get("--json"):
        print(dumps({
            "bucket": bucket,
            "key": key,
            "etag": result["etag"],
            "version_id": result["version_id"],
            "checksum": result["checksum"],
            "content_type": content_type,
        }))
    else:
        print(result["etag"])


RM_USAGE = """
s3rm -- Program deletes s3 keys.

Usage:
    s3rm [options] <bucket> <object>...

Options:
    --host=<host>       Name of host.
    --port=<port>       Port to connect to.
    --creds=<creds>     Name of file to find aws access id and secret key.
    --if-match=<etag>   Only delete if the object's ETag still matches. Takes
                        exactly one <object>.
    -v, --verbose       Print each key as it is deleted.
    --batch=<batch>     Batch size for s3 queries [default: 500].
    --http              Use HTTP instead of HTTPS (useful in VPCs).

Without --if-match, deletes are idempotent: a key that does not exist is
reported like one that did. A key S3 refuses is reported on stderr with S3's
reason and the rest are still deleted.

Exit status: 0 everything deleted; 3 the --if-match condition stopped the
delete because the object has changed or no longer exists; 1 any other
failure, after the remaining keys have been tried.
"""


def rm_main(argv=None) -> None:
    args = docopt(RM_USAGE, argv)
    (access_id, secret_key) = load_creds(args.get("--creds"))
    use_ssl = not args.get("--http")
    bucket: str = args["<bucket>"]
    keys: list[str] = args["<object>"]
    verbose = bool(args.get("--verbose"))
    if_match = _etag_arg(args.get("--if-match"))
    if if_match and len(keys) != 1:
        print("--if-match takes exactly one <object>", file=sys.stderr)
        sys.exit(EXIT_USAGE)

    with Connection(
        access_id, secret_key, args.get("--host"), args.get("--port"), use_ssl=use_ssl
    ) as s3:
        if if_match:
            # One key, one ETag: the single delete gives the full answer,
            # including "gone", which a bulk delete would report as deleted.
            try:
                s3.delete_object(bucket, keys[0], if_match=if_match)
            except PreconditionFailed:
                print(f"Not deleted: {keys[0]} has changed", file=sys.stderr)
                sys.exit(EXIT_CONDITION)
            except NotFound:
                print(f"Not deleted: {keys[0]} no longer exists", file=sys.stderr)
                sys.exit(EXIT_CONDITION)
            except S3Error as e:
                print(f"{keys[0]}: {str(e).splitlines()[0]}", file=sys.stderr)
                sys.exit(EXIT_FAILURE)
            if verbose:
                print(keys[0])
            return

        failed = False
        try:
            for outcome in s3.delete_objects2(
                bucket, keys, batch_size=int(args["--batch"]), quiet=not verbose
            ):
                if outcome.deleted:
                    print(outcome.key)  # only arrives with --verbose
                else:
                    failed = True
                    print(f"{outcome.key}: {outcome.code}: {outcome.message}", file=sys.stderr)
        except S3Error as e:
            print(str(e).splitlines()[0], file=sys.stderr)
            sys.exit(EXIT_FAILURE)
    if failed:
        sys.exit(EXIT_FAILURE)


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
