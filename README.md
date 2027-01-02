# S3Lib

Python library and collection of command line programs for interfacing with AWS S3.
Uses buffering and fixed memory usage, where possible, so that operations on large buckets and objects are safe and easy.

## Features

- Memory-efficient streaming for large objects
- Batch operations for large buckets
- Support for custom S3-compatible endpoints
- Simple credential management
- Both library and CLI interfaces

## Installation

```bash
pip install s3lib
```

## Configuration

S3Lib supports multiple authentication methods (in order of precedence):

1. **Command-line argument**: Use `--creds <path>` to specify a credentials file
2. **Environment variables**: Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
3. **Credentials file**: Create `~/.s3` with your credentials (default)

### Credentials File Format

Create a file at `~/.s3` (or any path you specify) with:

```
<AWS_ACCESS_KEY_ID>
<AWS_SECRET_ACCESS_KEY>
```

Example:

```
AKIAIOSFODNN7EXAMPLE
wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
```

## Command Line Utilities

### s3ls - List buckets or objects

List all buckets:

```bash
s3ls
```

List objects in a bucket, one key per line, however many there are:

```bash
s3ls mybucket
s3ls mybucket --prefix logs/2024/
```

Browse grouped prefixes without enumerating every object beneath them:

```bash
s3ls mybucket --prefix photos/ --delimiter /
# PREFIX  photos/2025/
# PREFIX  photos/2026/
# OBJECT  photos/index.json
```

With `--delimiter`, text rows start with `PREFIX` or `OBJECT`, followed by a tab.
`--fields` selects columns for object rows; prefix rows contain only the prefix.
JSON object rows contain `Key` and object metadata; prefix rows contain only
`Prefix`, matching S3's field names. Without a delimiter, CLI output is unchanged.
The delimiter is passed directly to S3, including non-slash strings such as `::`.
S3 returns grouped keys as `CommonPrefixes` entries, separate from the actual
objects in `Contents`. s3lib merges the two collections into lexicographic key
order for general-purpose buckets.
S3 directory buckets support only `/` as a delimiter.

Choose fields. They come tab-separated in the order given, with the ETag unquoted like every other command prints it:

```bash
s3ls mybucket --fields Key Size ETag
```

One JSON object per line with every field S3 returned. Keys may contain tabs and newlines, which only this form can carry:

```bash
s3ls --json mybucket
```

Available object fields: Key, LastModified, ETag, Size, StorageClass, ChecksumAlgorithm, ChecksumType. A misspelled field is an error, not an empty column.

Options:

- `--host HOST` - Custom S3 endpoint hostname
- `--port PORT` - Custom port
- `--output FILE` - Write output to file
- `--creds FILE` - Path to credentials file
- `--mark MARKER` - Start listing from this key
- `--prefix PREFIX` - Filter by prefix
- `--delimiter DELIMITER` - Group keys by delimiter (requires a bucket)
- `--batch SIZE` - Batch size for API calls (default: 1000)
- `--json` - One JSON object per line
- `--http` - Use HTTP instead of HTTPS

Exit status: 0; 1 on an S3 error or when the reader closes the pipe early (`s3ls mybucket | head`); 2 for an unknown field.

### s3get - Download objects

Download an object to a file. The object's ETag is printed, unquoted, ready for a later condition:

```bash
etag=$(s3get mybucket myfile.txt local-file.txt)
```

Download to stdout. The body is stdout, so capture the ETag with `--etag-file` if you need it:

```bash
s3get mybucket logs/app.log | grep ERROR
s3get --etag-file app.log.etag mybucket logs/app.log > app.log
```

Conditional downloads exit 3, and write nothing, when the condition stops them:

```bash
s3get --if-none-match "$etag" mybucket myfile.txt local-file.txt  # 3 if unchanged: keep what you have
s3get --if-match "$etag" mybucket myfile.txt local-file.txt       # 3 if it changed since you read it
```

The body is checked against the checksum S3 holds as it is written. On a
mismatch or a truncated download the file is removed and the exit status is 1.
Byte ranges carry no checksum and are not checked.

Options:

- `--host HOST` - Custom S3 endpoint hostname
- `--port PORT` - Custom port
- `--creds FILE` - Path to credentials file
- `--no-verify-checksum` - Skip the checksum check
- `--if-match ETAG` / `--if-none-match ETAG` - Conditional download; quotes on the ETag are optional
- `--etag-file PATH` - Also write the ETag to a file
- `--range START-END` - Fetch only a byte range (e.g. `0-499`, `500-`, `-999`)
- `--http` - Use HTTP instead of HTTPS

Exit status: 0 downloaded, 3 a condition stopped the download, 1 any other failure.

### Scripting with ETags

`s3get` and `s3put` speak the ETag the same way, a bare token on stdout, and both exit 3 when a condition stops them. Two patterns fall out.

Optimistic locking: read, work, write back only if nobody else did, retry on a lost race.

```bash
etag=$(s3get mybucket config.json work.json) || exit 1
./do_work work.json new.json
until new_etag=$(s3put --if-match "$etag" mybucket config.json new.json); do
    [ $? -eq 3 ] || exit 1                        # a real failure, not a race
    etag=$(s3get mybucket config.json work.json)  # someone else won; start over
    ./do_work work.json new.json
done
```

Cache refresh, with no state besides the file itself: download only if the object differs from the copy on disk, and work only when it did.

```bash
if s3get --if-none-match "$(md5 -q config.json)" mybucket config.json config.json; then
    ./do_work config.json new.json
    s3put mybucket config.json new.json
fi
```

The second pattern relies on the ETag being the body's MD5, which holds for single-part uploads without SSE-KMS or customer keys; everything s3lib writes qualifies. For an object written another way the condition simply never matches, so you download every time and never miss a change.

### s3put - Upload objects

Upload a file. It is streamed from disk; memory use does not depend on its size. On success the new object's ETag is printed, unquoted, ready for a later `--if-match`:

```bash
etag=$(s3put mybucket remote-file.txt local-file.txt)
```

Upload from stdin. The stream is spooled to a temp file so it can be measured, hashed and retried:

```bash
echo "Hello World" | s3put mybucket hello.txt
```

Say what the bytes are. Nothing is guessed unless you ask:

```bash
s3put --content-type audio/mpeg mybucket song.mp3 song.mp3
s3put --charset utf-8 mybucket notes.txt notes.txt           # stored as text/plain; charset=utf-8
s3put --guess-content-type mybucket report.json report.json  # from the key's extension
```

Conditional uploads exit 3, and write nothing, when the condition does not hold:

```bash
s3put --md5 "$(md5 -q big.bin)" mybucket big.bin big.bin  # S3 refuses a body that differs
s3put --sha256 "$(shasum -a 256 big.bin | cut -d' ' -f1)" mybucket big.bin big.bin  # refused if different, and recorded
s3put --create-only mybucket lock lock               # 3 if it already exists
s3put --if-match "$etag" mybucket config.json new.json  # 3 if it changed since you read it
```

`--json` prints one object instead of the ETag: `bucket`, `key`, `etag`, `version_id`, `checksum` (the SHA-256 S3 confirmed, or `null` for a file upload without `--sha256`) and `content_type`.

Options:

- `--host HOST` - Custom S3 endpoint hostname
- `--port PORT` - Custom port
- `--creds FILE` - Path to credentials file
- `--content-type TYPE` - Content-Type to store with the object
- `--guess-content-type` - Infer the Content-Type from the key's extension
- `--charset CHARSET` - Record the text encoding of the bytes being sent
- `--md5 HEX` - The body's MD5 as `md5 -q` prints it; S3 checks the received bytes and stores nothing on a mismatch (exit 1)
- `--sha256 HEX` - The body's SHA-256 as `shasum -a 256` prints it; checked the same way and recorded as the object's checksum
- `--create-only` / `--if-match ETAG` - Conditional upload; quotes on the ETag are optional
- `--json` - Structured output
- `--http` - Use HTTP instead of HTTPS

Exit status: 0 stored, 3 a condition stopped the upload, 1 any other failure.

### s3head - Get object metadata

Describe objects in named fields: key, etag, size, content-type, last-modified, version-id, storage-class, checksum and any user metadata:

```bash
s3head mybucket file1.txt file2.txt
```

Just the ETag, for scripts:

```bash
etag=$(s3head --etag mybucket file.txt)
```

One JSON object per line, with the same fields plus the raw response headers under `headers`:

```bash
s3head --json mybucket file.txt
```

Options:

- `--host HOST` - Custom S3 endpoint hostname
- `--port PORT` - Custom port
- `--creds FILE` - Path to credentials file
- `--etag` - Print only the ETag, unquoted
- `--json` - One JSON object per line
- `--raw` - Print the raw response headers instead
- `--http` - Use HTTP instead of HTTPS

Exit status: 0 all described, 1 if any object was missing or failed; the others are still printed.

### s3cp - Copy objects

Copy an object within or between buckets. The copy keeps the source's metadata, and its ETag is printed:

```bash
etag=$(s3cp source-bucket source-key dest-bucket dest-key)
```

Give the copy a different Content-Type. The copy's metadata is then exactly that, nothing else is carried over:

```bash
s3cp --content-type text/csv --charset utf-8 mybucket old.txt mybucket new.csv
```

Conditions, on either end. Exit 3 and nothing written if one does not hold:

```bash
s3cp --src-if-match "$etag" mybucket src mybucket dst   # copy exactly the version you saw
s3cp --create-only mybucket src mybucket dst           # only if dst does not exist
s3cp --if-match "$dst_etag" mybucket src mybucket dst  # replace dst only if unchanged
```

Options:

- `--host HOST` - Custom S3 endpoint hostname
- `--port PORT` - Custom port
- `--creds FILE` - Path to credentials file
- `--content-type TYPE` / `--charset CHARSET` - Replace the copy's metadata with this Content-Type
- `--src-if-match ETAG` / `--src-if-none-match ETAG` - Conditions on the source
- `--create-only` / `--if-match ETAG` - Conditions on the destination
- `--json` - Structured output: the buckets and keys, `etag`, `version_id`, `checksum`, `content_type`
- `--http` - Use HTTP instead of HTTPS

Exit status: 0 copied, 3 a condition stopped the copy, 1 any other failure.

### s3rm - Delete objects

Delete objects. Deletes are idempotent: a key that does not exist is reported like one that did:

```bash
s3rm mybucket file1.txt file2.txt
```

Delete only the version you saw. Exit 3 if it has changed or is already gone:

```bash
s3rm --if-match "$etag" mybucket file.txt
```

Show each key as it is deleted, and choose the batch size for large lists:

```bash
s3rm --verbose --batch 100 mybucket file*.txt
```

A key S3 refuses is reported on stderr with S3's reason, the rest are still deleted, and the exit status is 1.

Options:

- `--host HOST` - Custom S3 endpoint hostname
- `--port PORT` - Custom port
- `--creds FILE` - Path to credentials file
- `--if-match ETAG` - Conditional delete of exactly one object; quotes on the ETag are optional
- `-v, --verbose` - Print each key as it is deleted
- `--batch SIZE` - Batch size for delete operations (default: 500)
- `--http` - Use HTTP instead of HTTPS

Exit status: 0 everything deleted, 3 the `--if-match` condition stopped the delete, 1 any other failure.

### s3sign - Sign S3 forms

Sign a policy document for browser-based uploads:

```bash
s3sign policy.json
```

This outputs the base64-encoded policy and signature.

Options:

- `--creds FILE` - Path to credentials file

## Python Library API

### Connection Lifecycle

`Connection` must be used as a context manager. Calling methods outside of a `with` block raises `ConnectionLifecycleError`. The connection is established lazily on first use and closed when the `with` block exits.

```python
from s3lib import Connection

access_id = "AKIAIOSFODNN7EXAMPLE"
secret = b"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

with Connection(access_id, secret) as s3:
    for bucket in s3.list_buckets():
        print(bucket)
```

**Unconsumed responses**: If `get_object2` returns a stream and the `Connection` context exits before that stream is consumed, `ConnectionLifecycleError` is raised. Always close the stream before letting the connection exit:

```python
with Connection(access_id, secret) as s3:
    stream, headers = s3.get_object2("mybucket", "file.txt")
    with stream:               # stream must be closed inside the connection block
        data = stream.read()
```

### Downloading Objects

#### get_object2 (recommended)

`get_object2` returns `(S3ByteStream, headers)` on success, or `(None, headers)` when a conditional request produces no body (304 Not Modified or 412 Precondition Failed).

```python
with Connection(access_id, secret) as s3:
    # Simple download
    stream, headers = s3.get_object2("mybucket", "file.txt")
    with stream:
        data = stream.read()

    # Conditional download — skip if unchanged (caching)
    stream, headers = s3.get_object2("mybucket", "file.txt", if_none_match=cached_etag)
    if stream is None:
        pass  # 304 Not Modified — use cached copy
    else:
        with stream:
            data = stream.read()

    # Conditional download — only if ETag still matches
    stream, headers = s3.get_object2("mybucket", "file.txt", if_match=expected_etag)
    if stream is None:
        pass  # 412 Precondition Failed — object has changed
    else:
        with stream:
            data = stream.read()
```

**Asking for the body in another form.** The default returns a stream and never holds the object in memory. For small objects, `into=` reads the body for you and the first element becomes that type. Conditional responses still return `None` in the first position whatever `into` is.

```python
with Connection(access_id, secret) as s3:
    data, headers = s3.get_object2("mybucket", "file.bin", into=bytes)

    # Text: the charset comes from the stored Content-Type (see put_object2's charset=)
    text, headers = s3.get_object2("mybucket", "notes.txt", into=str)

    # Text stored without a charset: say what it is. Never guessed.
    text, headers = s3.get_object2("mybucket", "legacy.txt", into=str, charset="cp1252")
```

With `into=str`, a `charset=` that disagrees with the stored Content-Type raises `ValueError`, and so does an object whose Content-Type carries no charset when none is given. Bytes are decoded exactly as stored: no newline translation.

For large objects, `into=` can also be a destination. The body is copied in chunks, so memory stays O(1), and the first element is the number of bytes written.

```python
from pathlib import Path

with Connection(access_id, secret) as s3:
    # A Path is opened "wb", written and closed; an existing file is overwritten
    n, headers = s3.get_object2("mybucket", "big.iso", into=Path("big.iso"))

    # A binary writable receives the bytes and is left open
    n, headers = s3.get_object2("mybucket", "big.iso", into=sys.stdout.buffer)

    # A text-mode writable receives the stored bytes through its .buffer; its
    # encoding must agree with the object's charset. Nothing is transcoded.
    with open("notes.txt", "w", encoding="utf-8", newline="") as f:
        n, headers = s3.get_object2("mybucket", "notes.txt", into=f)
```

These are the inverse of what `put_object2` accepts: a Path, a binary handle, or a text handle, with the same rule that the library never guesses or rewrites an encoding.

**Integrity.** `get_object2` asks S3 for the object's checksum and verifies the body against it as the bytes stream past, at no memory cost. SHA-256, SHA-1 and CRC32 are checked; CRC32C and CRC64NVME need a native library and are skipped, as are byte-range fetches, which carry no checksum. A mismatch raises `s3lib.ChecksumMismatch`, a `ValueError`, before `into=` returns anything, or from the `read()` that completes a stream, whether that is the one returning `b""` or a single `read()` that takes the whole body. Either way it happens inside the `with` block, which is what makes the temp-file pattern safe: write inside the block, rename after it, and a corrupt or truncated download is never renamed into place.

```python
stream, headers = s3.get_object2("mybucket", "big.bin")
with open(tmp_path, "wb") as f, stream:
    while chunk := stream.read(1 << 20):
        f.write(chunk)          # ChecksumMismatch raises here, on the last chunk
os.replace(tmp_path, final_path)  # only reached for a verified body
```

A body cut short in transit raises `s3lib.TruncatedBody`, also a `ValueError`, from `read()`, with or without a checksum to compare against. A stream that is not read to the end is not verified. Pass `verify=False` to skip the check.

#### get_object3: the object described, not its headers

`get_object3` takes the same arguments as `get_object2`, keyword-only, and returns one `GetResult` instead of a `(body, headers)` tuple. The body is in the form `into=` asks for; everything else is the object's metadata as named fields:

```python
r = s3.get_object3("mybucket", "config.json", into=str)
r.body            # the text, decoded with the stored charset
r.etag            # unquoted, ready for if_match / if_none_match
r.size, r.content_type, r.charset, r.last_modified, r.storage_class
r.metadata        # user metadata, {"owner": "andrew"}; the x-amz-meta- prefix removed
r.checksum        # Checksum(algorithm="SHA256", value=..., type="FULL_OBJECT"), or None
r.verified        # True: the body was checked against r.checksum before returning
r.version_id, r.request_id
r.headers         # the raw response headers, for anything not lifted
```

A condition that stops the download is reported in the caller's terms rather than as a `None` that could mean either:

```python
r = s3.get_object3("mybucket", "config.json", into=Path("config.json"), if_none_match=etag)
if r.outcome is GetOutcome.UNCHANGED:   # you already have this version; the file was not touched
    ...
r = s3.get_object3("mybucket", "config.json", into=bytes, if_match=etag)
if r.outcome is GetOutcome.CHANGED:     # no longer the version you saw
    ...
r.downloaded                            # the boolean form of outcome
```

With the default stream form, `r.body` is an `S3ByteStream` and `r.verified` is `False` because the check happens as the stream is read, as described above. `GetResult` is generic over the body type, so `get_object3(..., into=str)` is typed as `GetResult[str]`.

#### get_object (low-level)

`get_object` returns the raw `HTTPResponse`. Conditional responses (304, 412) are returned as status codes — no exception is raised.

```python
with Connection(access_id, secret) as s3:
    # Conditional download — check status to detect unchanged object
    response = s3.get_object("mybucket", "file.txt", if_none_match=cached_etag)
    if response.status == 304:
        pass  # Not Modified — use cached copy
    else:
        data = response.read()

    # Conditional download — check status to detect changed object
    response = s3.get_object("mybucket", "file.txt", if_match=expected_etag)
    if response.status == 412:
        pass  # Precondition Failed — object has changed
    else:
        data = response.read()
```

### S3ByteStream

`get_object2` returns an `S3ByteStream` context manager. It must always be used with `with`:

- **Full consumption**: when `.read()` returns `b""` (EOF), the underlying HTTP connection is kept alive and returned to a healthy state for reuse.
- **Early exit**: when the `with` block exits before the stream is exhausted, the underlying socket is closed.

```python
# Incremental read — stream a large object to disk
with Connection(access_id, secret) as s3:
    stream, headers = s3.get_object2("mybucket", "largefile.bin")
    with stream, open("local-large.bin", "wb") as f:
        while chunk := stream.read(65536):
            f.write(chunk)
```

### Byte Range Fetching

Request only a portion of an object using `byte_range=(start, end)`. The tuple maps directly onto the HTTP `Range` header and follows HTTP's rules ([RFC 9110 §14.1.2](https://www.rfc-editor.org/rfc/rfc9110#section-14.1.2)): positions are inclusive, 0-based byte offsets; `None` at the end means "to the end of the object"; `None` at the start makes it a *suffix range*, where the second number is a length counted from the end.

| `byte_range` | Header sent | Fetches |
|---|---|---|
| `(0, 499)` | `bytes=0-499` | the first 500 bytes |
| `(500, 999)` | `bytes=500-999` | bytes 500 through 999 |
| `(500, None)` | `bytes=500-` | byte 500 to the end |
| `(None, 500)` | `bytes=-500` | the **last** 500 bytes |
| `(0, None)` | `bytes=0-` | the whole object, as a 206 |

`(None, None)` is not a valid HTTP range; omit `byte_range` instead. Range responses carry no checksum, so they are not verified.

```python
with Connection(access_id, secret) as s3:
    # First 500 bytes
    stream, headers = s3.get_object2("mybucket", "file.bin", byte_range=(0, 499))
    with stream:
        data = stream.read()

    # From byte 4096 to end of object
    stream, headers = s3.get_object2("mybucket", "file.bin", byte_range=(4096, None))
    with stream:
        tail = stream.read()

    # The last 1024 bytes
    stream, headers = s3.get_object2("mybucket", "file.bin", byte_range=(None, 1024))
    with stream:
        trailer = stream.read()
```

### Uploading Objects

#### put_object2 (recommended)

`put_object2` returns a `PutResult` TypedDict on success, or `None` when a conditional check fails — no exception to catch.

| Field        | Type           | Description                                             |
|--------------|----------------|---------------------------------------------------------|
| `etag`       | `str`          | ETag of the stored object; use with `if_match` for future consistency checks |
| `version_id` | `str \| None`  | Version ID if bucket versioning is enabled              |
| `checksum`   | `str \| None`  | Server-confirmed checksum if one was requested          |

**What `data` can be, and what gets stored.** S3 stores bytes; s3lib never
changes them and never guesses an encoding.

| You pass | What is sent | Notes |
|---|---|---|
| `bytes` | as-is | SHA-256 checksum added by default |
| binary stream (`open(p, "rb")`, `BytesIO`) | from its current position | retries re-send the same bytes |
| `pathlib.Path` | the file's bytes | opened `"rb"` and closed for you; a plain `str` is never a path |
| pipe, socket, or any object with only `read()` | spooled to a temp file, then sent | O(1) memory, hashed on the way through, retried like a file. Or pass `size=` and `retries=0` to stream it directly, once |
| `str` or `StringIO` | encoded with `charset` | `charset` is required, from `charset=` or a `Content-Type` charset |
| text-mode file (`open(p, "r")`) | the bytes on disk, untouched | its `encoding` supplies the charset; it must not have been read from yet |

**Content-Type.** None is sent unless you ask, so S3 records `binary/octet-stream`.
Pass `content_type="audio/mpeg"` to set one verbatim, or
`content_type=s3lib.guess_content_type` to infer it from the key's extension.
When a charset is known and no Content-Type was given, `text/plain; charset=X`
is sent. A caller-supplied Content-Type is never modified; if it names a charset
that disagrees with `charset=` or the file's encoding, `ValueError` is raised.

```python
import sys
from pathlib import Path
from s3lib import Connection, guess_content_type

with Connection(access_id, secret) as s3:
    # Upload bytes
    result = s3.put_object2("mybucket", "file.txt", b"Hello World")
    print(result['etag'])

    # Upload text: charset is required so s3lib can encode it, and is recorded
    # as "text/plain; charset=utf-8" unless you pass your own content_type.
    result = s3.put_object2("mybucket", "notes.txt", "Hello World", charset="utf-8")

    # Upload a file by path, inferring Content-Type from the key (image/png)
    result = s3.put_object2("mybucket", "pic.png", Path("local.png"),
                            content_type=guess_content_type)

    # Upload from an open file or BytesIO, from its current position
    with open("local.bin", "rb") as f:
        result = s3.put_object2("mybucket", "remote.bin", f)

    # Upload from a pipe: spooled to disk and hashed, so retries still work
    result = s3.put_object2("mybucket", "stream.bin", sys.stdin.buffer)

    # Or stream a pipe straight through when you know its length. Nothing can
    # be re-sent, so you must also accept a single attempt.
    result = s3.put_object2("mybucket", "stream.bin", sys.stdin.buffer,
                            size=n, retries=0)

    # Create-only — None means the object already existed, upload was skipped
    result = s3.put_object2("mybucket", "file.txt", b"data", if_none_match=True)
    if result is None:
        pass  # object already exists

    # Optimistic locking — None means a concurrent write changed the object
    result = s3.put_object2("mybucket", "file.txt", b"updated", if_match=old_etag)
    if result is None:
        pass  # ETag changed, retry with a fresh read
```

User metadata travels as a plain dict; names come back lowercase because S3 treats them case-insensitively:

```python
s3.put_object2("mybucket", "report.csv", data, content_type="text/csv", metadata={"owner": "andrew", "run": "17"})
s3.get_object3("mybucket", "report.csv", into=bytes).metadata   # {"owner": "andrew", "run": "17"}
```

Names and values must be ASCII; anything else is refused up front rather than failing at S3 as a signature mismatch.

A stream is uploaded in one pass, so the library cannot hash it and S3 cannot check it. If you already know the body's digest, as a content-addressed store does, pass it and S3 verifies the bytes it received, refusing a mismatch with `BadDigest` (MD5) or `Sha256Mismatch` instead of storing it. A `sha256_hint` is also recorded as the object's checksum, which downloads are verified against:

```python
with open(path, "rb") as f:
    r = s3.put_object2("blobs", digest.hex(), f, md5_hint=digest, if_none_match=True)
# r is None if the blob was already there; otherwise r["etag"] == digest.hex() for a single-part upload
```

#### put_object (low-level)

`put_object` returns a raw `(status, headers)` tuple. Conditional failures raise `PreconditionFailed`.

```python
from s3lib import Connection, PreconditionFailed

with Connection(access_id, secret) as s3:
    # Create-only upload
    try:
        s3.put_object("mybucket", "file.txt", b"data", if_none_match=True)
    except PreconditionFailed:
        pass  # object already exists

    # Optimistic locking
    try:
        s3.put_object("mybucket", "file.txt", b"updated", if_match=old_etag)
    except PreconditionFailed:
        pass  # ETag changed, retry with a fresh read
```

### Other Operations

```python
with Connection(access_id, secret) as s3:
    # List buckets
    for bucket in s3.list_buckets():
        print(bucket)

    # List objects (keys only)
    for key in s3.list_bucket("mybucket"):
        print(key)

    # List objects with metadata
    for obj in s3.list_bucket2("mybucket"):
        print(obj['Key'], obj['Size'], obj['LastModified'])

    # list_bucket always yields strings: keys and, with a delimiter, prefixes.
    for key_or_prefix in s3.list_bucket("mybucket", prefix="photos/", delimiter="/"):
        print(key_or_prefix)

    # list_bucket2 uses S3's Key for objects and Prefix for grouped prefixes.
    for entry in s3.list_bucket2("mybucket", prefix="photos/", delimiter="/"):
        if "Prefix" in entry:
            print("PREFIX", entry["Prefix"])
        else:
            print("OBJECT", entry["Key"], entry["Size"])

    # Object metadata
    headers = s3.head_object("mybucket", "file.txt")

    # Copy object within or between buckets. The copy keeps the source's
    # Content-Type, charset and user metadata.
    s3.copy_object("bucket1", "src.txt", "bucket2", "dst.txt")

    # Pass headers to replace the metadata entirely ({} replaces it with nothing)
    s3.copy_object("bucket1", "src.txt", "bucket2", "dst.txt",
                   {"Content-Type": "text/csv; charset=utf-8"})

    # Conditional copy. Any condition that fails raises PreconditionFailed.
    s3.copy_object("b", "src", "b", "dst", src_if_match=src_etag)   # exactly the version you saw
    s3.copy_object("b", "src", "b", "dst", if_none_match=True)      # create dst only if absent
    s3.copy_object("b", "src", "b", "dst", if_match=dst_etag)       # replace dst only if unchanged

    # copy_object2 returns a PutResult for the destination, like put_object2,
    # and returns None instead of raising when a condition does not hold.
    r = s3.copy_object2("bucket1", "src.txt", "bucket2", "dst.txt")
    r["etag"], r["version_id"], r["checksum"]
    # content_type= or charset= replaces the destination's metadata with that
    # Content-Type alone (S3's directive is all-or-nothing); otherwise it is kept.
    s3.copy_object2("b", "src", "b", "dst", content_type="text/csv", charset="utf-8")

    # metadata= also replaces: S3's directive is all-or-nothing, so give the
    # Content-Type too or the copy has none
    s3.copy_object2("b", "src", "b", "dst", content_type="text/csv", metadata={"owner": "andrew"})

    # Delete one object
    s3.delete_object("mybucket", "file.txt")

    # Bulk delete: a lazy generator, nothing is sent until iterated.
    # result is "Deleted" or "Error"; keys that did not exist are "Deleted" too.
    for key, result in s3.delete_objects("mybucket", ["a.txt", "b.txt"]):
        print(key, result)

    # Bulk delete with the reason for each failure (same laziness, richer items)
    for o in s3.delete_objects2("mybucket", ["a.txt", "b.txt"]):
        if not o.deleted:
            print(o.key, o.code, o.message)  # e.g. a.txt AccessDenied Access Denied

    # Conditional delete: only if the object is still the version you saw.
    # A mismatch keeps the object: PreconditionFailed for one key, a
    # deleted=False outcome with code "PreconditionFailed" in bulk.
    s3.delete_object("mybucket", "file.txt", if_match=etag)
    for o in s3.delete_objects2("mybucket", [("a.txt", etag_a), ("b.txt", etag_b)]):
        print(o.key, o.deleted, o.code)
```

`list_bucket()` always returns strings. With a delimiter, they include grouped
prefixes as well as actual object keys. It leaves distinguishing them to the caller;
an object key can also end with the delimiter. Use `list_bucket2()` when the
result type must be unambiguous.

`list_bucket2()` always returns dictionaries using S3's field names. Object
results contain `Key` and the existing metadata fields, unchanged. Prefix results
contain only `{"Prefix": "photos/2025/"}`. The presence of `Key` or `Prefix`
distinguishes the result kinds; no separate type field or artificial metadata is
added. Without a delimiter, all results retain the existing object dictionary shape.

For general-purpose buckets, both iterators yield keys and prefixes together in
lexicographic order by merging S3's two ordered collections within each page.
S3 directory buckets do not guarantee lexicographic listing order.
Common prefixes count toward `batch_size` (the S3 per-request result limit), just as
objects do. Both listing methods use ListObjectsV2 continuation tokens, including
when a page contains only common prefixes. To browse a returned prefix, list
again using its exact value as `prefix` and the same `delimiter`. No key or
delimiter normalization is performed, and common prefixes are not objects.

### Errors

A failed S3 request raises `s3lib.S3Error`, which carries `status`, `reason`, S3's `code` and `message` parsed from the response, `request_id` and `extended_request_id`, and the raw `headers` and `body`. The common cases have their own classes so you can catch what you mean:

| Class | When |
|---|---|
| `NoSuchKey` | the object does not exist (404) |
| `NoSuchBucket` | the bucket does not exist (404) |
| `NotFound` | base of the two above; a HEAD 404 raises this, since HEAD responses have no body to say which |
| `AccessDenied` | the credentials may not do this (403) |
| `BodyMismatch` | the body S3 received did not match a digest the request claimed (400); nothing was stored |
| `BadDigest` | `BodyMismatch` for `md5_hint`, sent as Content-MD5 |
| `Sha256Mismatch` | `BodyMismatch` for `sha256_hint`; S3's code is `XAmzContentSHA256Mismatch` |
| `PreconditionFailed` | a conditional put, copy or delete did not hold (412); `.condition` names the header S3 says failed |
| `S3Error` | anything else; check `.code` |

`S3Error` subclasses `ValueError`, which is what every failure used to raise, so existing `except ValueError` handlers keep working.

```python
from s3lib import Connection, NoSuchKey

with Connection(access_id, secret) as s3:
    try:
        text, headers = s3.get_object2("mybucket", "config.json", into=str)
    except NoSuchKey:
        text = None
```

Separate from `S3Error`: `ChecksumMismatch` when a downloaded body does not match S3's checksum, `TruncatedBody` when the connection ends before the whole body arrived, and `ConnectionLifecycleError` for misuse of the connection. None of these is an S3 response.

**Request ids.** S3 stamps every response with `x-amz-request-id` and `x-amz-id-2`; AWS support asks for the pair when investigating a request. Every `S3Error` exposes them as `request_id` and `extended_request_id` and puts them at the end of the first line of `str(error)`. On a successful `get_object2` or `head_object` they are in the returned headers; `s3lib.request_ids(headers)` pulls the pair out. Debug logging (`S3LIB_DEBUG=1`) prints them for every request.

### Connection Options

```python
# Custom endpoint (e.g. MinIO or a specific AWS region)
with Connection(access_id, secret, host="s3.us-west-2.amazonaws.com") as s3:
    pass

# Custom port
with Connection(access_id, secret, port=9000) as s3:
    pass

# Connection timeout (seconds)
with Connection(access_id, secret, conn_timeout=60) as s3:
    pass
```

## Development

See [MAINTAINING.md](MAINTAINING.md) for development and maintenance instructions.

### Running Tests

```bash
# Install development dependencies
make dev

# Run tests, type checking, and linting
make check

# Run tests with coverage report
make test

# Type check only
make typecheck

# Lint only
make lint
```

## License

MIT License - See setup.py for details.

## Author

Andrew Thomson (<athomsonguy@gmail.com>)
