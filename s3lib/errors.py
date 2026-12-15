"""Exceptions for S3 failures.

S3Error subclasses ValueError because that is what s3lib raised for every
failed request before this hierarchy existed, so ``except ValueError`` keeps
working. New code should catch the specific class.
"""

from collections.abc import Iterable, Mapping
from http.client import HTTPResponse
from xml.etree.ElementTree import ParseError
from xml.etree.ElementTree import fromstring as parse

REQUEST_ID_HEADER = "x-amz-request-id"
EXTENDED_REQUEST_ID_HEADER = "x-amz-id-2"


def request_ids(
    headers: Mapping[str, str] | Iterable[tuple[str, str]],
) -> tuple[str | None, str | None]:
    """Return (request_id, extended_request_id) from response headers.

    S3 puts both on every response, success or failure, and AWS support
    asks for the pair when investigating a request. Header names are matched
    case-insensitively.
    """
    items = headers.items() if isinstance(headers, Mapping) else headers
    rid = xid = None
    for k, v in items:
        lk = k.lower()
        if lk == REQUEST_ID_HEADER:
            rid = v
        elif lk == EXTENDED_REQUEST_ID_HEADER:
            xid = v
    return rid, xid


def _ids_suffix(request_id: str | None, extended_request_id: str | None) -> str:
    parts = []
    if request_id:
        parts.append(f"request id {request_id}")
    if extended_request_id:
        parts.append(f"{EXTENDED_REQUEST_ID_HEADER} {extended_request_id}")
    return f" ({', '.join(parts)})" if parts else ""


class S3Error(ValueError):
    """An S3 request got an error response.

    status:     HTTP status, e.g. 404.
    reason:     HTTP reason phrase, e.g. "Not Found".
    code:       S3's error code from the XML body, e.g. "NoSuchKey", or None
                when the response had no body (HEAD requests).
    message:    S3's human-readable message, or None.
    request_id: S3's request id (``x-amz-request-id``), or None. Taken from
                the body when there is one, else from the header, so HEAD
                failures have it too.
    extended_request_id:
                S3's ``x-amz-id-2`` header, or None. AWS support asks for
                this together with request_id.
    headers:    The response headers.
    body:       The raw response body.

    str() starts with a one-line summary that ends with both ids, so a log
    line that keeps only the first line still identifies the request.
    Subclasses may override _describe() to change that first line.
    """

    def __init__(
        self,
        status: int,
        reason: str,
        code: str | None,
        message: str | None,
        request_id: str | None,
        headers: dict[str, str],
        body: bytes,
    ):
        self.status = status
        self.reason = reason
        self.code = code
        self.message = message
        header_rid, self.extended_request_id = request_ids(headers)
        self.request_id = request_id or header_rid
        self.headers = headers
        self.body = body
        header_lines = "".join(f"{k}: {v}\n" for k, v in headers.items())
        super().__init__(
            f"{self._describe()}\n{status} {reason}\n{header_lines}\n"
            + body.decode("utf-8", errors="replace")
        )

    def _describe(self) -> str:
        """The first line of str(): what failed, ending with the request ids."""
        summary = f"{self.status} {self.reason}"
        if self.code:
            summary += f" {self.code}"
        if self.message:
            summary += f": {self.message}"
        return "S3 request failed with: " + summary + _ids_suffix(
            self.request_id, self.extended_request_id
        )


class NotFound(S3Error):
    """HTTP 404. The body says which: NoSuchKey or NoSuchBucket. A HEAD
    request has no body, so it raises NotFound itself."""


class NoSuchKey(NotFound):
    """The object does not exist."""


class NoSuchBucket(NotFound):
    """The bucket does not exist."""


class AccessDenied(S3Error):
    """HTTP 403: the credentials may not do this."""


class BodyMismatch(S3Error):
    """HTTP 400: the body S3 received did not match a digest the request claimed
    for it; nothing was stored. Which digest is the subclass."""


class BadDigest(BodyMismatch):
    """The body did not match the Content-MD5 sent (md5_hint)."""


class Sha256Mismatch(BodyMismatch):
    """The body did not match the x-amz-content-sha256 sent (sha256_hint).
    S3's code is XAmzContentSHA256Mismatch."""


class PreconditionFailed(S3Error):
    """A conditional request did not hold (HTTP 412 Precondition Failed).

    Raised by put_object() when if_none_match=True and the object already
    exists, or when if_match is given and the ETag differs; by delete_object()
    when if_match is given and the ETag differs; and by copy_object() when any
    of its source or destination conditions fails.

    On top of the S3Error fields:

    condition:  The HTTP condition S3 says did not hold, e.g. "If-Match" or
                "x-amz-copy-source-If-Match", or None if S3 did not say.
    what:       The library's own description of the request that failed,
                e.g. which ETag no longer matches, or None.

    The first line of str() is ``what`` (when given) followed by S3's
    condition and the request ids, instead of the generic summary.
    """

    def __init__(
        self,
        status: int,
        reason: str,
        code: str | None,
        message: str | None,
        request_id: str | None,
        headers: dict[str, str],
        body: bytes,
        *,
        condition: str | None = None,
        what: str | None = None,
    ):
        self.condition = condition
        self.what = what
        super().__init__(status, reason, code, message, request_id, headers, body)

    def _describe(self) -> str:
        if self.what is None:
            return super()._describe()
        text = self.what
        if self.condition:
            text += f"; S3 says {self.condition} did not hold"
        return text + _ids_suffix(self.request_id, self.extended_request_id)


_BY_CODE: dict[str, type[S3Error]] = {
    "NoSuchKey": NoSuchKey,
    "NoSuchBucket": NoSuchBucket,
    "AccessDenied": AccessDenied,
    "BadDigest": BadDigest,
    "XAmzContentSHA256Mismatch": Sha256Mismatch,
    "PreconditionFailed": PreconditionFailed,
}
_BY_STATUS: dict[int, type[S3Error]] = {
    404: NotFound,
    403: AccessDenied,
    412: PreconditionFailed,
}


def _text(root, tag: str) -> str | None:
    elem = root.find(tag)
    return elem.text if elem is not None else None


def _parse_error_body(body: bytes) -> dict[str, str | None]:
    """Pull Code, Message, RequestId and Condition out of an S3 <Error> body.

    Every value is None when the body is empty, is not XML, or is not an
    <Error> element."""
    fields: dict[str, str | None] = dict.fromkeys(("Code", "Message", "RequestId", "Condition"))
    if body:
        try:
            root = parse(body)
        except ParseError:
            root = None
        if root is not None and root.tag == "Error":
            for tag in fields:
                fields[tag] = _text(root, tag)
    return fields


def s3_error_from_response(resp: HTTPResponse, body: bytes) -> S3Error:
    """Build the S3Error for a failed response whose body has been read."""
    f = _parse_error_body(body)
    code = f["Code"]
    cls = _BY_CODE.get(code or "") or _BY_STATUS.get(resp.status, S3Error)
    args = (resp.status, resp.reason, code, f["Message"], f["RequestId"], dict(resp.getheaders()), body)
    if cls is PreconditionFailed:
        return PreconditionFailed(*args, condition=f["Condition"])
    return cls(*args)


def precondition_failed_from_response(
    resp: HTTPResponse, body: bytes, what: str
) -> PreconditionFailed:
    """Build the PreconditionFailed for a 412 whose body has been read.

    ``what`` is the library's own description of the request, e.g. which
    ETag no longer matches; S3's condition name and the request ids are
    appended to it."""
    f = _parse_error_body(body)
    return PreconditionFailed(
        resp.status,
        resp.reason,
        f["Code"] or "PreconditionFailed",
        f["Message"],
        f["RequestId"],
        dict(resp.getheaders()),
        body,
        condition=f["Condition"],
        what=what,
    )
