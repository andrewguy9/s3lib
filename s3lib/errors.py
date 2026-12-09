"""Exceptions for S3 failures.

S3Error subclasses ValueError because that is what s3lib raised for every
failed request before this hierarchy existed, so ``except ValueError`` keeps
working. New code should catch the specific class.
"""

from http.client import HTTPResponse
from xml.etree.ElementTree import ParseError
from xml.etree.ElementTree import fromstring as parse


class S3Error(ValueError):
    """An S3 request got an error response.

    status:     HTTP status, e.g. 404.
    reason:     HTTP reason phrase, e.g. "Not Found".
    code:       S3's error code from the XML body, e.g. "NoSuchKey", or None
                when the response had no body (HEAD requests).
    message:    S3's human-readable message, or None.
    request_id: S3's request id, useful when talking to AWS support, or None.
    headers:    The response headers.
    body:       The raw response body.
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
        self.request_id = request_id
        self.headers = headers
        self.body = body
        summary = f"{status} {reason}"
        if code:
            summary += f" {code}"
        if message:
            summary += f": {message}"
        header_lines = "".join(f"{k}: {v}\n" for k, v in headers.items())
        super().__init__(
            f"S3 request failed with: {summary}\n{status} {reason}\n{header_lines}\n"
            + body.decode("utf-8", errors="replace")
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


_BY_CODE: dict[str, type[S3Error]] = {
    "NoSuchKey": NoSuchKey,
    "NoSuchBucket": NoSuchBucket,
    "AccessDenied": AccessDenied,
}
_BY_STATUS: dict[int, type[S3Error]] = {404: NotFound, 403: AccessDenied}


def _text(root, tag: str) -> str | None:
    elem = root.find(tag)
    return elem.text if elem is not None else None


def s3_error_from_response(resp: HTTPResponse, body: bytes) -> S3Error:
    """Build the S3Error for a failed response whose body has been read."""
    code = message = request_id = None
    if body:
        try:
            root = parse(body)
        except ParseError:
            root = None
        if root is not None and root.tag == "Error":
            code = _text(root, "Code")
            message = _text(root, "Message")
            request_id = _text(root, "RequestId")
    cls = _BY_CODE.get(code or "") or _BY_STATUS.get(resp.status, S3Error)
    return cls(
        resp.status, resp.reason, code, message, request_id, dict(resp.getheaders()), body
    )
