"""Adapt S3 connection settings to Arrow's filesystem without s3fs."""

import re
from urllib.parse import urlsplit

from fsspec.implementations.arrow import ArrowFSWrapper
from pyarrow.fs import S3FileSystem

from datanika.errors import UserFacingError

_ACCESS_DENIED = "Access was denied. Nothing was read."
_BUCKET_MISSING = "The bucket was not found. Nothing was read."
_LISTING_FAILED = "The listing failed, so the run stopped. Nothing was read."

# Arrow quotes the bucket and key. errno quotes the path. Those values can
# contain the same letters as an AWS error code, so they are not searched.
_QUOTED_VALUE = re.compile(r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*\"""")
_S3_URI = re.compile(r"\bs3://[^\s'\"]+", re.IGNORECASE)
_SLASH_PATH = re.compile(r"(?<![:/\w.-])[\w.-]+(?:/[\w.-]*)+")

_BUCKET_MISSING_RE = re.compile(
    r"\b(?:"
    r"no[\s_-]*such[\s_-]*bucket|"
    r"specified[\s_-]*bucket[\s_-]*does[\s_-]*not[\s_-]*exist|"
    r"bucket[\s_-]*does[\s_-]*not[\s_-]*exist"
    r")\b",
    re.IGNORECASE,
)
_ACCESS_DENIED_RE = re.compile(
    r"\b(?:"
    r"access[\s_-]*denied|"
    r"invalid[\s_-]*access[\s_-]*key(?:[\s_-]*id)?|"
    r"signature[\s_-]*does[\s_-]*not[\s_-]*match|"
    r"expired[\s_-]*token|"
    r"forbidden"
    r")\b",
    re.IGNORECASE,
)


def _structured_error_code(exc: BaseException) -> str | None:
    """The AWS-style error code, when the exception carries one."""
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        error = response.get("Error")
        if isinstance(error, dict):
            code = error.get("Code")
            if isinstance(code, str) and code.strip():
                return code
    for attr in ("code", "error_code"):
        value = getattr(exc, attr, None)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _message_without_request_values(exc: BaseException) -> str:
    """The transport text with bucket names, object paths, and URIs removed."""
    text = str(exc)
    for attr in ("filename", "filename2"):
        value = getattr(exc, attr, None)
        if isinstance(value, str) and value:
            text = text.replace(value, " ")
    text = _QUOTED_VALUE.sub(" ", text)
    text = _S3_URI.sub(" ", text)
    return _SLASH_PATH.sub(" ", text)


def _named_refusal(exc: BaseException) -> str | None:
    """A bucket or key sentence, when the error code or message names one of those.

    Matching reads a structured error code when the transport provides one, and
    otherwise the message with bucket, path, and other request values removed.
    Tokens are matched on word boundaries so a name cannot impersonate a code.
    The raw text can echo the request, so the caller shows only the sentence.
    """
    parts = []
    structured = _structured_error_code(exc)
    if structured is not None:
        parts.append(structured)
    parts.append(_message_without_request_values(exc))
    text = " ".join(parts)
    if _BUCKET_MISSING_RE.search(text):
        return _BUCKET_MISSING
    if _ACCESS_DENIED_RE.search(text):
        return _ACCESS_DENIED
    return None


def _refuse_listing(exc: OSError) -> UserFacingError:
    """Turn a listing OSError into a sentence that does not quote the transport.

    fsspec's walk omits OSError, so a refused key used to look like an empty
    prefix.
    """
    named = _named_refusal(exc)
    if named is not None:
        return UserFacingError(named)
    return UserFacingError(_LISTING_FAILED)


class S3ArrowFS(ArrowFSWrapper):
    def _make_entry(self, info):
        entry = super()._make_entry(info)
        # dlt expects the native s3fs metadata spelling for s3:// listings.
        entry["LastModified"] = entry["mtime"]
        return entry

    def walk(self, path, maxdepth=None, topdown=True, on_error="omit", **kwargs):
        # Ignore on_error. The fsspec default is "omit", and a recursive walk
        # calls this method again, so a subfolder error fails the run too.
        del on_error
        nested = getattr(self, "_walk_depth", 0) > 0
        self._walk_depth = getattr(self, "_walk_depth", 0) + 1
        try:
            yield from super().walk(
                path,
                maxdepth=maxdepth,
                topdown=topdown,
                on_error="raise",
                **kwargs,
            )
        except FileNotFoundError as exc:
            # The folder this call started from is absent. Arrow says
            # FileNotFoundError for that, and an empty prefix must stay
            # "No files matched". The same exception type also names a missing
            # bucket or a refused key, and those still fail. A missing folder
            # under a real prefix fails the run too.
            if nested or _named_refusal(exc) is not None:
                raise _refuse_listing(exc) from exc
            return
        except OSError as exc:
            raise _refuse_listing(exc) from exc
        finally:
            self._walk_depth -= 1


def _endpoint_override(endpoint_url: str) -> tuple[str, str]:
    """Turn a stored endpoint URL into Arrow's ``endpoint_override`` and scheme.

    PyArrow documents ``endpoint_override`` as a connect string such as
    ``localhost:9000``. The AWS SDK underneath also accepts a path prefix
    (``host:port/prefix``) and uses it on each request, so a non-empty path is
    kept. A trailing slash is not part of that connect string: ``urlsplit``
    stores ``http://localhost:9000/`` with path ``/``, and concatenating that
    path produced ``localhost:9000/``. Query strings and fragments make the
    SDK reject the endpoint as an invalid URI, and userinfo belongs in the
    access-key fields rather than the host.
    """
    endpoint = urlsplit(endpoint_url.strip())
    if endpoint.scheme not in {"http", "https"} or not endpoint.hostname:
        raise UserFacingError("S3 endpoint must be an HTTP or HTTPS URL")
    if endpoint.username is not None or endpoint.password is not None:
        raise UserFacingError("S3 endpoint URL must not include credentials")
    if endpoint.query or endpoint.fragment:
        raise UserFacingError("S3 endpoint URL must not include a query or fragment")
    path = endpoint.path.rstrip("/")
    return endpoint.netloc + path, endpoint.scheme


def build_s3_filesystem(config: dict) -> ArrowFSWrapper:
    options = {}
    for source, target in (
        ("aws_access_key_id", "access_key"),
        ("aws_secret_access_key", "secret_key"),
        ("region_name", "region"),
    ):
        if config.get(source):
            options[target] = config[source]
    if config.get("endpoint_url"):
        endpoint_override, scheme = _endpoint_override(config["endpoint_url"])
        options.update(endpoint_override=endpoint_override, scheme=scheme)
    try:
        return S3ArrowFS(S3FileSystem(**options))
    except ValueError as exc:
        # Arrow refuses a half-filled key pair with a bare ValueError. The
        # loader and Test Connection both need a sentence the UI can show.
        raise UserFacingError(str(exc)) from exc


def credentials_for_s3_filesystem(bucket_url: str, credentials: dict):
    """Credentials dlt can list with, without importing s3fs.

    An ``s3://`` URL must be an Arrow filesystem: a credentials dict makes dlt
    import s3fs, which is not installed. Any other bucket is a local path, and
    pyarrow's S3 filesystem rejects one that starts with a separator.
    """
    if urlsplit(bucket_url).scheme == "s3":
        return build_s3_filesystem(credentials)
    return credentials or None
