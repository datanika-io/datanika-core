from unittest.mock import patch

import pytest
from pyarrow.fs import FileInfo, FileType

from datanika.errors import UserFacingError
from datanika.models.connection import ConnectionType
from datanika.services.connection_service import ConnectionService
from datanika.services.s3_arrow import (
    S3ArrowFS,
    build_s3_filesystem,
    credentials_for_s3_filesystem,
)


def test_s3_credentials_are_translated_to_arrow():
    with patch("datanika.services.s3_arrow.S3FileSystem") as arrow:
        fs = build_s3_filesystem(
            {
                "aws_access_key_id": "key",
                "aws_secret_access_key": "secret",
                "endpoint_url": "http://localhost:9000",
                "region_name": "us-east-1",
            }
        )
    arrow.assert_called_once_with(
        access_key="key",
        secret_key="secret",
        endpoint_override="localhost:9000",
        scheme="http",
        region="us-east-1",
    )
    assert fs.fs is arrow.return_value


@pytest.mark.parametrize(
    ("endpoint_url", "endpoint_override", "scheme"),
    [
        ("http://localhost:9000/", "localhost:9000", "http"),
        ("https://minio.example.com/", "minio.example.com", "https"),
        ("http://[::1]:9000/", "[::1]:9000", "http"),
        ("http://localhost:9000/s3/", "localhost:9000/s3", "http"),
        ("  http://localhost:9000/  ", "localhost:9000", "http"),
    ],
)
def test_s3_endpoint_override_drops_a_trailing_slash(endpoint_url, endpoint_override, scheme):
    with patch("datanika.services.s3_arrow.S3FileSystem") as arrow:
        build_s3_filesystem({"endpoint_url": endpoint_url})
    arrow.assert_called_once_with(endpoint_override=endpoint_override, scheme=scheme)


def test_s3_endpoint_must_be_an_http_url():
    with pytest.raises(UserFacingError, match="HTTP or HTTPS"):
        build_s3_filesystem({"endpoint_url": "s3://bucket"})


def test_s3_half_filled_keys_are_a_user_facing_refusal():
    with pytest.raises(UserFacingError, match="secret_key"):
        build_s3_filesystem({"aws_access_key_id": "AKID"})


@pytest.mark.parametrize(
    "endpoint_url",
    [
        "http://localhost:9000?x=1",
        "http://localhost:9000/#frag",
        "http://user:pass@localhost:9000",
    ],
)
def test_s3_endpoint_rejects_query_fragment_and_userinfo(endpoint_url):
    with pytest.raises(UserFacingError):
        build_s3_filesystem({"endpoint_url": endpoint_url})


def test_s3_listing_exposes_dlt_last_modified():
    with patch("datanika.services.s3_arrow.S3FileSystem"):
        fs = build_s3_filesystem({})
    entry = fs._make_entry(FileInfo("bucket/file.csv", type=FileType.File, size=12, mtime=123))
    assert entry["LastModified"] == entry["mtime"]


def test_s3_url_credentials_are_an_arrow_filesystem():
    with patch("datanika.services.s3_arrow.S3FileSystem") as arrow:
        adapted = credentials_for_s3_filesystem(
            "s3://my-bucket",
            {"aws_access_key_id": "AKID", "aws_secret_access_key": "secret"},
        )
    arrow.assert_called_once_with(access_key="AKID", secret_key="secret")
    assert adapted.fs is arrow.return_value


def test_local_s3_bucket_keeps_a_credentials_dict():
    credentials = {"aws_access_key_id": "AKID"}
    assert credentials_for_s3_filesystem("/data", credentials) is credentials
    assert credentials_for_s3_filesystem("/data", {}) is None


def test_s3_connection_test_passes_arrow_filesystem_to_dlt():
    """A stored S3 connection must test without importing s3fs.

    The loader already hands dlt an Arrow filesystem. Test Connection used to
    pass the AWS credentials dict, and dlt then imported s3fs.
    """
    captured = {}

    def fake_filesystem(**kwargs):
        captured.update(kwargs)
        return iter([{"file_name": "data.csv"}])

    with (
        patch("dlt.sources.filesystem.filesystem", side_effect=fake_filesystem),
        patch("datanika.services.s3_arrow.S3FileSystem") as arrow,
    ):
        ok, message = ConnectionService.test_connection(
            {
                "bucket_url": "s3://my-bucket",
                "aws_access_key_id": "AKID",
                "aws_secret_access_key": "secret",
                "region_name": "us-east-1",
                "endpoint_url": "http://localhost:9000/",
            },
            ConnectionType.S3,
        )

    assert ok is True, message
    arrow.assert_called_once_with(
        access_key="AKID",
        secret_key="secret",
        region="us-east-1",
        endpoint_override="localhost:9000",
        scheme="http",
    )
    assert captured["credentials"].fs is arrow.return_value
    assert not isinstance(captured["credentials"], dict)


def test_s3_connection_test_without_s3fs_does_not_ask_for_the_s3_extra(caplog):
    caplog.set_level("WARNING")
    ok, message = ConnectionService.test_connection(
        {
            "bucket_url": "s3://datanika-no-such-bucket-98f1/",
            "aws_access_key_id": "AKIA_BOGUS",
            "aws_secret_access_key": "secret",
            "region_name": "us-east-1",
        },
        ConnectionType.S3,
    )
    assert ok is False
    logged = caplog.text.lower()
    assert "s3fs" not in logged
    assert "dlt[s3]" not in logged
    assert "s3fs" not in message.lower()
    assert "dlt[s3]" not in message.lower()


class _Listing(S3ArrowFS):
    """Stand-in listing. The Arrow client is never touched: ls and isdir are overridden."""

    def __init__(self, on_ls):
        super().__init__(object(), skip_instance_cache=True)
        self._on_ls = on_ls

    def ls(self, path, detail=True, **kwargs):
        outcome = self._on_ls(path)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def isdir(self, path):
        return False


def test_a_refused_listing_says_access_was_denied_and_hides_the_secret():
    secret = "wrong-secret-value"
    fs = _Listing(lambda _path: OSError(f"AccessDenied: {secret}"))
    with pytest.raises(UserFacingError, match="denied") as caught:
        fs.glob("bucket/*.csv", detail=True)
    text = str(caught.value)
    assert "access" in text.lower()
    assert secret not in text
    assert "no files matched" not in text.lower()


def test_a_missing_bucket_says_it_was_not_found_and_hides_the_transport():
    secret = "wrong-secret-value"
    fs = _Listing(
        lambda _path: OSError(f"NoSuchBucket: The specified bucket does not exist {secret}")
    )
    with pytest.raises(UserFacingError, match="not found") as caught:
        fs.glob("missing/*.csv", detail=True)
    text = str(caught.value)
    assert "bucket" in text.lower()
    assert secret not in text
    assert "no files matched" not in text.lower()


def test_an_empty_listing_stays_empty():
    fs = _Listing(lambda _path: [])
    assert fs.glob("bucket/*.csv", detail=True) == {}


def test_a_subfolder_listing_error_fails_the_walk():
    def on_ls(path):
        if path.rstrip("/").endswith("sub"):
            raise OSError("AccessDenied while listing a subfolder")
        base = path.rstrip("/") or "bucket"
        return [{"name": f"{base}/sub", "type": "directory", "size": 0}]

    fs = _Listing(on_ls)
    with pytest.raises(UserFacingError, match="denied"):
        list(fs.walk("bucket"))


def test_a_missing_start_path_is_an_empty_listing():
    """A folder that is not there is the empty-prefix sentence, not a failed listing.

    MinIO answers ``FileNotFoundError: Path does not exist`` for that prefix.
    """
    secret = "wrong-secret-value"
    fs = _Listing(
        lambda _path: FileNotFoundError(
            f"Path does not exist 'probe-bucket/no-such-prefix/' {secret}"
        )
    )
    assert fs.glob("bucket/*.csv", detail=True) == {}


def test_a_missing_bucket_file_not_found_is_not_an_empty_listing():
    """Arrow may raise FileNotFoundError for a bucket that is not there.

    That text names the bucket. It must not become ``No files matched``.
    """
    secret = "wrong-secret-value"
    fs = _Listing(
        lambda _path: FileNotFoundError(
            f"NoSuchBucket: The specified bucket does not exist {secret}"
        )
    )
    with pytest.raises(UserFacingError, match="not found") as caught:
        fs.glob("missing/*.csv", detail=True)
    text = str(caught.value)
    assert "bucket" in text.lower()
    assert secret not in text
    assert "no files matched" not in text.lower()


def test_a_subfolder_file_not_found_fails_the_walk():
    def on_ls(path):
        if path.rstrip("/").endswith("sub"):
            raise FileNotFoundError("Path does not exist 'bucket/sub/'")
        base = path.rstrip("/") or "bucket"
        return [{"name": f"{base}/sub", "type": "directory", "size": 0}]

    fs = _Listing(on_ls)
    with pytest.raises(UserFacingError, match="listing failed") as caught:
        list(fs.walk("bucket"))
    assert "bucket/sub" not in str(caught.value)


def test_s3_connection_test_reports_the_listing_refusal():
    message = "Access was denied. Nothing was read."
    with (
        patch("dlt.sources.filesystem.filesystem", side_effect=UserFacingError(message)),
        patch("datanika.services.s3_arrow.S3FileSystem"),
    ):
        ok, text = ConnectionService.test_connection(
            {
                "bucket_url": "s3://probe-bucket/csv",
                "aws_access_key_id": "AKID",
                "aws_secret_access_key": "secret",
            },
            ConnectionType.S3,
        )
    assert ok is False
    assert text == message


@pytest.mark.parametrize(
    "message",
    [
        "Path does not exist 'forbidden-bucket/no-such-prefix/'",
        "Path does not exist 'AccessDenied/csv/'",
        "[Errno 2] No such file or directory: 'no-such-bucket/csv/'",
        "Path does not exist 'probe-bucket/access-denied/'",
        "Path does not exist 'probe-bucket/NoSuchBucket/'",
        "Path does not exist 'probe-bucket/forbidden/'",
    ],
)
def test_a_missing_prefix_whose_name_contains_an_error_token_stays_empty(message):
    """A bucket or folder name is not an AWS error code.

    ``forbidden``, ``AccessDenied`` and ``no-such-bucket`` are legal in a path.
    A missing prefix that happens to use one of those names is still empty.
    """
    fs = _Listing(lambda _path: FileNotFoundError(message))
    assert fs.glob("bucket/*.csv", detail=True) == {}


def test_a_listing_failure_is_not_renamed_by_a_token_in_the_path():
    fs = _Listing(
        lambda _path: OSError(
            "When listing objects under key 'forbidden/' in bucket 'ok': connection reset"
        )
    )
    with pytest.raises(UserFacingError, match="listing failed") as caught:
        fs.glob("bucket/*.csv", detail=True)
    assert "denied" not in str(caught.value).lower()
    assert "not found" not in str(caught.value).lower()


def test_an_arrow_access_denied_still_matches_when_the_path_contains_a_token():
    fs = _Listing(
        lambda _path: OSError(
            "When listing objects under key 'forbidden/' in bucket 'no-such-bucket-archive': "
            "AWS Error ACCESS_DENIED during ListObjectsV2 operation: Access Denied"
        )
    )
    with pytest.raises(UserFacingError, match="denied") as caught:
        fs.glob("bucket/*.csv", detail=True)
    text = str(caught.value)
    assert "access" in text.lower()
    assert "no files matched" not in text.lower()
    assert "bucket was not found" not in text.lower()


def test_an_arrow_missing_bucket_still_matches_when_the_path_contains_a_token():
    fs = _Listing(
        lambda _path: OSError(
            "When listing objects under key 'forbidden/' in bucket 'missing': "
            "AWS Error NO_SUCH_BUCKET during ListObjectsV2 operation: "
            "The specified bucket does not exist"
        )
    )
    with pytest.raises(UserFacingError, match="not found") as caught:
        fs.glob("missing/*.csv", detail=True)
    text = str(caught.value)
    assert "bucket" in text.lower()
    assert "no files matched" not in text.lower()
    assert "denied" not in text.lower()


def test_a_structured_access_denied_code_matches_without_the_path():
    class _CodedError(OSError):
        response = {"Error": {"Code": "AccessDenied"}}

    fs = _Listing(lambda _path: _CodedError("listing refused for 'plain-bucket/csv/'"))
    with pytest.raises(UserFacingError, match="denied"):
        fs.glob("bucket/*.csv", detail=True)
