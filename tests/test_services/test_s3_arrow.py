from unittest.mock import patch

import pytest
from pyarrow.fs import FileInfo, FileType

from datanika.errors import UserFacingError
from datanika.models.connection import ConnectionType
from datanika.services.connection_service import ConnectionService
from datanika.services.s3_arrow import build_s3_filesystem, credentials_for_s3_filesystem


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
