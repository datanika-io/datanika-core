from unittest.mock import patch

import pytest
from pyarrow.fs import FileInfo, FileType

from datanika.errors import UserFacingError
from datanika.services.s3_arrow import build_s3_filesystem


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


def test_s3_endpoint_must_be_an_http_url():
    with pytest.raises(UserFacingError, match="HTTP or HTTPS"):
        build_s3_filesystem({"endpoint_url": "s3://bucket"})


def test_s3_listing_exposes_dlt_last_modified():
    with patch("datanika.services.s3_arrow.S3FileSystem"):
        fs = build_s3_filesystem({})
    entry = fs._make_entry(FileInfo("bucket/file.csv", type=FileType.File, size=12, mtime=123))
    assert entry["LastModified"] == entry["mtime"]
