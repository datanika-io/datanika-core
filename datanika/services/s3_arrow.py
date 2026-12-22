"""Adapt S3 connection settings to Arrow's filesystem without s3fs."""

from urllib.parse import urlsplit

from fsspec.implementations.arrow import ArrowFSWrapper
from pyarrow.fs import S3FileSystem

from datanika.errors import UserFacingError


class S3ArrowFS(ArrowFSWrapper):
    def _make_entry(self, info):
        entry = super()._make_entry(info)
        # dlt expects the native s3fs metadata spelling for s3:// listings.
        entry["LastModified"] = entry["mtime"]
        return entry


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
        endpoint = urlsplit(config["endpoint_url"])
        if endpoint.scheme not in {"http", "https"} or not endpoint.netloc:
            raise UserFacingError("S3 endpoint must be an HTTP or HTTPS URL")
        options.update(endpoint_override=endpoint.netloc + endpoint.path, scheme=endpoint.scheme)
    return S3ArrowFS(S3FileSystem(**options))
