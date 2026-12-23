"""S3 is offered again once the Arrow transport is the loader (core#863 step 3).

The withdrawal existed because fsspec could not resolve ``s3`` without ``s3fs``.
The loader now lists through ``datanika.services.s3_arrow``, so the picker, the
published schema, and the source set have to offer the type again. ``s3fs``
stays undeclared.
"""

from __future__ import annotations

import json
from pathlib import Path

from datanika.services.connection_schemas import CONFIG_SCHEMAS
from datanika.services.connection_service import SOURCE_TYPES, WITHDRAWN_SOURCE_TYPES
from datanika.ui.pages.connections import PICKER_TYPES, connection_form

I18N = Path(__file__).resolve().parents[2] / "datanika" / "i18n"
LOCALES = ("en", "ru", "el", "de", "fr", "es", "zh", "ar", "sr")
S3_FIELDS = {
    "bucket_url",
    "aws_access_key_id",
    "aws_secret_access_key",
    "region_name",
    "endpoint_url",
}


def test_s3_is_no_longer_withdrawn():
    assert "s3" not in WITHDRAWN_SOURCE_TYPES
    assert "s3" in SOURCE_TYPES
    assert "s3" in PICKER_TYPES
    assert "s3" in CONFIG_SCHEMAS


def test_the_s3_schema_matches_the_form_and_marks_the_secret():
    schema = CONFIG_SCHEMAS["s3"]
    assert set(schema["properties"]) == S3_FIELDS
    assert schema["required"] == ["bucket_url"]
    assert schema["properties"]["aws_access_key_id"].get("format") == "password"
    assert schema["properties"]["aws_secret_access_key"].get("format") == "password"
    assert schema["properties"]["bucket_url"]["type"] == "string"


def test_the_picker_does_not_render_the_withdrawn_notice():
    rendered = str(connection_form().render())
    assert "connections.s3_withdrawn" not in rendered
    assert "s3" in PICKER_TYPES


def test_the_withdrawn_notice_key_is_gone_from_every_locale():
    for locale in LOCALES:
        data = json.loads((I18N / f"{locale}.json").read_text(encoding="utf-8"))
        assert "connections.s3_withdrawn" not in data, locale


def test_the_local_path_refusal_names_s3_again():
    """SPEC_LOCAL_FILE_CONNECTIONS: restore the S3 half in the same change."""
    for locale in LOCALES:
        text = json.loads((I18N / f"{locale}.json").read_text(encoding="utf-8"))[
            "connections.local_path_not_allowed"
        ]
        assert "S3" in text, f"{locale}: {text!r}"
