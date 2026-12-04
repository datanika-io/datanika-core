"""Connection type-specific config form fields.

Every text control here goes through ``config_input`` / ``config_text_area``
rather than ``rx.input`` / ``rx.text_area`` directly. That is not style: a bare
input on this form carries no ``autocomplete``, ``name`` or ``id``, and Chrome
then fills the user's saved Datanika credentials into whichever text/password
pair it finds by position — which for ``google_ads`` means the account password
lands in ``Developer token`` and is transmitted to Google on the next run.
See ``datanika/ui/components/secure_input.py`` and core#618.

Mark a credential field with ``secret=True``; never write ``type="password"`` or
an ``autocomplete`` value by hand.
"""

import reflex as rx

from datanika.services.file_formats import upload_accept_map
from datanika.ui.components.file_upload import named_upload
from datanika.ui.components.secure_input import (
    config_input,
    config_text_area,
    field_label,
    labelled_config_input,
)
from datanika.ui.state.connection_state import ConnectionState
from datanika.ui.state.i18n_state import I18nState

_t = I18nState.translations


def db_fields() -> rx.Component:
    """Fields for postgres / mysql / mssql / redshift."""
    return rx.vstack(
        # core#1311 slice 4. `_validate_connection_form` refuses a blank host for every `_DB_TYPES`
        # connector (:313) — the seven types this builder renders for — so by
        # SPEC_FIELD_REQUIREDNESS §2.7 the field is required on THIS form and one value now sets
        # both the marker and the attribute. The marker previously lived inside
        # `connections.host`, a string mongodb and databricks also render, so it could not vary by
        # connector and was tied to nothing (§2.2).
        labelled_config_input(
            _t["connections.host"],
            "host",
            required=True,
            placeholder=_t["connections.ph_host"],
            value=ConnectionState.form_host,
            on_change=ConnectionState.set_form_host,
        ),
        # core#1311 slice 2. `_validate_connection_form` refuses a blank port for every
        # `_DB_TYPES` connector, so by SPEC_FIELD_REQUIREDNESS §2.7 the field is required on
        # THIS form, and one value now sets both the marker and the attribute.
        labelled_config_input(
            _t["connections.port"],
            "port",
            required=True,
            placeholder=_t["connections.ph_port"],
            value=ConnectionState.form_port,
            on_change=ConnectionState.set_form_port,
        ),
        # core#1607. The `_DB_TYPES` branch refuses a blank user. Password stays
        # unmarked below: a blank password is a real login, and this builder is
        # shared, so the two cannot differ per type.
        labelled_config_input(
            _t["connections.user"],
            "user",
            required=True,
            placeholder=_t["connections.ph_user"],
            value=ConnectionState.form_user,
            on_change=ConnectionState.set_form_user,
        ),
        rx.el.label(
            rx.text(_t["connections.password"], size="2", weight="bold"), html_for="cfg-password"
        ),
        config_input(
            "password",
            secret=True,
            placeholder=_t["connections.ph_password"],
            value=ConnectionState.form_password,
            on_change=ConnectionState.set_form_password,
        ),
        # `_validate_connection_form` refuses a blank database for every `_DB_TYPES` connector
        # (:317) and for mongodb (:343), so by SPEC_FIELD_REQUIREDNESS §2.7 the field is required
        # on this form and one value now sets both the marker and the attribute.
        labelled_config_input(
            _t["connections.database"],
            "database",
            required=True,
            placeholder=_t["connections.ph_database"],
            value=ConnectionState.form_database,
            on_change=ConnectionState.set_form_database,
        ),
        spacing="2",
        width="100%",
    )


def sqlite_fields() -> rx.Component:
    """Fields for sqlite."""
    return rx.vstack(
        # core#1311 slice 4. `_validate_connection_form`'s sqlite branch refuses a blank path
        # (:319), so the field is required on this form (§2.7) and one value sets both signals.
        labelled_config_input(
            _t["connections.db_path"],
            "path",
            required=True,
            placeholder=_t["connections.ph_db_path"],
            value=ConnectionState.form_path,
            on_change=ConnectionState.set_form_path,
        ),
        spacing="2",
        width="100%",
    )


def bigquery_fields() -> rx.Component:
    """Fields for bigquery."""
    return rx.vstack(
        # Both refused blank by `_validate_connection_form`'s bigquery branch (:323, :325).
        # The i18n key is `connections.gcp_project`; the field — and so the input's name and the
        # label's `html_for` — is `project`. The two are deliberately not the same string.
        labelled_config_input(
            _t["connections.gcp_project"],
            "project",
            required=True,
            placeholder=_t["connections.ph_gcp_project"],
            value=ConnectionState.form_project,
            on_change=ConnectionState.set_form_project,
        ),
        labelled_config_input(
            _t["connections.dataset"],
            "dataset",
            required=True,
            placeholder=_t["connections.ph_dataset"],
            value=ConnectionState.form_dataset,
            on_change=ConnectionState.set_form_dataset,
        ),
        rx.el.label(
            rx.text(_t["connections.service_account_json_optional"], size="2", weight="bold"),
            html_for="cfg-keyfile-json",
        ),
        config_text_area(
            "keyfile_json",
            placeholder=_t["connections.ph_service_account_json"],
            value=ConnectionState.form_keyfile_json,
            on_change=ConnectionState.set_form_keyfile_json,
        ),
        spacing="2",
        width="100%",
    )


def snowflake_fields() -> rx.Component:
    """Fields for snowflake."""
    return rx.vstack(
        # Refused blank by `_validate_connection_form`'s snowflake branch (:328).
        labelled_config_input(
            _t["connections.account"],
            "account",
            required=True,
            placeholder=_t["connections.ph_snowflake_account"],
            value=ConnectionState.form_account,
            on_change=ConnectionState.set_form_account,
        ),
        rx.el.label(
            rx.text(_t["connections.user"], " *", size="2", weight="bold"), html_for="cfg-user"
        ),
        config_input(
            "user",
            placeholder=_t["connections.ph_snowflake_user"],
            value=ConnectionState.form_user,
            on_change=ConnectionState.set_form_user,
            required=True,
        ),
        # core#1607. The snowflake branch refuses a blank password. Warehouse
        # and schema stay unmarked: the guide fills both when they are empty.
        labelled_config_input(
            _t["connections.password"],
            "password",
            required=True,
            secret=True,
            placeholder=_t["connections.ph_password"],
            value=ConnectionState.form_password,
            on_change=ConnectionState.set_form_password,
        ),
        # Refused blank by `_validate_connection_form`'s snowflake branch (:332).
        labelled_config_input(
            _t["connections.database"],
            "database",
            required=True,
            placeholder=_t["connections.ph_snowflake_database"],
            value=ConnectionState.form_database,
            on_change=ConnectionState.set_form_database,
        ),
        rx.el.label(
            rx.text(_t["connections.warehouse"], size="2", weight="bold"), html_for="cfg-warehouse"
        ),
        config_input(
            "warehouse",
            placeholder=_t["connections.ph_snowflake_warehouse"],
            value=ConnectionState.form_warehouse,
            on_change=ConnectionState.set_form_warehouse,
        ),
        rx.el.label(rx.text(_t["connections.role"], size="2", weight="bold"), html_for="cfg-role"),
        config_input(
            "role",
            placeholder=_t["connections.ph_snowflake_role"],
            value=ConnectionState.form_role,
            on_change=ConnectionState.set_form_role,
        ),
        rx.el.label(
            rx.text(_t["connections.schema"], size="2", weight="bold"), html_for="cfg-schema"
        ),
        config_input(
            "schema",
            placeholder=_t["connections.ph_snowflake_schema"],
            value=ConnectionState.form_schema,
            on_change=ConnectionState.set_form_schema,
        ),
        spacing="2",
        width="100%",
    )


def s3_fields() -> rx.Component:
    """Fields for s3."""
    return rx.vstack(
        # Refused blank by `_validate_connection_form`'s s3 branch (:335). ⚠️ `s3` is the one
        # ConnectionType member of 37 with no `CONFIG_SCHEMAS` entry, so this site has no schema
        # side for the AC2 ratchet to compare against — see `TestTheFormAndTheSchema.UNCOMPARABLE`.
        labelled_config_input(
            _t["connections.bucket_url"],
            "bucket_url",
            required=True,
            placeholder=_t["connections.ph_bucket_url"],
            value=ConnectionState.form_bucket_url,
            on_change=ConnectionState.set_form_bucket_url,
        ),
        rx.el.label(
            rx.text(_t["connections.aws_access_key"], size="2", weight="bold"),
            html_for="cfg-aws-access-key-id",
        ),
        config_input(
            "aws_access_key_id",
            placeholder=_t["connections.ph_aws_access_key"],
            value=ConnectionState.form_aws_access_key_id,
            on_change=ConnectionState.set_form_aws_access_key_id,
        ),
        rx.el.label(
            rx.text(_t["connections.aws_secret_key"], size="2", weight="bold"),
            html_for="cfg-aws-secret-access-key",
        ),
        config_input(
            "aws_secret_access_key",
            secret=True,
            placeholder=_t["connections.ph_secret_key"],
            value=ConnectionState.form_aws_secret_access_key,
            on_change=ConnectionState.set_form_aws_secret_access_key,
        ),
        rx.el.label(
            rx.text(_t["connections.region"], size="2", weight="bold"), html_for="cfg-region-name"
        ),
        config_input(
            "region_name",
            placeholder=_t["connections.ph_region"],
            value=ConnectionState.form_region_name,
            on_change=ConnectionState.set_form_region_name,
        ),
        rx.el.label(
            rx.text(_t["connections.endpoint_url"], size="2", weight="bold"),
            html_for="cfg-endpoint-url",
        ),
        config_input(
            "endpoint_url",
            placeholder=_t["connections.ph_endpoint_url"],
            value=ConnectionState.form_endpoint_url,
            on_change=ConnectionState.set_form_endpoint_url,
        ),
        spacing="2",
        width="100%",
    )


def file_upload_fields() -> rx.Component:
    """File upload widget + fallback path for csv/json/parquet connections."""
    return rx.vstack(
        rx.text(_t["connections.upload_file"], size="2", weight="bold"),
        named_upload(
            rx.button(
                rx.icon("upload", size=16),
                _t["connections.upload_file"],
                variant="outline",
                cursor="pointer",
            ),
            # core#1568. This one is rendered only for csv/json/parquet, so the a11y sweep — which
            # loads the connection form with PostgreSQL fields — never scored it. It was never
            # clean, only unmeasured.
            accessible_name=_t["connections.upload_file"],
            id="file_upload",
            max_size=20 * 1024 * 1024,
            # core#1604. This used to be a literal dict of `.csv`/`.json`/`.parquet`, one of
            # three independent copies of our supported-extension list, and the narrowest.
            # A browse dialog filters by `accept`, so the five extensions our own guides tell
            # readers to select — `.tsv`, `.txt`, `.jsonl`, `.ndjson`, `.parq` — simply were
            # not listed. No error and nothing to search for, which is worse than a refusal.
            accept=upload_accept_map(),
            on_drop=ConnectionState.handle_file_upload(rx.upload_files(upload_id="file_upload")),
            no_drag=True,
            width="100%",
        ),
        rx.cond(
            ConnectionState.form_uploaded_file_name != "",
            rx.hstack(
                rx.icon("file", size=16),
                rx.text(
                    _t["connections.file_uploaded"],
                    size="2",
                ),
                rx.text(ConnectionState.form_uploaded_file_name, size="2"),
                spacing="2",
            ),
        ),
        rx.el.label(
            rx.text(_t["connections.or_enter_path"], size="1", color_scheme="gray"),
            html_for="cfg-bucket-url",
        ),
        config_input(
            "bucket_url",
            placeholder=_t["connections.ph_file_path"],
            value=ConnectionState.form_bucket_url,
            on_change=ConnectionState.set_form_bucket_url,
        ),
        spacing="2",
        width="100%",
    )


def rest_api_fields() -> rx.Component:
    """Fields for rest_api."""
    return rx.vstack(
        # Required here, in the form and in the stored-config schema alike: a blank Base URL
        # is refused by `_validate_connection_form` for rest_api (SPEC_FIELD_REQUIREDNESS §2.1).
        labelled_config_input(
            _t["connections.base_url"],
            "base_url",
            required=True,
            placeholder=_t["connections.ph_base_url"],
            value=ConnectionState.form_base_url,
            on_change=ConnectionState.set_form_base_url,
        ),
        # Genuinely optional here: an unauthenticated endpoint is a real use
        # case (the production `githubpublicapi` connection has an empty key),
        # which is why core#822 split this key rather than reworded it.
        rx.el.label(
            rx.text(_t["connections.api_key_optional"], size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_api_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
        ),
        rx.el.label(
            rx.text(_t["connections.extra_headers"], size="2", weight="bold"),
            html_for="cfg-extra-headers",
        ),
        config_text_area(
            "extra_headers",
            placeholder=_t["connections.ph_extra_headers"],
            value=ConnectionState.form_extra_headers,
            on_change=ConnectionState.set_form_extra_headers,
        ),
        spacing="2",
        width="100%",
    )


def google_sheets_fields() -> rx.Component:
    """Fields for google_sheets connection."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.spreadsheet_url"], " *", size="2", weight="bold"),
            html_for="cfg-spreadsheet-url",
        ),
        config_input(
            "spreadsheet_url",
            placeholder=_t["connections.ph_spreadsheet_url"],
            value=ConnectionState.form_spreadsheet_url,
            on_change=ConnectionState.set_form_spreadsheet_url,
            required=True,
        ),
        # core#1610. The hand-written star had no HTML required, so a screen reader
        # announced the field as optional and the save still refused a blank.
        field_label(
            _t["connections.service_account_json"],
            required=True,
            field="service_account_json",
        ),
        config_text_area(
            "service_account_json",
            placeholder=_t["connections.ph_service_account_json"],
            value=ConnectionState.form_service_account_json,
            on_change=ConnectionState.set_form_service_account_json,
            min_height="120px",
            required=True,
        ),
        rx.callout(
            _t["connections.share_spreadsheet"],
            icon="info",
        ),
        spacing="2",
        width="100%",
    )


def clickhouse_fields() -> rx.Component:
    """Fields for clickhouse — extends db_fields with secure + cluster replication."""
    return rx.vstack(
        db_fields(),
        rx.flex(
            rx.checkbox(
                _t["connections.secure"],
                checked=ConnectionState.form_secure,
                on_change=ConnectionState.set_form_secure,
            ),
            spacing="2",
            align="center",
        ),
        rx.flex(
            rx.checkbox(
                _t["connections.cluster_replication"],
                checked=ConnectionState.form_cluster_replication,
                on_change=ConnectionState.set_form_cluster_replication,
            ),
            spacing="2",
            align="center",
        ),
        rx.cond(
            ConnectionState.form_cluster_replication,
            rx.callout(
                _t["connections.cluster_hint"],
                icon="info",
                size="1",
            ),
        ),
        spacing="2",
        width="100%",
    )


def duckdb_fields() -> rx.Component:
    """Fields for duckdb — path to database file."""
    return rx.vstack(
        # core#1311 slice 4, and 🚨 this site is UN-GATED: `_validate_connection_form` has no
        # `duckdb` branch at all (SPEC_FIELD_REQUIREDNESS §2.8 — 20 of 37 types have none), so the
        # form prints the marker, announces `required`, and saves the field blank. The ruling in §4
        # is that the marker is right and the GATE is missing: keep `required=True` here and add the
        # branch on core#1547. Deleting the attribute to "make the signals agree" agrees them on
        # the wrong value — `connection_service.py:1119` builds `duckdb:///{path}`, so a blank path
        # only moves the failure to connect time, where the user has lost the field that caused it.
        labelled_config_input(
            _t["connections.db_path"],
            "path",
            required=True,
            placeholder=_t["connections.ph_duckdb_path"],
            value=ConnectionState.form_path,
            on_change=ConnectionState.set_form_path,
        ),
        spacing="2",
        width="100%",
    )


def stripe_fields() -> rx.Component:
    """Fields for stripe source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_stripe_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def github_fields() -> rx.Component:
    """Fields for github source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.access_token"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_github_token"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.owner"], " *", size="2", weight="bold"), html_for="cfg-owner"
        ),
        config_input(
            "owner",
            placeholder=_t["connections.ph_github_owner"],
            value=ConnectionState.form_owner,
            on_change=ConnectionState.set_form_owner,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.repo"], " *", size="2", weight="bold"), html_for="cfg-repo"
        ),
        config_input(
            "repo",
            placeholder=_t["connections.ph_github_repo"],
            value=ConnectionState.form_repo,
            on_change=ConnectionState.set_form_repo,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def asana_fields() -> rx.Component:
    """Fields for asana — the access token, plus the workspace that scopes what loads (core#1574).

    Split out of the shared ``saas_api_key_fields()`` because Asana needs a second field and the
    others sharing that renderer do not. The reason it needs one is measured, not stylistic: Asana's
    ``GET /tasks`` is invalid without a scope, so the connector's own headline table could not load,
    and the only scope a user can supply from a form is which workspace's projects to walk.

    ⚠️ **Workspace is OPTIONAL and carries no marker** (`SPEC_FIELD_REQUIREDNESS` §2.3 — mark
    required, never optional). ``GET /projects`` with no workspace is a measured 200, so a blank
    value is a working configuration: every project the token can reach. That is also why
    ``_validate_connection_form`` is not asked to refuse a blank here.
    """
    return rx.vstack(
        labelled_config_input(
            _t["connections.api_key"],
            "api_key",
            required=True,
            secret=True,
            placeholder=_t["connections.ph_api_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
        ),
        labelled_config_input(
            _t["connections.workspace"],
            "workspace",
            required=False,
            placeholder=_t["connections.ph_asana_workspace"],
            value=ConnectionState.form_workspace,
            on_change=ConnectionState.set_form_workspace,
        ),
        spacing="2",
        width="100%",
    )


def databricks_fields() -> rx.Component:
    """Fields for databricks."""
    return rx.vstack(
        # core#1311 slice 4, and 🚨 all three of these are UN-GATED: `_validate_connection_form`
        # has no `databricks` branch (SPEC_FIELD_REQUIREDNESS §2.8), and `http_path` and `token`
        # are not even parameters of it. Same ruling as duckdb above: the marker is right, the gate
        # is missing, and `required=True` stays here while core#1547 adds the branch — including
        # handing the two missing fields to the validator, which is why that is not a one-liner.
        # `connection_service.py:1104` builds `databricks://token:{token}@{host}`.
        #
        # ⚠️ Catalog, two fields below, is the opposite case and is NOT part of this slice: it is
        # schema-required (`connection_schemas.py:162-170`) and shows no marker and no attribute, so
        # it is the one field of the five that gains a marker. core#1547 AC3.
        labelled_config_input(
            _t["connections.host"],
            "host",
            required=True,
            placeholder=_t["connections.ph_databricks_host"],
            value=ConnectionState.form_host,
            on_change=ConnectionState.set_form_host,
        ),
        labelled_config_input(
            _t["connections.http_path"],
            "http_path",
            required=True,
            placeholder=_t["connections.ph_http_path"],
            value=ConnectionState.form_http_path,
            on_change=ConnectionState.set_form_http_path,
        ),
        labelled_config_input(
            _t["connections.token"],
            "token",
            required=True,
            secret=True,
            placeholder=_t["connections.ph_token"],
            value=ConnectionState.form_token,
            on_change=ConnectionState.set_form_token,
        ),
        # core#1547 AC2/AC3. Catalog is schema-required (`connection_schemas.py`: `required`
        # carries host, http_path, token AND catalog) and showed **neither** a marker nor the
        # attribute — so it was absent from the "carries `required=True`" sweep *and* from the
        # "shows a `*`" sweep, while the four fields needing nothing were present in both.
        #
        # Derived via `labelled_config_input`, not hand-written, so the marker and the attribute
        # come from one value and cannot disagree. Safe from the double-marker trap that sank AC2's
        # first wording: `connections.catalog` is plain in all nine locales — it is the four keys
        # ABOVE that carry a baked ` *`, which is why they keep `rx.el.label` until core#1311's
        # de-asterisking lands (SPEC_FIELD_REQUIREDNESS §2.9: a key is de-asterisked once, and the
        # two halves are one change).
        labelled_config_input(
            _t["connections.catalog"],
            "catalog",
            required=True,
            placeholder=_t["connections.ph_catalog"],
            value=ConnectionState.form_catalog,
            on_change=ConnectionState.set_form_catalog,
        ),
        rx.el.label(
            rx.text(_t["connections.schema"], size="2", weight="bold"), html_for="cfg-schema"
        ),
        config_input(
            "schema",
            placeholder=_t["connections.ph_schema"],
            value=ConnectionState.form_schema,
            on_change=ConnectionState.set_form_schema,
        ),
        spacing="2",
        width="100%",
    )


def saas_api_key_fields() -> rx.Component:
    """Shared fields for SaaS sources that only need an API key (HubSpot, Slack)."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_api_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def salesforce_fields() -> rx.Component:
    """Fields for salesforce source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.access_token"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_salesforce_token"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.instance_url"], " *", size="2", weight="bold"),
            html_for="cfg-instance-url",
        ),
        config_input(
            "instance_url",
            placeholder=_t["connections.ph_instance_url"],
            value=ConnectionState.form_instance_url,
            on_change=ConnectionState.set_form_instance_url,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def shopify_fields() -> rx.Component:
    """Fields for shopify source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_shopify_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.store_name"], " *", size="2", weight="bold"),
            html_for="cfg-store",
        ),
        config_input(
            "store",
            placeholder=_t["connections.ph_store_name"],
            value=ConnectionState.form_store,
            on_change=ConnectionState.set_form_store,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def jira_fields() -> rx.Component:
    """Fields for jira source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.jira_domain"], " *", size="2", weight="bold"),
            html_for="cfg-domain",
        ),
        config_input(
            "domain",
            placeholder=_t["connections.ph_jira_domain"],
            value=ConnectionState.form_domain,
            on_change=ConnectionState.set_form_domain,
            required=True,
        ),
        # core#1606. Derived marker, not a hand-written " *": the key is "Email" in every locale,
        # so a baked glyph would double (SPEC_FIELD_REQUIREDNESS §2.9).
        field_label(_t["connections.jira_email"], required=True, field="email"),
        config_input(
            "email",
            placeholder=_t["connections.ph_jira_email"],
            value=ConnectionState.form_email,
            on_change=ConnectionState.set_form_email,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_jira_token"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def google_analytics_fields() -> rx.Component:
    """Fields for google_analytics source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.property_id"], " *", size="2", weight="bold"),
            html_for="cfg-property-id",
        ),
        config_input(
            "property_id",
            placeholder=_t["connections.ph_property_id"],
            value=ConnectionState.form_property_id,
            on_change=ConnectionState.set_form_property_id,
            required=True,
        ),
        # core#1606. The plain key, plus a derived marker — not `service_account_json_optional`,
        # which stated a falsehood. `config_text_area` forwards `required` to the textarea.
        field_label(
            _t["connections.service_account_json"],
            required=True,
            field="api_key",
        ),
        config_text_area(
            "api_key",
            placeholder=_t["connections.ph_service_account_json"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def google_ads_fields() -> rx.Component:
    """Fields for google_ads source (core#555).

    Six fields, which is more than any other SaaS source here, and the count is
    the point: the connector previously collected `customer_id` plus a service
    account JSON and could not authenticate with either. Google Ads needs a
    developer token on every request, and a *user* OAuth credential rather than
    a service account.

    This is also where core#618 was found. ``Customer ID`` sits exactly in the
    slot Chrome treats as the username, immediately above a password input, so
    the account email and the account password landed in the top two fields —
    and ``developer_token`` is sent to Google as a request header.
    """
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.customer_id"], " *", size="2", weight="bold"),
            html_for="cfg-customer-id",
        ),
        config_input(
            "customer_id",
            placeholder=_t["connections.ph_customer_id"],
            value=ConnectionState.form_customer_id,
            on_change=ConnectionState.set_form_customer_id,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.developer_token"], " *", size="2", weight="bold"),
            html_for="cfg-developer-token",
        ),
        config_input(
            "developer_token",
            secret=True,
            placeholder=_t["connections.ph_developer_token"],
            value=ConnectionState.form_developer_token,
            on_change=ConnectionState.set_form_developer_token,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.oauth_client_id"], " *", size="2", weight="bold"),
            html_for="cfg-client-id",
        ),
        config_input(
            "client_id",
            placeholder=_t["connections.ph_oauth_client_id"],
            value=ConnectionState.form_client_id,
            on_change=ConnectionState.set_form_client_id,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.oauth_client_secret"], " *", size="2", weight="bold"),
            html_for="cfg-client-secret",
        ),
        config_input(
            "client_secret",
            secret=True,
            placeholder=_t["connections.ph_oauth_client_secret"],
            value=ConnectionState.form_client_secret,
            on_change=ConnectionState.set_form_client_secret,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.oauth_refresh_token"], " *", size="2", weight="bold"),
            html_for="cfg-refresh-token",
        ),
        config_input(
            "refresh_token",
            secret=True,
            placeholder=_t["connections.ph_oauth_refresh_token"],
            value=ConnectionState.form_refresh_token,
            on_change=ConnectionState.set_form_refresh_token,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.login_customer_id"], size="2", weight="bold"),
            html_for="cfg-login-customer-id",
        ),
        config_input(
            "login_customer_id",
            placeholder=_t["connections.ph_customer_id"],
            value=ConnectionState.form_login_customer_id,
            on_change=ConnectionState.set_form_login_customer_id,
        ),
        spacing="2",
        width="100%",
    )


def facebook_ads_fields() -> rx.Component:
    """Fields for facebook_ads source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.access_token"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_fb_token"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.account_id"], " *", size="2", weight="bold"),
            html_for="cfg-account-id",
        ),
        config_input(
            "account_id",
            placeholder=_t["connections.ph_fb_account_id"],
            value=ConnectionState.form_account_id,
            on_change=ConnectionState.set_form_account_id,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def zendesk_fields() -> rx.Component:
    """Fields for zendesk source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.zendesk_subdomain"], " *", size="2", weight="bold"),
            html_for="cfg-domain",
        ),
        config_input(
            "domain",
            placeholder=_t["connections.ph_zendesk_subdomain"],
            value=ConnectionState.form_domain,
            on_change=ConnectionState.set_form_domain,
            required=True,
        ),
        # core#1606. Same derived marker as Jira. The key stays `connections.jira_email`: renaming
        # it touches nine locales and two renderers, and the displayed word is already "Email".
        field_label(_t["connections.jira_email"], required=True, field="email"),
        config_input(
            "email",
            placeholder=_t["connections.ph_jira_email"],
            value=ConnectionState.form_email,
            on_change=ConnectionState.set_form_email,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_zendesk_token"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def freshdesk_fields() -> rx.Component:
    """Fields for freshdesk source (domain + API key)."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.freshdesk_domain"], " *", size="2", weight="bold"),
            html_for="cfg-domain",
        ),
        config_input(
            "domain",
            placeholder=_t["connections.ph_freshdesk_domain"],
            value=ConnectionState.form_domain,
            on_change=ConnectionState.set_form_domain,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_api_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def airtable_fields() -> rx.Component:
    """Fields for airtable source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.api_key"], " *", size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            placeholder=_t["connections.ph_airtable_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.base_id"], " *", size="2", weight="bold"),
            html_for="cfg-base-id",
        ),
        config_input(
            "base_id",
            placeholder=_t["connections.ph_base_id"],
            value=ConnectionState.form_base_id,
            on_change=ConnectionState.set_form_base_id,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def kafka_fields() -> rx.Component:
    """Fields for kafka source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.bootstrap_servers"], " *", size="2", weight="bold"),
            html_for="cfg-bootstrap-servers",
        ),
        config_input(
            "bootstrap_servers",
            placeholder=_t["connections.ph_bootstrap_servers"],
            value=ConnectionState.form_bootstrap_servers,
            on_change=ConnectionState.set_form_bootstrap_servers,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.topics"], " *", size="2", weight="bold"), html_for="cfg-topics"
        ),
        config_input(
            "topics",
            placeholder=_t["connections.ph_topics"],
            value=ConnectionState.form_topics,
            on_change=ConnectionState.set_form_topics,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.group_id"], size="2", weight="bold"), html_for="cfg-group-id"
        ),
        config_input(
            "group_id",
            placeholder=_t["connections.ph_group_id"],
            value=ConnectionState.form_group_id,
            on_change=ConnectionState.set_form_group_id,
        ),
        # ── Authentication (core#1054) ──────────────────────────────────────
        # Optional in the schema, unavoidable in practice: every managed Kafka
        # free tier — Confluent Cloud, Redpanda Serverless, Aiven, Upstash — is
        # SASL over TLS, so without these the form can only describe a broker
        # the operator runs unauthenticated on a private network.
        #
        # The placeholders are protocol and mechanism identifiers, not prose, so
        # they are literals rather than i18n keys — `WORKFLOW_RULES` §6 lists
        # placeholders and technical identifiers as the two things not to
        # translate, and these are both at once. The labels are translated.
        rx.el.label(
            rx.text(_t["connections.security_protocol"], size="2", weight="bold"),
            html_for="cfg-security-protocol",
        ),
        config_input(
            "security_protocol",
            placeholder="SASL_SSL",
            value=ConnectionState.form_security_protocol,
            on_change=ConnectionState.set_form_security_protocol,
        ),
        rx.el.label(
            rx.text(_t["connections.sasl_mechanism"], size="2", weight="bold"),
            html_for="cfg-sasl-mechanism",
        ),
        config_input(
            "sasl_mechanism",
            placeholder="PLAIN",
            value=ConnectionState.form_sasl_mechanism,
            on_change=ConnectionState.set_form_sasl_mechanism,
        ),
        rx.el.label(
            rx.text(_t["connections.sasl_username"], size="2", weight="bold"),
            html_for="cfg-sasl-plain-username",
        ),
        config_input(
            "sasl_plain_username",
            value=ConnectionState.form_sasl_plain_username,
            on_change=ConnectionState.set_form_sasl_plain_username,
        ),
        rx.el.label(
            rx.text(_t["connections.sasl_password"], size="2", weight="bold"),
            html_for="cfg-sasl-plain-password",
        ),
        config_input(
            "sasl_plain_password",
            secret=True,
            value=ConnectionState.form_sasl_plain_password,
            on_change=ConnectionState.set_form_sasl_plain_password,
        ),
        # Optional, and blank on a connection that has no registry. The published
        # page still counts the seven fields above; these three are separate.
        rx.el.label(
            rx.text(_t["connections.schema_registry_url"], size="2", weight="bold"),
            html_for="cfg-schema-registry-url",
        ),
        config_input(
            "schema_registry_url",
            value=ConnectionState.form_schema_registry_url,
            on_change=ConnectionState.set_form_schema_registry_url,
        ),
        rx.el.label(
            rx.text(_t["connections.schema_registry_username"], size="2", weight="bold"),
            html_for="cfg-schema-registry-username",
        ),
        config_input(
            "schema_registry_username",
            value=ConnectionState.form_schema_registry_username,
            on_change=ConnectionState.set_form_schema_registry_username,
        ),
        rx.el.label(
            rx.text(_t["connections.schema_registry_password"], size="2", weight="bold"),
            html_for="cfg-schema-registry-password",
        ),
        config_input(
            "schema_registry_password",
            secret=True,
            value=ConnectionState.form_schema_registry_password,
            on_change=ConnectionState.set_form_schema_registry_password,
        ),
        spacing="2",
        width="100%",
    )


def mongodb_fields() -> rx.Component:
    """Fields for mongodb (host/port/user/pass/database/auth_source + TLS, SRV).

    **The first dependent field in the connection form** (core#626 D2). The only
    conditional rendering that existed before was type→field-group, the raw-JSON
    toggle, and one checkbox→callout. Keep it to exactly this — hide Port,
    disable TLS, show one callout — rather than growing a dependent-field
    framework for two controls.

    ⚠️ TLS uses its own ``form_mongodb_tls`` and deliberately **not**
    ``form_secure``, which is ClickHouse's *Use HTTPS (TLS)*. Sharing a var
    because the labels rhyme means a user who ticks it on ClickHouse and then
    switches the dropdown to MongoDB arrives with TLS silently pre-checked —
    against a server without TLS, a connection failure with no visible cause.
    """
    return rx.vstack(
        # core#1311 slice 4. `_validate_connection_form`'s mongodb branch refuses a blank host
        # (:341), so this site is gated and the field is required on the form (§2.7). Note the
        # contrast with the Port field immediately below, which renders the SAME builder's other
        # shared key and is correctly optional — that pair is why `connections.host` could not keep
        # carrying the marker inside its string.
        labelled_config_input(
            _t["connections.host"],
            "host",
            required=True,
            placeholder=_t["connections.ph_host"],
            value=ConnectionState.form_host,
            on_change=ConnectionState.set_form_host,
        ),
        # A DNS seed list connection takes no port, so the field is not merely
        # ignored — it is not collected. `_build_config` drops it too; a hidden
        # field that still writes its value is how a stale port reaches a URI
        # the spec forbids it in.
        rx.cond(
            ~ConnectionState.form_mongodb_srv,
            # 🚨 core#1311 slice 2, and this site is why the slice exists. The label rendered
            # "Port *" — the marker baked into the translation, which cannot vary by connector —
            # over an input with NO `required` attribute. So the field told a sighted user it was
            # mandatory and told a screen reader it was not: SPEC_FIELD_REQUIREDNESS §1c, at a
            # second site, with Postgres rendering the SAME i18n key as the positive control.
            #
            # It is OPTIONAL, and that is correct rather than a bug to fix the other way.
            # `_validate_connection_form`'s mongodb branch checks host and database and omits
            # port deliberately: MongoDB has a real default port (27017, and `CONFIG_SCHEMAS`
            # carries it) and the connector works without the field. Adding it to the validator
            # would change WHICH fields are required — out of scope per §4 — and would break a
            # working leave-it-blank path to make a label true. Product ruled this on the issue,
            # with the same reasoning as openapi's base_url.
            labelled_config_input(
                _t["connections.port"],
                "port",
                required=False,
                placeholder=_t["connections.ph_port"],
                value=ConnectionState.form_port,
                on_change=ConnectionState.set_form_port,
            ),
        ),
        rx.el.label(rx.text(_t["connections.user"], size="2", weight="bold"), html_for="cfg-user"),
        config_input(
            "user",
            placeholder=_t["connections.ph_user"],
            value=ConnectionState.form_user,
            on_change=ConnectionState.set_form_user,
        ),
        rx.el.label(
            rx.text(_t["connections.password"], size="2", weight="bold"), html_for="cfg-password"
        ),
        config_input(
            "password",
            secret=True,
            placeholder=_t["connections.ph_password"],
            value=ConnectionState.form_password,
            on_change=ConnectionState.set_form_password,
        ),
        # `_validate_connection_form` refuses a blank database for every `_DB_TYPES` connector
        # (:317) and for mongodb (:343), so by SPEC_FIELD_REQUIREDNESS §2.7 the field is required
        # on this form and one value now sets both the marker and the attribute.
        labelled_config_input(
            _t["connections.database"],
            "database",
            required=True,
            placeholder=_t["connections.ph_database"],
            value=ConnectionState.form_database,
            on_change=ConnectionState.set_form_database,
        ),
        # core#625 added `auth_source` to CONFIG_SCHEMAS with a test whose
        # docstring reads "a setting with no surface is the core#499 mistake".
        # It had no surface: reachable only through the raw-JSON escape hatch,
        # and it did not survive a structured-form save (core#638).
        rx.el.label(
            rx.text(_t["connections.auth_source"], size="2", weight="bold"),
            html_for="cfg-auth-source",
        ),
        config_input(
            "auth_source",
            placeholder="admin",
            value=ConnectionState.form_auth_source,
            on_change=ConnectionState.set_form_auth_source,
        ),
        rx.text(_t["connections.auth_source_hint"], size="1", color="var(--gray-11)"),
        rx.flex(
            rx.checkbox(
                _t["connections.mongodb_srv"],
                checked=ConnectionState.form_mongodb_srv,
                on_change=ConnectionState.set_form_mongodb_srv,
            ),
            spacing="2",
            align="center",
        ),
        rx.flex(
            rx.checkbox(
                _t["connections.mongodb_tls"],
                # Checked and non-interactive under SRV. Letting a user
                # construct a combination the driver overrides anyway is a
                # control that lies about its effect, which is worse than none.
                checked=ConnectionState.form_mongodb_tls | ConnectionState.form_mongodb_srv,
                on_change=ConnectionState.set_form_mongodb_tls,
                disabled=ConnectionState.form_mongodb_srv,
            ),
            spacing="2",
            align="center",
        ),
        rx.cond(
            ConnectionState.form_mongodb_srv,
            rx.callout(_t["connections.mongodb_srv_hint"], icon="info", size="1"),
        ),
        spacing="2",
        width="100%",
    )


def oracle_fields() -> rx.Component:
    """Fields for Oracle — db fields + service-name guidance + a legacy-SID toggle.

    The shared ``database`` field holds the Oracle **service name** by default
    (PDB/RAC/Autonomous); the hint says so. Check the toggle for classic
    single-instance Oracle addressed by SID.
    """
    return rx.vstack(
        db_fields(),
        rx.callout(_t["connections.oracle_service_hint"], icon="info", size="1"),
        rx.flex(
            rx.checkbox(
                _t["connections.oracle_use_sid"],
                checked=ConnectionState.form_oracle_use_sid,
                on_change=ConnectionState.set_form_oracle_use_sid,
            ),
            spacing="2",
            align="center",
        ),
        spacing="2",
        width="100%",
    )


def openapi_fields() -> rx.Component:
    """Fields for the OpenAPI connector — paste a spec; endpoints auto-discovered on save."""
    return rx.vstack(
        rx.callout(_t["connections.openapi_hint"], icon="info", size="1"),
        # core#1610. Same shape as the Sheets JSON field: derived marker, and
        # required on the textarea. base_url below stays optional.
        field_label(
            _t["connections.openapi_spec"],
            required=True,
            field="openapi_spec",
        ),
        config_text_area(
            "openapi_spec",
            placeholder=_t["connections.ph_openapi_spec"],
            value=ConnectionState.form_openapi_spec,
            on_change=ConnectionState.set_form_openapi_spec,
            min_height="160px",
            required=True,
        ),
        # NOT required here, and the difference from rest_api is real: a blank Base URL saves, and
        # connection_state.py backfills it from the spec's `servers` entry. The stored-config schema
        # still lists base_url as required; that difference is recorded, and routed to Product, in
        # tests/test_ui/test_field_requiredness.py (SPEC_FIELD_REQUIREDNESS §4).
        labelled_config_input(
            _t["connections.base_url"],
            "base_url",
            required=False,
            placeholder=_t["connections.ph_base_url"],
            value=ConnectionState.form_base_url,
            on_change=ConnectionState.set_form_base_url,
        ),
        # Optional for the same reason as rest_api above (core#822).
        rx.el.label(
            rx.text(_t["connections.api_key_optional"], size="2", weight="bold"),
            html_for="cfg-api-key",
        ),
        config_input(
            "api_key",
            secret=True,
            # core#1348: openapi's own placeholder. The shared `ph_api_key` says
            # "API key for Authorization header", but for openapi the spec's
            # securitySchemes decide where the key goes (a header the spec names,
            # a query parameter, a cookie, or HTTP Basic's username -- see
            # openapi_import._extract_auth), so naming the Authorization header
            # here is wrong for this connector.
            placeholder=_t["connections.ph_openapi_api_key"],
            value=ConnectionState.form_api_key,
            on_change=ConnectionState.set_form_api_key,
        ),
        spacing="2",
        width="100%",
    )


def servicenow_fields() -> rx.Component:
    """Fields for a ServiceNow source."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.servicenow_instance"], " *", size="2", weight="bold"),
            html_for="cfg-instance",
        ),
        config_input(
            "instance",
            placeholder="dev12345",
            value=ConnectionState.form_instance,
            on_change=ConnectionState.set_form_instance,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.servicenow_username"], " *", size="2", weight="bold"),
            html_for="cfg-username",
        ),
        config_input(
            "username",
            placeholder="loader",
            value=ConnectionState.form_username,
            on_change=ConnectionState.set_form_username,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.servicenow_password"], " *", size="2", weight="bold"),
            html_for="cfg-password",
        ),
        config_input(
            "password",
            secret=True,
            value=ConnectionState.form_password,
            on_change=ConnectionState.set_form_password,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.servicenow_table"], " *", size="2", weight="bold"),
            html_for="cfg-table",
        ),
        config_input(
            "table",
            placeholder="incident",
            value=ConnectionState.form_table,
            on_change=ConnectionState.set_form_table,
            required=True,
        ),
        spacing="2",
        width="100%",
    )


def sharepoint_fields() -> rx.Component:
    """Fields for a SharePoint source. List sync and file sync are modes."""
    return rx.vstack(
        rx.el.label(
            rx.text(_t["connections.sharepoint_tenant_id"], " *", size="2", weight="bold"),
            html_for="cfg-tenant-id",
        ),
        config_input(
            "tenant_id",
            placeholder="directory-id",
            value=ConnectionState.form_tenant_id,
            on_change=ConnectionState.set_form_tenant_id,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_client_id"], " *", size="2", weight="bold"),
            html_for="cfg-client-id",
        ),
        config_input(
            "client_id",
            placeholder="application-id",
            value=ConnectionState.form_client_id,
            on_change=ConnectionState.set_form_client_id,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_client_secret"], " *", size="2", weight="bold"),
            html_for="cfg-client-secret",
        ),
        config_input(
            "client_secret",
            secret=True,
            value=ConnectionState.form_client_secret,
            on_change=ConnectionState.set_form_client_secret,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_site_id"], " *", size="2", weight="bold"),
            html_for="cfg-site-id",
        ),
        config_input(
            "site_id",
            placeholder="host,site-collection-id,web-id",
            value=ConnectionState.form_site_id,
            on_change=ConnectionState.set_form_site_id,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_mode"], " *", size="2", weight="bold"),
            html_for="cfg-mode",
        ),
        config_input(
            "mode",
            placeholder="list",
            value=ConnectionState.form_mode,
            on_change=ConnectionState.set_form_mode,
            required=True,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_list_title"], size="2", weight="bold"),
            html_for="cfg-list-title",
        ),
        config_input(
            "list_title",
            placeholder="Tasks",
            value=ConnectionState.form_list_title,
            on_change=ConnectionState.set_form_list_title,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_library"], size="2", weight="bold"),
            html_for="cfg-library",
        ),
        config_input(
            "library",
            placeholder="Documents",
            value=ConnectionState.form_library,
            on_change=ConnectionState.set_form_library,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_folder_path"], size="2", weight="bold"),
            html_for="cfg-folder-path",
        ),
        config_input(
            "folder_path",
            placeholder="reports",
            value=ConnectionState.form_folder_path,
            on_change=ConnectionState.set_form_folder_path,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_file_type"], size="2", weight="bold"),
            html_for="cfg-file-type",
        ),
        config_input(
            "file_type",
            placeholder="csv",
            value=ConnectionState.form_file_type,
            on_change=ConnectionState.set_form_file_type,
        ),
        rx.el.label(
            rx.text(_t["connections.sharepoint_table_name"], size="2", weight="bold"),
            html_for="cfg-table-name",
        ),
        config_input(
            "table_name",
            placeholder="rows",
            value=ConnectionState.form_table_name,
            on_change=ConnectionState.set_form_table_name,
        ),
        spacing="2",
        width="100%",
    )


def type_fields() -> rx.Component:
    """Render the appropriate config fields based on selected connection type."""
    return rx.fragment(
        rx.cond(
            (ConnectionState.form_type == "postgres")
            | (ConnectionState.form_type == "mysql")
            | (ConnectionState.form_type == "mssql")
            | (ConnectionState.form_type == "redshift")
            | (ConnectionState.form_type == "synapse"),
            db_fields(),
        ),
        rx.cond(ConnectionState.form_type == "clickhouse", clickhouse_fields()),
        rx.cond(ConnectionState.form_type == "oracle", oracle_fields()),
        rx.cond(ConnectionState.form_type == "duckdb", duckdb_fields()),
        rx.cond(ConnectionState.form_type == "databricks", databricks_fields()),
        rx.cond(ConnectionState.form_type == "sqlite", sqlite_fields()),
        rx.cond(ConnectionState.form_type == "bigquery", bigquery_fields()),
        rx.cond(ConnectionState.form_type == "snowflake", snowflake_fields()),
        rx.cond(ConnectionState.form_type == "s3", s3_fields()),
        rx.cond(
            (ConnectionState.form_type == "csv")
            | (ConnectionState.form_type == "json")
            | (ConnectionState.form_type == "parquet"),
            file_upload_fields(),
        ),
        rx.cond(ConnectionState.form_type == "rest_api", rest_api_fields()),
        rx.cond(ConnectionState.form_type == "openapi", openapi_fields()),
        rx.cond(ConnectionState.form_type == "google_sheets", google_sheets_fields()),
        rx.cond(ConnectionState.form_type == "mongodb", mongodb_fields()),
        rx.cond(ConnectionState.form_type == "stripe", stripe_fields()),
        rx.cond(ConnectionState.form_type == "github", github_fields()),
        rx.cond(
            (ConnectionState.form_type == "hubspot")
            | (ConnectionState.form_type == "slack")
            | (ConnectionState.form_type == "pipedrive"),
            saas_api_key_fields(),
        ),
        # core#1574 moved asana off the shared renderer: it needs a workspace field, and the other
        # three sharing `saas_api_key_fields()` do not.
        rx.cond(ConnectionState.form_type == "asana", asana_fields()),
        rx.cond(ConnectionState.form_type == "salesforce", salesforce_fields()),
        rx.cond(ConnectionState.form_type == "shopify", shopify_fields()),
        rx.cond(ConnectionState.form_type == "jira", jira_fields()),
        rx.cond(ConnectionState.form_type == "google_analytics", google_analytics_fields()),
        rx.cond(ConnectionState.form_type == "google_ads", google_ads_fields()),
        rx.cond(ConnectionState.form_type == "facebook_ads", facebook_ads_fields()),
        rx.cond(ConnectionState.form_type == "zendesk", zendesk_fields()),
        rx.cond(ConnectionState.form_type == "freshdesk", freshdesk_fields()),
        rx.cond(ConnectionState.form_type == "airtable", airtable_fields()),
        rx.cond(
            ConnectionState.form_type == "notion",
            saas_api_key_fields(),
        ),
        rx.cond(ConnectionState.form_type == "kafka", kafka_fields()),
        rx.cond(ConnectionState.form_type == "servicenow", servicenow_fields()),
        rx.cond(ConnectionState.form_type == "sharepoint", sharepoint_fields()),
    )
