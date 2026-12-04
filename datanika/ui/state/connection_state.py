"""Connection state for Reflex UI."""

import asyncio
import json
import logging
import re

import reflex as rx
from pydantic import BaseModel

from datanika.config import settings
from datanika.errors import UserFacingError
from datanika.models.connection import ConnectionType
from datanika.services.connection_service import (
    CONNECTION_TEST_BUDGET_SECONDS,
    ConnectionService,
    ConnectionVerdict,
    LocalPathNotAllowedError,
    try_submit_connection_test,
)
from datanika.services.encryption import EncryptionService
from datanika.ui.state.base_state import BaseState, get_sync_session

logger = logging.getLogger(__name__)

#: ``ConnectionVerdict.reason`` → i18n key (SPEC_LOCAL_FILE_CONNECTIONS D6).
#:
#: 🚨 **The keys live here, in the UI, and that is deliberate twice over.**
#:
#: 1. ``BaseState._translated``'s own rule: *"Services raise plain English —
#:    they have no locale and no business having one."* A service returning an
#:    i18n key puts a presentation concern one layer down, where the API and the
#:    Celery tasks that also call ``test_connection`` have no use for it.
#: 2. ``tests/test_i18n``'s orphan scanner walks ``datanika/ui`` **only**. A key
#:    whose sole literal sits in ``services/`` reads as an orphan, and the
#:    documented remedy for a false orphan is to *delete the key* — which
#:    silently drops nine translations with every check green (core#872). Keeping
#:    the literals in the scanned tree keeps that check honest in both
#:    directions rather than widening what it can see.
_VERDICT_KEYS = {
    "file_found": "connections.test_file_found",
    "file_missing": "connections.test_file_missing",
    "file_unopenable": "connections.test_file_unopenable",
    "file_in_memory": "connections.test_file_in_memory",
    "driver_unavailable": "connections.test_driver_unavailable",
    "timed_out": "connections.test_timed_out",
    # core#1367. A saturated connection-test pool never dialled the host, so "the server did not
    # answer" would be a wrong explanation rather than a vague one.
    "busy": "connections.test_busy",
    # core#1170 AC3.3 -- the six probe-exempt SaaS types. Until these existed the
    # product had no vocabulary for an honest "we don't know": `_test_saas_source`
    # returned a bare 2-tuple, `reason` took its default "", the map was missed, and
    # every locale fell through to the service's English.
    #
    # These strings are NOT translations of `ConnectionVerdict.message`. That one
    # stays as the English developer sentence for the API and the logs; these are
    # written for a user and say what to do next. SPEC_EARNED_VERDICTS 3.3.
    "not_tested_rest_api": "connections.test_not_tested_rest_api",
    "not_tested_openapi": "connections.test_not_tested_openapi",
    "not_tested_google_sheets": "connections.test_not_tested_google_sheets",
    "not_tested_google_analytics": "connections.test_not_tested_google_analytics",
    "not_tested_google_ads": "connections.test_not_tested_google_ads",
    "not_tested_kafka": "connections.test_not_tested_kafka",
    "not_tested_servicenow": "connections.test_not_tested_servicenow",
    "not_tested_sharepoint": "connections.test_not_tested_sharepoint",
}

#: Refusal `reason` → i18n key. Same split and the same two reasons as
#: `_VERDICT_KEYS` above: the service raises English, the UI translates.
_ERROR_KEYS = {
    "local_path_not_allowed": "connections.local_path_not_allowed",
}

# SaaS source types that use endpoint/resource selection (not SQL mode).
#
# Must equal `dlt_runner.SUPPORTED_SAAS_TYPES` — the loader's view of which
# connectors are SaaS. `tests/test_connector_type_contracts.py` asserts it.
SAAS_SOURCE_TYPES = {
    "stripe",
    "github",
    "hubspot",
    "salesforce",
    "shopify",
    "jira",
    "slack",
    "google_analytics",
    "google_ads",
    "facebook_ads",
    "zendesk",
    "airtable",
    "notion",
    "pipedrive",
    "freshdesk",
    "asana",
}

# File-based source types
FILE_SOURCE_TYPES = {"s3", "csv", "json", "parquet"}

# Source types that need their own config instead of SQL mode.
#
# Membership here is what hides the SQL block (Load Mode / Write Disposition /
# Source schema / Table names) on the upload form — `uploads.py` renders it
# under `~UploadState.form_is_non_sql_source`. **Omission is not neutral**: an
# unclassified type falls through to the SQL branch and is shown four controls
# its loader never reads. That was core#503 — pipedrive/freshdesk/asana were
# added to SOURCE_TYPES and to `dlt_runner.SUPPORTED_SAAS_TYPES`, but not here,
# so an HTTP API asked the user for a source schema and table names.
#
# `tests/test_connector_type_contracts.py` fails if a source type is left
# unclassified. Add new connectors there and here in the same change.
NON_SQL_SOURCE_TYPES = (
    SAAS_SOURCE_TYPES
    | FILE_SOURCE_TYPES
    | {
        "google_sheets",
        "mongodb",
        "rest_api",
        "kafka",
        "servicenow",
        "sharepoint",
        # Resources come from the uploaded spec, not from a SQL schema.
        "openapi",
    }
    # pipedrive/freshdesk/asana used to be listed explicitly here, because
    # core#503 fixed their SQL-control leak while deliberately keeping them out
    # of SAAS_SOURCE_TYPES — that set renders the endpoint picker, and the
    # picker did nothing (core#532). Now that the selection is honoured they
    # belong in SAAS_SOURCE_TYPES, which this union already covers.
)

# Default available endpoints per SaaS connector — the checkbox list, and the
# names the selection is resolved against.
#
# These MUST be the resource names the loader actually builds. They were not:
# the original list described the dlt *verified sources*, while what runs is the
# REST fallback (no verified-source package is installed — core#543), so Stripe
# offered `Product`/`Price` where the fallback defines `products`/`prices`, and
# HubSpot offered six resources where three exist. While the selection was
# ignored (core#532) that was merely misleading; once honoured it would fail the
# run. Corrected below against the built sources.
#
# `tests/test_services/test_saas_endpoint_selection.py` builds each source and
# asserts both directions — nothing offered that isn't built, nothing built that
# isn't offered. Update that test's expectations by running it, not by hand.
SAAS_DEFAULT_ENDPOINTS: dict[str, list[str]] = {
    "stripe": ["charges", "customers", "invoices", "prices", "products", "subscriptions"],
    "github": ["issues", "pulls", "commits", "stargazers"],
    "hubspot": ["companies", "contacts", "deals"],
    "salesforce": ["accounts", "contacts", "opportunities"],
    "shopify": ["orders", "products", "customers"],
    "jira": ["issues", "projects"],
    "slack": ["channels", "users"],
    # Both Google connectors expose a single `report` resource, because both are
    # a *query* rather than a set of collections: GA4 takes dimensions+metrics,
    # Ads takes GAQL. One endpoint each is the honest offer — inventing several
    # would tick boxes the loader cannot fetch, which is the core#532 mistake.
    "google_analytics": ["report"],
    "google_ads": ["report"],
    # facebook_ads now builds via the Graph API fallback. `leads` is gone on
    # purpose: it is not an ad-account edge (lead records hang off a lead-gen
    # form, not the account), so offering it would tick a box for a resource
    # the loader cannot fetch — the core#532 mistake in miniature.
    "facebook_ads": ["ad_sets", "ads", "campaigns", "creatives"],
    "zendesk": ["organizations", "tickets", "users"],
    "airtable": ["tables"],
    "notion": ["databases", "pages"],
    "pipedrive": [
        "activities",
        "deals",
        "organizations",
        "persons",
        "pipelines",
        "stages",
        "users",
    ],
    "freshdesk": ["agents", "companies", "contacts", "groups", "tickets"],
    "asana": ["projects", "tags", "tasks", "users", "workspaces"],
}

# Default ports for database connection types
_DEFAULT_PORTS: dict[str, str] = {
    "postgres": "5432",
    "mysql": "3306",
    "mssql": "1433",
    "redshift": "5439",
    "mongodb": "27017",
    "clickhouse": "8123",
    "synapse": "1433",
    "oracle": "1521",
}

# Connection types that use the SQL database form group (host/port/user/pass/db/schema)
_DB_TYPES = {"postgres", "mysql", "mssql", "redshift", "clickhouse", "synapse", "oracle"}

# Mapping of pipeline-template ``source_config_defaults`` keys to the
# matching ConnectionState ``form_*`` attribute. Module-level (not a class
# attribute) so it isn't picked up as a Reflex state var, and so the
# template-prefill helper stays trivially testable via FakeState.
#
# Add new entries here when a template needs to prefill a non-credential
# field that isn't already covered. Never add password / secret / api_key /
# service_account_json — templates carry safe defaults only.
_TEMPLATE_FORM_FIELD_MAP: dict[str, str] = {
    "host": "form_host",
    "port": "form_port",
    "database": "form_database",
    "schema": "form_schema",
    "path": "form_path",
    "project": "form_project",
    "dataset": "form_dataset",
    "account": "form_account",
    "warehouse": "form_warehouse",
    "role": "form_role",
    "bucket_url": "form_bucket_url",
    "base_url": "form_base_url",
    "property_id": "form_property_id",
    "bootstrap_servers": "form_bootstrap_servers",
    "topics": "form_topics",
}


#: The refusal for a header field that is not a JSON object of text. It names the field and never
#: quotes the input: a header value is very often a credential (`X-Api-Key`, `Authorization`).
_EXTRA_HEADERS_REFUSAL = (
    'Extra Headers must be a JSON object of text values, like {"X-Api-Version": "2"}.'
)


def _parse_extra_headers(text: str) -> dict[str, str]:
    """The REST API form's header field, as the object ``dlt_runner`` sends (core#1467).

    Parsed and checked at save, so a typo is refused where the user can fix it rather than
    surfacing as a failed run: a mapping the HTTP client cannot send is a broken connection, which
    is worse than the inert field this replaces.
    """
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        # `from None`: the decoder's message and context carry the input, and the input is the
        # credential. The field name is the whole of what the user needs.
        raise UserFacingError(_EXTRA_HEADERS_REFUSAL) from None
    if not isinstance(value, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in value.items()
    ):
        raise UserFacingError(_EXTRA_HEADERS_REFUSAL)
    return value


def _extra_headers_for_the_form(config: dict) -> str:
    """What the header field shows when a REST API connection is opened for editing.

    ``headers`` is the live key and wins. A connection saved before core#1467 still carries its
    header text under ``extra_headers``, which has never affected a request: it is shown so it is
    not lost, and **only an explicit save** moves it to ``headers``. Activating it here, or in the
    runner, would change what an existing connection sends without anyone asking.
    """
    headers = config.get("headers")
    if isinstance(headers, dict):
        return json.dumps(headers) if headers else ""
    legacy = config.get("extra_headers", "")
    if isinstance(legacy, str):
        return legacy
    # The raw-JSON editor and the API can store anything under a key the form never validated.
    return json.dumps(legacy)


def _fill_openapi_auth(scheme: dict, token: str) -> dict:
    """Merge a user-supplied token into a detected OpenAPI auth scheme."""
    t = scheme.get("type")
    if t == "api_key":
        return {
            "type": "api_key",
            "name": scheme.get("name", ""),
            "location": scheme.get("location", "header"),
            "api_key": token,
        }
    if t == "http_basic":
        return {"type": "http_basic", "username": token, "password": ""}
    return {"type": "bearer", "token": token}


#: ``conn_type`` -> ((gate parameter, the label the FORM shows for that field), ...)
#:
#: core#1547 AC1. The 17 types with a hand-written branch below are deliberately **absent**: this
#: table is consulted only when no branch matched, so nothing about them changes.
#:
#: 🔑 **The invariant is "the gate refuses exactly what the form marks required."** The rows were
#: not read off the schemas or hand-listed — they were **rendered**: each connector's fields
#: component was built and every ``cfg-*`` input carrying ``required:true`` enumerated, with the
#: label key it is drawn under. ``tests/test_ui/test_the_gate_refuses_what_the_form_marks.py``
#: re-derives that population and requires it to equal this table, in both directions, so a field
#: that gains or loses its marker cannot drift away from the gate.
#:
#: ⚠️ **The label is stored per (type, field), not per field name, because the same field is drawn
#: under different labels.** ``api_key`` is "API Key" for eight connectors and **"Access Token"**
#: for ``facebook_ads``, ``github`` and ``salesforce`` — a gate that said "API Key is required"
#: there would name a field the user cannot find.
#:
#: 🚨 **``openapi`` is absent on purpose and must stay absent** (AC4, SPEC_FIELD_REQUIREDNESS
#: §2.7). Its Base URL is filled from the spec's ``servers`` entry, so it is honestly unmarked, and
#: ``_build_config`` **already refuses** a spec that yields no usable base URL. Adding ``base_url``
#: here would break the spec-with-``servers``-and-blank-field row that §2.7 rules correct.
#:
#: ⚠️ **``CONFIG_SCHEMAS[...]["required"]`` matches the keys this form writes for the nine types
#: core#1603 named** (``csv``, ``google_sheets``, ``jira``, ``json``, ``parquet``, ``salesforce``,
#: ``shopify``, ``slack``, ``zendesk``). A loader alias stays a schema property and stays off
#: ``required``. This table remains the save gate.
#:
#: 🚦 **But "not the oracle" does not mean "wrong", and reading it that way is the trap**
#: (core#1606, ``SPEC_FIELD_REQUIREDNESS`` §2.10). Where the schema and this table disagree about
#: whether a field is required **at all**, neither one decides: **the credential does** — a field
#: is required when the credential the product asks the user to create cannot authenticate without
#: it. That resolved *towards the schema* for the three fields named below (core#1606).
#: core#1607 split the SQL side rather than lumping ``user`` with ``password``. A blank password
#: stays off this table: the driver can open one (trust, peer, IAM, ``.pgpass``). A blank ``user``
#: falls back to the OS user, so the ``_DB_TYPES`` branch refuses it. That refusal is a hand
#: branch, not a row here. Snowflake ``password`` goes the other way: this form has no key-pair
#: field, so the snowflake branch refuses a blank password, while warehouse and schema stay
#: optional.
_REQUIRED_FORM_FIELDS: dict[str, tuple[tuple[str, str], ...]] = {
    "airtable": (("api_key", "API Key"), ("base_id", "Base ID")),
    "asana": (("api_key", "API Key"),),
    # `catalog` is the one field of the five that had neither a marker nor an attribute, so it was
    # invisible to both obvious sweeps (AC3). It is schema-required, and core#1547 AC2 gives it the
    # visible marker in the same change as this gate.
    "databricks": (
        ("host", "Host"),
        ("http_path", "HTTP Path"),
        ("token", "Access Token"),
        ("catalog", "Catalog"),
    ),
    "duckdb": (("path", "Database Path"),),
    "facebook_ads": (("api_key", "Access Token"), ("account_id", "Ad Account ID")),
    "freshdesk": (("domain", "Freshdesk Domain"), ("api_key", "API Key")),
    "github": (
        ("api_key", "Access Token"),
        ("owner", "Owner / Organization"),
        ("repo", "Repository"),
    ),
    "google_ads": (
        ("customer_id", "Customer ID"),
        ("developer_token", "Developer token"),
        ("client_id", "OAuth client ID"),
        ("client_secret", "OAuth client secret"),
        ("refresh_token", "OAuth refresh token"),
    ),
    # core#1606. `api_key` is the Service Account JSON textarea (bound to `form_api_key`;
    # `_build_config` stores it under the schema's name). The only live loader path raises without
    # it, and this type has no probe, so Test Connection returns "not tested" and this gate is the
    # only surface that can refuse a blank. The marker and this row landed together: the agreement
    # test derives `marked` from the rendered input.
    "google_analytics": (
        ("property_id", "Property ID"),
        ("api_key", "Service Account JSON"),
    ),
    "hubspot": (("api_key", "API Key"),),
    # core#1606. Email is required: the probe already declares `("email",)` on a measured 401
    # (core#860, `Basic :token` reported as a bad token) and the loader composes
    # `base64(f"{email}:{api_token}")` against `*.atlassian.net`. The form was the only surface
    # still calling it optional.
    "jira": (
        ("domain", "Jira Domain"),
        ("email", "Email"),
        ("api_key", "API Key"),
    ),
    "kafka": (("bootstrap_servers", "Bootstrap Servers"), ("topics", "Topics")),
    "servicenow": (
        ("instance", "Instance"),
        ("username", "Username"),
        ("password", "Password"),
        ("table", "Table"),
    ),
    "sharepoint": (
        ("tenant_id", "Directory ID"),
        ("client_id", "Application ID"),
        ("client_secret", "Client secret"),
        ("site_id", "Site ID"),
        ("mode", "Mode"),
    ),
    "notion": (("api_key", "API Key"),),
    "pipedrive": (("api_key", "API Key"),),
    "salesforce": (("api_key", "Access Token"), ("instance_url", "Instance URL")),
    "shopify": (("api_key", "API Key"), ("store", "Store Name")),
    "slack": (("api_key", "API Key"),),
    "stripe": (("api_key", "API Key"),),
    # core#1606. Ruled on cost, not on a measurement. The shipped path sends
    # `Authorization: Bearer <api_token>` and reads no email — a fact about OUR code, recorded in
    # `_LOADER_FIELDS_NO_PROBE_COVERS`, and not a claim about Zendesk. The form asks for a Zendesk
    # API token and the published guide says that model authenticates via email + token. There is
    # no Zendesk credential here to settle which is wrong. Requiring the email costs one field the
    # guide already asks for; leaving it optional costs core#860's 401-on-a-good-token again.
    # Gate BEFORE any auth-composition change: the field is stored today and read by nothing, so
    # later connections carry what a fix needs. SPEC_FIELD_REQUIREDNESS §2.10.
    "zendesk": (
        ("domain", "Subdomain"),
        ("email", "Email"),
        ("api_key", "API Key"),
    ),
}


def _validate_connection_form(
    name: str,
    conn_type: str,
    use_raw_json: bool,
    *,
    host: str = "",
    port: str = "",
    database: str = "",
    path: str = "",
    project: str = "",
    dataset: str = "",
    account: str = "",
    user: str = "",
    # core#1607. Snowflake's password check. A caller that forgets to pass it
    # gets "" and refuses every snowflake save, which is why `_validate_form`
    # passes `form_password` and the behavioural test drives the state object.
    password: str = "",
    bucket_url: str = "",
    base_url: str = "",
    uploaded_file_id: int = 0,
    spreadsheet_url: str = "",
    service_account_json: str = "",
    # core#1547 AC1. These 19 were not parameters of the gate at all, which is why "add a branch"
    # was never a one-line change: the field could not reach the validator.
    api_key: str = "",
    token: str = "",
    http_path: str = "",
    catalog: str = "",
    owner: str = "",
    repo: str = "",
    instance_url: str = "",
    store: str = "",
    domain: str = "",
    email: str = "",
    property_id: str = "",
    customer_id: str = "",
    developer_token: str = "",
    client_id: str = "",
    client_secret: str = "",
    refresh_token: str = "",
    account_id: str = "",
    base_id: str = "",
    bootstrap_servers: str = "",
    topics: str = "",
    instance: str = "",
    username: str = "",
    table: str = "",
    tenant_id: str = "",
    site_id: str = "",
    mode: str = "",
) -> str:
    """Return an error message if required fields are missing, or '' if valid."""
    if not name.strip():
        return "Connection name is required"

    # core#593: the type picker defaults to "" (placeholder), so an untouched
    # form has no type. Reject before the raw-JSON early return — save() calls
    # ConnectionType(form_type) regardless of raw mode, so an empty type there
    # would surface as a generic "Failed to save" instead of this clear message.
    if not conn_type.strip():
        return "Connection type is required"

    if use_raw_json:
        return ""

    if conn_type in _DB_TYPES:
        if not host.strip():
            return "Host is required"
        if not port.strip():
            return "Port is required"
        if not database.strip():
            return "Database is required"
        # core#1607. User only. A blank password is a real login on these
        # drivers, and `db_fields()` is shared, so password is not checked here.
        if not user.strip():
            return "User is required"
    elif conn_type == "sqlite":
        if not path.strip():
            return "Database path is required"
    elif conn_type == "bigquery":
        if not project.strip():
            return "GCP Project ID is required"
        if not dataset.strip():
            return "Dataset is required"
    elif conn_type == "snowflake":
        if not account.strip():
            return "Account is required"
        if not user.strip():
            return "User is required"
        if not database.strip():
            return "Database is required"
        # core#1607. After account, user and database, so a missing one of
        # those still names itself. Warehouse and schema stay optional.
        if not password.strip():
            return "Password is required"
    elif conn_type == "s3":
        if not bucket_url.strip():
            return "Bucket URL is required"
    elif conn_type in ("csv", "json", "parquet"):
        if not bucket_url.strip() and not uploaded_file_id:
            return "File upload or file path is required"
    elif conn_type == "mongodb":
        if not host.strip():
            return "Host is required"
        if not database.strip():
            return "Database is required"
    elif conn_type == "google_sheets":
        if not spreadsheet_url.strip():
            return "Spreadsheet URL is required"
        if not service_account_json.strip():
            return "Service Account JSON is required"
    elif conn_type == "rest_api":
        if not base_url.strip():
            return "Base URL is required"
    elif conn_type in _REQUIRED_FORM_FIELDS:
        # core#1547 AC1 — the table-driven tail. It runs only when no branch above matched, so the
        # 17 hand-written branches are untouched by construction.
        #
        # ⚠️ Still an `elif`, deliberately: the chain must keep having **no final `else`**. An
        # `else` that refused unknown types would close this defect class by a different route and
        # invalidate the premise `tests/test_ui/test_every_connection_type_is_gated.py` rests on,
        # so that file asserts the absence and would go red here rather than quietly passing.
        values = {
            "api_key": api_key,
            "token": token,
            "http_path": http_path,
            "catalog": catalog,
            "owner": owner,
            "repo": repo,
            "instance_url": instance_url,
            "store": store,
            "domain": domain,
            "email": email,
            "property_id": property_id,
            "customer_id": customer_id,
            "developer_token": developer_token,
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "account_id": account_id,
            "base_id": base_id,
            "bootstrap_servers": bootstrap_servers,
            "topics": topics,
            "instance": instance,
            "username": username,
            "password": password,
            "table": table,
            "tenant_id": tenant_id,
            "site_id": site_id,
            "mode": mode,
            "host": host,
            "path": path,
        }
        for field, label in _REQUIRED_FORM_FIELDS[conn_type]:
            if not values[field].strip():
                return f"{label} is required"
    return ""


class ConnectionItem(BaseModel):
    id: int = 0
    name: str = ""
    connection_type: str = ""
    #: ``""`` = nobody has asked · ``"ok"`` = success · ``"fail"`` = failure ·
    #: ``"untested"`` = we asked and the honest answer is *we cannot know from
    #: here* (core#1170 AC3.2).
    #:
    #: 🚨 The fourth value is NOT a synonym for ``""``. Collapsing them is the
    #: defect this AC exists to fix: pressing **Test** on a probe-exempt
    #: connection used to leave the row byte-identical to never having pressed
    #: it, so AC3.3's six keys x nine locales rendered nowhere.
    test_status: str = ""
    #: The translated sentence behind an ``"untested"`` verdict; empty for every
    #: other status. The row has nowhere else to say *why*, and a neutral icon
    #: with no explanation is a new silence rather than an honest answer.
    test_note: str = ""
    #: How many live uploads / pipelines / transformations point at this
    #: connection, and their names, so the delete dialog can say what it is
    #: about to break rather than deleting silently (core#804, core#805).
    dependent_count: int = 0
    dependent_names: str = ""


class ConnectionState(BaseState):
    connections: list[ConnectionItem] = []

    #: False until ``load_connections`` has answered once (core#872).
    #:
    #: ``connections == []`` is two different facts — "this org has none" and
    #: "the websocket has not delivered them yet" — and on production the second
    #: lasted 5–17 seconds while rendering pixel-identically to the first. A user
    #: who has just created a connection reads that as *"nothing happened"*, and
    #: the recovery action they reach for is **repeating the mutation**. Since
    #: connection-quota enforcement went live that second click is the one that
    #: gets refused, with the first having silently succeeded.
    #:
    #: Must default to False: defaulting to True would claim the data had
    #: arrived on exactly the render the user waits through.
    connections_loaded: bool = False

    #: A save is in flight (core#872 AC3). Two jobs, and only one of them is
    #: cosmetic.
    #:
    #: The **visual** job is disabling the button so a second click is not
    #: offered. The **load-bearing** job is that :meth:`save_connection` refuses
    #: to run while it is set, so a second click that was *already sent* — the
    #: one that races the disabling frame — creates nothing.
    #:
    #: 🚨 Disabling the control alone would not be a guard. Whether the frame
    #: carrying `disabled` reaches the browser before a fast second click is a
    #: question about a running stack, a websocket round trip and a human's
    #: reflexes; it cannot be answered by a test, and a control that *looks*
    #: guarded and is not is worse than none. The server-side refusal removes
    #: the timing question rather than betting on it.
    #:
    #: Why a duplicate create is not merely untidy: connection quota enforcement
    #: is live, so on a Free org at 4/5 the first click silently spends the last
    #: slot and the **second** click is the one refused — the failure and the
    #: success arriving in the opposite order from the one the user perceives.
    is_saving: bool = False

    form_name: str = ""
    # "" so the type picker shows its placeholder and forces a deliberate
    # choice, rather than silently defaulting to postgres (core#593).
    form_type: str = ""
    form_config: str = "{}"
    form_use_raw_json: bool = False

    # 0 = creating new, >0 = editing existing connection
    editing_conn_id: int = 0

    # Test connection feedback
    test_message: str = ""
    test_success: bool = False
    #: core#821 — the verdict has three states, not two. `test_success`
    #: alone cannot express *not tested*, and rendering that as failure is
    #: the same lie as rendering it as success: the connection may be fine,
    #: we simply did not check. Both flags false = a plain failure.
    test_untested: bool = False

    # SQL database fields (postgres, mysql, mssql, redshift)
    form_host: str = ""
    # "" until a type is chosen; set_form_type fills the type's default port.
    form_port: str = ""
    form_user: str = ""
    form_password: str = ""
    form_database: str = ""
    form_schema: str = ""

    # SQLite
    form_path: str = ""

    # BigQuery
    form_project: str = ""
    form_dataset: str = ""
    form_keyfile_json: str = ""

    # Snowflake (also uses form_user, form_password, form_database, form_schema)
    form_account: str = ""
    form_warehouse: str = ""
    form_role: str = ""

    # S3 (also used by csv/json/parquet for bucket_url)
    form_bucket_url: str = ""
    form_aws_access_key_id: str = ""
    form_aws_secret_access_key: str = ""
    form_region_name: str = ""
    form_endpoint_url: str = ""

    # REST API
    form_base_url: str = ""
    form_api_key: str = ""
    form_extra_headers: str = ""
    # The `auth` object `_build_rest_api_source` reads. Not a visible field:
    # the API key box still writes `api_key`, which this source does not send.
    form_rest_auth: str = ""

    # OpenAPI connector (spec pasted; endpoints auto-discovered on save)
    form_openapi_spec: str = ""

    # File upload (csv/json/parquet)
    form_uploaded_file_id: int = 0
    form_uploaded_file_name: str = ""

    # Google Sheets
    form_spreadsheet_url: str = ""
    form_service_account_json: str = ""

    # ClickHouse options
    form_cluster_replication: bool = False
    # The engine string the destination reads. The checkbox is only the
    # replicated_merge_tree case; any other stored value has to come back on
    # save (core#662).
    form_table_engine_type: str = ""
    form_secure: bool = False

    # Oracle — connect by SID instead of service name (legacy single-instance)
    form_oracle_use_sid: bool = False

    # MongoDB transport options (core#626).
    #
    # ⚠️ `form_mongodb_tls` is deliberately NOT `form_secure`. That one is
    # ClickHouse's "Use HTTPS (TLS)", and HTTPS is wrong for the MongoDB wire
    # protocol anyway. Sharing one var across two connectors because the labels
    # rhyme means a mid-form type switch carries the tick across.
    form_mongodb_tls: bool = False
    form_mongodb_srv: bool = False
    # Where the MongoDB user was created. Blank means `admin`, which is where
    # Atlas and every managed provider put them (core#550).
    form_auth_source: str = ""

    # Databricks
    form_http_path: str = ""
    form_token: str = ""
    form_catalog: str = ""

    # SaaS sources
    form_owner: str = ""
    form_repo: str = ""
    form_instance_url: str = ""  # Salesforce
    form_store: str = ""  # Shopify
    form_domain: str = ""  # Jira, Zendesk
    form_email: str = ""  # Jira, Zendesk
    form_property_id: str = ""  # Google Analytics
    form_customer_id: str = ""  # Google Ads
    form_developer_token: str = ""  # Google Ads
    form_client_id: str = ""  # Google Ads OAuth
    form_client_secret: str = ""  # Google Ads OAuth
    form_refresh_token: str = ""  # Google Ads OAuth
    form_login_customer_id: str = ""  # Google Ads manager (MCC) account
    form_account_id: str = ""  # Facebook Ads
    form_base_id: str = ""  # Airtable
    # core#1574. Scopes which PROJECTS load, and through them which tasks; never sent on /tasks,
    # where Asana refuses a workspace that is not accompanied by an assignee.
    form_workspace: str = ""  # Asana
    form_bootstrap_servers: str = ""  # Kafka
    form_topics: str = ""  # Kafka
    form_group_id: str = ""  # Kafka
    # core#1054. Without these the form can only describe an unauthenticated
    # broker, and every managed Kafka free tier is SASL-only — so the connector
    # was unreachable for any broker a customer can actually provision.
    form_security_protocol: str = ""  # Kafka
    form_sasl_mechanism: str = ""  # Kafka
    form_sasl_plain_username: str = ""  # Kafka
    form_sasl_plain_password: str = ""  # Kafka
    # core#1731. Blank means no registry: the loader keeps _kafka_record.
    form_schema_registry_url: str = ""  # Kafka
    form_schema_registry_username: str = ""  # Kafka
    form_schema_registry_password: str = ""  # Kafka
    form_instance: str = ""  # ServiceNow
    form_username: str = ""  # ServiceNow
    form_table: str = ""  # ServiceNow
    form_tenant_id: str = ""  # SharePoint
    form_site_id: str = ""  # SharePoint
    form_mode: str = ""  # SharePoint list or files
    form_list_title: str = ""  # SharePoint
    form_library: str = ""  # SharePoint
    form_folder_path: str = ""  # SharePoint
    form_file_type: str = ""  # SharePoint
    form_table_name: str = ""  # SharePoint

    # Pipeline template currently driving the form prefill (empty = none).
    # Set when the user clicks a card on /pipelines/templates and arrives
    # at /connections via ?template=<slug>. Used to show a banner explaining
    # the multi-step flow.
    selected_template_slug: str = ""

    def _apply_template_defaults(self, slug: str) -> None:
        """Look up a pipeline template and prefill matching form fields.

        - No-op if ``slug`` is empty or doesn't match a known template.
        - Sets ``form_type`` to the template's source connector.
        - Copies entries from ``source_config_defaults`` into matching
          ``form_*`` attributes via ``_TEMPLATE_FIELD_MAP``.
        - Never touches credential fields (password, api_key, secrets,
          service-account JSON). Templates only carry non-sensitive defaults.
        - Stores the slug in ``selected_template_slug`` so the UI can show
          a "you're following a template" banner.

        Pure helper — testable without Reflex / DB / async context.
        """
        from datanika.data.pipeline_templates import get_template

        tpl = get_template(slug)
        if tpl is None:
            return

        self.form_type = str(tpl.source_type)
        self.selected_template_slug = tpl.slug

        for key, value in tpl.source_config_defaults.items():
            attr = _TEMPLATE_FORM_FIELD_MAP.get(key)
            if attr is None:
                continue
            setattr(self, attr, value)

        # Direct assignment above, so the per-setter invalidation does not fire
        # (core#609). Prefilling a template rewrites both the type and the
        # config, which is exactly when a previous verdict stops being true.
        self._clear_test_verdict()

    async def load_template_from_query(self):
        """Read ``?template=<slug>`` from the page URL and prefill the form.

        Wired into the /connections page ``on_load`` so a user arriving from
        the templates grid lands with the source connector preselected.
        """
        slug = self.router.page.params.get("template", "")
        if slug:
            self._apply_template_defaults(slug)

    # ------------------------------------------------------------------
    # Config-field setters (core#609)
    #
    # Every one of these routes through `_set_config_field`, which clears the
    # test verdict. A "Connected successfully" badge is a statement about a
    # configuration, and it must not outlive the configuration it describes —
    # on prod a green badge survived a type change, a completely different
    # config and a failed test, and it is *durable server-side state*, so it
    # survived a full reload and a re-login too.
    #
    # They are also all written out rather than left to Reflex's auto-setters.
    # An auto-setter assigns the var and nothing else, so there is nowhere to
    # hang the invalidation — and `state_auto_setters` is deprecated and goes
    # away in Reflex 0.9 regardless. `test_connection_verdict_staleness.py`
    # sweeps every `form_*` field on the class, so a field added later without
    # a setter here fails CI rather than silently reopening the hole.
    #
    # `form_name` is deliberately exempt: `_build_config` never reads it, so
    # renaming a connection does not change what was tested. See
    # `NON_CONFIG_FORM_FIELDS`.

    def _clear_test_verdict(self) -> None:
        """Forget any previous Test Connection result."""
        self.test_message = ""
        self.test_success = False
        self.test_untested = False

    def _set_config_field(self, field: str, value) -> None:
        """Assign a config form field and invalidate the stale verdict."""
        setattr(self, field, value)
        self._clear_test_verdict()

    def set_form_name(self, value: str):
        # Exempt from the invalidation above — the name is a label, not config.
        self.form_name = re.sub(r"[^a-zA-Z0-9 ]", "", value)

    def set_form_type(self, value: str):
        self.form_type = value
        self.form_port = _DEFAULT_PORTS.get(value, "")
        # core#626 D5. This reset the port default and the test verdict and
        # **not** the booleans, so `form_secure`, `form_cluster_replication` and
        # `form_oracle_use_sid` all survived a mid-form type switch — a
        # pre-existing bug with no reporter, because the two connectors that
        # could collide were rarely switched between.
        #
        # Adding MongoDB's TLS checkbox is what makes it reachable: tick
        # ClickHouse's "Use HTTPS (TLS)", switch the dropdown to MongoDB, and
        # you would arrive with TLS silently pre-checked. Against a server
        # without TLS that is a connection failure with no visible cause, from
        # a control the user never touched.
        #
        # Reset every boolean rather than the new pair: a per-field list is one
        # more thing to forget the next time somebody adds a checkbox.
        self.form_cluster_replication = False
        self.form_secure = False
        self.form_oracle_use_sid = False
        self.form_mongodb_tls = False
        self.form_mongodb_srv = False
        self._clear_test_verdict()

    def set_form_config(self, value: str):
        self._set_config_field("form_config", value)

    def set_form_use_raw_json(self, value: bool):
        self._set_config_field("form_use_raw_json", value)

    def set_form_host(self, value: str):
        self._set_config_field("form_host", value)

    def set_form_port(self, value: str):
        self._set_config_field("form_port", value)

    def set_form_user(self, value: str):
        self._set_config_field("form_user", value)

    def set_form_password(self, value: str):
        self._set_config_field("form_password", value)

    def set_form_database(self, value: str):
        self._set_config_field("form_database", value)

    def set_form_schema(self, value: str):
        self._set_config_field("form_schema", value)

    def set_form_path(self, value: str):
        self._set_config_field("form_path", value)

    def set_form_project(self, value: str):
        self._set_config_field("form_project", value)

    def set_form_dataset(self, value: str):
        self._set_config_field("form_dataset", value)

    def set_form_keyfile_json(self, value: str):
        self._set_config_field("form_keyfile_json", value)

    def set_form_account(self, value: str):
        self._set_config_field("form_account", value)

    def set_form_warehouse(self, value: str):
        self._set_config_field("form_warehouse", value)

    def set_form_role(self, value: str):
        self._set_config_field("form_role", value)

    def set_form_bucket_url(self, value: str):
        self._set_config_field("form_bucket_url", value)

    def set_form_aws_access_key_id(self, value: str):
        self._set_config_field("form_aws_access_key_id", value)

    def set_form_aws_secret_access_key(self, value: str):
        self._set_config_field("form_aws_secret_access_key", value)

    def set_form_region_name(self, value: str):
        self._set_config_field("form_region_name", value)

    def set_form_endpoint_url(self, value: str):
        self._set_config_field("form_endpoint_url", value)

    def set_form_base_url(self, value: str):
        self._set_config_field("form_base_url", value)

    def set_form_api_key(self, value: str):
        self._set_config_field("form_api_key", value)

    def set_form_extra_headers(self, value: str):
        self._set_config_field("form_extra_headers", value)

    def set_form_rest_auth(self, value: str):
        self._set_config_field("form_rest_auth", value)

    def set_form_openapi_spec(self, value: str):
        self._set_config_field("form_openapi_spec", value)

    def set_form_uploaded_file_id(self, value: int):
        self._set_config_field("form_uploaded_file_id", value)

    def set_form_uploaded_file_name(self, value: str):
        self._set_config_field("form_uploaded_file_name", value)

    def set_form_spreadsheet_url(self, value: str):
        self._set_config_field("form_spreadsheet_url", value)

    def set_form_service_account_json(self, value: str):
        self._set_config_field("form_service_account_json", value)

    def set_form_cluster_replication(self, value: bool):
        self._set_config_field("form_cluster_replication", value)

    def set_form_table_engine_type(self, value: str):
        self._set_config_field("form_table_engine_type", value)

    def set_form_secure(self, value: bool):
        self._set_config_field("form_secure", value)

    def set_form_oracle_use_sid(self, value: bool):
        self._set_config_field("form_oracle_use_sid", value)

    def set_form_mongodb_tls(self, value: bool):
        self._set_config_field("form_mongodb_tls", value)

    def set_form_mongodb_srv(self, value: bool):
        self._set_config_field("form_mongodb_srv", value)

    def set_form_auth_source(self, value: str):
        self._set_config_field("form_auth_source", value)

    def set_form_http_path(self, value: str):
        self._set_config_field("form_http_path", value)

    def set_form_token(self, value: str):
        self._set_config_field("form_token", value)

    def set_form_catalog(self, value: str):
        self._set_config_field("form_catalog", value)

    def set_form_owner(self, value: str):
        self._set_config_field("form_owner", value)

    def set_form_repo(self, value: str):
        self._set_config_field("form_repo", value)

    def set_form_instance_url(self, value: str):
        self._set_config_field("form_instance_url", value)

    def set_form_store(self, value: str):
        self._set_config_field("form_store", value)

    def set_form_domain(self, value: str):
        self._set_config_field("form_domain", value)

    def set_form_email(self, value: str):
        self._set_config_field("form_email", value)

    def set_form_property_id(self, value: str):
        self._set_config_field("form_property_id", value)

    def set_form_customer_id(self, value: str):
        self._set_config_field("form_customer_id", value)

    def set_form_developer_token(self, value: str):
        self._set_config_field("form_developer_token", value)

    def set_form_client_id(self, value: str):
        self._set_config_field("form_client_id", value)

    def set_form_client_secret(self, value: str):
        self._set_config_field("form_client_secret", value)

    def set_form_refresh_token(self, value: str):
        self._set_config_field("form_refresh_token", value)

    def set_form_login_customer_id(self, value: str):
        self._set_config_field("form_login_customer_id", value)

    def set_form_account_id(self, value: str):
        self._set_config_field("form_account_id", value)

    def set_form_base_id(self, value: str):
        self._set_config_field("form_base_id", value)

    def set_form_workspace(self, value: str):
        self._set_config_field("form_workspace", value)

    def set_form_bootstrap_servers(self, value: str):
        self._set_config_field("form_bootstrap_servers", value)

    def set_form_topics(self, value: str):
        self._set_config_field("form_topics", value)

    def set_form_group_id(self, value: str):
        self._set_config_field("form_group_id", value)

    def set_form_security_protocol(self, value: str):
        self._set_config_field("form_security_protocol", value)

    def set_form_sasl_mechanism(self, value: str):
        self._set_config_field("form_sasl_mechanism", value)

    def set_form_sasl_plain_username(self, value: str):
        self._set_config_field("form_sasl_plain_username", value)

    def set_form_sasl_plain_password(self, value: str):
        self._set_config_field("form_sasl_plain_password", value)

    def set_form_schema_registry_url(self, value: str):
        self._set_config_field("form_schema_registry_url", value)

    def set_form_schema_registry_username(self, value: str):
        self._set_config_field("form_schema_registry_username", value)

    def set_form_schema_registry_password(self, value: str):
        self._set_config_field("form_schema_registry_password", value)

    def set_form_instance(self, value: str):
        self._set_config_field("form_instance", value)

    def set_form_username(self, value: str):
        self._set_config_field("form_username", value)

    def set_form_table(self, value: str):
        self._set_config_field("form_table", value)

    def set_form_tenant_id(self, value: str):
        self._set_config_field("form_tenant_id", value)

    def set_form_site_id(self, value: str):
        self._set_config_field("form_site_id", value)

    def set_form_mode(self, value: str):
        self._set_config_field("form_mode", value)

    def set_form_list_title(self, value: str):
        self._set_config_field("form_list_title", value)

    def set_form_library(self, value: str):
        self._set_config_field("form_library", value)

    def set_form_folder_path(self, value: str):
        self._set_config_field("form_folder_path", value)

    def set_form_file_type(self, value: str):
        self._set_config_field("form_file_type", value)

    def set_form_table_name(self, value: str):
        self._set_config_field("form_table_name", value)

    def _record_uploaded_file(self, file_id: int, original_name: str) -> None:
        """Store the uploaded file on the form, and invalidate the verdict.

        Split out of ``handle_file_upload`` so it is reachable without an async
        context, a session or a real file — and because for csv/json/parquet the
        uploaded file **is** the configuration, so a green badge earned by a
        previous file must not survive a new one (core#609). This path assigns
        the fields directly, so the per-setter invalidation never reaches it.
        """
        self.form_uploaded_file_id = file_id
        self.form_uploaded_file_name = original_name
        self._clear_test_verdict()

    async def handle_file_upload(self, files: list[rx.UploadFile]):
        """Receive uploaded file, call FileUploadService.save_file, store ID.

        The annotation is load-bearing: ``POST /_upload`` finds this handler by
        scanning type hints for a ``list[rx.UploadFile]``, and 500s before
        calling it if there isn't one (#452).
        """
        from datanika.services.file_upload_service import FileUploadService

        # #673. This one is reached over HTTP rather than through the event
        # pipeline — Reflex routes ``POST /_upload`` here by type hint — so no
        # rendered page gates it and the server-side check is the only check.
        if not await self._require_live_session():
            return

        if not files:
            return
        file = files[0]
        upload_data = await file.read()
        filename = file.filename

        org_id = await self._get_org_id()
        file_svc = FileUploadService(settings.file_uploads_dir)
        try:
            with get_sync_session() as session:
                record = file_svc.save_file(session, org_id, filename, upload_data)
                session.commit()
                self._record_uploaded_file(record.id, record.original_name)
                self.error_message = ""
        except ValueError as e:
            self.error_message = str(e)

    def _validate_form(self) -> str:
        """Return an error message if required fields are missing, or '' if valid."""
        return _validate_connection_form(
            name=self.form_name,
            conn_type=self.form_type,
            use_raw_json=self.form_use_raw_json,
            host=self.form_host,
            port=self.form_port,
            database=self.form_database,
            path=self.form_path,
            project=self.form_project,
            dataset=self.form_dataset,
            account=self.form_account,
            user=self.form_user,
            password=self.form_password,
            bucket_url=self.form_bucket_url,
            base_url=self.form_base_url,
            uploaded_file_id=self.form_uploaded_file_id,
            spreadsheet_url=self.form_spreadsheet_url,
            service_account_json=self.form_service_account_json,
            # core#1547 AC1. A field absent here reaches the gate as "" and the type is refused on
            # every save — so `test_the_gate_refuses_what_the_form_marks` drives the REAL state
            # object rather than calling the pure function with hand-built kwargs, which would pass
            # while this list was short.
            api_key=self.form_api_key,
            token=self.form_token,
            http_path=self.form_http_path,
            catalog=self.form_catalog,
            owner=self.form_owner,
            repo=self.form_repo,
            instance_url=self.form_instance_url,
            store=self.form_store,
            domain=self.form_domain,
            email=self.form_email,
            property_id=self.form_property_id,
            customer_id=self.form_customer_id,
            developer_token=self.form_developer_token,
            client_id=self.form_client_id,
            client_secret=self.form_client_secret,
            refresh_token=self.form_refresh_token,
            account_id=self.form_account_id,
            base_id=self.form_base_id,
            bootstrap_servers=self.form_bootstrap_servers,
            topics=self.form_topics,
            instance=self.form_instance,
            username=self.form_username,
            table=self.form_table,
            tenant_id=self.form_tenant_id,
            site_id=self.form_site_id,
            mode=self.form_mode,
        )

    def _build_config(self) -> dict:
        """Build connection config dict from structured form fields."""
        if self.form_use_raw_json:
            return json.loads(self.form_config)

        config: dict = {}
        t = self.form_type

        if t in _DB_TYPES:
            if self.form_host:
                config["host"] = self.form_host
            if self.form_port:
                config["port"] = int(self.form_port)
            if self.form_user:
                config["user"] = self.form_user
            if self.form_password:
                config["password"] = self.form_password
            if self.form_database:
                config["database"] = self.form_database
            if self.form_schema:
                config["schema"] = self.form_schema
            # ClickHouse options. The destination reads `table_engine_type`.
            # The checkbox is replicated_merge_tree. Unticking must not write
            # that value back from the stored string. Any other stored engine,
            # including one the runner will later omit, has to survive Save.
            if t == "clickhouse":
                if self.form_cluster_replication:
                    config["table_engine_type"] = "replicated_merge_tree"
                elif (
                    self.form_table_engine_type
                    and self.form_table_engine_type != "replicated_merge_tree"
                ):
                    config["table_engine_type"] = self.form_table_engine_type
                config["secure"] = self.form_secure
            if t == "oracle" and self.form_oracle_use_sid:
                config["use_sid"] = True

        elif t in ("duckdb", "sqlite"):
            if self.form_path:
                config["path"] = self.form_path

        elif t == "bigquery":
            if self.form_project:
                config["project"] = self.form_project
            if self.form_dataset:
                config["dataset"] = self.form_dataset
            if self.form_keyfile_json:
                config["keyfile_json"] = self.form_keyfile_json

        elif t == "snowflake":
            if self.form_account:
                config["account"] = self.form_account
            if self.form_user:
                config["user"] = self.form_user
            if self.form_password:
                config["password"] = self.form_password
            if self.form_database:
                config["database"] = self.form_database
            if self.form_warehouse:
                config["warehouse"] = self.form_warehouse
            if self.form_role:
                config["role"] = self.form_role
            if self.form_schema:
                config["schema"] = self.form_schema

        elif t == "s3":
            if self.form_bucket_url:
                config["bucket_url"] = self.form_bucket_url
            if self.form_aws_access_key_id:
                config["aws_access_key_id"] = self.form_aws_access_key_id
            if self.form_aws_secret_access_key:
                config["aws_secret_access_key"] = self.form_aws_secret_access_key
            if self.form_region_name:
                config["region_name"] = self.form_region_name
            if self.form_endpoint_url:
                config["endpoint_url"] = self.form_endpoint_url

        elif t in ("csv", "json", "parquet"):
            if self.form_uploaded_file_id:
                config["uploaded_file_id"] = self.form_uploaded_file_id
            if self.form_bucket_url:
                config["bucket_url"] = self.form_bucket_url

        elif t == "google_sheets":
            if self.form_spreadsheet_url:
                config["spreadsheet_url"] = self.form_spreadsheet_url
            if self.form_service_account_json:
                config["service_account_json"] = self.form_service_account_json

        elif t == "rest_api":
            if self.form_base_url:
                config["base_url"] = self.form_base_url
            if self.form_api_key:
                config["api_key"] = self.form_api_key
            # core#1467: the field writes `headers`, the key `dlt_runner` reads, as an OBJECT.
            # It used to write the raw text under `extra_headers`, which nothing read — so the
            # field accepted input, stored it, and changed nothing about any request.
            if self.form_extra_headers.strip():
                config["headers"] = _parse_extra_headers(self.form_extra_headers)
            if self.form_rest_auth.strip():
                try:
                    auth = json.loads(self.form_rest_auth)
                except json.JSONDecodeError:
                    auth = None
                if isinstance(auth, dict) and auth:
                    config["auth"] = auth

        elif t == "mongodb":
            if self.form_host:
                config["host"] = self.form_host
            # ⚠️ The port IS still stored under SRV, and the spec says not to.
            # Deviation recorded on core#626. `mongodb+srv://h:27017/` is invalid
            # per the URI spec, but that is enforced where it belongs —
            # `build_connection_uri` composes the authority as `host` alone when
            # `srv` is set, so a stored port structurally cannot reach the URI.
            #
            # Dropping it here instead would do two bad things. It breaks
            # `test_connection_config_roundtrip.py`'s invariant that every
            # declared schema key survives a save — the guard core#638 exists to
            # hold — and it silently destroys a port the user typed, which is
            # the same shape of loss that guard was written about. Keeping it
            # means unticking SRV restores the port the user had.
            if self.form_port:
                config["port"] = int(self.form_port)
            if self.form_user:
                config["user"] = self.form_user
            if self.form_password:
                config["password"] = self.form_password
            if self.form_database:
                config["database"] = self.form_database
            # core#638 — every new key needs a line in **both** serialisers.
            # A key present in one and absent from the other is silently dropped
            # on the next structured-form save, which is exactly what happened
            # to `auth_source`: set it via raw JSON, reopen the connection in the
            # form, click Save, and it reverts to `admin` on the next run.
            if self.form_auth_source:
                config["auth_source"] = self.form_auth_source
            # Written unconditionally rather than only when true, so unticking
            # a box persists as False instead of dropping the key and falling
            # back to the default. `build_connection_uri` reads both with
            # `.get(..., False)`, so an older config without them is unaffected.
            config["tls"] = self.form_mongodb_tls or self.form_mongodb_srv
            config["srv"] = self.form_mongodb_srv

        elif t == "databricks":
            if self.form_host:
                config["host"] = self.form_host
            if self.form_http_path:
                config["http_path"] = self.form_http_path
            if self.form_token:
                config["token"] = self.form_token
            if self.form_catalog:
                config["catalog"] = self.form_catalog
            if self.form_schema:
                config["schema"] = self.form_schema

        elif t == "stripe":
            if self.form_api_key:
                config["api_key"] = self.form_api_key

        elif t == "github":
            if self.form_api_key:
                config["access_token"] = self.form_api_key
            if self.form_owner:
                config["owner"] = self.form_owner
            if self.form_repo:
                config["repo"] = self.form_repo

        elif t == "hubspot":
            if self.form_api_key:
                config["api_key"] = self.form_api_key

        elif t == "salesforce":
            # The runner prefers `access_token` and still accepts `api_key`.
            # Writing only the preferred name drops a stored alias on Save.
            if self.form_api_key:
                config["access_token"] = self.form_api_key
                config["api_key"] = self.form_api_key
            if self.form_instance_url:
                config["instance_url"] = self.form_instance_url

        elif t == "shopify":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
                config["access_token"] = self.form_api_key
            if self.form_store:
                config["store"] = self.form_store

        elif t == "jira":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
                config["api_token"] = self.form_api_key
            if self.form_email:
                config["email"] = self.form_email
            if self.form_domain:
                config["domain"] = self.form_domain

        elif t == "slack":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
                config["bot_token"] = self.form_api_key

        elif t == "google_analytics":
            if self.form_api_key:
                config["service_account_json"] = self.form_api_key
            if self.form_property_id:
                config["property_id"] = self.form_property_id

        elif t == "google_ads":
            if self.form_customer_id:
                config["customer_id"] = self.form_customer_id
            if self.form_developer_token:
                config["developer_token"] = self.form_developer_token
            if self.form_client_id:
                config["client_id"] = self.form_client_id
            if self.form_client_secret:
                config["client_secret"] = self.form_client_secret
            if self.form_refresh_token:
                config["refresh_token"] = self.form_refresh_token
            if self.form_login_customer_id:
                config["login_customer_id"] = self.form_login_customer_id

        elif t == "facebook_ads":
            if self.form_api_key:
                config["access_token"] = self.form_api_key
            if self.form_account_id:
                config["account_id"] = self.form_account_id

        elif t == "zendesk":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
                config["api_token"] = self.form_api_key
            if self.form_domain:
                config["subdomain"] = self.form_domain
                config["domain"] = self.form_domain
            if self.form_email:
                config["email"] = self.form_email

        elif t == "airtable":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
            if self.form_base_id:
                config["base_id"] = self.form_base_id

        elif t == "notion":
            if self.form_api_key:
                config["api_key"] = self.form_api_key

        elif t == "kafka":
            if self.form_bootstrap_servers:
                config["bootstrap_servers"] = self.form_bootstrap_servers
            if self.form_topics:
                config["topics"] = [t.strip() for t in self.form_topics.split(",") if t.strip()]
            if self.form_group_id:
                config["group_id"] = self.form_group_id
            if self.form_security_protocol:
                config["security_protocol"] = self.form_security_protocol
            if self.form_sasl_mechanism:
                config["sasl_mechanism"] = self.form_sasl_mechanism
            if self.form_sasl_plain_username:
                config["sasl_plain_username"] = self.form_sasl_plain_username
            if self.form_sasl_plain_password:
                config["sasl_plain_password"] = self.form_sasl_plain_password
            if self.form_schema_registry_url:
                config["schema_registry_url"] = self.form_schema_registry_url
            if self.form_schema_registry_username:
                config["schema_registry_username"] = self.form_schema_registry_username
            if self.form_schema_registry_password:
                config["schema_registry_password"] = self.form_schema_registry_password

        elif t == "servicenow":
            if self.form_instance:
                config["instance"] = self.form_instance
            if self.form_username:
                config["username"] = self.form_username
            if self.form_password:
                config["password"] = self.form_password
            if self.form_table:
                config["table"] = self.form_table

        elif t == "sharepoint":
            if self.form_tenant_id:
                config["tenant_id"] = self.form_tenant_id
            if self.form_client_id:
                config["client_id"] = self.form_client_id
            if self.form_client_secret:
                config["client_secret"] = self.form_client_secret
            if self.form_site_id:
                config["site_id"] = self.form_site_id
            if self.form_mode:
                config["mode"] = self.form_mode
            if self.form_list_title:
                config["list_title"] = self.form_list_title
            if self.form_library:
                config["library"] = self.form_library
            if self.form_folder_path:
                config["folder_path"] = self.form_folder_path
            if self.form_file_type:
                config["file_type"] = self.form_file_type
            if self.form_table_name:
                config["table_name"] = self.form_table_name

        elif t == "pipedrive":
            if self.form_api_key:
                config["api_key"] = self.form_api_key

        # Split from pipedrive by core#1574: asana gained `workspace`, and a shared branch would
        # have written it for pipedrive too — a key no pipedrive schema declares and no pipedrive
        # builder reads, which is the core#662 drift this codebase keeps paying for.
        elif t == "asana":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
            if self.form_workspace:
                config["workspace"] = self.form_workspace

        elif t == "freshdesk":
            if self.form_api_key:
                config["api_key"] = self.form_api_key
            if self.form_domain:
                config["domain"] = self.form_domain

        elif t == "openapi":
            from datanika.services.openapi_import import (
                OpenApiImportError,
                parse_openapi_spec,
            )

            if not self.form_openapi_spec.strip():
                raise UserFacingError("Paste an OpenAPI spec")
            try:
                parsed = parse_openapi_spec(
                    self.form_openapi_spec, base_url_override=self.form_base_url or None
                )
            except OpenApiImportError as exc:
                raise UserFacingError(str(exc)) from exc
            if not parsed.base_url:
                raise UserFacingError("No base URL found in the spec — set the Base URL field")
            # core#1348 item 2. OpenAPI allows a relative server URL (`/api/v1`), resolved against
            # the location the document was served from. A pasted document has no location, so a
            # relative URL gives a connection with no host. The form fills Base URL from the spec
            # only when it can, and refuses when it cannot.
            from urllib.parse import urlparse

            base = urlparse(parsed.base_url)
            if base.scheme not in ("http", "https") or not base.netloc:
                raise UserFacingError(
                    f"The base URL {parsed.base_url!r} has no scheme and host, so there is nothing "
                    "to call — set the Base URL field to the API's full address"
                )
            # core#1345. A spec that parses to no loadable endpoint used to save as
            # `resources: []`, silently, and every run then failed. Refuse it here, with the
            # parser's own reasons, which otherwise reach only the API response.
            if not parsed.resources:
                # core#1416. `skip_reasons`, not `warnings`: an auth or base-URL warning
                # is not a reason no endpoint loaded, and with only three slots it pushed
                # a real reason out behind `and N more`.
                reasons = (
                    "; ".join(parsed.skip_reasons[:3]) or "no GET operation returns a JSON array"
                )
                more = len(parsed.skip_reasons) - 3
                if more > 0:
                    reasons = f"{reasons}; and {more} more"
                raise UserFacingError(
                    f"This spec has no endpoint the connector can load: {reasons}"
                )
            config["spec_inline"] = self.form_openapi_spec
            config["base_url"] = parsed.base_url
            config["resources"] = parsed.resources
            if self.form_api_key and parsed.auth_schemes:
                config["auth"] = _fill_openapi_auth(parsed.auth_schemes[0], self.form_api_key)

        return config

    def _reset_form_fields(self):
        """Clear all typed form fields and exit edit mode."""
        self.editing_conn_id = 0
        self.form_name = ""
        # Back to the placeholder, not postgres — the next connection starts
        # blank and forces a deliberate type choice (core#593).
        self.form_type = ""
        self.form_config = "{}"
        self.form_use_raw_json = False
        self.form_host = ""
        self.form_port = ""
        self.form_user = ""
        self.form_password = ""
        self.form_database = ""
        self.form_schema = ""
        self.form_path = ""
        self.form_project = ""
        self.form_dataset = ""
        self.form_keyfile_json = ""
        self.form_account = ""
        self.form_warehouse = ""
        self.form_role = ""
        self.form_bucket_url = ""
        self.form_aws_access_key_id = ""
        self.form_aws_secret_access_key = ""
        self.form_region_name = ""
        self.form_endpoint_url = ""
        self.form_base_url = ""
        self.form_api_key = ""
        self.form_extra_headers = ""
        self.form_rest_auth = ""
        self.form_openapi_spec = ""
        self.form_uploaded_file_id = 0
        self.form_uploaded_file_name = ""
        self.form_spreadsheet_url = ""
        self.form_service_account_json = ""
        self.form_cluster_replication = False
        self.form_table_engine_type = ""
        self.form_secure = False
        self.form_oracle_use_sid = False
        self.form_mongodb_tls = False
        self.form_mongodb_srv = False
        self.form_auth_source = ""
        self.form_http_path = ""
        self.form_token = ""
        self.form_catalog = ""
        self.form_owner = ""
        self.form_repo = ""
        self.form_instance_url = ""
        self.form_store = ""
        self.form_domain = ""
        self.form_email = ""
        self.form_property_id = ""
        self.form_customer_id = ""
        self.form_account_id = ""
        self.form_base_id = ""
        self.form_workspace = ""
        self.form_bootstrap_servers = ""
        self.form_topics = ""
        self.form_group_id = ""
        self.form_security_protocol = ""
        self.form_sasl_mechanism = ""
        self.form_sasl_plain_username = ""
        self.form_sasl_plain_password = ""
        self.form_schema_registry_url = ""
        self.form_schema_registry_username = ""
        self.form_schema_registry_password = ""
        self.form_instance = ""
        self.form_username = ""
        self.form_table = ""
        self.form_tenant_id = ""
        self.form_site_id = ""
        self.form_mode = ""
        self.form_list_title = ""
        self.form_library = ""
        self.form_folder_path = ""
        self.form_file_type = ""
        self.form_table_name = ""
        self.error_message = ""
        # Assigned directly rather than via `_clear_test_verdict`: this function
        # already cleared both halves correctly, and it is borrowed by a
        # standalone FakeState in tests/test_ui/test_state_setters.py that has
        # no methods bound beyond this one. Routing it through the helper would
        # buy consistency and cost a working test its independence.
        self.test_message = ""
        self.test_success = False
        self.test_untested = False

    def _populate_form_from_config(self, name: str, conn_type: str, config: dict):
        """Fill form fields from a decrypted config dict."""
        self.form_name = name
        self.form_type = conn_type
        self.form_use_raw_json = False
        self.error_message = ""
        # Both halves, not just the message. Leaving `test_success` True kept a
        # green verdict one keystroke away from reappearing (core#609).
        self._clear_test_verdict()

        # Reset all type-specific fields first
        self.form_host = ""
        self.form_port = _DEFAULT_PORTS.get(conn_type, "")
        self.form_user = ""
        self.form_password = ""
        self.form_database = ""
        self.form_schema = ""
        self.form_path = ""
        self.form_project = ""
        self.form_dataset = ""
        self.form_keyfile_json = ""
        self.form_account = ""
        self.form_warehouse = ""
        self.form_role = ""
        self.form_bucket_url = ""
        self.form_aws_access_key_id = ""
        self.form_aws_secret_access_key = ""
        self.form_region_name = ""
        self.form_endpoint_url = ""
        self.form_base_url = ""
        self.form_api_key = ""
        self.form_extra_headers = ""
        self.form_rest_auth = ""
        self.form_openapi_spec = ""
        self.form_uploaded_file_id = 0
        self.form_uploaded_file_name = ""
        self.form_spreadsheet_url = ""
        self.form_service_account_json = ""
        self.form_cluster_replication = False
        self.form_table_engine_type = ""
        self.form_secure = False
        self.form_oracle_use_sid = False
        self.form_mongodb_tls = False
        self.form_mongodb_srv = False
        self.form_auth_source = ""
        self.form_http_path = ""
        self.form_token = ""
        self.form_catalog = ""
        self.form_owner = ""
        self.form_repo = ""
        self.form_instance_url = ""
        self.form_store = ""
        self.form_domain = ""
        self.form_email = ""
        self.form_property_id = ""
        self.form_customer_id = ""
        self.form_account_id = ""
        self.form_base_id = ""
        self.form_workspace = ""
        self.form_bootstrap_servers = ""
        self.form_topics = ""
        self.form_group_id = ""
        self.form_security_protocol = ""
        self.form_sasl_mechanism = ""
        self.form_sasl_plain_username = ""
        self.form_sasl_plain_password = ""
        self.form_schema_registry_url = ""
        self.form_schema_registry_username = ""
        self.form_schema_registry_password = ""
        self.form_instance = ""
        self.form_username = ""
        self.form_table = ""
        self.form_tenant_id = ""
        self.form_site_id = ""
        self.form_mode = ""
        self.form_list_title = ""
        self.form_library = ""
        self.form_folder_path = ""
        self.form_file_type = ""
        self.form_table_name = ""

        if conn_type in _DB_TYPES:
            self.form_host = config.get("host", "")
            self.form_port = str(config.get("port", _DEFAULT_PORTS.get(conn_type, "")))
            self.form_user = config.get("user", "")
            self.form_password = config.get("password", "")
            self.form_database = config.get("database", "")
            self.form_schema = config.get("schema", "")
            if conn_type == "clickhouse":
                engine = config.get("table_engine_type")
                if isinstance(engine, str) and engine:
                    self.form_table_engine_type = engine
                    self.form_cluster_replication = engine == "replicated_merge_tree"
                elif config.get("cluster_replication") is True:
                    # A config saved before the schema named the engine. The
                    # destination never read the boolean. Save writes the engine.
                    self.form_cluster_replication = True
                    self.form_table_engine_type = "replicated_merge_tree"
                self.form_secure = config.get("secure", False)
            if conn_type == "oracle":
                self.form_oracle_use_sid = config.get("use_sid", False)
        elif conn_type in ("duckdb", "sqlite"):
            self.form_path = config.get("path", "")
        elif conn_type == "bigquery":
            self.form_project = config.get("project", "")
            self.form_dataset = config.get("dataset", "")
            self.form_keyfile_json = config.get("keyfile_json", "")
        elif conn_type == "snowflake":
            self.form_account = config.get("account", "")
            self.form_user = config.get("user", "")
            self.form_password = config.get("password", "")
            self.form_database = config.get("database", "")
            self.form_warehouse = config.get("warehouse", "")
            self.form_role = config.get("role", "")
            self.form_schema = config.get("schema", "")
        elif conn_type == "s3":
            self.form_bucket_url = config.get("bucket_url", "")
            self.form_aws_access_key_id = config.get("aws_access_key_id", "")
            self.form_aws_secret_access_key = config.get("aws_secret_access_key", "")
            self.form_region_name = config.get("region_name", "")
            self.form_endpoint_url = config.get("endpoint_url", "")
        elif conn_type in ("csv", "json", "parquet"):
            self.form_bucket_url = config.get("bucket_url", "")
            self.form_uploaded_file_id = config.get("uploaded_file_id", 0)
            if self.form_uploaded_file_id:
                self.form_uploaded_file_name = config.get("uploaded_file_name", "uploaded file")
        elif conn_type == "google_sheets":
            self.form_spreadsheet_url = config.get("spreadsheet_url", "")
            self.form_service_account_json = config.get("service_account_json", "")
        elif conn_type == "rest_api":
            self.form_base_url = config.get("base_url", "")
            self.form_api_key = config.get("api_key", "")
            self.form_extra_headers = _extra_headers_for_the_form(config)
            auth = config.get("auth")
            self.form_rest_auth = json.dumps(auth) if isinstance(auth, dict) and auth else ""
        elif conn_type == "mongodb":
            self.form_host = config.get("host", "")
            self.form_port = str(config.get("port", _DEFAULT_PORTS.get("mongodb", "")))
            self.form_user = config.get("user", "")
            self.form_password = config.get("password", "")
            self.form_database = config.get("database", "")
            self.form_auth_source = config.get("auth_source", "")
            self.form_mongodb_srv = config.get("srv", False)
            self.form_mongodb_tls = config.get("tls", False)
        elif conn_type == "databricks":
            self.form_host = config.get("host", "")
            self.form_http_path = config.get("http_path", "")
            self.form_token = config.get("token", "")
            self.form_catalog = config.get("catalog", "")
            self.form_schema = config.get("schema", "")
        elif conn_type == "stripe":
            self.form_api_key = config.get("api_key", "")
        elif conn_type == "github":
            self.form_api_key = config.get("access_token", "")
            self.form_owner = config.get("owner", "")
            self.form_repo = config.get("repo", "")
        elif conn_type == "hubspot":
            self.form_api_key = config.get("api_key", "")
        elif conn_type == "salesforce":
            self.form_api_key = config.get("access_token") or config.get("api_key", "")
            self.form_instance_url = config.get("instance_url", "")
        elif conn_type == "shopify":
            self.form_api_key = config.get("api_key") or config.get("access_token", "")
            self.form_store = config.get("store", "")
        elif conn_type == "jira":
            self.form_api_key = config.get("api_key") or config.get("api_token", "")
            self.form_email = config.get("email", "")
            self.form_domain = config.get("domain", "")
        elif conn_type == "slack":
            self.form_api_key = config.get("api_key") or config.get("bot_token", "")
        elif conn_type == "google_analytics":
            self.form_api_key = config.get("service_account_json", "")
            self.form_property_id = config.get("property_id", "")
        elif conn_type == "google_ads":
            self.form_customer_id = config.get("customer_id", "")
            self.form_developer_token = config.get("developer_token", "")
            self.form_client_id = config.get("client_id", "")
            self.form_client_secret = config.get("client_secret", "")
            self.form_refresh_token = config.get("refresh_token", "")
            self.form_login_customer_id = config.get("login_customer_id", "")
        elif conn_type == "facebook_ads":
            self.form_api_key = config.get("access_token", "")
            self.form_account_id = config.get("account_id", "")
        elif conn_type == "zendesk":
            self.form_api_key = config.get("api_key") or config.get("api_token", "")
            self.form_domain = config.get("subdomain") or config.get("domain", "")
            self.form_email = config.get("email", "")
        elif conn_type == "airtable":
            self.form_api_key = config.get("api_key", "")
            self.form_base_id = config.get("base_id", "")
        elif conn_type == "notion":
            self.form_api_key = config.get("api_key", "")
        elif conn_type == "kafka":
            self.form_bootstrap_servers = config.get("bootstrap_servers", "")
            topics = config.get("topics", [])
            self.form_topics = ", ".join(topics) if isinstance(topics, list) else topics
            self.form_group_id = config.get("group_id", "")
            self.form_security_protocol = config.get("security_protocol", "")
            self.form_sasl_mechanism = config.get("sasl_mechanism", "")
            self.form_sasl_plain_username = config.get("sasl_plain_username", "")
            self.form_sasl_plain_password = config.get("sasl_plain_password", "")
            self.form_schema_registry_url = config.get("schema_registry_url", "")
            self.form_schema_registry_username = config.get("schema_registry_username", "")
            self.form_schema_registry_password = config.get("schema_registry_password", "")
        elif conn_type == "servicenow":
            self.form_instance = config.get("instance", "")
            self.form_username = config.get("username", "")
            self.form_password = config.get("password", "")
            self.form_table = config.get("table", "")
        elif conn_type == "sharepoint":
            self.form_tenant_id = config.get("tenant_id", "")
            self.form_client_id = config.get("client_id", "")
            self.form_client_secret = config.get("client_secret", "")
            self.form_site_id = config.get("site_id", "")
            self.form_mode = config.get("mode", "")
            self.form_list_title = config.get("list_title", "")
            self.form_library = config.get("library", "")
            self.form_folder_path = config.get("folder_path", "")
            self.form_file_type = config.get("file_type", "")
            self.form_table_name = config.get("table_name", "")
        elif conn_type == "pipedrive":
            self.form_api_key = config.get("api_key", "")
        elif conn_type == "asana":
            self.form_api_key = config.get("api_key", "")
            # core#638's pairing: a key written by `_build_config` and not read back here is
            # silently dropped the next time the connection is opened in the form and saved.
            self.form_workspace = config.get("workspace", "")
        elif conn_type == "freshdesk":
            self.form_api_key = config.get("api_key", "")
            self.form_domain = config.get("domain", "")
        elif conn_type == "openapi":
            self.form_openapi_spec = config.get("spec_inline", "")
            self.form_base_url = config.get("base_url", "")
            _auth = config.get("auth") or {}
            self.form_api_key = (
                _auth.get("token") or _auth.get("api_key") or _auth.get("username") or ""
            )

    async def load_connections(self):
        from datanika.ui.state.auth_state import AuthState

        auth = await self.get_state(AuthState)
        org_id = auth.current_org.id or 0
        user_id = auth.current_user.id or 0
        if org_id == 0 or user_id == 0:
            return

        encryption = EncryptionService(settings.credential_encryption_key)
        svc = ConnectionService(encryption)
        with get_sync_session() as session:
            rows = svc.list_connections(session, org_id)
            items = []
            for c in rows:
                dependents = svc.list_dependents(session, org_id, c.id)
                items.append(
                    ConnectionItem(
                        id=c.id,
                        name=c.name,
                        connection_type=c.connection_type.value,
                        dependent_count=len(dependents),
                        dependent_names=", ".join(dependents),
                    )
                )
            self.connections = items
        # Set AFTER the rows land, so a render that catches the flag can never
        # find it True beside a list that has not been assigned yet.
        self.connections_loaded = True
        self.error_message = ""

    async def save_connection(self):
        """Create a new connection or update an existing one.

        Re-entrant submits are refused (core#872 AC3). The guard is the first
        statement and the flag is set before any ``await``, so the second event
        cannot observe it unset: Reflex serialises events per client token, and
        anything after an ``await`` would leave a window between the check and
        the set.

        ``yield`` immediately afterwards pushes the disabled control to the
        browser before the work starts — the same intermediate-render idiom
        ``transformation_state`` uses in four places. That half is the fast path
        and is **not** what makes this correct; see :attr:`is_saving`.
        """
        if self.is_saving:
            return
        self.is_saving = True
        yield  # render the disabled control before any work begins
        try:
            if not await self._check_role("editor"):
                return
            validation_error = self._validate_form()
            if validation_error:
                self.error_message = validation_error
                return
            from datanika.ui.state.auth_state import AuthState

            auth_state = await self.get_state(AuthState)
            org_id = auth_state.current_org.id
            user_id = auth_state.current_user.id
            encryption = EncryptionService(settings.credential_encryption_key)
            svc = ConnectionService(encryption)
            try:
                config = self._build_config()
            except (json.JSONDecodeError, ValueError) as e:
                self.error_message = f"Invalid config: {e}"
                return
            # Captured before `_reset_form_fields()` clears it. core#872: a create
            # that says "saved" is acceptable; an update that says "created" is not,
            # because it tells the user a new row exists.
            was_edit = bool(self.editing_conn_id)
            try:
                with get_sync_session() as session:
                    if self.editing_conn_id:
                        svc.update_connection(
                            session,
                            org_id,
                            self.editing_conn_id,
                            actor_user_id=user_id,
                            name=self.form_name,
                            connection_type=ConnectionType(self.form_type),
                            config=config,
                        )
                        self._audit(
                            session,
                            org_id,
                            user_id,
                            "update",
                            "connection",
                            resource_id=self.editing_conn_id,
                            new_values={"name": self.form_name, "connection_type": self.form_type},
                        )
                    else:
                        # Pass the template slug through so the Plausible
                        # funnel step 3 (``template_first_run_triggered``)
                        # can attribute this connection's first run back to
                        # the template the user started from. #93.
                        conn = svc.create_connection(
                            session,
                            org_id,
                            self.form_name,
                            ConnectionType(self.form_type),
                            config,
                            source_template_slug=self.selected_template_slug or None,
                            actor_user_id=user_id,
                        )
                        self._audit(
                            session,
                            org_id,
                            user_id,
                            "create",
                            "connection",
                            resource_id=conn.id,
                            new_values={"name": self.form_name, "connection_type": self.form_type},
                        )
                    session.commit()
            except LocalPathNotAllowedError as e:
                # Translated rather than surfaced verbatim (D6). `_set_error` passes
                # a ValueError's message straight through, which would have shipped
                # this sentence to nine locales in English — the defect D6 names,
                # reintroduced by the change that closes it.
                self.error_message = await self._translated(_ERROR_KEYS[e.reason], str(e))
                self.is_quota_error = False
                self.quota_metric = ""
                return
            except Exception as e:
                self._set_error(e, "Failed to save connection")
                return
            # Slug was persisted on the Connection row; detach from UI state so
            # a subsequent non-template create doesn't inherit it. #93.
            self.selected_template_slug = ""
            self._reset_form_fields()
            # Yielded before the refetch, deliberately. The table repopulating is
            # asynchronous and was measured lagging 5-17 seconds; the toast is the
            # acknowledgement, the table is not (core#872 D5).
            if was_edit:
                yield await self._saved_toast("connections.saved_toast", "Connection saved")
            else:
                yield await self._saved_toast("connections.created_toast", "Connection created")
            await self.load_connections()
        finally:
            # Every early return in the body above is a `return` inside this
            # `try`, so the flag is cleared on the error paths too. A guard that
            # only clears on success wedges the form on the first validation
            # error, which is worse than the duplicate it prevents.
            self.is_saving = False

    async def edit_connection(self, conn_id: int):
        """Load a saved connection into the form for editing.

        🚨 **This decrypts a stored credential and puts it in public state**, so
        it is a privileged read and not a neutral one (core#972). It calls
        ``get_connection_config``, which decrypts, and hands the result to
        ``_populate_form_from_config``, which writes it into ``form_password``,
        ``form_aws_secret_access_key``, ``form_service_account_json``,
        ``form_client_secret``, ``form_refresh_token``, (core#1054)
        ``form_sasl_plain_password`` and (core#1731)
        ``form_schema_registry_password`` — all public Reflex state vars, all
        serialized to the caller's browser.

        The Edit button is wrapped in ``rx.cond(AuthState.can_edit, ...)``, which
        is a **render** condition. A Reflex event handler is dispatched by name
        over the websocket and does not care which buttons were drawn, so before
        this gate any authenticated member — a viewer included — could retrieve
        the org's warehouse credentials by sending the event.

        ``editor`` rather than ``admin`` deliberately: it is what ``can_edit``
        resolves to and what ``save_connection`` already requires, so the gate
        matches the UI's own claim about who may edit rather than inventing a
        new boundary.
        """
        if not await self._check_role("editor"):
            return
        org_id = await self._get_org_id()
        encryption = EncryptionService(settings.credential_encryption_key)
        svc = ConnectionService(encryption)
        with get_sync_session() as session:
            conn = svc.get_connection(session, org_id, conn_id)
            config = svc.get_connection_config(session, org_id, conn_id)
        if conn is None or config is None:
            self.error_message = "Connection not found"
            return
        self._populate_form_from_config(conn.name, conn.connection_type.value, config)
        self.editing_conn_id = conn_id

    async def copy_connection(self, conn_id: int):
        """Load a saved connection into the form as a new copy.

        Same privileged read as ``edit_connection`` — it decrypts the config and
        populates the same form fields — so it carries the same gate (core#972).
        Copying is if anything the more attractive route for an attacker: it
        yields the credentials without any expectation of writing them back.
        """
        if not await self._check_role("editor"):
            return
        org_id = await self._get_org_id()
        encryption = EncryptionService(settings.credential_encryption_key)
        svc = ConnectionService(encryption)
        with get_sync_session() as session:
            conn = svc.get_connection(session, org_id, conn_id)
            config = svc.get_connection_config(session, org_id, conn_id)
        if conn is None or config is None:
            self.error_message = "Connection not found"
            return
        self._populate_form_from_config(f"{conn.name} copy", conn.connection_type.value, config)
        self.editing_conn_id = 0

    def cancel_edit(self):
        """Cancel editing and reset the form."""
        self._reset_form_fields()

    async def delete_connection(self, conn_id: int):
        if not await self._check_role("admin"):
            return
        from datanika.ui.state.auth_state import AuthState

        auth_state = await self.get_state(AuthState)
        org_id = auth_state.current_org.id
        user_id = auth_state.current_user.id
        encryption = EncryptionService(settings.credential_encryption_key)
        svc = ConnectionService(encryption)
        with get_sync_session() as session:
            conn = svc.get_connection(session, org_id, conn_id)
            old_values = (
                {"name": conn.name, "connection_type": conn.connection_type.value} if conn else {}
            )
            svc.delete_connection(session, org_id, conn_id, actor_user_id=user_id)
            self._audit(
                session,
                org_id,
                user_id,
                "delete",
                "connection",
                resource_id=conn_id,
                old_values=old_values,
            )
            session.commit()
        await self.load_connections()
        # Nothing told the user the delete happened beyond a row vanishing, and
        # for a *reversible* soft delete that reads far scarier than it is
        # (core#804). core#851 moved the body to `BaseState._deleted_toast` when
        # six more handlers needed the same three lines.
        yield await self._deleted_toast("connections.deleted_toast", "Connection retired")

    async def _verdict_message(self, verdict: ConnectionVerdict) -> str:
        """Translate a verdict, falling back to the service's English (D6).

        `test_message` is rendered raw from the service today and `en.json`
        holds `connections.test` — the *button label* — and not one verdict
        string, so every user in all nine locales reads these in English. New
        sentences arrive with keys; a branch with no `reason` falls back to the
        service's English and keeps exactly today's behaviour, so this is
        additive rather than a rewrite of every connector's message.

        ⚠️ **The substitution is server-side.** `_translated` reads the reactive
        `I18nState` dict and returns a plain `str`, so `{arg}` is filled in here
        — a Reflex `Var` cannot be `.format()`ted in the browser, and a
        placeholder that survives to the DOM is worse than English.

        ⚠️ **An unknown `reason` falls back rather than raising.** A service
        that grows a reason before the UI maps it then ships English, which is
        the same failure the mapping exists to prevent — so
        `test_local_file_connections.py` asserts the two sets agree, and this
        branch only decides what happens to a user while that is being fixed.
        """
        key = _VERDICT_KEYS.get(verdict.reason)
        if not key:
            return verdict.message
        text = await self._translated(key, verdict.message)
        return text.replace("{arg}", verdict.arg) if verdict.arg else text

    async def _verdict_off_the_loop(
        self, config: dict, connection_type: ConnectionType
    ) -> ConnectionVerdict:
        """Run one connection test on the connection-test pool, no longer than the budget.

        Driver calls block, so the call runs off the event loop and the loop keeps serving while
        it waits (core#1367). Past the budget, the thread is left to the driver's own bounds and
        the user gets an answer.

        ⚠️ **The pool is dedicated, not ``asyncio.to_thread``'s default executor.** That executor is
        shared with every synchronous API handler in this process, and a thread a driver still holds
        after the budget expired is capacity those handlers need. A test that cannot get a slot is
        told so, rather than queued behind stalled work.
        """
        budget = CONNECTION_TEST_BUDGET_SECONDS
        future = try_submit_connection_test(config, connection_type)
        if future is None:
            return ConnectionService.busy_verdict()
        try:
            return await asyncio.wait_for(asyncio.wrap_future(future), timeout=budget)
        except TimeoutError:
            return ConnectionService.timed_out_verdict(budget)

    async def test_connection_from_form(self):
        """Test connectivity using the current form fields (before saving).

        🚨 ``editor``, per ``SPEC_SERVICE_AUTHORIZATION`` §11 (core#1370). Test is not a read: the
        member supplies a host and credentials and asks the server to open an outbound connection
        to them, which is a step of the create/save lifecycle — so nobody who cannot save a
        connection can test-before-save. ``editor`` is what ``save_connection`` already requires.

        The gate is the **first** statement, before ``_build_config`` reads the typed credential.

        ⚠️ §1's census could not see this handler. It reads the requirement off each handler's own
        ``_check_role``, so an operation that declares none is *invisible* to it rather than
        flagged by it — which is why §11 adds Test explicitly instead of deriving it.
        """
        if not await self._check_role("editor"):
            return
        validation_error = self._validate_form()
        if validation_error:
            self.test_success = False
            self.test_untested = False
            self.test_message = validation_error
            return
        try:
            config = self._build_config()
        except (json.JSONDecodeError, ValueError) as e:
            self.test_success = False
            self.test_untested = False
            self.test_message = f"Invalid config: {e}"
            return
        # Backstop. `test_connection` is now contracted to return a verdict for
        # every type (core#608, `tests/test_services/test_connection_test_contract.py`),
        # so this should never fire — but an exception escaping here is what
        # produced BOTH reported symptoms at once: Reflex's generic "Contact the
        # website administrator" toast, *and* a previous run's green badge left
        # untouched on screen because these two lines never ran (core#609).
        # Converting an unknown failure into a red verdict is strictly safer
        # than letting it through.
        try:
            verdict = await self._verdict_off_the_loop(config, ConnectionType(self.form_type))
        except Exception:
            logger.exception("Connection test crashed for type %s", self.form_type)
            verdict = ConnectionVerdict(
                False, "The connection test failed unexpectedly — please report this"
            )
        # core#821: `ok` is now True / False / None. A crash above yields
        # False, so an unknown failure still reads as a failure and never as
        # the neutral verdict.
        self.test_success = verdict.ok is True
        self.test_untested = verdict.ok is None
        self.test_message = await self._verdict_message(verdict)

    async def test_saved_connection(self, conn_id: int):
        """Test connectivity for an already-saved connection.

        🚨 ``editor``, per ``SPEC_SERVICE_AUTHORIZATION`` §11 (core#1370). This decrypts the org's
        stored credential and authenticates outbound with it — the same privileged use of a stored
        credential that puts ``edit_connection`` and ``copy_connection`` at ``editor``.

        ``viewer`` was weighed and declined: the ``/connections`` table already renders the last
        ``test_status``, so a viewer can *see* a connection's health without initiating a fresh
        outbound connection and credential use. **Triggering a test is an action, not a read.**
        """
        if not await self._check_role("editor"):
            return
        org_id = await self._get_org_id()
        encryption = EncryptionService(settings.credential_encryption_key)
        svc = ConnectionService(encryption)
        with get_sync_session() as session:
            config = svc.get_connection_config(session, org_id, conn_id)
            conn = svc.get_connection(session, org_id, conn_id)
        if config is None or conn is None:
            self._set_row_test_status(conn_id, "fail")
            return
        # Same backstop as `test_connection_from_form`. A crash here left the row
        # icon showing whatever it showed before — including a previous green
        # tick — rather than reporting the failure (core#608 / core#609).
        try:
            verdict = await self._verdict_off_the_loop(config, conn.connection_type)
        except Exception:
            logger.exception(
                "Connection test crashed for saved connection %s (%s)",
                conn_id,
                conn.connection_type.value,
            )
            verdict = ConnectionVerdict(
                False, "The connection test failed unexpectedly — please report this"
            )
        # core#821 gave this branch `None`; core#1170 AC3.2 gives it words.
        #
        # 🚨 It used to set `""` — the column's *nobody asked* state — so pressing
        # **Test** on a probe-exempt connection was observationally identical to
        # never pressing it. The verdict was correct and arrived nowhere.
        #
        # Showing a red cross instead would be the opposite lie, and that is why
        # this takes a fourth status rather than reusing `fail`: refusing to
        # guess is not a failure. `_verdict_message` is the same translator the
        # form path uses, so the six AC3.3 keys reach this surface in all nine
        # locales rather than only in the service's English.
        if verdict.ok is None:
            self._set_row_test_status(conn_id, "untested", await self._verdict_message(verdict))
        else:
            self._set_row_test_status(conn_id, "ok" if verdict.ok else "fail")

    def _set_row_test_status(self, conn_id: int, status: str, note: str = ""):
        """Update test_status — and its explanation — for one connection row.

        ⚠️ ``note`` defaults to empty and is written on **every** call, so a
        later real verdict clears a stale *"not tested"* sentence. Leaving the
        old note in place would caption a green tick with the reason we once
        could not test it.
        """
        self.connections = [
            item.model_copy(update={"test_status": status, "test_note": note})
            if item.id == conn_id
            else item
            for item in self.connections
        ]
