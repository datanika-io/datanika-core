"""Centralized JSON Schemas for connection configs.

Single source of truth for what fields each connection type expects.
Used by:
- /api/v1/meta/connection-types discovery endpoint
- (future) UI form rendering
- (future) Connection.config validation

Each schema follows JSON Schema Draft 7. Sensitive fields are marked
with `"format": "password"` so the UI can render them as password inputs
and AI agents know not to log them.
"""

from datanika.models.connection import ConnectionType
from datanika.services.connection_service import (
    DESTINATION_TYPES,
    SOURCE_TYPES,
    infer_direction,
)


def _str(description: str, sensitive: bool = False) -> dict:
    s = {"type": "string", "description": description}
    if sensitive:
        s["format"] = "password"
    return s


def _int(description: str, default: int | None = None) -> dict:
    s = {"type": "integer", "description": description}
    if default is not None:
        s["default"] = default
    return s


def _bool(description: str, default: bool = False) -> dict:
    return {"type": "boolean", "description": description, "default": default}


def _schema(properties: dict, required: list[str], *, any_of: list[dict] | None = None) -> dict:
    schema = {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
    }
    if any_of is not None:
        schema["anyOf"] = any_of
    return schema


def _file_locator_schema(kind: str) -> dict:
    """A file source stores a bucket URL, an uploaded file, or both."""
    return _schema(
        {
            "bucket_url": _str(f"Bucket URL of the {kind} file or directory"),
            "uploaded_file_id": _int(
                "Uploaded file id. Resolved to a bucket URL before the loader runs"
            ),
        },
        required=[],
        any_of=[{"required": ["bucket_url"]}, {"required": ["uploaded_file_id"]}],
    )


# JSON Schemas for each connection type's `config` field
CONFIG_SCHEMAS: dict[str, dict] = {
    # ---- Databases ----
    # core#1607. `password` is not required on postgres or on mysql, mssql,
    # oracle, redshift, clickhouse and synapse. A blank password is a login
    # the driver can open. `user` stays required: a blank user falls back to
    # the OS user. `db_fields()` is one control, so the marker cannot differ
    # per type. The mssql guide rejects Windows auth; an empty SQL password
    # is still a real login, and this list does not claim Kerberos works.
    "postgres": _schema(
        {
            "host": _str("Database hostname"),
            "port": _int("Port number", default=5432),
            "database": _str("Database name"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
        },
        required=["host", "database", "user"],
    ),
    "mysql": _schema(
        {
            "host": _str("Database hostname"),
            "port": _int("Port number", default=3306),
            "database": _str("Database name"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
        },
        required=["host", "database", "user"],
    ),
    "mssql": _schema(
        {
            "host": _str("SQL Server hostname"),
            "port": _int("Port number", default=1433),
            "database": _str("Database name"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
        },
        required=["host", "database", "user"],
    ),
    "oracle": _schema(
        {
            "host": _str("Oracle hostname"),
            "port": _int("Port number", default=1521),
            "database": _str(
                "Service name (e.g. a PDB like XEPDB1, RAC, or Autonomous service); "
                "or the SID when 'use_sid' is enabled"
            ),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
            "use_sid": _bool(
                "Connect by SID instead of service name (legacy single-instance Oracle)"
            ),
        },
        required=["host", "database", "user"],
    ),
    "sqlite": _schema(
        {
            "path": _str("Path to SQLite file (or :memory:)"),
        },
        required=["path"],
    ),
    "clickhouse": _schema(
        {
            "host": _str("ClickHouse hostname"),
            "port": _int("HTTP port", default=8123),
            "database": _str("Database name"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
            "secure": _bool("Use HTTPS (enable for ClickHouse Cloud and TLS instances)"),
            # The destination reads `table_engine_type` (core#662). The old
            # `cluster_replication` boolean was a name neither the form nor the
            # runner wrote, so a save dropped it. A stored true flag is still
            # read once, on open, and saved as replicated_merge_tree.
            "table_engine_type": _str(
                "Table engine the destination reads: merge_tree, "
                "replicated_merge_tree, or shared_merge_tree"
            ),
        },
        required=["host", "database", "user"],
    ),
    "duckdb": _schema(
        {
            "path": _str("Path to DuckDB file (or :memory:)"),
        },
        required=["path"],
    ),
    # ---- Cloud warehouses ----
    "bigquery": _schema(
        {
            "project": _str("GCP project ID"),
            "dataset": _str("BigQuery dataset name"),
            # `keyfile_json`, not `service_account_json`: this schema declared
            # the latter while the connection form has always written the
            # former, so the schema described a key no stored connection had
            # (core#565). Corrected to match reality rather than renaming the
            # form and stranding every BigQuery connection already saved. The
            # runner accepts both, so neither name breaks.
            # core#1607. Not required: a blank falls back to application-default
            # credentials. The property stays. The key name is already
            # `keyfile_json` (core#565); this does not rename it again.
            "keyfile_json": _str(
                "Service account JSON (paste the full key file)",
                sensitive=True,
            ),
        },
        required=["project", "dataset"],
    ),
    "snowflake": _schema(
        {
            "account": _str("Snowflake account identifier (e.g. xy12345.us-east-1)"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
            "database": _str("Database name"),
            "warehouse": _str("Warehouse name"),
            "schema": _str("Schema name"),
            "role": _str("Role (optional)"),
        },
        # core#1607. Warehouse and schema are optional in the published guide
        # (the user's default warehouse; schema is one most users leave empty).
        # Password stays required: this form has no key-pair or SSO field, and
        # the guide does not call that password optional.
        required=["account", "user", "password", "database"],
    ),
    "redshift": _schema(
        {
            "host": _str("Redshift cluster endpoint"),
            "port": _int("Port number", default=5439),
            "database": _str("Database name"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
        },
        required=["host", "database", "user"],
    ),
    "databricks": _schema(
        {
            "host": _str("Databricks workspace host"),
            "http_path": _str("SQL warehouse HTTP path"),
            "token": _str("Personal access token", sensitive=True),
            "catalog": _str("Unity Catalog name"),
        },
        required=["host", "http_path", "token", "catalog"],
    ),
    "synapse": _schema(
        {
            "host": _str("Synapse SQL endpoint"),
            "port": _int("Port number", default=1433),
            "database": _str("Database/pool name"),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
        },
        required=["host", "database", "user"],
    ),
    # ---- SaaS APIs (source only) ----
    "stripe": _schema(
        {"api_key": _str("Stripe secret key", sensitive=True)},
        required=["api_key"],
    ),
    "github": _schema(
        {
            "access_token": _str("GitHub personal access token", sensitive=True),
            "owner": _str("Repository owner (org or user)"),
            "repo": _str("Repository name"),
        },
        required=["access_token", "owner", "repo"],
    ),
    "hubspot": _schema(
        {"api_key": _str("HubSpot API key", sensitive=True)},
        required=["api_key"],
    ),
    # core#1603: required keys are what the form writes. A loader alias stays
    # optional. The five-field password flow is not what the loader runs.
    "salesforce": _schema(
        {
            "access_token": _str("Access token", sensitive=True),
            "instance_url": _str("Instance URL"),
            "api_key": _str("Access token alias the loader already accepts", sensitive=True),
        },
        required=["access_token", "instance_url"],
    ),
    "shopify": _schema(
        {
            "api_key": _str("Admin API access token", sensitive=True),
            "store": _str("Shop name. The loader builds {store}.myshopify.com"),
            "access_token": _str("Alias for the Admin API token", sensitive=True),
        },
        required=["api_key", "store"],
    ),
    "jira": _schema(
        {
            "api_key": _str("API token", sensitive=True),
            "email": _str("Account email"),
            "domain": _str(
                "Atlassian subdomain. The loader builds https://{domain}.atlassian.net/"
            ),
            "api_token": _str("Alias for the API token", sensitive=True),
        },
        required=["api_key", "email", "domain"],
    ),
    "slack": _schema(
        {
            "api_key": _str("Slack bot token", sensitive=True),
            "bot_token": _str("Alias for the bot token", sensitive=True),
        },
        required=["api_key"],
    ),
    "zendesk": _schema(
        {
            "subdomain": _str("Zendesk subdomain"),
            "email": _str("Account email"),
            "api_key": _str("API token", sensitive=True),
            "api_token": _str("Alias for the API token", sensitive=True),
            "domain": _str("Alias for the subdomain"),
        },
        required=["subdomain", "email", "api_key"],
    ),
    "airtable": _schema(
        {
            "api_key": _str("Airtable personal access token", sensitive=True),
            "base_id": _str("Base ID"),
        },
        required=["api_key", "base_id"],
    ),
    "notion": _schema(
        {"api_key": _str("Notion integration token", sensitive=True)},
        required=["api_key"],
    ),
    "pipedrive": _schema(
        {"api_key": _str("Pipedrive API token", sensitive=True)},
        required=["api_key"],
    ),
    "freshdesk": _schema(
        {
            "domain": _str("Freshdesk domain (the <domain> in <domain>.freshdesk.com)"),
            "api_key": _str("Freshdesk API key", sensitive=True),
        },
        required=["domain", "api_key"],
    ),
    # `workspace` narrows which projects load, and through them which tasks (core#1574). Optional:
    # `GET /projects` with no workspace is a measured 200, so the form must not refuse a blank for a
    # value it does not need. ⚠️ It is NOT a `/tasks` parameter — `GET /tasks?workspace=<gid>` is a
    # 400 unless `assignee` accompanies it; see `asana_default_resources`.
    "asana": _schema(
        {
            "api_key": _str("Asana personal access token", sensitive=True),
            "workspace": _str(
                "Workspace GID — optional. Blank loads every project the token can reach."
            ),
        },
        required=["api_key"],
    ),
    "google_analytics": _schema(
        {
            "property_id": _str("GA4 property ID"),
            "service_account_json": _str(
                "Service account JSON",
                sensitive=True,
            ),
        },
        required=["property_id", "service_account_json"],
    ),
    # Google Ads needs more fields than any other SaaS source here, and each one
    # is load-bearing (core#555):
    #   developer_token — a header on *every* request, from the user's own Ads
    #     manager account API Center. Not derivable from any other credential,
    #     which is why the connector previously could not authenticate at all.
    #   client_id/client_secret/refresh_token — a *user* OAuth credential, not a
    #     service account. Service-account access to the Ads API requires
    #     domain-wide delegation on a Workspace domain, so the old
    #     `service_account_json` field was unusable here even in principle.
    #   login_customer_id — optional, and only for manager (MCC) access.
    "google_ads": _schema(
        {
            "customer_id": _str("Google Ads customer ID"),
            "developer_token": _str("Developer token", sensitive=True),
            "client_id": _str("OAuth client ID"),
            "client_secret": _str("OAuth client secret", sensitive=True),
            "refresh_token": _str("OAuth refresh token", sensitive=True),
            "login_customer_id": _str("Manager (MCC) customer ID — optional"),
        },
        required=[
            "customer_id",
            "developer_token",
            "client_id",
            "client_secret",
            "refresh_token",
        ],
    ),
    "facebook_ads": _schema(
        {
            "access_token": _str("Marketing API access token", sensitive=True),
            "account_id": _str("Ad account ID"),
        },
        required=["access_token", "account_id"],
    ),
    "google_sheets": _schema(
        {
            "spreadsheet_url": _str("Google Sheets spreadsheet URL"),
            "service_account_json": _str(
                "Service account JSON",
                sensitive=True,
            ),
        },
        required=["spreadsheet_url", "service_account_json"],
    ),
    "mongodb": _schema(
        {
            "host": _str("MongoDB host"),
            "port": _int("MongoDB port", default=27017),
            "user": _str("Username"),
            "password": _str("Password", sensitive=True),
            "database": _str("Database name"),
            # Exposed, not just defaulted (core#550). Defaulting to `admin`
            # fixes the standard deployment, but anyone whose user lives inside
            # the target database needs a way to say so — and a setting with no
            # surface is the core#499 mistake.
            "auth_source": _str(
                "Authentication database (default: admin — where MongoDB users "
                "are normally created; set to the database name if yours is not)"
            ),
            # core#626. Two keys rather than one: self-hosted `requireTLS` on an
            # ordinary host needs TLS without SRV, and that is a common
            # deployment. SRV forces TLS on because the `mongodb+srv` scheme
            # defaults to it — that is the URI specification, not our choice.
            "srv": _bool(
                "Use a DNS seed list (mongodb+srv). Required for MongoDB Atlas. "
                "Forces TLS on and takes no port — the SRV records supply the ports"
            ),
            "tls": _bool(
                "Connect over TLS. Required by Atlas, DocumentDB, Cosmos DB's Mongo API "
                "and any deployment running net.tls.mode: requireTLS. Custom CA "
                "certificates are not supported yet, so self-signed certificates fail "
                "verification"
            ),
        },
        required=["host", "database"],
    ),
    # ---- REST API ----
    "rest_api": _schema(
        {
            "base_url": _str("API base URL"),
            # core#662. The source reads `auth` (`dlt_runner._build_rest_api_source`).
            # `auth_type` / `auth_token` / `auth_user` / `auth_password` were published
            # and never read, so a save dropped them. `auth` is already a credential
            # container (`SECRET_CONTAINER_KEYS`).
            "auth": {
                "type": "object",
                "description": (
                    "Auth config the REST source passes to the client: "
                    "{type: bearer|api_key|http_basic, ...}"
                ),
            },
            # core#1467: the key the form's Extra Headers field writes and `dlt_runner` sends.
            # A credential container (`SECRET_CONTAINER_KEYS`): every value may be a secret.
            "headers": {"type": "object", "description": "Optional static request headers"},
        },
        required=["base_url"],
    ),
    "openapi": _schema(
        {
            "spec_inline": _str(
                "The OpenAPI 3.x spec (JSON or YAML) this connector was built from"
            ),
            "base_url": _str("API base URL (from the spec's servers; override if needed)"),
            "auth": {
                "type": "object",
                "description": (
                    "Auth config: {type: bearer|api_key|http_basic, ...}. "
                    "Fill credentials matching the spec's securitySchemes."
                ),
            },
            "headers": {"type": "object", "description": "Optional static request headers"},
            "resources": {
                "type": "array",
                "items": {"type": "object"},
                "description": (
                    "Derived resource catalog (from POST /connections/openapi/parse). "
                    "Each item is a rest_api resource plus derived columns."
                ),
            },
        },
        required=["base_url", "resources"],
    ),
    # ---- Files ----
    "s3": _schema(
        {
            "bucket_url": _str("S3 bucket URL, e.g. s3://my-bucket/path/prefix/"),
            "aws_access_key_id": _str("AWS access key ID (optional with IAM role)", sensitive=True),
            "aws_secret_access_key": _str(
                "AWS secret access key (optional with IAM role)", sensitive=True
            ),
            "region_name": _str("AWS region, e.g. us-east-1 (optional, auto-detected)"),
            "endpoint_url": _str("S3-compatible endpoint URL (MinIO, Backblaze B2, Cloudflare R2)"),
        },
        required=["bucket_url"],
    ),
    "csv": _file_locator_schema("CSV"),
    "json": _file_locator_schema("JSON"),
    "parquet": _file_locator_schema("Parquet"),
    # ---- Streaming ----
    # ⚠️ The four security fields are OPTIONAL in the schema and mandatory in
    # practice. Every managed Kafka a user can reach — Confluent Cloud, Redpanda
    # Serverless, Aiven, Upstash — is SASL over TLS on its free tier, so a
    # connection without them addresses only a broker the operator runs
    # unauthenticated. They were absent entirely until core#1054, which is why
    # this connector could not reach any broker a customer owns.
    #
    # They stay optional because a self-hoster's own broker on a private network
    # legitimately has none, and `security_protocol` defaults to PLAINTEXT in
    # kafka-python. `_build_kafka_source` refuses the half-configured middle —
    # a SASL protocol with no username — rather than letting it time out.
    "kafka": _schema(
        {
            "bootstrap_servers": _str("Comma-separated Kafka brokers"),
            "topics": _str("Comma-separated topic names"),
            "group_id": _str("Consumer group ID"),
            "security_protocol": _str(
                "PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL (default PLAINTEXT)"
            ),
            "sasl_mechanism": _str("PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 (default PLAIN)"),
            "sasl_plain_username": _str("SASL username"),
            "sasl_plain_password": _str("SASL password", sensitive=True),
            # Optional. Absent on a connection that has no registry, so the
            # published page's three-against-seven field count stays the seven
            # fields above. core#1731. The page itself is a landing change.
            "schema_registry_url": _str("Schema Registry URL"),
            "schema_registry_username": _str("Schema Registry username"),
            "schema_registry_password": _str("Schema Registry password", sensitive=True),
        },
        # core#1607. A blank `group_id` uses `datanika-consumer`. The property
        # stays; the form does not refuse a blank.
        required=["bootstrap_servers", "topics"],
    ),
    # core#1729. Basic auth against the Table API. The table lives on the
    # connection so one connection loads one table; an upload may override it.
    "servicenow": _schema(
        {
            "instance": _str("Instance host or subdomain"),
            "username": _str("Table API username"),
            "password": _str("Table API password", sensitive=True),
            "table": _str("Table name"),
        },
        required=["instance", "username", "password", "table"],
    ),
    # core#1730. One type. `mode` is list or files. List sync needs `list_title`;
    # file sync needs `file_type` and `table_name`. The builder refuses a blank.
    "sharepoint": _schema(
        {
            "tenant_id": _str("Directory (tenant) ID"),
            "client_id": _str("Application (client) ID"),
            "client_secret": _str("Client secret", sensitive=True),
            "site_id": _str("SharePoint site ID"),
            "mode": _str("list or files"),
            "list_title": _str("List title, when mode is list"),
            "library": _str("Document library name. Blank uses the site's default library"),
            "folder_path": _str("Folder path inside the library. Blank is the library root"),
            "file_type": _str("csv, jsonl, parquet, or excel, when mode is files"),
            "table_name": _str("Destination table name, when mode is files"),
        },
        required=["tenant_id", "client_id", "client_secret", "site_id", "mode"],
    ),
}


def list_connection_types() -> list[dict]:
    """Return a list of all connection types with their schemas and direction."""
    items = []
    for ct in ConnectionType:
        slug = ct.value
        if slug not in CONFIG_SCHEMAS:
            # Should not happen — every connection type should have a schema
            continue
        direction = infer_direction(ct).value
        items.append(
            {
                "type": slug,
                "direction": direction,
                "is_source": slug in SOURCE_TYPES,
                "is_destination": slug in DESTINATION_TYPES,
                "config_schema": CONFIG_SCHEMAS[slug],
            }
        )
    return items


def get_connection_type(slug: str) -> dict | None:
    """Return a single connection type's schema, or None if unknown."""
    if slug not in CONFIG_SCHEMAS:
        return None
    try:
        ct = ConnectionType(slug)
    except ValueError:
        return None
    return {
        "type": slug,
        "direction": infer_direction(ct).value,
        "is_source": slug in SOURCE_TYPES,
        "is_destination": slug in DESTINATION_TYPES,
        "config_schema": CONFIG_SCHEMAS[slug],
    }
