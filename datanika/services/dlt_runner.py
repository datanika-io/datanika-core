"""DltRunnerService — builds dlt pipeline/source/destination and executes pipelines."""

import csv
import datetime
import inspect
import io
import logging
import os
import re
import shutil
import sys
from collections.abc import Callable, Iterator
from decimal import Context, Decimal, InvalidOperation
from pathlib import PurePosixPath

import dlt
from dlt.common import json as dlt_json
from dlt.extract.items_transform import BaseItemTransform, ItemTransform
from dlt.extract.utils import wrap_iterator
from dlt.sources.filesystem import filesystem, read_parquet
from dlt.sources.rest_api import rest_api_source
from dlt.sources.sql_database import sql_database, sql_table
from sqlalchemy.exc import InvalidRequestError

from datanika.errors import UserFacingError
from datanika.services.dlt_mssql_freetds import FREETDS_DESTINATIONS, freetds_credentials
from datanika.services.egress_guard import build_guarded_session, validate_egress_host
from datanika.services.file_formats import (
    FILE_FORMAT_BY_EXTENSION as _FILE_FORMAT_BY_EXTENSION,
)
from datanika.services.local_file_database import (
    DUCKDB_READ_ONLY_QUERY,
    IN_MEMORY_PATHS,
    SQLITE_READ_ONLY_QUERY,
    sqlite_uri_filename,
)
from datanika.services.mongodb_source import DEFAULT_AUTH_SOURCE as _MONGO_DEFAULT_AUTH_SOURCE
from datanika.services.s3_arrow import credentials_for_s3_filesystem
from datanika.services.servicenow_table import build_servicenow_source as _servicenow_source
from datanika.services.sharepoint import build_sharepoint_source as _sharepoint_source
from datanika.services.write_disposition import (
    FULL_FETCH_WRITE_DISPOSITION,
    is_explicit_raw_disposition,
    is_serialized_form_default,
)

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 10_000


class _StopFurtherChunks(ItemTransform):
    """Drop chunks once a stop has been requested, and close the source generator.

    The chunk already returned stays with the loader. Closing the generator is what
    stops the next read. Raising would abort the extract before that load, which
    leaves the destination empty — the pre-flight outcome, not a partial one.
    ``revoke(terminate=True)`` is not used: killing the worker mid-load is the
    uncheckpointed state ``SPEC_RUN_CANCELLATION`` §6 rules out.

    ``BaseItemTransform.__init__`` rather than ``ItemTransform.__init__``: the latter
    requires a transform function, and ``LimitItem`` skips it the same way.
    """

    # After incremental and after ``LimitItem`` (1.1), so this sees the chunk that
    # would actually be loaded.
    placement_affinity = 1.2

    def __init__(self, cancel_check: Callable[[], bool]) -> None:
        BaseItemTransform.__init__(self)
        self.cancel_check = cancel_check
        self._stopped = False
        self.gen: Iterator | None = None

    def bind(self, pipe):
        if isinstance(pipe.gen, Iterator):
            pipe.replace_gen(wrap_iterator(pipe.gen))
        self.gen = pipe.gen
        return self

    def __call__(self, item, meta=None):
        if item is None or self._stopped:
            return None
        if self.cancel_check():
            self._stopped = True
            gen = self.gen
            if gen is not None and inspect.isgenerator(gen):
                gen.close()
            return None
        return item


def stop_further_chunks(source: object, cancel_check: Callable[[], bool] | None) -> None:
    """Install the mid-flight gate on a dlt source or resource. ``None`` installs nothing."""
    if cancel_check is None:
        return
    resources = getattr(source, "resources", None)
    if resources is not None and hasattr(resources, "values"):
        targets = list(resources.values())
    elif hasattr(source, "add_step"):
        targets = [source]
    else:
        return
    for resource in targets:
        add_step = getattr(resource, "add_step", None)
        if add_step is None:
            continue
        add_step(_StopFurtherChunks(cancel_check))


SUPPORTED_FILE_TYPES = {"s3", "csv", "json", "parquet"}

DEFAULT_FILE_GLOBS = {"csv": "*.csv", "json": "*.json", "parquet": "*.parquet", "s3": "*"}

# dlt's `filesystem()` is a *lister*: it yields one FileItem per matched file
# (name, size, mtime, mime type). Reading contents requires piping it through a
# transformer. Without one the destination gets a table of filenames and the run
# reports success — core#492, found on prod on the advertised onboarding path.
FILE_FORMAT_BY_TYPE = {"csv": "csv", "json": "json", "parquet": "parquet"}

# `s3` (and any glob-driven source) carries no format in its type, so it is
# inferred from the pattern's extension. Deliberately not defaulted: guessing
# wrong here reproduces exactly the failure this fixes, just one layer along.
#
# core#1604: this used to be a literal here, and it was the *widest* of three
# independent copies of "which extensions do we support" — the file picker and
# `FileUploadService.ALLOWED_EXTENSIONS` each had their own, narrower one. It now
# derives from `datanika.services.file_formats`, which all three read, so the
# reader and the two gates in front of it cannot disagree again. Re-exported here
# because this is where every existing importer looks for it.
FILE_FORMAT_BY_EXTENSION = _FILE_FORMAT_BY_EXTENSION

_GLOB_WILDCARDS = "*?["

AWS_CREDENTIAL_KEYS = {"aws_access_key_id", "aws_secret_access_key", "region_name", "endpoint_url"}

SUPPORTED_REST_TYPES = {"rest_api"}

SUPPORTED_OPENAPI_TYPES = {"openapi"}

SUPPORTED_SHEETS_TYPES = {"google_sheets"}

SUPPORTED_MONGODB_TYPES = {"mongodb"}

SUPPORTED_SAAS_TYPES = {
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

# Kafka is a streaming source with its own builder
SUPPORTED_KAFKA_TYPES = {"kafka"}

# ServiceNow Table API. Not a SaaS verified source: its own builder pages by sys_id.
SUPPORTED_SERVICENOW_TYPES = {"servicenow"}

# SharePoint. One type; list delta and library files are modes of its builder.
SUPPORTED_SHAREPOINT_TYPES = {"sharepoint"}

#: Source types whose upload form does not render the Write Disposition control (core#1336).
#:
#: For these a stored ``{"mode": ..., "write_disposition": "append"}`` is the structured form's
#: saved default, not a choice, and ``execute()`` does not forward it. Must equal the form's
#: ``NON_SQL_SOURCE_TYPES``; ``tests/test_connector_type_contracts.py`` asserts it.
FORM_HIDES_WRITE_DISPOSITION: frozenset[str] = frozenset(
    SUPPORTED_SAAS_TYPES
    | SUPPORTED_FILE_TYPES
    | SUPPORTED_OPENAPI_TYPES
    | SUPPORTED_REST_TYPES
    | SUPPORTED_SHEETS_TYPES
    | SUPPORTED_MONGODB_TYPES
    | SUPPORTED_KAFKA_TYPES
    | SUPPORTED_SERVICENOW_TYPES
    | SUPPORTED_SHAREPOINT_TYPES
)

#: Graph API version for the Facebook Ads fallback. Facebook retires versions on
#: a rolling ~2-year schedule, so this is a config-overridable default
#: (`dlt_config["api_version"]`) rather than a constant baked into the path — a
#: retired version should be a setting to change, not a release to cut.
DEFAULT_FACEBOOK_API_VERSION = "v21.0"

#: How long a Kafka consumer waits for a message before deciding the topic is
#: drained and the run is done. A batch pipeline needs a stop condition that an
#: infinite consumer does not supply; overridable per upload via
#: ``dlt_config["idle_timeout_ms"]``, since "quiet" means something different on
#: a busy topic than on an hourly one.
DEFAULT_KAFKA_IDLE_TIMEOUT_MS = 10_000

#: The report a Google Analytics connection loads when nobody says otherwise.
#:
#: GA4's Data API has no "just give me the table" endpoint — `runReport` takes a
#: POST body naming dimensions and metrics, and a different body is a different
#: table. That is why this connector shipped unusable (core#543): there was no
#: obvious default, so nothing was chosen and it raised instead.
#:
#: Daily traffic is the report almost everyone starts from, and it is the one a
#: dashboard can be built on without knowing anything about the property.
#: Overridable per upload via `dlt_config["dimensions"]` / `["metrics"]`.
DEFAULT_GA4_DIMENSIONS = ["date"]
DEFAULT_GA4_METRICS = ["sessions", "totalUsers", "screenPageViews"]
DEFAULT_GA4_START_DATE = "28daysAgo"
DEFAULT_GA4_END_DATE = "today"

#: GA4 caps `runReport` at 100k rows per request; page below that so a wide
#: date range still completes rather than silently truncating.
GA4_PAGE_SIZE = 10_000

GA4_SCOPE = "https://www.googleapis.com/auth/analytics.readonly"

#: ⚠️ Google Ads pins the major version **in the URL path**, ships four majors a
#: year, and sunsets each one roughly twelve months after release. `v25` is
#: current as of 2026-07. So this is a **dated** value, not a constant: left
#: alone it stops working on a schedule, and the failure arrives as a 404 from
#: Google rather than as anything our tests can see. It is overridable per
#: upload via `dlt_config["api_version"]` so a sunset is a config change on a
#: live connection rather than a release — and `_google_ads_report_error`
#: names the version when Google refuses, so the cause is legible.
GOOGLE_ADS_API_VERSION = "v25"

#: Endpoints as module constants so a test can point them at a local server.
#: Nothing in production ever changes them; the alternative is a real-socket
#: test that cannot exist, and #545's lesson is that a connector with no
#: row-level probe is a connector nobody has shown works.
GOOGLE_ADS_API_HOST = "https://googleads.googleapis.com"
GOOGLE_OAUTH_TOKEN_URL = "https://oauth2.googleapis.com/token"  # noqa: S105 - a URL

#: Campaign performance by day — the Ads equivalent of GA4's daily-traffic
#: default: the report almost every account starts from, and one that can be
#: built without knowing anything about how the account is structured.
#: Overridable per upload via `dlt_config["query"]` (raw GAQL).
DEFAULT_GOOGLE_ADS_QUERY = (
    "SELECT campaign.id, campaign.name, campaign.status, segments.date, "
    "metrics.impressions, metrics.clicks, metrics.cost_micros, metrics.conversions "
    "FROM campaign "
    "WHERE segments.date DURING LAST_30_DAYS"
)

#: Where MongoDB looks for the user when none is specified.
#:
#: The database in a Mongo URI path doubles as the auth database, so omitting
#: `authSource` means "the user lives inside the database you are reading" —
#: which is not where anyone puts it. `MONGO_INITDB_ROOT_USERNAME`, Atlas and
#: every managed provider create users in `admin` (core#550).
#: Re-exported so existing importers keep working; the value and the URI
#: assembly that reads it now live together in `mongodb_source` (core#625).
DEFAULT_MONGO_AUTH_SOURCE = _MONGO_DEFAULT_AUTH_SOURCE

#: Cloud-warehouse fields whose stored name is not the name dlt reads (core#565).
#:
#: `_to_dlt_credentials` translated only for SQL types, so these passed through
#: untouched and dlt saw no credential it recognised — BigQuery and Databricks
#: could not complete a run, and Snowflake was suspected and then confirmed.
#: Names taken from dlt's own credential classes in the installed version, not
#: from documentation.
_WAREHOUSE_CREDENTIAL_RENAMES = {
    "databricks": {"host": "server_hostname", "token": "access_token"},
    # `SnowflakeCredentials` has no `account`; the account identifier is its host.
    "snowflake": {"account": "host"},
}

#: The config key on a warehouse connection that names **where to write** — the
#: BigQuery dataset, the Databricks / Snowflake schema.
#:
#: One table, two uses, and that is the point (core#610). It used to exist only
#: as `_NON_CREDENTIAL_WAREHOUSE_KEYS` below — a set of keys to *strip* from the
#: credentials — and the stripped value was then dropped on the floor:
#: `creds.pop(key, None)` with the return value unbound. So `dataset` was
#: correctly recognised as "not a credential" and never routed anywhere else. A
#: required, user-filled BigQuery **Dataset** field changed nothing, and rows
#: landed in a dataset named after the *upload* instead. Proven on prod: the user
#: set `docs_bigquery`, BigQuery reported `bigqueryfirstrun`.
#:
#: The comment on the old set described the right intent ("`schema`/`dataset`
#: describe where to write rather than how to authenticate") — only half of it
#: was implemented. Deriving the strip set from this mapping means a key can no
#: longer be removed from the credentials without something knowing where it
#: belongs.
_DESTINATION_DATASET_KEYS = {
    "bigquery": "dataset",
    "databricks": "schema",
    "snowflake": "schema",
}

#: Keys stored on a warehouse connection that are *not* credentials. dlt rejects
#: unknown fields. Derived, never written out — see above.
_NON_CREDENTIAL_WAREHOUSE_KEYS = {
    destination_type: {key} for destination_type, key in _DESTINATION_DATASET_KEYS.items()
}


def destination_dataset_name(destination_type: str, destination_config: dict) -> str | None:
    """The dataset / schema the user named on the destination connection.

    ``None`` when the destination has no such concept (postgres, mysql, duckdb,
    ...), which is the signal for the caller to fall back to its own default.
    Returning ``None`` rather than ``""`` matters: an empty string is a valid
    argument to ``dlt.pipeline(dataset_name=...)`` and would silently create a
    nameless dataset.
    """
    key = _DESTINATION_DATASET_KEYS.get(destination_type)
    if key is None:
        return None
    value = destination_config.get(key)
    if not isinstance(value, str):
        return None
    return value.strip() or None


INTERNAL_CONFIG_KEYS = {
    "mode",
    "table",
    "source_schema",
    "table_names",
    "incremental",
    "batch_size",
    "backend",
    "filters",
    "bucket_url",
    "file_glob",
    "file_format",
    "table_name",
    "delimiter",
    "encoding",
    "resources",
    "resource_names",
    "paginator",
    "client",
    "resource_defaults",
    "base_url",
    "headers",
    "uploaded_file_id",
    "spreadsheet_url",
    "service_account_json",
    "sheet_names",
    "collection_names",
    "merge_config",
    # core#1728. Read here and turned into dlt's merge disposition. Neither is a
    # pipeline.run argument: merge_key is a resource hint, and merge_strategy is ours.
    "merge_strategy",
    "merge_key",
    "query",
    # --- builder-specific keys -------------------------------------------
    # Anything a builder reads out of `dlt_config` MUST be listed here.
    # `execute()` forwards every *unlisted* key to `pipeline.run()`, which
    # raises `TypeError: Pipeline.run() got an unexpected keyword argument`.
    # So a key that a builder consumes but this set omits fails the run —
    # after the source is built, so every `build_source` test still passes.
    #
    # Sixteen were missing (core#551). `endpoints` meant the endpoint picker
    # (core#532) would have raised on any upload that used it; `api_version`
    # meant the Facebook version override (core#543) could not be set;
    # `owner`/`repo` meant GitHub could not be configured at all.
    # `tests/test_services/test_dlt_config_keys.py` now derives this from the
    # source so the two cannot drift again.
    "endpoints",
    "api_version",
    "topics",
    "idle_timeout_ms",
    "start_from",
    "enable_auto_commit",
    # The four Kafka security keys (core#1054). They are listed here **not**
    # because a builder reads them as configuration from `dlt_config` — they are
    # connection-only, see `_kafka_security_kwargs` — but because the builder
    # reads them to REFUSE them. Without that read they fall through to
    # `pipeline.run()` and dlt raises `TypeError: Pipeline.run() got an
    # unexpected keyword argument 'security_protocol'`, which names dlt and
    # sends the user nowhere near the connection form.
    "security_protocol",
    "sasl_mechanism",
    "sasl_plain_username",
    "sasl_plain_password",
    # Schema Registry credentials are connection-only for the same reason as the
    # SASL keys (core#1731): ``kafka_value_decoder`` refuses them in ``dlt_config``.
    "schema_registry_url",
    "schema_registry_username",
    "schema_registry_password",
    # core#1729. The Table API builder reads this. Forwarding it to pipeline.run
    # raises TypeError after the source is built.
    "page_size",
    # core#1730. The SharePoint builder reads these. `mode` and `table_name` are
    # already internal. A SQL upload's `mode` is ignored unless it is list or files.
    "list_title",
    "folder_path",
    "file_type",
    "library",
    "sheet_name",
    "owner",
    "repo",
    "github_source_type",
    "start_date",
    "property_id",
    "customer_id",
    "account_id",
    "base_id",
    "database",
    "auth",
    # Google Analytics report shape (core#543).
    "dimensions",
    "metrics",
    "end_date",
}


def _merge_disposition(strategy: str | None) -> str | dict:
    """dlt's write disposition for a SQL merge load.

    Omitted and ``delete-insert`` stay the string ``merge``. The other strategies
    are the dict form dlt's loader reads. Callers pass this only for SQL sources;
    Google Ads and Google Analytics keep the string ``merge`` on their own path.
    """
    if strategy in (None, "", "delete-insert"):
        return "merge"
    return {"disposition": "merge", "strategy": strategy}


# Client-side row-filter lambdas — applied AFTER source yield.
#
# Used only for non-SQL sources (REST, Mongo, SaaS, Kafka) where server-side
# filtering isn't uniformly available. For SQL sources in single_table mode,
# the same (op, column, value) specs are translated to a SQLAlchemy WHERE via
# ``_sql_filter_pushdown.make_query_adapter`` — no in-memory filtering.
#
# If you add a new op here, add the equivalent SQL translation in
# ``_sql_filter_pushdown._filter_to_where`` too so SQL users don't lose the
# pushdown.
FILTER_OPS = {
    "eq": lambda col, val: lambda row: row.get(col) == val,
    "ne": lambda col, val: lambda row: row.get(col) != val,
    "gt": lambda col, val: lambda row: row.get(col) is not None and row.get(col) > val,
    "gte": lambda col, val: lambda row: row.get(col) is not None and row.get(col) >= val,
    "lt": lambda col, val: lambda row: row.get(col) is not None and row.get(col) < val,
    "lte": lambda col, val: lambda row: row.get(col) is not None and row.get(col) <= val,
    "in": lambda col, val: lambda row: row.get(col) in val,
    "not_in": lambda col, val: lambda row: row.get(col) not in val,
}


def _extract_rows_loaded(pipeline) -> int | None:
    """Total rows loaded, or ``None`` when we could not read it (core#1170 AC3).

    dlt 1.21+ stores items_count in NormalizeInfo.row_counts (from the
    normalize step), not in LoadJobMetrics. We read it from the pipeline's
    last_trace after run() completes.

    🚨 **``None`` is not ``0``, and this function used to return ``0`` for both.**
    Every failure path below yielded a zero on an otherwise-green run —
    indistinguishable from a genuinely empty load, and stored as one.
    ``models/run.py`` deliberately pays for the distinction (``rows_loaded`` is
    ``Mapped[int | None]``, ``nullable=True``, and its sibling
    ``bytes_processed`` carries a comment saying ``NULL`` means *"not measured"*
    and that writing ``0`` *"would erase that"*). This erased it anyway.

    It is not cosmetic: ``ui/state/model_state.py`` decides which empty state to
    show by asking whether any successful run loaded rows. A coerced ``0`` for
    *"we could not read the trace"* answers that question wrongly, and the user
    is shown a verdict derived from a number nobody measured.

    ⚠️ **A measured zero must stay ``0``.** Returning ``None`` for an empty load
    would replace one conflation with its mirror image.
    `tests/test_services/test_rows_loaded_is_not_a_guess.py` asserts both
    directions; the failure cases alone are satisfied by a function that always
    returns ``None``.
    """
    try:
        trace = pipeline.last_trace
        if trace is None:
            logger.warning(
                "rows_loaded not measured: pipeline has no last_trace. The run is otherwise "
                "fine; the count is unknown rather than zero (core#1170)."
            )
            return None
        normalize_info = trace.last_normalize_info
        if normalize_info is None:
            logger.warning(
                "rows_loaded not measured: trace carries no last_normalize_info. The run is "
                "otherwise fine; the count is unknown rather than zero (core#1170)."
            )
            return None
        row_counts = normalize_info.row_counts
        # row_counts is {table_name: count} — exclude dlt internal tables
        return sum(v for k, v in row_counts.items() if not k.startswith("_dlt_"))
    except Exception:
        # `exception` rather than `warning`: this branch means dlt's trace shape
        # changed under us, and the traceback is the only thing that says how.
        logger.exception(
            "rows_loaded not measured: reading dlt's trace raised. The count is unknown "
            "rather than zero (core#1170)."
        )
        return None


class DltRunnerError(UserFacingError):
    """Raised when dlt runner encounters an unsupported configuration."""


def _reflected_column_type(credentials: dict, schema: str | None, table: str, column: str):
    """The SQLAlchemy type the source reports for one column, or ``None`` when it cannot be read.

    Opens its own short-lived engine from the same credentials the source is built from. A failed
    reflection is not an error here: the run goes on with the value as stored, and dlt's own
    reflection of the same table reports whatever is wrong with it.
    """
    from dlt.common.configuration.specs import ConnectionStringCredentials
    from dlt.sources.sql_database.helpers import engine_from_credentials
    from sqlalchemy import inspect as sa_inspect

    spec = ConnectionStringCredentials()
    for key, value in credentials.items():
        setattr(spec, key, value)
    engine = None
    try:
        engine = engine_from_credentials(spec, may_dispose_after_use=True)
        columns = sa_inspect(engine).get_columns(table, schema=schema)
    except Exception:  # noqa: BLE001 - see the docstring: dlt's own reflection reports it
        logger.warning(
            "Could not read the type of cursor column %s.%s", table, column, exc_info=True
        )
        return None
    finally:
        if engine is not None:
            engine.dispose()
    exact = [c for c in columns if c["name"] == column]
    folded = exact or [c for c in columns if str(c["name"]).lower() == column.lower()]
    return folded[0]["type"] if folded else None


#: Python types a text initial value is converted to, with the word the refusal uses for each.
_INITIAL_VALUE_PARSERS = {
    int: ("an integer", int),
    float: ("a number", float),
    Decimal: ("a number", Decimal),
    datetime.datetime: ("a date and time", datetime.datetime.fromisoformat),
    datetime.date: ("a date", datetime.date.fromisoformat),
}


def _typed_initial_value(
    credentials: dict, schema: str | None, table: str, cursor_path: str, value
):
    """A text initial value converted to the cursor column's own type (core#1414).

    The upload form stores **Initial value** as text, and dlt compares it with each row's cursor in
    Python, where text never compares with an integer, a decimal, a date or a timestamp: the run
    failed at extract (``IncrementalCursorInvalidCoercion`` or ``TypeError``, measured on dlt
    1.21.0 for each of those types). The source's own column type decides the conversion, so a text
    cursor keeps its text and a value stored as a number by the API is left as it is.

    A value that is not the column's type is refused by name here rather than failing later
    inside dlt.
    """
    if not isinstance(value, str):
        return value
    column_type = _reflected_column_type(credentials, schema, table, cursor_path)
    if column_type is None:
        return value
    try:
        python_type = column_type.python_type
    except NotImplementedError:
        return value
    if python_type not in _INITIAL_VALUE_PARSERS:
        return value
    label, parse = _INITIAL_VALUE_PARSERS[python_type]
    try:
        return parse(value.strip())
    except (ValueError, ArithmeticError) as exc:
        raise DltRunnerError(
            f"The initial value {value!r} is not {label}, which the cursor column "
            f"'{cursor_path}' ({column_type}) holds. Enter it in that form, or clear it to start "
            "from the first row."
        ) from exc


# ---------------------------------------------------------------------------
# Local-file database sources (core#1401)
# ---------------------------------------------------------------------------

#: Source types whose database is a file inside the container that runs the upload.
LOCAL_FILE_SOURCE_TYPES = frozenset({"sqlite", "duckdb"})

_LOCAL_FILE_SOURCE_LABELS = {"sqlite": "SQLite", "duckdb": "DuckDB"}


def _require_local_database_file(connection_type: str, path: str) -> None:
    """Refuse a run whose database file is not there in the process running it (core#1401).

    Test Connection runs in the web app and the upload runs in the worker, so a path can pass
    one and be missing in the other. SQLite and DuckDB both open-or-create. Without this check
    the worker opened an empty database, reflected no tables, reported `success` with 0 rows,
    and left a 0-byte file behind, so the next run passed as well.

    The read-only open in :func:`_local_file_source_credentials` would refuse the file too. This
    check is still needed, because the driver's error names neither the path nor the reason.
    """
    if os.path.isfile(path):
        return
    label = _LOCAL_FILE_SOURCE_LABELS[connection_type]
    raise DltRunnerError(
        f"There is no {label} database file at '{path}' where this upload runs. Test Connection "
        "runs in the web app and uploads run in the worker, so a path can pass Test Connection "
        "and still be missing here. Both need to see the same file."
    )


def _local_file_source_credentials(connection_type: str, creds: dict) -> dict:
    """Credentials that open an **existing** local database file, read-only (core#1401).

    The existence check says what is wrong. The read-only open keeps a file that disappears between
    the check and the open from being created. Each is tested without the other in
    ``tests/test_services/test_local_file_source_needs_its_file.py``.

    Source only. A destination has to be writable, so ``_to_dlt_credentials``, which destinations
    share, is left as it is.
    """
    path = str(creds.get("database") or "")
    if path in IN_MEMORY_PATHS:
        return creds
    _require_local_database_file(connection_type, path)
    shaped = dict(creds)
    query = dict(creds.get("query") or {})
    if connection_type == "sqlite":
        shaped["database"] = sqlite_uri_filename(path)
        query.update(SQLITE_READ_ONLY_QUERY)
    else:
        query.update(DUCKDB_READ_ONLY_QUERY)
    shaped["query"] = query
    return shaped


# ---------------------------------------------------------------------------
# A SQL selection that resolves nothing (core#1445)
# ---------------------------------------------------------------------------
#
# ``SPEC_EARNED_VERDICTS`` §4.7. A source run answers two questions: *what did
# the configuration select*, and *what did the selection hold*. An empty answer
# to the second is a measurement of the source, and the run succeeded with zero
# rows (core#883). An empty answer to the first means the run never reached
# anything it was asked to read, and ``success`` for it is a verdict about a
# load that did not happen — the same defect ``describe_empty_file_match``
# refuses for file sources one family over (core#493).


def _where_a_sql_source_looked(connection_type: str, config: dict, schema: str | None) -> str:
    """The place a SQL source run read from, as the refusal names it (core#1445).

    Built from the stored ``config`` rather than from the dlt credentials, because a local-file
    source's credentials carry the read-only URI form of its path
    (``file:…?mode=ro&uri=true``) and telling a user to check *that* is telling them to check a
    path they never typed.
    """
    if connection_type in LOCAL_FILE_SOURCE_TYPES:
        label = _LOCAL_FILE_SOURCE_LABELS.get(connection_type, connection_type)
        path = config.get("path") or config.get("database") or ""
        return f"the {label} file '{path}'"
    where = f"database '{config.get('database', '')}'"
    if schema:
        where += f", schema '{schema}'"
    return where


def _nothing_selected_message(where: str, table_names: list[str] | None) -> str:
    """Why a SQL selection resolved no table: where it looked, and what it looked for.

    Three configurations reach this, and they need different remedies. ``None`` is *load every
    table*, so the location is the thing to check. An empty list is a selection that names
    nothing. A populated list that still resolves nothing is a location holding none of them —
    reachable only where reflection does not raise for a missing name.
    """
    if table_names is None:
        return (
            f"Nothing was loaded: {where} holds no tables, and this upload is configured to "
            "load every table it holds. Check the connection's database, schema or file, or "
            "name the tables to load."
        )
    if not table_names:
        return (
            f"Nothing was loaded: this upload names no tables to load from {where}. Name the "
            "tables to load, or configure the upload to load every table."
        )
    named = ", ".join(f"'{name}'" for name in table_names)
    return (
        f"Nothing was loaded: {where} holds none of the tables named {named}. The run did not "
        "start, so no table in the selection was read."
    )


def _missing_source_tables(credentials: dict, schema: str | None, names: list[str]) -> list[str]:
    """The requested names the source does not hold, compared as dlt's reflection compares them.

    ``sql_database`` reflects with ``MetaData.reflect(only=…, views=True)``, which refuses any
    name missing from the inspector's tables *and* views. The same comparison here decides the
    same set, so this never contradicts the reflection that has already refused.

    Only ever called **after** that reflection has raised, so the extra connection is paid on a
    run that is failing regardless — never on one that loads.
    """
    from dlt.common.configuration.specs import ConnectionStringCredentials
    from dlt.sources.sql_database.helpers import engine_from_credentials
    from sqlalchemy import inspect as sa_inspect

    spec = ConnectionStringCredentials()
    for key, value in credentials.items():
        setattr(spec, key, value)
    engine = engine_from_credentials(spec, may_dispose_after_use=True)
    try:
        inspector = sa_inspect(engine)
        available = set(inspector.get_table_names(schema=schema))
        available.update(inspector.get_view_names(schema=schema))
    finally:
        engine.dispose()
    return [name for name in names if name not in available]


# ---------------------------------------------------------------------------
# A reflected primary key that comes back nullable (core#1439)
# ---------------------------------------------------------------------------
#
# dlt marks a reflected primary key as the table's primary key, and its ClickHouse destination uses
# that key as the MergeTree sorting key — which ClickHouse refuses to build from a nullable column.
# Measured per source, reading the dlt schema the destination actually consumes:
#
#   SQLite   `id INTEGER PRIMARY KEY`   nullable=True   primary_key=True   <- the defect
#   SQLite   `code TEXT PRIMARY KEY`    nullable=True   primary_key=True
#   Postgres `id SERIAL PRIMARY KEY`    nullable=False  primary_key=True
#   Postgres `id INTEGER PRIMARY KEY`   nullable=False  primary_key=True
#   DuckDB   `id INTEGER PRIMARY KEY`   nullable=False  primary_key=None (no key reflected)
#
# ⚠️ The correction below is deliberately NARROWER than "a primary key is never nullable", and the
# reason is measured rather than reasoned: SQLite genuinely accepts a NULL in a `TEXT PRIMARY KEY`
# — the row is stored — so declaring every key column NOT NULL would assert something untrue of
# real data and break loads that work today against other destinations.
#
# A single-column `INTEGER PRIMARY KEY` is the one case where it is provable. SQLite makes that
# column an alias for the rowid, and inserting NULL into it auto-assigns the next rowid, measured.
# The column cannot hold NULL, so calling it NOT NULL corrects an under-report rather than
# inventing a constraint. `BIGINT PRIMARY KEY` is NOT a rowid alias, which is why this matches on
# the DECLARED type text and not on the type dlt inferred from it.


def _sqlite_rowid_alias(credentials: dict, table: str) -> str | None:
    """The column that is this SQLite table's rowid alias, or ``None`` (core#1439)."""
    from dlt.common.configuration.specs import ConnectionStringCredentials
    from dlt.sources.sql_database.helpers import engine_from_credentials
    from sqlalchemy import inspect as sa_inspect

    spec = ConnectionStringCredentials()
    for key, value in credentials.items():
        setattr(spec, key, value)
    engine = engine_from_credentials(spec, may_dispose_after_use=True)
    try:
        inspector = sa_inspect(engine)
        keys = inspector.get_pk_constraint(table).get("constrained_columns") or []
        if len(keys) != 1:
            return None  # a composite key is not a rowid alias, and may hold NULL
        for column in inspector.get_columns(table):
            if column["name"] == keys[0] and str(column["type"]).strip().upper() == "INTEGER":
                return keys[0]
    except Exception as exc:  # the run itself will report anything really wrong with the source
        logger.debug("sqlite rowid-alias probe failed for %s: %s", table, exc)
    finally:
        engine.dispose()
    return None


def _resources_of(source):
    """``(name, resource)`` for either shape a builder returns.

    ``sql_database`` returns a ``DltSource`` with a ``resources`` mapping; ``sql_table`` returns a
    single ``DltResource`` with no such attribute. Both reach the same destination, so both need
    the same treatment, and a helper that only understood the first silently skipped `single_table`
    — which is the mode the defect was reported in.
    """
    resources = getattr(source, "resources", None)
    if resources is None:
        return [(source.name, source)]
    return list(resources.items())


def _correct_sqlite_rowid_nullability(source, credentials: dict) -> None:
    """Mark each resource's rowid-alias key NOT NULL, where the reflection under-reported it."""
    for name, resource in _resources_of(source):
        schema = resource.compute_table_schema()
        columns = schema.get("columns") or {}
        alias = _sqlite_rowid_alias(credentials, name)
        if alias is None:
            continue
        column = columns.get(alias)
        if column and column.get("primary_key") and column.get("nullable"):
            resource.apply_hints(columns={alias: {**column, "nullable": False}})


#: Destinations that cannot build their sorting key from a nullable column, so a key column still
#: marked nullable after the correction above is refused before the load rather than at it.
_DESTINATIONS_REFUSING_A_NULLABLE_KEY = frozenset({"clickhouse"})


def describe_nullable_key(destination_type: str, table: str, column: str) -> str:
    """Why a run stops before loading, in the user's terms rather than the server's."""
    return (
        f"Nothing was loaded: the source's primary key '{column}' on table '{table}' can hold "
        f"NULL, and a {destination_type} destination cannot order a table by a nullable column. "
        "Declare that column NOT NULL in the source, or choose a different destination for it. "
        "The run stopped before loading, so the destination is unchanged."
    )


def refuse_a_nullable_key(source, destination_type: str) -> None:
    """Refuse before ``pipeline.run`` where the destination could only fail at it (core#1439).

    Without this the user gets ClickHouse's own ``Code: 44 ... Sorting key contains nullable
    columns``, which names neither the table nor the column nor anything they can act on.
    """
    if destination_type not in _DESTINATIONS_REFUSING_A_NULLABLE_KEY:
        return
    for name, resource in _resources_of(source):
        for column_name, column in (resource.compute_table_schema().get("columns") or {}).items():
            if column.get("primary_key") and column.get("nullable"):
                raise DltRunnerError(describe_nullable_key(destination_type, name, column_name))


# ---------------------------------------------------------------------------
# SaaS pagination (core#823)
# ---------------------------------------------------------------------------
#
# Every SaaS connector reaches ``_rest_api_fallback``, which used to pass **no
# paginator at all** — so all of them depended on dlt's *runtime*
# auto-detection. Measured on production: a Stripe account holding 15 customers
# landed 10, and the run reported `success` with a plausible row count.
#
# Auto-detection is not a safety net here; it is the bug's hiding place. It
# scores a paginator per response, and against the real vendor response shapes
# it produces three different wrong answers (all measured against
# ``dlt.sources.helpers.rest_client.detector.PaginatorFactory``):
#
#   * ``SinglePagePaginator`` for Stripe, HubSpot, Jira, Airtable and Asana —
#     one page, no error, run green. This is the reported defect.
#   * a *correct* paginator for Link-header APIs and for Zendesk/Facebook,
#     which is why those connectors happened to work.
#   * a cursor paginator with the **wrong query parameter** for Notion and
#     Pipedrive (it guesses ``cursor``; the vendors use ``start_cursor`` and
#     ``start``), which re-requests page one rather than truncating.
#
# So silence is not neutral, and the fix is to state the contract per vendor.
#
# 🚨 **These are dicts, and every one was checked against ``rest_api_source``
# itself — not against ``create_paginator``.** The two dlt entry points
# disagree: ``create_paginator`` happily builds a paginator carrying
# ``has_more_path`` or ``stop_after_empty_page``, and ``rest_api_source``'s
# config schema then **rejects** the same dict, because
# ``JSONResponseCursorPaginatorConfig`` declares neither field. A table
# validated with the factory therefore passes its own test and fails in
# production — which is what the first draft of this table did.
#
# Dicts rather than paginator *instances* is also deliberate: an instance is
# stateful (it carries the cursor between pages), so a module-level one would
# leak position across runs. Dicts are additionally the only thing a user can
# express through **Use raw JSON config**, so whatever we can write here, they
# can write too.
#: Salesforce's REST API version, in the path of every Query API call.
SALESFORCE_API_VERSION = "v59.0"

#: Shapes the two user-influenceable values are allowed to take.
#:
#: ⚠️ ``api_version`` is read from ``dlt_config``, i.e. it is **user input**, and
#: it is interpolated into a request path. Unvalidated, `../..` in it reshapes
#: the URL — the egress guard pins the host, so this is not SSRF, but it still
#: lets a caller aim the request at a path we did not choose. The sObject
#: pattern backs the ``noqa: S608`` below: bandit is right that an f-string
#: builds the SOQL, and a constant-shaped identifier is what makes it safe.
_SALESFORCE_API_VERSION_RE = re.compile(r"^v\d+\.\d+$")
_SOQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")

#: (resource name, sObject) for the objects loaded by default (core#850).
#:
#: The names are unchanged from the describe-endpoint resources they replace, so
#: the landed tables keep their names; only their contents become records.
SALESFORCE_DEFAULT_OBJECTS: tuple[tuple[str, str], ...] = (
    ("accounts", "Account"),
    ("contacts", "Contact"),
    ("opportunities", "Opportunity"),
)


def _salesforce_default_resources(api_version: str) -> list[dict]:
    """Query-API resources for the default objects (core#850).

    These used to be ``services/data/vXX.X/sobjects/<Name>`` — the **sObject
    Basic Information** resource, which answers one object of field metadata
    plus up to 20 ``recentItems`` scoped to the *calling user*. So a Salesforce
    upload that ran successfully landed describe output, with a row count, a
    green status and a table in the warehouse; it was simply not the data the
    user asked for.

    🚨 ``FIELDS(STANDARD)`` is not interchangeable with the other two. SOQL has
    no ``SELECT *``, and of Salesforce's three field bundles both
    ``FIELDS(ALL)`` and ``FIELDS(CUSTOM)`` require ``LIMIT 200`` or less — which
    would cap every extract at 200 rows. That is core#823's silent truncation
    arriving through the query instead of through the paginator, and it is worse
    here because the limit would look deliberate. ``FIELDS(STANDARD)`` carries
    no such requirement.

    ⚠️ ``data_selector`` is stated rather than left to dlt's detection, for the
    reason the paginator table above already gives: a heuristic that guesses
    right for nine vendors and wrong for the tenth fails silently, and the
    Query API wraps its rows in ``records`` beside ``totalSize`` and ``done``.
    """
    if not _SALESFORCE_API_VERSION_RE.match(api_version):
        raise DltRunnerError(
            f"Invalid Salesforce api_version {api_version!r}: expected a form like 'v59.0'"
        )
    for _name, sobject in SALESFORCE_DEFAULT_OBJECTS:
        if not _SOQL_IDENTIFIER_RE.match(sobject):
            raise DltRunnerError(f"Invalid Salesforce sObject name {sobject!r}")
    return [
        {
            "name": name,
            "endpoint": {
                "path": f"services/data/{api_version}/query",
                # noqa justified by _SOQL_IDENTIFIER_RE above, asserted for every
                # entry immediately before this: the only interpolation is an
                # identifier matched against ^[A-Za-z][A-Za-z0-9_]*$.
                "params": {"q": f"SELECT FIELDS(STANDARD) FROM {sobject}"},  # noqa: S608
                "data_selector": "records",
            },
        }
        for name, sobject in SALESFORCE_DEFAULT_OBJECTS
    ]


#: Shopify Admin API version for the REST fallback's default resources (core#1337).
#:
#: Shopify serves the oldest version it still supports in place of a retired one, and says nothing:
#: the old ``2024-01`` pin was being served as ``2025-10``. Pinning a supported version keeps the
#: response shape a choice rather than a surprise. Measured against a real store on 2026-09-15:
#: ``2026-07`` is served as itself, and products and customers return the same field sets as they
#: did under the retired pin. Shopify supports a stable version for about twelve months.
SHOPIFY_API_VERSION = "2026-07"


SAAS_PAGINATORS: dict[str, dict] = {
    # `starting_after` carrying the last item's id. There is deliberately no
    # `has_more` stop condition — the schema rejects `has_more_path` — so the
    # walk ends when a page comes back empty and `data.[-1].id` resolves to
    # nothing. That costs exactly one extra request per resource and cannot
    # run away.
    "stripe": {
        "type": "cursor",
        "cursor_path": "data.[-1].id",
        "cursor_param": "starting_after",
    },
    # RFC 5988 `Link: <...>; rel="next"`. Absent on the last page, which the
    # paginator reads as "stop" rather than as an error.
    "github": {"type": "header_link"},
    "shopify": {"type": "header_link"},
    "freshdesk": {"type": "header_link"},
    # CRM v3: `{"results": [...], "paging": {"next": {"after": "..."}}}`.
    # `paging` is omitted entirely on the last page — safe, no has_more_path.
    "hubspot": {"type": "cursor", "cursor_path": "paging.next.after", "cursor_param": "after"},
    # Web API cursor: `response_metadata.next_cursor`, empty when exhausted.
    "slack": {
        "type": "cursor",
        "cursor_path": "response_metadata.next_cursor",
        "cursor_param": "cursor",
    },
    # Both hand back an absolute next-page URL rather than a cursor to re-send.
    "zendesk": {"type": "json_link", "next_url_path": "next_page"},
    # Salesforce's Query API hands back a next-page **path** (not an absolute
    # URL) in `nextRecordsUrl`, e.g. `/services/data/v59.0/query/01g...-2000`.
    # It was exempt only because its resources were describe endpoints with
    # nothing to paginate (core#850); now that they are queries, it pages.
    "salesforce": {"type": "json_link", "next_url_path": "nextRecordsUrl"},
    "facebook_ads": {"type": "json_link", "next_url_path": "paging.next"},
    # Asana's offset token, echoed back as `offset`.
    "asana": {"type": "cursor", "cursor_path": "next_page.offset", "cursor_param": "offset"},
    # Pipedrive v1 is offset/limit. `total_path` is None deliberately: the
    # response has no `total`, and OffsetPaginator's default of "total" would
    # look for a key that never arrives. A short page ends the walk.
    "pipedrive": {
        "type": "offset",
        "limit": 100,
        "offset_param": "start",
        "limit_param": "limit",
        "total_path": None,
    },
    # Notion echoes `next_cursor` back as **`start_cursor`**. Worth stating
    # rather than leaving to auto-detection, which guesses the parameter name
    # `cursor`: Notion ignores an unknown parameter and returns page one again,
    # so the guess re-reads the same rows instead of truncating.
    "notion": {"type": "cursor", "cursor_path": "next_cursor", "cursor_param": "start_cursor"},
    # Airtable's continuation token is `offset` in both directions. Same
    # reasoning as Notion — auto-detection guesses `cursor` here too.
    "airtable": {"type": "cursor", "cursor_path": "offset", "cursor_param": "offset"},
}

#: Connectors deliberately left to dlt's auto-detection, each with the hazard
#: that a client-level paginator would introduce. Not "unsure" — a reason.
#:
#: A paginator is configured on the **client**, so it applies to every resource
#: the connector defines. **Each** entry below has default resources whose
#: pagination contracts differ from one another, and for each the damage from
#: guessing is worse than the truncation this table exists to fix. The real fix
#: for these is per-resource ``endpoint.paginator`` entries, which is a larger
#: change than this one.
#:
#: 🔴 **This said "Both entries below" while the dict held one** — ``salesforce``
#: moved out and the count did not follow (core#1170 AC6). A stale count in a
#: comment *about completeness* is the smallest possible instance of the defect
#: this whole spec is about, so it is stated rather than quietly edited. **Do not
#: reintroduce a count here**: the number is one `len()` away and prose cannot be
#: kept in sync with a dict by anything but attention.
SAAS_PAGINATION_EXEMPT: dict[str, str] = {
    "jira": (
        "`rest/api/3/search` is offset-paginated (startAt/maxResults) while "
        "`rest/api/3/project` returns a bare unpaginated array. An offset "
        "paginator would page `search` correctly and then re-request `project` "
        "forever, since Jira ignores `startAt` there and keeps answering with "
        "the same non-empty array. A hang is worse than a short table."
    ),
}

#: Every connector type that reaches ``_rest_api_fallback``.
#:
#: Kept as data so the paginator decision can be *enforced* rather than
#: remembered: ``tests/test_services/test_saas_pagination.py`` re-derives this
#: set from the source of ``_build_saas_source`` and fails if the two disagree,
#: so connector fifteen cannot be added without answering the question that
#: fourteen connectors had never been asked.
REST_FALLBACK_SAAS_TYPES: frozenset[str] = frozenset(
    {
        "stripe",
        "github",
        "hubspot",
        "salesforce",
        "shopify",
        "jira",
        "slack",
        "facebook_ads",
        "zendesk",
        "airtable",
        "notion",
        "pipedrive",
        "freshdesk",
        "asana",
    }
)


#: Asana's `tasks` is scoped by resolving a project gid from the `projects` resource.
#:
#: 🚨 **The braces are load-bearing and their absence is silent.** dlt finds parent references with
#: ``string.Formatter().parse``, so ``"resources.projects.gid"`` carries no field name: the source
#: builds, all five resources are present, and ``tasks.is_transformer`` is ``False`` — dlt then
#: sends the literal text as Asana's ``project`` param, answered ``400 project: Not a Long``.
#: Measured against dlt 2026-09-25, and guarded by
#: ``tests/test_services/test_asana_tasks_are_scoped.py::TestTheParentReferenceActuallyBinds``.
#:
#: ⚠️ The ``{"type": "resolve", "resource": …, "field": …}`` dict form is for **path** params. In
#: ``params`` dlt raises *"defines resolve params ['project'] that are not bound in path `tasks`"*.
ASANA_TASK_PROJECT_REF = "{resources.projects.gid}"


def asana_default_resources(workspace: str | None = None) -> list[dict]:
    """Asana's default resource list, with `tasks` scoped so Asana will answer it (core#1574).

    **`GET /tasks` is invalid without a scope.** Measured against the live API 2026-09-25 with
    `secrets/asana.env`, controls in both directions (no auth header → 401, garbage bearer → 401):

    ===========================================  ======================================
    ``GET /tasks``                               400 *"You should specify one of workspace,
                                                 project, tag, section, user_task_list"*
    ``GET /tasks?workspace=<gid>``               400 *"Must specify exactly one of project, tag,
                                                 section, user task list, or assignee + workspace"*
    ``GET /tasks?workspace=<gid>&assignee=me``   200
    ``GET /tasks?project=<a gid not ours>``      403 *"You do not have access to this project."*
    ``GET /tasks?project=`` (empty)              400 *"project: Not a Long"*
    ===========================================  ======================================

    🔑 **`workspace` alone is NOT a scope**, which is the one thing core#1574's acceptance criteria
    did not know: they asked for *"a workspace (and ideally project) field"*, and a workspace
    field on its own trades one 400 for another. The 403 on a foreign project gid is the
    discriminator that settles it — 400 means Asana refused the request for having no scope, 403
    means the scope was accepted and only authorization failed.

    So `tasks` is iterated **per project**, which is also what ``SPEC_WAVE1_CONNECTOR_FIELDS`` §4
    said in July: *"there is no 'all tasks in a workspace' endpoint — tasks must be iterated per
    project (or per assignee+workspace). The extractor must fetch `projects` first, then loop
    them."*

    ⚠️ **`workspace + assignee` was rejected as the default deliberately.** It returns 200, and it
    loads only the connecting user's tasks — a silently partial table, which is the failure mode
    this whole issue is an instance of. ``tasks`` in no project stay unreachable; that is Asana's
    limitation, and the connector guide says so.

    ``workspace`` scopes ``projects`` and is **never** put on ``tasks``. A blank value is omitted
    rather than sent: ``GET /projects`` with no workspace is a measured 200, while a blank scope
    param is its own 400.
    """
    scope = str(workspace or "").strip()
    projects: dict = {"path": "projects"}
    if scope:
        projects["params"] = {"workspace": scope}
    return [
        {"name": "workspaces", "endpoint": {"path": "workspaces"}},
        {"name": "projects", "endpoint": projects},
        {
            "name": "tasks",
            "endpoint": {"path": "tasks", "params": {"project": ASANA_TASK_PROJECT_REF}},
        },
        {"name": "users", "endpoint": {"path": "users"}},
        {"name": "tags", "endpoint": {"path": "tags"}},
    ]


#: Connector -> a callable returning its default resource list, for the connectors whose list has
#: been extracted from ``_build_saas_source``.
SAAS_DEFAULT_RESOURCE_BUILDERS: dict[str, Callable[..., list[dict]]] = {
    "asana": asana_default_resources,
}


#: The paginator ``type`` values dlt accepts, derived from dlt rather than
#: restated, so this cannot drift when dlt adds one.
def _paginator_type_names() -> list[str]:
    from dlt.sources.rest_api.config_setup import PAGINATOR_MAP

    return sorted(PAGINATOR_MAP)


def describe_paginator_rejection(spec, exc: Exception) -> str:
    """Turn dlt's paginator validation failure into something actionable.

    dlt is right to refuse a bad paginator, but it refuses in the form of a
    sixteen-line dump of every config type it tried — which reaches the user as
    the upload's error message. This says what to do instead.

    Same shape as core#608's ``NoSuchModuleError`` handling: the underlying
    library's verdict is correct and its wording is unusable.
    """
    return (
        f"Invalid paginator config {spec!r}. Expected a dict with a 'type' key, "
        f"one of: {', '.join(_paginator_type_names())} — plus that type's own "
        f"fields. Note dlt's paginator *classes* accept options its *config "
        f"schema* does not (has_more_path, stop_after_empty_page), so an option "
        f"you find in the paginator docs may still be refused here. dlt said: {exc}"
    )


# Drivernames used by sql_database() source (SQLAlchemy connections)
#
# SOURCES only (core#1456). Redshift had an entry here long after it stopped being a source
# (core#845), so the only thing it reached was the Redshift DESTINATION, whose DSN then began
# `redshift+redshift_connector://` and was refused by psycopg2 before any load could connect.
# `build_destination` now drops `drivername` for every destination, and
# `test_dlt_runner.py::test_the_source_driver_map_names_only_source_types` keeps this map to
# source types.
SOURCE_DRIVERNAME_MAP = {
    "postgres": "postgresql",
    "mysql": "mysql+pymysql",
    "mssql": "mssql+pymssql",
    "sqlite": "sqlite",
    "clickhouse": "clickhousedb+connect",
    "duckdb": "duckdb",
    "oracle": "oracle+oracledb",
}

# Types where user→username renaming is needed
_RENAME_USER_TYPES = {
    "postgres",
    "mysql",
    "mssql",
    "sqlite",
    "redshift",
    "snowflake",
    "clickhouse",
    "oracle",
    # Synapse was missing here (core#577). It is in neither this set nor
    # SOURCE_DRIVERNAME_MAP, so `user` was never renamed and dlt received a
    # field it does not declare — with no username at all. Proven by comparing
    # what `_to_dlt_credentials` produces against `SynapseCredentials`' own
    # fields, which needs no ODBC driver and no network; the driver is only
    # required to *connect*, and its absence is why this went unproven in #565.
    "synapse",
}

# ClickHouse table engine types supported by dlt
CLICKHOUSE_ENGINE_TYPES = {"merge_tree", "replicated_merge_tree", "shared_merge_tree"}

#: ClickHouse's own default native TCP ports, without and with TLS (core#1341).
CLICKHOUSE_NATIVE_PORT = 9000
CLICKHOUSE_NATIVE_TLS_PORT = 9440
#: The HTTP port Test Connection and dbt assume when a connection stores none.
CLICKHOUSE_DEFAULT_HTTP_PORT = 8123


def _clickhouse_destination_credentials(creds: dict) -> dict:
    """Give dlt's ClickHouse destination both of the ports it dials (core#1341).

    The connection form stores ONE port, labelled "HTTP port", and Test Connection and dbt both
    use it that way. dlt needs two:

    * ``http_port``: the HTTP interface its file load uses, through clickhouse-connect.
    * ``port``: the NATIVE TCP port its ``sync`` step dials, through clickhouse-driver.

    Passing the stored value through as ``port`` caused two failures, both measured by QA on a
    stock server. It pointed the native client at the HTTP interface, so ``sync`` failed. It also
    left ``http_port`` at dlt's default of 8443, and that port alone switches clickhouse-connect to
    TLS, so the load failed even when a user typed the native port in instead.

    The native port is derived from ``secure``. ClickHouse's defaults, 9000 and 9440, match a
    stock server and ClickHouse Cloud. A server whose native port is remapped cannot be expressed
    yet; whether the form gains a field for it is Product's question on core#1341.

    A config that already names ``http_port`` states both ports in dlt's own terms, which only raw
    JSON can do, so it is left as given. Rewriting its ``port`` would point the HTTP client at the
    native port.

    ⚠️ Destination only. ``_to_dlt_credentials`` also serves the ClickHouse SOURCE, whose
    ``clickhousedb+connect`` driver speaks HTTP and must keep the stored port.
    """
    if "http_port" in creds:
        return creds
    creds = dict(creds)
    creds["http_port"] = creds.pop("port", CLICKHOUSE_DEFAULT_HTTP_PORT)
    creds["port"] = CLICKHOUSE_NATIVE_TLS_PORT if creds.get("secure") else CLICKHOUSE_NATIVE_PORT
    return creds


def _normalize_oracle_identifier(name: str | None) -> str | None:
    """Normalize an Oracle table/schema identifier for dlt/SQLAlchemy reflection.

    Oracle stores unquoted identifiers UPPERCASE, but SQLAlchemy reflection
    expects the *normalized* (lowercase) form and denormalizes it back to
    uppercase for the data-dictionary lookup. Passing an UPPERCASE name makes
    SQLAlchemy treat it as a case-sensitive quoted identifier, so ``sql_table`` /
    ``sql_database`` reflection misses the table (NoSuchTableError, #347).
    ``normalize_name`` lower-cases a plain uppercase name and leaves genuinely
    quoted / mixed-case names alone.
    """
    if not name:
        return name
    from sqlalchemy.dialects.oracle.base import OracleDialect

    return OracleDialect().normalize_name(name) or name


def _json_chunks(file_obj, chunksize: int):
    """Yield lists of records from one JSON file, whatever shape it is.

    dlt ships `read_jsonl`, which is **JSON Lines only**, but our default glob
    for the `json` connection type is `*.json` — the array/object case. Feeding
    an array to `read_jsonl` does not fail: the whole file parses as one value,
    so dlt writes a parent row with no business columns plus a `__value` child
    table. Another green run with the data in the wrong shape (core#492).

    So the shape is detected rather than assumed:
      - `[...]`        -> the array's elements are the records
      - one JSON value -> a single record (a dict) or its elements (a list)
      - otherwise      -> JSON Lines, streamed a line at a time
    """
    head = file_obj.read(1024)
    file_obj.seek(0)
    first = head.lstrip()[:1]

    if first == b"[":
        records = dlt_json.loadb(file_obj.read())
        for start in range(0, len(records), chunksize):
            yield records[start : start + chunksize]
        return

    chunk = []
    for line in file_obj:
        line = line.strip()
        if not line:
            continue
        try:
            chunk.append(dlt_json.loadb(line))
        except Exception:
            # Not line-delimited after all — most likely one pretty-printed
            # object spanning many lines. Re-read it as a whole.
            file_obj.seek(0)
            value = dlt_json.loadb(file_obj.read())
            yield value if isinstance(value, list) else [value]
            return
        if len(chunk) >= chunksize:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


@dlt.transformer(name="json_records")
def read_json(items, chunksize: int = 1000):
    """Read JSON files whose shape is not known ahead of time.

    Companion to dlt's `read_csv` / `read_parquet` / `read_jsonl`, covering the
    gap that `read_jsonl` leaves: arrays and single objects.
    """
    for file_obj in items:
        with file_obj.open() as f:
            yield from _json_chunks(f, chunksize)


def _resolve_file_format(connection_type: str, file_glob: str, dlt_config: dict) -> str:
    """Decide which reader a file source needs — or refuse to guess.

    Order: an explicit `file_format` wins; then the connection type, which
    names the format for `csv`/`json`/`parquet`; then the glob's extension,
    which is all `s3` has to go on.

    A bare `s3` glob (`*`) reaches none of those, and **that raises**. Loading
    the file listing instead is what core#492 was, and picking a format at
    random would be the same bug with a different payload.
    """
    explicit = dlt_config.get("file_format")
    if explicit:
        normalized = str(explicit).lower().lstrip(".")
        if normalized in {"jsonl", "ndjson"}:
            return "json"
        if normalized not in {"csv", "json", "parquet"}:
            raise DltRunnerError(
                f"Unsupported file_format {explicit!r}. Supported: csv, json, parquet."
            )
        return normalized

    by_type = FILE_FORMAT_BY_TYPE.get(connection_type)
    if by_type:
        return by_type

    suffix = PurePosixPath(file_glob).suffix.lower()
    by_extension = FILE_FORMAT_BY_EXTENSION.get(suffix)
    if by_extension:
        return by_extension

    raise DltRunnerError(
        f"Cannot tell what format {file_glob!r} matches, so there is no way to read it. "
        "Set 'file_format' (csv, json or parquet) in the pipeline config, or narrow "
        "the file pattern to one extension (e.g. '*.csv')."
    )


#: Formats whose reader accepts a delimiter and an encoding (core#1614).
#:
#: `_build_format_reader` forwards both only for a member of this set. The upload
#: form asks `connection_offers_delimiter` instead of naming parquet, so the form
#: and the reader stay the same decision.
FORMATS_WITH_DELIMITER: frozenset[str] = frozenset({"csv"})


def connection_offers_delimiter(connection_type: str) -> bool:
    """Whether Delimiter and Encoding apply to this source.

    A connection whose type declares a format offers them only when that
    format's reader accepts them. A file source with no format of its own
    (``s3``) can still be csv, so the controls stay.
    """
    declared = FILE_FORMAT_BY_TYPE.get(connection_type)
    if declared is not None:
        return declared in FORMATS_WITH_DELIMITER
    return connection_type in SUPPORTED_FILE_TYPES


_CSV_INT = re.compile(r"^[+-]?(0|[1-9]\d*)$")
_CSV_BOOL = {"true": True, "false": False}
# Arrow decimal128 holds 38 digits. The process default Decimal context is 28.
_CSV_DECIMAL_CONTEXT = Context(prec=38)
_CSV_INT64_MIN = -(2**63)
_CSV_INT64_MAX = 2**63 - 1
_CSV_DECIMAL128_MAX_PRECISION = 38
# pandas default NA tokens. The load still uses dtype=str, which turns these
# into missing values; the scan must type the column from the remaining cells.
_CSV_PANDAS_NA = frozenset(
    {
        "",
        "#N/A",
        "#N/A N/A",
        "#NA",
        "-1.#IND",
        "-1.#QNAN",
        "-NaN",
        "-nan",
        "1.#IND",
        "1.#QNAN",
        "<NA>",
        "N/A",
        "NA",
        "NULL",
        "NaN",
        "None",
        "n/a",
        "nan",
        "null",
    }
)


def _csv_raw_text(value) -> str | None:
    """Return the cell as written. Missing stays missing; spaces stay spaces."""
    if value is None:
        return None
    try:
        import pandas as pd

        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = value if isinstance(value, str) else str(value)
    return text if text != "" else None


def _csv_decimal_layout_fits_arrow(layout: tuple[int, int]) -> bool:
    """True when a combined integer-and-scale layout fits Arrow decimal128."""
    int_digits, scale = layout
    if scale > _CSV_DECIMAL128_MAX_PRECISION:
        return False
    return max(int_digits + scale, scale, 1) <= _CSV_DECIMAL128_MAX_PRECISION


def _csv_decimal_fits_arrow(text: str) -> bool:
    """True when the token fits Arrow decimal128 precision and scale."""
    parsed = Decimal(text.strip())
    if not parsed.is_finite():
        return False
    return _csv_decimal_layout_fits_arrow(_csv_decimal_parts(text))


def _csv_token_kind(text: str) -> str:
    """Classify a cell for column typing. Surrounding spaces do not change the kind."""
    token = text.strip()
    if token.lower() in _CSV_BOOL:
        return "bool"
    if _CSV_INT.fullmatch(token):
        digits = token[1:] if token[:1] in "+-" else token
        if len(digits) > 19:
            return "text"
        try:
            value = int(token)
        except ValueError:
            return "text"
        if value < _CSV_INT64_MIN or value > _CSV_INT64_MAX:
            return "text"
        return "int"
    try:
        parsed = Decimal(token)
    except InvalidOperation:
        return "text"
    if not parsed.is_finite() or not _csv_decimal_fits_arrow(token):
        return "text"
    return "decimal"


def _csv_decimal_parts(text: str) -> tuple[int, int]:
    """Return integer digits and scale of one numeric token."""
    parsed = Decimal(text.strip())
    tup = parsed.as_tuple()
    if not isinstance(tup.exponent, int):
        return 38, 18
    if parsed == 0:
        # ``0`` stores digit 0, and ``0E+20`` stores exponent 20. Neither
        # value needs those integer places in a decimal128 layout.
        if tup.exponent < 0:
            return 0, -tup.exponent
        return 0, 0
    digits = len(tup.digits)
    if tup.exponent >= 0:
        return digits + tup.exponent, 0
    scale = -tup.exponent
    return max(digits - scale, 0), scale


def _csv_scan_encoding(encoding: str | None) -> str:
    """UTF-8 loads strip a BOM, matching ``pd.read_csv``."""
    enc = encoding or "utf-8"
    if enc.lower().replace("_", "-") in {"utf-8", "utf8"}:
        return "utf-8-sig"
    return enc


def _csv_scan_delimiter(sep: str | None) -> str | None:
    """``csv.reader`` needs one character. pandas treats ``\\t`` as a tab."""
    if not sep:
        return None
    if sep == "\\t":
        return "\t"
    return sep


def _csv_record_token(
    kinds: dict[str, set[str]],
    decimals: dict[str, tuple[int, int]],
    column: str,
    text: str | None,
) -> None:
    """Add one scanned cell to the file-wide column kinds and decimal layout."""
    if _csv_scan_missing(text):
        return
    kind = _csv_token_kind(text)
    kinds[column].add(kind)
    if kind not in {"int", "decimal"}:
        return
    value_digits, value_scale = _csv_decimal_parts(text)
    prev_digits, prev_scale = decimals[column]
    decimals[column] = (
        max(prev_digits, value_digits),
        max(prev_scale, value_scale),
    )


def _csv_split_whitespace_line(line: str) -> list[str]:
    """Split one record the way pandas 2.3.3 C engine does for separator ``\\s+``.

    pandas keeps ``\\s+`` on the C engine, so a quoted field stays together and
    the quotes are stripped. A quote that does not start the field is literal.
    A newline inside quotes stays in the field. ``line.split()`` would treat
    spaces inside quotes as separators.
    """
    fields: list[str] = []
    index = 0
    length = len(line)
    while index < length:
        while index < length and line[index] in " \t\f\v":
            index += 1
        if index >= length:
            break
        chars: list[str] = []
        if line[index] == '"':
            index += 1
            while index < length:
                if line[index] == '"':
                    if index + 1 < length and line[index + 1] == '"':
                        chars.append('"')
                        index += 2
                        continue
                    index += 1
                    break
                chars.append(line[index])
                index += 1
            while index < length and line[index] not in " \t\f\v\r\n":
                chars.append(line[index])
                index += 1
        else:
            while index < length and line[index] not in " \t\f\v\r\n":
                chars.append(line[index])
                index += 1
        fields.append("".join(chars))
    return fields


def _csv_iter_whitespace_rows(stream) -> Iterator[list[str]]:
    """Yield ``\\s+`` rows, keeping a quoted field open across newlines.

    Each character is visited once. An unfinished quoted record is not
    concatenated and walked again after every new line. An unclosed quote
    raises ``ParserError`` at EOF, matching pandas 2.3.3, instead of typing
    the rest of the file as one field.
    """
    record_chars: list[str] = []
    in_quotes = False
    at_field_start = True
    pending_quote = False
    pending_cr = False

    def emit(record: str) -> list[str] | None:
        if record.strip() == "":
            return None
        return _csv_split_whitespace_line(record)

    def finish_record() -> list[str] | None:
        nonlocal record_chars, at_field_start, in_quotes, pending_quote
        record = "".join(record_chars)
        record_chars = []
        at_field_start = True
        in_quotes = False
        pending_quote = False
        return emit(record)

    def consume(char: str) -> list[str] | None:
        nonlocal in_quotes, at_field_start, pending_quote, pending_cr
        if pending_quote:
            pending_quote = False
            if char == '"':
                record_chars.append('"')
                record_chars.append('"')
                return None
            record_chars.append('"')
            in_quotes = False
            at_field_start = False
        if pending_cr:
            pending_cr = False
            row = finish_record()
            if char == "\n":
                return row
            nested = consume(char)
            return row if nested is None else nested
        if in_quotes:
            if char == '"':
                pending_quote = True
                return None
            record_chars.append(char)
            return None
        if char in "\r\n":
            if char == "\r":
                pending_cr = True
                return None
            return finish_record()
        record_chars.append(char)
        if char in " \t\f\v":
            at_field_start = True
            return None
        if char == '"' and at_field_start:
            in_quotes = True
            at_field_start = False
            return None
        at_field_start = False
        return None

    for raw in stream:
        for char in raw:
            row = consume(char)
            if row is not None:
                yield row
    if pending_quote:
        pending_quote = False
        record_chars.append('"')
        in_quotes = False
    if in_quotes:
        import pandas as pd

        raise pd.errors.ParserError("EOF inside string starting at row 1")
    if pending_cr or record_chars:
        row = finish_record()
        if row is not None:
            yield row


def _csv_split_pandas_line(line: str, sep: str) -> list[str]:
    """Split one line the way pandas 2.3.3 ``read_csv`` does for this separator.

    pandas treats ``\\s+`` as whitespace on the C engine, which honors quoting.
    Every other separator longer than one character is a regular expression.
    Regex separators ignore quoting, so a quoted cell can still split and the
    quote characters stay in the fields.
    """
    if sep == r"\s+":
        return _csv_split_whitespace_line(line)
    return re.split(sep, line)


def _csv_iter_multichar_rows(stream, sep: str) -> Iterator[list[str]]:
    """Yield CSV rows for a delimiter longer than one character.

    ``csv.reader`` rejects that delimiter. ``\\s+`` stays on the C engine,
    keeps a quoted field together, and keeps that field open across
    newlines. Other multi-character separators are regular expressions,
    ignore quoting, and split each physical line. This walk stays on the
    text stream and does not call ``pd.read_csv``, so a mid-flight cancel
    that counts chunked pandas reads still sees the first load chunk first.
    """
    if sep == r"\s+":
        yield from _csv_iter_whitespace_rows(stream)
        return
    for raw in stream:
        line = raw.rstrip("\r\n")
        if line == "":
            continue
        yield _csv_split_pandas_line(line, sep)


def _csv_raise_field_limit() -> int:
    """Lift the stdlib field cap so the scan can read what pandas already reads."""
    previous = csv.field_size_limit()
    candidate = sys.maxsize
    while candidate > previous:
        try:
            csv.field_size_limit(candidate)
            return previous
        except OverflowError:
            candidate //= 2
    return previous


def _csv_pandas_headers(header: list[str]) -> list[str]:
    """Name empty and duplicate header cells the way ``pd.read_csv`` does.

    pandas 2.3.3 names empty cells ``Unnamed: N``, mangles named columns
    before unnamed ones, and skips a suffix that collides with a later
    original header such as ``amount.1``.
    """
    names: list[str] = []
    unnamed: list[int] = []
    for index, raw in enumerate(header):
        name = str(raw).lstrip("\ufeff")
        if name == "":
            names.append(f"Unnamed: {index}")
            unnamed.append(index)
        else:
            names.append(name)
    counts: dict[str, int] = {}
    unnamed_set = set(unnamed)
    order = [i for i in range(len(names)) if i not in unnamed_set] + unnamed
    for i in order:
        col = names[i]
        old_col = col
        cur_count = counts.get(col, 0)
        if cur_count > 0:
            while cur_count > 0:
                counts[old_col] = cur_count + 1
                col = f"{old_col}.{cur_count}"
                if col in names:
                    cur_count += 1
                else:
                    cur_count = counts.get(col, 0)
        names[i] = col
        counts[col] = cur_count + 1
    return names


def _csv_scan_missing(text: str | None) -> bool:
    return text is None or text in _CSV_PANDAS_NA


def _csv_text_stream(handle, encoding: str | None):
    """Return a text stream for ``csv.reader``. Detach so the caller still owns ``handle``."""
    if isinstance(handle, io.TextIOBase):
        return handle, None
    wrapper = io.TextIOWrapper(handle, encoding=_csv_scan_encoding(encoding), newline="")
    return wrapper, wrapper


def _csv_scan_types(
    handle,
    sep: str | None = None,
    encoding: str | None = None,
) -> tuple[dict[str, set[str]], dict[str, tuple[int, int]]]:
    """Collect file-wide token kinds and decimal layout without holding every row.

    The scan walks the file as text. It does not call ``pd.read_csv``, so a
    mid-flight cancel that counts chunked pandas reads still sees the first
    load chunk before the second (SPEC_RUN_CANCELLATION §7 2b). A delimiter
    longer than one character cannot go through ``csv.reader``. ``\\s+``
    keeps a quoted field open across newlines; other multi-character
    separators split each line the way pandas does.
    """
    delimiter = _csv_scan_delimiter(sep)
    stream, wrapper = _csv_text_stream(handle, encoding)
    previous_limit = _csv_raise_field_limit()
    try:
        if delimiter is not None and len(delimiter) != 1:
            reader = _csv_iter_multichar_rows(stream, delimiter)
        else:
            reader_kwargs: dict = {}
            if delimiter:
                reader_kwargs["delimiter"] = delimiter
            reader = csv.reader(stream, **reader_kwargs)
        header = None
        for row in reader:
            if not row or all(cell == "" for cell in row):
                continue
            header = row
            break
        if header is None:
            return {}, {}
        columns = _csv_pandas_headers(header)
        kinds: dict[str, set[str]] = {column: set() for column in columns}
        decimals: dict[str, tuple[int, int]] = {column: (0, 0) for column in columns}
        for row in reader:
            if not row:
                continue
            offset = max(0, len(row) - len(columns))
            for index, column in enumerate(columns):
                value = row[index + offset] if index + offset < len(row) else None
                _csv_record_token(kinds, decimals, column, _csv_raw_text(value))
        for column in columns:
            if "decimal" in kinds[column] and not _csv_decimal_layout_fits_arrow(decimals[column]):
                # Each cell fitted decimal128. The widest integer part and the
                # widest scale can still need more than 38 digits together.
                kinds[column].add("text")
        return kinds, decimals
    finally:
        csv.field_size_limit(previous_limit)
        if wrapper is not None:
            wrapper.detach()


def _csv_decimal_arrow_type(layout: tuple[int, int]):
    import pyarrow as pa

    int_digits, scale = layout
    scale = min(scale, _CSV_DECIMAL128_MAX_PRECISION)
    precision = min(_CSV_DECIMAL128_MAX_PRECISION, max(1, int_digits + scale, scale))
    return pa.decimal128(precision, scale)


def _coerce_csv_column(
    values: list,
    kinds: set[str] | None = None,
    decimal_layout: tuple[int, int] | None = None,
) -> list:
    """Coerce one CSV column to a single Arrow-safe type.

    A column of ``10`` and ``5.50`` is all Decimal. A number beside text stays
    text. ``true``/``false`` become bool. Non-numeric text keeps its spaces.
    ``kinds`` is the file-wide set when the reader has already scanned every
    chunk; otherwise the kinds are taken from ``values``.
    """
    raws = [_csv_raw_text(value) for value in values]
    if kinds is None:
        kinds = {_csv_token_kind(text) for text in raws if text is not None}
    if not kinds or "text" in kinds:
        return raws
    if kinds <= {"bool"}:
        return [None if text is None else _CSV_BOOL[text.strip().lower()] for text in raws]
    if kinds <= {"int"}:
        return [None if text is None else int(text.strip()) for text in raws]
    if kinds <= {"int", "decimal"}:
        scale = 0 if decimal_layout is None else decimal_layout[1]
        quantum = Decimal(1).scaleb(-scale)
        return [
            None
            if text is None
            else Decimal(text.strip()).quantize(quantum, context=_CSV_DECIMAL_CONTEXT)
            for text in raws
        ]
    return raws


def _coerce_csv_frame(
    frame,
    column_kinds: dict[str, set[str]] | None = None,
    decimal_layouts: dict[str, tuple[int, int]] | None = None,
):
    """Keep CSV decimal text as Decimal so a money column is not a binary float."""
    import pandas as pd

    out = frame.copy()
    for column in out.columns:
        kinds = None if column_kinds is None else column_kinds.get(str(column), set())
        layout = None if decimal_layouts is None else decimal_layouts.get(str(column))
        if (
            kinds is not None
            and layout is not None
            and "decimal" in kinds
            and not _csv_decimal_layout_fits_arrow(layout)
        ):
            kinds = set(kinds)
            kinds.add("text")
        coerced = _coerce_csv_column(out[column].tolist(), kinds, layout)
        if (
            kinds is not None
            and layout is not None
            and kinds
            and "text" not in kinds
            and kinds <= {"int", "decimal"}
            and "decimal" in kinds
        ):
            out[column] = pd.array(coerced, dtype=pd.ArrowDtype(_csv_decimal_arrow_type(layout)))
        else:
            out[column] = coerced
    return out


@dlt.transformer(name="_read_csv")
def read_csv_preserving_decimals(
    items,
    sep: str | None = None,
    encoding: str | None = None,
    chunksize: int = 1000,
):
    """Read CSV rows without turning decimal text into binary floats.

    pandas infers ``5.50`` as float64. DuckDB then stores DOUBLE, and
    ``sum(amount)`` for the first-run fixture prints ``89.99999999999999``
    instead of ``90.00`` (core#1800). The file is read as text, each column is
    coerced to one type across the whole file, and each load chunk is yielded
    as a DataFrame so dlt keeps the scale the file wrote.

    The type scan walks the file as text and keeps only column kinds and
    decimal layout. Mid-flight cancel counts chunked ``pd.read_csv`` reads as
    load chunks (SPEC_RUN_CANCELLATION §7 2b). A scan that consumed those
    reads, including a multi-character delimiter scan, or that held the whole
    file as one frame, would either leave the destination empty after cancel
    or keep a full-file DataFrame alive at the first yield.
    """
    import pandas as pd

    pandas_kwargs: dict = {"dtype": str}
    if sep:
        pandas_kwargs["sep"] = sep
    if encoding:
        pandas_kwargs["encoding"] = encoding
    for file_obj in items:
        with file_obj.open() as handle:
            column_kinds, decimal_layouts = _csv_scan_types(handle, sep, encoding)
        with file_obj.open() as handle:
            for chunk in pd.read_csv(handle, chunksize=chunksize, **pandas_kwargs):
                yield _coerce_csv_frame(chunk, column_kinds, decimal_layouts)


def _build_format_reader(file_format: str, dlt_config: dict):
    """Build the transformer for a resolved format, with its format options."""
    if file_format in FORMATS_WITH_DELIMITER:
        # Delimiter and encoding are forwarded only when set — an unrequested
        # override is a silent wrong answer. The reader always parses as text
        # so decimal columns keep their scale (core#1800).
        reader_kwargs: dict = {}
        if dlt_config.get("delimiter"):
            reader_kwargs["sep"] = dlt_config["delimiter"]
        if dlt_config.get("encoding"):
            reader_kwargs["encoding"] = dlt_config["encoding"]
        return read_csv_preserving_decimals(**reader_kwargs)

    if file_format == "parquet":
        return read_parquet()

    return read_json()


def describe_empty_file_match(bucket_url: str, file_glob: str) -> str:
    """Explain *why* nothing matched, as specifically as the location allows.

    The production case (core#493) was a `bucket_url` set to a full file path:
    the glob is applied *under* that value, so `*.csv` under
    `/docs_samples/customers.csv` matched nothing and the run went green with
    0 rows. "No files matched" alone would leave the user re-checking a glob
    that was never the problem, so the file-vs-directory case is called out by
    name.

    Local paths are diagnosed precisely; remote buckets get the general form,
    because probing a URL for existence costs a second round trip and the
    credentials to do it may be exactly what is wrong.
    """
    # Paths are quoted by hand rather than with !r: on Windows `repr` doubles
    # every backslash, so the path we tell the user to try comes back looking
    # like a typo of itself.
    general = (
        f"No files matched '{file_glob}' under '{bucket_url}'. "
        "The run would have completed with zero rows."
    )

    if "://" in bucket_url:
        return f"{general} Check the prefix and the file pattern."

    if os.path.isfile(bucket_url):
        return (
            f"{general} '{bucket_url}' is a file, but this field must be the "
            "directory that contains your files — the pattern is matched inside "
            f"it. Try '{os.path.dirname(bucket_url)}' instead."
        )

    if not os.path.exists(bucket_url):
        return f"{general} That path does not exist."

    return f"{general} The directory exists but holds nothing matching that pattern."


def _bigquery_credentials(creds: dict) -> dict:
    """Explode a service-account JSON into the fields dlt actually reads.

    dlt's `GcpServiceAccountCredentials` reads `project_id`, `private_key`,
    `client_email` and friends. It does **not** read a blob — passing the JSON
    under any key at all is silently ignored, which is why BigQuery failed in
    prod with *"missing project_id, private_key, client_email"* while the
    connection form was filled in correctly (core#565).

    **Both key names are accepted on purpose.** The connection form writes
    `keyfile_json`. A connection already stored may still carry the old name
    `service_account_json` (core#565); reading only one name would drop the
    other. `CONFIG_SCHEMAS` declares `keyfile_json` and does not require it
    (core#1607). An empty blob leaves `creds` unchanged, so application-default
    credentials may succeed.
    """
    raw = creds.pop("keyfile_json", None) or creds.pop("service_account_json", None)

    if not raw:
        # Leave it alone: dlt will fail with its own message, and on a machine
        # with Application Default Credentials it may legitimately succeed
        # without one.
        return creds

    if isinstance(raw, str):
        try:
            parsed = dlt_json.loads(raw)
        except Exception as exc:
            raise DltRunnerError(
                "BigQuery service account JSON is not valid JSON — paste the whole key "
                "file, including the surrounding braces."
            ) from exc
    else:
        parsed = raw

    if not isinstance(parsed, dict):
        raise DltRunnerError("BigQuery service account JSON must be a JSON object.")

    for field in ("project_id", "private_key", "client_email"):
        if not parsed.get(field):
            raise DltRunnerError(
                f"BigQuery service account JSON is missing {field!r}. Use the key file "
                "downloaded from the Google Cloud console, not a truncated copy."
            )

    # The stored `project` is the project to bill/query; the key's `project_id`
    # is where the service account lives. They are usually the same, and when
    # they differ the explicit field wins.
    project_override = creds.pop("project", None)
    merged = {**parsed}
    if project_override:
        merged["project_id"] = project_override
    return merged


def _ga4_access_token(service_account_json) -> str:
    """Mint a read-only Data API token from the service-account JSON.

    GA4 takes an OAuth bearer token, not an API key, so there is no way to hand
    dlt a static credential — the token has to be minted per run. `google-auth`
    is already a dependency (Google Sheets uses it), so this adds no new
    surface.

    Called from inside the resource, never at build time: `build_source` must
    stay offline so a source can be constructed and inspected without valid
    credentials or a network.
    """
    from google.auth.transport.requests import Request
    from google.oauth2 import service_account

    info = service_account_json
    if isinstance(info, str):
        try:
            info = dlt_json.loads(info)
        except Exception as exc:
            raise DltRunnerError(
                "Google Analytics service account JSON is not valid JSON — paste the whole "
                "key file, including the surrounding braces."
            ) from exc

    try:
        credentials = service_account.Credentials.from_service_account_info(
            info, scopes=[GA4_SCOPE]
        )
    except Exception as exc:
        raise DltRunnerError(
            f"Google Analytics service account JSON is missing required fields ({exc}). "
            "Use the key file downloaded from the Google Cloud console."
        ) from exc

    credentials.refresh(Request())
    return credentials.token


def _google_ads_digits(value: str) -> str:
    """Customer IDs are shown as `123-456-7890` and sent as `1234567890`.

    Google's own docs spell this out for `login-customer-id`, and it applies to
    the path segment too. Users copy the hyphenated form off the Ads UI because
    that is the only form the UI ever shows them, so stripping is the
    difference between working and a 404 that blames the customer ID.
    """
    return "".join(ch for ch in str(value or "") if ch.isdigit())


def _google_ads_access_token(config: dict) -> str:
    """Exchange the stored refresh token for an access token.

    Unlike GA4 this is a **user** credential, not a service account: service
    accounts reaching the Ads API additionally require domain-wide delegation
    on a Google Workspace domain, which a self-serve user cannot arrange. So
    the form collects the installed-app triple (client id + secret + refresh
    token), which is what Google's own OAuth flow hands out — and why the old
    `service_account_json` field could never have worked here even with a
    developer token beside it.

    Called from inside the resource, never at build time: `build_source` must
    stay offline so a source can be constructed and inspected without valid
    credentials or a network (same rule as GA4).
    """
    session = build_guarded_session()
    response = session.post(
        GOOGLE_OAUTH_TOKEN_URL,
        data={
            "grant_type": "refresh_token",
            "client_id": config.get("client_id", ""),
            "client_secret": config.get("client_secret", ""),
            "refresh_token": config.get("refresh_token", ""),
        },
        timeout=30,
    )
    if response.status_code >= 400:
        raise DltRunnerError(
            f"Google refused the OAuth refresh ({response.status_code}): "
            f"{response.text[:300]}. Re-authorise this connection — a refresh token is "
            "revoked when the Google account's password changes, and expires if unused "
            "for six months."
        )
    token = (response.json() or {}).get("access_token")
    if not token:
        raise DltRunnerError(
            "Google's OAuth response carried no access_token, so the Google Ads request "
            "cannot be authenticated."
        )
    return token


def _google_ads_flatten(value: dict, prefix: str = "") -> dict:
    """One flat column per leaf, joined with `_`."""
    flat: dict = {}
    for key, item in value.items():
        name = f"{prefix}{key}"
        if isinstance(item, dict):
            flat.update(_google_ads_flatten(item, f"{name}_"))
        else:
            flat[name] = item
    return flat


def _google_ads_rows(payload) -> list[dict]:
    """Flatten a `searchStream` response into rows dlt can land.

    Two shapes here are easy to get wrong, and both fail *quietly*:

    * **`searchStream` answers with a JSON array of chunks**, not the single
      object every other endpoint in the API returns. Reading `payload["results"]`
      raises on a list — or, if written defensively with `.get`, yields nothing
      and reports a successful run with zero rows. That is the core#493 shape.
    * **Each `GoogleAdsRow` is nested** — `{"campaign": {"id": …}, "metrics":
      {"clicks": …}}`. Handed to dlt unflattened it lands as child tables, so
      the user's first `SELECT clicks` fails against a table that has no such
      column. GA4 needed the mirror image of this fix (parallel arrays); the
      shape differs, the lesson does not.

    Columns are derived from the rows themselves rather than from `fieldMask`,
    so a field Google returns without being asked still lands instead of being
    silently dropped.
    """
    chunks = payload if isinstance(payload, list) else [payload]
    rows: list[dict] = []
    for chunk in chunks:
        if not isinstance(chunk, dict):
            continue
        for row in chunk.get("results") or []:
            rows.append(_google_ads_flatten(row))
    return rows


def _google_ads_query_text(dlt_config: dict) -> str:
    """GAQL this run sends. A missing or empty query is the default report."""
    return str(dlt_config.get("query") or DEFAULT_GOOGLE_ADS_QUERY).strip()


def _is_custom_google_ads_query(dlt_config: dict) -> bool:
    """The sent text is not exactly the default. This is not a parse of GAQL."""
    return _google_ads_query_text(dlt_config) != DEFAULT_GOOGLE_ADS_QUERY


def _google_ads_report_key(dlt_config: dict):
    """``merge_config.report.primary_key`` when it is a non-blank string or list of them.

    The caller's object is returned unchanged. A top-level ``primary_key`` is not read.
    """
    merge_config = dlt_config.get("merge_config")
    if not isinstance(merge_config, dict):
        return None
    report = merge_config.get("report")
    if not isinstance(report, dict):
        return None
    primary_key = report.get("primary_key")
    if isinstance(primary_key, str):
        return primary_key if primary_key.strip() else None
    if (
        isinstance(primary_key, list)
        and primary_key
        and all(isinstance(part, str) and part.strip() for part in primary_key)
    ):
        return primary_key
    return None


def _google_ads_key_columns(primary_key) -> tuple[str, ...]:
    if isinstance(primary_key, str):
        return (primary_key,)
    return tuple(primary_key)


def _custom_google_ads_key_columns(dlt_config: dict) -> tuple[str, ...]:
    """Columns a custom-query load must carry, or empty when that contract is not in force."""
    if not _is_custom_google_ads_query(dlt_config) or is_explicit_raw_disposition(dlt_config):
        return ()
    key = _google_ads_report_key(dlt_config)
    if key is None:
        return ()
    return _google_ads_key_columns(key)


def _refuse_a_google_ads_row_missing_its_key(rows: list[dict], columns: tuple[str, ...]) -> None:
    """Do not yield a batch whose merge key is absent, null, or empty."""
    if not columns:
        return
    for row in rows:
        for column in columns:
            value = row.get(column)
            if value is None or value == "":
                raise DltRunnerError(
                    f"Google Ads report row has no value for {column}. "
                    "merge_config.report.primary_key names flattened columns, and a row "
                    "missing one is not loaded."
                )


def _enforced_google_ads_report_key(source_type: str, dlt_config: dict):
    """The custom-query merge key, or None when this run is not under that contract.

    Raises before ``pipeline.run``, so neither the token exchange nor the report request runs.
    """
    if source_type != "google_ads" or not _is_custom_google_ads_query(dlt_config):
        return None
    if is_explicit_raw_disposition(dlt_config):
        return None
    key = _google_ads_report_key(dlt_config)
    if key is None:
        raise DltRunnerError(
            "A custom Google Ads query needs merge_config.report.primary_key "
            "set to a flattened column name or a list of them "
            "(campaign_id, segments_date). Nothing was loaded."
        )
    return key


def _ga4_rows(payload: dict) -> list[dict]:
    """Flatten one `runReport` response into named columns.

    GA4 answers with parallel arrays — `dimensionHeaders`/`metricHeaders` name
    the columns, and each row carries `dimensionValues`/`metricValues` in the
    same order. Loading that shape as-is gives a table of nested lists that no
    one can query, so the headers are zipped back onto the values here.

    Metrics arrive as **strings** whatever their type. They are coerced using
    the type GA4 declares, because a `sessions` column of text cannot be summed
    — which would make the load technically successful and analytically
    useless, the failure this whole issue has been about.
    """
    dimension_names = [h.get("name") for h in payload.get("dimensionHeaders", [])]
    metric_headers = payload.get("metricHeaders", [])
    metric_names = [h.get("name") for h in metric_headers]
    metric_types = [h.get("type", "") for h in metric_headers]

    rows = []
    for row in payload.get("rows", []):
        record: dict = {}
        for name, cell in zip(dimension_names, row.get("dimensionValues", []), strict=False):
            record[name] = cell.get("value")
        for name, kind, cell in zip(
            metric_names, metric_types, row.get("metricValues", []), strict=False
        ):
            record[name] = _ga4_metric_value(cell.get("value"), kind)
        rows.append(record)
    return rows


def _ga4_metric_value(raw, kind: str):
    """Coerce a GA4 metric string using the type GA4 declares for it."""
    if raw is None or raw == "":
        return None
    try:
        if kind == "TYPE_INTEGER":
            return int(raw)
        if kind in ("TYPE_FLOAT", "TYPE_SECONDS", "TYPE_CURRENCY", "TYPE_MINUTES", "TYPE_HOURS"):
            return float(raw)
    except (TypeError, ValueError):
        # An unparseable number is worth keeping as text rather than dropping:
        # losing the value silently is worse than a column that needs a cast.
        return raw
    return raw


def _kafka_topics(raw) -> list[str]:
    """Normalise the topics field to a list.

    The connection form stores topics as a **comma-separated string**
    (``CONFIG_SCHEMAS["kafka"]``), but the builder used to do
    ``topics if isinstance(topics, list) else [topics]`` — so ``"orders,events"``
    became a single topic literally named ``orders,events``, which subscribes to
    nothing and yields no rows. A second, quieter bug sitting behind core#551's
    louder one.
    """
    if isinstance(raw, str):
        return [t.strip() for t in raw.split(",") if t.strip()]
    return [str(t).strip() for t in raw if str(t).strip()]


#: How a Kafka consumer authenticates to the broker. These live on the
#: **connection**, never on an upload's ``dlt_config`` — ``_kafka_security_kwargs``
#: says why that is a security boundary rather than a preference.
KAFKA_SECURITY_KEYS = (
    "security_protocol",
    "sasl_mechanism",
    "sasl_plain_username",
    "sasl_plain_password",
)

#: What ``kafka-python`` accepts for ``security_protocol``. Checked here so a typo
#: in a free-text form field names the field, instead of surfacing as a bootstrap
#: timeout that reads like an unreachable broker.
_KAFKA_SECURITY_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")

#: Confluent Cloud's default and the most common managed choice. Redpanda
#: Serverless wants ``SCRAM-SHA-256``; both are set explicitly on the connection.
_DEFAULT_KAFKA_SASL_MECHANISM = "PLAIN"


def _kafka_security_kwargs(config: dict, dlt_config: dict) -> dict:
    """The SASL/TLS kwargs for ``KafkaConsumer``, read from the CONNECTION only.

    **Why there is no ``dlt_config`` fallback, when ``topics`` has one.**
    ``Connection.config`` is Fernet-encrypted at rest (``config_encrypted``), and
    every value stored under a :data:`~datanika.services.connection_service.SECRET_CONFIG_KEYS`
    name is stripped out of user-visible errors by ``_redact_secrets`` and out of
    ``BackupService.export_backup``. ``Upload.dlt_config`` is a plain ``JSON``
    column with none of that. So accepting ``sasl_plain_password`` there would
    write a broker password in clear text into the database and into every
    backup, outside the redactor's reach — the convenient fallback is precisely
    the one that leaks.

    A security key found in ``dlt_config`` therefore **raises**. Ignoring it
    would be worse than either alternative: the run then fails with a bootstrap
    timeout that names nothing, which is the exact failure this whole change
    exists to remove.
    """
    misplaced = sorted(k for k in KAFKA_SECURITY_KEYS if k in dlt_config)
    if misplaced:
        raise DltRunnerError(
            "Kafka security settings belong on the connection, not in the pipeline "
            f"config: {', '.join(misplaced)}. Set them on the Kafka connection — it "
            "stores credentials encrypted and keeps them out of error messages and "
            "backups, and the pipeline config does neither."
        )

    kwargs = {k: config[k] for k in KAFKA_SECURITY_KEYS if config.get(k) not in (None, "")}

    protocol = kwargs.get("security_protocol")
    if protocol is None:
        return kwargs
    protocol = str(protocol).strip().upper()
    if protocol not in _KAFKA_SECURITY_PROTOCOLS:
        raise DltRunnerError(
            f"Unknown Kafka security_protocol {protocol!r}. "
            f"Expected one of: {', '.join(_KAFKA_SECURITY_PROTOCOLS)}."
        )
    kwargs["security_protocol"] = protocol

    if protocol.startswith("SASL_"):
        missing = [k for k in ("sasl_plain_username", "sasl_plain_password") if k not in kwargs]
        if missing:
            # Without this the consumer negotiates as anonymous and the broker
            # simply drops it, surfacing as `Unable to bootstrap from [...]` —
            # a message about the network for a problem in the credentials.
            raise DltRunnerError(
                f"security_protocol {protocol} needs {' and '.join(missing)} "
                "on the Kafka connection."
            )
        kwargs.setdefault("sasl_mechanism", _DEFAULT_KAFKA_SASL_MECHANISM)

    return kwargs


#: How many Kafka messages travel together from the one consumer to the per-topic resources
#: (core#1408), and the payload bytes at which a page is sent early. Measured with 200,000
#: messages over two topics: extracting one message at a time took 23.5 s through the fork
#: and 0.8 s in pages of 1,000. The byte bound keeps a topic of large messages from holding a
#: large page in memory.
KAFKA_PAGE_MESSAGES = 1_000
KAFKA_PAGE_BYTES = 8 * 1024 * 1024


def _kafka_pages(consumer, topics: list[str], group_id: str, decode=None):
    """Messages from ``consumer`` as rows, in pages, after proving every topic was assigned.

    🚨 **The assignment check runs before the first row leaves this generator** (core#1408 AC3).
    A topic the group never assigned to this consumer contributes nothing, and the run used to
    report `success` without it. So a missing topic refuses the run **before anything is
    consumed**. The caller closes the consumer without committing, and the next run reads the
    same messages. A refusal after some rows had been consumed and committed would lose them.

    With no message at all, the check runs when the iterator ends. Nothing was consumed then
    either.
    """
    if decode is None:
        decode = _kafka_record
    checked = False
    page: list[dict] = []
    page_bytes = 0
    for message in consumer:
        if not checked:
            _refuse_unassigned_kafka_topics(topics, consumer.assignment(), group_id)
            checked = True
        page.append(decode(message))
        value = message.value
        page_bytes += len(value) if isinstance(value, bytes | bytearray | str) else 0
        if len(page) >= KAFKA_PAGE_MESSAGES or page_bytes >= KAFKA_PAGE_BYTES:
            yield page
            page, page_bytes = [], 0
    if not checked:
        _refuse_unassigned_kafka_topics(topics, consumer.assignment(), group_id)
    if page:
        yield page


def _refuse_unassigned_kafka_topics(topics: list[str], assignment, group_id: str) -> None:
    assigned = {tp.topic for tp in assignment}
    missing = [t for t in dict.fromkeys(topics) if t not in assigned]
    if not missing:
        return
    named = ", ".join(repr(t) for t in missing)
    raise DltRunnerError(
        f"Kafka consumer group '{group_id}' assigned this run no partition of {named}, so "
        "nothing could be read from it, and the run stopped before loading anything. Another "
        "consumer in the same group may hold it, for example a run that is still going or one "
        "that has not left the group yet, or the topic may not exist."
    )


def _kafka_record(message) -> dict:
    """One Kafka message as a row, with the provenance needed to deduplicate.

    The value is decoded as JSON when it parses and kept as text when it does
    not — a topic carrying plain strings or protobuf should still land rather
    than fail the run, and burying the raw payload is how you end up unable to
    say what arrived.
    """
    raw = message.value
    if isinstance(raw, bytes | bytearray):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            text = None
    else:
        text = raw if isinstance(raw, str) else None

    value: dict
    if text is None:
        value = {"_kafka_value_raw": bytes(raw).hex()}
    else:
        try:
            parsed = dlt_json.loads(text)
        except Exception:
            value = {"_kafka_value": text}
        else:
            value = parsed if isinstance(parsed, dict) else {"_kafka_value": parsed}

    key = message.key
    if isinstance(key, bytes | bytearray):
        try:
            key = key.decode("utf-8")
        except UnicodeDecodeError:
            key = bytes(key).hex()

    return {
        **value,
        "_kafka_topic": message.topic,
        "_kafka_partition": message.partition,
        "_kafka_offset": message.offset,
        "_kafka_timestamp": message.timestamp,
        "_kafka_key": key,
    }


def _select_endpoints(source, endpoints):
    """Narrow a SaaS source to the endpoints the user ticked (core#532).

    Applied at the one place every SaaS source passes through, rather than in
    each builder: the sixteen branches construct their resources differently
    (verified-source module or REST fallback) but all return a `DltSource`, and
    `with_resources` is dlt's own way to select on one.

    Two sharp edges, both pinned by tests:

    * `with_resources()` with **no arguments selects everything**, so an empty
      or absent list must short-circuit rather than be forwarded. The form only
      writes the key when something is ticked, so `[]` means "unset".
    * dlt raises `ResourcesNotFoundError` for an unknown name. That is the right
      outcome, but its message does not say where the name came from, and the
      names come from a hardcoded picker list that has drifted before — so it is
      re-raised as a `DltRunnerError` naming both sides.

    **A selection where *nothing* resolves is not a selection.** Until core#532
    the picker wrote its names into `dlt_config["endpoints"]` and no builder
    read them, and it defaulted to *every* endpoint ticked — so every upload
    saved before that fix carries a full list of names that no longer exist
    (`Subscription`, `Account`, … against a loader that builds `subscriptions`,
    `charges`, …). Those values are the residue of a control that did nothing,
    not a choice anyone made, and there is no migration for them: they live in
    the `uploads.dlt_config` JSON blob.

    Raising on them would turn "loads more than you asked for" into "fails
    every run", for uploads whose owner never touched the picker. So a
    selection that resolves to nothing at all is treated as unset — the
    pre-fix behaviour, loudly logged. A *partial* match is different: somebody
    did choose, and a name that has since disappeared is worth stopping for.
    """
    if not endpoints:
        return source

    available = set(source.resources.keys())
    known = [e for e in endpoints if e in available]
    unknown = [e for e in endpoints if e not in available]

    if unknown and not known:
        logger.warning(
            "Ignoring a stale endpoint selection %s — none of them exist on this source "
            "(it builds %s). This upload predates core#532, when the picker wrote names "
            "the loader never read. Loading everything, as it did before; re-select the "
            "endpoints on the upload to narrow it.",
            sorted(unknown),
            sorted(available),
        )
        return source

    if unknown:
        raise DltRunnerError(
            f"Unknown endpoint(s) {sorted(unknown)} for this source. "
            f"Available: {sorted(available)}."
        )

    return source.with_resources(*endpoints)


def _first_file_or_none(lister):
    """Peek the lister dlt itself will use.

    Deliberately not a second implementation with `fsspec_filesystem` +
    `glob_files`: that path rejects our plain credentials dict (only
    `filesystem()`'s config injection coerces it), and any separate matching
    logic could drift from the loader's. Peeking the same resource means
    detection and loading agree by construction.

    Re-iterating afterwards still yields the files, so the peeked lister goes
    on to the pipeline unchanged.
    """
    return next(iter(lister), None)


def _file_table_name(connection_type: str, file_glob: str, dlt_config: dict) -> str:
    """Name the destination table for a file source.

    Required, not cosmetic: a piped transformer takes the transformer's name,
    so the unrenamed result lands in a table called **`_read_csv`** — which
    reads as a dlt internal. Order: an explicit `table_name`; then the glob's
    stem when it names one file (`customers.csv` -> `customers`); then the
    connection type, which is at least stable and predictable.
    """
    explicit = dlt_config.get("table_name")
    if explicit:
        return str(explicit)

    if not any(char in file_glob for char in _GLOB_WILDCARDS):
        stem = PurePosixPath(file_glob).stem
        if stem:
            return stem

    return connection_type


class DltRunnerService:
    """Builds dlt pipeline objects from connection configs and pipeline settings."""

    SUPPORTED_SOURCE_TYPES = {
        "postgres",
        "mysql",
        "mssql",
        "sqlite",
        "clickhouse",
        "duckdb",
        "oracle",
    }
    #: Destinations dlt can actually build a factory for.
    #:
    #: 🚨 **Written longhand since core#862. It used to be**
    #: ``(SUPPORTED_SOURCE_TYPES - {"oracle"}) | {...}``, which encodes *"every
    #: SQL source is also a destination"*. That is true for postgres, mssql,
    #: clickhouse and duckdb, and **false for mysql and sqlite** — dlt ships no
    #: destination for either, so ``build_destination``'s unconditional
    #: ``getattr(dlt.destinations, connection_type)`` raised ``AttributeError``
    #: and neither has ever loaded a row (core#865).
    #:
    #: The comment on that line said *"Oracle is source-only — dlt ships no
    #: Oracle destination"*, which is **exactly the reasoning that should have
    #: excluded the other two**. One exception was carved by hand and the two
    #: that needed identical treatment were missed; a derivation with a manual
    #: subtraction is a list with extra steps, and it hides which members were
    #: ever checked. So: no derivation, and a test that asks dlt directly.
    #:
    #: ⚠️ **Membership here is a claim, not a capability.** Assert
    #: ``hasattr(dlt.destinations, t)`` on the module — never ``t in`` this set.
    #: See ``test_connector_type_contracts.py``; measured 2026-09-01 against
    #: dlt 1.21.0, where the pre-fix set of 11 resolved 9.
    SUPPORTED_DESTINATION_TYPES = {
        "postgres",
        "mssql",
        "clickhouse",
        "duckdb",
        "bigquery",
        "snowflake",
        "redshift",
        "databricks",
        "synapse",
    }

    def __init__(self, pipelines_dir: str | None = None):
        self._pipelines_dir = pipelines_dir

    @staticmethod
    def _to_dlt_credentials(connection_type: str, config: dict) -> dict:
        """Convert stored connection config to dlt-compatible credentials.

        Adds drivername for SQL source types, renames user→username, and maps
        the cloud-warehouse fields whose names never lined up (core#565).

        **BigQuery and Databricks could not complete a single run.** This
        translated only for SQL types, so warehouse configs passed through
        untouched and dlt never saw a credential it recognised:

            stored                          dlt wants
            keyfile_json                    project_id, private_key, client_email, …
            host / token                    server_hostname / access_token
            account                         host

        Verified against dlt's own resolution rather than a table — and worth
        knowing why that mattered: on a developer machine with gcloud ADC,
        BigQuery resolves *whatever you pass*, including nothing at all, because
        Application Default Credentials fill the gap. The failure only appears
        where there is no ADC, which is prod.
        """
        creds = dict(config)

        for key in _NON_CREDENTIAL_WAREHOUSE_KEYS.get(connection_type, ()):
            creds.pop(key, None)

        if connection_type in _WAREHOUSE_CREDENTIAL_RENAMES:
            for stored, wanted in _WAREHOUSE_CREDENTIAL_RENAMES[connection_type].items():
                if stored in creds:
                    creds[wanted] = creds.pop(stored)

        if connection_type == "bigquery":
            creds = _bigquery_credentials(creds)

        # Rename user → username for SQL and Snowflake types
        if connection_type in _RENAME_USER_TYPES and "user" in creds:
            creds["username"] = creds.pop("user")

        drivername = SOURCE_DRIVERNAME_MAP.get(connection_type)
        if drivername:
            creds["drivername"] = drivername
            # SQLite: path stored as "path", dlt expects "database"
            if connection_type == "sqlite" and "path" in creds:
                creds["database"] = creds.pop("path")
            # DuckDB: path stored as "path", dlt expects "database"
            if connection_type == "duckdb" and "path" in creds:
                creds["database"] = creds.pop("path")

        # Oracle: connect by service name (PDB/RAC/Autonomous) unless use_sid.
        # dlt builds the SQLAlchemy URL from these components, so — as with
        # _build_sa_url — a "database" in the URL path resolves to a SID (#329).
        if connection_type == "oracle":
            use_sid = bool(creds.pop("use_sid", False))
            if not use_sid and "database" in creds:
                query = dict(creds.get("query") or {})
                query["service_name"] = creds.pop("database")
                creds["query"] = query

        return creds

    def build_destination(self, connection_type: str, config: dict):
        """Map ConnectionType to a dlt destination factory.

        Supports SQL databases and cloud warehouses.
        ClickHouse accepts ``table_engine_type`` in config
        (merge_tree | replicated_merge_tree | shared_merge_tree).
        Raises DltRunnerError for unsupported types.
        """
        if connection_type not in self.SUPPORTED_DESTINATION_TYPES:
            raise DltRunnerError(f"Unsupported destination type: {connection_type}")

        factory = getattr(dlt.destinations, connection_type, None)
        if factory is None:
            # core#865. `mysql` and `sqlite` are in SUPPORTED_DESTINATION_TYPES
            # and dlt ships no destination for either, so this used to be a bare
            # `AttributeError: module 'dlt.destinations' has no attribute
            # 'mysql'` raised from inside a Celery task — which reads as a dlt
            # bug rather than as us advertising something we do not have.
            #
            # ⚠️ The entries stay. Withdrawing an advertised capability is a
            # product decision (core#865, and core#862 for the SUPPORTED_ADAPTERS
            # twin), so what changes here is only that the refusal names its
            # cause. tests/test_services/test_supported_sets_resolve.py holds the
            # list, asserts it only ever shrinks, and fails on a NEW one.
            raise DltRunnerError(
                f"Destination type '{connection_type}' is advertised but dlt ships no "
                f"destination for it. Choose another destination for this pipeline."
            )
        credentials = self._to_dlt_credentials(connection_type, config)
        # core#1456. `drivername` is a SOURCE dialect, from SOURCE_DRIVERNAME_MAP. Each dlt
        # destination's credential class declares its own, and dlt builds the connection string
        # from whatever it is given, so a source dialect here produces a DSN the destination's
        # driver cannot parse. Dropped for every destination rather than for the one that broke.
        credentials.pop("drivername", None)
        kwargs: dict = {"credentials": credentials}

        # core#1379: SQL Server and Synapse load through FreeTDS, with encryption requested in
        # FreeTDS's own vocabulary and dlt's name-only driver gate widened for it. The shaping
        # happens HERE and not in `_to_dlt_credentials`, which also builds the pymssql SOURCE
        # credentials. See `dlt_mssql_freetds` for what each piece guards against.
        if connection_type in FREETDS_DESTINATIONS:
            factory = FREETDS_DESTINATIONS[connection_type]
            kwargs["credentials"] = freetds_credentials(kwargs["credentials"])

        # ClickHouse: pass table_engine_type for cluster support
        if connection_type == "clickhouse":
            kwargs["credentials"] = _clickhouse_destination_credentials(kwargs["credentials"])
            engine = config.get("table_engine_type", "merge_tree")
            if engine in CLICKHOUSE_ENGINE_TYPES:
                kwargs["table_engine_type"] = engine

        return factory(**kwargs)

    def build_source(
        self,
        connection_type: str,
        config: dict,
        dlt_config: dict,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ):
        """Build a dlt source from connection config.

        Branches on dlt_config mode:
        - single_table → sql_table() with optional incremental
        - full_database (default) → sql_database() with optional table_names filter

        Raises DltRunnerError for unsupported types.
        """
        if connection_type in SUPPORTED_FILE_TYPES:
            return self._build_file_source(connection_type, config, dlt_config)

        if connection_type in SUPPORTED_SHEETS_TYPES:
            return self._build_google_sheets_source(config, dlt_config)

        if connection_type in SUPPORTED_REST_TYPES:
            return self._build_rest_api_source(config, dlt_config)

        if connection_type in SUPPORTED_OPENAPI_TYPES:
            return self._build_openapi_source(config, dlt_config)

        if connection_type in SUPPORTED_MONGODB_TYPES:
            return self._build_mongodb_source(config, dlt_config, batch_size)

        if connection_type in SUPPORTED_SAAS_TYPES:
            source = self._build_saas_source(connection_type, config, dlt_config)
            return _select_endpoints(source, dlt_config.get("endpoints"))

        if connection_type in SUPPORTED_KAFKA_TYPES:
            return self._build_kafka_source(config, dlt_config)

        if connection_type in SUPPORTED_SERVICENOW_TYPES:
            return self._build_servicenow_source(config, dlt_config)

        if connection_type in SUPPORTED_SHAREPOINT_TYPES:
            return self._build_sharepoint_source(config, dlt_config)

        if connection_type not in self.SUPPORTED_SOURCE_TYPES:
            raise DltRunnerError(f"Unsupported source type: {connection_type}")

        mode = dlt_config.get("mode", "full_database")
        schema = dlt_config.get("source_schema")
        if connection_type == "oracle":
            schema = _normalize_oracle_identifier(schema)

        creds = self._to_dlt_credentials(connection_type, config)
        if connection_type in LOCAL_FILE_SOURCE_TYPES:
            creds = _local_file_source_credentials(connection_type, creds)

        # Arrow backend (E6) — when callers set backend="pyarrow", dlt's
        # sql_database/sql_table yields pa.Table per chunk instead of dicts.
        # Bypasses JSON normalization — 5.8x speedup on large MySQL loads.
        backend = dlt_config.get("backend")

        # E10 — SQL filter pushdown. Translate FILTER_OPS entries to a
        # query_adapter_callback so WHERE runs on the source DB, not after
        # fetch. Full-database mode doesn't support per-table filters here
        # (a callback binds to a single table); we fall through to the
        # in-memory add_filter path for that case.
        from datanika.services._sql_filter_pushdown import make_query_adapter

        filters_cfg = dlt_config.get("filters")
        query_adapter = None
        if filters_cfg and mode == "single_table":
            query_adapter = make_query_adapter(filters_cfg)

        if mode == "single_table":
            table = dlt_config["table"]
            if connection_type == "oracle":
                table = _normalize_oracle_identifier(table)
            kwargs = {"credentials": creds, "table": table, "chunk_size": batch_size}
            if schema is not None:
                kwargs["schema"] = schema
            if backend is not None:
                kwargs["backend"] = backend
            if query_adapter is not None:
                kwargs["query_adapter_callback"] = query_adapter
            incremental_cfg = dlt_config.get("incremental")
            if incremental_cfg is not None:
                inc_kwargs = {"cursor_path": incremental_cfg["cursor_path"]}
                initial_value = incremental_cfg.get("initial_value")
                # An empty initial value is no initial value: the form never stores one, and dlt
                # would compare every row with "".
                if initial_value is not None and initial_value != "":
                    inc_kwargs["initial_value"] = _typed_initial_value(
                        creds, schema, table, incremental_cfg["cursor_path"], initial_value
                    )
                if "row_order" in incremental_cfg:
                    inc_kwargs["row_order"] = incremental_cfg["row_order"]
                kwargs["incremental"] = dlt.sources.incremental(**inc_kwargs)
            source = sql_table(**kwargs)
            if connection_type == "sqlite":
                _correct_sqlite_rowid_nullability(source, creds)
            return source
        else:
            kwargs = {"credentials": creds, "chunk_size": batch_size}
            if schema is not None:
                kwargs["schema"] = schema
            if backend is not None:
                kwargs["backend"] = backend
            table_names = dlt_config.get("table_names")
            if table_names is not None:
                if connection_type == "oracle":
                    table_names = [_normalize_oracle_identifier(t) for t in table_names]
                kwargs["table_names"] = table_names

            # core#1445, SPEC_EARNED_VERDICTS §4.7.
            where = _where_a_sql_source_looked(connection_type, config, schema)
            try:
                source = sql_database(**kwargs)
            except InvalidRequestError as exc:
                # A named table that does not exist already fails the run, and already fails it
                # before anything loads — dlt reflects inside this call. What it does not do is
                # say so: the error is SQLAlchemy's, it names the engine URL, and it never says
                # that nothing was loaded. Measured on `dev`: "Could not reflect: requested
                # table(s) not available in Engine(sqlite:///file:…?mode=ro&uri=true):
                # (orders, refunds)".
                #
                # The diagnosis is built here rather than parsed out of that text, and only on
                # the path that is failing anyway. An InvalidRequestError that is *not* about
                # missing names re-raises untouched, so this narrows the message and never the
                # set of runs that fail.
                missing = _missing_source_tables(creds, schema, table_names or [])
                if not missing:
                    raise
                named = ", ".join(f"'{name}'" for name in missing)
                raise DltRunnerError(
                    f"Nothing was loaded: {where} holds no table named {named}. The run did "
                    "not start, so no table in the selection was read."
                ) from exc

            # A selection that resolves no table is not a load that found nothing: the run never
            # reached anything it was asked to read. Refused here, before `pipeline.run`, so the
            # destination is left exactly as it was — no schema and no `_dlt_*` tables. A table
            # that exists and holds 0 rows is a resource, and still loads as a success (core#883).
            if not source.resources:
                raise DltRunnerError(_nothing_selected_message(where, table_names))
            if connection_type == "sqlite":
                _correct_sqlite_rowid_nullability(source, creds)
            return source

    def _build_file_source(self, connection_type: str, config: dict, dlt_config: dict):
        """Build a dlt filesystem source that loads file **contents**.

        `filesystem()` alone lists files; piping it through a format reader is
        what produces rows. See `_resolve_file_format` for how the reader is
        chosen and `_file_table_name` for why the result is always renamed.
        """
        bucket_url = dlt_config.get("bucket_url") or config.get("bucket_url", "")
        if not bucket_url:
            raise DltRunnerError("File sources require 'bucket_url' in config or dlt_config")

        file_glob = dlt_config.get("file_glob") or DEFAULT_FILE_GLOBS.get(connection_type, "*")

        kwargs = {"bucket_url": bucket_url, "file_glob": file_glob}

        if connection_type == "s3":
            credentials = {k: v for k, v in config.items() if k in AWS_CREDENTIAL_KEYS}
            adapted = credentials_for_s3_filesystem(bucket_url, credentials)
            if adapted:
                kwargs["credentials"] = adapted

        file_format = _resolve_file_format(connection_type, file_glob, dlt_config)
        reader = _build_format_reader(file_format, dlt_config)
        table_name = _file_table_name(connection_type, file_glob, dlt_config)

        lister = filesystem(**kwargs)

        # Matching nothing is not a successful load of nothing (core#493). A
        # typo'd path, a moved file, an export that didn't run and an emptied
        # prefix all produced `success` / `Rows: 0`, which is byte-identical to
        # a healthy run. Fail here, where the reason is still known.
        if _first_file_or_none(lister) is None:
            raise DltRunnerError(describe_empty_file_match(bucket_url, file_glob))

        # core#1336. Every run re-lists and re-reads every matching file, so `append` loaded the
        # same rows again on each run. `replace` leaves each row once. A disposition the upload
        # sets deliberately still wins, because `execute()` passes it at run level.
        return (
            (lister | reader)
            .with_name(table_name)
            .apply_hints(write_disposition=FULL_FETCH_WRITE_DISPOSITION)
        )

    @staticmethod
    def _rest_api_from_parts(
        base_url: str,
        resources: list,
        *,
        auth: dict | None = None,
        headers: dict | None = None,
        paginator: dict | None = None,
        resource_defaults: dict | None = None,
    ):
        """Assemble a ``rest_api_source`` from client parts + a resource list.

        Shared by the generic ``rest_api`` connector and the ``openapi``
        connector (whose resources are derived from a spec).
        """
        # Two layers, because the pre-flight can only see base_url (core#338):
        # it rejects an obviously-internal target before any request is built,
        # while the guarded session re-checks every URL the worker actually
        # sends — redirect hops, an absolute resource path that overrides
        # base_url, and paginator `next` links (core#403).
        validate_egress_host(base_url)
        client_config: dict = {"base_url": base_url, "session": build_guarded_session()}
        if headers:
            client_config["headers"] = headers
        if auth:
            client_config["auth"] = auth
        if paginator:
            client_config["paginator"] = paginator
        rest_config: dict = {"client": client_config, "resources": resources}
        if resource_defaults:
            rest_config["resource_defaults"] = resource_defaults

        if not paginator:
            return rest_api_source(rest_config)

        # A bad paginator must fail, and fail *legibly* (core#823). dlt already
        # rejects one — but with a sixteen-line dump of every config type it
        # tried, which is what the user sees on their upload.
        #
        # Whether the paginator is to blame is decided **behaviourally**: build
        # again without it and see if that succeeds. A substring match on dlt's
        # message would be a second, worse model of dlt's validator — and this
        # whole defect came from consulting the wrong part of dlt.
        try:
            return rest_api_source(rest_config)
        except Exception as exc:
            without = dict(rest_config)
            without["client"] = {k: v for k, v in client_config.items() if k != "paginator"}
            try:
                rest_api_source(without)
            except Exception:
                raise  # something other than the paginator is wrong; keep dlt's words
            raise DltRunnerError(describe_paginator_rejection(paginator, exc)) from exc

    def _build_rest_api_source(self, config: dict, dlt_config: dict):
        """Build a dlt REST API source from connection config + dlt_config."""
        base_url = config.get("base_url") or dlt_config.get("base_url")
        if not base_url:
            raise DltRunnerError("REST API source requires 'base_url'")

        resources = dlt_config.get("resources")
        if not resources or not isinstance(resources, list):
            raise DltRunnerError("REST API source requires 'resources' list in dlt_config")

        return self._rest_api_from_parts(
            base_url,
            resources,
            headers=config.get("headers") or dlt_config.get("headers"),
            auth=config.get("auth") or dlt_config.get("auth"),
            paginator=dlt_config.get("paginator"),
            resource_defaults=dlt_config.get("resource_defaults"),
        )

    def _build_openapi_source(self, config: dict, dlt_config: dict):
        """Build a rest_api source from a spec-derived ``openapi`` connection.

        The connection stores the full resource catalog (from
        ``openapi_import.parse_openapi_spec``); the upload's
        ``dlt_config.resource_names`` selects a subset. Our private keys
        (``columns``, ``_source``) are stripped before handing resources to dlt.
        """
        base_url = config.get("base_url") or dlt_config.get("base_url")
        if not base_url:
            raise DltRunnerError("OpenAPI source requires 'base_url'")

        catalog = config.get("resources")
        if not catalog or not isinstance(catalog, list):
            # core#1345. "Re-parse the spec" named a control that does not exist. Saving the
            # connection again is the re-parse, and the save now says what it could not load
            # instead of storing an empty catalog.
            raise DltRunnerError(
                "OpenAPI source has no resource catalog. Open the connection and save it again: "
                "saving re-reads the spec and says which endpoints it could not load"
            )

        selected = dlt_config.get("resource_names")
        if selected:
            wanted = set(selected)
            catalog = [r for r in catalog if r.get("name") in wanted]
            if not catalog:
                raise DltRunnerError(
                    "None of the requested resource_names exist in this connection"
                )

        resources = [
            {k: v for k, v in r.items() if k not in ("columns", "_source")} for r in catalog
        ]
        # core#1336. No dlt state crosses runs (the pipeline name carries the run id), so every run
        # fetches the whole catalog again. `replace` as a resource DEFAULT leaves each record once,
        # and a resource that declares its own disposition keeps it.
        return self._rest_api_from_parts(
            base_url,
            resources,
            headers=config.get("headers"),
            auth=config.get("auth"),
            paginator=config.get("paginator") or dlt_config.get("paginator"),
            resource_defaults={"write_disposition": FULL_FETCH_WRITE_DISPOSITION},
        )

    def _build_google_sheets_source(self, config: dict, dlt_config: dict):
        """Build a dlt source for Google Sheets using gspread."""
        from datanika.services.google_sheets_source import google_sheets_source

        spreadsheet_url = config.get("spreadsheet_url") or dlt_config.get("spreadsheet_url", "")
        if not spreadsheet_url:
            raise DltRunnerError("Google Sheets source requires 'spreadsheet_url'")

        credentials_json = config.get("service_account_json") or dlt_config.get(
            "service_account_json", ""
        )
        if not credentials_json:
            raise DltRunnerError("Google Sheets source requires 'service_account_json'")

        sheet_names = dlt_config.get("sheet_names")

        return google_sheets_source(
            spreadsheet_url=spreadsheet_url,
            credentials_json=credentials_json,
            sheet_names=sheet_names,
        )

    def _build_mongodb_source(self, config: dict, dlt_config: dict, batch_size: int):
        """Build a dlt source for MongoDB using pymongo.

        **The database in a MongoDB URI path is also the authentication
        database.** This used to build `mongodb://u:p@host:port/<target-db>`
        with no `authSource`, so the driver looked for the user *inside the
        database being read* — and MongoDB users are conventionally created in
        `admin`, which is what `MONGO_INITDB_ROOT_USERNAME` does in the official
        image and what Atlas and every managed provider do. So the connector
        could not authenticate against any standard deployment (core#550).

        It went unnoticed because an unauthenticated mongod is unaffected, and
        that is what a local dev instance looks like.

        `auth_source` defaults to `admin` rather than to the target database:
        that is the configuration almost everyone has, and leaving the old
        behaviour as the default would mean the connector stays broken unless
        the user knows to set a field nobody told them about. Anyone who really
        does keep the user inside the target database sets `auth_source` to that
        database name and is back to the previous behaviour — explicitly.
        """
        from datanika.services.mongodb_source import build_connection_uri, mongodb_source

        database = config.get("database") or dlt_config.get("database", "")
        if not database:
            raise DltRunnerError("MongoDB source requires 'database' in config")

        # Assembled by the shared builder rather than inline. The URI used to be
        # written out here *and* in `connection_service._test_mongodb`, and the
        # `authSource` fix above landed only here — so Test Connection failed on
        # connections whose runs succeeded (core#625).
        uri = build_connection_uri({**config, "database": database})

        collection_names = dlt_config.get("collection_names")

        # E11 — server-side filter + incremental pushdown.
        # `query` is a verbatim Mongo filter dict; `incremental` (same config
        # shape as sql_table) becomes {cursor_path: {"$gt": initial_value}}
        # merged into the filter. Mirrors what sql_table does today.
        query = dlt_config.get("query")
        incremental_cursor = None
        incremental_cfg = dlt_config.get("incremental")
        if incremental_cfg is not None:
            cursor_path = incremental_cfg.get("cursor_path")
            initial_value = incremental_cfg.get("initial_value")
            if cursor_path is not None and initial_value is not None:
                incremental_cursor = (cursor_path, initial_value)

        return mongodb_source(
            connection_uri=uri,
            database=database,
            collection_names=collection_names,
            batch_size=batch_size,
            query=query,
            incremental_cursor=incremental_cursor,
        )

    def _build_saas_source(self, connection_type: str, config: dict, dlt_config: dict):
        """Build a source for a SaaS connector.

        **The REST fallback is the real implementation, not the fallback.** This
        docstring used to say the verified sources were "bundled via ``dlt init``
        at Docker build time"; nothing bundles them, and the Dockerfile says so
        deliberately — *"dlt verified sources … use REST API fallback when not
        installed via `dlt init`. This avoids dependency conflicts in Docker."*
        So in every deployment, dev and prod alike, each ``from <source> import``
        below raises ``ImportError`` and the fallback runs (core#543).

        That mattered twice: the picker offered resource names taken from the
        verified sources while the fallback built different ones (core#532), and
        the three connectors with **no** fallback were not degraded but dead —
        their ``except ImportError`` re-raised, so a run could only ever fail.

        The verified-source branches are kept because a self-hoster may run
        ``dlt init``, and the imports are what make that work with no code
        change. They are simply not the path anyone here exercises.
        """
        # core#823. Resolved once, for every branch below.
        #
        # The user's own paginator wins over ours: ``"paginator"`` has always
        # been an accepted ``dlt_config`` key (it is in ``INTERNAL_CONFIG_KEYS``)
        # and this builder never read it, so the documented **Use raw JSON
        # config** escape hatch turned the run green having changed nothing.
        # It has to work here, because our per-vendor table is a set of claims
        # about other people's APIs and some of them will be wrong.
        #
        # An override applies to the ``SAAS_PAGINATION_EXEMPT`` connectors too —
        # those are the ones most likely to need it.
        paginator = dlt_config.get("paginator") or SAAS_PAGINATORS.get(connection_type)

        if connection_type == "stripe":
            api_key = config.get("api_key") or config.get("stripe_secret_key", "")
            if not api_key:
                raise DltRunnerError("Stripe source requires 'api_key'")
            try:
                from stripe_analytics import stripe_source

                endpoints = dlt_config.get("endpoints")
                kwargs: dict = {"stripe_secret_key": api_key}
                if endpoints:
                    kwargs["endpoints"] = tuple(endpoints)
                start_date = dlt_config.get("start_date")
                if start_date:
                    kwargs["start_date"] = start_date
                return stripe_source(**kwargs)
            except ImportError:
                return self._rest_api_fallback(
                    "https://api.stripe.com/v1/",
                    {"type": "bearer", "token": api_key},
                    dlt_config.get("resources")
                    or [
                        {"name": "customers", "endpoint": {"path": "customers"}},
                        {"name": "invoices", "endpoint": {"path": "invoices"}},
                        {"name": "subscriptions", "endpoint": {"path": "subscriptions"}},
                        {"name": "products", "endpoint": {"path": "products"}},
                        {"name": "prices", "endpoint": {"path": "prices"}},
                        {"name": "charges", "endpoint": {"path": "charges"}},
                    ],
                    paginator=paginator,
                )

        if connection_type == "github":
            access_token = config.get("access_token") or config.get("api_key", "")
            if not access_token:
                raise DltRunnerError("GitHub source requires 'access_token'")
            owner = dlt_config.get("owner") or config.get("owner", "")
            repo = dlt_config.get("repo") or config.get("repo", "")
            if not owner or not repo:
                raise DltRunnerError("GitHub source requires 'owner' and 'repo'")
            try:
                from github import github_reactions, github_repo_events

                source_type = dlt_config.get("github_source_type", "reactions")
                if source_type == "events":
                    return github_repo_events(owner, repo, access_token=access_token)
                return github_reactions(owner, repo, access_token=access_token, items_per_page=100)
            except ImportError:
                return self._rest_api_fallback(
                    "https://api.github.com/",
                    None,
                    dlt_config.get("resources")
                    or [
                        {
                            "name": "issues",
                            "endpoint": {
                                "path": f"repos/{owner}/{repo}/issues",
                                # core#1403: GitHub's `state` defaults to `open`, so without
                                # this a run loads only the issues open at run time. `replace`
                                # then drops an issue that has closed. The header-link
                                # paginator does not re-send these params; GitHub's next URL
                                # keeps `state`.
                                "params": {"state": "all"},
                            },
                        },
                        {
                            "name": "pulls",
                            "endpoint": {
                                "path": f"repos/{owner}/{repo}/pulls",
                                # core#1403: same default. `state=all` returns a closed pull
                                # request, including one that has been merged.
                                "params": {"state": "all"},
                            },
                        },
                        {
                            "name": "commits",
                            "endpoint": {
                                "path": f"repos/{owner}/{repo}/commits",
                            },
                        },
                        {
                            "name": "stargazers",
                            "endpoint": {
                                "path": f"repos/{owner}/{repo}/stargazers",
                            },
                        },
                    ],
                    headers={
                        "Authorization": f"Bearer {access_token}",
                        "Accept": "application/vnd.github+json",
                    },
                    paginator=paginator,
                )

        if connection_type == "hubspot":
            api_key = config.get("api_key") or config.get("access_token", "")
            if not api_key:
                raise DltRunnerError("HubSpot source requires 'api_key'")
            try:
                from hubspot import hubspot

                return hubspot(api_key=api_key)
            except ImportError:
                return self._rest_api_fallback(
                    "https://api.hubapi.com/",
                    {"type": "bearer", "token": api_key},
                    dlt_config.get("resources")
                    or [
                        {
                            "name": "contacts",
                            "endpoint": {
                                "path": "crm/v3/objects/contacts",
                            },
                        },
                        {
                            "name": "companies",
                            "endpoint": {
                                "path": "crm/v3/objects/companies",
                            },
                        },
                        {
                            "name": "deals",
                            "endpoint": {
                                "path": "crm/v3/objects/deals",
                            },
                        },
                    ],
                    paginator=paginator,
                )

        if connection_type == "salesforce":
            access_token = config.get("access_token") or config.get("api_key", "")
            instance_url = config.get("instance_url", "")
            if not access_token or not instance_url:
                raise DltRunnerError("Salesforce source requires 'access_token' and 'instance_url'")
            try:
                from salesforce import salesforce_source

                return salesforce_source()
            except ImportError:
                return self._rest_api_fallback(
                    instance_url.rstrip("/") + "/",
                    {"type": "bearer", "token": access_token},
                    dlt_config.get("resources")
                    or _salesforce_default_resources(
                        str(dlt_config.get("api_version") or SALESFORCE_API_VERSION)
                    ),
                    paginator=paginator,
                )

        if connection_type == "shopify":
            api_key = config.get("api_key") or config.get("access_token", "")
            store = config.get("store", "")
            if not api_key or not store:
                raise DltRunnerError("Shopify source requires 'api_key' and 'store'")
            try:
                from shopify_dlt import shopify_source

                return shopify_source(
                    private_app_password=api_key,
                    shop_url=f"{store}.myshopify.com",
                )
            except ImportError:
                return self._rest_api_fallback(
                    f"https://{store}.myshopify.com/",
                    None,
                    dlt_config.get("resources")
                    or [
                        {
                            "name": "orders",
                            "endpoint": {
                                "path": f"admin/api/{SHOPIFY_API_VERSION}/orders.json",
                                # core#1337: Shopify's `status` defaults to `open`, so without
                                # this a run loads only the orders open at run time. dlt's
                                # next-URL paginator drops the query on every later page, which
                                # is what Shopify's `page_info` rule requires.
                                "params": {"status": "any"},
                            },
                        },
                        {
                            "name": "products",
                            "endpoint": {
                                "path": f"admin/api/{SHOPIFY_API_VERSION}/products.json",
                            },
                        },
                        {
                            "name": "customers",
                            "endpoint": {
                                "path": f"admin/api/{SHOPIFY_API_VERSION}/customers.json",
                            },
                        },
                    ],
                    headers={"X-Shopify-Access-Token": api_key},
                    paginator=paginator,
                )

        if connection_type == "jira":
            email = config.get("email", "")
            api_token = config.get("api_key") or config.get("api_token", "")
            domain = config.get("domain", "")
            if not api_token or not domain:
                raise DltRunnerError("Jira source requires 'api_key' and 'domain'")
            try:
                from jira import jira

                return jira(
                    subdomain=domain,
                    email=email,
                    api_token=api_token,
                )
            except ImportError:
                import base64

                auth_str = base64.b64encode(f"{email}:{api_token}".encode()).decode()
                return self._rest_api_fallback(
                    f"https://{domain}.atlassian.net/",
                    None,
                    dlt_config.get("resources")
                    or [
                        {"name": "issues", "endpoint": {"path": "rest/api/3/search"}},
                        {"name": "projects", "endpoint": {"path": "rest/api/3/project"}},
                    ],
                    headers={"Authorization": f"Basic {auth_str}"},
                    paginator=paginator,
                )

        if connection_type == "slack":
            bot_token = config.get("api_key") or config.get("bot_token", "")
            if not bot_token:
                raise DltRunnerError("Slack source requires 'api_key' (bot token)")
            try:
                from slack import slack_source

                return slack_source(access_token=bot_token)
            except ImportError:
                return self._rest_api_fallback(
                    "https://slack.com/",
                    {"type": "bearer", "token": bot_token},
                    dlt_config.get("resources")
                    or [
                        {
                            "name": "channels",
                            "endpoint": {
                                "path": "api/conversations.list",
                            },
                        },
                        {"name": "users", "endpoint": {"path": "api/users.list"}},
                    ],
                    paginator=paginator,
                )

        if connection_type == "google_analytics":
            credentials_json = config.get("service_account_json", "")
            property_id = config.get("property_id", "") or dlt_config.get("property_id", "")
            if not property_id:
                raise DltRunnerError("Google Analytics source requires 'property_id'")
            try:
                from google_analytics import google_analytics

                kwargs_ga: dict = {"property_id": int(property_id)}
                if credentials_json:
                    kwargs_ga["credentials"] = credentials_json
                return google_analytics(**kwargs_ga)
            except ImportError:
                # The Data API directly, since no verified source is installed
                # anywhere (core#543). This used to re-raise "run dlt init
                # google_analytics" — an instruction for a server the user does
                # not operate, and the only outcome this connector ever had.
                #
                # What blocked it was not a missing library but a missing
                # decision: `runReport` takes a POST body naming dimensions and
                # metrics, and a different body is a different table, so there
                # was no obvious default and nothing was chosen. Daily traffic
                # is the report almost everyone starts from; the rest is
                # overridable per upload.
                if not credentials_json:
                    raise DltRunnerError(
                        "Google Analytics source requires 'service_account_json'"
                    ) from None
                return self._build_ga4_source(property_id, credentials_json, dlt_config)

        if connection_type == "google_ads":
            return self._build_google_ads_source(config, dlt_config)

        if connection_type == "facebook_ads":
            access_token = config.get("access_token") or config.get("api_key", "")
            account_id = config.get("account_id", "") or dlt_config.get("account_id", "")
            if not access_token or not account_id:
                raise DltRunnerError("Facebook Ads source requires 'access_token' and 'account_id'")
            try:
                from facebook_ads import facebook_ads_source

                return facebook_ads_source(account_id=account_id, access_token=access_token)
            except ImportError:
                # Falls back to the Graph API like every other SaaS connector
                # (core#543). Before this, the ImportError re-raised "run
                # dlt init facebook_ads" — advice for a server the user does
                # not operate, and the only possible outcome, every time.
                #
                # `act_` is part of the ad-account identifier; users paste it
                # inconsistently, so it is normalised rather than demanded.
                account = account_id if str(account_id).startswith("act_") else f"act_{account_id}"
                version = dlt_config.get("api_version") or DEFAULT_FACEBOOK_API_VERSION
                return self._rest_api_fallback(
                    f"https://graph.facebook.com/{version}/",
                    {"type": "bearer", "token": access_token},
                    dlt_config.get("resources")
                    or [
                        {"name": "campaigns", "endpoint": {"path": f"{account}/campaigns"}},
                        # Resource names are the picker's; paths are Facebook's.
                        # `ad_sets`/`creatives` read better than `adsets`/
                        # `adcreatives` and the two are independent here.
                        {"name": "ad_sets", "endpoint": {"path": f"{account}/adsets"}},
                        {"name": "ads", "endpoint": {"path": f"{account}/ads"}},
                        {"name": "creatives", "endpoint": {"path": f"{account}/adcreatives"}},
                    ],
                    paginator=paginator,
                )

        if connection_type == "zendesk":
            subdomain = config.get("subdomain", "") or config.get("domain", "")
            email = config.get("email", "")
            api_token = config.get("api_key") or config.get("api_token", "")
            if not subdomain or not api_token:
                raise DltRunnerError("Zendesk source requires 'subdomain' and 'api_key'")
            try:
                from zendesk import zendesk_support

                creds = {"subdomain": subdomain, "email": email, "token": api_token}
                return zendesk_support(credentials=creds)
            except ImportError:
                return self._rest_api_fallback(
                    f"https://{subdomain}.zendesk.com/",
                    None,
                    dlt_config.get("resources")
                    or [
                        {"name": "tickets", "endpoint": {"path": "api/v2/tickets.json"}},
                        {"name": "users", "endpoint": {"path": "api/v2/users.json"}},
                        {
                            "name": "organizations",
                            "endpoint": {
                                "path": "api/v2/organizations.json",
                            },
                        },
                    ],
                    headers={"Authorization": f"Bearer {api_token}"},
                    paginator=paginator,
                )

        if connection_type == "airtable":
            api_key = config.get("api_key") or config.get("access_token", "")
            base_id = config.get("base_id", "") or dlt_config.get("base_id", "")
            if not api_key or not base_id:
                raise DltRunnerError("Airtable source requires 'api_key' and 'base_id'")
            try:
                from airtable import airtable_source

                return airtable_source(base_id=base_id, access_token=api_key)
            except ImportError:
                return self._rest_api_fallback(
                    f"https://api.airtable.com/v0/{base_id}/",
                    {"type": "bearer", "token": api_key},
                    dlt_config.get("resources")
                    or [
                        {"name": "tables", "endpoint": {"path": ""}},
                    ],
                    paginator=paginator,
                )

        if connection_type == "notion":
            api_key = config.get("api_key") or config.get("access_token", "")
            if not api_key:
                raise DltRunnerError("Notion source requires 'api_key'")
            try:
                from notion import notion_databases

                return notion_databases(api_key=api_key)
            except ImportError:
                return self._rest_api_fallback(
                    "https://api.notion.com/v1/",
                    {"type": "bearer", "token": api_key},
                    dlt_config.get("resources")
                    or [
                        {"name": "databases", "endpoint": {"path": "databases"}},
                        {"name": "pages", "endpoint": {"path": "pages"}},
                    ],
                    headers={"Notion-Version": "2022-06-28"},
                    paginator=paginator,
                )

        # Pipedrive / Freshdesk / Asana have no pinned verified-source module, so
        # they go straight to the generic REST fallback (the same path every other
        # SaaS connector lands on when its verified source isn't installed).
        if connection_type == "pipedrive":
            api_key = config.get("api_key") or config.get("api_token", "")
            if not api_key:
                raise DltRunnerError("Pipedrive source requires 'api_key'")
            return self._rest_api_fallback(
                "https://api.pipedrive.com/v1/",
                {"type": "api_key", "api_key": api_key, "name": "api_token", "location": "query"},
                dlt_config.get("resources")
                or [
                    {"name": "deals", "endpoint": {"path": "deals"}},
                    {"name": "persons", "endpoint": {"path": "persons"}},
                    {"name": "organizations", "endpoint": {"path": "organizations"}},
                    {"name": "activities", "endpoint": {"path": "activities"}},
                    {"name": "pipelines", "endpoint": {"path": "pipelines"}},
                    {"name": "stages", "endpoint": {"path": "stages"}},
                    {"name": "users", "endpoint": {"path": "users"}},
                ],
                paginator=paginator,
            )

        if connection_type == "freshdesk":
            api_key = config.get("api_key", "")
            domain = config.get("domain", "")
            if not api_key:
                raise DltRunnerError("Freshdesk source requires 'api_key'")
            if not domain:
                raise DltRunnerError("Freshdesk source requires 'domain'")
            return self._rest_api_fallback(
                f"https://{domain}.freshdesk.com/api/v2/",
                {"type": "http_basic", "username": api_key, "password": "X"},
                dlt_config.get("resources")
                or [
                    {"name": "tickets", "endpoint": {"path": "tickets"}},
                    {"name": "contacts", "endpoint": {"path": "contacts"}},
                    {"name": "agents", "endpoint": {"path": "agents"}},
                    {"name": "companies", "endpoint": {"path": "companies"}},
                    {"name": "groups", "endpoint": {"path": "groups"}},
                ],
                paginator=paginator,
            )

        if connection_type == "asana":
            access_token = config.get("api_key") or config.get("access_token", "")
            if not access_token:
                raise DltRunnerError("Asana source requires 'api_key'")
            return self._rest_api_fallback(
                "https://app.asana.com/api/1.0/",
                {"type": "bearer", "token": access_token},
                dlt_config.get("resources") or self._asana_resources_for(config),
                paginator=paginator,
            )

        raise DltRunnerError(f"Unsupported SaaS source type: {connection_type}")

    @staticmethod
    def _asana_resources_for(config: dict) -> list[dict]:
        """Asana's default resource list for this connection's config (core#1574).

        Split out of the branch above so the list is reachable without building a source, which is
        what lets the AC4 ledger in ``tests/test_services/
        test_saas_default_resources_are_requests_the_vendor_accepts.py`` check it against a
        recorded vendor measurement with no credential and no network.
        """
        return asana_default_resources(config.get("workspace"))

    def _build_ga4_source(self, property_id, service_account_json, dlt_config: dict):
        """Google Analytics 4 via the Data API's `runReport` (core#543).

        Written by hand rather than through `_rest_api_fallback` for two
        reasons the generic path cannot cover:

        * **The credential is a minted token, not a static key.** GA4 wants an
          OAuth bearer refreshed from the service-account JSON, so there is
          nothing to hand a declarative config up front.
        * **The response is parallel arrays.** `dimensionHeaders` /
          `metricHeaders` name the columns and each row carries values in the
          same order, so a `data_selector` alone would load nested lists nobody
          can query. `_ga4_rows` zips them back together.

        Paged with `limit`/`offset` because GA4 truncates at its page size and
        says so only in `rowCount` — a silent short read otherwise, which is the
        family of bug this whole issue belongs to.
        """
        dimensions = list(dlt_config.get("dimensions") or DEFAULT_GA4_DIMENSIONS)
        metrics = list(dlt_config.get("metrics") or DEFAULT_GA4_METRICS)
        start_date = dlt_config.get("start_date") or DEFAULT_GA4_START_DATE
        end_date = dlt_config.get("end_date") or DEFAULT_GA4_END_DATE
        url = f"https://analyticsdata.googleapis.com/v1beta/properties/{property_id}:runReport"

        # merge, not replace: the report is a rolling window, and replace would
        # delete days the new window no longer covers. The key is the dimensions
        # this resource already declares.
        @dlt.resource(
            name="report",
            primary_key=tuple(dimensions),
            write_disposition="merge",
        )
        def _report():
            # Minted here, not in the builder: `build_source` must stay offline
            # so a source can be constructed and inspected without credentials.
            token = _ga4_access_token(service_account_json)
            session = build_guarded_session()  # SSRF guard, as everywhere else
            offset = 0
            while True:
                response = session.post(
                    url,
                    json={
                        "dateRanges": [{"startDate": start_date, "endDate": end_date}],
                        "dimensions": [{"name": d} for d in dimensions],
                        "metrics": [{"name": m} for m in metrics],
                        "limit": GA4_PAGE_SIZE,
                        "offset": offset,
                    },
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=60,
                )
                if response.status_code >= 400:
                    # GA4 explains itself well; surfacing its message beats
                    # "request failed" when the cause is usually a property the
                    # service account was never granted access to.
                    raise DltRunnerError(
                        f"Google Analytics rejected the report request "
                        f"({response.status_code}): {response.text[:400]}"
                    )
                payload = response.json()
                rows = _ga4_rows(payload)
                if rows:
                    yield rows
                offset += len(rows)
                if len(rows) < GA4_PAGE_SIZE or offset >= int(payload.get("rowCount", 0)):
                    break

        @dlt.source(name="google_analytics")
        def _ga4_source():
            return [_report()]

        return _ga4_source()

    def _build_google_ads_source(self, config: dict, dlt_config: dict):
        """Google Ads over the REST interface (core#555).

        **Transport, confirmed before building rather than assumed** — the
        issue asks for exactly that, and GA4 is the precedent where the obvious
        path was not the one that worked. The Ads API is gRPC-first but ships a
        documented REST interface (`googleAds:searchStream`, GAQL in the body).
        REST wins here for the same reason it did for GA4 (#569) and Facebook
        Ads (#554): the two alternatives — bundling the dlt verified source, or
        the official `google-ads` client — both drag in `grpcio`/`protobuf`,
        and the Dockerfile deliberately installs no verified sources precisely
        because of that class of dependency conflict. A builder that imports a
        package the image does not carry is core#551's bug wearing a new hat,
        not a fallback.

        **What changed since the withdrawal:** nothing about the API. The gap
        was that the form collected `customer_id` + `service_account_json`,
        and neither a developer token nor a usable OAuth credential. Both are
        now collected, so the connector can authenticate.

        A custom `dlt_config["query"]` still declares no primary key. The query
        is user-overridable, so a key named for every query would be a guess
        about columns that query need not select — and a primary key naming an
        absent column fails the load rather than degrading it. That query's key
        is `merge_config.report.primary_key`, applied in `execute`. A row that
        omits a named key column is refused below, before the batch is yielded.
        The default query selects `campaign.id` and `segments.date` (flattened
        to `campaign_id` and `segments_date`). That resource merges on the pair:
        a later window updates those days and leaves older days in place.
        `replace` would delete the days the new window no longer covers.
        """
        missing = [
            field
            for field in ("developer_token", "client_id", "client_secret", "refresh_token")
            if not config.get(field)
        ]
        customer_id = _google_ads_digits(
            config.get("customer_id", "") or dlt_config.get("customer_id", "")
        )
        if not customer_id:
            missing.append("customer_id")
        if missing:
            raise DltRunnerError(
                "Google Ads source is missing required credentials: "
                f"{', '.join(missing)}. Every Google Ads API request needs a developer "
                "token (from your Google Ads manager account's API Center) plus an OAuth "
                "client and refresh token."
            )

        query = _google_ads_query_text(dlt_config)
        default_query = query == DEFAULT_GOOGLE_ADS_QUERY.strip()
        version = str(dlt_config.get("api_version") or GOOGLE_ADS_API_VERSION).strip()
        developer_token = config["developer_token"]
        login_customer_id = _google_ads_digits(config.get("login_customer_id", ""))
        url = f"{GOOGLE_ADS_API_HOST}/{version}/customers/{customer_id}/googleAds:searchStream"
        report_hints: dict = {"name": "report"}
        if default_query:
            report_hints["primary_key"] = ("campaign_id", "segments_date")
            report_hints["write_disposition"] = "merge"
        # Empty unless execute will merge this custom query. The direct resource
        # probe still sends a keyless custom query; that failure belongs to execute.
        key_columns = _custom_google_ads_key_columns(dlt_config)

        @dlt.resource(**report_hints)
        def _report():
            # Minted inside the resource, never in the builder: `build_source`
            # stays offline so a source can be constructed without credentials.
            token = _google_ads_access_token(config)
            session = build_guarded_session()  # SSRF guard, as everywhere else
            headers = {
                "Authorization": f"Bearer {token}",
                "developer-token": developer_token,
            }
            if login_customer_id:
                # Only when the OAuth credentials belong to a manager (MCC)
                # account rather than the target account itself.
                headers["login-customer-id"] = login_customer_id

            response = session.post(url, json={"query": query}, headers=headers, timeout=120)
            if response.status_code >= 400:
                # Google explains itself well here and the likely causes are all
                # user-fixable (unapproved developer token, wrong customer id,
                # a sunset API version), so its own message beats ours.
                raise DltRunnerError(
                    f"Google Ads rejected the report request ({response.status_code}) "
                    f"for customer {customer_id} on API {version}: {response.text[:400]}"
                )
            rows = _google_ads_rows(response.json())
            _refuse_a_google_ads_row_missing_its_key(rows, key_columns)
            if rows:
                yield rows

        @dlt.source(name="google_ads")
        def _google_ads_source():
            return [_report()]

        return _google_ads_source()

    def _build_servicenow_source(self, config: dict, dlt_config: dict):
        return _servicenow_source(
            config,
            table=dlt_config.get("table"),
            page_size=dlt_config.get("page_size", 10_000),
        )

    def _build_sharepoint_source(self, config: dict, dlt_config: dict):
        return _sharepoint_source(
            config,
            mode=dlt_config.get("mode"),
            list_title=dlt_config.get("list_title"),
            folder_path=dlt_config.get("folder_path"),
            file_type=dlt_config.get("file_type"),
            table_name=dlt_config.get("table_name"),
            library=dlt_config.get("library"),
            sheet_name=dlt_config.get("sheet_name"),
        )

    def _build_kafka_source(self, config: dict, dlt_config: dict):
        """Build a Kafka source that actually consumes (core#551).

        This used to do ``from kafka import kafka_consumer`` — the name of the
        **dlt verified source** created by ``dlt init kafka``, not of
        ``kafka-python`` (which exports ``KafkaConsumer``). Neither shipped, so
        the import always raised and every Kafka upload failed at run time,
        telling the user to run ``dlt init`` on a server they do not operate.
        ``kafka-python`` is now a dependency and this consumes directly.

        Two decisions worth stating, because neither has an obviously right
        answer:

        **Bounding.** A consumer iterates forever; a batch pipeline must stop.
        ``consumer_timeout_ms`` ends iteration after a quiet interval, so a run
        drains what is there and finishes. Configurable, because "quiet" means
        something different on a busy topic than on an hourly one.

        **Offsets.** A blank ``group_id`` uses ``datanika-consumer`` (core#1607).
        That default is the offset promise — successive runs resume rather than
        re-read — so offsets are committed (``enable_auto_commit``). The form
        does not refuse a blank. The honest cost: a crash between
        commit and load loses that window. Every message therefore carries its
        ``_kafka_partition``/``_kafka_offset``, declared as the resource primary
        key — with a ``merge`` write disposition that makes re-reads idempotent,
        so an operator who wants at-least-once can have it by turning
        auto-commit off and letting the key deduplicate.

        **Authentication (core#1054).** This consumer took no security kwargs at
        all until then, so it could address only a broker that lets anyone in —
        and no managed Kafka does. Confluent Cloud, Redpanda Serverless, Aiven
        and Upstash are SASL over TLS on their free tiers, which made "we ship a
        Kafka connector" true of a code path no customer could reach.
        ``_kafka_security_kwargs`` reads the credential off the **connection**,
        and states why it refuses to read one out of ``dlt_config``. An
        unauthenticated broker is unaffected: with no security fields set that
        helper returns ``{}`` and the call below is what it always was.

        **One consumer for every topic (core#1408).** This used to create one
        ``KafkaConsumer`` per topic, all in the same group, each inside its own
        resource. dlt runs resources on one thread, so the second consumer's join
        started a rebalance that the first consumer could only complete by
        polling, and it could not poll while the thread waited in the second
        consumer's poll. The second topic's iterator hit its idle timeout with no
        partition assigned, and a two-topic upload loaded one topic per run while
        reporting `success`. Now one consumer subscribes to every topic, and one
        deselected resource forks its pages into **the same per-topic resources as
        before**: a table per topic, the resource names that ``merge_config`` and
        existing pipeline schemas are keyed by, and the same hints.
        """
        bootstrap_servers = config.get("bootstrap_servers", "")
        topics = _kafka_topics(dlt_config.get("topics") or config.get("topics", []))
        group_id = config.get("group_id", "datanika-consumer")
        if not bootstrap_servers:
            raise DltRunnerError("Kafka source requires 'bootstrap_servers'")
        if not topics:
            raise DltRunnerError("Kafka source requires 'topics'")

        try:
            from kafka import KafkaConsumer
        except ImportError:  # pragma: no cover - kafka-python is a dependency
            raise DltRunnerError(
                "Kafka support is missing from this build — kafka-python is not installed. "
                "This is a packaging fault, not a configuration one."
            ) from None

        servers = [s.strip() for s in str(bootstrap_servers).split(",") if s.strip()]
        idle_timeout_ms = int(dlt_config.get("idle_timeout_ms", DEFAULT_KAFKA_IDLE_TIMEOUT_MS))
        auto_offset_reset = dlt_config.get("start_from", "earliest")
        auto_commit = bool(dlt_config.get("enable_auto_commit", True))
        security = _kafka_security_kwargs(config, dlt_config)
        # Imported here so this module and kafka_registry do not import each other
        # at load time. No registry URL returns ``_kafka_record`` unchanged.
        from datanika.services.kafka_registry import kafka_value_decoder

        decode = kafka_value_decoder(config, dlt_config)

        @dlt.resource(name="_kafka_consumer", selected=False)
        def _messages():
            consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=servers,
                group_id=group_id,
                auto_offset_reset=auto_offset_reset,
                enable_auto_commit=auto_commit,
                consumer_timeout_ms=idle_timeout_ms,
                # Splatted rather than named: an empty dict is the
                # unauthenticated broker this builder already supported, so
                # the PLAINTEXT path is byte-for-byte what it was.
                **security,
            )
            commit_on_close = True
            try:
                yield from _kafka_pages(consumer, topics, group_id, decode)
            except DltRunnerError:
                # Refused before anything was consumed: commit nothing, so the
                # next run reads the same messages.
                commit_on_close = False
                raise
            finally:
                consumer.close(autocommit=commit_on_close)

        def _topic_resource(topic: str):
            @dlt.transformer(
                name=topic,
                data_from=_messages,
                primary_key=("_kafka_partition", "_kafka_offset"),
                # Typed explicitly so the destination schema does not depend on
                # what happened to arrive: dlt only materialises a column it saw
                # data for, so a batch where no message carried a key would
                # silently produce a table without `_kafka_key`, and the next
                # batch would add it. Provenance columns should be present
                # whether or not this particular window used them.
                columns={
                    "_kafka_topic": {"data_type": "text"},
                    "_kafka_partition": {"data_type": "bigint"},
                    "_kafka_offset": {"data_type": "bigint"},
                    "_kafka_timestamp": {"data_type": "bigint"},
                    "_kafka_key": {"data_type": "text"},
                },
            )
            def _only_this_topic(page: list[dict]):
                rows = [row for row in page if row["_kafka_topic"] == topic]
                if rows:
                    yield rows

            return _only_this_topic

        @dlt.source(name="kafka")
        def _kafka_source():
            # One resource per topic, so each lands in its own table rather
            # than being fused into one by message shape. They share the one
            # consumer above.
            return [_messages, *(_topic_resource(topic) for topic in dict.fromkeys(topics))]

        return _kafka_source()

    @classmethod
    def _rest_api_fallback(
        cls,
        base_url: str,
        auth: dict | None,
        resources: list,
        *,
        paginator: dict | None,
        headers: dict | None = None,
    ):
        """Generic REST API source used when a verified source module is not installed.

        Despite the name this is **the** production path for all ten SaaS
        connectors — none of the verified dlt source modules are installed in
        the image (the Dockerfile is deliberate about it, to avoid dependency
        conflicts), so the ``except ImportError`` branch is what runs.

        It is deliberately a thin alias over :meth:`_rest_api_from_parts` rather
        than a second client builder. The two used to differ in one line — this
        one omitted the pinning session — and the divergence was invisible at
        every call site, so a connector could pick the unguarded path by
        accident. ``salesforce`` did, and its ``instance_url`` is free-form user
        input, which made core#405's DNS-rebinding TOCTOU reachable on the very
        path core#405 was written to close. One builder means the wrong choice
        is no longer available; ``tests/test_security/
        test_egress_saas_fallback_pinning.py`` fails any new call site that
        reaches for ``rest_api_source`` directly.

        ``paginator`` is **keyword-only and has no default** on purpose
        (core#823). It used to be absent entirely, so every SaaS connector
        loaded page one and stopped — silently, on a green run. A default of
        ``None`` would reinstate exactly that failure for the next connector
        somebody adds; with no default, forgetting it is a ``TypeError`` at
        build time instead of five missing customers in a warehouse.
        """
        # core#1336. Every run re-fetches the account, so `append` stored every record again on
        # each run. `replace` as a resource default leaves each record once, and a resource that
        # declares its own disposition keeps it.
        return cls._rest_api_from_parts(
            base_url,
            resources,
            auth=auth,
            headers=headers,
            paginator=paginator,
            resource_defaults={"write_disposition": FULL_FETCH_WRITE_DISPOSITION},
        )

    def build_pipeline(
        self,
        pipeline_id: int,
        destination_type: str,
        destination_config: dict,
        dataset_name: str | None = None,
        run_id: int | None = None,
        pipeline_name: str | None = None,
    ):
        """Create a dlt.Pipeline with the given destination.

        When ``run_id`` is provided, pipeline name includes it to avoid
        cross-run state pollution.  ``pipelines_dir`` isolates working files.

        ``pipeline_name`` wins over both (core#1404). An incremental upload passes the name its runs
        share, because dlt restores a cursor from the destination by that name; see
        ``datanika.services.incremental_identity``.
        """
        destination = self.build_destination(destination_type, destination_config)
        name = f"pipeline_{pipeline_id}"
        if run_id is not None:
            name = f"{name}_run_{run_id}"
        if pipeline_name is not None:
            name = pipeline_name
        kwargs: dict = {
            "pipeline_name": name,
            "destination": destination,
        }
        if self._pipelines_dir:
            kwargs["pipelines_dir"] = self._pipelines_dir
        if dataset_name is not None:
            kwargs["dataset_name"] = dataset_name
        return dlt.pipeline(**kwargs)

    def cleanup_pipeline(self, pipeline_id: int, run_id: int | None = None) -> None:
        """Remove dlt working directory for a pipeline run."""
        if not self._pipelines_dir:
            return
        name = f"pipeline_{pipeline_id}"
        if run_id is not None:
            name = f"{name}_run_{run_id}"
        pipeline_dir = os.path.join(self._pipelines_dir, name)
        if os.path.isdir(pipeline_dir):
            shutil.rmtree(pipeline_dir, ignore_errors=True)
            logger.info("Cleaned up dlt pipeline dir: %s", pipeline_dir)

    def execute(
        self,
        pipeline_id: int,
        source_type: str,
        source_config: dict,
        destination_type: str,
        destination_config: dict,
        dlt_config: dict,
        batch_size: int | None = None,
        dataset_name: str | None = None,
        run_id: int | None = None,
        pipeline_name: str | None = None,
        cancel_check: Callable[[], bool] | None = None,
    ) -> dict:
        """Execute a dlt pipeline.

        Extracts batch_size from dlt_config if not passed explicitly.
        Filters INTERNAL_CONFIG_KEYS before passing to pipeline.run().

        Returns {"rows_loaded": int, "load_info": LoadInfo}.
        """
        if batch_size is None:
            batch_size = dlt_config.get("batch_size", DEFAULT_BATCH_SIZE)

        pipeline = self.build_pipeline(
            pipeline_id,
            destination_type,
            destination_config,
            dataset_name=dataset_name,
            run_id=run_id,
            pipeline_name=pipeline_name,
        )
        source = self.build_source(source_type, source_config, dlt_config, batch_size=batch_size)
        # core#1400. Before any hint is applied and before pipeline.run, so a custom Google Ads
        # query with no merge_config.report.primary_key never reaches the token exchange.
        custom_ads_key = _enforced_google_ads_report_key(source_type, dlt_config)

        # Apply row-level filters. SQL sources in single_table mode (E10)
        # have already pushed filters to the DB via query_adapter_callback
        # in build_source — don't re-apply them in memory.
        filters_cfg = dlt_config.get("filters")
        pushed_down = source_type in self.SUPPORTED_SOURCE_TYPES and (
            dlt_config.get("mode", "full_database") == "single_table"
        )
        if filters_cfg and not pushed_down:
            for f in filters_cfg:
                filter_fn = FILTER_OPS[f["op"]](f["column"], f["value"])
                source.add_filter(filter_fn)

        # Apply per-table merge hints for full_database mode.
        # ``write_disposition`` is read off the run kwargs, not via ``dlt_config.get``:
        # that key is forwarded to ``pipeline.run`` and must stay out of INTERNAL_CONFIG_KEYS.
        merge_config = dlt_config.get("merge_config")
        run_kwargs = {k: v for k, v in dlt_config.items() if k not in INTERNAL_CONFIG_KEYS}
        chosen_disposition = run_kwargs.get("write_disposition")
        # When merge_config is used, write_disposition/primary_key are applied per-resource
        if merge_config:
            run_kwargs.pop("write_disposition", None)
            run_kwargs.pop("primary_key", None)
        sql_merge = source_type in self.SUPPORTED_SOURCE_TYPES and chosen_disposition == "merge"
        merge_disposition = _merge_disposition(dlt_config.get("merge_strategy"))
        if merge_config and dlt_config.get("mode", "full_database") == "full_database":
            # A file builder returns one DltResource (core#1738). sql_database returns a source.
            for resource_name, resource in _resources_of(source):
                if resource_name in merge_config:
                    entry = merge_config[resource_name]
                    hints: dict = {
                        "write_disposition": merge_disposition if sql_merge else "merge",
                    }
                    primary_key = entry.get("primary_key")
                    if primary_key:
                        hints["primary_key"] = primary_key
                    merge_key = entry.get("merge_key")
                    if merge_key:
                        hints["merge_key"] = merge_key
                    resource.apply_hints(**hints)
                else:
                    resource.apply_hints(write_disposition="append")
        elif sql_merge:
            run_kwargs["write_disposition"] = merge_disposition
            merge_key = dlt_config.get("merge_key")
            if merge_key:
                # single_table builds a resource (`sql_table`). full_database builds a source.
                resources = getattr(source, "resources", None)
                targets = resources.values() if resources is not None else (source,)
                for resource in targets:
                    resource.apply_hints(merge_key=merge_key)
        # core#1336. Until the form stopped storing it, every structured upload saved the SQL
        # block's hidden default, `append`, including sources that never render that block. Passed
        # at run level it overrode every resource, so each re-run landed every record again. For
        # those sources the stored pair is the form's default, not a choice. It is not forwarded,
        # and what the builder or the resource declares applies. A disposition stored without the
        # form's `mode` key came from raw JSON or the API, and is still forwarded.
        if source_type in FORM_HIDES_WRITE_DISPOSITION and is_serialized_form_default(dlt_config):
            run_kwargs.pop("write_disposition", None)
        if custom_ads_key is not None:
            # mode does not waive the key, and a run-level disposition or top-level primary_key
            # would override the resource hint (core#1336).
            source.resources["report"].apply_hints(
                write_disposition="merge",
                primary_key=custom_ads_key,
            )
            run_kwargs.pop("write_disposition", None)
            run_kwargs.pop("primary_key", None)
        # core#1439. Last, so it sees every hint applied above — a merge_config primary key is set
        # here, not in `build_source`, and it is as much a sorting key as a reflected one.
        refuse_a_nullable_key(source, destination_type)
        # SPEC_RUN_CANCELLATION §7 2b. Inside this call, between chunks: a stop
        # requested on the run row ends further reads. The chunk already yielded
        # is loaded. This is not the pre-flight check in ``skip_if_cancelled``.
        stop_further_chunks(source, cancel_check)
        load_info = pipeline.run(source, **run_kwargs)
        rows_loaded = _extract_rows_loaded(pipeline)

        return {
            "rows_loaded": rows_loaded,
            "load_info": load_info,
        }
