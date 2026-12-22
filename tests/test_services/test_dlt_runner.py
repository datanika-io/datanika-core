"""TDD tests for DltRunnerService — dlt pipeline/source/destination factory."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from datanika.services.dlt_runner import (
    DEFAULT_BATCH_SIZE,
    INTERNAL_CONFIG_KEYS,
    KAFKA_SECURITY_KEYS,
    DltRunnerError,
    DltRunnerService,
    _extract_rows_loaded,
    _kafka_security_kwargs,
)
from datanika.services.egress_guard import EgressValidationError
from datanika.services.egress_guard import validate_egress_host as _real_validate_egress_host


def a_source_stub(name: str = "source"):
    """A stand-in for what ``sql_database`` returns.

    It has to carry ``resources``: since core#1445 ``build_source`` reads them to refuse a
    selection that resolved no table, so a bare string sentinel is no longer a source. Each
    resource has to answer ``compute_table_schema`` and ``apply_hints`` too, because core#1439
    reads a SQLite source's reflected key off them. A stub that cannot stand in for the real
    object is a stub that hides exactly those changes — this one has now hidden two.
    """
    resource = SimpleNamespace(
        name=name,
        compute_table_schema=lambda: {"columns": {}},
        apply_hints=lambda **_kw: None,
    )
    return SimpleNamespace(name=name, resources={name: resource})


@pytest.fixture
def svc():
    return DltRunnerService()


@pytest.fixture(autouse=True)
def _stub_egress_guard():
    """Stub the SSRF egress guard (core#338) for source-construction tests.

    Since #338, ``_rest_api_from_parts`` and ``_rest_api_fallback`` call
    ``validate_egress_host`` as their first statement, which resolves the
    base_url host via real DNS. The generic REST/OpenAPI/SaaS tests below hand
    those functions fake or live hostnames, so we no-op the guard here to keep
    them deterministic and offline. The guard's real behaviour is covered by
    ``tests/test_security/test_egress_guard.py`` and by ``TestEgressGuardWiring``
    (which restores the real function). Yields the mock so wiring tests can
    assert it was invoked.
    """
    with patch("datanika.services.dlt_runner.validate_egress_host") as mock_guard:
        yield mock_guard


def _make_mock_pipeline(row_counts: dict | None = None):
    """Build a mock pipeline with last_trace.last_normalize_info.row_counts."""
    mock = MagicMock()
    if row_counts is None:
        mock.last_trace = None
    else:
        mock.last_trace.last_normalize_info.row_counts = row_counts
    return mock


def _setup_pipeline_row_counts(mock_pipeline, row_counts: dict):
    """Configure a mock pipeline's last_trace to return given row_counts."""
    mock_pipeline.last_trace.last_normalize_info.row_counts = row_counts


# ---------------------------------------------------------------------------
# _extract_rows_loaded
# ---------------------------------------------------------------------------
class TestExtractRowsLoaded:
    def test_no_trace(self):
        """core#1170 AC3: this asserted ``== 0`` and that WAS the defect.

        No trace means we did not measure. Zero means we measured nothing. The schema
        distinguishes them (``rows_loaded`` is ``Mapped[int | None]``) and this test
        used to require the code to erase the distinction.

        ``test_empty_row_counts`` below still requires ``== 0`` and is what stops this
        change from becoming the mirror-image conflation."""
        pipeline = _make_mock_pipeline(None)
        assert _extract_rows_loaded(pipeline) is None

    def test_single_table(self):
        pipeline = _make_mock_pipeline({"users": 100})
        assert _extract_rows_loaded(pipeline) == 100

    def test_multiple_tables(self):
        pipeline = _make_mock_pipeline({"users": 100, "orders": 200, "items": 50})
        assert _extract_rows_loaded(pipeline) == 350

    def test_excludes_dlt_internal_tables(self):
        pipeline = _make_mock_pipeline(
            {
                "users": 100,
                "_dlt_loads": 1,
                "_dlt_version": 1,
            }
        )
        assert _extract_rows_loaded(pipeline) == 100

    def test_empty_row_counts(self):
        """🚨 Deliberately UNCHANGED at ``== 0`` (core#1170 AC3).

        A load that ran and produced nothing is a **measured** zero. This is the test
        that keeps the two `is None` corrections above from being satisfied by a
        function that returns ``None`` for everything."""
        pipeline = _make_mock_pipeline({})
        assert _extract_rows_loaded(pipeline) == 0

    def test_no_normalize_info(self):
        """core#1170 AC3 — same correction as ``test_no_trace``: unknown, not zero."""
        pipeline = MagicMock()
        pipeline.last_trace.last_normalize_info = None
        assert _extract_rows_loaded(pipeline) is None


# ---------------------------------------------------------------------------
# _to_dlt_credentials
# ---------------------------------------------------------------------------
class TestToDltCredentials:
    """Regression: dlt requires drivername + username, our config stores user."""

    def test_postgres_adds_drivername(self, svc):
        creds = svc._to_dlt_credentials(
            "postgres", {"host": "h", "port": 5432, "user": "u", "password": "p", "database": "db"}
        )
        assert creds["drivername"] == "postgresql"

    def test_mysql_adds_drivername(self, svc):
        creds = svc._to_dlt_credentials(
            "mysql", {"host": "h", "port": 3306, "user": "u", "database": "db"}
        )
        assert creds["drivername"] == "mysql+pymysql"

    def test_mssql_adds_drivername(self, svc):
        creds = svc._to_dlt_credentials(
            "mssql", {"host": "h", "port": 1433, "user": "u", "database": "db"}
        )
        assert creds["drivername"] == "mssql+pymssql"

    def test_sqlite_adds_drivername(self, svc):
        creds = svc._to_dlt_credentials("sqlite", {"path": "/data/my.db"})
        assert creds["drivername"] == "sqlite"
        assert creds["database"] == "/data/my.db"

    def test_the_source_driver_map_names_only_source_types(self):
        """core#1456. Repointed: this test used to assert that Redshift got
        `redshift+redshift_connector`, which pinned the defect. Redshift is not a source type
        (core#845), so that entry reached only the DESTINATION, whose DSN psycopg2 then
        refused. A SQLAlchemy dialect for a type nothing reads as a source has nowhere correct
        to go.
        """
        from datanika.services.dlt_runner import SOURCE_DRIVERNAME_MAP

        extra = set(SOURCE_DRIVERNAME_MAP) - DltRunnerService.SUPPORTED_SOURCE_TYPES
        assert not extra, f"source driver names for types that are not sources: {extra}"

    def test_renames_user_to_username(self, svc):
        creds = svc._to_dlt_credentials(
            "postgres", {"host": "h", "user": "myuser", "database": "db"}
        )
        assert creds["username"] == "myuser"
        assert "user" not in creds

    def test_preserves_existing_username(self, svc):
        creds = svc._to_dlt_credentials(
            "postgres", {"host": "h", "username": "myuser", "database": "db"}
        )
        assert creds["username"] == "myuser"

    def test_preserves_other_fields(self, svc):
        creds = svc._to_dlt_credentials(
            "postgres",
            {"host": "h", "port": 5432, "password": "s", "database": "db", "schema": "public"},
        )
        assert creds["host"] == "h"
        assert creds["port"] == 5432
        assert creds["password"] == "s"
        assert creds["database"] == "db"
        assert creds["schema"] == "public"

    def test_non_credential_keys_are_not_sent_as_credentials(self, svc):
        """This used to assert *"bigquery credentials pass through unchanged"*.

        That was the bug written down as the contract (core#565): passing the
        stored config straight through is why dlt never saw a credential it
        recognised and BigQuery could not complete a run. `dataset` describes
        where to write, not how to authenticate, and dlt rejects fields it does
        not know.
        """
        creds = svc._to_dlt_credentials("bigquery", {"project": "proj", "dataset": "ds"})

        assert "dataset" not in creds
        assert creds["project"] == "proj"

    def test_snowflake_account_becomes_the_host(self, svc):
        """`SnowflakeCredentials` has no `account` — the identifier is its host."""
        creds = svc._to_dlt_credentials("snowflake", {"account": "xy1.us-east-1"})

        assert creds["host"] == "xy1.us-east-1"
        assert "account" not in creds

    def test_snowflake_renames_user_to_username(self, svc):
        creds = svc._to_dlt_credentials(
            "snowflake", {"account": "a", "user": "u", "database": "db"}
        )
        assert creds["username"] == "u"
        assert "user" not in creds


# ---------------------------------------------------------------------------
# DltRunnerError
# ---------------------------------------------------------------------------
class TestDltRunnerError:
    def test_is_value_error_subclass(self):
        assert issubclass(DltRunnerError, ValueError)

    def test_message_preserved(self):
        err = DltRunnerError("bad type")
        assert str(err) == "bad type"


# ---------------------------------------------------------------------------
# build_destination
# ---------------------------------------------------------------------------
class TestBuildDestination:
    @patch("datanika.services.dlt_runner.dlt")
    def test_postgres_returns_destination(self, mock_dlt, svc):
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        result = svc.build_destination("postgres", {"host": "localhost"})
        call_creds = mock_dlt.destinations.postgres.call_args[1]["credentials"]
        # core#1456: a destination receives no source driver name; dlt's credential class
        # declares its own. That the resulting DSN parses is asserted, unmocked, in
        # test_destination_credential_contract.py.
        assert "drivername" not in call_creds
        assert call_creds["host"] == "localhost"
        assert result == "pg_dest"

    # 🚨 THESE TWO TESTS USED TO ASSERT THAT MySQL AND SQLite DESTINATIONS
    # WORKED, AND THEY COULD NOT HAVE FAILED. `@patch(...dlt_runner.dlt)`
    # replaces the whole module with a MagicMock, so `mock_dlt.destinations.mysql`
    # exists because it was *asked for* — a MagicMock materialises any attribute.
    # `build_destination` is an unconditional `getattr(dlt.destinations, type)`,
    # so the one thing that was broken (the attribute not existing) is precisely
    # the thing the mock supplies.
    #
    # That is how core#865 survived for the life of the entry: `mysql` was in
    # the set, the set was checked, the test was green, and no row had ever
    # landed. Same family as the MagicMock paginator detector that matched all
    # 17 vendors — a checker with one possible answer.
    #
    # 🔑 **A mocked `dlt` cannot answer whether a dlt destination exists.**
    # Only `hasattr(dlt.destinations, t)` on the REAL module can, and that check
    # now lives — unmocked, with a control that must not resolve — in
    # `tests/test_connector_type_contracts.py` and
    # `tests/test_services/test_mysql_after_dbt_mysql_removal.py`.
    def test_mysql_is_refused_as_a_destination(self, svc):
        """core#862/core#865: withdrawn, and refused before any dlt call."""
        with pytest.raises(DltRunnerError, match="Unsupported destination type: mysql"):
            svc.build_destination("mysql", {"host": "localhost"})

    @patch("datanika.services.dlt_runner.dlt")
    def test_mssql_returns_destination(self, mock_dlt, svc):
        """Repointed for core#1379. This used to assert `drivername == "mssql+pymssql"` reached the
        DESTINATION -- the source path's SQLAlchemy dialect, which dlt's destination never used.
        The invariant is that the destination is built with the FreeTDS credentials the image can
        actually load through."""
        factory = MagicMock(return_value="mssql_dest")
        with patch.dict("datanika.services.dlt_runner.FREETDS_DESTINATIONS", {"mssql": factory}):
            result = svc.build_destination("mssql", {"host": "localhost"})
        call_creds = factory.call_args[1]["credentials"]
        assert call_creds["driver"] == "FreeTDS"
        assert call_creds["query"]["encryption"] == "require"
        assert "drivername" not in call_creds
        assert result == "mssql_dest"

    def test_sqlite_is_refused_as_a_destination(self, svc):
        """Identical defect, identical fix — see the note above."""
        with pytest.raises(DltRunnerError, match="Unsupported destination type: sqlite"):
            svc.build_destination("sqlite", {"path": "db.sqlite"})

    def test_the_refusal_is_not_vacuous(self, svc):
        """Control: a type that IS supported must still build.

        Without this, the two refusals above are satisfied by `build_destination`
        being broken for everything — which is exactly the failure mode the
        mocked tests they replace had, pointing the other way.
        """
        assert svc.build_destination("duckdb", {"path": "x.duckdb"}) is not None

    def test_unsupported_type_raises(self, svc):
        with pytest.raises(DltRunnerError, match="Unsupported destination type"):
            svc.build_destination("oracle", {})

    @patch("datanika.services.dlt_runner.dlt")
    def test_bigquery_returns_destination(self, mock_dlt, svc):
        mock_dlt.destinations.bigquery.return_value = "bq_dest"
        result = svc.build_destination("bigquery", {"project": "my-proj"})
        mock_dlt.destinations.bigquery.assert_called_once_with(credentials={"project": "my-proj"})
        assert result == "bq_dest"

    @patch("datanika.services.dlt_runner.dlt")
    def test_snowflake_returns_destination(self, mock_dlt, svc):
        mock_dlt.destinations.snowflake.return_value = "sf_dest"
        result = svc.build_destination("snowflake", {"account": "abc", "user": "u"})
        call_creds = mock_dlt.destinations.snowflake.call_args[1]["credentials"]
        assert call_creds["username"] == "u"
        assert "user" not in call_creds
        assert result == "sf_dest"

    @patch("datanika.services.dlt_runner.dlt")
    def test_redshift_returns_destination(self, mock_dlt, svc):
        mock_dlt.destinations.redshift.return_value = "rs_dest"
        result = svc.build_destination("redshift", {"host": "rs-host"})
        call_creds = mock_dlt.destinations.redshift.call_args[1]["credentials"]
        # core#1456: this asserted `redshift+redshift_connector`, the value that made every
        # Redshift load's DSN unparseable. Repointed at the invariant.
        assert "drivername" not in call_creds
        assert result == "rs_dest"


# ---------------------------------------------------------------------------
# build_source
# ---------------------------------------------------------------------------
class TestBuildSource:
    @patch("datanika.services.dlt_runner.sql_database")
    def test_postgres_source(self, mock_sql_db, svc):
        mock_sql_db.return_value = a_source_stub("pg_source")
        result = svc.build_source("postgres", {"host": "localhost"}, {})
        mock_sql_db.assert_called_once()
        assert result is mock_sql_db.return_value

    @patch("datanika.services.dlt_runner.sql_database")
    def test_mysql_source(self, mock_sql_db, svc):
        mock_sql_db.return_value = a_source_stub("mysql_source")
        result = svc.build_source("mysql", {"host": "localhost"}, {})
        assert result is mock_sql_db.return_value

    @patch("datanika.services.dlt_runner.sql_database")
    def test_mssql_source(self, mock_sql_db, svc):
        mock_sql_db.return_value = a_source_stub("mssql_source")
        result = svc.build_source("mssql", {"host": "localhost"}, {})
        assert result is mock_sql_db.return_value

    @patch("datanika.services.dlt_runner.sql_database")
    def test_sqlite_source(self, mock_sql_db, svc, tmp_path):
        # A file that exists: since core#1401 a missing one is refused before sql_database is
        # called (tests/test_services/test_local_file_source_needs_its_file.py).
        path = tmp_path / "db.sqlite"
        path.touch()
        mock_sql_db.return_value = a_source_stub("sqlite_source")
        result = svc.build_source("sqlite", {"path": str(path)}, {})
        assert result is mock_sql_db.return_value

    def test_unsupported_type_raises(self, svc):
        with pytest.raises(DltRunnerError, match="Unsupported source type"):
            svc.build_source("teradata", {}, {})

    def test_bigquery_not_valid_as_source(self, svc):
        with pytest.raises(DltRunnerError, match="Unsupported source type"):
            svc.build_source("bigquery", {}, {})

    def test_snowflake_not_valid_as_source(self, svc):
        with pytest.raises(DltRunnerError, match="Unsupported source type"):
            svc.build_source("snowflake", {}, {})

    def test_redshift_not_valid_as_source(self, svc):
        with pytest.raises(DltRunnerError, match="Unsupported source type"):
            svc.build_source("redshift", {}, {})

    @patch("datanika.services.dlt_runner.sql_database")
    def test_passes_chunk_size(self, mock_sql_db, svc):
        svc.build_source("postgres", {"host": "localhost"}, {}, batch_size=5000)
        kwargs = mock_sql_db.call_args
        assert kwargs[1]["chunk_size"] == 5000

    def test_csv_not_in_sql_source_types(self, svc):
        """csv should route to file source, not SQL — test via unsupported SQL error."""
        assert "csv" not in svc.SUPPORTED_SOURCE_TYPES

    def test_s3_not_in_sql_source_types(self, svc):
        assert "s3" not in svc.SUPPORTED_SOURCE_TYPES


# ---------------------------------------------------------------------------
# build_source — file types (Step 25)
# ---------------------------------------------------------------------------
def _fake_lister():
    """A real (empty) dlt resource standing in for `filesystem()`.

    These tests assert *the kwargs we hand dlt*, which is still worth pinning —
    but the mock can no longer return a bare string, because `build_source` now
    pipes the lister into a format reader (core#492). A string isn't pipeable,
    and `result == "csv_src"` was never evidence of anything anyway: it asserted
    the mock's own return value. Contents are covered for real, against real
    files and a real DuckDB, in `test_dlt_file_sources.py`.
    """
    import dlt

    # Must yield at least one item: `_build_file_source` now peeks the lister
    # and refuses to build a source that matches nothing (core#493), so an
    # empty stand-in would fail every test here for the wrong reason.
    return dlt.resource(lambda: iter([{"file_name": "customers.csv"}]), name="filesystem")


class TestBuildFileSource:
    @patch("datanika.services.dlt_runner.filesystem")
    def test_csv_source_uses_filesystem(self, mock_fs, svc):
        mock_fs.return_value = _fake_lister()
        svc.build_source("csv", {}, {"bucket_url": "/data"})
        mock_fs.assert_called_once()
        kwargs = mock_fs.call_args[1]
        assert kwargs["bucket_url"] == "/data"
        assert kwargs["file_glob"] == "*.csv"

    @patch("datanika.services.dlt_runner.filesystem")
    def test_json_source_default_glob(self, mock_fs, svc):
        mock_fs.return_value = _fake_lister()
        svc.build_source("json", {}, {"bucket_url": "/data"})
        kwargs = mock_fs.call_args[1]
        assert kwargs["file_glob"] == "*.json"

    @patch("datanika.services.dlt_runner.filesystem")
    def test_parquet_source_default_glob(self, mock_fs, svc):
        mock_fs.return_value = _fake_lister()
        svc.build_source("parquet", {}, {"bucket_url": "/data"})
        kwargs = mock_fs.call_args[1]
        assert kwargs["file_glob"] == "*.parquet"

    @patch("datanika.services.s3_arrow.S3FileSystem")
    @patch("datanika.services.dlt_runner.filesystem")
    def test_s3_source_passes_credentials(self, mock_fs, arrow, svc):
        mock_fs.return_value = _fake_lister()
        config = {
            "aws_access_key_id": "AKID",
            "aws_secret_access_key": "secret",
            "region_name": "us-east-1",
            "bucket_url": "s3://my-bucket",
        }
        # A format is required now: `s3` + the default `*` glob names no format,
        # and guessing one is how core#492 happened. See
        # TestUnreadableFormatsRefuseInsteadOfGuessing.
        svc.build_source("s3", config, {"file_glob": "*.csv"})
        kwargs = mock_fs.call_args[1]
        assert kwargs["bucket_url"] == "s3://my-bucket"
        assert kwargs["file_glob"] == "*.csv"
        # A dict here is what makes dlt import s3fs. The keys have to reach Arrow.
        arrow.assert_called_once_with(access_key="AKID", secret_key="secret", region="us-east-1")
        assert kwargs["credentials"].fs is arrow.return_value

    @patch("datanika.services.dlt_runner.filesystem")
    def test_custom_file_glob_overrides_default(self, mock_fs, svc):
        mock_fs.return_value = _fake_lister()
        svc.build_source("csv", {}, {"bucket_url": "/data", "file_glob": "reports_*.csv"})
        kwargs = mock_fs.call_args[1]
        assert kwargs["file_glob"] == "reports_*.csv"

    def test_missing_bucket_url_raises(self, svc):
        with pytest.raises(DltRunnerError, match="bucket_url"):
            svc.build_source("csv", {}, {})

    def test_file_type_not_valid_as_destination(self, svc):
        for t in ("csv", "json", "parquet", "s3"):
            with pytest.raises(DltRunnerError, match="Unsupported destination type"):
                svc.build_destination(t, {})

    @patch("datanika.services.dlt_runner.filesystem")
    def test_bucket_url_from_config(self, mock_fs, svc):
        """bucket_url can come from connection config instead of dlt_config."""
        mock_fs.return_value = _fake_lister()
        svc.build_source("csv", {"bucket_url": "/from/config"}, {})
        kwargs = mock_fs.call_args[1]
        assert kwargs["bucket_url"] == "/from/config"

    @patch("datanika.services.dlt_runner.filesystem")
    @patch("datanika.services.dlt_runner.dlt")
    def test_execute_with_file_source(self, mock_dlt, mock_fs, svc):
        mock_pipeline = MagicMock()
        _setup_pipeline_row_counts(mock_pipeline, {"data": 50})
        load_info = MagicMock()
        mock_pipeline.run.return_value = load_info
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        # A MagicMock iterates empty, which now reads as "matched no files"
        # and refuses to build the source (core#493).
        mock_fs.return_value = _fake_lister()

        result = svc.execute(
            pipeline_id=1,
            source_type="csv",
            source_config={"bucket_url": "/data"},
            destination_type="postgres",
            destination_config={"host": "h"},
            dlt_config={"write_disposition": "append"},
        )
        assert result["rows_loaded"] == 50
        mock_fs.assert_called_once()


# ---------------------------------------------------------------------------
# build_source — REST API (Step 24)
# ---------------------------------------------------------------------------
class TestBuildRestApiSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_rest_api_source_calls_rest_api_source(self, mock_rest, svc):
        mock_rest.return_value = "rest_src"
        result = svc.build_source(
            "rest_api",
            {"base_url": "https://api.example.com"},
            {"resources": [{"name": "users", "endpoint": {"path": "/users"}}]},
        )
        mock_rest.assert_called_once()
        assert result == "rest_src"

    def test_rest_api_requires_base_url(self, svc):
        with pytest.raises(DltRunnerError, match="base_url"):
            svc.build_source("rest_api", {}, {"resources": [{"name": "x"}]})

    def test_rest_api_requires_resources(self, svc):
        with pytest.raises(DltRunnerError, match="resources"):
            svc.build_source("rest_api", {"base_url": "https://api.test.com"}, {})

    def test_rest_api_empty_resources_raises(self, svc):
        with pytest.raises(DltRunnerError, match="resources"):
            svc.build_source("rest_api", {"base_url": "https://api.test.com"}, {"resources": []})

    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_rest_api_base_url_from_config(self, mock_rest, svc):
        mock_rest.return_value = "src"
        svc.build_source(
            "rest_api",
            {"base_url": "https://from-config.com"},
            {"resources": [{"name": "x"}]},
        )
        config = mock_rest.call_args[0][0]
        assert config["client"]["base_url"] == "https://from-config.com"

    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_rest_api_base_url_from_dlt_config(self, mock_rest, svc):
        mock_rest.return_value = "src"
        svc.build_source(
            "rest_api",
            {},
            {"base_url": "https://from-dlt.com", "resources": [{"name": "x"}]},
        )
        config = mock_rest.call_args[0][0]
        assert config["client"]["base_url"] == "https://from-dlt.com"

    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_rest_api_headers_passed(self, mock_rest, svc):
        mock_rest.return_value = "src"
        svc.build_source(
            "rest_api",
            {"base_url": "https://api.test.com", "headers": {"X-Key": "val"}},
            {"resources": [{"name": "x"}]},
        )
        config = mock_rest.call_args[0][0]
        assert config["client"]["headers"] == {"X-Key": "val"}

    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_rest_api_auth_passed(self, mock_rest, svc):
        mock_rest.return_value = "src"
        auth = {"type": "bearer", "token": "abc"}
        svc.build_source(
            "rest_api",
            {"base_url": "https://api.test.com", "auth": auth},
            {"resources": [{"name": "x"}]},
        )
        config = mock_rest.call_args[0][0]
        assert config["client"]["auth"] == auth

    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_rest_api_paginator_passed(self, mock_rest, svc):
        mock_rest.return_value = "src"
        svc.build_source(
            "rest_api",
            {"base_url": "https://api.test.com"},
            {
                "resources": [{"name": "x"}],
                "paginator": {"type": "offset", "limit": 100},
            },
        )
        config = mock_rest.call_args[0][0]
        assert config["client"]["paginator"] == {"type": "offset", "limit": 100}

    def test_rest_api_not_valid_as_destination(self, svc):
        with pytest.raises(DltRunnerError, match="Unsupported destination type"):
            svc.build_destination("rest_api", {})

    @patch("datanika.services.dlt_runner.rest_api_source")
    @patch("datanika.services.dlt_runner.dlt")
    def test_execute_with_rest_api_source(self, mock_dlt, mock_rest, svc):
        mock_pipeline = MagicMock()
        _setup_pipeline_row_counts(mock_pipeline, {"users": 25})
        load_info = MagicMock()
        mock_pipeline.run.return_value = load_info
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_rest.return_value = MagicMock()

        result = svc.execute(
            pipeline_id=1,
            source_type="rest_api",
            source_config={"base_url": "https://api.test.com"},
            destination_type="postgres",
            destination_config={"host": "h"},
            dlt_config={
                "resources": [{"name": "users", "endpoint": {"path": "/users"}}],
                "write_disposition": "append",
            },
        )
        assert result["rows_loaded"] == 25
        mock_rest.assert_called_once()
        # REST internal keys should not pass to pipeline.run()
        run_kwargs = mock_pipeline.run.call_args[1]
        assert "resources" not in run_kwargs
        assert "base_url" not in run_kwargs


class TestBuildSourceModes:
    """build_source branching on mode (Step 20)."""

    @patch("datanika.services.dlt_runner.sql_database")
    def test_default_mode_uses_sql_database(self, mock_sql_db, svc):
        """No mode → full_database → sql_database."""
        mock_sql_db.return_value = a_source_stub("src")
        result = svc.build_source("postgres", {"host": "h"}, {"write_disposition": "append"})
        mock_sql_db.assert_called_once()
        assert result is mock_sql_db.return_value

    @patch("datanika.services.dlt_runner.sql_database")
    def test_full_database_passes_table_names(self, mock_sql_db, svc):
        mock_sql_db.return_value = a_source_stub("src")
        svc.build_source(
            "postgres",
            {"host": "h"},
            {"mode": "full_database", "table_names": ["a", "b"]},
        )
        kwargs = mock_sql_db.call_args[1]
        assert kwargs["table_names"] == ["a", "b"]

    @patch("datanika.services.dlt_runner.sql_database")
    def test_full_database_passes_source_schema(self, mock_sql_db, svc):
        mock_sql_db.return_value = a_source_stub("src")
        svc.build_source(
            "postgres", {"host": "h"}, {"mode": "full_database", "source_schema": "sales"}
        )
        kwargs = mock_sql_db.call_args[1]
        assert kwargs["schema"] == "sales"

    @patch("datanika.services.dlt_runner.sql_table")
    def test_single_table_uses_sql_table(self, mock_sql_table, svc):
        mock_sql_table.return_value = "tbl_src"
        result = svc.build_source(
            "postgres",
            {"host": "h"},
            {"mode": "single_table", "table": "customers"},
        )
        mock_sql_table.assert_called_once()
        assert result == "tbl_src"
        kwargs = mock_sql_table.call_args[1]
        assert kwargs["table"] == "customers"

    @patch("datanika.services.dlt_runner.sql_table")
    def test_single_table_passes_schema(self, mock_sql_table, svc):
        mock_sql_table.return_value = "tbl_src"
        svc.build_source(
            "postgres",
            {"host": "h"},
            {"mode": "single_table", "table": "t", "source_schema": "public"},
        )
        kwargs = mock_sql_table.call_args[1]
        assert kwargs["schema"] == "public"

    @patch("datanika.services.dlt_runner.sql_table")
    def test_single_table_passes_incremental(self, mock_sql_table, svc):
        mock_sql_table.return_value = "tbl_src"
        svc.build_source(
            "postgres",
            {"host": "h"},
            {
                "mode": "single_table",
                "table": "t",
                "incremental": {"cursor_path": "updated_at", "initial_value": "2024-01-01"},
            },
        )
        kwargs = mock_sql_table.call_args[1]
        inc = kwargs["incremental"]
        assert inc.cursor_path == "updated_at"
        assert inc.initial_value == "2024-01-01"

    @patch("datanika.services.dlt_runner.sql_table")
    def test_single_table_incremental_with_row_order(self, mock_sql_table, svc):
        mock_sql_table.return_value = "tbl_src"
        svc.build_source(
            "postgres",
            {"host": "h"},
            {
                "mode": "single_table",
                "table": "t",
                "incremental": {"cursor_path": "id", "row_order": "desc"},
            },
        )
        kwargs = mock_sql_table.call_args[1]
        assert kwargs["incremental"].row_order == "desc"

    @patch("datanika.services.dlt_runner.sql_table")
    def test_single_table_no_incremental(self, mock_sql_table, svc):
        """single_table without incremental → no incremental kwarg."""
        mock_sql_table.return_value = "tbl_src"
        svc.build_source(
            "postgres",
            {"host": "h"},
            {"mode": "single_table", "table": "t"},
        )
        kwargs = mock_sql_table.call_args[1]
        assert "incremental" not in kwargs


# ---------------------------------------------------------------------------
# build_pipeline
# ---------------------------------------------------------------------------
class TestBuildPipeline:
    @patch("datanika.services.dlt_runner.dlt")
    def test_creates_pipeline_with_name(self, mock_dlt, svc):
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_dlt.pipeline.return_value = "pipe_obj"
        result = svc.build_pipeline(42, "postgres", {"host": "localhost"})
        mock_dlt.pipeline.assert_called_once()
        args = mock_dlt.pipeline.call_args
        assert args[1]["pipeline_name"] == "pipeline_42"
        assert result == "pipe_obj"

    @patch("datanika.services.dlt_runner.dlt")
    def test_creates_pipeline_with_dataset_name(self, mock_dlt, svc):
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_dlt.pipeline.return_value = "pipe_obj"
        svc.build_pipeline(10, "postgres", {"host": "localhost"}, dataset_name="raw")
        args = mock_dlt.pipeline.call_args
        assert args[1]["dataset_name"] == "raw"


# ---------------------------------------------------------------------------
# execute
# ---------------------------------------------------------------------------
class TestExecute:
    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_success_returns_rows_and_load_info(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        _setup_pipeline_row_counts(mock_pipeline, {"t1": 60, "t2": 40})
        load_info = MagicMock()
        mock_pipeline.run.return_value = load_info
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        result = svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={"host": "src"},
            destination_type="postgres",
            destination_config={"host": "dst"},
            dlt_config={"write_disposition": "append"},
        )
        assert result["rows_loaded"] == 100
        assert result["load_info"] is load_info

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_failure_propagates_exception(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.side_effect = RuntimeError("boom")
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        with pytest.raises(RuntimeError, match="boom"):
            svc.execute(
                pipeline_id=1,
                source_type="postgres",
                source_config={},
                destination_type="postgres",
                destination_config={},
                dlt_config={},
            )

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_passes_dlt_config_to_run(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={"write_disposition": "merge", "primary_key": "id"},
        )
        run_kwargs = mock_pipeline.run.call_args[1]
        assert run_kwargs["write_disposition"] == "merge"
        assert run_kwargs["primary_key"] == "id"

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_uses_correct_source_destination_types(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        # core#862: the destination was `mysql`, which is a SOURCE-only type —
        # dlt has no mysql destination and never had one. The test passed anyway
        # because `dlt` is mocked here, which is the whole reason core#865 went
        # unnoticed. MySQL stays as the *source*, since that half is real.
        svc.execute(
            pipeline_id=1,
            source_type="mysql",
            source_config={"host": "src"},
            destination_type="postgres",
            destination_config={"host": "dst"},
            dlt_config={},
        )
        mock_dlt.destinations.postgres.assert_called_once()
        mock_sql_db.assert_called_once()
        # The point of the test is that source and destination are dispatched
        # SEPARATELY. Asserting the destination factory alone would pass if the
        # source type leaked into it, which is the confusion this guards.
        assert mock_dlt.destinations.mysql.call_count == 0

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_default_batch_size(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={},
        )
        kwargs = mock_sql_db.call_args[1]
        assert kwargs["chunk_size"] == DEFAULT_BATCH_SIZE

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_custom_batch_size_passed_through(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={},
            batch_size=500,
        )
        kwargs = mock_sql_db.call_args[1]
        assert kwargs["chunk_size"] == 500


class TestExecuteModes:
    """execute() internal-key filtering and batch_size extraction (Step 20)."""

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_filters_internal_keys_from_run_kwargs(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={
                "mode": "full_database",
                "table_names": ["a"],
                "source_schema": "public",
                "batch_size": 1000,
                "write_disposition": "append",
            },
        )
        run_kwargs = mock_pipeline.run.call_args[1]
        # Internal keys must not leak to pipeline.run()
        for key in INTERNAL_CONFIG_KEYS:
            assert key not in run_kwargs
        # Passthrough keys must remain
        assert run_kwargs["write_disposition"] == "append"

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_extracts_batch_size_from_dlt_config(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={"batch_size": 2000},
        )
        kwargs = mock_sql_db.call_args[1]
        assert kwargs["chunk_size"] == 2000

    @patch("datanika.services.dlt_runner.sql_table")
    @patch("datanika.services.dlt_runner.dlt")
    def test_execute_single_table_mode(self, mock_dlt, mock_sql_table, svc):
        mock_pipeline = MagicMock()
        _setup_pipeline_row_counts(mock_pipeline, {"orders": 42})
        load_info = MagicMock()
        mock_pipeline.run.return_value = load_info
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_table.return_value = "tbl_src"

        result = svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={"host": "h"},
            destination_type="postgres",
            destination_config={"host": "d"},
            dlt_config={
                "mode": "single_table",
                "table": "orders",
                "write_disposition": "merge",
                "primary_key": "id",
            },
        )
        assert result["rows_loaded"] == 42
        mock_sql_table.assert_called_once()
        run_kwargs = mock_pipeline.run.call_args[1]
        assert run_kwargs["write_disposition"] == "merge"
        assert run_kwargs["primary_key"] == "id"
        assert "table" not in run_kwargs
        assert "mode" not in run_kwargs

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_schema_contract_passes_through(self, mock_dlt, mock_sql_db, svc):
        """schema_contract is NOT an internal key — it should pass to pipeline.run()."""
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        contract = {"tables": "evolve", "columns": "freeze"}
        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={"schema_contract": contract, "write_disposition": "append"},
        )
        run_kwargs = mock_pipeline.run.call_args[1]
        assert run_kwargs["schema_contract"] == contract

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_filters_not_passed_to_run(self, mock_dlt, mock_sql_db, svc):
        """filters is an internal key — should NOT pass to pipeline.run()."""
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_source = MagicMock()
        mock_sql_db.return_value = mock_source

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={
                "filters": [{"column": "status", "op": "eq", "value": "active"}],
                "write_disposition": "append",
            },
        )
        run_kwargs = mock_pipeline.run.call_args[1]
        assert "filters" not in run_kwargs

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_filters_applied_to_source(self, mock_dlt, mock_sql_db, svc):
        """Filters should result in add_filter being called on the source."""
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_source = MagicMock()
        mock_sql_db.return_value = mock_source

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={
                "filters": [{"column": "status", "op": "eq", "value": "active"}],
            },
        )
        mock_source.add_filter.assert_called_once()


class TestExecuteMergeConfig:
    """execute() with merge_config for full_database per-table merge hints."""

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_merge_config_applies_hints_per_resource(self, mock_dlt, mock_sql_db, svc):
        """Listed tables get merge+primary_key hints, unlisted get append."""
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"

        # Create a mock source with named resources
        mock_source = MagicMock()
        customers_resource = MagicMock()
        orders_resource = MagicMock()
        logs_resource = MagicMock()
        mock_source.resources = {
            "customers": customers_resource,
            "orders": orders_resource,
            "logs": logs_resource,
        }
        mock_sql_db.return_value = mock_source

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={"host": "h"},
            destination_type="postgres",
            destination_config={"host": "d"},
            dlt_config={
                "mode": "full_database",
                "write_disposition": "merge",
                "merge_config": {
                    "customers": {"primary_key": "id"},
                    "orders": {"primary_key": "order_id"},
                },
            },
        )

        customers_resource.apply_hints.assert_called_once_with(
            write_disposition="merge", primary_key="id"
        )
        orders_resource.apply_hints.assert_called_once_with(
            write_disposition="merge", primary_key="order_id"
        )
        logs_resource.apply_hints.assert_called_once_with(write_disposition="append")

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_merge_config_composite_key(self, mock_dlt, mock_sql_db, svc):
        """Composite primary keys are passed through as lists."""
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"

        mock_source = MagicMock()
        items_resource = MagicMock()
        mock_source.resources = {"order_items": items_resource}
        mock_sql_db.return_value = mock_source

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={"host": "h"},
            destination_type="postgres",
            destination_config={"host": "d"},
            dlt_config={
                "mode": "full_database",
                "write_disposition": "merge",
                "merge_config": {
                    "order_items": {"primary_key": ["order_id", "item_id"]},
                },
            },
        )

        items_resource.apply_hints.assert_called_once_with(
            write_disposition="merge", primary_key=["order_id", "item_id"]
        )

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_merge_config_excludes_merge_keys_from_run(self, mock_dlt, mock_sql_db, svc):
        """write_disposition, primary_key, merge_config must not pass to pipeline.run()."""
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"

        mock_source = MagicMock()
        mock_source.resources = {"t": MagicMock()}
        mock_sql_db.return_value = mock_source

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={"host": "h"},
            destination_type="postgres",
            destination_config={"host": "d"},
            dlt_config={
                "mode": "full_database",
                "write_disposition": "merge",
                "merge_config": {"t": {"primary_key": "id"}},
            },
        )

        run_kwargs = mock_pipeline.run.call_args[1]
        assert "write_disposition" not in run_kwargs
        assert "primary_key" not in run_kwargs
        assert "merge_config" not in run_kwargs

    def test_merge_config_in_internal_config_keys(self):
        assert "merge_config" in INTERNAL_CONFIG_KEYS


class TestExecuteDatasetName:
    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_execute_passes_dataset_name_to_build_pipeline(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={},
            dataset_name="my_sales_pipeline",
        )
        pipeline_kwargs = mock_dlt.pipeline.call_args[1]
        assert pipeline_kwargs["dataset_name"] == "my_sales_pipeline"

    @patch("datanika.services.dlt_runner.sql_database")
    @patch("datanika.services.dlt_runner.dlt")
    def test_execute_without_dataset_name_omits_it(self, mock_dlt, mock_sql_db, svc):
        mock_pipeline = MagicMock()
        mock_pipeline.run.return_value = MagicMock()
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_sql_db.return_value = a_source_stub("source")

        svc.execute(
            pipeline_id=1,
            source_type="postgres",
            source_config={},
            destination_type="postgres",
            destination_config={},
            dlt_config={},
        )
        pipeline_kwargs = mock_dlt.pipeline.call_args[1]
        assert "dataset_name" not in pipeline_kwargs


# ---------------------------------------------------------------------------
# build_source — MongoDB
# ---------------------------------------------------------------------------
class TestBuildMongodbSource:
    @patch("datanika.services.dlt_runner.DltRunnerService._build_mongodb_source")
    def test_mongodb_routes_to_build_mongodb_source(self, mock_build, svc):
        mock_build.return_value = "mongo_src"
        result = svc.build_source(
            "mongodb",
            {"host": "localhost", "port": 27017, "database": "testdb"},
            {},
        )
        mock_build.assert_called_once()
        assert result == "mongo_src"

    def test_requires_database_in_config(self, svc):
        with pytest.raises(DltRunnerError, match="database"):
            svc.build_source("mongodb", {"host": "localhost", "port": 27017}, {})

    @patch("datanika.services.mongodb_source.mongodb_source")
    def test_passes_collection_names_from_dlt_config(self, mock_source, svc):
        mock_source.return_value = "mongo_src"
        svc.build_source(
            "mongodb",
            {"host": "localhost", "port": 27017, "database": "testdb"},
            {"collection_names": ["users", "orders"]},
        )
        call_kwargs = mock_source.call_args[1]
        assert call_kwargs["collection_names"] == ["users", "orders"]

    @patch("datanika.services.mongodb_source.mongodb_source")
    def test_builds_uri_with_auth(self, mock_source, svc):
        mock_source.return_value = "mongo_src"
        svc.build_source(
            "mongodb",
            {
                "host": "db.example.com",
                "port": 27017,
                "user": "admin",
                "password": "s3cret",
                "database": "mydb",
            },
            {},
        )
        call_kwargs = mock_source.call_args[1]
        assert "admin" in call_kwargs["connection_uri"]
        assert "s3cret" in call_kwargs["connection_uri"]
        assert "db.example.com" in call_kwargs["connection_uri"]
        assert call_kwargs["database"] == "mydb"

    @patch("datanika.services.mongodb_source.mongodb_source")
    def test_builds_uri_without_auth(self, mock_source, svc):
        mock_source.return_value = "mongo_src"
        svc.build_source(
            "mongodb",
            {"host": "localhost", "port": 27017, "database": "testdb"},
            {},
        )
        call_kwargs = mock_source.call_args[1]
        assert call_kwargs["connection_uri"] == "mongodb://localhost:27017/testdb"

    @patch("datanika.services.mongodb_source.mongodb_source")
    def test_collection_names_filtered_from_run_kwargs(self, mock_source, svc):
        """collection_names is an internal key — must not pass to pipeline.run()."""
        assert "collection_names" in INTERNAL_CONFIG_KEYS

    @patch("datanika.services.mongodb_source.mongodb_source")
    @patch("datanika.services.dlt_runner.dlt")
    def test_execute_with_mongodb_source(self, mock_dlt, mock_source, svc):
        mock_pipeline = MagicMock()
        _setup_pipeline_row_counts(mock_pipeline, {"users": 30})
        load_info = MagicMock()
        mock_pipeline.run.return_value = load_info
        mock_dlt.pipeline.return_value = mock_pipeline
        mock_dlt.destinations.postgres.return_value = "pg_dest"
        mock_source.return_value = MagicMock()

        result = svc.execute(
            pipeline_id=1,
            source_type="mongodb",
            source_config={"host": "localhost", "port": 27017, "database": "testdb"},
            destination_type="postgres",
            destination_config={"host": "h"},
            dlt_config={
                "collection_names": ["users"],
                "write_disposition": "replace",
            },
        )
        assert result["rows_loaded"] == 30
        mock_source.assert_called_once()
        run_kwargs = mock_pipeline.run.call_args[1]
        assert "collection_names" not in run_kwargs
        assert run_kwargs["write_disposition"] == "replace"

    @patch("datanika.services.mongodb_source.mongodb_source")
    def test_passes_batch_size(self, mock_source, svc):
        mock_source.return_value = "mongo_src"
        svc.build_source(
            "mongodb",
            {"host": "localhost", "port": 27017, "database": "testdb"},
            {},
            batch_size=5000,
        )
        call_kwargs = mock_source.call_args[1]
        assert call_kwargs["batch_size"] == 5000

    @patch("datanika.services.mongodb_source.mongodb_source")
    def test_database_from_dlt_config(self, mock_source, svc):
        """database can come from dlt_config if not in connection config."""
        mock_source.return_value = "mongo_src"
        svc.build_source(
            "mongodb",
            {"host": "localhost", "port": 27017},
            {"database": "from_dlt_config"},
        )
        call_kwargs = mock_source.call_args[1]
        assert call_kwargs["database"] == "from_dlt_config"


# ---------------------------------------------------------------------------
# Phase A connectors: ClickHouse, DuckDB, Stripe, GitHub
# ---------------------------------------------------------------------------
class TestClickHouseConnector:
    def test_clickhouse_in_supported_sources(self, svc):
        assert "clickhouse" in svc.SUPPORTED_SOURCE_TYPES

    def test_clickhouse_in_supported_destinations(self, svc):
        assert "clickhouse" in svc.SUPPORTED_DESTINATION_TYPES

    def test_clickhouse_source_drivername(self, svc):
        creds = svc._to_dlt_credentials(
            "clickhouse", {"host": "ch", "port": 8123, "user": "default", "database": "db"}
        )
        assert creds["drivername"] == "clickhousedb+connect"
        assert creds["username"] == "default"
        assert "user" not in creds

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_clickhouse_destination_default_engine(self, mock_dlt, svc):
        mock_dlt.destinations.clickhouse.return_value = "ch_dest"
        result = svc.build_destination(
            "clickhouse", {"host": "ch", "port": 8123, "user": "default", "database": "db"}
        )
        assert result == "ch_dest"
        call_kwargs = mock_dlt.destinations.clickhouse.call_args[1]
        assert call_kwargs["table_engine_type"] == "merge_tree"

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_clickhouse_destination_replicated_engine(self, mock_dlt, svc):
        mock_dlt.destinations.clickhouse.return_value = "ch_dest"
        svc.build_destination(
            "clickhouse",
            {"host": "ch", "user": "default", "table_engine_type": "replicated_merge_tree"},
        )
        call_kwargs = mock_dlt.destinations.clickhouse.call_args[1]
        assert call_kwargs["table_engine_type"] == "replicated_merge_tree"

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_clickhouse_destination_shared_engine(self, mock_dlt, svc):
        mock_dlt.destinations.clickhouse.return_value = "ch_dest"
        svc.build_destination(
            "clickhouse",
            {"host": "ch", "user": "default", "table_engine_type": "shared_merge_tree"},
        )
        call_kwargs = mock_dlt.destinations.clickhouse.call_args[1]
        assert call_kwargs["table_engine_type"] == "shared_merge_tree"

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_clickhouse_destination_invalid_engine_uses_default(self, mock_dlt, svc):
        mock_dlt.destinations.clickhouse.return_value = "ch_dest"
        svc.build_destination(
            "clickhouse",
            {"host": "ch", "user": "default", "table_engine_type": "invalid_engine"},
        )
        call_kwargs = mock_dlt.destinations.clickhouse.call_args[1]
        assert "table_engine_type" not in call_kwargs


class TestDuckDBConnector:
    def test_duckdb_in_supported_sources(self, svc):
        assert "duckdb" in svc.SUPPORTED_SOURCE_TYPES

    def test_duckdb_in_supported_destinations(self, svc):
        assert "duckdb" in svc.SUPPORTED_DESTINATION_TYPES

    def test_duckdb_drivername(self, svc):
        creds = svc._to_dlt_credentials("duckdb", {"path": "/data/my.duckdb"})
        assert creds["drivername"] == "duckdb"
        assert creds["database"] == "/data/my.duckdb"
        assert "path" not in creds

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_duckdb_destination(self, mock_dlt, svc):
        mock_dlt.destinations.duckdb.return_value = "duckdb_dest"
        result = svc.build_destination("duckdb", {"path": "/data/my.duckdb"})
        assert result == "duckdb_dest"
        mock_dlt.destinations.duckdb.assert_called_once()


class TestStripeSaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_stripe_builds_rest_api_source(self, mock_rest, svc):
        mock_rest.return_value = "stripe_src"
        result = svc._build_saas_source("stripe", {"api_key": "sk_test_123"}, {})
        assert result == "stripe_src"
        call_config = mock_rest.call_args[0][0]
        assert call_config["client"]["base_url"] == "https://api.stripe.com/v1/"
        assert len(call_config["resources"]) == 6  # default endpoints

    def test_stripe_requires_api_key(self, svc):
        with pytest.raises(DltRunnerError, match="api_key"):
            svc._build_saas_source("stripe", {}, {})

    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_stripe_custom_resources(self, mock_rest, svc):
        custom = [{"name": "charges", "endpoint": {"path": "charges"}}]
        svc._build_saas_source("stripe", {"api_key": "sk_test"}, {"resources": custom})
        call_config = mock_rest.call_args[0][0]
        assert len(call_config["resources"]) == 1


class TestGitHubSaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_github_builds_rest_api_source(self, mock_rest, svc):
        mock_rest.return_value = "github_src"
        result = svc._build_saas_source(
            "github", {"access_token": "ghp_xxx"}, {"owner": "org", "repo": "repo"}
        )
        assert result == "github_src"
        call_config = mock_rest.call_args[0][0]
        assert call_config["client"]["base_url"] == "https://api.github.com/"
        assert len(call_config["resources"]) == 4  # default endpoints

    def test_github_requires_access_token(self, svc):
        with pytest.raises(DltRunnerError, match="access_token"):
            svc._build_saas_source("github", {}, {"owner": "o", "repo": "r"})

    def test_github_requires_owner_and_repo(self, svc):
        with pytest.raises(DltRunnerError, match="owner"):
            svc._build_saas_source("github", {"access_token": "ghp_xxx"}, {})


# ---------------------------------------------------------------------------
# Phase B: Databricks, Synapse destinations + SaaS sources
# ---------------------------------------------------------------------------
class TestDatabricksDestination:
    def test_databricks_in_supported_destinations(self, svc):
        assert "databricks" in svc.SUPPORTED_DESTINATION_TYPES

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_databricks_destination(self, mock_dlt, svc):
        mock_dlt.destinations.databricks.return_value = "db_dest"
        result = svc.build_destination(
            "databricks", {"host": "adb.net", "http_path": "/sql/1", "token": "dapi123"}
        )
        assert result == "db_dest"
        mock_dlt.destinations.databricks.assert_called_once()


class TestSynapseDestination:
    def test_synapse_in_supported_destinations(self, svc):
        assert "synapse" in svc.SUPPORTED_DESTINATION_TYPES

    @patch("datanika.services.dlt_runner.dlt")
    def test_build_synapse_destination(self, mock_dlt, svc):
        """Repointed for core#1379: Synapse loads through the FreeTDS factory, not dlt's own."""
        factory = MagicMock(return_value="syn_dest")
        with patch.dict("datanika.services.dlt_runner.FREETDS_DESTINATIONS", {"synapse": factory}):
            result = svc.build_destination(
                "synapse", {"host": "syn.sql.net", "user": "sa", "password": "p", "database": "dw"}
            )
        assert result == "syn_dest"
        factory.assert_called_once()
        assert factory.call_args[1]["credentials"]["driver"] == "FreeTDS"
        mock_dlt.destinations.synapse.assert_not_called()


class TestHubSpotSaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_hubspot_builds_rest_api(self, mock_rest, svc):
        mock_rest.return_value = "hs_src"
        result = svc._build_saas_source("hubspot", {"api_key": "pat-123"}, {})
        assert result == "hs_src"
        call_config = mock_rest.call_args[0][0]
        assert "hubapi.com" in call_config["client"]["base_url"]
        assert len(call_config["resources"]) == 3

    def test_hubspot_requires_api_key(self, svc):
        with pytest.raises(DltRunnerError, match="api_key"):
            svc._build_saas_source("hubspot", {}, {})


class TestSalesforceSaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_salesforce_builds_rest_api(self, mock_rest, svc):
        mock_rest.return_value = "sf_src"
        result = svc._build_saas_source(
            "salesforce",
            {"access_token": "tok", "instance_url": "https://org.my.salesforce.com"},
            {},
        )
        assert result == "sf_src"
        call_config = mock_rest.call_args[0][0]
        assert "salesforce.com" in call_config["client"]["base_url"]

    def test_salesforce_requires_token_and_url(self, svc):
        with pytest.raises(DltRunnerError, match="access_token"):
            svc._build_saas_source("salesforce", {}, {})


class TestShopifySaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_shopify_builds_rest_api(self, mock_rest, svc):
        mock_rest.return_value = "sh_src"
        result = svc._build_saas_source("shopify", {"api_key": "shpat_123", "store": "mystore"}, {})
        assert result == "sh_src"
        call_config = mock_rest.call_args[0][0]
        assert "mystore.myshopify.com" in call_config["client"]["base_url"]

    def test_shopify_requires_key_and_store(self, svc):
        with pytest.raises(DltRunnerError, match="api_key.*store"):
            svc._build_saas_source("shopify", {}, {})


class TestJiraSaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_jira_builds_rest_api(self, mock_rest, svc):
        mock_rest.return_value = "jira_src"
        result = svc._build_saas_source(
            "jira", {"api_key": "tok", "domain": "myco", "email": "a@b.com"}, {}
        )
        assert result == "jira_src"
        call_config = mock_rest.call_args[0][0]
        assert "myco.atlassian.net" in call_config["client"]["base_url"]

    def test_jira_requires_key_and_domain(self, svc):
        with pytest.raises(DltRunnerError, match="api_key.*domain"):
            svc._build_saas_source("jira", {}, {})


class TestSlackSaasSource:
    @patch("datanika.services.dlt_runner.rest_api_source")
    def test_slack_builds_rest_api(self, mock_rest, svc):
        mock_rest.return_value = "slack_src"
        result = svc._build_saas_source("slack", {"api_key": "xoxb-123"}, {})
        assert result == "slack_src"
        call_config = mock_rest.call_args[0][0]
        assert "slack.com" in call_config["client"]["base_url"]
        assert len(call_config["resources"]) == 2

    def test_slack_requires_bot_token(self, svc):
        with pytest.raises(DltRunnerError, match="api_key"):
            svc._build_saas_source("slack", {}, {})


# ---------------------------------------------------------------------------
# Phase C: Google Analytics, Google Ads, Facebook Ads, Zendesk, Airtable, Notion, Kafka
# ---------------------------------------------------------------------------
class TestGoogleAnalyticsSource:
    def test_requires_property_id(self, svc):
        with pytest.raises(DltRunnerError, match="property_id"):
            svc._build_saas_source("google_analytics", {}, {})


class TestGoogleAdsSource:
    def test_requires_customer_id(self, svc):
        with pytest.raises(DltRunnerError, match="customer_id"):
            svc._build_saas_source("google_ads", {}, {})


class TestFacebookAdsSource:
    def test_requires_token_and_account(self, svc):
        with pytest.raises(DltRunnerError, match="access_token"):
            svc._build_saas_source("facebook_ads", {}, {})


class TestZendeskSource:
    def test_requires_subdomain_and_token(self, svc):
        with pytest.raises(DltRunnerError, match="subdomain"):
            svc._build_saas_source("zendesk", {}, {})

    @patch("datanika.services.dlt_runner.DltRunnerService._rest_api_fallback")
    def test_zendesk_fallback_to_rest(self, mock_fallback, svc):
        mock_fallback.return_value = "zd_src"
        result = svc._build_saas_source("zendesk", {"subdomain": "test", "api_key": "tok"}, {})
        assert result == "zd_src"
        call_args = mock_fallback.call_args
        assert "test.zendesk.com" in call_args[0][0]


class TestAirtableSource:
    def test_requires_key_and_base_id(self, svc):
        with pytest.raises(DltRunnerError, match="api_key"):
            svc._build_saas_source("airtable", {}, {})

    @patch("datanika.services.dlt_runner.DltRunnerService._rest_api_fallback")
    def test_airtable_fallback_to_rest(self, mock_fallback, svc):
        mock_fallback.return_value = "at_src"
        result = svc._build_saas_source("airtable", {"api_key": "pat123", "base_id": "appXXX"}, {})
        assert result == "at_src"
        call_args = mock_fallback.call_args
        assert "airtable.com" in call_args[0][0]


class TestNotionSource:
    def test_requires_api_key(self, svc):
        with pytest.raises(DltRunnerError, match="api_key"):
            svc._build_saas_source("notion", {}, {})

    @patch("datanika.services.dlt_runner.DltRunnerService._rest_api_fallback")
    def test_notion_fallback_to_rest(self, mock_fallback, svc):
        mock_fallback.return_value = "notion_src"
        result = svc._build_saas_source("notion", {"api_key": "secret_xxx"}, {})
        assert result == "notion_src"
        call_args = mock_fallback.call_args
        assert "notion.com" in call_args[0][0]


class TestKafkaSource:
    def test_requires_bootstrap_servers(self, svc):
        with pytest.raises(DltRunnerError, match="bootstrap_servers"):
            svc._build_kafka_source({}, {})

    def test_requires_topics(self, svc):
        with pytest.raises(DltRunnerError, match="topics"):
            svc._build_kafka_source({"bootstrap_servers": "localhost:9092"}, {})


class TestKafkaSecurityKwargs:
    """core#1054 — the credential path, at the unit level.

    The row-moving proof is
    ``test_source_builders_move_rows.py::TestKafkaSaslSourceMovesRows``, against a
    container broker that genuinely refuses anonymous clients. These cover the
    branches that produce a *message* rather than a connection, which is the half
    a broker cannot demonstrate.
    """

    _BROKER = {"bootstrap_servers": "b:9092", "topics": ["t"], "group_id": "g"}

    def test_no_security_config_stays_byte_for_byte_unauthenticated(self):
        """The pre-existing PLAINTEXT path must be untouched — empty, not defaulted."""
        assert _kafka_security_kwargs({"bootstrap_servers": "b:9092"}, {}) == {}

    def test_sasl_credentials_reach_the_consumer(self):
        kwargs = _kafka_security_kwargs(
            {
                **self._BROKER,
                "security_protocol": "SASL_SSL",
                "sasl_plain_username": "u",
                "sasl_plain_password": "p",
            },
            {},
        )
        assert kwargs == {
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "PLAIN",
            "sasl_plain_username": "u",
            "sasl_plain_password": "p",
        }

    def test_an_explicit_mechanism_is_not_overwritten_by_the_default(self):
        """Redpanda Serverless is SCRAM-SHA-256; defaulting over it would break it."""
        kwargs = _kafka_security_kwargs(
            {
                **self._BROKER,
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "SCRAM-SHA-256",
                "sasl_plain_username": "u",
                "sasl_plain_password": "p",
            },
            {},
        )
        assert kwargs["sasl_mechanism"] == "SCRAM-SHA-256"

    @pytest.mark.parametrize("missing", ["sasl_plain_username", "sasl_plain_password"])
    def test_a_half_configured_sasl_connection_is_refused_by_name(self, missing):
        """The case that otherwise reads as an unreachable broker.

        Without this the consumer negotiates anonymously, the broker drops it, and
        the user is told ``Unable to bootstrap from [...]`` — a network message for
        a credentials problem.
        """
        config = {
            **self._BROKER,
            "security_protocol": "SASL_PLAINTEXT",
            "sasl_plain_username": "u",
            "sasl_plain_password": "p",
        }
        del config[missing]

        with pytest.raises(DltRunnerError, match=missing):
            _kafka_security_kwargs(config, {})

    def test_an_unknown_protocol_names_the_field_not_the_socket(self):
        with pytest.raises(DltRunnerError, match="security_protocol"):
            _kafka_security_kwargs({**self._BROKER, "security_protocol": "SASL-SSL"}, {})

    def test_the_protocol_is_accepted_case_insensitively(self):
        kwargs = _kafka_security_kwargs(
            {
                **self._BROKER,
                "security_protocol": "sasl_ssl",
                "sasl_plain_username": "u",
                "sasl_plain_password": "p",
            },
            {},
        )
        assert kwargs["security_protocol"] == "SASL_SSL"

    @pytest.mark.parametrize("key", KAFKA_SECURITY_KEYS)
    def test_a_security_key_in_dlt_config_is_refused_rather_than_ignored(self, key):
        """``dlt_config`` is an unencrypted JSON column — see ``_kafka_security_kwargs``.

        Refusing is deliberate, and the alternative to argue against is *ignoring*:
        that fails the run with a bootstrap timeout naming nothing, which is the
        failure this whole change removes.
        """
        with pytest.raises(DltRunnerError, match=key):
            _kafka_security_kwargs(self._BROKER, {key: "x"})

    def test_every_security_key_is_internal_so_none_reaches_pipeline_run(self):
        """The third layer of core#1054, pinned directly.

        ``execute()`` forwards every key not in ``INTERNAL_CONFIG_KEYS`` to
        ``pipeline.run()``. Before this change all four fell through and dlt raised
        ``TypeError: Pipeline.run() got an unexpected keyword argument``.
        """
        assert set(KAFKA_SECURITY_KEYS) <= INTERNAL_CONFIG_KEYS

    def test_the_password_is_registered_as_a_secret(self):
        """Or `_redact_secrets` quotes a broker password back in a failed test."""
        from datanika.services.connection_service import SECRET_CONFIG_KEYS

        assert "sasl_plain_password" in SECRET_CONFIG_KEYS


def _gai_private(ip: str = "10.0.0.5"):
    """A ``socket.getaddrinfo`` return that resolves to a single private IP."""
    return [(2, 1, 6, "", (ip, 0))]


class TestEgressGuardWiring:
    """core#338 — validate_egress_host is wired into the rest_api build paths.

    ``_stub_egress_guard`` (autouse) no-ops the guard for every other test in
    this module; these tests either assert against that stub mock or restore the
    real guard (with mocked DNS) to prove a private base_url is rejected.
    """

    @patch("datanika.services.dlt_runner.rest_api_source", return_value="src")
    def test_rest_api_from_parts_invokes_guard(self, _mock_rest, svc, _stub_egress_guard):
        svc._rest_api_from_parts("https://api.public.example", [{"name": "x"}])
        _stub_egress_guard.assert_called_once_with("https://api.public.example")

    @patch("datanika.services.dlt_runner.rest_api_source", return_value="src")
    def test_rest_api_fallback_invokes_guard(self, _mock_rest, svc, _stub_egress_guard):
        # `paginator` is keyword-only with no default (core#823) — a call site
        # that omits it is a TypeError, which is the point.
        svc._rest_api_fallback("https://api.public.example/", None, [{"name": "x"}], paginator=None)
        _stub_egress_guard.assert_called_once_with("https://api.public.example/")

    @patch("datanika.services.dlt_runner.rest_api_source", return_value="src")
    def test_rest_api_from_parts_rejects_private_base_url(self, _mock_rest, svc):
        with (
            patch(
                "datanika.services.dlt_runner.validate_egress_host",
                _real_validate_egress_host,
            ),
            patch("socket.getaddrinfo", return_value=_gai_private()),
            pytest.raises(EgressValidationError),
        ):
            svc._rest_api_from_parts("http://internal.svc", [{"name": "x"}])

    @patch("datanika.services.dlt_runner.rest_api_source", return_value="src")
    def test_rest_api_fallback_rejects_metadata_base_url(self, _mock_rest, svc):
        with (
            patch(
                "datanika.services.dlt_runner.validate_egress_host",
                _real_validate_egress_host,
            ),
            patch("socket.getaddrinfo", return_value=_gai_private("169.254.169.254")),
            pytest.raises(EgressValidationError),
        ):
            svc._rest_api_fallback(
                "http://169.254.169.254/latest/meta-data/",
                None,
                [{"name": "x"}],
                paginator=None,
            )
