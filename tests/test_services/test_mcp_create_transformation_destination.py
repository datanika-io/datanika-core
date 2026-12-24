"""MCP create_transformation must store destination_connection_id (core#1795).

A write-session create that names the destination can compile and preview
without a later REST or UI destination edit. A read-only session still
refuses the tool.
"""

from __future__ import annotations

import contextlib
import json
import pathlib
import sys
from unittest.mock import MagicMock, patch

import duckdb
import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import create_engine
from sqlalchemy.orm import Session as SASession
from sqlalchemy.pool import StaticPool
from starlette.applications import Starlette
from starlette.testclient import TestClient

import datanika.models.invitation  # noqa: F401
import datanika.models.notification_channel  # noqa: F401
import datanika.models.sso_config  # noqa: F401
from datanika.models.base import Base
from datanika.models.connection import Connection, ConnectionType
from datanika.models.user import MemberRole, Membership, Organization
from datanika.services.api_v1_routes import api_v1_routes
from datanika.services.encryption import EncryptionService
from datanika.services.rate_limit_service import RateLimitResult
from tests.factories import make_user
from tests.test_services.conftest import api_headers, patch_api_auth

_MCP_SRC = str(pathlib.Path(__file__).resolve().parents[2] / "datanika-mcp" / "src")
if _MCP_SRC not in sys.path:
    sys.path.insert(0, _MCP_SRC)

_SQL = "SELECT id, name, total FROM orders"


@pytest.fixture
def fernet_key():
    return Fernet.generate_key().decode()


@pytest.fixture
def engine():
    eng = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(eng)
    return eng


@pytest.fixture
def db_session(engine):
    session = SASession(engine)
    try:
        yield session
    finally:
        session.close()


@pytest.fixture
def org(db_session):
    org = Organization(name="Fresh Org", slug="fresh-org-1795")
    db_session.add(org)
    db_session.flush()
    actor = make_user(db_session, email="editor-1795@test.io", password_hash="x")
    db_session.add(Membership(user_id=actor.id, org_id=org.id, role=MemberRole.EDITOR))
    db_session.flush()
    org.actor_id = actor.id
    return org


@pytest.fixture
def duckdb_connection(db_session, org, fernet_key, tmp_path):
    db_path = tmp_path / "dest.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT, total DOUBLE)")
    con.executemany(
        "INSERT INTO orders (id, name, total) VALUES (?, ?, ?)",
        [(1, "Alice", 10.5), (2, "Bob", 20.0), (3, "Carol", 15.75)],
    )
    con.close()

    enc = EncryptionService(fernet_key)
    conn = Connection(
        org_id=org.id,
        name="Fresh DuckDB",
        connection_type=ConnectionType.DUCKDB,
        direction="both",
        config_encrypted=enc.encrypt({"path": str(db_path)}),
    )
    db_session.add(conn)
    db_session.flush()
    return conn


@pytest.fixture
def dbt_dir(tmp_path):
    return str(tmp_path / "dbt_projects")


@pytest.fixture
def fake_api_key(org):
    key = MagicMock()
    key.id = 1
    key.user_id = org.actor_id
    key.org_id = org.id
    key.name = "Test Key"
    key.scopes = None
    return key


@pytest.fixture
def rate_limit_ok():
    return RateLimitResult(
        allowed=True,
        current_count=1,
        limit=60,
        remaining=59,
        retry_after=0,
        reset_at=9999999999,
    )


@pytest.fixture
def client():
    return TestClient(Starlette(routes=api_v1_routes))


@contextlib.contextmanager
def _patch_compile_api(fake_api_key, rate_limit_ok, db_session, org_id, dbt_dir, fernet_key):
    with (
        patch_api_auth(fake_api_key, rate_limit_ok, db_session, org_id),
        patch("datanika.services.transformation_compile.settings") as mock_settings,
    ):
        mock_settings.credential_encryption_key = fernet_key
        mock_settings.dbt_projects_dir = dbt_dir
        yield


def _mcp_client_through_api(test_client: TestClient):
    from datanika_mcp.client import DatanikaClient

    def handler(request: httpx.Request) -> httpx.Response:
        headers = {
            "Authorization": request.headers.get("authorization", "Bearer etf_test"),
            "Content-Type": request.headers.get("content-type", "application/json"),
        }
        resp = test_client.request(
            request.method,
            request.url.path,
            content=request.content,
            headers=headers,
        )
        try:
            payload = resp.json()
        except json.JSONDecodeError:
            payload = {"raw": resp.text}
        return httpx.Response(resp.status_code, json=payload)

    mcp_client = DatanikaClient("http://testserver", "etf_test")
    mcp_client._http = httpx.AsyncClient(
        base_url="http://testserver",
        transport=httpx.MockTransport(handler),
        headers={"Authorization": "Bearer etf_test"},
    )
    return mcp_client


class TestWriteSessionCreateStoresDestination:
    async def test_create_with_destination_compiles_and_previews(
        self,
        client,
        fake_api_key,
        rate_limit_ok,
        db_session,
        org,
        duckdb_connection,
        dbt_dir,
        fernet_key,
    ):
        import datanika_mcp.server as srv

        mcp_client = _mcp_client_through_api(client)
        srv._allow_write = True
        srv._client = mcp_client
        try:
            with _patch_compile_api(
                fake_api_key, rate_limit_ok, db_session, org.id, dbt_dir, fernet_key
            ):
                created = json.loads(
                    await srv.create_transformation(
                        "stg_orders",
                        _SQL,
                        destination_connection_id=duckdb_connection.id,
                    )
                )
                assert created["destination_connection_id"] == duckdb_connection.id

                compile_resp = client.post(
                    f"/api/v1/transformations/{created['id']}/compile",
                    headers=api_headers(),
                )
                preview_resp = client.post(
                    f"/api/v1/transformations/{created['id']}/preview",
                    headers=api_headers(),
                    json={},
                )
        finally:
            await mcp_client.aclose()

        assert compile_resp.status_code == 200, compile_resp.text
        assert "SELECT" in compile_resp.json()["compiled_sql"].upper()
        assert preview_resp.status_code == 200, preview_resp.text
        preview = preview_resp.json()
        assert preview["row_count"] == 3
        assert [c["name"] for c in preview["columns"]] == ["id", "name", "total"]

    async def test_read_only_session_refuses_create_with_destination(self, duckdb_connection):
        import datanika_mcp.server as srv

        srv._allow_write = False
        srv._client = MagicMock()
        with pytest.raises(RuntimeError, match="Write access required"):
            await srv.create_transformation(
                "stg_orders",
                _SQL,
                destination_connection_id=duckdb_connection.id,
            )
