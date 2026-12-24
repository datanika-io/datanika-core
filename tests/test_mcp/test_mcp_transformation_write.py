"""MCP create/update of transformations must reach the existing REST write paths.

core#1791: ``create_transformation`` has to forward optional ``tests_config``
to ``POST /api/v1/transformations``, and a write tool has to update an existing
row — including ``sql_body`` and ``tests_config`` — through
``PUT /api/v1/transformations/{id}``.

core#1795: ``create_transformation`` also forwards optional
``destination_connection_id``, which compile, preview, and run need.
"""

from __future__ import annotations

import json
import pathlib
import sys

import httpx

_MCP_SRC = str(pathlib.Path(__file__).resolve().parents[2] / "datanika-mcp" / "src")
if _MCP_SRC not in sys.path:
    sys.path.insert(0, _MCP_SRC)


def _client(handler):
    from datanika_mcp.client import DatanikaClient

    c = DatanikaClient("http://testserver", "etf_key")
    c._http = httpx.AsyncClient(
        base_url="http://testserver",
        transport=httpx.MockTransport(handler),
    )
    return c


_CREATED = {"id": 9, "name": "stg_orders"}
_UPDATED = {"id": 5, "name": "stg_orders"}
_TESTS = {"columns": {"id": {"not_null": True, "unique": True}}}


class TestClientForwardsTransformationWrites:
    async def test_create_posts_tests_config(self):
        seen: dict = {}

        def handler(request: httpx.Request) -> httpx.Response:
            seen["method"] = request.method
            seen["path"] = request.url.path
            seen["body"] = json.loads(request.content)
            return httpx.Response(201, json=_CREATED)

        c = _client(handler)
        try:
            body = await c.create_transformation(
                "stg_orders",
                "SELECT id FROM {{ source('raw', 'orders') }}",
                tests_config=_TESTS,
            )
        finally:
            await c.aclose()

        assert body == _CREATED
        assert seen["method"] == "POST"
        assert seen["path"] == "/api/v1/transformations"
        assert seen["body"]["tests_config"] == _TESTS
        assert seen["body"]["name"] == "stg_orders"
        assert seen["body"]["sql_body"] == "SELECT id FROM {{ source('raw', 'orders') }}"

    async def test_create_omits_tests_config_when_unset(self):
        seen: dict = {}

        def handler(request: httpx.Request) -> httpx.Response:
            seen["body"] = json.loads(request.content)
            return httpx.Response(201, json=_CREATED)

        c = _client(handler)
        try:
            await c.create_transformation(
                "stg_orders",
                "SELECT id FROM {{ source('raw', 'orders') }}",
            )
        finally:
            await c.aclose()

        assert "tests_config" not in seen["body"]

    async def test_create_posts_destination_connection_id(self):
        seen: dict = {}

        def handler(request: httpx.Request) -> httpx.Response:
            seen["body"] = json.loads(request.content)
            return httpx.Response(201, json=_CREATED)

        c = _client(handler)
        try:
            await c.create_transformation(
                "stg_orders",
                "SELECT id FROM {{ source('raw', 'orders') }}",
                destination_connection_id=4027,
            )
        finally:
            await c.aclose()

        assert seen["body"]["destination_connection_id"] == 4027

    async def test_create_omits_destination_connection_id_when_unset(self):
        seen: dict = {}

        def handler(request: httpx.Request) -> httpx.Response:
            seen["body"] = json.loads(request.content)
            return httpx.Response(201, json=_CREATED)

        c = _client(handler)
        try:
            await c.create_transformation(
                "stg_orders",
                "SELECT id FROM {{ source('raw', 'orders') }}",
            )
        finally:
            await c.aclose()

        assert "destination_connection_id" not in seen["body"]

    async def test_update_puts_sql_body_and_tests_config(self):
        seen: dict = {}

        def handler(request: httpx.Request) -> httpx.Response:
            seen["method"] = request.method
            seen["path"] = request.url.path
            seen["body"] = json.loads(request.content)
            return httpx.Response(200, json=_UPDATED)

        c = _client(handler)
        try:
            body = await c.update_transformation(
                5,
                sql_body="SELECT id, status FROM {{ source('raw', 'orders') }}",
                tests_config=_TESTS,
            )
        finally:
            await c.aclose()

        assert body == _UPDATED
        assert seen["method"] == "PUT"
        assert seen["path"] == "/api/v1/transformations/5"
        assert seen["body"] == {
            "sql_body": "SELECT id, status FROM {{ source('raw', 'orders') }}",
            "tests_config": _TESTS,
        }
