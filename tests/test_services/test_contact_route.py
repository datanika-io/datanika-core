"""POST /api/contact sends one visitor message to the existing operator chat.

core#1745. The landing page posts JSON here. Nothing in this file calls the
live bot: the HTTP client is a fake, and the token is a test string.
"""

from __future__ import annotations

import logging
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool
from starlette.applications import Starlette
from starlette.testclient import TestClient

from datanika.models.base import Base
from datanika.models.contact_message import ContactMessage
from datanika.services import contact_routes
from datanika.services.contact_routes import contact_routes as routes
from datanika.services.rate_limit_service import RateLimitService
from tests.test_services.test_rate_limit_buckets import FakeRedis

ORIGIN = "https://datanika.io"
TOKEN = "contact-test-token"
CHAT = "contact-test-chat"
MESSAGE = "please-do-not-echo-this-body"
BOT_URL = f"https://api.telegram.org/bot{TOKEN}/sendMessage"


def _payload(**overrides: object) -> dict:
    body: dict = {
        "name": "Ada Lovelace",
        "email": "ada@example.com",
        "message": MESSAGE,
        "company_website": "",
    }
    body.update(overrides)
    return body


@pytest.fixture
def contact_engine():
    eng = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(eng, tables=[ContactMessage.__table__])
    yield eng
    eng.dispose()


@pytest.fixture
def posted(monkeypatch: pytest.MonkeyPatch, contact_engine):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", TOKEN)
    monkeypatch.setenv("TELEGRAM_CHAT_ID", CHAT)
    monkeypatch.setattr(contact_routes, "_limiter", RateLimitService(redis_client=FakeRedis()))

    def _session() -> Session:
        return Session(contact_engine)

    monkeypatch.setattr("datanika.db.get_sync_session", _session)
    email = MagicMock()
    email.send.return_value = True
    monkeypatch.setattr(contact_routes, "_email_service", lambda: email)
    http = MagicMock()
    http.post.return_value = MagicMock(status_code=200, text="telegram-body-must-not-leak")
    client_cm = MagicMock()
    client_cm.__enter__.return_value = http
    client_cm.__exit__.return_value = False
    with patch("datanika.services.contact_routes.httpx.Client", return_value=client_cm) as ctor:
        yield TestClient(Starlette(routes=routes)), ctor, http, email, contact_engine


def _rows(engine) -> list[ContactMessage]:
    with Session(engine) as session:
        return list(session.scalars(select(ContactMessage).order_by(ContactMessage.id)))


def _send(
    client: TestClient, body: dict | None = None, *, origin: str = ORIGIN, ip: str = "203.0.113.10"
):
    headers = {"origin": origin}
    if ip:
        headers["cf-connecting-ip"] = ip
    return client.post("/api/contact", json=_payload() if body is None else body, headers=headers)


def test_a_valid_message_is_sent_as_plain_text_and_not_echoed(posted) -> None:
    client, ctor, http, _email, _engine = posted
    resp = _send(
        client,
        _payload(bot_url="https://evil.example/send", chat_id="999", token="from-the-client"),
    )
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    assert MESSAGE not in resp.text
    assert TOKEN not in resp.text
    assert resp.headers["access-control-allow-origin"] == ORIGIN
    ctor.assert_called_once_with(timeout=10.0, follow_redirects=False, trust_env=False)
    http.post.assert_called_once()
    url = http.post.call_args.args[0]
    sent = http.post.call_args.kwargs["json"]
    assert url == BOT_URL
    assert sent["chat_id"] == CHAT
    assert "parse_mode" not in sent
    assert "Ada Lovelace" in sent["text"]
    assert "ada@example.com" in sent["text"]
    assert MESSAGE in sent["text"]
    assert TOKEN not in sent["text"]
    assert "evil.example" not in url
    assert sent["chat_id"] != "999"


def test_a_filled_honeypot_sends_nothing(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = _send(client, _payload(company_website="https://spam.example"))
    assert resp.status_code == 400
    assert resp.json() == {"error": "unavailable"}
    assert MESSAGE not in resp.text
    http.post.assert_not_called()
    email.send.assert_not_called()
    assert _rows(engine) == []


def test_a_bad_origin_sends_nothing(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = _send(client, origin="https://evil.example")
    assert resp.status_code == 403
    assert resp.json() == {"error": "unavailable"}
    assert "access-control-allow-origin" not in resp.headers
    http.post.assert_not_called()
    email.send.assert_not_called()
    assert _rows(engine) == []


def test_a_missing_origin_sends_nothing(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = client.post("/api/contact", json=_payload())
    assert resp.status_code == 403
    http.post.assert_not_called()
    email.send.assert_not_called()
    assert _rows(engine) == []


@pytest.mark.parametrize(
    "body",
    [
        {"email": "ada@example.com", "message": MESSAGE, "company_website": ""},
        {"name": "", "email": "ada@example.com", "message": MESSAGE, "company_website": ""},
        {"name": "Ada", "message": MESSAGE, "company_website": ""},
        {"name": "Ada", "email": "not-an-email", "message": MESSAGE, "company_website": ""},
        {"name": "Ada", "email": "ada@example.com", "company_website": ""},
        {"name": "Ada", "email": "ada@example.com", "message": "", "company_website": ""},
        {"name": "n" * 201, "email": "ada@example.com", "message": MESSAGE, "company_website": ""},
        {
            "name": "Ada",
            "email": "a" * 190 + "@example.com",
            "message": MESSAGE,
            "company_website": "",
        },
        {"name": "Ada", "email": "ada@example.com", "message": "m" * 2001, "company_website": ""},
        {"name": 1, "email": "ada@example.com", "message": MESSAGE, "company_website": ""},
        [],
    ],
)
def test_a_rejected_field_sends_nothing(posted, body) -> None:
    client, _ctor, http, email, engine = posted
    resp = _send(client, body)
    assert resp.status_code == 400
    assert resp.json() == {"error": "unavailable"}
    assert MESSAGE not in resp.text or body == []
    http.post.assert_not_called()
    email.send.assert_not_called()
    assert _rows(engine) == []


def test_the_token_never_appears_when_both_channels_fail(posted) -> None:
    client, _ctor, http, email, engine = posted
    http.post.return_value.status_code = 500
    http.post.return_value.text = f"Bad Request {TOKEN} chat {CHAT} {MESSAGE}"
    email.send.return_value = False
    resp = _send(client)
    assert resp.status_code == 503
    assert resp.json() == {"error": "unavailable"}
    assert TOKEN not in resp.text
    assert CHAT not in resp.text
    assert MESSAGE not in resp.text
    assert "Bad Request" not in resp.text
    rows = _rows(engine)
    assert len(rows) == 1
    assert rows[0].telegram_status == "failed"
    assert rows[0].email_status == "failed"


def test_a_transport_error_does_not_return_or_log_the_token(
    posted, caplog: pytest.LogCaptureFixture
) -> None:
    client, _ctor, http, email, engine = posted
    http.post.side_effect = RuntimeError(f"POST {BOT_URL} failed for {MESSAGE}")
    email.send.return_value = False
    with caplog.at_level(logging.DEBUG):
        resp = _send(client)
    assert resp.status_code == 503
    assert TOKEN not in resp.text
    assert MESSAGE not in resp.text
    assert TOKEN not in caplog.text
    assert MESSAGE not in caplog.text
    assert CHAT not in caplog.text
    assert "Ada Lovelace" not in caplog.text
    assert "ada@example.com" not in caplog.text
    rows = _rows(engine)
    assert len(rows) == 1


def test_the_message_body_is_not_logged_on_success(
    posted, caplog: pytest.LogCaptureFixture
) -> None:
    client, _ctor, _http, _email, _engine = posted
    with caplog.at_level(logging.DEBUG):
        resp = _send(client)
    assert resp.status_code == 200
    assert MESSAGE not in caplog.text
    assert "Ada Lovelace" not in caplog.text
    assert "ada@example.com" not in caplog.text


def test_a_second_message_from_the_same_address_sends_nothing(
    posted, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(contact_routes, "CONTACT_IP_LIMIT", 1)
    client, _ctor, http, email, engine = posted
    first = _send(client)
    second = _send(client, _payload(message="second-body"))
    assert first.status_code == 200
    assert second.status_code == 429
    assert second.json() == {"error": "unavailable"}
    assert "second-body" not in second.text
    http.post.assert_called_once()
    email.send.assert_called_once()
    assert len(_rows(engine)) == 1


def test_a_different_address_is_its_own_bucket(posted, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(contact_routes, "CONTACT_IP_LIMIT", 1)
    client, _ctor, http, email, engine = posted
    assert _send(client, ip="203.0.113.10").status_code == 200
    assert _send(client, ip="203.0.113.11").status_code == 200
    assert http.post.call_count == 2
    assert email.send.call_count == 2
    assert len(_rows(engine)) == 2


def test_a_missing_telegram_variable_still_sends_email(
    posted, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN")
    client, ctor, http, email, engine = posted
    resp = _send(client)
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    assert TOKEN not in resp.text
    ctor.assert_not_called()
    http.post.assert_not_called()
    email.send.assert_called_once()
    rows = _rows(engine)
    assert len(rows) == 1
    assert rows[0].telegram_status == "failed"
    assert rows[0].email_status == "sent"


def test_an_unnamed_client_sends_nothing(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = _send(client, ip="")
    assert resp.status_code == 400
    http.post.assert_not_called()
    email.send.assert_not_called()
    assert _rows(engine) == []


def test_an_ambiguous_forwarded_chain_sends_nothing(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = client.post(
        "/api/contact",
        json=_payload(),
        headers={"origin": ORIGIN, "x-forwarded-for": "203.0.113.8, 198.51.100.1"},
    )
    assert resp.status_code == 400
    http.post.assert_not_called()
    email.send.assert_not_called()
    assert _rows(engine) == []


def test_both_channels_succeed_and_the_row_is_stored(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = _send(client)
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    http.post.assert_called_once()
    email.send.assert_called_once()
    kwargs = email.send.call_args
    assert kwargs.args[0] == "info@datanika.io"
    assert kwargs.kwargs["reply_to"] == "ada@example.com"
    rows = _rows(engine)
    assert len(rows) == 1
    row = rows[0]
    assert row.name == "Ada Lovelace"
    assert row.email == "ada@example.com"
    assert row.message == MESSAGE
    assert row.created_at is not None
    assert row.telegram_status == "sent"
    assert row.email_status == "sent"
    assert not hasattr(row, "org_id") or getattr(row, "org_id", None) is None


def test_telegram_failure_still_sends_email_and_stores_the_row(posted) -> None:
    client, _ctor, http, email, engine = posted
    http.post.return_value.status_code = 500
    resp = _send(client)
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    email.send.assert_called_once()
    rows = _rows(engine)
    assert len(rows) == 1
    assert rows[0].telegram_status == "failed"
    assert rows[0].email_status == "sent"
    assert rows[0].message == MESSAGE


def test_a_non_ascii_sender_still_sends_email_with_reply_to(posted) -> None:
    client, _ctor, http, email, engine = posted
    resp = _send(client, _payload(email="用户@example.com"))
    assert resp.status_code == 200
    http.post.assert_called_once()
    email.send.assert_called_once()
    assert email.send.call_args.kwargs["reply_to"] == "用户@example.com"
    rows = _rows(engine)
    assert len(rows) == 1
    assert rows[0].email == "用户@example.com"
    assert rows[0].email_status == "sent"


def test_email_failure_still_sends_telegram_and_stores_the_row(posted) -> None:
    client, _ctor, http, email, engine = posted
    email.send.return_value = False
    resp = _send(client)
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    http.post.assert_called_once()
    rows = _rows(engine)
    assert len(rows) == 1
    assert rows[0].telegram_status == "sent"
    assert rows[0].email_status == "failed"
    assert rows[0].message == MESSAGE


def test_a_persist_failure_sends_nothing(posted, monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args, **_kwargs):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr("datanika.db.get_sync_session", boom)
    client, _ctor, http, email, _engine = posted
    resp = _send(client)
    assert resp.status_code == 503
    http.post.assert_not_called()
    email.send.assert_not_called()


def test_contact_messages_are_public_and_have_no_org_id() -> None:
    from datanika.migrations.helpers import PUBLIC_TABLES

    assert "contact_messages" in PUBLIC_TABLES
    assert "org_id" not in ContactMessage.__table__.c
    assert ContactMessage.__table__.c.id.primary_key


def test_options_from_the_site_sends_nothing(posted) -> None:
    client, _ctor, http, email, _engine = posted
    resp = client.options(
        "/api/contact",
        headers={"origin": ORIGIN, "access-control-request-method": "POST"},
    )
    assert resp.status_code == 204
    assert resp.headers["access-control-allow-origin"] == ORIGIN
    assert resp.headers["access-control-allow-methods"] == "POST"
    http.post.assert_not_called()


def test_options_from_another_origin_is_not_allowed(posted) -> None:
    client, _ctor, http, _email, _engine = posted
    resp = client.options("/api/contact", headers={"origin": "https://evil.example"})
    assert "access-control-allow-origin" not in resp.headers
    http.post.assert_not_called()


def test_the_app_mounts_the_contact_route() -> None:
    from pathlib import Path

    app = Path(__file__).resolve().parents[2] / "datanika" / "datanika.py"
    text = app.read_text(encoding="utf-8")
    assert "from datanika.services.contact_routes import contact_routes" in text
    assert "for _route in contact_routes:" in text
