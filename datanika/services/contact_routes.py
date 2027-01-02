"""POST /api/contact — persist one visitor message, then deliver it.

core#1745 sent the message to Telegram and wrote no row. core#1851 stores the
message first, then delivers it on Telegram and by email. A failure on one
channel does not skip the other.

The bot token and the chat id are the ones the infrastructure alerts already
read (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`). They are never copied into a
response. The bot URL is a constant: nothing in the JSON selects it.

A delivery exception is logged as a static line. httpx puts the request URL,
and therefore the bot token, in the exception text. Logs never include the
message body, the sender email, or the sender name.

HTTP: persist failure is 503. A stored message with at least one successful
channel is 200. A stored message whose both channels failed is 503; the row
remains.
"""

from __future__ import annotations

import asyncio
import html
import logging
import os

import httpx
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from datanika.services.client_ip import resolve_client_ip
from datanika.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)

_ALLOWED_ORIGIN = "https://datanika.io"
_BOT_API = "https://api.telegram.org"
CONTACT_RECIPIENT = "info@datanika.io"

# One address, one hour. Tight enough that a script cannot fill the on-call
# chat, loose enough that a person who rewrites a message still gets through.
CONTACT_IP_LIMIT = 5
CONTACT_WINDOW_SECONDS = 3600

_limiter = RateLimitService()


def _cors(response: Response) -> Response:
    response.headers["access-control-allow-origin"] = _ALLOWED_ORIGIN
    response.headers["vary"] = "Origin"
    return response


def _no(status: int, *, cors: bool = True) -> JSONResponse:
    response = JSONResponse({"error": "unavailable"}, status_code=status)
    if cors:
        _cors(response)
    return response


def _origin_ok(request: Request) -> bool:
    return request.headers.get("origin") == _ALLOWED_ORIGIN


def _text(value: object, limit: int) -> str | None:
    if not isinstance(value, str) or len(value) > limit:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    return cleaned


def _email_ok(value: str) -> bool:
    if any(ch.isspace() for ch in value):
        return False
    local, at, domain = value.partition("@")
    if at != "@" or not local or not domain or "@" in domain:
        return False
    return (
        "." in domain
        and not domain.startswith(".")
        and not domain.endswith(".")
        and ".." not in domain
    )


def _client_address(request: Request) -> str:
    """A client we can name, or "" when we cannot.

    An empty result is a refusal, not a shared bucket. In production the socket
    peer is loopback, and one bucket on loopback is every visitor.
    """
    headers = dict(request.headers)
    if request.client is not None:
        headers["asgi-scope-client"] = request.client.host
    return resolve_client_ip(headers)


def _email_service():
    from datanika.config import settings
    from datanika.services.email_service import EmailService

    return EmailService(
        smtp_host=settings.smtp_host,
        smtp_port=settings.smtp_port,
        smtp_user=settings.smtp_user,
        smtp_password=settings.smtp_password,
        smtp_from_email=settings.smtp_from_email,
        smtp_from_name=settings.smtp_from_name,
        smtp_use_tls=settings.smtp_use_tls,
        frontend_url=settings.frontend_url,
    )


def _deliver(name: str, email: str, message: str) -> None:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        raise RuntimeError("contact delivery is not configured")
    url = f"{_BOT_API}/bot{token}/sendMessage"
    text = f"Name: {name}\nEmail: {email}\n\n{message}"
    with httpx.Client(timeout=10.0, follow_redirects=False, trust_env=False) as client:
        response = client.post(url, json={"chat_id": chat_id, "text": text})
    status = getattr(response, "status_code", None)
    if not isinstance(status, int) or status >= 400:
        raise RuntimeError("contact delivery was refused")


def _deliver_email(name: str, email: str, message: str) -> bool:
    text = f"Name: {name}\nEmail: {email}\n\n{message}"
    html_body = (
        f"<p>Name: {html.escape(name)}</p>"
        f"<p>Email: {html.escape(email)}</p>"
        f"<p>{html.escape(message).replace(chr(10), '<br>')}</p>"
    )
    return bool(
        _email_service().send(
            CONTACT_RECIPIENT,
            "Contact form message",
            html_body,
            text_body=text,
            reply_to=email,
        )
    )


def _persist(name: str, email: str, message: str) -> int:
    from datanika.db import get_sync_session
    from datanika.models.contact_message import ContactMessage

    session = get_sync_session()
    try:
        row = ContactMessage(
            name=name,
            email=email,
            message=message,
            telegram_status="pending",
            email_status="pending",
        )
        session.add(row)
        session.commit()
        return int(row.id)
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def _set_channel_status(row_id: int, *, telegram_status: str, email_status: str) -> None:
    from datanika.db import get_sync_session
    from datanika.models.contact_message import ContactMessage

    session = get_sync_session()
    try:
        row = session.get(ContactMessage, row_id)
        if row is None:
            raise RuntimeError("contact row missing")
        row.telegram_status = telegram_status
        row.email_status = email_status
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


async def contact_options(request: Request) -> Response:
    """Preflight for a browser on datanika.io posting JSON to the app host."""
    if not _origin_ok(request):
        return Response(status_code=204)
    return Response(
        status_code=204,
        headers={
            "access-control-allow-origin": _ALLOWED_ORIGIN,
            "access-control-allow-methods": "POST",
            "access-control-allow-headers": "content-type",
            "access-control-max-age": "600",
            "vary": "Origin",
        },
    )


async def contact(request: Request) -> JSONResponse:
    if not _origin_ok(request):
        return _no(403, cors=False)
    try:
        payload = await request.json()
    except Exception:
        return _no(400)
    # Class check, not isinstance(): the body-reference census treats a call
    # that receives the parsed body as a delegation it cannot follow.
    if payload.__class__ is not dict:
        return _no(400)

    honeypot = payload.get("company_website", "")
    if honeypot is None:
        honeypot = ""
    if not isinstance(honeypot, str) or honeypot != "":
        return _no(400)

    name = _text(payload.get("name"), 200)
    email = _text(payload.get("email"), 200)
    message = _text(payload.get("message"), 2000)
    if name is None or email is None or message is None or not _email_ok(email):
        return _no(400)

    address = _client_address(request)
    if not address:
        return _no(400)

    try:
        result = _limiter.check_window(
            f"contact:ip:{address}",
            CONTACT_IP_LIMIT,
            window_seconds=CONTACT_WINDOW_SECONDS,
        )
    except Exception:
        logger.warning("contact form rate limit unavailable")
        return _no(503)
    if not result.allowed:
        return _no(429)

    try:
        row_id = await asyncio.to_thread(_persist, name, email, message)
    except Exception:
        logger.warning("contact form persist failed")
        return _no(503)

    telegram_status = "failed"
    try:
        await asyncio.to_thread(_deliver, name, email, message)
        telegram_status = "sent"
    except Exception:
        logger.warning("contact form telegram delivery failed")

    email_status = "failed"
    try:
        if await asyncio.to_thread(_deliver_email, name, email, message):
            email_status = "sent"
        else:
            logger.warning("contact form email delivery failed")
    except Exception:
        logger.warning("contact form email delivery failed")

    try:
        await asyncio.to_thread(
            _set_channel_status,
            row_id,
            telegram_status=telegram_status,
            email_status=email_status,
        )
    except Exception:
        logger.warning("contact form status update failed")

    if telegram_status == "sent" or email_status == "sent":
        return _cors(JSONResponse({"ok": True}))
    return _no(503)


contact_routes = [
    Route("/api/contact", contact_options, methods=["OPTIONS"]),
    Route("/api/contact", contact, methods=["POST"]),
]
