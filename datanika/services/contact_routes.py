"""POST /api/contact — one visitor message to the existing operator chat.

core#1745. The landing page posts here. This is not an API-key route and it
does not meter a run or write a row.

The bot token and the chat id are the ones the infrastructure alerts already
read (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`). They are never copied into a
response. The bot URL is a constant: nothing in the JSON selects it.

A delivery exception is logged as a static line. httpx puts the request URL,
and therefore the bot token, in the exception text.
"""

from __future__ import annotations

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
        _deliver(name, email, message)
    except Exception:
        logger.warning("contact form delivery failed")
        return _no(503)
    return _cors(JSONResponse({"ok": True}))


contact_routes = [
    Route("/api/contact", contact_options, methods=["OPTIONS"]),
    Route("/api/contact", contact, methods=["POST"]),
]
