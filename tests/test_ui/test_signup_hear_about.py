"""Signup shows an optional hear-about field that cannot block account creation."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from datanika.ui.pages.signup import signup_page
from datanika.ui.state.auth_state import AuthState

_I18N = Path(__file__).resolve().parents[2] / "datanika" / "i18n"
_LOCALES = ("en", "ru", "el", "de", "fr", "es", "zh", "ar", "sr")
_KEYS = (
    "auth.hear_about",
    "auth.hear_about.skip",
    "auth.hear_about.search",
    "auth.hear_about.colleague",
    "auth.hear_about.social",
    "auth.hear_about.blog",
    "auth.hear_about.ai_assistant",
    "auth.hear_about.other",
)


def _walk(node):
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from _walk(value)


def _props(node: dict) -> dict[str, str]:
    parsed = {}
    for prop in node.get("props", []) or []:
        if ":" not in prop:
            continue
        key, _, value = prop.partition(":")
        parsed[key.strip().strip('"')] = value.strip()
    return parsed


def _rendered_signup() -> str:
    return str(signup_page().render())


def test_signup_page_has_optional_hear_about_select():
    rendered = signup_page().render()
    named = []
    required_flags = []
    for node in _walk(rendered):
        props = _props(node)
        name = props.get("name", "").strip('"')
        if name == "hear_about":
            named.append(node)
            required_flags.append(props.get("required", "false"))
    assert named, "signup form has no hear_about control"
    assert all(flag in {"false", "False", ""} for flag in required_flags)


def test_signup_page_offers_ai_assistant():
    blob = _rendered_signup()
    assert "ai_assistant" in blob
    assert "auth.hear_about.ai_assistant" in blob or "AI assistant" in blob


def test_hear_about_strings_exist_in_every_locale():
    missing = []
    for locale in _LOCALES:
        data = json.loads((_I18N / f"{locale}.json").read_text(encoding="utf-8"))
        for key in _KEYS:
            if key not in data or not str(data[key]).strip():
                missing.append(f"{locale}:{key}")
    assert not missing, missing


def test_english_ai_assistant_option_is_named():
    data = json.loads((_I18N / "en.json").read_text(encoding="utf-8"))
    assert data["auth.hear_about.ai_assistant"] == "AI assistant"
    assert data["auth.hear_about"] == "How did you hear about Datanika?"


def _signup_harness(user_id: int, email: str, full_name: str):
    user = SimpleNamespace(id=user_id, email=email, full_name=full_name)
    fake_svc = MagicMock()
    fake_svc.account_address.return_value = (email, full_name)
    fake_svc.register_user.return_value = user
    fake_svc.create_org.return_value = SimpleNamespace(
        id=user_id * 10, name=f"{full_name}'s Org", slug=f"org-{user_id}"
    )
    fake_svc.authenticate.return_value = {
        "access_token": "a",
        "refresh_token": "r",
        "user": user,
    }
    state = SimpleNamespace(
        auth_error="",
        signup_blocked="",
        invite_notice="",
        verification_mail_state="",
        router=SimpleNamespace(page=SimpleNamespace(params={})),
        current_user=None,
        current_org=None,
        user_orgs=[],
        current_role="",
        access_token="",
        refresh_token="",
        _revalidate_session=lambda: False,
        _client_ip=lambda: "",
        _get_user_service=lambda: fake_svc,
        _accept_signup_invitation=lambda session, token, uid: None,
        _post_auth_redirect_target=lambda: "/",
    )
    return state, fake_svc


def _run_signup(state, form_data: dict):
    session_cm = MagicMock()
    session_cm.__enter__.return_value = MagicMock()
    session_cm.__exit__.return_value = False
    with (
        patch("datanika.ui.state.auth_state.CaptchaService") as captcha,
        patch("datanika.ui.state.auth_state.get_sync_session", return_value=session_cm),
        patch("datanika.ui.state.auth_state._allow", return_value=True),
        patch(
            "datanika.ui.state.auth_state.request_email_verification",
            return_value=SimpleNamespace(value="sent"),
        ),
        patch("datanika.ui.state.auth_state.AuthService") as auth_cls,
    ):
        captcha.return_value.verify.return_value = True
        auth_cls.return_value.create_access_token.return_value = "token"
        return AuthState.signup.fn(state, form_data)


def test_signup_passes_hear_about_to_register_user():
    state, fake_svc = _signup_harness(7, "pat@example.com", "Pat")
    _run_signup(
        state,
        {
            "email": "pat@example.com",
            "password": "pw12345678",
            "full_name": "Pat",
            "captcha_token": "tok",
            "hear_about": "ai_assistant",
        },
    )
    assert fake_svc.register_user.called
    kwargs = fake_svc.register_user.call_args
    passed = list(kwargs.args) + list(kwargs.kwargs.values())
    assert "ai_assistant" in passed
    assert state.auth_error == ""


def test_signup_without_hear_about_still_registers():
    state, fake_svc = _signup_harness(8, "lee@example.com", "Lee")
    _run_signup(
        state,
        {
            "email": "lee@example.com",
            "password": "pw12345678",
            "full_name": "Lee",
            "captcha_token": "tok",
        },
    )
    assert fake_svc.register_user.called
    assert state.auth_error == ""
