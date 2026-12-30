"""Optional signup attribution stored for funnel analysis (core#1837)."""

import pytest

from datanika.models.user import User
from datanika.services.auth import AuthService
from datanika.services.user_service import UserService


@pytest.fixture
def svc():
    return UserService(AuthService(secret_key="test-secret-key-for-hear-about"))


def test_register_user_without_hear_about_succeeds(svc, db_session):
    user = svc.register_user(db_session, "plain@example.com", "plain password", "Plain")
    stored = db_session.get(User, user.id)
    assert stored is not None
    assert stored.hear_about is None


def test_register_user_stores_ai_assistant(svc, db_session):
    user = svc.register_user(
        db_session,
        "agent@example.com",
        "agent password",
        "Agent",
        hear_about="ai_assistant",
    )
    stored = db_session.get(User, user.id)
    assert stored is not None
    assert stored.hear_about == "ai_assistant"


def test_empty_hear_about_does_not_block_signup(svc, db_session):
    user = svc.register_user(
        db_session,
        "skip@example.com",
        "skip password",
        "Skip",
        hear_about="",
    )
    stored = db_session.get(User, user.id)
    assert stored is not None
    assert stored.hear_about is None


def test_unknown_hear_about_does_not_block_signup(svc, db_session):
    user = svc.register_user(
        db_session,
        "odd@example.com",
        "odd password",
        "Odd",
        hear_about="not-a-listed-source",
    )
    stored = db_session.get(User, user.id)
    assert stored is not None
    assert stored.hear_about is None
