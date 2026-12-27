"""Account session and credential updates.

Neutral names. The private tracker holds the rest.
"""

import base64
import hashlib
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest

from datanika.models.api_key import ApiKey
from datanika.models.mcp_oauth import OAuthClient, OAuthToken
from datanika.models.user import MemberRole, Membership, Organization
from datanika.services.api_key_service import ApiKeyService
from datanika.services.auth import AuthService
from datanika.services.email_change_service import EmailChangeService
from datanika.services.mcp_oauth import MCP_RESOURCE_PATH, McpOAuthService, read_only_scopes
from datanika.services.password_reset_service import PasswordResetService
from datanika.services.user_service import UserService
from tests.factories import make_org_admin

SECRET = "test-secret-key-for-account-session-updates"
_REDIRECT = "https://claude.ai/api/mcp/auth_callback"
_TEST_FERNET_KEY = base64.urlsafe_b64encode(b"0" * 32).decode()
_PUBLIC_BASE = "https://app.datanika.io"


@pytest.fixture
def auth():
    return AuthService(SECRET)


@pytest.fixture
def svc(auth):
    return UserService(auth)


@pytest.fixture
def user(db_session, svc):
    u = svc.register_user(db_session, "alice@example.com", "correct horse", "Alice")
    org = Organization(name="Alice Org", slug=f"alice-session-{u.id}")
    db_session.add(org)
    db_session.flush()
    db_session.add(Membership(user_id=u.id, org_id=org.id, role=MemberRole.OWNER))
    db_session.flush()
    return u, org


def _pkce(verifier: str = "a" * 64) -> tuple[str, str]:
    digest = hashlib.sha256(verifier.encode()).digest()
    challenge = base64.urlsafe_b64encode(digest).decode().rstrip("=")
    return verifier, challenge


class TestEndOtherSessions:
    def test_the_account_action_writes_the_session_stamp(self, db_session, svc, user):
        u, _org = user
        before = datetime.now(UTC) - timedelta(seconds=1)
        svc.end_other_sessions(db_session, u.id)
        db_session.flush()
        db_session.refresh(u)
        stamped = u.sessions_ended_at
        assert stamped is not None
        if stamped.tzinfo is None:
            stamped = stamped.replace(tzinfo=UTC)
        assert stamped >= before

    def test_a_token_minted_before_the_session_stamp_is_refused(self, auth, db_session, svc, user):
        u, org = user
        access = auth.create_access_token(u.id, org.id)
        payload = auth.decode_token(access, expected_type="access")
        u.sessions_ended_at = datetime.now(UTC) + timedelta(minutes=5)
        db_session.flush()
        assert svc.token_issued_before_password_change(u, payload) is True


class TestEmailUpdateEndsOtherSessions:
    def test_confirming_the_new_address_writes_the_session_stamp(self, db_session, svc, user):
        u, _org = user
        changes = EmailChangeService(svc)
        prepared = changes.prepare_change(db_session, u.id, "new-alice@example.com")
        assert prepared.token
        confirmed = changes.confirm_change(db_session, prepared.token)
        db_session.flush()
        db_session.refresh(u)
        assert confirmed is not None
        assert u.sessions_ended_at is not None


class TestPasswordUpdateRevokesMemberCredentials:
    def test_password_update_revokes_that_members_api_keys(self, db_session, svc, user):
        u, org = user
        key, raw = ApiKeyService().create_api_key(
            db_session,
            org.id,
            u.id,
            "Member key",
            scopes=["pipeline:read"],
            actor_user_id=u.id,
        )
        other = svc.register_user(db_session, "bob@example.com", "correct horse", "Bob")
        db_session.add(Membership(user_id=other.id, org_id=org.id, role=MemberRole.ADMIN))
        db_session.flush()
        other_key, other_raw = ApiKeyService().create_api_key(
            db_session,
            org.id,
            other.id,
            "Other member key",
            scopes=["pipeline:read"],
            actor_user_id=other.id,
        )
        svc.change_password(
            db_session, u.id, "a whole new password", current_password="correct horse"
        )
        db_session.flush()
        db_session.refresh(key)
        db_session.refresh(other_key)
        assert key.deleted_at is not None
        assert other_key.deleted_at is None
        assert ApiKeyService().authenticate_api_key(db_session, raw) is None
        assert ApiKeyService().authenticate_api_key(db_session, other_raw) is not None

    def test_password_reset_revokes_that_members_api_keys(self, db_session, svc, user):
        u, org = user
        key, raw = ApiKeyService().create_api_key(
            db_session,
            org.id,
            u.id,
            "Member key",
            scopes=["pipeline:read"],
            actor_user_id=make_org_admin(db_session, org.id),
        )
        reset = PasswordResetService(svc)
        token = reset.request_reset(db_session, "alice@example.com")
        assert reset.consume_token(db_session, token, "a brand new password") is not None
        db_session.flush()
        db_session.refresh(key)
        assert key.deleted_at is not None
        assert ApiKeyService().authenticate_api_key(db_session, raw) is None

    def test_password_update_revokes_that_members_mcp_grants(self, db_session, svc, user):
        u, org = user
        client = OAuthClient(
            client_id="mcp_session_client",
            client_name="Claude.ai",
            redirect_uris=[_REDIRECT],
        )
        db_session.add(client)
        db_session.flush()
        oauth = McpOAuthService(
            public_base_url=_PUBLIC_BASE, encryption_key_provider=lambda: _TEST_FERNET_KEY
        )
        _verifier, challenge = _pkce()
        grant, _code = oauth.grant_consent(
            db_session,
            client_id=client.client_id,
            org_id=org.id,
            user_id=u.id,
            redirect_uri=_REDIRECT,
            code_challenge=challenge,
            code_challenge_method="S256",
            scope=" ".join(read_only_scopes()),
            resource=f"{_PUBLIC_BASE}{MCP_RESOURCE_PATH}",
        )
        db_session.flush()
        tokens = oauth.exchange_code(
            db_session,
            code=_code,
            code_verifier=_verifier,
            redirect_uri=_REDIRECT,
        )
        db_session.flush()
        svc.change_password(
            db_session, u.id, "a whole new password", current_password="correct horse"
        )
        db_session.flush()
        db_session.refresh(grant)
        assert grant.revoked_at is not None
        live_tokens = (
            db_session.query(OAuthToken)
            .filter(OAuthToken.grant_id == grant.id, OAuthToken.revoked_at.is_(None))
            .all()
        )
        assert live_tokens == []
        minted = db_session.get(ApiKey, grant.api_key_id)
        assert minted is not None
        assert minted.deleted_at is not None
        assert oauth.resolve_access_token(db_session, tokens["access_token"]) is None


class TestPasswordUpdateNotifiesTheAccountOwner:
    def test_password_update_queues_mail_to_the_account_owner(self, db_session, svc, user):
        u, _org = user
        queued = []

        def _delay(to):
            queued.append(to)
            return None

        with patch(
            "datanika.tasks.email_tasks.send_password_changed_email_task.delay",
            side_effect=_delay,
        ):
            svc.notify_password_updated(db_session, u)

        assert queued == ["alice@example.com"]

    def test_password_reset_queues_mail_to_the_account_owner(self, db_session, svc, user):
        queued = []

        def _delay(to):
            queued.append(to)
            return None

        u, _org = user
        reset = PasswordResetService(svc)
        token = reset.request_reset(db_session, "alice@example.com")
        consumed = reset.consume_token(db_session, token, "a brand new password")
        assert consumed is not None
        with patch(
            "datanika.tasks.email_tasks.send_password_changed_email_task.delay",
            side_effect=_delay,
        ):
            svc.notify_password_updated(db_session, consumed)

        assert queued == ["alice@example.com"]
