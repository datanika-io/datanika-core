"""Authentication state — login, signup, logout, org switching."""

import logging
import re

import reflex as rx
from pydantic import BaseModel

from datanika.config import settings
from datanika.hooks import collect_events
from datanika.services.auth import AuthService
from datanika.services.auth_redirects import AUTH_ERROR_KEYS
from datanika.services.auth_redirects import TEMPLATE_SLUG_RE as _TEMPLATE_SLUG_RE
from datanika.services.auth_redirects import safe_next_path as _safe_next_path
from datanika.services.captcha_service import CaptchaService
from datanika.services.client_ip import resolve_client_ip
from datanika.services.email_verification import request_email_verification
from datanika.services.rate_limit_service import RateLimitService
from datanika.services.signup_conversion import claim_signup_completed
from datanika.services.user_service import UserService, UserServiceError
from datanika.ui.state.base_state import check_role_hierarchy, get_sync_session

logger = logging.getLogger(__name__)

# Bounding the /signup account-existence oracle (core#639,
# docs/specs/SPEC_SIGNUP_ENUMERATION.md). A copy of the shipped
# password_reset_state.py:35-51 pattern, with different numbers.
#
# 🚨 **A bound is not opacity.** /signup still answers "does this address have
# an account?" — deliberately, per #128, because a form that refuses without
# saying why is worse for the user. This makes **bulk** enumeration expensive.
# It does nothing against a **targeted** query: "does alice@bigcorp.com have an
# account?" is one request, and one request is under any limit worth having.
# Only option 2 in the spec (accept the submission either way and mail the
# address) closes that, and it stays deferred. #639 remains open after this.
_limiter = RateLimitService()

# D3. Signup is not password reset: a person signs up **once, ever**, so the
# per-address dimension is nearly meaningless and the per-IP dimension carries
# the weight. 10/IP matches the reset IP limit deliberately.
#
# ⚠️ The per-IP limit is the one that will need revisiting, and the trigger is
# corporate NAT rather than attack volume: ten colleagues registering from one
# office in one hour is a plausible good outcome and an indistinguishable one.
# Do not raise it pre-emptively; let the first support ticket move it. The 10
# is copied from a route with a different usage shape, not measured.
_SIGNUP_IP_LIMIT = 10
_SIGNUP_EMAIL_LIMIT = 3
_SIGNUP_WINDOW = 3600


def _allow(bucket: str, limit: int) -> bool:
    """Whether ``bucket`` is under its hourly limit.

    Redis failures **propagate**; the caller turns them into the generic
    unavailable state. D4: failing closed here forfeits nothing that is not
    already lost, because since core#646 Redis holds Reflex session state — with
    Redis down a user who registered could not stay signed in anyway — and the
    alternative is the limiter silently disappearing during exactly the incident
    an attacker would pick.
    """
    return _limiter.check_window(bucket, limit, window_seconds=_SIGNUP_WINDOW).allowed


# The Option C template-slug pattern and the ``?next=`` open-redirect guard used by
# ``_post_auth_redirect_target`` live in ``services/auth_redirects.py`` (core#624): the OAuth
# callback is a backend route that now applies the same checks, and a service cannot import
# from the UI layer. Imported above under their historical private names.


class UserInfo(BaseModel):
    id: int = 0
    email: str = ""
    full_name: str = ""


class OrgInfo(BaseModel):
    id: int = 0
    name: str = ""
    slug: str = ""


def _slugify(text: str) -> str:
    """Simple slug from text: lowercase, replace non-alnum with hyphens.

    🚨 **Do not use this for an organization slug.** A slug is an identifier —
    unique-constrained, in URLs, and matched by the SSO callback — so deriving one from a
    person's name publishes that name in a durable key that erasing ``users.full_name``
    does not reach (core#655 D4). Org slugs are ``org-{user.id}``.

    Kept because it is a general helper and the template-slug plumbing above is unrelated
    to people's names; ``test_auth_state.py`` asserts signup no longer calls it.
    """
    slug = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return slug or "org"


class AuthState(rx.State):
    access_token: str = ""
    refresh_token: str = ""
    current_user: UserInfo = UserInfo()
    current_org: OrgInfo = OrgInfo()
    user_orgs: list[OrgInfo] = []
    current_role: str = ""

    auth_error: str = ""
    # Set by ``BaseState._check_role`` when a mutating handler finds the session
    # has ended (#673). It lives here, not on ``BaseState``, on purpose: every
    # substate gets its *own* copy of an inherited var, so a flag set on
    # ``ApiKeyState`` is invisible to ``page_layout``. ``AuthState`` is one
    # object, and the layout already reads it.
    #
    # ⚠️ Distinct from ``show_session_expired``, which reads ``?expired=1`` on
    # ``/login`` — that is the *page-load* path (#671), where the tab navigates
    # and can carry a query parameter. A handler cannot navigate, so it has to
    # leave a mark on the state the layout can see.
    session_expired: bool = False
    # Why the most recent mutating action was refused (#744). Here for the same
    # reason as ``session_expired`` — an inherited var is copied per substate,
    # so a value written on ``UploadState`` is invisible to ``page_layout``.
    #
    # Unlike ``session_expired``, that copying **is** the defect rather than a
    # constraint working around it: ``_check_role`` recorded the refusal in
    # ``self.error_message``, and 10 of the 15 state classes that assign
    # ``error_message`` are rendered by no page or component at all (#887).
    # ``uploads.py`` is one of them, so pressing Run without the editor role
    # created no row, raised no error and displayed nothing.
    #
    # ⚠️ Deliberately NOT set when the session has ended. That path already has
    # ``signed_out_panel``, and "Permission denied. Requires editor role or
    # higher." sends somebody who needs to sign in to go and ask an admin for
    # access they already have (#673 AC3).
    action_error: str = ""
    invite_email: str = ""
    # What happened to the confirmation mail on the most recent signup (core#700).
    # One of VerificationMailResult's values, or "" when nothing has been attempted.
    # Until this existed a successful send and a failed one were the same event to
    # every surface a person can see, and the only proof either way was opening an
    # inbox by hand.
    verification_mail_state: str = ""
    # Why /signup refused before it looked anything up (core#639). One of
    # "rate_limited" | "unavailable", or "" when nothing refused it.
    #
    # A **bounded flag**, not a message, for the reason ``auth_error_reason``
    # is one: the page renders a translated sentence chosen by this value and
    # never the value itself. It is separate from ``auth_error`` because the
    # refusal must be byte-identical whether or not the address has an account
    # (SPEC_SIGNUP_ENUMERATION D5) — sharing a free-text var with the #128
    # verbatim "Email already exists" is how that property gets lost.
    signup_blocked: str = ""
    # What happened to an invitation token supplied at signup (core#981). One of
    # "not_applied", or "" when no token was supplied or it was applied.
    #
    # A **bounded flag**, not a sentence, for the same reason as
    # ``signup_blocked`` above: the page renders a translated string chosen by
    # this value. `test_message` on /connections is the counter-example —
    # rendered raw from the service, so all nine locales read it in English.
    #
    # ⚠️ Deliberately one value rather than one per cause. Expired, already
    # used, cancelled and issued-to-another-address all call for the same
    # action — ask for a new invitation — and naming which one it was tells an
    # unauthenticated caller something about a token they may not own.
    invite_notice: str = ""

    def clear_auth_error(self):
        self.auth_error = ""
        self.signup_blocked = ""

    def _client_ip(self) -> str:
        """The caller's address, or "" when it cannot be established (core#639).

        Empty means the IP bucket is **skipped**, never bucketed on a
        placeholder. See ``services/client_ip.py``: in production every socket
        peer is 127.0.0.1, so a limiter that trusts it locks out the whole
        internet on the eleventh signup — and that failure cannot reproduce in
        dev, where there is no proxy and the limiter looks like it works.
        """
        try:
            return resolve_client_ip(dict(self.router.headers.raw_headers))
        except Exception:
            return ""

    def _write_auth_audit(self, org_id: int, user_id: int | None, action) -> None:
        """One authentication audit, plus the client address when we can name it.

        ``AuditAction(action)`` is the chokepoint the call-site sweep recognises:
        a value that is not one of the six members raises here, and the caller's
        swallow logs it, instead of a new enum member landing in a column the
        previously deployed container cannot read.
        """
        from datanika.models.audit_log import AuditAction
        from datanika.services.audit_service import AuditService, record_client_address

        with get_sync_session() as audit_session:
            log = AuditService().log_action(
                audit_session,
                org_id,
                user_id,
                AuditAction(action),
                "session",
            )
            record_client_address(audit_session, log.id, self._client_ip())
            audit_session.commit()

    def _audit_failed_sign_in(self, email: str) -> None:
        """A rejected password for an account we can place in an org.

        An unknown address has no org to hang the row on, and inventing one
        would name a tenant the attempt never reached. The address, when the
        resolver returns one, goes to the sidecar only.
        """
        from datanika.models.audit_log import AuditAction

        try:
            svc = self._get_user_service()
            with get_sync_session() as session:
                user = svc.get_user_by_email(session, email)
                if user is None:
                    return
                orgs = svc.get_user_orgs(session, user.id)
                if not orgs:
                    return
                org_id = orgs[0].id
                user_id = user.id
            self._write_auth_audit(org_id, user_id, AuditAction.LOGIN)
        except Exception:
            logger.exception("Audit write failed and was dropped: action=LOGIN outcome=failed")

    def prefill_invite_email(self):
        """Pre-fill email from invite link query param."""
        email = self.router.page.params.get("email", "")
        if email:
            self.invite_email = email

    @rx.var
    def is_authenticated(self) -> bool:
        return self.access_token != ""

    @rx.var
    def show_reset_done(self) -> bool:
        """Whether /login arrived from a completed password reset (core#623).

        The reset flow lands here signed out rather than signing the user in —
        an emailed link that produces a live session makes the email itself a
        bearer credential. This is the callout that tells them it worked, and it
        matches how ``verify_email`` and ``accept_invite`` already flag success.
        """
        return self.router.page.params.get("reset", "") == "1"

    @rx.var
    def show_session_expired(self) -> bool:
        """Whether /login arrived from a session that timed out (#671).

        Set only when a session actually ended — ``check_auth`` distinguishes a
        timed-out session from a visitor who was never signed in, because
        telling the second group their session expired is confusing.
        """
        return self.router.page.params.get("expired", "") == "1"

    @rx.var
    def show_link_blocked(self) -> bool:
        """Whether a social login was refused because the local account is unproven.

        A **bounded flag**, not the message: the backend route that sets it is a
        Starlette redirect, so it cannot write ``auth_error`` (server-side state
        the redirect never touches), and rendering free text out of the query
        string would put a phishing surface on the sign-in page. Same shape as
        ``?reset=1`` and ``?expired=1``, for the same reason.
        """
        return self.router.page.params.get("link_blocked", "") == "1"

    @rx.var
    def auth_error_reason(self) -> str:
        """The ``?auth_error=`` slug, or "" when it is not one we publish (#686).

        A **whitelist**, not a passthrough. The page renders a translated sentence chosen
        by this slug; it never renders the query string itself. Under the previous
        free-text parameter anyone could send a link that put their own text inside our
        sign-in card, under our logo, in our styling.
        """
        reason = self.router.page.params.get("auth_error", "")
        return reason if reason in AUTH_ERROR_KEYS else ""

    @rx.var
    def show_email_verified(self) -> bool:
        """Whether /login arrived from a completed email confirmation (#700, #659)."""
        return self.router.page.params.get("verified", "") == "1"

    @rx.var
    def show_verify_error(self) -> bool:
        """Whether the confirmation link was invalid, expired, or failed to apply (#700).

        Sent by three separate branches of ``verify_email``; one message covers all of
        them because the remedy is identical - sign in and ask for a new link.
        """
        return self.router.page.params.get("verify_error", "") == "1"

    @rx.var
    def show_invite_accepted(self) -> bool:
        """Whether an invitation was accepted and the user should now sign in (#659).

        The happy path already worked *silently*: ``org_id`` on the same redirect is read
        below and switches the session into the invited org. Only the acknowledgement was
        missing.
        """
        return self.router.page.params.get("invite_accepted", "") == "1"

    @rx.var
    def show_invite_error(self) -> bool:
        """Whether an invitation link failed (#659).

        The costly one. An invitee has no account, no error, and no reason not to click
        the same dead link again - and the person who invited them gets no signal either.
        """
        return self.router.page.params.get("invite_error", "") == "1"

    @rx.var
    def org_id(self) -> int:
        return self.current_org.id if self.current_org.id else 0

    @rx.var
    def can_edit(self) -> bool:
        """Whether the current member may create/edit/run resources (editor+).

        Mirrors the ``_check_role("editor")`` gate on the create/edit/run/toggle
        state handlers so the UI hides controls the member cannot use. Enforcement
        still lives in the handlers — this only governs visibility (see #313).
        """
        return check_role_hierarchy(self.current_role, "editor")

    @rx.var
    def can_delete(self) -> bool:
        """Whether the current member may delete resources (admin+).

        Mirrors the ``_check_role("admin")`` gate on the delete handlers.
        """
        return check_role_hierarchy(self.current_role, "admin")

    @rx.var
    def can_administer(self) -> bool:
        """Whether the current member may manage org-level facilities (admin+).

        API keys, notification channels and backup export are **not** tenant
        resources — they are levers on the organisation itself, and every one of
        their handlers gates on ``_check_role("admin")``, including the *create*
        ones. ``can_edit`` (editor) is therefore too weak to gate them: an editor
        given the API-keys create form gets a Create button that always fails,
        which is core#658's defect exactly.

        ⚠️ **Same threshold as** :attr:`can_delete`, deliberately, and this is a
        duplicate predicate rather than an alias. They answer two different
        questions — *may I destroy a row?* and *may I operate the organisation?*
        — which happen to have one answer under today's role table. Aliasing
        them would mean the next change to either has to be made by someone who
        first notices they were ever distinct. Both are checked against
        ``check_role_hierarchy(..., "admin")`` by
        ``tests/test_ui/test_rbac_ui_visibility.py::TestVisibilityVars``, so a
        drift in either direction is a test failure rather than a reading.
        """
        return check_role_hierarchy(self.current_role, "admin")

    def _get_user_service(self) -> UserService:
        auth = AuthService(settings.secret_key)
        return UserService(auth)

    def _post_auth_redirect_target(self) -> str:
        """Return the path to redirect to after a successful login/signup.

        ``?next=<path>`` wins when present and same-site: it means the user was
        pulled out of a flow to authenticate and has somewhere specific to go
        back to. See ``_safe_next_path`` for why the shape is checked.

        Otherwise, a well-formed ``?template=<slug>`` query parameter (from a
        public ``datanika.io/templates/<slug>`` landing page CTA) redirects to
        ``/connections?template=<slug>`` so
        ``ConnectionState.load_template_from_query`` prefills the form.
        Failing both, the dashboard root.

        Slugs are validated against ``_TEMPLATE_SLUG_RE`` to avoid an
        open-redirect vector. Unknown-but-well-formed slugs pass through;
        ConnectionState silently ignores them downstream.
        """
        nxt = _safe_next_path(self.router.page.params.get("next", ""))
        if nxt:
            return nxt

        slug = self.router.page.params.get("template", "")
        # ``fullmatch``, not ``match``: the pattern ends in ``$``, which also matches just before a
        # trailing newline, so ``match`` let ``"slug\n"`` through into the redirect (core#624).
        if not slug or not _TEMPLATE_SLUG_RE.fullmatch(slug):
            return "/"
        return f"/connections?template={slug}"

    def _load_current_role(self, user_id: int, org_id: int):
        """Load the user's role for the given org from the membership table."""
        from sqlalchemy import select

        from datanika.models.user import Membership
        from datanika.ui.state.base_state import get_sync_session

        with get_sync_session() as session:
            membership = session.execute(
                select(Membership).where(
                    Membership.user_id == user_id,
                    Membership.org_id == org_id,
                    Membership.deleted_at.is_(None),
                )
            ).scalar_one_or_none()
            self.current_role = membership.role.value if membership else ""

    def login(self, form_data: dict):
        self.auth_error = ""
        email = (form_data.get("email") or "").strip()
        password = form_data.get("password") or ""
        if not email or not password:
            self.auth_error = "Email and password are required"
            return

        captcha_token = form_data.get("captcha_token", "")
        if not CaptchaService().verify(captcha_token, "login"):
            self.auth_error = "CAPTCHA verification failed. Please try again."
            return

        # Authenticate against DB
        svc = self._get_user_service()
        try:
            with get_sync_session() as session:
                result = svc.authenticate(session, email, password)
                if result is not None:
                    user = result["user"]
                    user_id = user.id
                    user_email, user_name = svc.account_address(session, user)
                    access_token = result["access_token"]
                    refresh_token = result["refresh_token"]
                    orgs = [
                        OrgInfo(id=o.id, name=o.name, slug=o.slug)
                        for o in svc.get_user_orgs(session, user.id)
                    ]
        except Exception:
            self.auth_error = "Login failed. Please try again."
            return

        if result is None:
            self.auth_error = "Invalid email or password"
            self._audit_failed_sign_in(email)
            return

        # Audit login
        try:
            from datanika.models.audit_log import AuditAction

            org_id_for_audit = orgs[0].id if orgs else 0
            self._write_auth_audit(org_id_for_audit, user_id, AuditAction.LOGIN)
        except Exception:
            # Deliberate swallow, loud failure (core#723): a broken audit write
            # must not stop a login, but it must not vanish either.
            logger.exception("Audit write failed and was dropped: action=LOGIN user=%s", user_id)

        # Apply auth state
        self.access_token = access_token
        self.refresh_token = refresh_token
        self.current_user = UserInfo(id=user_id, email=user_email or "", full_name=user_name or "")
        self.user_orgs = orgs

        auth = AuthService(settings.secret_key)

        # If redirected from invite acceptance, switch to the invited org
        invite_org_id = self.router.page.params.get("org_id", "")
        if invite_org_id:
            try:
                target_org_id = int(invite_org_id)
                for o in self.user_orgs:
                    if o.id == target_org_id:
                        self.current_org = o
                        self.access_token = auth.create_access_token(user_id, target_org_id)
                        self._load_current_role(user_id, target_org_id)
                        return rx.redirect("/")
            except (ValueError, TypeError):
                pass

        payload = auth.decode_token(access_token, expected_type="access")
        if payload is None:
            self.auth_error = "Invalid access token"
            return
        org_id = payload["org_id"]
        for o in self.user_orgs:
            if o.id == org_id:
                self.current_org = o
                break
        self._load_current_role(user_id, org_id)
        return rx.redirect(self._post_auth_redirect_target())

    def _accept_signup_invitation(self, session, invite_token: str, user_id: int):
        """Apply an invitation token during signup (core#981).

        Returns ``(org_id, org_name, org_slug, role)`` on success, or ``None``
        when there was no token or it could not be applied — in which case the
        caller creates the personal org instead. **Never raises**: signup must
        succeed either way, and a user who finishes with zero orgs is worse off
        than one who finishes with the wrong one.

        🚨 **Two silences closed here, and the second was not in the issue.**

        The ``except`` was the only thing that logged, and it only fires when
        ``accept_invitation`` *raises*. The common failures — expired, already
        accepted, cancelled, issued to a different address, user not found —
        all return ``None``, so they logged **nothing at all**. Support did not
        get the line either; the belief that it did is what made the missing
        user-facing message look like the whole gap. Both audiences are served
        here, and they are two audiences rather than one.

        ⚠️ ``user_id``, not the address. The previous log line carried
        ``self.email``, which is PII in a container log that is not covered by
        the erasure sweep (SPEC_PII_SEPARATION); the id is what support needs
        to find the account anyway.
        """
        if not invite_token:
            return None

        try:
            from datanika.services.invitation_service import InvitationService

            inv_svc = InvitationService(AuthService(settings.secret_key))
            # ``user_id`` binds the invitation to THIS account (core#624). Without it a token
            # issued to an address that already has an account joined that account instead, and
            # this signup finished with zero memberships and "Signup succeeded but login failed".
            membership = inv_svc.accept_invitation(session, invite_token, user_id=user_id)
        except Exception:
            logger.exception(
                "Invitation acceptance raised during signup and was dropped: user_id=%s",
                user_id,
            )
            self.invite_notice = "not_applied"
            return None

        if membership is None:
            logger.warning(
                "Invitation token was not applicable during signup and was dropped: "
                "user_id=%s (expired, already used, cancelled, or issued to another address)",
                user_id,
            )
            self.invite_notice = "not_applied"
            return None

        from datanika.models.user import Organization

        org = session.get(Organization, membership.org_id)
        if org is None:
            logger.warning(
                "Invitation accepted for a missing org during signup: user_id=%s org_id=%s",
                user_id,
                membership.org_id,
            )
            self.invite_notice = "not_applied"
            return None

        return (org.id, org.name, org.slug, membership.role.value if membership.role else "")

    def signup(self, form_data: dict):
        # core#1081 AC1.2 — defence in depth, and not optional. The ``on_load``
        # guard is a page-load check; this form can still be submitted from a tab
        # that was signed in *after* the page loaded, and everything below this
        # line ends by replacing the live session in place.
        #
        # 🚨 The refusal is a redirect, never a sign-out. "Sign them out, then
        # sign them up" is the same substitution with a friendlier name.
        # 🚨 It is first — above the CAPTCHA check and above every database read —
        # so a refused submission costs nothing and leaves no row behind.
        if self._revalidate_session():
            return rx.redirect("/")

        self.auth_error = ""

        self.signup_blocked = ""

        captcha_token = form_data.get("captcha_token", "")
        if not CaptchaService().verify(captcha_token, "signup"):
            self.auth_error = "CAPTCHA verification failed. Please try again."
            return

        email = form_data.get("email", "")
        password = form_data.get("password", "")
        full_name = form_data.get("full_name", "")
        hear_about = form_data.get("hear_about", "")

        # core#639 D5. **Before the existence lookup, and the order is
        # load-bearing.** `register_user` answers "does this address have an
        # account?" verbatim (#128), so a limit checked afterwards still spends
        # a database read on a request we have already decided to refuse, and
        # still gives the refusal something to branch on. Both buckets set the
        # same flag, so the refusal is byte-identical for a registered and an
        # unregistered address — getting that wrong recreates the leak at one
        # remove ("too many attempts" for a known address, "email already
        # exists" for an unknown one is still an answer).
        try:
            client_ip = self._client_ip()
            if client_ip and not _allow(UserService.signup_ip_bucket(client_ip), _SIGNUP_IP_LIMIT):
                self.signup_blocked = "rate_limited"
                return
            if not _allow(UserService.signup_email_bucket(email), _SIGNUP_EMAIL_LIMIT):
                self.signup_blocked = "rate_limited"
                return
        except Exception:
            # D4: fail closed, and show the same generic state whatever broke.
            # A distinct message would be a signal, and a limiter error would
            # tell an attacker which of the two buckets they are near.
            logger.exception("Signup rate-limit check failed; refusing the signup")
            self.signup_blocked = "unavailable"
            return

        svc = self._get_user_service()
        try:
            # core#981. Read once, before the session opens, so the two branches
            # below cannot disagree about whether this was an invited signup.
            invite_token = self.router.page.params.get("invite_token", "")
            self.invite_notice = ""

            with get_sync_session() as session:
                user = svc.register_user(session, email, password, full_name, hear_about=hear_about)

                # 🚨 **The invitation is tried FIRST and the personal org is the
                # fallback** (core#981, SPEC_SIGNUP_SOCIAL_AUTH §2 constraint 2).
                #
                # ``create_org`` used to have one call site and *no enclosing
                # branch*: it ran for every signup, and ``accept_invitation``
                # ran 42 lines later and *appended*. So a user who accepted an
                # invitation by signing up finished in **two** orgs — one they
                # own and never asked for, one the team they joined — with
                # ``current_org`` set to the first and then reassigned. Since
                # quota enforcement went live the spare org also carries its own
                # Free-plan limits.
                joined = self._accept_signup_invitation(session, invite_token, user.id)
                if joined is not None:
                    org_id, org_name, org_slug, signup_role = joined
                else:
                    org_name = f"{full_name}'s Org"
                    # 🚨 The slug is no longer derived from the person's name (core#655, D4).
                    # A slug is an *identifier*: unique-constrained, in URLs, and matched by
                    # the SSO callback (`sso_routes.py` compares `Organization.slug ==
                    # org_slug`), so a name-derived slug publishes a person's name in a
                    # durable key — measured in 5 of 5 production rows. The display `name`
                    # may stay: it is text inside the tenant, and D5 step 7's erasure sweep
                    # rewrites it. The `user.id` suffix that #127 added for uniqueness is now
                    # the whole slug, so uniqueness is if anything stronger.
                    org_slug = f"org-{user.id}"
                    org = svc.create_org(session, org_name, org_slug, user.id)
                    # Capture ids before commit expires ORM attributes
                    org_id = org.id
                    signup_role = "owner"
                user_id = user.id
                user_email, _name = svc.account_address(session, user)
                session.commit()

            # Confirm the address. Until this call existed, ``email_verified``
            # was False on every password account ever created, which is what
            # made an unproven account eligible for a social-login auto-link.
            # Best-effort by construction: the account is already committed, so
            # a missing relay or an unreachable broker must not surface as a
            # failed signup. See services/email_verification.py.
            mail_result = request_email_verification(
                user_id, user_email, AuthService(settings.secret_key)
            )
            self.verification_mail_state = mail_result.value

            # Now authenticate to get tokens
            with get_sync_session() as session:
                result = svc.authenticate(session, email, password)
                if result is None:
                    self.auth_error = "Signup succeeded but login failed"
                    self._audit_failed_sign_in(email)
                    return
                self.access_token = result["access_token"]
                self.refresh_token = result["refresh_token"]
                signed_in = result["user"]
                email, full_name = svc.account_address(session, signed_in)
                self.current_user = UserInfo(
                    id=signed_in.id,
                    email=email or "",
                    full_name=full_name or "",
                )
                self.current_org = OrgInfo(id=org_id, name=org_name, slug=org_slug)
                self.user_orgs = [self.current_org]
                self.current_role = signup_role
                # The token must name the org the session actually landed on.
                # ``authenticate`` picks the *most recent* membership, which is
                # the right one today and is a property of ordering rather than
                # of intent — so it is restated here rather than relied upon.
                self.access_token = AuthService(settings.secret_key).create_access_token(
                    result["user"].id, org_id
                )
        except UserServiceError as exc:
            # Typed validation errors from user_service carry curated,
            # user-facing messages ("Email already exists", "Name is
            # required", etc.). Surface them verbatim so users can
            # recover instead of bouncing off a generic toast. #128.
            self.auth_error = str(exc)
            return
        except Exception:
            # Real failure of an unexpected kind — DB connection loss,
            # CAPTCHA-service timeout, OAuth upstream exception, etc.
            # Log the full traceback so ops can see root causes in
            # container logs; show a generic message to the user. #128.
            logger.exception("Unexpected signup failure")
            self.auth_error = "Signup failed. Please try again."
            return
        # Let plugins contribute Reflex events on signup success (issue
        # #99 open-core split). The cloud plugin subscribes to
        # user.signup_completed and returns an rx.call_script firing the
        # Google Ads conversion event; on open-source core with no plugin
        # loaded, collect_events returns an empty list and we just redirect.
        #
        # The redirect target is computed by _post_auth_redirect_target()
        # from #101 — honours ?template=<slug> query-string propagation
        # so Option C template-landing signups go to
        # /connections?template=<slug> instead of the default /.
        extra_events = collect_events("user.signup_completed", user_id=self.current_user.id)
        return [*extra_events, rx.redirect(self._post_auth_redirect_target())]

    def dismiss_verification_notice(self):
        """Clear the post-signup confirmation banner (core#700)."""
        self.verification_mail_state = ""

    def dismiss_invite_notice(self):
        """Clear the dropped-invitation banner (core#981)."""
        self.invite_notice = ""

    def dismiss_action_error(self):
        """Clear the refusal callout (core#744)."""
        self.action_error = ""

    def logout(self):
        # Audit logout before clearing state
        try:
            from datanika.models.audit_log import AuditAction

            if self.current_user.id and self.current_org.id:
                self._write_auth_audit(
                    self.current_org.id, self.current_user.id, AuditAction.LOGOUT
                )
        except Exception:
            # As with LOGIN above: swallow, but leave evidence (core#723).
            logger.exception("Audit write failed and was dropped: action=LOGOUT")

        self._clear_session()
        self.auth_error = ""
        return rx.redirect("/login")

    @rx.var
    def org_name_options(self) -> list[str]:
        return [o.name for o in self.user_orgs]

    def switch_org_by_name(self, name: str):
        for o in self.user_orgs:
            if o.name == name:
                return self.switch_org(o.id)

    def switch_org_by_name_in_place(self, name: str):
        """Switch orgs without navigating away.

        ``switch_org`` sends the user to the dashboard afterwards, which is
        right for the sidebar switcher and wrong for ``/oauth/consent`` (#394):
        the OAuth request lives entirely in that page's query string, and an
        MCP client cannot re-send it, so leaving the page abandons the flow.
        """
        for o in self.user_orgs:
            if o.name == name:
                self._apply_org_switch(o.id)
                return

    def _apply_org_switch(self, org_id: int) -> bool:
        """Move the session to ``org_id``. False (with ``auth_error``) if not a member."""
        self.auth_error = ""
        # This mints a fresh access *and* refresh token. Without this guard it
        # is a way to extend a session indefinitely without ever passing the
        # check ``check_auth`` performs — click "switch org" every ten minutes
        # and the expiry never applies to you (#671). Fails closed for all
        # three callers rather than at each one.
        if not self._revalidate_session():
            self._clear_session()
            self.auth_error = "Your session has expired. Please sign in again."
            return False
        # Verify the user is a member of the target org
        svc = self._get_user_service()
        with get_sync_session() as session:
            membership = svc.get_membership(session, org_id, self.current_user.id)
            if membership is None:
                self.auth_error = "You are not a member of that organization"
                return False
        auth = AuthService(settings.secret_key)
        self.access_token = auth.create_access_token(self.current_user.id, org_id)
        self.refresh_token = auth.create_refresh_token(self.current_user.id)
        for o in self.user_orgs:
            if o.id == org_id:
                self.current_org = o
                break
        self._load_current_role(self.current_user.id, org_id)
        return True

    def switch_org(self, org_id: int):
        if self._apply_org_switch(org_id):
            return rx.redirect("/")

    def handle_oauth_complete(self):
        """Extract tokens from URL query params after OAuth callback redirect."""
        params = self.router.page.params
        token = params.get("token", "")
        refresh = params.get("refresh", "")

        if not token:
            self.auth_error = "OAuth authentication failed"
            return rx.redirect("/login")

        self.access_token = token
        self.refresh_token = refresh

        # Decode token to get user_id and org_id
        auth = AuthService(settings.secret_key)
        payload = auth.decode_token(token, expected_type="access")
        if payload is None:
            self.auth_error = "Invalid authentication token"
            return rx.redirect("/login")

        user_id = payload["user_id"]
        org_id = payload["org_id"]

        svc = self._get_user_service()
        with get_sync_session() as session:
            user = svc.get_user(session, user_id)
            if user is None:
                self.auth_error = "User not found"
                return rx.redirect("/login")

            email, full_name = UserService.account_address(session, user)
            self.current_user = UserInfo(id=user.id, email=email or "", full_name=full_name or "")
            orgs = svc.get_user_orgs(session, user_id)
            self.user_orgs = [OrgInfo(id=o.id, name=o.name, slug=o.slug) for o in orgs]
            for o in self.user_orgs:
                if o.id == org_id:
                    self.current_org = o
                    break
        # core#624. What became of an invitation the social path carried: a bounded flag set by
        # the callback, never text from the URL — the shell renders the translated sentence, as it
        # does for the email path's core#981 notice. Assigned on every completion, so a notice
        # left by an earlier attempt cannot outlive this sign-in.
        self.invite_notice = "not_applied" if params.get("invite", "") == "not_applied" else ""
        self._load_current_role(user_id, org_id)
        redirect = rx.redirect(self._post_auth_redirect_target())

        # core#1369 (SPEC_SIGNUP_SOCIAL_AUTH §8h). A Google, GitHub or SSO signup ends here, and
        # this is the only handler positioned to RETURN a plugin's event to the browser — so this
        # is where `user.signup_completed` fires for those paths, as `signup()` fires it for the
        # password one.
        #
        # 🚨 Not from the URL. `is_new=1` is in this page's query string and the user can write it
        # there themselves; the callback recorded the backend's own fact as a one-shot marker, and
        # this claims it. The claim is an atomic delete, so a reload of this route — which re-runs
        # this `on_load` handler — and a second tab racing the first both find it spent.
        #
        # Claimed only here, after the token verified and the user loaded, so a request that cannot
        # sign in cannot spend a real signup's marker.
        if not claim_signup_completed(user_id):
            return redirect
        try:
            extra_events = collect_events("user.signup_completed", user_id=user_id)
        except Exception:
            # The user is signed in at this point. A plugin that raises must cost the event, never
            # the redirect that gets them off this page.
            logger.exception("A user.signup_completed handler failed: user_id=%s", user_id)
            return redirect
        return [*extra_events, redirect]

    def _clear_session(self) -> None:
        """Drop every trace of the signed-in user from this state object.

        Shared by ``logout`` and by the revalidation failure path, because
        "clear the session" that clears five of six vars is the shape that
        leaves a half-signed-in shell: ``is_authenticated`` reads
        ``access_token``, but the sidebar renders ``current_org`` and
        ``current_role``.
        """
        self.access_token = ""
        self.refresh_token = ""
        self.current_user = UserInfo()
        self.current_org = OrgInfo()
        self.user_orgs = []
        self.current_role = ""
        # Cleared here so a deliberate ``logout`` never lands on the "you were
        # signed out" panel. ``_check_role`` sets it True *after* calling this
        # (#673), which is the one path that means it.
        self.session_expired = False

    def _revalidate_session(self) -> bool:
        """Whether this session may continue — renewing the access token if needed.

        A live access token is decoded, then checked against the later of
        ``users.password_changed_at`` and ``users.sessions_ended_at`` through
        ``UserService.token_issued_before_password_change``. That is the same
        helper ``redeem_refresh_token`` uses, so a password change, a reset,
        an email update, or the account action that ends other sessions
        takes effect on the next revalidation rather than waiting for the
        access token to expire.

        An aged-out access token still renews through
        ``UserService.redeem_refresh_token``.
        """
        if not self.access_token:
            return False

        auth = AuthService(settings.secret_key)
        payload = auth.decode_token(self.access_token, expected_type="access")
        if payload is not None:
            svc = self._get_user_service()
            with get_sync_session() as session:
                user = svc.get_user(session, payload.get("user_id", 0))
                if user is None or not user.is_active:
                    return False
                if svc.token_issued_before_password_change(user, payload):
                    return False
            return True

        if not self.refresh_token:
            return False

        svc = self._get_user_service()
        with get_sync_session() as session:
            renewed = svc.redeem_refresh_token(
                session, self.refresh_token, self.current_org.id or None
            )
            if renewed is None:
                return False
            self.access_token = renewed["access_token"]
            self.refresh_token = renewed["refresh_token"]
            org_id = renewed["org_id"]

        if org_id != self.current_org.id:
            for o in self.user_orgs:
                if o.id == org_id:
                    self.current_org = o
                    break

        return True

    async def check_auth(self):
        # ⚠️ This used to be `if not self.access_token`, which tests that a
        # string is non-empty. It never decoded the token, so the expiry was
        # unenforced and nothing ever re-checked a session after login (#671).
        had_session = bool(self.access_token)
        # A refusal belongs to the action that caused it, not to the next page
        # (#744). Navigating is the user moving on, so the callout goes with them.
        self.action_error = ""
        if not self._revalidate_session():
            self._clear_session()
            # A visitor who was never signed in is not a session that timed
            # out, and telling them their session expired is confusing.
            return rx.redirect("/login?expired=1" if had_session else "/login")
        # Ensure current_role is loaded (e.g. after page refresh)
        if not self.current_role and self.current_user.id and self.current_org.id:
            self._load_current_role(self.current_user.id, self.current_org.id)
        # Refresh translations so plugin keys (e.g. billing.*) are available
        from datanika.ui.state.i18n_state import I18nState

        i18n = await self.get_state(I18nState)
        i18n.ensure_loaded()

    async def redirect_if_signed_in(self):
        """The credential-page guard: a live session may not sit on /login or /signup.

        core#1081 AC1.1, ``docs/specs/SPEC_PAGE_ENTRY.md`` §2. Registered as
        ``on_load`` on `/login` and `/signup` — the two routes that are neither
        public nor protected, and whose entry rule is the **opposite** of
        ``check_auth``'s.

        🚨 **This is not ``check_auth`` with the sign flipped, and it must never
        become that.** ``check_auth`` sends the *unauthenticated* case to
        `/login`; on `/signup` that returns every prospect to the wall core#1081
        and landing#512 exist to remove — and since landing PR #513, "Get Started
        Free" in the marketing nav points at `/signup`. So the failing path here
        does exactly nothing: no clear, no ``auth_error``, no redirect. Render
        the form.

        The harm it prevents is not a confusing page. ``signup`` never asked
        whether a session existed and ended by overwriting the live one in place,
        so a signed-in user who completed that form was silently re-identified —
        new user, new org, tokens replaced, ``user_orgs`` clobbered to a single
        entry. Their memberships survived in the database and the session stopped
        knowing about them, which renders as an empty new tenant and reads as
        their work being gone.

        ⚠️ **``_revalidate_session`` is reused rather than reimplemented.** Two
        definitions of "is this session valid" is how #671 happened. It is also
        cheap on the common path: an empty ``access_token`` returns ``False``
        immediately, with no database read and no mutation.

        ⚠️ **This gives `/login` an ``on_load`` it did not have**, which moves it
        off Reflex's ``if not load_events`` fast path — the one route measured at
        a 57 ms paint gap. That cost is accepted, because the alternative is
        leaving a form that discards a user's org memberships. Do not "optimise"
        the guard off `/login` later on that basis. (`SPEC_PAGE_ENTRY` §8 asks
        for §4 to land first on the grounds that `/login` would otherwise show a
        bare spinner; measured, `/login` does not route through ``page_layout``
        at all, so §4 could not cover it either way —
        ``tests/test_ui/test_credential_page_guard.py`` pins that.)
        """
        if self._revalidate_session():
            return rx.redirect("/")
        return None
