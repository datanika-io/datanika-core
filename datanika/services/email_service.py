"""Email sending service using stdlib smtplib."""

import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from datanika.config import settings
from datanika.plugin_registry import BILLING_ROUTE

logger = logging.getLogger(__name__)

# Bound every SMTP wait. A stalled mail server must not hang the caller.
SMTP_TIMEOUT_SECONDS = 10


class EmailService:
    """Sends emails via SMTP.  Disabled when ``smtp_host`` is empty."""

    def __init__(
        self,
        smtp_host: str,
        smtp_port: int,
        smtp_user: str,
        smtp_password: str,
        smtp_from_email: str,
        smtp_from_name: str,
        smtp_use_tls: bool,
        frontend_url: str,
        raise_on_error: bool = False,
    ):
        self._host = smtp_host
        self._port = smtp_port
        self._user = smtp_user
        self._password = smtp_password
        self._from_email = smtp_from_email
        self._from_name = smtp_from_name
        self._use_tls = smtp_use_tls
        self._frontend_url = frontend_url.rstrip("/")
        # Opt-in, and off by default so every synchronous web caller keeps the bool it
        # already handles. Celery tasks turn it on: an exception is the only thing
        # ``autoretry_for`` can see, so with this off their retry config is dead
        # letters (core#700).
        self._raise_on_error = raise_on_error

    def is_enabled(self) -> bool:
        return bool(self._host)

    def send(
        self,
        to: str,
        subject: str,
        html_body: str,
        text_body: str | None = None,
        reply_to: str | None = None,
    ) -> bool:
        """Send an email.  Returns True on success, False on failure.

        ``text_body`` is optional and opt-in, so the pre-existing templates are
        untouched. Supplying it attaches a ``text/plain`` alternative **before**
        the HTML part — RFC 2046 §5.1.4 orders a ``multipart/alternative``
        least-preferred first — which matters for deliverability: an HTML-only
        alternative is a spam-filter signal, and the password-reset message is
        the one email that has to land.

        ``reply_to`` is optional and opt-in. Existing mail does not pass it, so
        those messages keep the headers they already send.
        """
        if not self.is_enabled():
            return False

        msg = MIMEMultipart("alternative")
        msg["From"] = f"{self._from_name} <{self._from_email}>"
        msg["To"] = to
        msg["Subject"] = subject
        if reply_to:
            msg["Reply-To"] = reply_to
        if text_body:
            msg.attach(MIMEText(text_body, "plain"))
        msg.attach(MIMEText(html_body, "html"))

        try:
            with smtplib.SMTP(self._host, self._port, timeout=SMTP_TIMEOUT_SECONDS) as server:
                if self._use_tls:
                    server.starttls()
                if self._user:
                    server.login(self._user, self._password)
                server.sendmail(self._from_email, to, msg.as_string())
            return True
        except Exception:
            logger.exception("Failed to send email to %s", to)
            if self._raise_on_error:
                raise
            return False

    # ------------------------------------------------------------------
    # Templated emails
    # ------------------------------------------------------------------

    def send_verification_email(self, to: str, token: str) -> bool:
        url = f"{self._frontend_url}/api/verify-email?token={token}"
        html = _VERIFY_EMAIL_TEMPLATE.format(url=url, app_name="Datanika")
        return self.send(to, "Verify your email — Datanika", html)

    def send_invitation_email(self, to: str, org_name: str, inviter_name: str, token: str) -> bool:
        url = f"{self._frontend_url}/api/accept-invite?token={token}"
        html = _INVITATION_TEMPLATE.format(
            url=url, org_name=org_name, inviter_name=inviter_name, app_name="Datanika"
        )
        return self.send(to, f"You're invited to {org_name} — Datanika", html)

    def send_password_reset_email(self, to: str, token: str) -> bool:
        """Send the "set a new password" link (core#623).

        The link is a **frontend** path, unlike the two templates above which
        point at ``/api/`` routes. Two reasons, both load-bearing: the Apache
        vhost forwards an explicit list of prefixes to the backend and
        everything else to the Reflex frontend, so a new backend route outside
        ``/api/`` silently serves the SPA instead of itself — this is what broke
        ``/mcp`` and every OAuth discovery document — and the destination has to
        render a *form*, which an act-and-redirect route cannot do.
        """
        url = f"{self._frontend_url}/reset-password?token={token}"
        html = _PASSWORD_RESET_TEMPLATE.format(url=url, app_name="Datanika")
        text = _PASSWORD_RESET_TEXT.format(url=url, app_name="Datanika")
        return self.send(to, "Set a new password — Datanika", html, text_body=text)

    def send_password_changed_email(self, to: str) -> bool:
        """Tell the account owner that the password was updated."""
        html = _PASSWORD_CHANGED_TEMPLATE.format(app_name="Datanika")
        text = _PASSWORD_CHANGED_TEXT.format(app_name="Datanika")
        return self.send(to, "Your password was updated — Datanika", html, text_body=text)

    def send_email_change_email(self, to: str, token: str) -> bool:
        """Send the confirm-your-new-address link (SPEC_EMAIL_CHANGE).

        A frontend path, same as password reset. ``/api/`` is the only prefix
        Apache forwards to the backend without a vhost edit, and a GET on that
        prefix would let a mail scanner spend the single-use token.
        """
        url = f"{self._frontend_url}/confirm-email-change?token={token}"
        html = _EMAIL_CHANGE_TEMPLATE.format(url=url, app_name="Datanika")
        text = _EMAIL_CHANGE_TEXT.format(url=url, app_name="Datanika")
        return self.send(to, "Confirm your new email — Datanika", html, text_body=text)

    def send_quota_warning_email(
        self,
        to: str,
        plan_name: str,
        metric_label: str,
        used: int,
        limit: int,
        *,
        billing_enabled: bool | None = None,
    ) -> bool:
        """Warn that a quota is nearly spent, with an upgrade CTA **only where
        there is a billing page** (#682).

        ``send_quota_warning_email_task`` is registered in **core**, so it is
        invokable by name on any deployment, while ``BILLING_ROUTE`` is served by
        the cloud plugin. Building the link unconditionally meant a self-hoster
        could receive an "Upgrade Plan" button from our own address pointing at a
        route nothing registers.

        The predicate is the one ``SettingsState.redirect_legacy_billing_tab``
        already uses, deliberately — two predicates for "is billing available"
        is how they start disagreeing. ``billing_enabled`` is injectable so the
        two branches are testable without patching global config, but the caller
        that matters passes nothing, so the default has to be right on its own.
        """
        if billing_enabled is None:
            billing_enabled = settings.datanika_edition == "cloud"

        percent = int(used / limit * 100) if limit else 0
        upgrade_block = ""
        if billing_enabled:
            upgrade_block = _QUOTA_UPGRADE_BLOCK.format(
                upgrade_url=f"{self._frontend_url}{BILLING_ROUTE}"
            )
        html = _QUOTA_WARNING_TEMPLATE.format(
            plan_name=plan_name,
            metric_label=metric_label,
            used=used,
            limit=limit,
            percent=percent,
            upgrade_block=upgrade_block,
            app_name="Datanika",
        )
        return self.send(to, f"You've used {percent}% of your {plan_name} plan — Datanika", html)


# ------------------------------------------------------------------
# HTML templates (simple string.format — no Jinja dependency)
# ------------------------------------------------------------------

_VERIFY_EMAIL_TEMPLATE = """\
<!DOCTYPE html>
<html>
<body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; \
max-width: 560px; margin: 0 auto; padding: 40px 20px;">
  <h2 style="color: #1a1a2e;">Verify your email</h2>
  <p style="color: #444; line-height: 1.6;">
    Thanks for signing up for {app_name}. Click the button below to verify your email address.
  </p>
  <p style="margin: 32px 0;">
    <a href="{url}" style="background: #7c3aed; color: #fff; padding: 12px 28px; \
border-radius: 6px; text-decoration: none; font-weight: 600;">Verify Email</a>
  </p>
  <p style="color: #888; font-size: 13px;">
    If you didn't create an account, you can safely ignore this email.
  </p>
  <p style="color: #888; font-size: 13px;">
    Or copy this link: {url}
  </p>
</body>
</html>"""

_INVITATION_TEMPLATE = """\
<!DOCTYPE html>
<html>
<body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; \
max-width: 560px; margin: 0 auto; padding: 40px 20px;">
  <h2 style="color: #1a1a2e;">You're invited to {org_name}</h2>
  <p style="color: #444; line-height: 1.6;">
    {inviter_name} has invited you to join <strong>{org_name}</strong> on {app_name}.
  </p>
  <p style="margin: 32px 0;">
    <a href="{url}" style="background: #7c3aed; color: #fff; padding: 12px 28px; \
border-radius: 6px; text-decoration: none; font-weight: 600;">Accept Invitation</a>
  </p>
  <p style="color: #888; font-size: 13px;">
    If you don't have an account yet, you'll be asked to sign up first.
  </p>
  <p style="color: #888; font-size: 13px;">
    Or copy this link: {url}
  </p>
</body>
</html>"""

_PASSWORD_RESET_TEMPLATE = """\
<!DOCTYPE html>
<html>
<body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; \
max-width: 560px; margin: 0 auto; padding: 40px 20px;">
  <h2 style="color: #1a1a2e;">Set a new password</h2>
  <p style="color: #444; line-height: 1.6;">
    Someone asked to reset the password for this {app_name} account. Use the
    button below to choose a new one.
  </p>
  <p style="margin: 32px 0;">
    <a href="{url}" style="background: #7c3aed; color: #fff; padding: 12px 28px; \
border-radius: 6px; text-decoration: none; font-weight: 600;">Set a new password</a>
  </p>
  <p style="color: #888; font-size: 13px;">
    This link expires in 60 minutes and can only be used once.
  </p>
  <p style="color: #888; font-size: 13px;">
    If you didn't request this, you can ignore this email — nothing has changed
    and your current password still works.
  </p>
  <p style="color: #888; font-size: 13px;">
    Or copy this link: {url}
  </p>
</body>
</html>"""  # noqa: S105 - an HTML email body, not a credential

_PASSWORD_RESET_TEXT = """\
Set a new password

Someone asked to reset the password for this {app_name} account.
Open this link to choose a new one:

{url}

This link expires in 60 minutes and can only be used once.

If you didn't request this, you can ignore this email - nothing has changed
and your current password still works.
"""  # noqa: S105 - a plain-text email body, not a credential

_PASSWORD_CHANGED_TEMPLATE = """\
<!DOCTYPE html>
<html>
<body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; \
max-width: 560px; margin: 0 auto; padding: 40px 20px;">
  <h2 style="color: #1a1a2e;">Your password was updated</h2>
  <p style="color: #444; line-height: 1.6;">
    The password for this {app_name} account was just changed. Other signed-in
    browsers have been signed out, and this account's API keys and MCP
    connections were revoked.
  </p>
  <p style="color: #888; font-size: 13px;">
    If you did this, you can ignore this email. If you did not, reset the
    password from the sign-in page and review the account.
  </p>
</body>
  </html>"""  # noqa: S105 - an HTML email body, not a credential

_PASSWORD_CHANGED_TEXT = """\
Your password was updated

The password for this {app_name} account was just changed. Other signed-in
browsers have been signed out, and this account's API keys and MCP
connections were revoked.

If you did this, you can ignore this email. If you did not, reset the
password from the sign-in page and review the account.
"""  # noqa: S105 - a plain-text email body, not a credential

_EMAIL_CHANGE_TEMPLATE = """\
<!DOCTYPE html>
<html>
<body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; \
max-width: 560px; margin: 0 auto; padding: 40px 20px;">
  <h2 style="color: #1a1a2e;">Confirm your new email</h2>
  <p style="color: #444; line-height: 1.6;">
    Someone asked to use this address for a {app_name} account. Your current
    address stays in place until you open the link below.
  </p>
  <p style="margin: 32px 0;">
    <a href="{url}" style="background: #7c3aed; color: #fff; padding: 12px 28px; \
border-radius: 6px; text-decoration: none; font-weight: 600;">Confirm new email</a>
  </p>
  <p style="color: #888; font-size: 13px;">
    This link expires in 24 hours and can only be used once.
  </p>
  <p style="color: #888; font-size: 13px;">
    If you didn't request this, you can ignore this email — nothing has changed.
  </p>
  <p style="color: #888; font-size: 13px;">
    Or copy this link: {url}
  </p>
</body>
</html>"""

_EMAIL_CHANGE_TEXT = """\
Confirm your new email

Someone asked to use this address for a {app_name} account.
Your current address stays in place until you open this link:

{url}

This link expires in 24 hours and can only be used once.

If you didn't request this, you can ignore this email - nothing has changed.
"""

#: The upgrade CTA, spliced into the quota warning only on a deployment that
#: serves a billing page (#682). Kept as its own template rather than an ``if``
#: around the ``<a>``: dropping the href but leaving the button would be worse
#: than the dead link it replaces.
_QUOTA_UPGRADE_BLOCK = """\
  <p style="color: #444; line-height: 1.6;">
    Upgrade your plan to avoid hitting the limit.
  </p>
  <p style="margin: 32px 0;">
    <a href="{upgrade_url}" style="background: #7c3aed; color: #fff; padding: 12px 28px; \
border-radius: 6px; text-decoration: none; font-weight: 600;">Upgrade Plan</a>
  </p>"""

_QUOTA_WARNING_TEMPLATE = """\
<!DOCTYPE html>
<html>
<body style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; \
max-width: 560px; margin: 0 auto; padding: 40px 20px;">
  <h2 style="color: #1a1a2e;">You've used {percent}% of your {plan_name} plan</h2>
  <p style="color: #444; line-height: 1.6;">
    Your organization has used <strong>{used}</strong> of <strong>{limit}</strong>
    {metric_label} this billing period.
  </p>
{upgrade_block}
  <p style="color: #888; font-size: 13px;">
    This is an automated notification from {app_name}. You will receive this email
    once per billing period when your usage crosses 80%.
  </p>
</body>
</html>"""
