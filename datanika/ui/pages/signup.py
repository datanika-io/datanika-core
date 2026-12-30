"""Signup page."""

import reflex as rx

from datanika.ui.components.captcha import captcha_script
from datanika.ui.components.i18n_text import interpolate
from datanika.ui.components.language_switcher import language_switcher
from datanika.ui.components.layout import PRIVACY_URL, TERMS_URL
from datanika.ui.components.secure_input import autofill_attrs
from datanika.ui.components.social_auth import social_login_row
from datanika.ui.state.auth_state import AuthState
from datanika.ui.state.i18n_state import I18nState

_t = I18nState.translations


def signup_page() -> rx.Component:
    return rx.center(
        rx.el.main(
            rx.vstack(
                language_switcher(suppress_autofill=False),
                rx.hstack(
                    rx.image(src="/logo.png", alt="Datanika", width="48px", height="48px"),
                    rx.heading(_t["app.name"], size="7"),
                    spacing="3",
                    align="center",
                ),
                rx.text(_t["auth.create_account_heading"], size="3", color="var(--gray-11)"),
                rx.cond(
                    AuthState.auth_error != "",
                    rx.callout(
                        AuthState.auth_error,
                        icon="triangle_alert",
                        color_scheme="red",
                        high_contrast=True,
                        width="100%",
                    ),
                ),
                # core#639. A **bounded flag** chosen from a closed set, never the
                # value itself — same shape as ``auth_error_reason`` on /login. The
                # two states render the same neutral callout so the refusal carries
                # no information about the address, and neither reads as the user
                # having done something wrong.
                rx.cond(
                    AuthState.signup_blocked != "",
                    rx.callout(
                        rx.match(
                            AuthState.signup_blocked,
                            ("rate_limited", _t["auth.signup_rate_limited"]),
                            ("unavailable", _t["auth.signup_unavailable"]),
                            "",
                        ),
                        icon="info",
                        color_scheme="gray",
                        high_contrast=True,
                        width="100%",
                    ),
                ),
                rx.form(
                    rx.vstack(
                        rx.el.label(
                            rx.text(_t["auth.full_name"], size="2", weight="medium"),
                            html_for="signup-full-name",
                        ),
                        rx.input(
                            id="signup-full-name",
                            placeholder=_t["auth.ph_full_name"],
                            name="full_name",
                            custom_attrs=autofill_attrs("name"),
                            width="100%",
                        ),
                        rx.el.label(
                            rx.text(_t["auth.email"], size="2", weight="medium"),
                            html_for="signup-email",
                        ),
                        rx.input(
                            id="signup-email",
                            placeholder=_t["auth.ph_email"],
                            name="email",
                            default_value=AuthState.invite_email,
                            custom_attrs=autofill_attrs("username"),
                            width="100%",
                        ),
                        rx.el.label(
                            rx.text(_t["auth.password"], size="2", weight="medium"),
                            html_for="signup-password",
                        ),
                        rx.input(
                            id="signup-password",
                            placeholder=_t["auth.ph_password"],
                            name="password",
                            type="password",
                            # new-password, NOT current-password: this makes Chrome
                            # offer to *generate* rather than fill the account's
                            # existing saved Datanika password into a brand-new
                            # account (core#672).
                            custom_attrs=autofill_attrs("new-password"),
                            width="100%",
                        ),
                        rx.el.label(
                            rx.text(_t["auth.hear_about"], size="2", weight="medium"),
                            html_for="signup-hear-about",
                        ),
                        rx.el.select(
                            rx.el.option(_t["auth.hear_about.skip"], value=""),
                            rx.el.option(_t["auth.hear_about.search"], value="search"),
                            rx.el.option(_t["auth.hear_about.colleague"], value="colleague"),
                            rx.el.option(_t["auth.hear_about.social"], value="social"),
                            rx.el.option(_t["auth.hear_about.blog"], value="blog"),
                            rx.el.option(_t["auth.hear_about.ai_assistant"], value="ai_assistant"),
                            rx.el.option(_t["auth.hear_about.other"], value="other"),
                            id="signup-hear-about",
                            name="hear_about",
                            width="100%",
                        ),
                        rx.button(
                            _t["auth.create_account"],
                            type="submit",
                            width="100%",
                            size="3",
                        ),
                        captcha_script("signup"),
                        spacing="3",
                        width="100%",
                    ),
                    on_submit=AuthState.signup,
                ),
                # core#624. The row /login renders — divider, "or continue with",
                # Google then GitHub — below the form, as SPEC_SIGNUP_SOCIAL_AUTH §4
                # decides. Above the legal sentence on purpose: agreeing to the Terms
                # covers an account created either way, so the sentence has to sit
                # beneath both paths rather than only the email one.
                social_login_row(),
                rx.text(
                    # One translated sentence with the links substituted into it,
                    # not fragments joined by punctuation chosen in Python (#682).
                    # The old shape hardcoded English word order and used a middot
                    # to do the work of "and"; it read as broken grammar in ru, es
                    # and el, and key parity could not see it because every
                    # fragment *was* translated.
                    *interpolate(
                        _t["legal.signup_agreement"],
                        terms=rx.link(
                            _t["legal.terms"],
                            href=TERMS_URL,
                            is_external=True,
                            underline="always",
                        ),
                        privacy=rx.link(
                            _t["legal.privacy"],
                            href=PRIVACY_URL,
                            is_external=True,
                            underline="always",
                        ),
                    ),
                    size="1",
                    color="var(--gray-11)",
                    align="center",
                ),
                rx.text(
                    _t["auth.have_account"],
                    " ",
                    rx.link(
                        _t["auth.sign_in"],
                        href="/login",
                        on_click=AuthState.clear_auth_error,
                        underline="always",
                    ),
                    size="2",
                    color="var(--gray-11)",
                ),
                spacing="4",
                width="360px",
                padding="32px",
                border="1px solid var(--gray-a5)",
                border_radius="12px",
                bg="var(--color-background)",
            ),
        ),
        height="100vh",
    )
