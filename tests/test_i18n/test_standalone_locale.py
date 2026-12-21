import importlib

import pytest


@pytest.mark.parametrize(
    ("module_name", "page_name"),
    [
        ("auth_complete", "auth_complete_page"),
        ("confirm_email_change", "confirm_email_change_page"),
        ("oauth_consent", "oauth_consent_page"),
    ],
)
def test_standalone_page_renders_locale_switcher(monkeypatch, module_name, page_name):
    import reflex as rx

    module = importlib.import_module(f"datanika.ui.pages.{module_name}")
    calls = []

    def switcher(*args, **kwargs):
        calls.append(True)
        return rx.text("locale selector sentinel")

    monkeypatch.setattr(module, "language_switcher", switcher, raising=False)
    component = getattr(module, page_name)()
    assert calls, f"{page_name} never renders the locale selector"
    assert "locale selector sentinel" in str(component)
