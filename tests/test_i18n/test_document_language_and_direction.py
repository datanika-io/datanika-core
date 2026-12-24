"""core#1774 — document lang follows the locale; Arabic is right to left.

SPEC_LOCALE_REACHABILITY.md §6. The properties are the ones a person has:
choosing a locale sets ``lang``, Arabic sets ``dir=rtl``, the other eight stay
``ltr``, and the runs named in §6.3 stay left to right inside an Arabic page.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from datanika.i18n import DEFAULT_LOCALE, SUPPORTED_LOCALES, document_dir, document_lang
from datanika.ui.components.secure_input import LTR_CONFIG_FIELDS
from datanika.ui.state.i18n_state import I18nState

ROOT = Path(__file__).resolve().parents[2]
APP_MODULE = ROOT / "datanika" / "datanika.py"
I18N_STATE = ROOT / "datanika" / "ui" / "state" / "i18n_state.py"
SQL_EDITOR = ROOT / "datanika" / "ui" / "pages" / "sql_editor.py"
TRANSFORMATIONS = ROOT / "datanika" / "ui" / "pages" / "transformations.py"
LAYOUT = ROOT / "datanika" / "ui" / "components" / "layout.py"
CONNECTIONS_PAGE = ROOT / "datanika" / "ui" / "pages" / "connections.py"
OAUTH_CONSENT = ROOT / "datanika" / "ui" / "pages" / "oauth_consent.py"
DOCUMENT_LOCALE = ROOT / "datanika" / "ui" / "document_locale.py"

NINE = ("en", "ru", "el", "de", "fr", "es", "zh", "ar", "sr")


def _fresh_i18n() -> I18nState:
    return I18nState(_reflex_internal_init=True)


class TestDocumentLangFollowsTheChosenLocale:
    def test_the_nine_codes_are_the_supported_locales(self):
        assert tuple(SUPPORTED_LOCALES) == NINE

    @pytest.mark.parametrize("code", NINE)
    def test_document_lang_is_the_locale_code(self, code: str):
        assert document_lang(code) == code

    def test_serbian_stays_sr(self):
        assert document_lang("sr") == "sr"
        assert document_lang("sr") != "sr-Latn"

    def test_an_unknown_value_falls_back_to_english(self):
        assert document_lang("nope") == DEFAULT_LOCALE
        assert document_lang("") == DEFAULT_LOCALE

    def test_choosing_a_locale_sets_the_state_the_document_reads(self):
        state = _fresh_i18n()
        state.set_locale("ar")
        assert state.locale == "ar"
        assert document_lang(state.locale) == "ar"
        state.set_locale("Deutsch")
        assert state.locale == "de"
        assert document_lang(state.locale) == "de"


class TestArabicIsRightToLeft:
    def test_arabic_dir_is_rtl(self):
        assert document_dir("ar") == "rtl"

    @pytest.mark.parametrize("code", [c for c in NINE if c != "ar"])
    def test_the_other_eight_locales_are_ltr(self, code: str):
        assert document_dir(code) == "ltr"

    def test_leaving_arabic_returns_ltr(self):
        state = _fresh_i18n()
        state.set_locale("ar")
        assert document_dir(state.locale) == "rtl"
        state.set_locale("en")
        assert document_dir(state.locale) == "ltr"

    def test_an_unknown_value_is_ltr(self):
        assert document_dir("nope") == "ltr"


class TestTheDocumentIsUpdatedWithoutAReload:
    def test_the_app_head_applies_lang_and_dir_from_the_stored_locale(self):
        source = APP_MODULE.read_text(encoding="utf-8")
        assert "document_locale" in source or "DOCUMENT_LOCALE" in source
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        assert "document.documentElement.lang" in helper
        assert "document.documentElement.dir" in helper
        assert "datanika_locale" in helper
        for code in NINE:
            assert f'"{code}"' in helper or f"'{code}'" in helper

    def test_choosing_another_locale_applies_lang_and_dir_in_the_same_turn(self):
        source = I18N_STATE.read_text(encoding="utf-8")
        tree = ast.parse(source)
        set_locale = None
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.name == "set_locale":
                set_locale = node
                break
        assert set_locale is not None
        body = ast.get_source_segment(source, set_locale) or ""
        assert "_apply_document_locale" in body
        assert "call_script" in source
        assert "datanikaApplyDocumentLocale" in source

    def test_a_reload_reads_the_locale_already_stored(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        # The head script runs on every full load and reads the existing cookie.
        # It does not write a cookie and it does not invent a second store.
        assert "document.cookie" in helper
        assert "datanika_locale" in helper
        assert "document.cookie =" not in helper
        assert "localStorage" not in helper


class TestRunsThatStayLeftToRightInArabic:
    def test_code_and_pre_are_isolated_left_to_right(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        assert "unicode-bidi" in helper
        assert "isolate" in helper
        for tag in ("code", "pre", "kbd", "samp"):
            assert tag in helper

    def test_the_sql_editor_stays_left_to_right(self):
        editor = SQL_EDITOR.read_text(encoding="utf-8")
        form = TRANSFORMATIONS.read_text(encoding="utf-8")
        assert 'id="sql-editor"' in editor
        assert 'dir="ltr"' in editor or "dir='ltr'" in editor or '"dir": "ltr"' in editor
        assert 'id="sql-editor"' in form
        assert 'dir="ltr"' in form or "dir='ltr'" in form or '"dir": "ltr"' in form

    def test_section_6_3_names_are_marked_as_left_to_right_runs(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        # The isolate pass covers the §6.3 categories a document stylesheet
        # cannot see on its own: identifiers, connection strings, hostnames,
        # URLs, file paths, JSON, shown API keys, cron, and numeric values.
        for marker in (
            "data-ltr",
            "cron",
            "hostname",
            "connection",
            "json",
            "api",
        ):
            assert marker in helper.lower()

    def test_an_ordinary_ascii_word_is_not_treated_as_an_identifier(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        # A translated sentence stays right to left. A bare English word such as
        # "English" or "pending" is a label, not a schema identifier.
        assert "return /^[A-Za-z_][A-Za-z0-9_]*$/.test(text);" not in helper
        assert "data-ltr-auto" in helper

    def test_heuristic_ltr_marks_are_cleared_when_the_text_changes(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        assert "data-ltr-auto" in helper
        assert "removeAttribute" in helper
        assert "characterData" in helper

    def test_connection_fields_that_hold_section_6_3_values_are_ltr(self):
        # Values a person edits: URLs, keys, hosts, paths, identifiers.
        # A user-written connection name stays in the page direction.
        for field in (
            "spreadsheet_url",
            "aws_access_key_id",
            "aws_secret_access_key",
            "developer_token",
            "bootstrap_servers",
            "owner",
            "folder_path",
            "instance_url",
            "schema_registry_url",
        ):
            assert field in LTR_CONFIG_FIELDS
        assert "name" not in LTR_CONFIG_FIELDS
        assert "list_title" not in LTR_CONFIG_FIELDS

    def test_a_section_63_run_inside_a_translated_sentence_is_isolated(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        # SPEC §6.3: a number, URL, or identifier may sit inside an Arabic
        # sentence and still read left to right. Do not rewrite React text
        # nodes to get that: wrapping them leaves the next state update stale.
        assert "wrapTextNode" not in helper
        assert "SHOW_TEXT" not in helper
        assert "unicode-bidi" in helper
        assert "isolate" in helper

    def test_a_dom_change_does_not_reread_the_locale_cookie(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        assert "appliedLocale" in helper
        # The observer re-isolates runs. It does not restore lang/dir from
        # the cookie after set_locale has already applied a newer code.
        observer_at = helper.find("MutationObserver")
        assert observer_at != -1
        observer_body = helper[observer_at:]
        assert "readStoredLocale" not in observer_body


# Markers this change writes into the pages it does edit. A reserved page
# that still carries its own entry point and none of these markers was not
# rewritten for document language or direction. The check reads the files
# on disk, so a shallow CI checkout can run it.
_LOCALE_WIRING = (
    "document_locale",
    "datanikaApplyDocumentLocale",
    "data-ltr",
    "document.documentElement",
)


def _assert_no_locale_wiring(source: str) -> None:
    for marker in _LOCALE_WIRING:
        assert marker not in source, marker


class TestThisChangeAddsNoStoreAndLeavesReservedPagesAlone:
    def test_i18n_state_still_reads_the_existing_locale_cookie_only(self):
        source = I18N_STATE.read_text(encoding="utf-8")
        assert 'name="datanika_locale"' in source
        assert source.count("rx.Cookie") == 1
        assert "rx.LocalStorage" not in source

    def test_the_locale_wiring_guard_sees_the_helper(self):
        helper = DOCUMENT_LOCALE.read_text(encoding="utf-8")
        seen = [marker for marker in _LOCALE_WIRING if marker in helper]
        assert seen == list(_LOCALE_WIRING)

    def test_connections_page_is_not_edited(self):
        # Engineering owns this file for core#863 Step 3 this round.
        source = CONNECTIONS_PAGE.read_text(encoding="utf-8")
        assert "def connections_page()" in source
        _assert_no_locale_wiring(source)

    def test_oauth_consent_copy_and_controls_are_not_edited(self):
        source = OAUTH_CONSENT.read_text(encoding="utf-8")
        assert "def oauth_consent_page()" in source
        assert "language_switcher" in source
        _assert_no_locale_wiring(source)

    def test_the_reserved_page_guard_fails_when_locale_wiring_is_present(self):
        source = CONNECTIONS_PAGE.read_text(encoding="utf-8") + "\ndata-ltr\n"
        with pytest.raises(AssertionError):
            _assert_no_locale_wiring(source)
