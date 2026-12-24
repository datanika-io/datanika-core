"""Getting Started copy and links follow the core#1790 Product decisions."""

import json
from pathlib import Path

from datanika.i18n import SUPPORTED_LOCALES

_ROOT = Path(__file__).resolve().parents[2]
_COMPONENT = _ROOT / "datanika" / "ui" / "components" / "getting_started_checklist.py"
_I18N = _ROOT / "datanika" / "i18n"

_EN = {
    "onboarding.subtitle": "Load data, run it, and see the result in 5 steps",
    "onboarding.step_connection": "Add your first connection",
    "onboarding.step_pipeline": "Create an upload or a pipeline",
    "onboarding.step_run": "Complete a successful run",
    "onboarding.step_transformation": "Add a transformation",
    "onboarding.step_schedule": "Schedule a run",
}


class TestGettingStartedCopy:
    def test_english_strings_match_the_product_decisions(self):
        data = json.loads((_I18N / "en.json").read_text(encoding="utf-8"))
        for key, value in _EN.items():
            assert data[key] == value

    def test_changed_keys_exist_in_all_nine_locales(self):
        for locale in SUPPORTED_LOCALES:
            data = json.loads((_I18N / f"{locale}.json").read_text(encoding="utf-8"))
            for key in _EN:
                assert key in data
                assert data[key]
            if locale != "en":
                assert data["onboarding.step_pipeline"] != "Create a pipeline"
                assert data["onboarding.step_run"] != "Run a pipeline"


class TestGettingStartedLinks:
    def test_step_two_links_to_uploads(self):
        source = _COMPONENT.read_text(encoding="utf-8")
        assert '"/uploads"' in source
        assert "onboarding.step_pipeline" in source

    def test_step_three_still_links_to_runs(self):
        source = _COMPONENT.read_text(encoding="utf-8")
        assert '"/runs"' in source
        assert "onboarding.step_run" in source
