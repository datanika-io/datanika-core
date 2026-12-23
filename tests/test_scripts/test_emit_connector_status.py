"""core#1777 — the nightly smoke result is a public per-connector JSON document.

The emitter is the contract Product will fetch. These tests pin the four
statuses, the HubSpot ruling, the unmeasured pins, the missing-credential
rule, and the no-secrets rule. They do not render a landing page.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "emit_connector_status.py"
sys.path.insert(0, str(SCRIPT.parent))

STATUSES = {"passed", "failed", "unmeasured", "not-probed"}

# Landing page slugs. The JSON is keyed by these so a later fetch can look
# up `postgresql` and `google-analytics` without a second mapping table.
LANDING_SLUGS = {
    "airtable",
    "asana",
    "bigquery",
    "clickhouse",
    "csv",
    "databricks",
    "duckdb",
    "facebook-ads",
    "freshdesk",
    "github",
    "google-ads",
    "google-analytics",
    "google-sheets",
    "hubspot",
    "jira",
    "json",
    "kafka",
    "mongodb",
    "mssql",
    "mysql",
    "notion",
    "openapi",
    "oracle",
    "parquet",
    "pipedrive",
    "postgresql",
    "redshift",
    "rest-api",
    "s3",
    "salesforce",
    "shopify",
    "slack",
    "snowflake",
    "sqlite",
    "stripe",
    "synapse",
    "zendesk",
}


def _junit(cases: list[tuple[str, str, str | None]]) -> str:
    """Build a pytest-shaped junit document.

    Each case is ``(name, outcome, message)`` where outcome is
    ``passed``, ``failed``, or ``xfail``.
    """
    parts = [
        '<?xml version="1.0" encoding="utf-8"?>',
        f'<testsuites><testsuite name="pytest" tests="{len(cases)}">',
    ]
    for name, outcome, message in cases:
        parts.append(
            f'<testcase classname="tests.test_connector_smoke.mod" name="{name}" time="0.1">'
        )
        if outcome == "failed":
            body = message or "probe failed"
            parts.append(f'<failure message="{body}">{body}</failure>')
        elif outcome == "xfail":
            parts.append('<skipped type="pytest.xfail" message="awaiting provisioning"/>')
        elif outcome == "xpass":
            # pytest records a strict XPASS as a junit failure, not as a pass.
            parts.append(
                '<failure message="[XPASS(strict)] awaiting provisioning">'
                "[XPASS(strict)] awaiting provisioning</failure>"
            )
        elif outcome == "skipped":
            parts.append('<skipped type="pytest.skip" message="gate off"/>')
        parts.append("</testcase>")
    parts.append("</testsuite></testsuites>")
    return "\n".join(parts)


@pytest.fixture
def emitter():
    import emit_connector_status as mod

    return mod


def test_the_emitter_script_exists():
    assert SCRIPT.is_file(), "scripts/emit_connector_status.py is the emit half of core#1777"


def test_every_landing_slug_is_present_with_a_known_status(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                ("test_stripe_auth_and_livemode_guard", "passed", None),
                ("test_stripe_list_charges_read_scope", "passed", None),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    doc = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )
    assert set(doc["connectors"]) >= LANDING_SLUGS
    for slug, row in doc["connectors"].items():
        assert row["status"] in STATUSES, slug
        assert "probes_passed" in row
        assert "probes_failed" in row
        assert "probes_total" in row
    assert doc["head_sha"] == "abc123"
    assert doc["run_date"] == "2026-12-23"


def test_pytest_self_closing_passed_cases_are_counted(emitter, tmp_path):
    """pytest writes a passed case as ``<testcase ... />``, not an empty pair."""
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        """<?xml version="1.0" encoding="utf-8"?>
<testsuites>
  <testsuite name="pytest">
    <testcase classname="paid" name="test_stripe_auth_and_livemode_guard" time="0.1"/>
    <testcase classname="paid" name="test_stripe_list_charges_read_scope" time="0.1"/>
    <testcase classname="paid" name="test_hubspot_auth_and_account_details" time="0.1">
      <failure message="401">401</failure>
    </testcase>
  </testsuite>
</testsuites>
""",
        encoding="utf-8",
    )
    oracle.write_text("<testsuites></testsuites>", encoding="utf-8")
    connectors = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]
    assert connectors["stripe"]["status"] == "passed"
    assert connectors["stripe"]["probes_total"] == 2
    assert connectors["hubspot"]["status"] == "failed"
    assert connectors["hubspot"]["probes_total"] == 1


def test_a_fully_passing_connector_is_passed(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                ("test_stripe_auth_and_livemode_guard", "passed", None),
                ("test_stripe_list_charges_read_scope", "passed", None),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["stripe"]
    assert row["status"] == "passed"
    assert row["probes_passed"] == 2
    assert row["probes_failed"] == 0
    assert row["probes_total"] == 2


def test_hubspot_failed_stays_failed(emitter, tmp_path):
    """core#1695: HubSpot probes stay gating. A failed HubSpot probe is failed."""
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                ("test_hubspot_auth_and_account_details", "failed", "401"),
                ("test_hubspot_contacts_schema_introspectable", "failed", "401"),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["hubspot"]
    assert row["status"] == "failed"
    assert row["probes_failed"] == 2
    assert "tracking" not in row or row.get("tracking") in (None, "")


def test_hubspot_is_not_an_awaiting_provisioning_pin(emitter):
    pins = emitter.load_awaiting_provisioning()
    hubspot_pins = [name for name in pins if "hubspot" in name]
    assert hubspot_pins == [], "HubSpot must not be pinned, skipped, or narrowed"


def test_the_emitter_loads_pins_without_importing_pytest(emitter, monkeypatch):
    """The publish job is a bare interpreter. Loading the smoke conftest
    imports pytest, which that job never installs."""
    import builtins

    real_import = builtins.__import__

    def _guarded(name, *args, **kwargs):
        if name == "pytest" or name.startswith("pytest."):
            raise ImportError("pytest is not installed in the publish job")
        return real_import(name, *args, **kwargs)

    monkeypatch.delitem(sys.modules, "pytest", raising=False)
    monkeypatch.setattr(builtins, "__import__", _guarded)
    pins = emitter.load_awaiting_provisioning()
    assert "test_pipedrive_auth_and_current_user" in pins
    assert "test_freshdesk_auth_and_current_agent" in pins
    assert "test_kafka_auth_and_list_topics" in pins
    assert pins["test_pipedrive_auth_and_current_user"].tracking == "cloud#160"


def test_a_recovered_pinned_probe_is_passed_not_failed(emitter, tmp_path):
    """A pinned probe that starts passing is a strict XPASS. That is a
    recovered account, not a connector failure."""
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                ("test_pipedrive_auth_and_current_user", "xpass", None),
                ("test_pipedrive_extract_load_assert", "xpass", None),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["pipedrive"]
    assert row["status"] == "passed"
    assert row["probes_failed"] == 0
    assert row["probes_passed"] == 2
    assert row["probes_total"] == 2


def test_pinned_connectors_are_unmeasured_with_tracking(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                ("test_pipedrive_auth_and_current_user", "xfail", None),
                ("test_pipedrive_extract_load_assert", "xfail", None),
                ("test_freshdesk_auth_and_current_agent", "xfail", None),
                ("test_freshdesk_extract_load_assert", "xfail", None),
                ("test_kafka_auth_and_list_topics", "xfail", None),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    connectors = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]
    for slug in ("pipedrive", "freshdesk", "kafka"):
        row = connectors[slug]
        assert row["status"] == "unmeasured", slug
        assert row["tracking"] == "cloud#160"


def test_a_missing_credential_is_never_passed(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                (
                    "test_shopify_auth_and_shop_metadata",
                    "failed",
                    "Missing env vars: SHOPIFY_ACCESS_TOKEN",
                ),
                (
                    "test_shopify_read_scopes_cover_core_resources",
                    "failed",
                    "Missing env vars: SHOPIFY_ACCESS_TOKEN",
                ),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["shopify"]
    assert row["status"] in {"failed", "not-probed"}
    assert row["status"] != "passed"


def test_a_skipped_probe_is_never_passed(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit([("test_asana_auth_and_current_user", "skipped", None)]),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["asana"]
    assert row["status"] != "passed"


def test_oracle_comes_from_the_oracle_job(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(_junit([]), encoding="utf-8")
    oracle.write_text(
        _junit(
            [
                ("test_oracle_live_driver_and_connector", "passed", None),
                ("test_oracle_extract_load_assert", "passed", None),
            ]
        ),
        encoding="utf-8",
    )
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["oracle"]
    assert row["status"] == "passed"
    assert row["probes_total"] == 2


def test_ga4_probes_land_on_the_google_analytics_slug(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                ("test_ga4_auth_and_run_report", "passed", None),
                ("test_ga4_property_metadata_introspectable", "passed", None),
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    connectors = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]
    assert connectors["google-analytics"]["status"] == "passed"
    assert "ga4" not in connectors


def test_an_unprobed_connector_is_not_probed(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(_junit([]), encoding="utf-8")
    oracle.write_text(_junit([]), encoding="utf-8")
    row = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )["connectors"]["salesforce"]
    assert row["status"] == "not-probed"
    assert row["probes_total"] == 0


def test_missing_junit_never_marks_a_connector_passed(emitter, tmp_path):
    missing = tmp_path / "absent.xml"
    doc = emitter.build_status(
        smoke_junit=missing,
        oracle_junit=missing,
        head_sha="abc123",
        run_date="2026-12-23",
    )
    for slug, row in doc["connectors"].items():
        assert row["status"] != "passed", slug


def test_the_json_contains_no_secret_material(emitter, tmp_path):
    secret_value = "super-secret-hubspot-token-value-xyz"
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(
        _junit(
            [
                (
                    "test_hubspot_auth_and_account_details",
                    "failed",
                    f"Missing env vars: HUBSPOT_ACCESS_TOKEN token={secret_value}",
                )
            ]
        ),
        encoding="utf-8",
    )
    oracle.write_text(_junit([]), encoding="utf-8")
    out = tmp_path / "connector-status.json"
    doc = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="abc123",
        run_date="2026-12-23",
    )
    emitter.write_status(doc, out)
    text = out.read_text(encoding="utf-8")
    assert secret_value not in text
    assert "HUBSPOT_ACCESS_TOKEN" not in text
    assert "SHOPIFY_ACCESS_TOKEN" not in text
    parsed = json.loads(text)
    dumped = json.dumps(parsed)
    assert "failure" not in dumped
    assert "<failure" not in dumped


def test_write_status_round_trips(emitter, tmp_path):
    smoke = tmp_path / "smoke.xml"
    oracle = tmp_path / "oracle.xml"
    smoke.write_text(_junit([]), encoding="utf-8")
    oracle.write_text(_junit([]), encoding="utf-8")
    out = tmp_path / "connector-status.json"
    doc = emitter.build_status(
        smoke_junit=smoke,
        oracle_junit=oracle,
        head_sha="deadbeef",
        run_date="2026-12-23",
    )
    emitter.write_status(doc, out)
    loaded = json.loads(out.read_text(encoding="utf-8"))
    assert loaded["head_sha"] == "deadbeef"
    assert loaded["connectors"]["postgresql"]["status"] == "not-probed"
