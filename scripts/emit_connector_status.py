"""Emit ``connector-status.json`` from the nightly connector-smoke junit files.

core#1777 steps 1 and 2. The document is public: per landing slug it records
``passed``, ``failed``, ``unmeasured``, or ``not-probed``, plus probe counts,
the run date, and the head SHA. Failure messages, vendor bodies, and
credential names stay out of the file.

HubSpot stays gating (core#1695). A failed HubSpot probe is ``failed``.
Pipedrive, Freshdesk, and Kafka stay ``unmeasured`` while their probes are
in ``AWAITING_PROVISIONING``.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SMOKE_CONFTEST = REPO_ROOT / "tests" / "test_connector_smoke" / "conftest.py"

# Landing page slugs. Product fetches this file later and looks up these keys.
LANDING_SLUGS: tuple[str, ...] = (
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
)

# Core types that have no landing page yet. Included so a new advertised
# connector cannot silently disappear from the public document.
CORE_ONLY_SLUGS: tuple[str, ...] = ("servicenow", "sharepoint")

# Longest prefix first so ``test_google_sheets_`` wins over a shorter stem.
_PREFIX_TO_SLUG: tuple[tuple[str, str], ...] = (
    ("test_google_sheets_", "google-sheets"),
    ("test_freshdesk_", "freshdesk"),
    ("test_pipedrive_", "pipedrive"),
    ("test_databricks_", "databricks"),
    ("test_bigquery_", "bigquery"),
    ("test_shopify_", "shopify"),
    ("test_hubspot_", "hubspot"),
    ("test_oracle_", "oracle"),
    ("test_stripe_", "stripe"),
    ("test_kafka_", "kafka"),
    ("test_asana_", "asana"),
    ("test_ga4_", "google-analytics"),
)

_SECRET_MARKERS = (
    "ACCESS_TOKEN",
    "API_KEY",
    "API_TOKEN",
    "SA_JSON",
    "PASSWORD",
    "SECRET",
    "CREDENTIALS",
)


class _Pin:
    """The only field the public document needs from a smoke pin."""

    __slots__ = ("tracking",)

    def __init__(self, tracking: str) -> None:
        self.tracking = tracking


def _assigned_name(node: ast.stmt) -> tuple[str, ast.expr] | None:
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value:
        return node.target.id, node.value
    if (
        isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
    ):
        return node.targets[0].id, node.value
    return None


def _const_str(node: ast.expr | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _constant_strings(node: ast.expr) -> dict[str, str]:
    if not isinstance(node, ast.Dict):
        return {}
    out: dict[str, str] = {}
    for key, value in zip(node.keys, node.values, strict=True):
        name = _const_str(key)
        text = _const_str(value)
        if name is not None and text is not None:
            out[name] = text
    return out


def _tracking_from_call(call: ast.Call, tables: dict[str, dict[str, str]]) -> str:
    tracking: str | None = None
    for keyword in call.keywords:
        if keyword.arg is None and isinstance(keyword.value, ast.Name):
            table = tables.get(keyword.value.id) or {}
            tracking = table.get("tracking", tracking)
        elif keyword.arg == "tracking":
            tracking = _const_str(keyword.value)
    if not tracking:
        raise RuntimeError("AWAITING_PROVISIONING entry has no tracking")
    return tracking


def load_awaiting_provisioning() -> dict[str, object]:
    """Read the live pin dict from the smoke conftest without importing it.

    The publish job is a bare interpreter. The conftest imports pytest, so
    executing it would fail that job before the branch update.
    """
    tree = ast.parse(SMOKE_CONFTEST.read_text(encoding="utf-8"), filename=str(SMOKE_CONFTEST))
    tables: dict[str, dict[str, str]] = {}
    pins_node: ast.Dict | None = None
    for node in tree.body:
        assigned = _assigned_name(node)
        if assigned is None:
            continue
        name, value = assigned
        if name == "AWAITING_PROVISIONING" and isinstance(value, ast.Dict):
            pins_node = value
        elif isinstance(value, ast.Dict):
            tables[name] = _constant_strings(value)
    if pins_node is None:
        raise RuntimeError(f"AWAITING_PROVISIONING missing from {SMOKE_CONFTEST}")
    pins: dict[str, object] = {}
    for key, value in zip(pins_node.keys, pins_node.values, strict=True):
        probe = _const_str(key)
        if probe is None or not isinstance(value, ast.Call):
            raise RuntimeError(
                "AWAITING_PROVISIONING must map probe names to AwaitingProvisioning(...)"
            )
        pins[probe] = _Pin(_tracking_from_call(value, tables))
    return pins


def slug_for_test(name: str) -> str | None:
    for prefix, slug in _PREFIX_TO_SLUG:
        if name.startswith(prefix):
            return slug
    return None


# Two alternatives: pytest writes a passed case as ``<testcase ... />``.
# Matching the self-closing form first stops an open-tag body from swallowing
# the next case.
_TESTCASE = re.compile(
    r"<testcase\b([^>]*?)/>|<testcase\b([^>]*?)>(.*?)</testcase>",
    re.DOTALL,
)
_NAME_ATTR = re.compile(r'\bname="([^"]*)"')


def _outcome(body: str) -> str:
    # A strict pin that starts passing is recorded as a junit failure whose
    # message begins ``[XPASS(strict)]``. The probe itself succeeded.
    if "[XPASS(strict)]" in body:
        return "passed"
    if "<failure" in body or "<error" in body:
        return "failed"
    if "<skipped" in body:
        if "xfail" in body.lower():
            return "xfail"
        return "skipped"
    return "passed"


def parse_junit(path: Path) -> list[tuple[str, str]]:
    """Return ``(test_name, outcome)`` pairs. A missing file is an empty run.

    Parsed with a regular expression rather than an XML library: the file is
    produced by our own pytest, and the public document must not grow a new
    parser dependency for a CI artifact.
    """
    if not path.is_file():
        return []
    text = path.read_text(encoding="utf-8")
    rows: list[tuple[str, str]] = []
    for match in _TESTCASE.finditer(text):
        if match.group(1) is not None:
            attrs = match.group(1)
            body = ""
        else:
            attrs = match.group(2) or ""
            body = match.group(3) or ""
        name_match = _NAME_ATTR.search(attrs)
        name = name_match.group(1) if name_match else ""
        # pytest parametrize appends ``[param]``; the pin dict uses the bare name.
        bare = name.split("[", 1)[0]
        rows.append((bare, _outcome(body)))
    return rows


def _empty_row() -> dict[str, object]:
    return {
        "status": "not-probed",
        "probes_passed": 0,
        "probes_failed": 0,
        "probes_total": 0,
    }


def _classify(
    slug: str,
    probes: list[tuple[str, str]],
    pins: dict[str, object],
) -> dict[str, object]:
    if not probes:
        pinned_for_slug = [name for name in pins if slug_for_test(name) == slug]
        if pinned_for_slug:
            tracking = getattr(pins[pinned_for_slug[0]], "tracking", "cloud#160")
            pinned_row = _empty_row()
            pinned_row["status"] = "unmeasured"
            pinned_row["tracking"] = tracking
            return pinned_row
        return _empty_row()

    passed = sum(1 for _, outcome in probes if outcome == "passed")
    failed = sum(1 for _, outcome in probes if outcome == "failed")
    skipped = sum(1 for _, outcome in probes if outcome == "skipped")
    xfailed = sum(1 for _, outcome in probes if outcome == "xfail")
    total = len(probes)
    names = [name for name, _ in probes]
    all_pinned = bool(names) and all(name in pins for name in names)

    row: dict[str, object] = {
        "probes_passed": passed,
        "probes_failed": failed,
        "probes_total": total,
    }

    if failed:
        row["status"] = "failed"
        return row
    if skipped:
        # A skip means the probe did not run. Never passed.
        row["status"] = "not-probed"
        return row
    if all_pinned and xfailed == total:
        tracking = getattr(pins[names[0]], "tracking", "cloud#160")
        row["status"] = "unmeasured"
        row["tracking"] = tracking
        return row
    if passed == total:
        row["status"] = "passed"
        return row
    # Mixed xfail/pass, or an unexpected shape: do not call it passed.
    row["status"] = "failed" if xfailed else "not-probed"
    return row


def build_status(
    *,
    smoke_junit: Path,
    oracle_junit: Path,
    head_sha: str,
    run_date: str,
) -> dict[str, object]:
    pins = load_awaiting_provisioning()
    by_slug: dict[str, list[tuple[str, str]]] = {}
    for name, outcome in parse_junit(smoke_junit) + parse_junit(oracle_junit):
        slug = slug_for_test(name)
        if slug is None:
            continue
        by_slug.setdefault(slug, []).append((name, outcome))

    connectors: dict[str, dict[str, object]] = {}
    for slug in (*LANDING_SLUGS, *CORE_ONLY_SLUGS):
        connectors[slug] = _classify(slug, by_slug.get(slug, []), pins)

    return {
        "schema": 1,
        "run_date": run_date,
        "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "head_sha": head_sha,
        "connectors": connectors,
    }


def _assert_no_secrets(text: str) -> None:
    upper = text.upper()
    for marker in _SECRET_MARKERS:
        if marker in upper:
            raise RuntimeError(
                f"connector-status.json contains {marker}; refusing to write a public file"
            )


def write_status(doc: dict[str, object], path: Path) -> None:
    text = json.dumps(doc, indent=2, sort_keys=True) + "\n"
    _assert_no_secrets(text)
    path.write_text(text, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke-junit", type=Path, required=True)
    parser.add_argument("--oracle-junit", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args(argv)
    doc = build_status(
        smoke_junit=args.smoke_junit,
        oracle_junit=args.oracle_junit,
        head_sha=args.sha,
        run_date=args.run_date,
    )
    write_status(doc, args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
