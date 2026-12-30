"""core#1837 — AGENTS.md is the agent-followable setup, linked from the README."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
AGENTS = ROOT / "AGENTS.md"
README = ROOT / "README.md"


def test_agents_md_exists():
    assert AGENTS.is_file()


def test_readme_links_agents_md():
    text = README.read_text(encoding="utf-8")
    assert "[AGENTS.md](AGENTS.md)" in text


def test_agents_md_covers_self_host_and_first_run():
    text = AGENTS.read_text(encoding="utf-8")
    assert "docker compose up -d --build" in text
    assert "docs/fixtures/first-run/orders.csv" in text
    assert "docs/fixtures/first-run/paid_sales.sql" in text
    assert "paid_sales" in text
    assert "schedule" in text.lower()
    assert "CONTRIBUTING" in text or "Contributing" in text or "pull request" in text.lower()


def test_agents_md_does_not_type_a_connector_count():
    text = AGENTS.read_text(encoding="utf-8")
    assert re.search(r"\d+\s+connectors", text, flags=re.IGNORECASE) is None


def test_readme_keeps_the_infra_pull_pin():
    text = README.read_text(encoding="utf-8")
    assert "ghcr.io/datanika-io/datanika:dev-bb151ad" in text
    assert "docker compose -f docker-compose.core.yml up -d" in text
