"""core#897 defects 2 and 3: the SLI paths are blackbox targets.

The health SLI names `/readyz`. The landing SLI names `/pricing` and `/docs`.
A missing target never creates a series, and a rule with `noDataState: OK`
then reads as healthy. This pins the canonical 200 URLs, not the scored query:
the quantile for each SLI is a separate decision.
"""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
PROMETHEUS = ROOT / "monitoring" / "prometheus.yml"

#: Final URLs. `/pricing` and `/docs` redirect to the trailing-slash form, and
#: the blackbox module accepts only 200 after it follows redirects.
REQUIRED = (
    "https://app.datanika.io/readyz",
    "https://datanika.io/pricing/",
    "https://datanika.io/docs/",
)


def _blackbox_targets() -> set[str]:
    doc = yaml.safe_load(PROMETHEUS.read_text(encoding="utf-8"))
    targets: set[str] = set()
    for job in doc.get("scrape_configs") or []:
        if job.get("job_name") != "blackbox-http":
            continue
        for static in job.get("static_configs") or []:
            targets.update(static.get("targets") or [])
    return targets


def test_sli_paths_are_blackbox_targets():
    targets = _blackbox_targets()
    assert "https://app.datanika.io/healthz" in targets, (
        "the loader did not see the existing /healthz target, so a pass would "
        "not mean the new URLs are configured"
    )
    missing = [url for url in REQUIRED if url not in targets]
    assert not missing, f"blackbox-http does not probe {missing}"
