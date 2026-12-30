"""Guards the countable claims in the root ``README.md`` against the code.

Why this exists: the README said **32 connectors** in three places for months
after the real number reached 36 — including the Airbyte/Fivetran comparison
table, where the stale number undersold us to exactly the audience the table is
written for. Nothing caught it because nothing was watching. The landing repo has
had a connector-count guard for a while; core had none, which is precisely why
the two drifted apart.

The count is derived from :class:`ConnectionType` rather than hardcoded, so
adding a connector fails this test until the README is updated in the same PR.
"""

import ast
import re
from pathlib import Path

import pytest

from datanika.models.connection import ConnectionType
from datanika.services.connection_service import WITHDRAWN_SOURCE_TYPES

README = Path(__file__).resolve().parents[2] / "README.md"

# Connection types that exist in code but are deliberately not part of the
# marketed connector count. Keep this list short and justified — every entry is
# a claim that users cannot actually use something we shipped an enum member
# for. If you add one, say why.
#
# This list covers only types held back *before* launch. Types that were offered
# and then withdrawn are not listed here — they come from
# ``WITHDRAWN_SOURCE_TYPES`` below, which is the service's own set.
# 🔴 EMPTY since landing#519 (2026-09-07). It held ``"openapi"``, justified as
# *"OpenAPI source generation is behind a deferred feature and has no connector
# page, setup guide, or docs entry"* — and **every clause of that had become
# false**: the parser, Swagger 2.0 conversion, auth extraction and paginator
# inference all ship, ``openapi_fetch.py`` landed the deferred P2,
# ``_build_openapi_source`` is wired into the runner, and the setup guide is
# ``datanika-landing/src/content/connectors/openapi.md``.
#
# 🚨 The shape is worth more than the entry. Three separate exclusion markers
# for ``openapi`` — this one, landing's ``connectors.ts`` omission, and
# ``check-config-field-parity.py``'s ``UNMARKETED`` — **each justified itself by
# an absence one of the others created.** This one cited the missing guide;
# landing's parity skip cited the missing connector page; the missing page cited
# neither. Three guards, all green, all pointing at each other, while a shipping
# connector appeared in no number we publish (landing#508 / landing#519).
#
# **So: do not add an entry here whose reason is that some other artifact is
# missing.** A skip earns its place by naming something that will never exist,
# not something nobody has got round to — and if you add one, name the artifact
# and the issue that would remove it.
UNMARKETED_TYPES: set[str] = set()

# Withdrawn types are imported, never re-listed. `connection_service` already
# owns the set that removes a type from `SOURCE_TYPES`, `CONFIG_SCHEMAS` and the
# picker, so importing it makes the README count fall out of the *same* fact
# that makes the connector unreachable in the app.
#
# The alternative — adding "google_ads" to UNMARKETED_TYPES by hand — would make
# the two numbers agree by coincidence, and would silently stop agreeing the next
# time a connector is withdrawn (core#555/#567 is unlikely to be the last: a
# withdrawal is the honest answer whenever a connector cannot work with the
# credentials we collect). With the import, the next withdrawal fails this test
# until the README is updated in the same PR, which is the entire point.
EXCLUDED_FROM_COUNT = UNMARKETED_TYPES | set(WITHDRAWN_SOURCE_TYPES)

EXPECTED_CONNECTOR_COUNT = len(ConnectionType) - len(EXCLUDED_FROM_COUNT)


@pytest.fixture(scope="module")
def readme() -> str:
    return README.read_text(encoding="utf-8")


def test_excluded_types_actually_exist() -> None:
    """A typo in either exclusion set would silently inflate the expected count.

    Covers the imported withdrawn set too: a withdrawal that misspells a type
    would remove nothing from the app while still shrinking this count, so the
    README would be "corrected" to a number matching neither.
    """
    members = {t.value for t in ConnectionType}
    unknown = EXCLUDED_FROM_COUNT - members
    assert not unknown, f"excluded types that aren't in ConnectionType: {sorted(unknown)}"


def test_exclusions_stay_small_and_deliberate() -> None:
    """Tripwire against the exclusion sets quietly swallowing real connectors.

    Deliberately not ``len(ConnectionType) - 1``: that hardcoded the one
    exclusion that existed when this guard was written, so the first withdrawal
    (core#567) broke it for the wrong reason. The invariant worth pinning is
    that exclusions stay few and the marketed count stays plausible, not that
    there is exactly one.
    """
    assert len(EXCLUDED_FROM_COUNT) <= 3, (
        f"too many connectors excluded from the marketed count: "
        f"{sorted(EXCLUDED_FROM_COUNT)}. Each one is something we shipped an "
        f"enum member for and do not sell — if this is growing, say why."
    )
    assert EXPECTED_CONNECTOR_COUNT > 30, "connector count collapsed — check ConnectionType"


def test_every_readme_connector_count_matches_the_enum(readme: str) -> None:
    """All "<n> connectors" claims in the README must agree with the code.

    Deliberately matches *every* occurrence rather than a known set of line
    numbers: the last drift left three stale copies, and a guard that only
    checked one of them would have passed while the README stayed wrong.
    """
    counts = [int(n) for n in re.findall(r"(\d+)\s+[Cc]onnectors\b", readme)]

    assert counts, "no '<n> connectors' claim found in README.md — did the wording change?"

    wrong = sorted({n for n in counts if n != EXPECTED_CONNECTOR_COUNT})
    assert not wrong, (
        f"README claims {wrong} connectors but ConnectionType has "
        f"{EXPECTED_CONNECTOR_COUNT} marketed types "
        f"({len(ConnectionType)} total minus {sorted(UNMARKETED_TYPES)}). "
        f"Found {len(counts)} count claim(s); update all of them."
    )


#: Display names a withdrawn connector may still be advertised under.
#:
#: The count guards above check the NUMBER. That is not the same claim as the
#: LIST beside it: when `s3` was withdrawn in core#863 the count was corrected
#: to 35 and every count test went green while the very same sentence still
#: read "... Salesforce, Kafka, S3, and more". A number can be right while the
#: names next to it are wrong, and only this test can tell the difference.
WITHDRAWN_DISPLAY_ALIASES: dict[str, tuple[str, ...]] = {
    "s3": ("S3", "Amazon S3"),
}


def test_readme_never_names_a_withdrawn_connector(readme: str) -> None:
    """A withdrawn connector must not be advertised by name either.

    If the README needs to mention one deliberately — "S3 is temporarily
    unavailable", say — widen this to the marketing list rather than deleting
    the test, or the next withdrawal silently keeps its billing.
    """
    for withdrawn in sorted(WITHDRAWN_SOURCE_TYPES):
        for alias in WITHDRAWN_DISPLAY_ALIASES.get(withdrawn, (withdrawn,)):
            # NOTE: word boundaries are spelled as lookarounds on purpose.
            # The first version of this line used \b ... and a heredoc ate the
            # backslash, leaving a literal backspace in the pattern: the regex
            # then matched nothing and the test passed while the README still
            # advertised S3. Caught only by a negative control (core#863).
            pattern = "(?<![A-Za-z0-9])" + re.escape(alias) + "(?![A-Za-z0-9])"
            hit = re.search(pattern, readme)
            assert hit is None, (
                f"README advertises {alias!r}, but {withdrawn!r} is in "
                f"WITHDRAWN_SOURCE_TYPES and cannot be created. Context: "
                f"{readme[max(0, hit.start() - 60) : hit.end() + 60]!r}"
            )


def test_comparison_table_carries_the_count(readme: str) -> None:
    """The Airbyte/Fivetran row is the one that cost us competitively.

    It is also the easiest to miss in a find-replace, because it is inside a
    table cell rather than prose.
    """
    row = next((line for line in readme.splitlines() if "Extract + Load" in line), None)
    assert row is not None, "comparison table lost its 'Extract + Load' row"
    assert f"{EXPECTED_CONNECTOR_COUNT} connectors" in row, (
        f"comparison table row does not claim {EXPECTED_CONNECTOR_COUNT} connectors: {row!r}"
    )


def test_mcp_install_uses_the_published_package(readme: str) -> None:
    """``uvx datanika-mcp`` is published; the git+subdirectory form is pre-PyPI.

    Same defect class as the connector count: an instruction that was true when
    written and silently became the harder path. Mirrors the guard the landing
    repo keeps on its own MCP docs.
    """
    assert "uvx datanika-mcp" in readme, "README lost the PyPI install command"
    assert "#subdirectory=datanika-mcp" not in readme, (
        "README regressed to the pre-PyPI git+subdirectory install string"
    )


# ---------------------------------------------------------------------------
# Claims about OTHER people's products — a different defect class
# ---------------------------------------------------------------------------
#
# Found 2026-08-30 by Growth on the landing repo and swept into core here. The
# comparison row said Airbyte "400+" and Fivetran "500+" while both vendors now
# publish 600+/700+ — stale in the direction that makes our own table look
# either careless or dishonest to the one reader who checks.
#
# ⚠️ The obvious guard is the wrong one, and the landing repo has the scar.
# There, two tests asserted `expect(html).toContain("500+")`. When Growth
# corrected the number to the true one, **the suite went red for the correct
# change.** Growth's phrasing is the right one to keep: *a number pinned in a
# test with no source is a lock, not a guard.* It is the mirror image of an
# over-mocked test — one passes on wrong code, the other fails on right code,
# and neither tracks truth.
#
# So this pins **nothing about the competitors' numbers.** It requires that any
# such claim carries a footnote and that the footnote carries a date, which is
# what lets a reader decide whether to trust it. Staleness becomes visible to
# the reader instead of enforced against the person fixing it.
_ISO_DATE = re.compile(r"\b(20\d{2})-(\d{2})-(\d{2})\b")


def test_competitor_counts_are_sourced_and_dated(readme: str) -> None:
    row = next((line for line in readme.splitlines() if "Extract + Load" in line), None)
    assert row is not None, "comparison table lost its 'Extract + Load' row"

    # Any "NNN+" in that row is a claim about someone else's catalogue.
    foreign_claims = re.findall(r"\b\d{2,4}\+", row)
    if not foreign_claims:
        return  # no claim, nothing to source

    assert "[^1]" in row, (
        f"the comparison row claims {foreign_claims} about other vendors' connector "
        "catalogues with no footnote marker. Cite the source and date it, or drop the "
        "number — we do not track their catalogues and an unsourced count rots silently."
    )
    footnote = next((ln for ln in readme.splitlines() if ln.startswith("[^1]:")), None)
    assert footnote is not None, "README references [^1] but defines no footnote"

    body = readme.split("[^1]:", 1)[1][:400]
    assert _ISO_DATE.search(body), (
        "the competitor-count footnote carries no ISO date, so a reader cannot tell "
        "how old the claim is. That date is the whole guard — this test deliberately "
        "does NOT pin the counts themselves (see the comment above)."
    )


def test_this_guard_does_not_pin_the_competitor_numbers() -> None:
    """Meta-check, and it is load-bearing rather than cute.

    If someone later "strengthens" the guard above by asserting that the row
    contains a specific count, it silently becomes the lock the landing repo
    already had — red for the *correct* change, on a fact we do not own. So this
    fails that edit, here, with the explanation attached.

    Parsed with ``ast`` rather than grepped: comments and docstrings are not in
    the tree, so the prose above (which quotes the landing repo's bad assertion
    verbatim) cannot trip it. A grep version did, on its first run.
    """
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(getattr(node, "body", None), list)
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
        and isinstance(node.body[0].value.value, str)
    }
    pinned = sorted(
        {
            node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
            and re.fullmatch(r"\d{3,4}\+", node.value)
        }
    )
    assert not pinned, (
        f"a competitor connector count {pinned} has been hardcoded into this file. "
        "That makes the suite fail when someone corrects the number — the exact "
        "defect this section exists to avoid. Guard the citation, never the value."
    )


def test_quick_start_checkout_is_named_datanika(readme: str) -> None:
    """The first commands a reader runs have to satisfy the Dockerfile COPY.

    ``docker-compose.yml`` sets ``context: ..`` and ``dockerfile: datanika/Dockerfile``.
    The Dockerfile ``COPY datanika/pyproject.toml``. A clone left at the repo's
    default directory name, ``datanika-core``, makes that COPY look for a
    directory that is not there. The Quick Start clones into ``datanika``.
    """
    start = readme.index("## Quick Start")
    end = readme.index("## Features")
    block = readme[start:end]
    assert "git clone https://github.com/datanika-io/datanika-core.git datanika" in block
    assert "cd datanika-core" not in block
    assert "\ncd datanika\n" in block


# Newest app tag on 2026-12-04. ``mcp-v*`` tags are the PyPI package, not this
# checkout. The advisory sentence below is allowed to keep citing ``v0.1.0``.
_WORKED_PIN = "v0.3.1"


def test_worked_pin_is_an_app_tag_not_the_first_release(readme: str) -> None:
    """The pin example checks out an app ``v*`` tag, not ``v0.1.0``.

    ``Patched: v0.1.0`` stays: that sentence shows how an advisory cites a tag.
    It is not the command a self-hoster runs.
    """
    releases = readme.split("## Releases", 1)[1].split("## Why", 1)[0]
    fenced = re.findall(r"```bash\n(.*?)```", releases, re.S)
    assert fenced, "releases section lost its bash example"
    pin = fenced[0]
    assert f"git checkout {_WORKED_PIN}" in pin
    assert "git checkout v0.1.0" not in pin
    assert "mcp-v" not in pin
    assert "Patched: v0.1.0" in releases


def test_private_image_warning_is_not_an_open_publication_task(readme: str) -> None:
    """The cloud package stays private. The core-only package is the pull path.

    ``ghcr.io/datanika-io/datanika-core`` still answers denied. The public
    package is a different name. Clone-and-build stays supported.
    """
    assert "ghcr.io/datanika-io/datanika-core" in readme
    assert "**private**" in readme
    assert "ghcr.io/datanika-io/datanika:dev-bb151ad" in readme
    assert "docker compose up -d --build" in readme
    assert "Publishing this under a public GHCR package is tracked" not in readme


def _counted_def_tests() -> int:
    """Lines containing ``def test_`` under ``tests/`` and ``datanika-mcp/``.

    Same population as ``git grep -e 'def test_' -- tests datanika-mcp``:
    one count per matching line, ``*.py`` only (that is the whole population).
    """
    root = README.parent
    counted = 0
    for base in (root / "tests", root / "datanika-mcp"):
        for path in base.rglob("*.py"):
            for line in path.read_text(encoding="utf-8").splitlines():
                if "def test_" in line:
                    counted += 1
    return counted


# A pull request that adds a test must not have to edit the README. The floor
# stays, and a floor more than this far below the tree is the stale ``2,300+``
# again. One thousand is the lag the roadmap is allowed.
_TEST_COUNT_LAG_LIMIT = 1000


def assert_test_count_floor(
    claimed: int, counted: int, *, lag_limit: int = _TEST_COUNT_LAG_LIMIT
) -> None:
    """The README states a floor. It may not exceed the count or fall far behind."""
    if claimed > counted:
        raise AssertionError(f"README floor {claimed} is above the count {counted}")
    if counted - claimed > lag_limit:
        raise AssertionError(
            f"README floor {claimed} is more than {lag_limit} behind the count {counted}"
        )


def _stated_test_floor(readme: str) -> int:
    match = re.search(
        r"at least (\d[\d,]*) `def test_` lines under `tests/` and `datanika-mcp/`",
        readme,
    )
    if match is None:
        raise AssertionError("roadmap does not state a floor for the def test_ count")
    return int(match.group(1).replace(",", ""))


def test_roadmap_states_the_counted_tests(readme: str) -> None:
    """The roadmap states a floor for the ``def test_`` lines, not the exact count.

    Adding one test stays inside the floor, so it does not edit this sentence.
    A floor above the tree, or more than a thousand behind it, fails.
    """
    assert_test_count_floor(_stated_test_floor(readme), _counted_def_tests())


def test_a_floor_above_the_count_fails() -> None:
    with pytest.raises(AssertionError, match="above the count"):
        assert_test_count_floor(11, 10)


def test_a_floor_more_than_a_thousand_behind_fails() -> None:
    with pytest.raises(AssertionError, match="more than"):
        assert_test_count_floor(1, 1 + _TEST_COUNT_LAG_LIMIT + 1)


def test_one_new_test_does_not_move_the_floor() -> None:
    assert_test_count_floor(7000, 7001)
    assert_test_count_floor(7000, 7000 + _TEST_COUNT_LAG_LIMIT)


# ---------------------------------------------------------------------------
# New-reader README (core#1784): visual, Quick Start, forward roadmap
# ---------------------------------------------------------------------------

_MD_IMAGE = re.compile(r"!\[([^\]]+)\]\(([^)]+)\)")
_ISSUE_LINK = re.compile(r"https://github\.com/datanika-io/datanika-core/issues/(\d+)")


def _section(readme: str, heading: str, nxt: str) -> str:
    start = readme.index(heading)
    end = readme.index(nxt, start + len(heading))
    return readme[start:end]


def test_quick_start_shows_a_running_product_visual(readme: str) -> None:
    """A new reader sees the running product next to the first commands.

    The invariant is one local image with non-empty alt text on the first
    screen, before Features, and that the file exists. Pinning today's
    filename would fail a later replacement that still shows the product.
    """
    block = readme[: readme.index("## Features")]
    images = [
        (alt, src)
        for alt, src in _MD_IMAGE.findall(block)
        if not src.startswith(("http://", "https://"))
    ]
    assert images, "the first screen has no product visual"
    alt, src = images[0]
    assert alt.strip(), "product visual has empty alt text"
    assert not src.startswith(("http://", "https://")), (
        "product visual must be a file in this repo, not a remote URL"
    )
    path = README.parent / src
    assert path.is_file(), f"product visual is missing: {src}"
    assert path.stat().st_size > 0, f"product visual is empty: {src}"


def test_quick_start_tells_a_new_reader_how_to_reach_the_ui(readme: str) -> None:
    """Clone-and-build stays the path while there is no public image.

    The clone directory name is already guarded. This pins the rest a new
    reader needs: Docker, the env file, a start command, and the local URL.
    """
    block = _section(readme, "## Quick Start", "## Features")
    assert "Docker" in block
    assert "cp .env.example .env" in block
    assert "docker compose up" in block
    assert "http://localhost:3000" in block
    assert "docker pull" not in block


def test_roadmap_lists_open_work_tied_to_issues(readme: str) -> None:
    """The roadmap is forward work, not a list of finished boxes.

    Each unchecked item must point at a core issue. Pinning today's issue
    numbers would fail when that work ships and the item is replaced.
    """
    block = _section(readme, "## Roadmap", "## AI Agent Integration")
    open_items = [line for line in block.splitlines() if line.startswith("- [ ]")]
    assert open_items, "roadmap has no unchecked item"
    checked_only = [line for line in block.splitlines() if line.startswith("- [x]")]
    assert not checked_only, f"roadmap still lists finished work as checked boxes: {checked_only}"
    for item in open_items:
        assert _ISSUE_LINK.search(item), f"open roadmap item is not tied to a core issue: {item!r}"


def test_readme_does_not_tell_the_reader_to_pull_the_private_package(
    readme: str,
) -> None:
    """The public package may be pulled. The private package may not.

    An instruction to pull `datanika-core` would send a reader at a denied
    registry. The public pin is `ghcr.io/datanika-io/datanika:dev-bb151ad`.
    """
    pull_lines = [
        line
        for line in readme.splitlines()
        if "docker pull" in line.lower() and "denied" not in line.lower()
    ]
    assert pull_lines, "README lost the public docker pull command"
    for line in pull_lines:
        assert "ghcr.io/datanika-io/datanika-core" not in line
        if "ghcr.io/datanika-io/datanika" in line:
            assert "ghcr.io/datanika-io/datanika:dev-bb151ad" in line
