"""The five wait sentences, from the English catalog.

The worker has no viewer locale — that choice is a browser cookie — so the
stored error and the failure notification use the English sentence. ``/runs``
paints the waiting sentence in the viewer's locale.
"""

from datanika.i18n import get_translations


def english_sentence(kind: str, *, name: str, deadline: str, run_id: str) -> str:
    key = {
        "still_running": "runs.wait_upstream_still_running",
        "failed": "runs.wait_upstream_failed",
        "cancelled": "runs.wait_upstream_cancelled",
        "not_in_window": "runs.wait_upstream_not_in_window",
    }[kind]
    template = get_translations("en")[key]
    return (
        template.replace("{name}", name).replace("{deadline}", deadline).replace("{run_id}", run_id)
    )
