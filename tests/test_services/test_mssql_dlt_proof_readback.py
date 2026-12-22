"""The SQL Server proof's read-back rejects an empty destination.

The GitHub Actions job shows the same refusal against a real empty table.
This test does not open a connection.
"""

import pytest

from scripts.qa_mssql_dlt_proof import MARKER, require_marker


def test_empty_destination_is_not_a_pass():
    with pytest.raises(SystemExit, match="destination rows"):
        require_marker([])


def test_readback_accepts_only_the_marker():
    require_marker([MARKER])
    with pytest.raises(SystemExit, match="destination rows"):
        require_marker(["other"])
    with pytest.raises(SystemExit, match="destination rows"):
        require_marker([MARKER, MARKER])
