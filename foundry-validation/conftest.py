import os

import pytest

pytest_plugins = ["adbc_drivers_validation.tests.conftest"]

# Tests of features the driver lacks.
SKIP_BASELINE = {
    "tests/test_connection.py::TestConnection::test_get_objects_constraints_unique[spanner:googlesql]",
    "tests/test_connection.py::TestConnection::test_get_table_schema_catalog[spanner:googlesql]",
    "tests/test_connection.py::TestConnection::test_set_current_catalog[spanner:googlesql]",
    "tests/test_connection.py::TestConnection::test_set_current_schema[spanner:googlesql]",
    "tests/test_ingest.py::TestIngest::test_catalog[spanner:googlesql]",
    "tests/test_ingest.py::TestIngest::test_replace_catalog[spanner:googlesql:ingest/string]",
    "tests/test_ingest.py::TestIngest::test_temporary[spanner:googlesql:ingest/string]",
    "tests/test_ingest.py::TestIngest::test_temporary_get_objects[spanner:googlesql:ingest/string]",
}


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    # Pytest succeeds however many tests skip, so CI requires exactly the expected ones to.
    if exitstatus or "FOUNDRY_VALIDATION_CHECK_SKIP_BASELINE" not in os.environ:
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    skipped = {report.nodeid for report in reporter.stats.get("skipped", [])}
    if skipped != SKIP_BASELINE:
        reporter.write_line("\nSkipped tests differ from SKIP_BASELINE:", red=True)
        for nodeid in sorted(skipped ^ SKIP_BASELINE):
            reporter.write_line(f"{'+' if nodeid in skipped else '-'} {nodeid}")
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
