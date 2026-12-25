"""Option enums, and options passed through the Python wrappers."""

import re
from pathlib import Path

import pytest

from conftest import database_options

import spanner_adbc
import spanner_adbc.dbapi as spanner
from spanner_adbc import ConnectionOptions, DatabaseOptions, StatementOptions

OPTIONS_MD = Path(__file__).resolve().parents[2] / "docs" / "options.md"
SHARED = "Shared options (connection and statement)"


@pytest.mark.parametrize(
    "enum_cls,sections",
    [
        (DatabaseOptions, ["Database options"]),
        (ConnectionOptions, ["Connection-only options", SHARED]),
        (StatementOptions, ["Statement-only options", SHARED]),
    ],
)
def test_enums_match_the_option_reference(enum_cls, sections):
    # src/options/tests.rs checks that the reference has every option of the driver.
    documented = set()
    for section in sections:
        [table] = re.findall(rf"^## {re.escape(section)}\n(.*?)^##", OPTIONS_MD.read_text(), re.M | re.S)
        documented.update(re.findall(r"^\| `([^`]+)` \|", table, re.M))
    members = {member.value for member in enum_cls}
    assert members <= documented
    # Standard ADBC options without a member are set by the driver manager or can't be changed.
    missing = {key for key in documented - members if key.startswith("spanner.")}
    assert missing <= {"spanner.commit_stats.mutation_count"}  # read-only


@pytest.mark.parametrize(
    "platform,library",
    [
        ("linux", "libspanner_adbc.so"),
        ("darwin", "libspanner_adbc.dylib"),
        ("win32", "spanner_adbc.dll"),
    ],
)
def test_driver_path_depends_on_the_platform(tmp_path, monkeypatch, platform, library):
    monkeypatch.setattr(spanner_adbc, "__file__", str(tmp_path / "__init__.py"))
    monkeypatch.setattr(spanner_adbc.sys, "platform", platform)
    with pytest.raises(RuntimeError, match=f"expected {library}"):
        spanner_adbc._driver_path()
    (tmp_path / library).touch()
    assert spanner_adbc._driver_path() == str(tmp_path / library)


def test_low_level_connect():
    uri = "spanner:///projects/p/instances/i/databases/d"
    options = {
        DatabaseOptions.URI: "spanner:///projects/p/instances/i/databases/overridden",
        DatabaseOptions.RPC_TIMEOUT_CONNECT: "12.5",
    }
    with spanner_adbc.connect(uri, options) as database:
        assert database.get_option(DatabaseOptions.URI.value) == uri
        assert database.get_option_float(DatabaseOptions.RPC_TIMEOUT_CONNECT.value) == 12.5


def test_dbapi_connect_passes_options_at_every_level(spanner_database):
    with spanner.connect(
        db_kwargs={**database_options(spanner_database), DatabaseOptions.RPC_TIMEOUT_CONNECT: "12.5"},
        conn_kwargs={
            # The `autocommit` argument wins.
            ConnectionOptions.AUTOCOMMIT: "false",
            ConnectionOptions.REQUEST_TAG: "python-test",
        },
        autocommit=True,
    ) as conn:
        assert conn.adbc_database.get_option_float(DatabaseOptions.RPC_TIMEOUT_CONNECT.value) == 12.5
        assert conn.adbc_connection.get_option(ConnectionOptions.AUTOCOMMIT.value) == "true"
        assert conn.adbc_connection.get_option(ConnectionOptions.REQUEST_TAG.value) == "python-test"
        with conn.cursor(adbc_stmt_kwargs={StatementOptions.ROWS_PER_BATCH: "1024"}) as cur:
            assert cur.adbc_statement.get_option_int(StatementOptions.ROWS_PER_BATCH.value) == 1024
