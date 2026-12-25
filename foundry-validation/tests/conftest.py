import os
import sys
from pathlib import Path

import pytest

from . import spanner


@pytest.fixture(scope="session")
def driver() -> spanner.SpannerQuirks:
    return spanner.SpannerQuirks()


@pytest.fixture(scope="session")
def driver_path() -> str:
    if library := os.environ.get("ADBC_SPANNER_LIBRARY"):
        return str(Path(library).resolve())
    library = {
        "win32": "spanner_adbc.dll",
        "darwin": "libspanner_adbc.dylib",
    }.get(sys.platform, "libspanner_adbc.so")
    return str(Path(__file__).resolve().parents[2] / "target" / "debug" / library)


@pytest.fixture(scope="module")
def conn(conn_factory, driver):
    # Foundry expects secondary_schema to exist before schema-scoped tests run.
    # Keep connection setup lazy so query linting can still run without a database.
    with conn_factory() as connection:
        with connection.cursor() as cursor:
            schema = driver.quote_identifier(driver.features.secondary_schema)
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        yield connection
