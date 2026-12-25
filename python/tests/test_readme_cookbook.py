"""Run the Python README's examples on the configured Spanner target.

Blocks marked ``docs-test: skip`` are left out. The others run unchanged, except that their
connections go to the test database.
"""

import re
from pathlib import Path

import pytest

from conftest import database_options

import spanner_adbc.dbapi as spanner

README = (Path(__file__).resolve().parents[1] / "README.md").read_text()
EXAMPLES = re.findall(r"^```python\n(.*?)^```", README, re.DOTALL | re.MULTILINE)
[SETUP] = re.findall(r"^```sql\n(.*?)^```", README, re.DOTALL | re.MULTILINE)


@pytest.fixture(scope="module")
def cookbook(spanner_database):
    """Create the table that the examples use, and redirect their connections."""
    options = database_options(spanner_database)
    connect = spanner.connect
    with connect(db_kwargs=options, autocommit=True) as conn, conn.cursor() as cur:
        create, insert = re.split(r"(?=^INSERT)", SETUP, flags=re.MULTILINE)
        cur.execute("DROP TABLE IF EXISTS Singers; " + create)
        cur.execute(insert)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(spanner, "connect", lambda uri, **kwargs: connect(None, options, **kwargs))
        yield


@pytest.mark.parametrize("code", EXAMPLES)
def test_readme_example(cookbook, code):
    exec(code, {})
