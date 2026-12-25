"""Time reading a table into Polars, with this driver and with google-cloud-spanner.

See README.md for how to run it.
"""

import argparse
import itertools
import os
import time

import polars as pl
from google.cloud import spanner

from spanner_adbc import DatabaseOptions, StatementOptions, dbapi

QUERY = "SELECT id, value, quantity, category, active FROM Benchmark"
DDL = """
    CREATE TABLE Benchmark (
        id INT64, value FLOAT64, quantity INT64, category STRING(64), active BOOL
    ) PRIMARY KEY (id)
"""


def create_database():
    instance = spanner.Client(project="test-project").instance(
        "test-instance", "projects/test-project/instanceConfigs/emulator-config", node_count=1
    )
    if not instance.exists():
        instance.create().result(timeout=60)
    database = instance.database("benchmark", ddl_statements=[DDL])
    if database.exists():
        database.drop()
    database.create().result(timeout=60)
    return database


def rows(count):
    n = pl.int_range(count)
    return pl.select(
        id=n,
        value=n * 7 % 10_000 / 100,
        quantity=n % 500,
        category=pl.format("cat-{}", n % 20),
        active=n % 2 == 0,
    )


# The readers yield after each stage: executing, fetching and building the DataFrame.
def read_adbc(connection, rows_per_batch):
    with connection.cursor() as cursor:
        cursor.adbc_statement.set_options(**{StatementOptions.ROWS_PER_BATCH: str(rows_per_batch)})
        cursor.execute(QUERY)
        yield
        table = cursor.fetch_arrow_table()
        yield
        yield pl.from_arrow(table)


def read_official(database, schema):
    with database.snapshot() as snapshot:
        result = snapshot.execute_sql(QUERY)
        yield
        fetched = list(result)
        yield
        yield pl.DataFrame(fetched, schema=schema, orient="row")


def measure(name, repeat, expected, read):
    """Print the stages of the fastest run. The first one doesn't count, as it warms up."""
    runs = []
    for _ in range(repeat + 1):
        times = [time.perf_counter()]
        for result in read():
            times.append(time.perf_counter())
        runs.append([end - start for start, end in itertools.pairwise(times)])
    assert result.sort("id").equals(expected)
    best = min(runs[1:], key=sum)
    stages = "".join(f"{seconds:>10.4f}" for seconds in [*best, sum(best)])
    print(f"{name:<20}{stages}{len(expected) / sum(best):>12,.0f}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--rows-per-batch", type=int, nargs="+", default=[8192])
    parser.add_argument("--adbc-only", action="store_true", help="leave the official client out")
    args = parser.parse_args()
    if "SPANNER_EMULATOR_HOST" not in os.environ:
        parser.error("run this under scripts/with-emulator.sh")

    database = create_database()
    expected = rows(args.rows)
    options = {DatabaseOptions.URI: f"spanner:///{database.name}"}
    with dbapi.connect(db_kwargs=options, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.adbc_ingest("Benchmark", expected, mode="append")
        print(f"{'seconds':<20}{'execute':>10}{'fetch':>10}{'frame':>10}{'total':>10}{'rows/s':>12}")
        for size in args.rows_per_batch:
            name = f"adbc, {size} a batch"
            measure(name, args.repeat, expected, lambda: read_adbc(connection, size))
        if not args.adbc_only:
            read = lambda: read_official(database, expected.schema)  # noqa: E731
            measure("google-cloud-spanner", args.repeat, expected, read)


if __name__ == "__main__":
    main()
