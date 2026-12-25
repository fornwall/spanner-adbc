"""Python, pandas and Polars values, written to and read back from the configured Spanner target."""

import datetime
import decimal

import polars as pl
from polars.testing import assert_frame_equal

from conftest import database_options

import spanner_adbc.dbapi as spanner

UTC = datetime.timezone.utc


def test_python_rows_read_back_into_pandas(spanner_database):
    columns = {
        "Id": "INT64 NOT NULL",
        "Name": "STRING(MAX)",
        "Active": "BOOL",
        "Score": "FLOAT64",
        "Data": "BYTES(MAX)",
        "Day": "DATE",
        "Ts": "TIMESTAMP",
        "Amount": "NUMERIC",
        "Tags": "ARRAY<INT64>",
    }
    rows = [
        dict(zip(columns, values))
        for values in [
            (1, "Alice", True, 1.5, b"\x00\xff", datetime.date(2024, 1, 15),
             datetime.datetime(2024, 1, 15, 10, 30, tzinfo=UTC), decimal.Decimal("123.456"), [1, 2]),
            (2, "Bob", False, -2.25, b"", datetime.date(2020, 6, 1),
             datetime.datetime(2020, 6, 1, tzinfo=UTC), decimal.Decimal("-0.5"), []),
        ]
    ]
    with (
        spanner.connect(db_kwargs=database_options(spanner_database), autocommit=True) as conn,
        conn.cursor() as cur,
    ):
        definitions = ", ".join(f"{name} {sql_type}" for name, sql_type in columns.items())
        cur.execute(
            "DROP TABLE IF EXISTS AdbcPandas; "
            f"CREATE TABLE AdbcPandas ({definitions}) PRIMARY KEY (Id)"
        )
        cur.executemany(
            f"INSERT INTO AdbcPandas ({', '.join(columns)}) VALUES (@{', @'.join(columns)})", rows
        )
        cur.execute("SELECT * FROM AdbcPandas ORDER BY Id")
        frame = cur.fetch_df()
    frame["Tags"] = frame["Tags"].map(list)  # from NumPy arrays
    assert frame.to_dict("records") == rows


def test_polars_frame_round_trips(spanner_database):
    """Ingest and read back each type as a column and as a list, with NULLs, then only NULLs."""
    types = {
        "INT64": (pl.Int64, [1, -2]),
        "STRING(MAX)": (pl.String, ["Alice", ""]),
        "BOOL": (pl.Boolean, [True, False]),
        "FLOAT32": (pl.Float32, [1.5, -2.25]),
        "FLOAT64": (pl.Float64, [1.5, -2.25]),
        "BYTES(MAX)": (pl.Binary, [b"\x00\xff", b""]),
        "DATE": (pl.Date, [datetime.date(2024, 1, 15), datetime.date(2020, 6, 1)]),
        "TIMESTAMP": (
            pl.Datetime("ns", "UTC"),
            [datetime.datetime(2024, 1, 15, 10, 30, tzinfo=UTC), datetime.datetime(2020, 6, 1, tzinfo=UTC)],
        ),
        "NUMERIC": (pl.Decimal(38, 9), [decimal.Decimal("123.456"), decimal.Decimal("-0.5")]),
    }
    series = [pl.Series("Id", [1, 2, 3])]
    definitions = ["Id INT64 NOT NULL"]
    for i, (sql_type, (dtype, values)) in enumerate(types.items()):
        series.append(pl.Series(f"C{i}", [*values, None], dtype))
        series.append(pl.Series(f"L{i}", [values, [None], None], pl.List(dtype)))
        definitions += [f"C{i} {sql_type}", f"L{i} ARRAY<{sql_type}>"]
    frame = pl.DataFrame(series)

    with (
        spanner.connect(db_kwargs=database_options(spanner_database), autocommit=True) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(
            "DROP TABLE IF EXISTS AdbcPolars; "
            f"CREATE TABLE AdbcPolars ({', '.join(definitions)}) PRIMARY KEY (Id)"
        )
        assert cur.adbc_ingest("AdbcPolars", frame, mode="append") == 3
        out = pl.read_database("SELECT * FROM AdbcPolars ORDER BY Id", connection=conn)
        assert_frame_equal(out, frame)

        # Polars gives these columns the types Null and List(Null).
        nulls = pl.DataFrame({"Id": [4, 5], "C0": [None, None], "L0": [[], [None]]})
        assert cur.adbc_ingest("AdbcPolars", nulls, mode="append") == 2
        cur.executemany("INSERT INTO AdbcPolars (Id, C0, L0) VALUES (@Id + 2, @C0, @L0)", nulls)
        cur.execute("SELECT C0, L0 FROM AdbcPolars WHERE Id > 3 ORDER BY Id")
        assert cur.fetchall() == [(None, []), (None, [None])] * 2
