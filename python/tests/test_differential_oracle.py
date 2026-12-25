"""Compare Arrow values with the official Python client on the same Spanner target."""

import base64
import datetime
import json

from conftest import database_options, official_client

import spanner_adbc.dbapi as spanner

SQL = r"""
SELECT r.* FROM UNNEST(ARRAY<STRUCT<
  I INT64, F FLOAT64, B BOOL, S STRING, Y BYTES, D DATE, T TIMESTAMP, N NUMERIC, J JSON,
  Ints ARRAY<INT64>, Strings ARRAY<STRING>
>>[
  (42, 3.14, TRUE, 'hello', b'\x00\x01\xff', '2024-01-15', '2024-01-15T12:34:56.789012345Z',
   NUMERIC '123.456', JSON '{"a": 1, "b": [true, null], "c": "x"}', [1, 2, 3], ['a', 'b']),
  (9223372036854775807, CAST('inf' AS FLOAT64), FALSE, '', b'', '0001-01-01', '1970-01-01T00:00:00Z',
   NUMERIC '99999999999999999999999999999.999999999', JSON '[]', [], []),
  (-9223372036854775808, CAST('-inf' AS FLOAT64), TRUE, '\u65e5\u672c\u8a9e\U0001f389',
   b'\xde\xad\xbe\xef', '9999-12-31', '2200-01-01T00:00:00.123456789Z', NUMERIC '-0.000000001',
   JSON '{"nested": {"x": [1, 2, 3]}}', [100, -100], ['caf\u00e9', '']),
  (0, CAST('nan' AS FLOAT64), FALSE, 'x', b'x', '1970-01-01', '1999-12-31T23:59:59.999999999Z',
   NUMERIC '0', JSON '{"pi": 3.14, "big": 12345678901234, "text": "\u65e5"}', [1, NULL], ['x', NULL]),
  (1, CAST('-0.0' AS FLOAT64), TRUE, 'y', b'\x01', '2000-02-29', '1969-12-31T23:59:59.999999999Z',
   NUMERIC '1000000000000000000', JSON '"text"', [0], ['0']),
  (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
]) AS r WITH OFFSET AS i ORDER BY i
"""

EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)

# Conversions to a common form. float.hex() tells -0.0 from 0.0 and makes NaN equal to itself.
DRIVER = {"F": float.hex, "J": json.loads}
OFFICIAL = {
    "F": float.hex,
    "J": lambda value: json.loads(value.serialize()),
    "T": lambda value: (value - EPOCH) // datetime.timedelta(seconds=1) * 10**9 + value.nanosecond,
    "Y": base64.b64decode,
}


def _convert(row, converters):
    return {
        name: converters[name](value) if name in converters and value is not None else value
        for name, value in row.items()
    }


def test_values_match_the_official_client(spanner_database):
    with (
        spanner.connect(db_kwargs=database_options(spanner_database)) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(SQL)
        table = cur.fetch_arrow_table()
    # Python's datetime would drop the nanoseconds.
    index = table.column_names.index("T")
    table = table.set_column(index, "T", table["T"].cast("int64"))

    _, project, _, instance, _, name = spanner_database.split("/")
    database = official_client(project).instance(instance).database(name)
    with database.snapshot() as snapshot:
        official = [dict(zip(table.column_names, row)) for row in snapshot.execute_sql(SQL)]

    assert [_convert(row, DRIVER) for row in table.to_pylist()] == [
        _convert(row, OFFICIAL) for row in official
    ]
