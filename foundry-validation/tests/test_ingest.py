import adbc_drivers_validation.tests.ingest
from adbc_drivers_validation.tests.ingest import TestIngest  # noqa: F401

from . import spanner

# Exercise 1-128 KiB values in each variable-length string and binary layout.
LONG_VALUE_QUERIES = {
    "ingest/string",
    "ingest/large_string",
    "ingest/string_view",
    "ingest/binary",
    "ingest/large_binary",
    "ingest/binary_view",
}


def pytest_generate_tests(metafunc) -> None:
    quirks = [spanner.SpannerQuirks()]
    return adbc_drivers_validation.tests.ingest.generate_tests(
        quirks,
        metafunc,
        ingest_dictionary_queries={f"ingest/{name}" for name in spanner.BIND_VARIANT_TYPES},
        long_value_queries=LONG_VALUE_QUERIES,
    )
