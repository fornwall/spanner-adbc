import adbc_drivers_validation.tests.statement
from adbc_drivers_validation.tests.statement import TestStatement  # noqa: F401

from . import spanner


def pytest_generate_tests(metafunc) -> None:
    quirks = [spanner.SpannerQuirks()]
    return adbc_drivers_validation.tests.statement.generate_tests(quirks, metafunc)
