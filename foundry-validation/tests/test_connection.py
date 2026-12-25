import adbc_drivers_validation.tests.connection

from . import spanner


def pytest_generate_tests(metafunc) -> None:
    quirks = [spanner.SpannerQuirks()]
    return adbc_drivers_validation.tests.connection.generate_tests(quirks, metafunc)


TestConnection = adbc_drivers_validation.tests.connection.TestConnection
