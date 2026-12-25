"""ADBC driver for Google Cloud Spanner, including the native shared library.

Use :func:`connect` for a low-level ADBC database handle or
:func:`spanner_adbc.dbapi.connect` for DBAPI cursors and Arrow/DataFrame helpers.
To load by name through ``adbc_driver_manager`` (``driver="spanner"``), register
the library with ``python -m spanner_adbc.manifest install``.
"""

import functools
import pathlib
import sys
from collections.abc import Mapping

import adbc_driver_manager

from ._options import ConnectionOptions, DatabaseOptions, StatementOptions
from ._version import __version__

__all__ = [
    "connect",
    "ENTRYPOINT",
    "DatabaseOptions",
    "ConnectionOptions",
    "StatementOptions",
    "__version__",
]

#: C entrypoint exported by the shared library (see src/ffi/mod.rs).
ENTRYPOINT = "AdbcSpannerInit"


def connect(
    uri: str | None = None,
    db_kwargs: Mapping[str, str] | Mapping[DatabaseOptions, str] | None = None,
) -> adbc_driver_manager.AdbcDatabase:
    """Create a low-level ADBC database handle for Spanner.

    Parameters
    ----------
    uri:
        The database, such as ``spanner:///projects/p/instances/i/databases/d``.
        Overrides ``DatabaseOptions.URI`` in *db_kwargs*.
    db_kwargs:
        Database options keyed by :class:`DatabaseOptions` members or raw strings,
        such as credentials and emulator settings; see ``docs/options.md``.

    For a DBAPI 2.0 connection, prefer :func:`spanner_adbc.dbapi.connect`.
    """
    return adbc_driver_manager.AdbcDatabase(
        driver=_driver_path(), entrypoint=ENTRYPOINT, **_db_kwargs(uri, db_kwargs)
    )


def _db_kwargs(
    uri: str | None, db_kwargs: Mapping[str, str] | Mapping[DatabaseOptions, str] | None
) -> dict[str, str]:
    options: dict[str, str] = dict((db_kwargs or {}).items())
    if uri is not None:
        options[DatabaseOptions.URI] = uri
    return options


@functools.cache
def _driver_path() -> str:
    """Absolute path to the shared library bundled in this wheel."""
    here = pathlib.Path(__file__).resolve().parent
    name = {"darwin": "libspanner_adbc.dylib", "win32": "spanner_adbc.dll"}.get(
        sys.platform, "libspanner_adbc.so"
    )
    candidate = here / name
    if candidate.is_file():
        return str(candidate)
    raise RuntimeError(
        f"spanner_adbc: no Spanner driver library in {here} (expected {name}). "
        "Install a wheel for your platform, or copy the library that `cargo build` "
        "writes to target/debug/ into that directory."
    )
