"""A wheel contains exactly the native library staged for its platform."""

import runpy
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

pytest.importorskip("setuptools")

SOURCE = Path(__file__).resolve().parents[1]


@pytest.fixture
def project(tmp_path):
    """A copy of the Python project without a native library."""
    package = tmp_path / "spanner_adbc"
    package.mkdir()
    for name in ("setup.py", "pyproject.toml", "README.md", "LICENSE", "spanner_adbc/_version.py"):
        shutil.copyfile(SOURCE / name, tmp_path / name)
    for name in ("__init__.py", "py.typed"):
        (package / name).touch()
    return tmp_path


@pytest.mark.parametrize("libraries", [(), ("libspanner_adbc.so", "spanner_adbc.dll")])
def test_wheel_requires_one_native_library(project, monkeypatch, libraries):
    for name in libraries:
        (project / "spanner_adbc" / name).touch()
    monkeypatch.chdir(project)
    monkeypatch.setattr(sys, "argv", ["setup.py", "bdist_wheel"])
    with pytest.raises(SystemExit, match="exactly one native Spanner driver library"):
        runpy.run_path("setup.py")


def test_wheel_contains_only_the_staged_library(project):
    # The second wheel reuses the first one's build directory.
    for platform, name in (("linux_x86_64", "libspanner_adbc.so"), ("win_amd64", "spanner_adbc.dll")):
        library = project / "spanner_adbc" / name
        library.touch()
        command = [sys.executable, "setup.py", "bdist_wheel", "--plat-name", platform]
        subprocess.run(command, cwd=project, check=True)
        library.unlink()
        [wheel] = (project / "dist").glob(f"*-py3-none-{platform}.whl")
        with zipfile.ZipFile(wheel) as archive:
            names = {entry for entry in archive.namelist() if entry.startswith("spanner_adbc/")}
        assert names == {
            f"spanner_adbc/{file}" for file in ("__init__.py", "_version.py", "py.typed", name)
        }
