"""Manifest rendering, installation and discovery by the driver manager."""

import sys
import tomllib
from pathlib import Path

import adbc_driver_manager
import pytest

from spanner_adbc import manifest


def test_library_path_round_trips_through_toml(tmp_path):
    library = tmp_path / 'back\\slash quote" tab\t line\n control\x01 del\x7f snow☃𐐀' / "driver.so"
    document = tomllib.loads(manifest.manifest_text(library))
    assert document["Driver"]["shared"] == str(library.resolve())


def test_failed_install_keeps_the_existing_manifest(tmp_path, monkeypatch):
    target = tmp_path / manifest.MANIFEST_NAME
    target.write_text("original manifest", encoding="utf-8")

    def fail_replace(self, target):
        raise PermissionError("manifest is read-only")

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(PermissionError, match="read-only"):
        manifest.install(tmp_path, library="driver.so")
    assert target.read_text(encoding="utf-8") == "original manifest"
    assert list(tmp_path.iterdir()) == [target]


def test_install_keeps_the_manifest_permissions(tmp_path):
    reference = tmp_path / "reference.toml"
    reference.touch()
    target = manifest.install(tmp_path, library="old.so")
    assert target.stat().st_mode == reference.stat().st_mode
    target.chmod(0o640)
    manifest.install(tmp_path, library="new.so")
    assert target.stat().st_mode & 0o777 == 0o640
    assert tomllib.loads(target.read_text())["Driver"]["shared"].endswith("new.so")


@pytest.mark.parametrize("error", [RuntimeError("driver library missing"), PermissionError("access denied")])
def test_cli_reports_install_errors_without_a_traceback(monkeypatch, capsys, error):
    def fail_install(directory):
        raise error

    monkeypatch.setattr(manifest, "install", fail_install)
    with pytest.raises(SystemExit) as exc:
        manifest.main(["install"])
    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert not captured.out
    assert captured.err == f"python -m spanner_adbc.manifest: {error}\n"


def test_cli_output(tmp_path, capsys):
    assert manifest.main(["path"]) == 0
    assert capsys.readouterr().out == f"{manifest.default_install_dir() / 'spanner.toml'}\n"
    assert manifest.main(["print"]) == 0
    assert capsys.readouterr().out == manifest.manifest_text()
    assert manifest.main(["install", "--dir", str(tmp_path)]) == 0
    assert "ADBC_DRIVER_PATH" in capsys.readouterr().out


@pytest.mark.parametrize(
    "platform,expected",
    [("darwin", "Library/Application Support/ADBC/Drivers"), ("win32", "AppData/ADBC/Drivers")],
)
def test_default_directory_on_other_platforms(tmp_path, monkeypatch, platform, expected):
    monkeypatch.setattr(sys, "prefix", sys.base_prefix)
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "AppData"))
    assert manifest.default_install_dir() == tmp_path / expected


@pytest.mark.skipif(
    tuple(int(part) for part in adbc_driver_manager.__version__.split(".")[:2]) < (1, 11),
    reason="loading by URI scheme needs adbc-driver-manager 1.11 or later",
)
@pytest.mark.parametrize("prefix,config_home", [("venv", None), ("base", None), ("base", "config")])
def test_driver_manager_finds_the_installed_manifest(tmp_path, monkeypatch, prefix, config_home):
    monkeypatch.setattr(sys, "prefix", str(tmp_path / prefix))
    monkeypatch.setattr(sys, "base_prefix", str(tmp_path / "base"))
    monkeypatch.setenv("HOME", str(tmp_path))
    if config_home:
        monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / config_home))
    else:
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    assert manifest.main([]) == 0

    uri = "spanner:///projects/p/instances/i/databases/d"
    # Without a driver name, the URI scheme selects the manifest.
    for name in ({"driver": "spanner"}, {}):
        with adbc_driver_manager.AdbcDatabase(uri=uri, **name) as database:
            assert database.get_option("uri") == uri
