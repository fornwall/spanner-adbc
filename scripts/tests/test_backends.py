"""Run the backend and validation scripts with fake commands in place of Docker and the servers."""

import os
from pathlib import Path
import signal
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]

# With an empty config, only the endpoint of the active context reaches the right Docker host.
DOCKER = r'''
echo "$*" >>"$DOCKER_LOG"
arguments="$*"
name="${arguments#*--name }"
name="${name%% *}"
case "$arguments" in
  "context inspect "*) echo unix:///active.sock ;;
  "--host unix:///active.sock --config /nonexistent create "*)
    [ "$name" != "$TAKEN" ] || exit 1
    echo "own-$name" ;;
  "start own-$UNSTARTABLE") exit 1 ;;
  "inspect "*) echo 172.17.0.2 ;;
  "start "* | "exec "* | "rm "*) ;;
  *) exit 99 ;;
esac
'''

SUITE = r'''
case "$*" in
  *--gtest_list_tests*) printf 'SpannerStatementTest.\n%b' "$LISTED" ;;
  *--gtest_filter=-*) echo "$ADBC_SPANNER_URI"; exit "$GATE" ;;
  *) echo "$SUMMARY"; exit 1 ;;
esac
'''

WRAPPERS = {
    "with-emulator.sh": ({"SPANNER_EMULATOR_HOST": "localhost:9010"}, ["own-emulator"]),
    "with-omni.sh": ({"SPANNER_OMNI_ENDPOINT": "http://localhost:15000"}, ["own-omni"]),
    "with-toxiproxy.sh": (
        {"SPANNER_EMULATOR_HOST": "127.0.0.1:8666"}, ["own-emulator", "own-toxiproxy"],
    ),
}


class Backends(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.log = self.root / "docker.log"
        self.fake("docker", DOCKER)
        self.fake("curl", '[ "$CURL" = 0 ] || exit 22')
        self.env = {
            "PATH": f"{self.root}{os.pathsep}{os.environ['PATH']}",
            "DOCKER_LOG": str(self.log),
            "TAKEN": "",
            "UNSTARTABLE": "",
            "CURL": "0",
            "SPANNER_EMULATOR_CONTAINER": "emulator",
            "SPANNER_OMNI_CONTAINER": "omni",
            "TOXIPROXY_CONTAINER": "toxiproxy",
        }

    def fake(self, name, script):
        path = self.root / name
        path.write_text(f"#!/bin/sh\n{script}")
        path.chmod(0o755)

    def run_script(self, name, *arguments, **env):
        self.log.write_text("")
        return subprocess.run(
            [SCRIPTS / name, *arguments], env=self.env | env, capture_output=True, text=True,
        )

    def removed(self):
        removals = [line.split() for line in self.log.read_text().splitlines() if line.startswith("rm ")]
        return [container for _, _, *containers in removals for container in containers]

    def test_wrappers_select_their_backend_and_pass_on_the_status(self):
        others = {
            "SPANNER_EMULATOR_HOST": "other:9010",
            "SPANNER_OMNI_ENDPOINT": "http://other:15000",
            "SPANNER_GCP_DATABASE": "other.instance.database",
        }
        for wrapper, (backend, containers) in WRAPPERS.items():
            with self.subTest(wrapper):
                result = self.run_script(wrapper, "sh", "-c", "env; exit 23", **others)
                self.assertEqual(result.returncode, 23, result.stderr)
                variables = dict(line.split("=", 1) for line in result.stdout.splitlines())
                self.assertEqual({k: v for k, v in variables.items() if k in others}, backend)
                self.assertEqual(self.removed(), containers)

    def test_only_containers_that_a_wrapper_created_are_removed(self):
        for wrapper, failure, removed in (
            ("with-emulator.sh", {"TAKEN": "emulator"}, []),
            ("with-omni.sh", {"TAKEN": "omni"}, []),
            ("with-toxiproxy.sh", {"TAKEN": "toxiproxy"}, ["own-emulator"]),
            ("with-emulator.sh", {"UNSTARTABLE": "emulator"}, ["own-emulator"]),
        ):
            with self.subTest(wrapper, **failure):
                self.assertNotEqual(self.run_script(wrapper, "true", **failure).returncode, 0)
                self.assertEqual(self.removed(), removed)

    def test_a_terminated_wrapper_removes_its_container(self):
        self.log.write_text("")
        with subprocess.Popen(
            [SCRIPTS / "with-emulator.sh", "sh", "-c", "echo ready; sleep 60"],
            env=self.env, stdout=subprocess.PIPE, start_new_session=True,
        ) as wrapper:
            wrapper.stdout.readline()
            # Not SIGINT, which every process ignores if the tests run as a background job.
            os.killpg(wrapper.pid, signal.SIGTERM)
        self.assertEqual(self.removed(), ["own-emulator"])

    def run_adbc_validation(self, **env):
        self.fake("cargo", "")
        self.fake("cmake", "")
        self.fake("spanner_validation", SUITE)
        return self.run_script("run-adbc-validation.sh", **{
            "ADBC_VALIDATION_BUILD_DIR": str(self.root),
            "LISTED": r"  SqlIngestDuration\n  SqlIngestInterval\n  SqlIngestUInt64\n",
            "SUMMARY": "[  FAILED  ] 3 tests, listed below:",
            "GATE": "0",
        } | env)

    def test_adbc_exclusions_must_exist_and_fail(self):
        for status, change in (
            (0, {}),
            (1, {"LISTED": r"  SqlIngestDuration\n"}),
            (1, {"SUMMARY": "[  PASSED  ] 1 test.\n[  FAILED  ] 2 tests, listed below:"}),
            (1, {"SUMMARY": "[  SKIPPED ] 1 test, listed below:\n[  FAILED  ] 2 tests, listed below:"}),
            (1, {"SUMMARY": "Segmentation fault"}),
            (3, {"GATE": "3"}),
        ):
            with self.subTest(**change):
                result = self.run_adbc_validation(**change)
                self.assertEqual(result.returncode, status, result.stderr)

    def test_validation_uses_the_configured_database_or_a_new_emulator(self):
        emulator = "spanner:///projects/test-project/instances/test-instance/databases/adbc-test"
        cloud = "spanner:///projects/project/instances/instance/databases/db"
        for uri, env, removed in (
            (emulator, {}, ["own-emulator"]),
            (emulator, {"SPANNER_EMULATOR_HOST": "localhost:9010"}, []),
            (cloud, {"SPANNER_GCP_DATABASE": "project.instance.db"}, []),
        ):
            with self.subTest(**env):
                result = self.run_adbc_validation(**env)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.splitlines()[-1], uri)
                self.assertEqual(self.removed(), removed)

    def test_validation_stops_if_the_emulator_has_no_database(self):
        result = self.run_adbc_validation(SPANNER_EMULATOR_HOST="localhost:9010", CURL="1")
        self.assertEqual(result.returncode, 22, result.stderr)

if __name__ == "__main__":
    unittest.main()
