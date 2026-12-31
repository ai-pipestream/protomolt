"""Offline checks for Docker authentication, digest lookup and CI fixture recovery."""

import contextlib
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import registry_retry


def failed(reason):
    return subprocess.CompletedProcess([], 1, "", reason)


OK = subprocess.CompletedProcess([], 0, "index digest", "")


class RegistryRetryTest(unittest.TestCase):
    def exercise(self, operation, target, outcomes):
        errors = io.StringIO()
        with (patch.object(subprocess, "run", side_effect=outcomes) as docker,
              patch.object(registry_retry.time, "sleep") as sleep,
              contextlib.redirect_stderr(errors)):
            code = registry_retry.run(operation, target)
        return code, docker, sleep, errors.getvalue()

    @patch.dict(os.environ, REGISTRY_USER="test-user", REGISTRY_TOKEN="test-secret")
    def test_replays_password_over_stdin_only_and_does_not_print_the_error_body(self):
        code, docker, sleep, errors = self.exercise("login", "dhi.io", [
            failed("unexpected status: 504 Gateway Timeout test-secret"),
            subprocess.TimeoutExpired("docker login", 60), OK])
        self.assertEqual(0, code)
        self.assertEqual([5, 10], [c.args[0] for c in sleep.call_args_list])
        self.assertIn("registry service error", errors)
        self.assertIn("registry timeout", errors)
        self.assertNotIn("test-secret", errors)
        for call in docker.call_args_list:
            self.assertEqual(["docker", "login", "dhi.io", "--username", "test-user", "--password-stdin"],
                             call.args[0])
            self.assertEqual("test-secret\n", call.kwargs["input"])
            self.assertNotIn("REGISTRY_TOKEN", call.kwargs["env"])
            self.assertEqual(60, call.kwargs["timeout"])

    def test_refused_access_and_unknown_errors_stop_immediately(self):
        for message in ("401 Unauthorized", "403 Forbidden", "denied: access", "manifest unknown"):
            with self.subTest(message=message):
                code, docker, sleep, errors = self.exercise("pull", "fixture", [failed(message)])
                self.assertNotEqual(0, code)
                docker.assert_called_once()
                sleep.assert_not_called()
                self.assertIn("stopping", errors)
                if message != "manifest unknown":
                    self.assertIn("refused access", errors)

    def test_rate_limit_and_outages_exhaust_the_budget(self):
        for message in ("429 Too Many Requests", "toomanyrequests:", "500 Internal Server Error",
                        "502 Bad Gateway", "i/o timeout", "context deadline exceeded"):
            with self.subTest(message=message):
                code, docker, sleep, errors = self.exercise("pull", "fixture", [failed(message)] * 3)
                self.assertNotEqual(0, code)
                self.assertEqual(3, docker.call_count)
                self.assertEqual(240, docker.call_args.kwargs["timeout"])
                self.assertEqual(2, sleep.call_count)
                self.assertIn("3/3", errors)

    def test_inspection_prints_the_recovered_digest(self):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            code, docker, _, _ = self.exercise("inspect", "dhi.io/image", [
                failed("failed to fetch oauth token: 503 Service Unavailable"), OK])
        self.assertEqual(0, code)
        self.assertEqual(["docker", "buildx", "imagetools", "inspect", "dhi.io/image"],
                         docker.call_args.args[0])
        self.assertEqual(OK.stdout, output.getvalue())

    def test_ci_logout_preserves_the_restore_status_in_both_jobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            stub = Path(tmp) / "docker"
            stub.write_text("""#!/bin/bash
if [[ -v REGISTRY_TOKEN ]]; then echo leaked >> "$LOG"; fi
echo "$1" >> "$LOG"
case "$1" in
  login) read -r password && [[ "$password" == test-secret ]] ;;
  tag) echo "$3" >> "$IMAGES"; exit "$TAG_EXIT" ;;
  logout) exit "$LOGOUT_EXIT" ;;
esac
""")
            stub.chmod(0o755)
            log = Path(tmp) / "calls"
            images = Path(tmp) / "images"
            restored = {}
            for job in ("build", "integration"):
                for tag, logout, expected in [(0, 0, 0), (1, 0, 123), (0, 1, 1), (1, 1, 123)]:
                    with self.subTest(job=job, tag=tag, logout=logout):
                        log.write_text("")
                        images.write_text("")
                        env = dict(PATH=f"{tmp}:{os.environ['PATH']}", LOG=str(log), IMAGES=str(images),
                                   TAG_EXIT=str(tag),
                                   LOGOUT_EXIT=str(logout), REGISTRY_USER="test-user",
                                   REGISTRY_TOKEN="test-secret")
                        result = subprocess.run(["bash", Path(__file__).with_name("ci-images.sh"),
                                                 "restore-ci", job], env=env, capture_output=True,
                                                text=True, timeout=30)
                        self.assertEqual(expected, result.returncode, result.stderr)
                        calls = log.read_text().splitlines()
                        self.assertEqual("login", calls[0])
                        self.assertIn("tag", calls)
                        self.assertNotIn("leaked", calls)
                        self.assertEqual("logout", calls[-1])
                        if not tag and not logout:
                            restored[job] = images.read_text().splitlines()

            # The Iceberg and Redis suites use these fixtures in both workflow jobs.
            for image in ("localstack/localstack", "postgres", "apache/gravitino-iceberg-rest"):
                with self.subTest(image=image):
                    build = [name for name in restored["build"] if name.startswith(image + ":")]
                    integration = [name for name in restored["integration"] if name.startswith(image + ":")]
                    self.assertEqual(1, len(build))
                    self.assertEqual(build, integration)

    def test_restore_pulls_missing_images_and_propagates_docker_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            stub = Path(tmp) / "docker"
            stub.write_text("""#!/bin/bash
echo "$*" >> "$LOG"
case "$*" in
  "pull --quiet ghcr.io/"*opensearch*) echo 'manifest unknown' >&2; exit 1 ;;
  "pull --quiet opensearchproject/"*) exit "$HUB_EXIT" ;;
  "tag "*) exit "$TAG_EXIT" ;;
esac
""")
            stub.chmod(0o755)
            log = Path(tmp) / "calls"
            for hub, tag in [(0, 0), (1, 0), (0, 1)]:
                with self.subTest(hub=hub, tag=tag):
                    log.write_text("")
                    env = dict(PATH=f"{tmp}:{os.environ['PATH']}", LOG=str(log),
                               HUB_EXIT=str(hub), TAG_EXIT=str(tag))
                    result = subprocess.run(["bash", Path(__file__).with_name("ci-images.sh"),
                                             "restore", "integration"], env=env,
                                            capture_output=True, text=True, timeout=30)
                    self.assertEqual(not (hub or tag), result.returncode == 0, result.stderr)
                    calls = log.read_text()
                    self.assertIn("pull --quiet opensearchproject/", calls)
                    self.assertIn("tag ghcr.io/", calls)
                    self.assertNotIn("pull --quiet apache/", calls)


if __name__ == "__main__":
    unittest.main()
