"""Repeat the five Valkey suites and retain each run's XML, including server logs."""

import os
from pathlib import Path
import shutil
import subprocess
from xml.etree import ElementTree

SUITES = ("BoundedArchiveHostIT", "BoundedArchiveProcessIT",
          "BoundedArchiveEmbeddingIT", "RedisServiceCompositionIT", "TemporaryDriveStorageIT")
CRASH_TEST = "sigkillDuringPublicationPreservesHeadAndRestartReclaimsUnpublishedBytes()"


def verify(directory):
    total = 0
    for suite in SUITES:
        reports = list(directory.glob(f"TEST-*.{suite}.xml"))
        if len(reports) != 1:
            raise SystemExit(f"{directory}: expected one report for {suite}")
        root = ElementTree.parse(reports[0]).getroot()
        cases = root.findall("testcase")
        if not cases or any(int(root.attrib[k]) for k in ("skipped", "failures", "errors")):
            raise SystemExit(f"{suite}: missing, skipped or failed tests")
        if suite == "BoundedArchiveProcessIT" and CRASH_TEST not in {case.get("name") for case in cases}:
            raise SystemExit(f"{suite}: missing {CRASH_TEST}")
        if "valkey" not in (root.findtext("system-out") or "").lower():
            raise SystemExit(f"{suite}: no Valkey server output in the report")
        total += len(cases)
    return total


def main():
    temp = Path(os.environ["RUNNER_TEMP"])
    reports = temp / "valkey-reports"
    reports.mkdir()
    env = dict(os.environ, PROTOMOLT_VALKEY_TEST_LOGS="true")
    for override in ("PROTOMOLT_REDIS_TEST_IMAGE", "PROTOMOLT_REDIS_TEST_SERVER"):
        env.pop(override, None)
    command = ["./gradlew", "-I", "gradle/public-maven.init.gradle", f"-Dmaven.repo.local={temp}/valkey-m2",
               ":protomolt-repo-service:integrationTest", "--rerun", "--max-workers=2", "--console=plain"]
    for suite in SUITES:
        command.extend(["--tests", f"*{suite}"])
    source = Path("repo/service/build/test-results/integrationTest")
    for attempt in range(1, 6):
        destination = reports / str(attempt)
        destination.mkdir()
        result = subprocess.run(command, env=env)
        for report in source.glob("TEST-*.xml"):
            shutil.move(report, destination / report.name)
        result.check_returncode()
        print(f"Valkey run {attempt}/5: {verify(destination)} passed", flush=True)


if __name__ == "__main__":
    main()
