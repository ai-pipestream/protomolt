"""Check the snapshot upload gate using a disposable Gradle build and local HTTP registry."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest

ROOT = Path(__file__).resolve().parents[2]
PUBLISH = "publishMavenPublicationToRegistryRepository"
FIRST = "/example/first/1-SNAPSHOT/maven-metadata.xml"
LAST = "/example/last/1-SNAPSHOT/maven-metadata.xml"
FIRST_ARTIFACT = "/example/first/maven-metadata.xml"
LAST_ARTIFACT = "/example/last/maven-metadata.xml"
LOCATIONS = [FIRST, FIRST_ARTIFACT, LAST, LAST_ARTIFACT]


class Registry(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append(self.path)
        status, data = self.server.replies.get(self.path, (404, b""))
        if data is None:
            self.send_response(status)
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b"<")
            self.connection.settimeout(35)
            if self.connection.recv(1) == b"":
                self.server.disconnected.set()
            return
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_PUT(self):
        self.server.writes.append(self.path)
        self.send_error(500)

    def log_message(self, *args):
        pass


class SnapshotCheck(unittest.TestCase):
    def setUp(self):
        self.registry = ThreadingHTTPServer(("127.0.0.1", 0), Registry)
        self.addCleanup(self.registry.server_close)
        self.registry.disconnected = threading.Event()
        self.registry.requests = []
        self.registry.writes = []
        self.registry.replies = {}
        threading.Thread(target=self.registry.serve_forever, daemon=True).start()
        self.addCleanup(self.registry.shutdown)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.project = Path(tmp.name)
        for module in ("first", "last"):
            (self.project / module).mkdir()
        (self.project / "settings.gradle").write_text("include 'first', 'last'")
        (self.project / "build.gradle").write_text("""
subprojects {
    apply plugin: 'java'
    apply plugin: 'maven-publish'
    group = 'example'
    version = '1-SNAPSHOT'
    publishing {
        publications { maven(MavenPublication) { from components.java } }
        repositories {
            maven {
                name = 'Registry'
                url = uri('http://127.0.0.1:%d')
                allowInsecureProtocol = true
            }
        }
    }
}
""" % self.registry.server_port)

    def gradle(self, task):
        return subprocess.run(
            [ROOT / "gradlew", "-I", ROOT / "gradle/registry-metadata.init.gradle",
             "--console=plain", "--max-workers=2", task],
            cwd=self.project, timeout=180, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def test_checks_all_modules_before_any_upload(self):
        self.registry.replies = {FIRST: (200, b"<metadata/>"), LAST: (200, b"")}
        run = self.gradle(PUBLISH)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Empty Maven metadata", run.stdout)
        self.assertIn(LAST, run.stdout)
        self.assertEqual(LOCATIONS, self.registry.requests)
        self.assertEqual([], self.registry.writes)

    def test_broken_artifact_metadata_prevents_module_uploads(self):
        self.registry.replies = {path: (200, b"<metadata/>") for path in LOCATIONS}
        self.registry.replies[LAST_ARTIFACT] = (200, b"")
        run = self.gradle(PUBLISH)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Empty Maven metadata", run.stdout)
        self.assertIn(LAST_ARTIFACT, run.stdout)
        self.assertEqual([], self.registry.writes)

    def test_body_stall_cancels_request_before_upload(self):
        self.registry.replies = {FIRST: (200, None)}
        run = self.gradle(PUBLISH)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Timed out reading Maven metadata", run.stdout)
        self.assertTrue(self.registry.disconnected.wait(2))
        self.assertEqual([], self.registry.writes)

    def test_new_version_and_valid_metadata(self):
        self.registry.replies = {LAST: (200, b"<metadata/>")}
        run = self.gradle("checkRegistryMetadata")
        self.assertEqual(0, run.returncode, run.stdout)
        self.assertEqual(LOCATIONS, self.registry.requests)

    def test_collects_broken_xml_and_wrong_root(self):
        self.registry.replies = {FIRST: (200, b"<metadata>"), LAST: (200, b"<html/>")}
        run = self.gradle("checkRegistryMetadata")
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Invalid Maven metadata", run.stdout)
        self.assertIn("Expected Maven metadata", run.stdout)

    def test_registry_outage_is_not_a_new_module(self):
        self.registry.replies = {FIRST: (503, b"")}
        run = self.gradle(PUBLISH)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("HTTP 503", run.stdout)
        self.assertEqual([], self.registry.writes)


if __name__ == "__main__":
    unittest.main()
