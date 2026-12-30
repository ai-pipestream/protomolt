"""Exercise the live script's service and health gates without a Docker daemon."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class TeiHealthTest(unittest.TestCase):
    def setUp(self):
        fixture = tempfile.TemporaryDirectory()
        self.addCleanup(fixture.cleanup)
        self.root = Path(fixture.name)
        self.script = self.root / "scripts/nano1-tei-live.sh"
        self.script.parent.mkdir()
        shutil.copy(Path(__file__).with_name(self.script.name), self.script)
        for name in ("deploy/nano1/check-host.sh", "scripts/nano1-build-tei.sh"):
            self.command(name, "exit 0")

        # Stop at the first RPC after the health gate. Large service lists expose
        # readers that exit early and break the producer's pipe after a match.
        self.command("docker", r'''
case "$*" in
    "compose "*) exit 0 ;;
    *" list")
        echo "$SERVICE"
        if [ "$LONG_LIST" = 1 ]; then
            seq 1 200000
        fi ;;
    *" grpc.health.v1.Health/Check")
        echo "$HEALTH"
        exit "$HEALTH_EXIT" ;;
    *" tei.v1.Info/Info") echo "reached Info" >&2; exit 42 ;;
    *) exit 99 ;;
esac
''')

    def command(self, name, body):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/usr/bin/env bash\nset -eu\n" + body + "\n")
        path.chmod(0o755)

    def probe(self, **overrides):
        env = dict(PATH=f"{self.root}:{os.environ['PATH']}", PROTOMOLT_NANO1_TEI_LIVE="1",
                   HEALTH='{"status":"SERVING"}', HEALTH_EXIT="0", SERVICE="tei.v1.Embed",
                   LONG_LIST="0")
        env.update(overrides)
        return subprocess.run(["bash", self.script], env=env, text=True, capture_output=True, timeout=10)

    def test_early_match_in_long_service_list_reaches_info(self):
        result = self.probe(LONG_LIST="1")
        self.assertEqual(42, result.returncode, result.stderr)
        self.assertIn("reached Info", result.stderr)

    def test_rejects_bad_status_or_failed_rpc_before_info(self):
        for args in ({"SERVICE": "teiXv1XEmbed"}, {"HEALTH_EXIT": "7"},
                     {"HEALTH": '{"status":"NOT_SERVING"}'}, {"HEALTH": '{"status":"UNKNOWN"}'},
                     {"HEALTH": '{"message":"SERVING"}'}, {"HEALTH": "SERVING"}):
            with self.subTest(args=args):
                result = self.probe(**args)
                self.assertEqual(int(args.get("HEALTH_EXIT", "1")), result.returncode, result.stderr)
                self.assertNotIn("reached Info", result.stderr)


if __name__ == "__main__":
    unittest.main()
