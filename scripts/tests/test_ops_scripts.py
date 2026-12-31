"""Exercise shell gates with local fixtures, never live services."""
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import tempfile
import unittest

from scripts import inspect_cold_files, storage_log_metrics

SCRIPTS = Path(__file__).resolve().parents[1]


def shell_function(script, name):
    text = (SCRIPTS / script).read_text()
    return re.search(r"^" + name + r"\(\) \{.*?^\}", text, re.M | re.S).group() + "\n"


class OpsScriptTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "scripts").mkdir()

    def invoke(self, script, **env):
        return subprocess.run(["bash", "-c", script], cwd=self.root, capture_output=True,
                              text=True, timeout=10, env=dict(os.environ, **env))

    def test_ci_status_and_summary(self):
        shutil.copy(SCRIPTS / "ci_system_test.sh", self.root / "scripts")
        child = self.root / "scripts/system_test_flows.sh"
        child.write_text('#!/bin/sh\necho "$SUMMARY"\nexit "$CHILD"\n')
        child.chmod(0o755)
        for summary, rc, expected in [
            ("30 pass | 4 warn | 0 fail", 0, 0),
            ("30 pass | 4 warn | 0 fail", 1, 1),
            ("30 pass | 4 warn | 1 fail", 0, 1),
            ("30 pass | 5 warn | 0 fail", 0, 1),
            ("29 pass | 0 warn | 0 fail", 0, 1),
            ("30 pass | 0 warn", 0, 1), ("", 0, 1),
        ]:
            result = self.invoke("bash scripts/ci_system_test.sh", CHILD=str(rc),
                                 SUMMARY="Results: " + summary if summary else "")
            self.assertEqual(result.returncode, expected, result.stdout)

    def test_replay_missing_empty_literal_glob_and_valid_seed(self):
        shutil.copy(SCRIPTS / "conformance_replay.sh", self.root / "scripts")
        binary = self.root / "build/bin/gtron-replay"
        binary.parent.mkdir(parents=True)
        binary.write_text("#!/bin/sh\nexit 0\n")
        binary.chmod(0o755)
        corpus = self.root / "test/fixtures/mainnet-blocks"
        for name in ("smoke", "incomplete"):
            (corpus / name).mkdir(parents=True)
            (corpus / name / "blocks.bin").write_bytes(b"fixture")
        (corpus / "smoke/seed.json").write_text("{}")
        (corpus / "incomplete/seed.json").touch()
        (self.root / "smoke").touch()
        for ranges in ("smoke missing", "smoke incomplete", "sm*", "", "smoke\nmissing", "smoke"):
            result = self.invoke("bash scripts/conformance_replay.sh", SKIP_BUILD="1",
                                 RANGES=ranges, EXIT_GATE="0")
            self.assertEqual(result.returncode, 0 if ranges == "smoke" else 1, result.stdout)

    def test_broadcast_requires_successful_signing_and_explicit_rejection(self):
        snippet = shell_function("system_test_flows.sh", "run_tx_expect_reject") + r'''
set -uo pipefail
ok() { echo PASS; }
fail() { echo FAIL; }
TXSIGN=sign
WITNESS_KEY=fixture
sign() { cat; return "$SIGN_RC"; }
http_post() {
  if [[ "$1" == /build ]]; then echo '{"raw_data_hex":"01"}'; return; fi
  echo "$RESPONSE"
  return "$CURL_RC"
}
run_tx_expect_reject test /build '{}'
'''
        for response, sign, curl, expected in [
            ('{"result":false}', 0, 0, "PASS"), ('{"result":true}', 0, 0, "FAIL"),
            ('{"result":false}', 1, 0, "FAIL"), ('{"result":false}', 0, 22, "FAIL"),
            ("", 0, 7, "FAIL"), ("{}", 0, 0, "FAIL"), ("bad", 0, 0, "FAIL"),
        ]:
            result = self.invoke(snippet, RESPONSE=response, SIGN_RC=str(sign), CURL_RC=str(curl))
            self.assertEqual(result.stdout.strip(), expected, result.stderr)

    def test_cross_state_errors_do_not_compare_equal(self):
        script = "system_test_cross_flows.sh"
        snippet = shell_function(script, "json_field") + shell_function(script, "assert_state_eq") + r'''
set -euo pipefail
GTRON_HTTP=1 JAVA_HTTP=2 DEBUG_FAILED_RESPONSES=""
http_post() { echo "$BODY"; return "$RC"; }
pass() { echo PASS; }
fail() { echo FAIL; }
assert_state_eq state /test '{}' "d.get('amount',0)"
'''
        for body, rc in [("", 7), ("{}", 0), ('{"Error":"bad"}', 0),
                         ('{"code":"OTHER_ERROR","message":"failed"}', 0),
                         ('{"amount":null}', 0), ("invalid", 0), ('{"amount":0}', 0)]:
            result = self.invoke(snippet, BODY=body, RC=str(rc))
            self.assertEqual(result.stdout.strip(), "PASS" if body == '{"amount":0}' else "FAIL",
                             result.stderr)

        allow_empty_snippet = (
            shell_function(script, "json_field")
            + shell_function(script, "assert_state_eq")
            + r'''
set -euo pipefail
GTRON_HTTP=1 JAVA_HTTP=2 DEBUG_FAILED_RESPONSES=""
http_post() { if [[ "$1" == "127.0.0.1:1" ]]; then echo "$GBODY"; else echo "$JBODY"; fi; return "$RC"; }
pass() { echo PASS; }
fail() { echo FAIL; }
assert_state_eq state /wallet/getdelegatedresourcev2 '{}' "sum(r.get('frozen_balance_for_bandwidth',0) for r in d.get('delegatedResource',[]))" 1
'''
        )
        for gbody, jbody, rc, expected in [
            ('{"delegatedResource":[]}', "{}", 0, "PASS"),
            ("{}", "{}", 0, "PASS"),
            ("", "{}", 7, "FAIL"),
            ('{"Error":"bad"}', "{}", 0, "FAIL"),
            ('{"code":"OTHER_ERROR","message":"failed"}', "{}", 0, "FAIL"),
            ("invalid", "{}", 0, "FAIL"),
        ]:
            result = self.invoke(allow_empty_snippet, GBODY=gbody, JBODY=jbody, RC=str(rc))
            self.assertEqual(result.stdout.strip(), expected, result.stderr)

    def test_watchdog_recovers_and_flags_drift_and_dead_process(self):
        script = "system_test_stress.sh"
        snippet = shell_function(script, "start_watchdog") + shell_function(script, "require_watchdog") + r'''
set -euo pipefail
WORK_DIR=$PWD JAVA_HTTP=1 GTRON_HTTP=2 DRIFT_LIMIT=50 KEEP_ALIVE=1
WATCHDOG_INTERVAL=5 DRIFT_STREAK_LIMIT=6
log() { :; }
fail() { echo "$*"; exit 1; }
watchdog_head() {
    if [[ ! -f first ]]; then touch first; return 1; fi
    if [[ "$1" == 1 ]]; then echo 100; else echo 1; fi
}
sleep() { if [[ -f watchdog.failed ]]; then exit 0; fi; }
start_watchdog
wait "$WATCHDOG_PID"
require_watchdog
'''
        result = self.invoke(snippet)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("stopped unexpectedly", result.stdout)
        self.assertIn("6 polls", (self.root / "watchdog.failed").read_text())
        self.assertIn("invalid HTTP/JSON", (self.root / "watchdog.log").read_text())

    def test_call_trace_index_and_routing_headers(self):
        for kind, magic, size in [("call-trace-index", b"gtctix1\n", 192),
                                  ("call-trace-routing", b"GTCTRT01", 64)]:
            header = bytearray(size)
            struct.pack_into(">8sI", header, 0, magic, 1)
            struct.pack_into(">Q", header, 64 if size == 192 else 16, 23)
            with tempfile.TemporaryFile() as stream:
                stream.write(header)
                stream.flush()
                info = inspect_cold_files.header_info(stream.fileno(), size)
            self.assertIn(kind, inspect_cold_files.BLOCK_KINDS)
            self.assertEqual((info["format"], info["rows"]), (kind, 23))

    def test_gateway_proxy_and_static_routes(self):
        conf = (SCRIPTS.parent / "deploy/nginx/tron-gateway.conf").read_text()
        headers = re.findall(r"proxy_set_header\s+X-Forwarded-For\s+([^;]+);", conf)
        self.assertEqual(headers, ["$remote_addr"] * 4)
        for path, status in (("gm/walletarchive", 403), ("gn/walletarchive", 403),
                             ("debug", 404), ("debug-nile", 404)):
            self.assertRegex(conf, rf"location \^~ /{path}/\s+{{\s*return {status};\s*}}")
        self.assertNotIn("6072", conf)
        self.assertIn("client_max_body_size 4m;", conf)
        self.assertIn("alias /data/gtron/snapshots/published/;", conf)
        self.assertIn("limit_except GET { deny all; }", conf)
        upstreams = set(re.findall(r"upstream (\w+)", conf))
        self.assertEqual(set(re.findall(r"proxy_pass http://(\w+)/;", conf)), upstreams)

    def test_storage_log_metrics(self):
        logs = ["HistoryColdWorker step failed", "recover archive journal at head 12",
                "blockbuffer: archivejournal sync block 14", "ordinary startup"]
        samples = list(storage_log_metrics.render("gtron-nile", logs))
        for component in storage_log_metrics.EVENTS:
            count = 0 if component == "calltrace" else 1
            self.assertIn(f'gtron_storage_log_errors{{node="gtron-nile",component="{component}"}} {count}', samples)


if __name__ == "__main__":
    unittest.main()
