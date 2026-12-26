#!/usr/bin/env bash
# check_parity_drift.sh — ethrex-inspired consensus & protocol parity drift guard.
#
# Hermetically verifies structural, registry, and fork-gating invariants across
# version/, core/forks/, actuator/, vm/, and proto/ so accidental consensus drift
# from java-tron (GreatVoyage-v4.8.2.4 + v4.8.3 / Nile PQ1) fails fast in CI.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

FAILURES=0
CHECKS=0

pass() {
  CHECKS=$((CHECKS + 1))
  printf '[drift_guard] PASS (%02d): %s\n' "${CHECKS}" "$1"
}

fail() {
  CHECKS=$((CHECKS + 1))
  FAILURES=$((FAILURES + 1))
  printf '[drift_guard] FAIL (%02d): %s\n' "${CHECKS}" "$1" >&2
}

# ── 1. Protocol Version Alignment (version/version.go) ────────────────────────
if grep -q 'ProtocolVersion = "4.8.3"' version/version.go &&
   grep -q 'NileProtocolVersion = "4.8.3.PQ1_build1"' version/version.go; then
  pass "version/version.go pins Mainnet ProtocolVersion=4.8.3 and Nile=4.8.3.PQ1_build1"
else
  fail "version/version.go protocol version constants drifted from 4.8.3 / 4.8.3.PQ1_build1"
fi

# ── 2. SR Software Fork Version Registry & Mainnet/Nile Asymmetry ─────────────
python3 - <<'PY' && pass "core/forks/versions.go monotonic wire versions (5..41) & Mainnet/Nile rate overrides" || fail "core/forks/versions.go fork version table or Nile rate overrides drifted"
import pathlib, re, sys

src = pathlib.Path("core/forks/versions.go").read_text(encoding="utf-8")
entries = re.findall(r"\{\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*\}", src)
if not entries:
    sys.exit("no KnownVersions entries parsed")
vals = [int(v) for v, _, _ in entries]
if vals[0] != 5 or vals[-2] != 40 or vals[-1] != 41:
    sys.exit(f"unexpected boundary versions: first={vals[0]} last_two={vals[-2:]}")
if vals != sorted(set(vals)):
    sys.exit(f"KnownVersions not strictly increasing: {vals}")
if len(vals) != 31:
    sys.exit(f"expected 31 KnownVersions entries, got {len(vals)}")
rate_by_v = {int(v): int(r) for v, _, r in entries}
expected_mainnet = {33: 70, 34: 80, 35: 70, 36: 80, 37: 70, 38: 70, 39: 70, 40: 80, 41: 80}
for k, want in expected_mainnet.items():
    if rate_by_v.get(k) != want:
        sys.exit(f"version {k} mainnet rate={rate_by_v.get(k)}, want {want}")
for snippet in ("case 33, 37:", "vp.HardForkRate = 80", "case 34, 40:", "vp.HardForkRate = 70"):
    if snippet not in src:
        sys.exit(f"missing Nile rate asymmetry guard: {snippet}")
PY

# ── 3. Governance Proposal Parameter Registry (core/forks/forks.go) ───────────
python3 - <<'PY' && pass "core/forks/forks.go governance proposal parameter table (Proposals 0..104 + PQ 1000..1001)" || fail "core/forks/forks.go missing required java-tron 4.8.2.4/4.8.3/PQ1 proposal IDs"
import pathlib, re, sys

src = pathlib.Path("core/forks/forks.go").read_text(encoding="utf-8")
pairs = dict(re.findall(r"^\s*(\d+)\s*:\s*\"([a-z0-9_]+)\"", src, flags=re.M))
required = {
    "20": "allow_multi_sign",
    "26": "allow_tvm_constantinople",
    "32": "allow_tvm_solidity059",
    "41": "allow_tvm_istanbul",
    "51": "allow_new_resource_model",
    "59": "allow_tvm_vote",
    "60": "allow_tvm_compatible_evm",
    "63": "allow_tvm_london",
    "70": "unfreeze_delay_days",
    "72": "allow_dynamic_energy",
    "76": "allow_tvm_shanghai",
    "81": "allow_energy_adjustment",
    "83": "allow_tvm_cancun",
    "87": "allow_strict_math",
    "89": "allow_tvm_blob",
    "94": "allow_tvm_selfdestruct_restriction",
    "95": "allow_tvm_prague",
    "96": "allow_tvm_osaka",
    "97": "allow_harden_resource_calculation",
    "98": "allow_harden_exchange_calculation",
    "99": "allow_optimize_tvm_storage",
    "100": "allow_strict_ecdsa_validation",
    "101": "close_exchange",
    "102": "allow_optimize_tvm_storage_key",
    "103": "allow_tvm_vote_power_optimization",
    "104": "allow_tvm_resource_optimization",
    "1000": "allow_fn_dsa_512",
    "1001": "allow_ml_dsa_44",
}
for pid, key in required.items():
    if pairs.get(pid) != key:
        sys.exit(f"proposal {pid}: got={pairs.get(pid)!r}, want={key!r}")
PY

# ── 4. 38-Actuator Dispatch Completeness (proto/core/Tron.pb.go vs actuator.go)
python3 - <<'PY' && pass "actuator/actuator.go dispatches all 38 active TRON ContractType enum variants" || fail "actuator/actuator.go contract dispatch drifted from proto/core/Tron.pb.go"
import pathlib, re, sys

pb = pathlib.Path("proto/core/Tron.pb.go").read_text(encoding="utf-8")
proto_types = set(re.findall(r"Transaction_Contract_([A-Za-z0-9_]+)\s+Transaction_Contract_ContractType\s*=\s*\d+", pb))
# Historical placeholder proto enums that java-tron never wired to an actuator:
retired_placeholders = {"VoteAssetContract", "CustomContract", "GetContract"}
active_proto_types = proto_types - retired_placeholders
if len(active_proto_types) != 38:
    sys.exit(f"expected 38 active proto contract types, got {len(active_proto_types)}: {sorted(active_proto_types)}")

act = pathlib.Path("actuator/actuator.go").read_text(encoding="utf-8")
dispatched = set(re.findall(r"case\s+corepb\.Transaction_Contract_([A-Za-z0-9_]+)\s*:", act))
if dispatched != active_proto_types:
    missing = sorted(active_proto_types - dispatched)
    extra = sorted(dispatched - active_proto_types)
    sys.exit(f"CreateActuator mismatch: missing={missing} extra={extra}")
PY

# ── 5. Precompile Registry & Canonical 256-Bit Stack Word Guard ───────────────
python3 - <<'PY' && pass "vm/precompiles.go (37 precompiles) & 5 CALL-family ops enforce isCanonicalPrecompileWord" || fail "vm precompile registry or canonical 256-bit stack-word guard drifted"
import pathlib, re, sys

pre = pathlib.Path("vm/precompiles.go").read_text(encoding="utf-8")
cases = {int(x, 0) for x in re.findall(r"case\s+(0x[0-9a-fA-F]+)\s*:", pre)}
want = (
    set(range(0x01, 0x0B))
    | {0x0100, 0x020003, 0x020009, 0x02000A}
    | set(range(0x01000001, 0x01000016))
    | set(range(0x02000016, 0x0200001B))
)
if cases != want:
    sys.exit(f"precompile discriminants mismatch: missing={[hex(x) for x in sorted(want-cases)]} extra={[hex(x) for x in sorted(cases-want)]}")

call_src = pathlib.Path("vm/instructions_call.go").read_text(encoding="utf-8")
tron_src = pathlib.Path("vm/instructions_tron.go").read_text(encoding="utf-8")
call_guards = len(re.findall(r"isCanonicalPrecompileWord\(&addrVal\)", call_src))
token_guards = len(re.findall(r"isCanonicalPrecompileWord\(&addrWord\)", tron_src))
if call_guards != 4 or token_guards != 1:
    sys.exit(f"expected 4+1 isCanonicalPrecompileWord call sites, got {call_guards}+{token_guards}")
PY

# ── 6. Golden Corpus Pin & No Raw Mainnet/Nile Height Hardcoding in vm/actuator
python3 - <<'PY' && pass "java_golden.json pinned (40 vectors) & no raw fork block-height checks in vm/ or actuator/" || fail "golden corpus integrity or fork-gate discipline check failed"
import json, pathlib, re, sys

golden = json.loads(pathlib.Path("vm/testdata/frame_boundaries/java_golden.json").read_text(encoding="utf-8"))
if golden.get("java_commit") != "4e8389f159d0782f1ebcd9dab2fd88388c0e6fe9" or len(golden.get("cases", [])) != 40:
    sys.exit(f"java_golden.json unexpected header: commit={golden.get('java_commit')} cases={len(golden.get('cases', []))}")

# AGENTS.md rule: protocol behavior in vm/ and actuator/ must route through core/forks
# predicates or DynamicProperties, never scattered raw block-height comparisons.
bad_hits = []
pattern = re.compile(r"\b(?:BlockNumber|blockNum)\s*(?:>=|<=|>|<|==)\s*[1-9]\d{4,}\b")
for folder in ("vm", "actuator"):
    for path in sorted(pathlib.Path(folder).glob("*.go")):
        if path.name.endswith("_test.go"):
            continue
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            stripped = line.split("//", 1)[0]
            if pattern.search(stripped):
                bad_hits.append(f"{path}:{lineno}: {line.strip()}")
if bad_hits:
    sys.exit("raw hardcoded block-height fork check(s) found:\n" + "\n".join(bad_hits))
PY

if [[ "${FAILURES}" -ne 0 ]]; then
  printf '[drift_guard] FAILED (%d/%d checks failed)\n' "${FAILURES}" "${CHECKS}" >&2
  exit 1
fi
printf '[drift_guard] ALL %d PARITY DRIFT CHECKS PASSED\n' "${CHECKS}"
