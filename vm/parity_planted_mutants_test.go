package vm

import (
	"encoding/hex"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// findCollidingV0SlotsWithInvertedJavaBucketOrder deterministically locates two
// distinct 32-byte logical storage slots sharing identical low 16 bytes
// (slotA[16:32] == slotB[16:32], so they collide on the same V0 physical row
// addrHash[:16] || slot[16:32]) with slotA < slotB lexicographically AND
// inserted in order [slotA, slotB], yet visited in order [slotB, slotA] by
// OpenJDK 17 java.util.HashMap (capacity 16).
func findCollidingV0SlotsWithInvertedJavaBucketOrder() (slotA, slotB tcommon.Hash) {
	javaArraysHash := func(k tcommon.Hash) int32 {
		h := int32(1)
		for _, b := range k {
			h = h*31 + int32(int8(b))
		}
		return javaHashSpread(h)
	}
	slotA = tcommon.Hash{0: 0x01, 31: 0xaa}
	var bucketA int
	// Pick slotA whose bucket in a 16-bin table is > 0 so a lexicographically
	// larger slotB can land in a strictly earlier bucket.
	for lead := byte(1); lead < 64; lead++ {
		cand := tcommon.Hash{0: lead, 31: 0xaa}
		b := int(javaArraysHash(cand)) & 15
		if b >= 8 {
			slotA = cand
			bucketA = b
			break
		}
	}
	for lead := slotA[0] + 1; lead < 250; lead++ {
		cand := tcommon.Hash{0: lead, 31: 0xaa}
		b := int(javaArraysHash(cand)) & 15
		if b < bucketA {
			slotB = cand
			return slotA, slotB
		}
	}
	panic("failed to find colliding V0 slots with inverted HashMap bucket order")
}

// cloneDaemonResponse deep-copies a javaDaemonResponse so mutant simulations
// never alias real oracle observations.
func cloneDaemonResponse(src *javaDaemonResponse) *javaDaemonResponse {
	raw, err := mustJSONRoundTrip(src)
	if err != nil {
		panic(err)
	}
	return raw
}

func mustJSONRoundTrip(src *javaDaemonResponse) (*javaDaemonResponse, error) {
	var dst javaDaemonResponse
	dst = *src
	if src.Balances != nil {
		dst.Balances = make(map[string]int64, len(src.Balances))
		for k, v := range src.Balances {
			dst.Balances[k] = v
		}
	}
	if src.Exists != nil {
		dst.Exists = make(map[string]bool, len(src.Exists))
		for k, v := range src.Exists {
			dst.Exists[k] = v
		}
	}
	if src.States != nil {
		dst.States = make(map[string][]int64, len(src.States))
		for k, v := range src.States {
			dst.States[k] = append([]int64(nil), v...)
		}
	}
	if src.CodeHashes != nil {
		dst.CodeHashes = make(map[string]string, len(src.CodeHashes))
		for k, v := range src.CodeHashes {
			dst.CodeHashes[k] = v
		}
	}
	if src.LogicalStorage != nil {
		dst.LogicalStorage = make(map[string]map[string]string, len(src.LogicalStorage))
		for addr, sm := range src.LogicalStorage {
			cp := make(map[string]string, len(sm))
			for k, v := range sm {
				cp[k] = v
			}
			dst.LogicalStorage[addr] = cp
		}
	}
	if src.PhysicalStorage != nil {
		dst.PhysicalStorage = make(map[string]string, len(src.PhysicalStorage))
		for k, v := range src.PhysicalStorage {
			dst.PhysicalStorage[k] = v
		}
	}
	return &dst, nil
}

// TestPlantedMutantsCaughtByParityOracle is an ethrex-style drift_guard suite
// proving that our TVM parity oracle deterministically catches 6 classic
// java-tron consensus divergences while passing 100% on the real go-tron TVM
// (and matching the live JavaFrameOracle --stdio-daemon whenever configured).
func TestPlantedMutantsCaughtByParityOracle(t *testing.T) {
	const (
		callerHex = "41c000000000000000000000000000000000000000"
		parentHex = "41c100000000000000000000000000000000000000"
		childHex  = "41c200000000000000000000000000000000000000"
		leafHex   = "41c300000000000000000000000000000000000000"
		dirty4Hex = "410000000000000000000000000000000000000004"
	)

	parentAddr := mustDecodeTronAddrHex(t, parentHex)
	childAddr := mustDecodeTronAddrHex(t, childHex)
	slotZeroHex := hex.EncodeToString(tcommon.Hash{}.Bytes())
	slotOne := tcommon.Hash{31: 0x01}
	slotOneHex := hex.EncodeToString(slotOne[:])

	slotA, slotB := findCollidingV0SlotsWithInvertedJavaBucketOrder()
	slotAHex := hex.EncodeToString(slotA[:])
	slotBHex := hex.EncodeToString(slotB[:])
	v0Meta := &contractpb.SmartContract{ContractAddress: parentAddr.Bytes(), Version: 0}
	v0CollidingPhysKey := state.LegacyStorageRowKey(parentAddr, slotA, v0Meta)
	if other := state.LegacyStorageRowKey(parentAddr, slotB, v0Meta); other != v0CollidingPhysKey {
		t.Fatalf("expected physical V0 collision: %x != %x", v0CollidingPhysKey, other)
	}
	v0CollidingPhysHex := hex.EncodeToString(v0CollidingPhysKey[:])

	v1Meta := &contractpb.SmartContract{ContractAddress: parentAddr.Bytes(), Version: 1}
	prop102LegacyKey := state.LegacyStorageRowKey(parentAddr, slotOne, v1Meta)
	prop102LegacyKeyHex := hex.EncodeToString(prop102LegacyKey[:])
	prop102ValHex := hex.EncodeToString(tcommon.Hash{31: 0x77}.Bytes())

	type plantedMutantCase struct {
		name            string
		auditRef        string
		buildReq        func() *javaDaemonRequest
		verifyTruth     func(t *testing.T, truth *javaDaemonResponse)
		runMutant       func(t *testing.T, req *javaDaemonRequest, truth *javaDaemonResponse) *javaDaemonResponse
		wantDiffSubstrs []string
	}

	cases := []plantedMutantCase{
		{
			name:     "1_truncating_20byte_precompile_lookup_ignoring_high_96_bits",
			auditRef: "EXEC-CRIT-03 / PrecompiledContracts.getContractForAddress(DataWord)",
			buildReq: func() *javaDaemonRequest {
				dirtyBytes, _ := hex.DecodeString(dirty4Hex)
				var code []byte
				code = append(code, byte(PUSH4), 0xde, 0xad, 0xbe, 0xef, byte(PUSH1), 0x00, byte(MSTORE))
				code = append(code,
					byte(PUSH1), 0x04, // retSize
					byte(PUSH1), 0x20, // retOff
					byte(PUSH1), 0x04, // inSize
					byte(PUSH1), 0x00, // inOff
					byte(PUSH1), 0x01, // value = 1 SUN
					byte(PUSH21), // byte 11 has 0x41 -> dirty upper 96 bits!
				)
				code = append(code, dirtyBytes...)
				code = append(code,
					byte(PUSH2), 0xc3, 0x50, // gas = 50,000
					byte(CALL),
					byte(PUSH1), 0x40, byte(MSTORE),
					byte(PUSH1), 0x20, byte(PUSH1), 0x40, byte(RETURN),
				)
				return &javaDaemonRequest{
					ID:                "mutant_1_dirty_precompile_word",
					Caller:            callerHex,
					Target:            parentHex,
					Energy:            500_000,
					TransferRootValue: true,
					Constantinople:    true,
					MultiSign:         true,
					Solidity059:       true,
					DefaultVersion:    1,
					NormalAccounts:    []string{callerHex},
					Balances: map[string]int64{
						callerHex: 0,
						parentHex: 100,
					},
					Code: map[string]string{
						parentHex: hex.EncodeToString(code),
					},
					WatchAddresses: []string{parentHex, dirty4Hex},
				}
			},
			verifyTruth: func(t *testing.T, truth *javaDaemonResponse) {
				if truth.Exception != "" || truth.Nonce != 1 || truth.Balances[dirty4Hex] != 1 {
					t.Fatalf("unexpected canonical truth for PUSH21 0x41..04: %+v", truth)
				}
			},
			runMutant: func(t *testing.T, req *javaDaemonRequest, _ *javaDaemonResponse) *javaDaemonResponse {
				// Mutant: strip the 0x41 upper byte (truncating the 32B stack word to its
				// low 20 bytes PUSH20 0x00..04 before precompile lookup). Now CALL hits
				// identity precompile 0x04 with value=1 on a missing account ->
				// BytecodeExecutionException("transfer failure") + spend-all!
				dirtyBytes, _ := hex.DecodeString(dirty4Hex)
				var mutantCode []byte
				mutantCode = append(mutantCode, byte(PUSH4), 0xde, 0xad, 0xbe, 0xef, byte(PUSH1), 0x00, byte(MSTORE))
				mutantCode = append(mutantCode,
					byte(PUSH1), 0x04,
					byte(PUSH1), 0x20,
					byte(PUSH1), 0x04,
					byte(PUSH1), 0x00,
					byte(PUSH1), 0x01,
					byte(PUSH20), // truncated 20-byte address!
				)
				mutantCode = append(mutantCode, dirtyBytes[1:]...)
				mutantCode = append(mutantCode,
					byte(PUSH2), 0xc3, 0x50,
					byte(CALL),
					byte(PUSH1), 0x40, byte(MSTORE),
					byte(PUSH1), 0x20, byte(PUSH1), 0x40, byte(RETURN),
				)
				mutReq := *req
				mutReq.Code = map[string]string{parentHex: hex.EncodeToString(mutantCode)}
				resp, _ := executeGoDaemonRequest(t, &mutReq, false)
				return resp
			},
			wantDiffSubstrs: []string{"exception:", "energy_left:", "nonce:", "balances:"},
		},
		{
			name:     "2_coalesced_block_tip1327_energy_floor_scaling",
			auditRef: "TIP-1327 / VM.java per-opcode penalty = energy * factor / 10000 - energy",
			buildReq: func() *javaDaemonRequest {
				// 10 x (PUSH1 0x01 [cost 3]; POP [cost 2]) + STOP [cost 0] at factor=5000 (1.5x).
				// Per-op floor: PUSH1 penalty = floor(3*1.5)-3 = 1; POP penalty = floor(2*1.5)-2 = 1.
				// Total base = 50, per-op penalty = 20, total billed = 70.
				// Coalesced block mutant: floor(50 * 1.5) - 50 = 25, total billed = 75!
				var code []byte
				for i := 0; i < 10; i++ {
					code = append(code, byte(PUSH1), 0x01, byte(POP))
				}
				code = append(code, byte(STOP))
				return &javaDaemonRequest{
					ID:                "mutant_2_tip1327_per_op_floor",
					Caller:            callerHex,
					Target:            parentHex,
					Energy:            10_000,
					TransferRootValue: true,
					Constantinople:    true,
					MultiSign:         true,
					DynamicEnergy:     true,
					CurrentCycle:      2,
					DefaultVersion:    1,
					NormalAccounts:    []string{callerHex},
					Balances:          map[string]int64{callerHex: 0, parentHex: 0},
					Code:              map[string]string{parentHex: hex.EncodeToString(code)},
					States:            map[string][]int64{parentHex: {2, 0, 5000}},
					WatchAddresses:    []string{parentHex},
				}
			},
			verifyTruth: func(t *testing.T, truth *javaDaemonResponse) {
				if truth.Penalty != 20 || truth.EnergyLeft != 10_000-70 {
					t.Fatalf("unexpected TIP-1327 per-op floor truth: penalty=%d left=%d", truth.Penalty, truth.EnergyLeft)
				}
			},
			runMutant: func(_ *testing.T, req *javaDaemonRequest, truth *javaDaemonResponse) *javaDaemonResponse {
				// Mutant: basic-block coalesced dynamic energy scaling
				// sumBase = 50, factor = 15000 -> floor(50 * 15000 / 10000) - 50 = 25.
				mut := cloneDaemonResponse(truth)
				const sumBase = uint64(50)
				const effectiveFactor = uint64(15000)
				coalescedPenalty := (sumBase*effectiveFactor)/10000 - sumBase
				mut.Penalty = coalescedPenalty
				mut.EnergyLeft = req.Energy - (sumBase + coalescedPenalty)
				return mut
			},
			wantDiffSubstrs: []string{"energy_left:", "penalty:"},
		},
		{
			name:     "3_eager_sload_migration_under_proposal_99_0_102_1",
			auditRef: "Proposal 102 (ALLOW_OPTIMIZE_TVM_STORAGE_KEY=1, ALLOW_OPTIMIZE_TVM_STORAGE=0)",
			buildReq: func() *javaDaemonRequest {
				// Pure SLOAD(1) -> MSTORE(0) -> RETURN(0, 32) on pre-seeded 32B legacy row.
				code := []byte{
					byte(PUSH1), 0x01,
					byte(SLOAD),
					byte(PUSH1), 0x00,
					byte(MSTORE),
					byte(PUSH1), 0x20,
					byte(PUSH1), 0x00,
					byte(RETURN),
				}
				return &javaDaemonRequest{
					ID:                "mutant_3_proposal102_sload_no_migrate",
					Caller:            callerHex,
					Target:            parentHex,
					Energy:            100_000,
					TransferRootValue: true,
					Constantinople:    true,
					MultiSign:         true,
					Proposal99:        false,
					Proposal102:       true,
					StorageAliasCheck: true,
					DefaultVersion:    1,
					NormalAccounts:    []string{callerHex},
					Balances:          map[string]int64{callerHex: 0, parentHex: 0},
					Code:              map[string]string{parentHex: hex.EncodeToString(code)},
					PhysicalStorage: map[string]string{
						prop102LegacyKeyHex: prop102ValHex,
					},
					WatchAddresses: []string{parentHex},
					WatchSlots:     map[string][]string{parentHex: {slotOneHex}},
					DumpPhysical:   true,
				}
			},
			verifyTruth: func(t *testing.T, truth *javaDaemonResponse) {
				if truth.PhysicalStorage[prop102LegacyKeyHex] != prop102ValHex || len(truth.PhysicalStorage) != 1 {
					t.Fatalf("expected 32B legacy row preserved untouched under 99=0,102=1; got %v", truth.PhysicalStorage)
				}
			},
			runMutant: func(t *testing.T, req *javaDaemonRequest, _ *javaDaemonResponse) *javaDaemonResponse {
				// Mutant: enable eager read migration (Proposal 99 semantics) when 99=0, 102=1!
				mutReq := *req
				mutReq.Proposal99 = true
				mutReq.Proposal102 = false
				resp, err := executeGoDaemonRequest(t, &mutReq, false)
				if err != nil {
					t.Fatalf("mutant 3 unexpected err: %v", err)
				}
				return resp
			},
			wantDiffSubstrs: []string{"physical_storage:"},
		},
		{
			name:     "4_non_jdk_map_order_on_colliding_v0_legacy_storage_slots",
			auditRef: "Storage.java rowCache HashMap commit order on V0 physical row collision",
			buildReq: func() *javaDaemonRequest {
				// Pre-seed colliding V0 physical row with 0x99.
				// Write SSTORE(slotA, 0x00) [delete] FIRST, then SSTORE(slotB, 0x03) [non-zero] SECOND.
				// In OpenJDK HashMap, bucket(slotB) < bucket(slotA), so Storage.commit()
				// visits slotB (put 0x03) FIRST and slotA (delete) SECOND -> row is DELETED!
				var code []byte
				code = append(code, byte(PUSH1), 0x00, byte(PUSH32))
				code = append(code, slotA[:]...)
				code = append(code, byte(SSTORE))
				code = append(code, byte(PUSH1), 0x03, byte(PUSH32))
				code = append(code, slotB[:]...)
				code = append(code, byte(SSTORE), byte(STOP))
				return &javaDaemonRequest{
					ID:                "mutant_4_v0_colliding_hashmap_order",
					Caller:            callerHex,
					Target:            parentHex,
					Energy:            200_000,
					TransferRootValue: true,
					Constantinople:    true,
					MultiSign:         true,
					Proposal99:        false,
					Proposal102:       false,
					StorageAliasCheck: false,
					DefaultVersion:    0, // V0 legacy storage layout: addrHash[:16] || slot[16:32]
					NormalAccounts:    []string{callerHex},
					Balances:          map[string]int64{callerHex: 0, parentHex: 0},
					Code:              map[string]string{parentHex: hex.EncodeToString(code)},
					PhysicalStorage: map[string]string{
						v0CollidingPhysHex: hex.EncodeToString(tcommon.Hash{31: 0x99}.Bytes()),
					},
					WatchAddresses: []string{parentHex},
					WatchSlots:     map[string][]string{parentHex: {slotAHex, slotBHex}},
					DumpPhysical:   true,
				}
			},
			verifyTruth: func(t *testing.T, truth *javaDaemonResponse) {
				if _, exists := truth.PhysicalStorage[v0CollidingPhysHex]; exists {
					t.Fatalf("expected Java HashMap order to execute slotA delete last, got physical=%v", truth.PhysicalStorage)
				}
			},
			runMutant: func(_ *testing.T, _ *javaDaemonRequest, truth *javaDaemonResponse) *javaDaemonResponse {
				// Mutant: commits dirty slots in insertion or lexicographic byte order
				// ([slotA -> delete, slotB -> put 0x03]), leaving physical row = 0x03!
				mut := cloneDaemonResponse(truth)
				val03 := hex.EncodeToString(tcommon.Hash{31: 0x03}.Bytes())
				mut.PhysicalStorage[v0CollidingPhysHex] = val03
				mut.LogicalStorage[parentHex][slotAHex] = val03
				mut.LogicalStorage[parentHex][slotBHex] = val03
				return mut
			},
			wantDiffSubstrs: []string{"logical_storage:", "physical_storage:"},
		},
		{
			name:     "5_leaking_contract_state_usage_across_failed_staticcall",
			auditRef: "Audit 2026-11-05 P1 #1 / TestFailedStaticCallDynamicState",
			buildReq: func() *javaDaemonRequest {
				leafAddr, _ := hex.DecodeString(leafHex)
				var childCode []byte
				childCode = append(childCode,
					byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
					byte(PUSH20),
				)
				childCode = append(childCode, leafAddr[1:]...)
				childCode = append(childCode,
					byte(PUSH2), 0x27, 0x10, byte(STATICCALL), byte(POP),
					byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT),
				)

				var parentCode []byte
				parentCode = append(parentCode,
					byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
					byte(PUSH20),
				)
				parentCode = append(parentCode, childAddr[1:]...)
				parentCode = append(parentCode,
					byte(PUSH3), 0x01, 0x86, 0xa0, byte(STATICCALL),
					byte(PUSH1), 0x00, byte(SSTORE), byte(STOP),
				)

				return &javaDaemonRequest{
					ID:                "mutant_5_failed_staticcall_contract_state",
					Caller:            callerHex,
					Target:            parentHex,
					Energy:            500_000,
					TransferRootValue: false,
					Constantinople:    true,
					MultiSign:         true,
					DynamicEnergy:     true,
					CurrentCycle:      2,
					DefaultVersion:    1,
					Balances: map[string]int64{
						callerHex: 0,
						parentHex: 0,
						childHex:  0,
						leafHex:   0,
					},
					Code: map[string]string{
						parentHex: hex.EncodeToString(parentCode),
						childHex:  hex.EncodeToString(childCode),
						leafHex:   "60015000",
					},
					States: map[string][]int64{
						childHex: {1, 17, 5000},
						leafHex:  {1, 17, 5000},
					},
					WatchAddresses: []string{parentHex, childHex, leafHex},
					WatchSlots:     map[string][]string{parentHex: {slotZeroHex}},
				}
			},
			verifyTruth: func(t *testing.T, truth *javaDaemonResponse) {
				if truth.Nonce != 2 || truth.Penalty == 0 {
					t.Fatalf("expected nonce=2 and penalty>0 preserved across failed STATICCALL, got %+v", truth)
				}
				csChild := truth.States[childHex]
				csLeaf := truth.States[leafHex]
				if len(csChild) != 3 || csChild[0] != 1 || csChild[1] != 17 || csChild[2] != 5000 ||
					len(csLeaf) != 3 || csLeaf[0] != 1 || csLeaf[1] != 17 || csLeaf[2] != 5000 {
					t.Fatalf("expected child/leaf ContractState rolled back to [1,17,5000], got child=%v leaf=%v", csChild, csLeaf)
				}
			},
			runMutant: func(_ *testing.T, _ *javaDaemonRequest, truth *javaDaemonResponse) *javaDaemonResponse {
				// Mutant: StaticCall omits StateDB snapshot, leaking cycle catch-up (1->2)
				// and accumulated rawEnergyUsed on both reverting CHILD and succeeded LEAF!
				mut := cloneDaemonResponse(truth)
				mut.States[childHex] = []int64{2, 66, 4500}
				mut.States[leafHex] = []int64{2, 5, 4500}
				return mut
			},
			wantDiffSubstrs: []string{"states:"},
		},
		{
			name:     "6_wrong_callcode_vs_delegatecall_endowment_balance_check",
			auditRef: "Audit 2026-11-05 P1 #2 / TestCallCodeChecksEndowmentBalance",
			buildReq: func() *javaDaemonRequest {
				// Parent has balance=0, invoked with inherited messageValue=2:
				//   Step 1: CALLCODE(child, value=1) -> must FAIL balance check (0 < 1) without running child!
				//   Step 2: DELEGATECALL(leaf) -> leaf stores CALLVALUE (2) into slot 1 -> must SUCCEED despite balance=0!
				leafAddr, _ := hex.DecodeString(leafHex)
				var parentCode []byte
				parentCode = append(parentCode,
					byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
					byte(PUSH1), 0x01, // CALLCODE value = 1 (> balance 0!)
					byte(PUSH20),
				)
				parentCode = append(parentCode, childAddr[1:]...)
				parentCode = append(parentCode,
					byte(PUSH3), 0x01, 0x86, 0xa0, byte(CALLCODE),
					byte(PUSH1), 0x00, byte(SSTORE), // slot 0 = CALLCODE success flag (must be 0)
					byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
					byte(PUSH20),
				)
				parentCode = append(parentCode, leafAddr[1:]...)
				parentCode = append(parentCode,
					byte(PUSH3), 0x01, 0x86, 0xa0, byte(DELEGATECALL),
					byte(POP), byte(STOP),
				)
				return &javaDaemonRequest{
					ID:                "mutant_6_callcode_vs_delegatecall_endowment",
					Caller:            callerHex,
					Target:            parentHex,
					MessageValue:      2,
					Energy:            500_000,
					TransferRootValue: false, // root balance remains 0 while CALLVALUE == 2
					Constantinople:    true,
					MultiSign:         true,
					DefaultVersion:    1,
					Balances: map[string]int64{
						callerHex: 0,
						parentHex: 0,
						childHex:  0,
						leafHex:   0,
					},
					Code: map[string]string{
						parentHex: hex.EncodeToString(parentCode),
						childHex:  "604460005500", // SSTORE(0, 0x44); STOP
						leafHex:   "3460015500",   // CALLVALUE; PUSH1 1; SSTORE; STOP
					},
					WatchAddresses: []string{parentHex, childHex, leafHex},
					WatchSlots:     map[string][]string{parentHex: {slotZeroHex, slotOneHex}},
				}
			},
			verifyTruth: func(t *testing.T, truth *javaDaemonResponse) {
				gotSlot0 := truth.LogicalStorage[parentHex][slotZeroHex]
				gotSlot1 := truth.LogicalStorage[parentHex][slotOneHex]
				wantSlot0 := hex.EncodeToString(tcommon.Hash{}.Bytes())
				wantSlot1 := hex.EncodeToString(tcommon.Hash{31: 2}.Bytes())
				if truth.Nonce != 1 || gotSlot0 != wantSlot0 || gotSlot1 != wantSlot1 {
					t.Fatalf("expected CALLCODE fail (slot0=0) + DELEGATECALL succeed (slot1=2, nonce=1), got slot0=%s slot1=%s nonce=%d", gotSlot0, gotSlot1, truth.Nonce)
				}
			},
			runMutant: func(_ *testing.T, _ *javaDaemonRequest, truth *javaDaemonResponse) *javaDaemonResponse {
				// Mutant: skips endowment check on CALLCODE (executing child SSTORE(0,0x44) & pushing 1)
				// AND wrongly checks inherited CALLVALUE (2 > balance 0) on DELEGATECALL!
				mut := cloneDaemonResponse(truth)
				mut.LogicalStorage[parentHex][slotZeroHex] = hex.EncodeToString(tcommon.Hash{31: 1}.Bytes())
				mut.LogicalStorage[parentHex][slotOneHex] = hex.EncodeToString(tcommon.Hash{}.Bytes())
				mut.Internal = []javaFrameInternal{{Note: "call", Rejected: false, Value: 1}}
				return mut
			},
			wantDiffSubstrs: []string{"internal:", "logical_storage:"},
		},
	}

	liveJVM := acquireJavaOracleDaemon(t)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.buildReq()

			// 1. Real go-tron TVM must agree across untraced & traced interpreter loops.
			realPlain, _ := executeGoDaemonRequest(t, req, false)
			realTraced, _ := executeGoDaemonRequest(t, req, true)
			if diff := diffDaemonResponses(realPlain, realTraced); diff != "" {
				t.Fatalf("[%s] real TVM untraced vs traced drift: %s", tc.auditRef, diff)
			}
			tc.verifyTruth(t, realPlain)

			// 2. When live JVM oracle is configured, cross-verify realPlain against real java-tron VM!
			oracleTruth := realPlain
			if liveJVM != nil {
				javaTruth, err := liveJVM.Execute(req)
				if err != nil {
					t.Fatalf("[%s] live JavaFrameOracle --stdio-daemon error: %v", tc.auditRef, err)
				}
				if diff := diffDaemonResponses(realPlain, javaTruth); diff != "" {
					t.Fatalf("[%s] real go-tron TVM diverged from live java-tron VM: %s", tc.auditRef, diff)
				}
				oracleTruth = javaTruth
			}

			// 3. Planted mutant MUST be deterministically caught by diffDaemonResponses!
			mutantObs := tc.runMutant(t, req, oracleTruth)
			diff := diffDaemonResponses(mutantObs, oracleTruth)
			if diff == "" {
				t.Fatalf("[%s] parity oracle FAILED to catch planted mutant %s!", tc.auditRef, tc.name)
			}
			for _, wantSub := range tc.wantDiffSubstrs {
				if !strings.Contains(diff, wantSub) {
					t.Fatalf("[%s] planted mutant diff %q missing expected field %q", tc.auditRef, diff, wantSub)
				}
			}
			t.Logf("caught planted mutant (%s): %s", tc.auditRef, diff)
		})
	}
}
