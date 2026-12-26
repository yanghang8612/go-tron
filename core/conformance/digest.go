package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/ethereum/go-ethereum/ethdb"
	"google.golang.org/protobuf/proto"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
)

// DigestB is the cheap per-block fingerprint: sha256 over a canonical
// encoding of the touched-address closure's account/code/contract-state/witness
// bytes plus every known DP key/value (int64 and string-typed). Used as the
// primary pass/fail signal during replay.
//
// Versioning: the salt below is bumped (vN → vN+1) whenever the canonical
// encoding changes, since any change invalidates allowlists captured against
// the previous version.
func DigestB(sdb *state.StateDB, _ ethdb.KeyValueStore, addrs []tcommon.Address, dp *state.DynamicProperties) [32]byte {
	sorted := append([]tcommon.Address(nil), addrs...)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i][:], sorted[j][:]) < 0
	})

	h := sha256.New()
	// v2: adds Witness proto + DP string-typed values.
	h.Write([]byte("conformance/digestB/v2"))

	for _, a := range sorted {
		h.Write(a[:])
		// Account proto (canonical bytes). GetAccount returns nil for
		// missing accounts; write a length-0 marker in that case.
		var accBytes []byte
		if acc := sdb.GetAccount(a); acc != nil {
			b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(acc.Proto())
			if err == nil {
				accBytes = b
			}
		}
		writeLenPrefixed(h, accBytes)

		// Code bytes (empty for non-contract accounts).
		writeLenPrefixed(h, sdb.GetCode(a))

		// Per-contract dynamic-energy state (nil -> length-0 marker).
		var csBytes []byte
		if cs := sdb.ReadContractState(a); cs != nil {
			b, err := cs.Bytes()
			if err == nil {
				csBytes = b
			}
		}
		writeLenPrefixed(h, csBytes)

		// Witness proto (TotalProduced/Missed/LatestBlockNum/LatestSlotNum/
		// VoteCount/IsJobs/URL). Non-witness addresses → length-0 marker.
		var wBytes []byte
		if w := sdb.GetWitness(a); w != nil {
			if b, err := w.Marshal(); err == nil {
				wBytes = b
			}
		}
		writeLenPrefixed(h, wBytes)
	}

	keys := dp.Keys()
	sort.Strings(keys)
	for _, k := range keys {
		v, _ := dp.Get(k)
		writeLenPrefixed(h, []byte(k))
		writeInt64BE(h, v)
	}

	stringKeys := dp.StringKeys()
	sort.Strings(stringKeys)
	for _, k := range stringKeys {
		v, _ := dp.GetString(k)
		writeLenPrefixed(h, []byte(k))
		writeLenPrefixed(h, []byte(v))
	}

	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// DigestC emits the same data as DigestB but as structured JSON for human
// diffing. Map keys are stable.
func DigestC(sdb *state.StateDB, _ ethdb.KeyValueStore, addrs []tcommon.Address, dp *state.DynamicProperties) json.RawMessage {
	sorted := append([]tcommon.Address(nil), addrs...)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i][:], sorted[j][:]) < 0
	})

	accounts := make(map[string]map[string]any, len(sorted))
	for _, a := range sorted {
		entry := map[string]any{}
		if acc := sdb.GetAccount(a); acc != nil {
			pb := acc.Proto()
			entry["balance"] = pb.Balance
			entry["accountType"] = int32(pb.Type)
			entry["isWitness"] = pb.IsWitness
			entry["createTime"] = pb.CreateTime
			entry["accountName"] = string(pb.AccountName)
			if len(pb.FrozenSupply) > 0 {
				entry["frozenSupply"] = len(pb.FrozenSupply)
			}
			if len(pb.FrozenV2) > 0 {
				frozen := map[string]int64{}
				for _, f := range pb.FrozenV2 {
					frozen[f.Type.String()] = f.Amount
				}
				entry["frozenV2"] = frozen
			}
			if len(pb.UnfrozenV2) > 0 {
				unfrozen := make([]map[string]int64, 0, len(pb.UnfrozenV2))
				for _, u := range pb.UnfrozenV2 {
					unfrozen = append(unfrozen, map[string]int64{
						"type":               int64(u.Type),
						"unfreezeAmount":     u.UnfreezeAmount,
						"unfreezeExpireTime": u.UnfreezeExpireTime,
					})
				}
				entry["unfrozenV2"] = unfrozen
			}
			if pb.Allowance != 0 {
				entry["allowance"] = pb.Allowance
			}
			if pb.LatestWithdrawTime != 0 {
				entry["latestWithdrawTime"] = pb.LatestWithdrawTime
			}
			if pb.NetUsage != 0 {
				entry["netUsage"] = pb.NetUsage
			}
			if pb.FreeNetUsage != 0 {
				entry["freeNetUsage"] = pb.FreeNetUsage
			}
			if pb.LatestOprationTime != 0 {
				entry["latestOperationTime"] = pb.LatestOprationTime
			}
			if pb.LatestConsumeTime != 0 {
				entry["latestConsumeTime"] = pb.LatestConsumeTime
			}
			if pb.LatestConsumeFreeTime != 0 {
				entry["latestConsumeFreeTime"] = pb.LatestConsumeFreeTime
			}
			if pb.AcquiredDelegatedFrozenBalanceForBandwidth != 0 {
				entry["acquiredDelegatedFrozenForBandwidth"] = pb.AcquiredDelegatedFrozenBalanceForBandwidth
			}
			if pb.DelegatedFrozenBalanceForBandwidth != 0 {
				entry["delegatedFrozenForBandwidth"] = pb.DelegatedFrozenBalanceForBandwidth
			}
			if pb.AcquiredDelegatedFrozenV2BalanceForBandwidth != 0 {
				entry["acquiredDelegatedFrozenV2ForBandwidth"] = pb.AcquiredDelegatedFrozenV2BalanceForBandwidth
			}
			if pb.DelegatedFrozenV2BalanceForBandwidth != 0 {
				entry["delegatedFrozenV2ForBandwidth"] = pb.DelegatedFrozenV2BalanceForBandwidth
			}
			if pb.OldTronPower != 0 {
				entry["oldTronPower"] = pb.OldTronPower
			}
			if pb.TronPower != nil && pb.TronPower.FrozenBalance != 0 {
				entry["tronPower"] = pb.TronPower.FrozenBalance
			}
			if pb.IsCommittee {
				entry["isCommittee"] = true
			}
			if pb.AssetOptimized {
				entry["assetOptimized"] = true
			}
			if len(pb.AccountId) > 0 {
				entry["accountId"] = hex.EncodeToString(pb.AccountId)
			}
			if len(pb.AssetIssuedName) > 0 {
				entry["assetIssuedName"] = hex.EncodeToString(pb.AssetIssuedName)
			}
			if len(pb.AssetIssued_ID) > 0 {
				entry["assetIssuedID"] = hex.EncodeToString(pb.AssetIssued_ID)
			}
			if len(pb.Asset) > 0 {
				entry["asset"] = pb.Asset
			}
			if len(pb.AssetV2) > 0 {
				entry["assetV2"] = pb.AssetV2
			}
			if len(pb.FreeAssetNetUsage) > 0 {
				entry["freeAssetNetUsage"] = pb.FreeAssetNetUsage
			}
			if len(pb.FreeAssetNetUsageV2) > 0 {
				entry["freeAssetNetUsageV2"] = pb.FreeAssetNetUsageV2
			}
			if len(pb.LatestAssetOperationTime) > 0 {
				entry["latestAssetOperationTime"] = pb.LatestAssetOperationTime
			}
			if len(pb.LatestAssetOperationTimeV2) > 0 {
				entry["latestAssetOperationTimeV2"] = pb.LatestAssetOperationTimeV2
			}
			if len(pb.Votes) > 0 {
				votes := make(map[string]int64, len(pb.Votes))
				for _, v := range pb.Votes {
					votes[hex.EncodeToString(v.VoteAddress)] = v.VoteCount
				}
				entry["votes"] = votes
			}
			if pb.AccountResource != nil {
				if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pb.AccountResource); err == nil && len(b) > 0 {
					entry["accountResourceHex"] = hex.EncodeToString(b)
				}
			}
			if pb.OwnerPermission != nil {
				if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pb.OwnerPermission); err == nil && len(b) > 0 {
					entry["ownerPermissionHex"] = hex.EncodeToString(b)
				}
			}
			if pb.WitnessPermission != nil {
				if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pb.WitnessPermission); err == nil && len(b) > 0 {
					entry["witnessPermissionHex"] = hex.EncodeToString(b)
				}
			}
			if len(pb.ActivePermission) > 0 {
				perms := make([]string, 0, len(pb.ActivePermission))
				for _, p := range pb.ActivePermission {
					if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(p); err == nil {
						perms = append(perms, hex.EncodeToString(b))
					}
				}
				entry["activePermissionHex"] = perms
			}
		}
		if code := sdb.GetCode(a); len(code) > 0 {
			entry["codeHash"] = hex.EncodeToString(sdb.GetCodeHash(a).Bytes())
			entry["codeLen"] = len(code)
		}
		if cs := sdb.ReadContractState(a); cs != nil {
			entry["contractState"] = map[string]int64{
				"updateCycle":  cs.UpdateCycle(),
				"energyFactor": cs.EnergyFactor(),
				"energyUsage":  cs.EnergyUsage(),
			}
		}
		if w := sdb.GetWitness(a); w != nil {
			entry["witness"] = map[string]any{
				"totalProduced":  w.TotalProduced(),
				"totalMissed":    w.TotalMissed(),
				"latestBlockNum": w.LatestBlockNum(),
				"latestSlotNum":  w.LatestSlotNum(),
				"voteCount":      w.VoteCount(),
				"isJobs":         w.IsJobs(),
				"url":            w.URL(),
			}
		}
		if len(entry) > 0 {
			accounts[hex.EncodeToString(a[:])] = entry
		}
	}

	dpMap := map[string]int64{}
	for _, k := range dp.Keys() {
		v, _ := dp.Get(k)
		dpMap[k] = v
	}

	dpStrings := map[string]string{}
	for _, k := range dp.StringKeys() {
		v, _ := dp.GetString(k)
		dpStrings[k] = encodeDiagnosticDPString(k, v)
	}

	out, err := json.Marshal(map[string]any{
		"accounts":          accounts,
		"dp":                dpMap,
		"dpStrings":         dpStrings,
		"dpStringsEncoding": dpStringsEncodingVersion,
	})
	if err != nil {
		return json.RawMessage(fmt.Sprintf(`{"error":%q}`, err.Error()))
	}
	return out
}

const dpStringsEncodingVersion = "reversible-hex-v1"

func encodeDiagnosticDPString(k, v string) string {
	// block_filled_slots is 128 raw bytes; keep unprefixed hex encoding for
	// readable JSON diffs and backwards compatibility with existing fixtures.
	if k == "block_filled_slots" {
		return hex.EncodeToString([]byte(v))
	}
	// Encode any non-UTF-8 bytes (or strings sharing the "hex:" escape prefix)
	// reversibly as "hex:<hex>" so json.Marshal never collapses distinct binary
	// bytes (e.g. 0xff vs 0xfe) to U+FFFD while remaining injective across all
	// byte sequences.
	if !utf8.ValidString(v) || strings.HasPrefix(v, "hex:") {
		return "hex:" + hex.EncodeToString([]byte(v))
	}
	return v
}

func writeLenPrefixed(h interface{ Write([]byte) (int, error) }, b []byte) {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(len(b)))
	h.Write(buf[:n])
	h.Write(b)
}

func writeInt64BE(h interface{ Write([]byte) (int, error) }, v int64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v))
	h.Write(buf[:])
}
