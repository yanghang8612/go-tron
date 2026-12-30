package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"google.golang.org/protobuf/proto"
)

// DigestB is the legacy must-succeed interface. Use DigestBStrict for
// untrusted fixtures. The v2 encoding is unchanged for fixtures without
// contract metadata, storage rows or a historical block hash context.
func DigestB(sdb *state.StateDB, db ethdb.KeyValueStore, addrs []tcommon.Address, dp *state.DynamicProperties) [32]byte {
	out, err := DigestBStrict(sdb, db, addrs, dp)
	if err != nil {
		panic(err)
	}
	return out
}

func DigestBStrict(sdb *state.StateDB, db ethdb.KeyValueStore, addrs []tcommon.Address, dp *state.DynamicProperties) ([32]byte, error) {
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
			if err != nil {
				return [32]byte{}, err
			}
			accBytes = b
		}
		writeLenPrefixed(h, accBytes)

		// Code bytes (empty for non-contract accounts).
		writeLenPrefixed(h, sdb.GetCode(a))

		// Per-contract dynamic-energy state (nil -> length-0 marker).
		var csBytes []byte
		if cs := sdb.ReadContractState(a); cs != nil {
			b, err := cs.Bytes()
			if err != nil {
				return [32]byte{}, err
			}
			csBytes = b
		}
		writeLenPrefixed(h, csBytes)

		// Witness proto (TotalProduced/Missed/LatestBlockNum/LatestSlotNum/
		// VoteCount/IsJobs/URL). Non-witness addresses → length-0 marker.
		var wBytes []byte
		if w := sdb.GetWitness(a); w != nil {
			b, err := w.Marshal()
			if err != nil {
				return [32]byte{}, err
			}
			wBytes = b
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

	extra, err := collectExtras(sdb, db, sorted)
	if err != nil {
		return [32]byte{}, err
	}
	if len(extra.ContractStorage)+len(extra.Contracts)+len(extra.BlockHashes) > 0 {
		b, err := json.Marshal(extra)
		if err != nil {
			return [32]byte{}, err
		}
		writeLenPrefixed(h, []byte("conformance/contract-context/v1"))
		writeLenPrefixed(h, b)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// DigestC emits the same data as DigestB but as structured JSON for human
// diffing. Map keys are stable.
func DigestC(sdb *state.StateDB, db ethdb.KeyValueStore, addrs []tcommon.Address, dp *state.DynamicProperties) json.RawMessage {
	out, err := DigestCStrict(sdb, db, addrs, dp)
	if err != nil {
		panic(err)
	}
	return out
}

// DigestCStrict returns projection or encoding failures to the replay caller.
func DigestCStrict(sdb *state.StateDB, db ethdb.KeyValueStore, addrs []tcommon.Address, dp *state.DynamicProperties) (json.RawMessage, error) {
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
			entry["accountName"] = encodeDiagnosticDPString("", string(pb.AccountName))
			entry["address"] = hex.EncodeToString(pb.Address)
			if len(pb.Code) != 0 {
				entry["accountCode"] = pb.Code
			}
			if len(pb.CodeHash) != 0 {
				entry["accountCodeHash"] = pb.CodeHash
			}
			if len(pb.ProtoReflect().GetUnknown()) != 0 {
				entry["unknown"] = pb.ProtoReflect().GetUnknown()
			}
			if pb.NetWindowSize != 0 {
				entry["netWindowSize"] = pb.NetWindowSize
			}
			if pb.NetWindowOptimized {
				entry["netWindowOptimized"] = true
			}
			if len(pb.Frozen) > 0 {
				entry["frozen"] = pb.Frozen
			}
			if len(pb.FrozenSupply) > 0 {
				entry["frozenSupply"] = pb.FrozenSupply
			}
			if len(pb.FrozenV2) > 0 {
				entry["frozenV2"] = pb.FrozenV2
			}
			if len(pb.UnfrozenV2) > 0 {
				entry["unfrozenV2"] = pb.UnfrozenV2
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
			if pb.TronPower != nil {
				entry["tronPower"] = pb.TronPower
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
				entry["asset"] = diagnosticMap(pb.Asset)
			}
			if len(pb.AssetV2) > 0 {
				entry["assetV2"] = diagnosticMap(pb.AssetV2)
			}
			if len(pb.FreeAssetNetUsage) > 0 {
				entry["freeAssetNetUsage"] = diagnosticMap(pb.FreeAssetNetUsage)
			}
			if len(pb.FreeAssetNetUsageV2) > 0 {
				entry["freeAssetNetUsageV2"] = diagnosticMap(pb.FreeAssetNetUsageV2)
			}
			if len(pb.LatestAssetOperationTime) > 0 {
				entry["latestAssetOperationTime"] = diagnosticMap(pb.LatestAssetOperationTime)
			}
			if len(pb.LatestAssetOperationTimeV2) > 0 {
				entry["latestAssetOperationTimeV2"] = diagnosticMap(pb.LatestAssetOperationTimeV2)
			}
			if len(pb.Votes) > 0 {
				entry["votes"] = pb.Votes
			}
			if pb.AccountResource != nil {
				if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pb.AccountResource); err != nil {
					return nil, err
				} else {
					entry["accountResourceHex"] = hex.EncodeToString(b)
				}
			}
			if pb.OwnerPermission != nil {
				if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pb.OwnerPermission); err != nil {
					return nil, err
				} else {
					entry["ownerPermissionHex"] = hex.EncodeToString(b)
				}
			}
			if pb.WitnessPermission != nil {
				if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pb.WitnessPermission); err != nil {
					return nil, err
				} else {
					entry["witnessPermissionHex"] = hex.EncodeToString(b)
				}
			}
			if len(pb.ActivePermission) > 0 {
				perms := make([]string, 0, len(pb.ActivePermission))
				for _, p := range pb.ActivePermission {
					if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(p); err != nil {
						return nil, err
					} else {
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
				"pubKey":         w.Proto().PubKey,
				"address":        w.Proto().Address,
				"unknown":        w.Proto().ProtoReflect().GetUnknown(),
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
		dpMap[encodeDiagnosticDPString("", k)] = v
	}

	dpStrings := map[string]string{}
	for _, k := range dp.StringKeys() {
		v, _ := dp.GetString(k)
		dpStrings[encodeDiagnosticDPString("", k)] = encodeDiagnosticDPString(k, v)
	}

	extra, err := collectExtras(sdb, db, sorted)
	if err != nil {
		return nil, err
	}
	storage := map[string]string{}
	for _, row := range extra.ContractStorage {
		storage[row.Address+"/"+row.Key] = row.Value
	}
	contracts := map[string]json.RawMessage{}
	for _, c := range extra.Contracts {
		contracts[c.Address] = c.Raw
	}
	out, err := json.Marshal(map[string]any{
		"contractStorage":   storage,
		"contracts":         contracts,
		"blockHashes":       extra.BlockHashes,
		"accounts":          accounts,
		"dp":                dpMap,
		"dpStrings":         dpStrings,
		"dpStringsEncoding": dpStringsEncodingVersion,
	})
	return out, err
}

func diagnosticMap(src map[string]int64) map[string]int64 {
	dst := make(map[string]int64, len(src))
	for key, value := range src {
		dst[encodeDiagnosticDPString("", key)] = value
	}
	return dst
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
