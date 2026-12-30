package conformance

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Loaded bundles the artifacts LoadSeed produces. DiskDB is exposed because
// ProcessBlock + rawdb accessors need a KeyValueStore handle independent of
// the StateDB wrapper.
type Loaded struct {
	StateDB  *state.StateDB
	DynProps *state.DynamicProperties
	Closure  []tcommon.Address
	DiskDB   ethdb.KeyValueStore
	Meta     *Seed
}

// LoadSeed reads seed.json and constructs an in-memory StateDB + DP seeded to
// the state at StartHeight-1 for the range's touched-address closure.
func LoadSeed(path string) (*Loaded, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read seed: %w", err)
	}
	var seed Seed
	if err := json.Unmarshal(raw, &seed); err != nil {
		return nil, fmt.Errorf("parse seed: %w", err)
	}
	if seed.Schema != SchemaVersion {
		return nil, fmt.Errorf("seed schema %d != %d", seed.Schema, SchemaVersion)
	}

	return loadSeed(&seed)
}

func loadSeed(seed *Seed) (*Loaded, error) {
	diskdb := &fixtureDB{Database: ethrawdb.NewMemoryDatabase()}
	for n, v := range seed.BlockHashes {
		b, err := hex.DecodeString(v)
		if err != nil || len(b) != 32 {
			return nil, fmt.Errorf("block hash at %d: expected 32 bytes", n)
		}
		if diskdb.hashes == nil {
			diskdb.hashes = make(map[uint64]tcommon.Hash)
		}
		diskdb.hashes[n] = tcommon.BytesToHash(b)
	}
	sdb, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), state.NewDatabase(diskdb))
	if err != nil {
		return nil, fmt.Errorf("new statedb: %w", err)
	}

	dp := state.NewDynamicProperties()
	for _, k := range slices.Sorted(maps.Keys(seed.DynamicProps)) {
		v := seed.DynamicProps[k]
		goKey := normalizeDPKey(k)
		dp.Set(goKey, v)
	}
	for _, k := range slices.Sorted(maps.Keys(seed.DynamicPropsHex)) {
		hexVal := seed.DynamicPropsHex[k]
		rawBytes, err := hex.DecodeString(hexVal)
		if err != nil {
			return nil, fmt.Errorf("dynamicPropertiesBytes %q: hex decode: %w", k, err)
		}
		dp.SetString(normalizeDPKey(k), string(rawBytes))
	}
	sdb.SetDynamicProperties(dp)

	closure := make([]tcommon.Address, 0, len(seed.ClosureAddresses))
	for _, s := range seed.ClosureAddresses {
		a, err := ParseAddress(s)
		if err != nil {
			return nil, fmt.Errorf("closure address %q: %w", s, err)
		}
		closure = append(closure, a)
	}

	for _, a := range seed.Accounts {
		addr, err := ParseAddress(a.Address)
		if err != nil {
			return nil, fmt.Errorf("account address %q: %w", a.Address, err)
		}
		if err := applySeedAccount(sdb, addr, a); err != nil {
			return nil, fmt.Errorf("apply account %s: %w", a.Address, err)
		}
	}

	for _, c := range seed.Contracts {
		addr, err := ParseAddress(c.Address)
		if err != nil {
			return nil, fmt.Errorf("contract address %q: %w", c.Address, err)
		}
		if err := applySeedContract(sdb, addr, c); err != nil {
			return nil, fmt.Errorf("apply contract %s: %w", c.Address, err)
		}
	}

	for _, w := range seed.Witnesses {
		if w.Address == "" {
			w.Address = w.OwnerAddress
		}
		addr, err := ParseAddress(w.Address)
		if err != nil {
			return nil, fmt.Errorf("witness address %q: %w", w.Address, err)
		}
		if err := applySeedWitness(sdb, addr, w); err != nil {
			return nil, fmt.Errorf("apply witness %s: %w", w.Address, err)
		}
	}

	if err := applyExtras(sdb, seed.ContractStates, seed.ContractStorage); err != nil {
		return nil, err
	}
	if err := sdb.Error(); err != nil {
		return nil, err
	}
	return &Loaded{
		StateDB:  sdb,
		DynProps: dp,
		Closure:  closure,
		DiskDB:   diskdb,
		Meta:     seed,
	}, nil
}

// ParseAddress decodes a 21-byte TRON address from 41-prefixed hex (42 chars).
func ParseAddress(s string) (tcommon.Address, error) {
	if len(s) != 42 {
		return tcommon.Address{}, fmt.Errorf("address %q: want 42 hex chars, got %d", s, len(s))
	}
	if s[0] != '4' || s[1] != '1' {
		return tcommon.Address{}, fmt.Errorf("address %q: missing 41 prefix", s)
	}
	bs, err := hex.DecodeString(s)
	if err != nil {
		return tcommon.Address{}, fmt.Errorf("hex decode %q: %w", s, err)
	}
	var a tcommon.Address
	copy(a[:], bs)
	return a, nil
}

// ParseAddresses is the slice form used by fixture.json activeWitnesses.
func ParseAddresses(ss []string) ([]tcommon.Address, error) {
	out := make([]tcommon.Address, 0, len(ss))
	for _, s := range ss {
		a, err := ParseAddress(s)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

// normalizeDPKey accepts either go-tron snake_case keys or java-tron getter
// names (e.g. "getEnergyFee") and returns the go-tron form. Silently passes
// through unknown keys so tests can set synthetic keys that aren't in the
// translation table yet.
func normalizeDPKey(k string) string {
	if strings.HasPrefix(k, "get") && len(k) > 3 && k[3] >= 'A' && k[3] <= 'Z' {
		if mapped := state.JavaGetterToGoKey(k); mapped != "" {
			return mapped
		}
	}
	return k
}

func applySeedAccount(sdb *state.StateDB, addr tcommon.Address, a SeedAccount) error {
	// raw is the full Account proto base64-encoded (emitted by
	// fixture-digest's DumpSnapshot / the capture pipeline). When present
	// it's authoritative — every Account field (frozenV2, delegated
	// resources, assets, allowance, latestOpTime, ...) survives through.
	if a.Raw != nil {
		return applyRawAccount(sdb, addr, a.Raw)
	}
	sdb.CreateAccount(addr, corepb.AccountType(a.AccountType))
	if a.Balance != 0 {
		sdb.AddBalance(addr, a.Balance)
	}
	if a.FrozenV1Net != 0 {
		sdb.FreezeV1Bandwidth(addr, a.FrozenV1Net, 0)
	}
	return nil
}

// applyRawAccount unmarshals a base64-encoded corepb.Account and replaces
// the StateDB account's underlying proto with it. Uses proto.Reset +
// proto.Merge rather than a struct copy to keep the embedded
// protoimpl.MessageState intact (copylocks-safe).
func applyRawAccount(sdb *state.StateDB, addr tcommon.Address, raw json.RawMessage) error {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return fmt.Errorf("account raw: not a JSON string: %w", err)
	}
	bs, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return fmt.Errorf("account raw: base64: %w", err)
	}
	var pb corepb.Account
	if err := proto.Unmarshal(bs, &pb); err != nil {
		return fmt.Errorf("account raw: proto: %w", err)
	}
	if len(pb.Address) > 0 && !bytes.Equal(pb.Address, addr[:]) {
		return fmt.Errorf("account address mismatch")
	}
	pb.Address = addr.Bytes()
	sdb.CreateAccount(addr, pb.Type)
	// A protobuf by itself does not populate the point-readable split domains.
	// Materialize once, then use the production writers for each auxiliary row.
	if sdb.GetAccount(addr) == nil {
		return fmt.Errorf("missing account %s", addr)
	}
	for k, v := range pb.Asset {
		sdb.SetTRC10BalanceByName(addr, []byte(k), v)
	}
	for k, v := range pb.AssetV2 {
		id, err := strconv.ParseInt(k, 10, 64)
		if err != nil {
			return err
		}
		sdb.SetTRC10Balance(addr, id, v)
	}
	for k, v := range pb.FreeAssetNetUsage {
		sdb.SetFreeAssetNetUsage(addr, k, v)
	}
	for k, v := range pb.FreeAssetNetUsageV2 {
		sdb.SetFreeAssetNetUsageV2(addr, k, v)
	}
	for k, v := range pb.LatestAssetOperationTime {
		sdb.SetLatestAssetOperationTime(addr, k, v)
	}
	for k, v := range pb.LatestAssetOperationTimeV2 {
		sdb.SetLatestAssetOperationTimeV2(addr, k, v)
	}
	for _, v := range pb.FrozenV2 {
		sdb.AddFreezeV2(addr, v.Type, v.Amount)
	}
	for _, v := range pb.UnfrozenV2 {
		sdb.AddUnfreezeV2(addr, v.Type, v.UnfreezeAmount, v.UnfreezeExpireTime)
	}
	if len(pb.Frozen) == 1 {
		v := pb.Frozen[0]
		sdb.FreezeV1Bandwidth(addr, v.FrozenBalance, v.ExpireTime)
	} else if len(pb.Frozen) > 1 {
		// Both V1 lists use the same indexed Account_Frozen row codec.
		tmp, err := sdb.Copy()
		if err != nil {
			return err
		}
		tmp.AddFrozenSupply(addr, pb.Frozen)
		if err := tmp.IterateAccountKV(addr, kvdomains.AccountFrozenSupplyAux, nil, func(k, v []byte) (bool, error) {
			return true, sdb.SetAccountKV(addr, kvdomains.AccountFrozenBandwidthAux, k, v)
		}); err != nil {
			return err
		}
		if err := tmp.Error(); err != nil {
			return err
		}
	}
	if v := pb.TronPower; v != nil {
		sdb.FreezeV1TronPower(addr, v.FrozenBalance, v.ExpireTime)
	}
	if len(pb.FrozenSupply) != 0 {
		sdb.AddFrozenSupply(addr, pb.FrozenSupply)
	}
	if len(pb.Votes) != 0 {
		sdb.SetVotes(addr, pb.Votes)
	}
	if pb.OwnerPermission != nil || pb.WitnessPermission != nil || len(pb.ActivePermission) != 0 {
		sdb.SetPermissions(addr, pb.OwnerPermission, pb.WitnessPermission, pb.ActivePermission)
	}
	obj := sdb.GetAccount(addr)
	if obj == nil {
		return fmt.Errorf("materialize account %s: %v", addr, sdb.Error())
	}
	dst := obj.Proto()
	proto.Reset(dst)
	proto.Merge(dst, &pb)
	if r := pb.AccountResource; r != nil {
		sdb.SetEnergyUsage(addr, r.EnergyUsage)
	}
	return sdb.Error()
}

func applySeedWitness(sdb *state.StateDB, addr tcommon.Address, w SeedWitness) error {
	wBytes, err := base64.StdEncoding.DecodeString(w.WitnessProto)
	if err != nil {
		return fmt.Errorf("witness %s: base64: %w", w.Address, err)
	}
	witness, err := types.UnmarshalWitness(wBytes)
	if err != nil {
		return fmt.Errorf("witness %s: proto: %w", w.Address, err)
	}
	if (w.Address != "" && !strings.EqualFold(w.Address, addr.Hex())) || witness.Address() != addr || (w.OwnerAddress != "" && !strings.EqualFold(w.OwnerAddress, addr.Hex())) {
		return fmt.Errorf("witness %s: proto address mismatch", w.Address)
	}
	return sdb.SetWitnessCapsule(witness)
}

func applySeedContract(sdb *state.StateDB, addr tcommon.Address, c SeedContract) error {
	var contract contractpb.SmartContract
	if len(c.Raw) > 0 {
		if c.Raw[0] == '"' {
			var b []byte
			if err := json.Unmarshal(c.Raw, &b); err != nil {
				return err
			}
			if err := proto.Unmarshal(b, &contract); err != nil {
				return err
			}
		} else if err := protojson.Unmarshal(c.Raw, &contract); err != nil {
			return err
		}
	}
	if len(contract.ContractAddress) > 0 && !bytes.Equal(contract.ContractAddress, addr[:]) {
		return fmt.Errorf("contract address mismatch")
	}
	contract.ContractAddress = addr.Bytes()
	if !sdb.AccountExists(addr) {
		sdb.CreateAccount(addr, corepb.AccountType_Contract)
	}
	sdb.SetContract(addr, &contract)
	if c.CodeHex != "" {
		code, err := hex.DecodeString(c.CodeHex)
		if err != nil {
			return fmt.Errorf("contract %s: decode code: %w", c.Address, err)
		}
		sdb.SetCode(addr, code)
	}
	return nil
}

// LoadFixtureMeta reads fixture.json at the given path.
func LoadFixtureMeta(path string) (*FixtureMeta, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read fixture meta: %w", err)
	}
	var m FixtureMeta
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("parse fixture meta: %w", err)
	}
	if m.Schema != SchemaVersion {
		return nil, fmt.Errorf("fixture meta schema %d != %d", m.Schema, SchemaVersion)
	}
	return &m, nil
}

func applyExtras(sdb *state.StateDB, states []SnapshotContractState, storage []SnapshotStorage) error {
	for _, cs := range states {
		addr, err := ParseAddress(cs.Address)
		if err != nil {
			return fmt.Errorf("contractState %q: %w", cs.Address, err)
		}
		csBytes, err := base64.StdEncoding.DecodeString(cs.ContractStateProto)
		if err != nil {
			return fmt.Errorf("contractState %s: base64 decode: %w", cs.Address, err)
		}
		csState, err := types.NewContractStateFromBytes(csBytes)
		if err != nil {
			return fmt.Errorf("contractState %s: decode: %w", cs.Address, err)
		}
		if err := sdb.WriteContractState(addr, csState); err != nil {
			return fmt.Errorf("contractState %s: write: %w", cs.Address, err)
		}
	}

	for _, row := range storage {
		addr, err := ParseAddress(row.Address)
		if err != nil {
			return err
		}
		k, err := hex.DecodeString(row.Key)
		if err != nil || (len(k) != 32 && !(row.Physical && len(k) == state.OptimizedStorageRowKeyLength)) {
			return fmt.Errorf("invalid storage key %q", row.Key)
		}
		v, err := hex.DecodeString(row.Value)
		if err != nil || len(v) != 32 {
			return fmt.Errorf("invalid storage value %q", row.Value)
		}
		if !sdb.AccountExists(addr) {
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
		}
		if !row.Physical {
			key := sdb.LegacyTVMStorageRowKey(addr, tcommon.BytesToHash(k))
			k = key[:]
		}
		if err := sdb.SetAccountKV(addr, kvdomains.ContractStorage, k, v); err != nil {
			return err
		}
	}
	return sdb.Error()
}
