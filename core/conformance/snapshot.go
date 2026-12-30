package conformance

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// Snapshot is the wire format the capture tool emits per block: java-tron's
// post-state for the range-wide touched-address closure. fixture-digest
// turns this into an OracleEntry. The file is deliberately java-tron-
// neutral — the capture side just fills it in, regardless of whether it
// came from gRPC, HTTP, or a direct DB dump.
type Snapshot struct {
	ContractStorage []SnapshotStorage          `json:"contractStorage,omitempty"`
	Contracts       []SeedContract             `json:"contracts,omitempty"`
	BlockHashes     map[uint64]string          `json:"blockHashes,omitempty"`
	BlockNum        uint64                     `json:"blockNum"`
	Accounts        []SnapshotAccount          `json:"accounts,omitempty"`
	ContractStates  []SnapshotContractState    `json:"contractStates,omitempty"`
	Code            []SnapshotCode             `json:"code,omitempty"`
	Witnesses       []SeedWitness              `json:"witnesses,omitempty"`
	DP              map[string]int64           `json:"dp"`
	DPStringHex     map[string]string          `json:"dpStringsHex,omitempty"`
	Closure         []string                   `json:"closure"` // 41-hex; matches range-wide closure
	Extra           map[string]json.RawMessage `json:"extra,omitempty"`
}

type SnapshotAccount struct {
	Address      string `json:"address"`
	AccountProto string `json:"accountProto"` // base64 of corepb.Account
}

type SnapshotContractState struct {
	Address            string `json:"address"`
	ContractStateProto string `json:"contractStateProto"` // base64 of corepb.ContractState
}

type SnapshotCode struct {
	Address string `json:"address"`
	CodeHex string `json:"code"`
}

// LoadSnapshot parses a Snapshot JSON and returns a *Loaded with state
// seeded to the values in the snapshot. Unlike LoadSeed, this is meant for
// operations like "compute the digest java-tron would see" — it doesn't
// care whether the inputs match any particular start-of-range convention.
func LoadSnapshot(r io.Reader) (*Loaded, *Snapshot, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, nil, fmt.Errorf("read snapshot: %w", err)
	}
	var snap Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, nil, fmt.Errorf("parse snapshot: %w", err)
	}

	seed := &Seed{
		Schema:           SchemaVersion,
		DynamicProps:     snap.DP,
		DynamicPropsHex:  snap.DPStringHex,
		ClosureAddresses: snap.Closure,
		Witnesses:        snap.Witnesses,
		ContractStates:   snap.ContractStates,
		Contracts:        snap.Contracts,
		ContractStorage:  snap.ContractStorage,
		BlockHashes:      snap.BlockHashes,
	}
	for _, a := range snap.Accounts {
		raw, err := json.Marshal(a.AccountProto)
		if err != nil {
			return nil, nil, err
		}
		seed.Accounts = append(seed.Accounts, SeedAccount{Address: a.Address, Raw: raw})
	}
	l, err := loadSeed(seed)
	if err != nil {
		return nil, nil, err
	}
	for _, c := range snap.Code {
		addr, err := ParseAddress(c.Address)
		if err != nil {
			return nil, nil, err
		}
		code, err := hex.DecodeString(c.CodeHex)
		if err != nil {
			return nil, nil, err
		}
		if !l.StateDB.AccountExists(addr) {
			l.StateDB.CreateAccount(addr, corepb.AccountType_Contract)
		}
		l.StateDB.SetCode(addr, code)
	}
	return l, &snap, l.StateDB.Error()
}

func DumpSnapshot(l *Loaded, blockNum uint64) (*Snapshot, error) {
	snap := &Snapshot{
		BlockNum: blockNum,
		DP:       map[string]int64{},
		Closure:  make([]string, 0, len(l.Closure)),
	}
	for _, a := range l.Closure {
		snap.Closure = append(snap.Closure, hex.EncodeToString(a[:]))
	}
	for _, a := range l.Closure {
		if acc := l.StateDB.GetAccount(a); acc != nil {
			b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(acc.Proto())
			if err != nil {
				return nil, fmt.Errorf("marshal account %s: %w", hex.EncodeToString(a[:]), err)
			}
			snap.Accounts = append(snap.Accounts, SnapshotAccount{
				Address:      hex.EncodeToString(a[:]),
				AccountProto: base64.StdEncoding.EncodeToString(b),
			})
		}
		if code := l.StateDB.GetCode(a); len(code) > 0 {
			snap.Code = append(snap.Code, SnapshotCode{
				Address: hex.EncodeToString(a[:]),
				CodeHex: hex.EncodeToString(code),
			})
		}
		if cs := l.StateDB.ReadContractState(a); cs != nil {
			b, err := cs.Bytes()
			if err != nil {
				return nil, fmt.Errorf("marshal contractState %s: %w", hex.EncodeToString(a[:]), err)
			}
			snap.ContractStates = append(snap.ContractStates, SnapshotContractState{
				Address:            hex.EncodeToString(a[:]),
				ContractStateProto: base64.StdEncoding.EncodeToString(b),
			})
		}
	}
	for _, a := range l.Closure {
		if w := l.StateDB.GetWitness(a); w != nil {
			b, err := w.Marshal()
			if err != nil {
				return nil, fmt.Errorf("marshal witness %s: %w", hex.EncodeToString(a[:]), err)
			}
			snap.Witnesses = append(snap.Witnesses, SeedWitness{
				Address:      hex.EncodeToString(a[:]),
				WitnessProto: base64.StdEncoding.EncodeToString(b),
			})
		}
	}
	for _, k := range l.DynProps.Keys() {
		v, _ := l.DynProps.Get(k)
		snap.DP[k] = v
	}
	if stringKeys := l.DynProps.StringKeys(); len(stringKeys) > 0 {
		snap.DPStringHex = make(map[string]string, len(stringKeys))
		for _, k := range stringKeys {
			v, _ := l.DynProps.GetString(k)
			snap.DPStringHex[k] = hex.EncodeToString([]byte(v))
		}
	}
	extra, err := collectExtras(l.StateDB, l.DiskDB, l.Closure)
	if err != nil {
		return nil, err
	}
	snap.Contracts, snap.ContractStorage, snap.BlockHashes = extra.Contracts, extra.ContractStorage, extra.BlockHashes
	return snap, l.StateDB.Error()
}
