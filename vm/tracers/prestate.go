package tracers

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/vm"
)

type prestateTracerConfig struct {
	DiffMode bool `json:"diffMode"`
}

// PrestateAccount mirrors go-ethereum/Erigon's prestateTracer account object.
// Balances are in TRON sun rendered as 0x-hex, and storage slots/values are
// 32-byte 0x-hex strings.
type PrestateAccount struct {
	Balance string            `json:"balance,omitempty"`
	Code    string            `json:"code,omitempty"`
	Storage map[string]string `json:"storage,omitempty"`
}

// PrestateDiffResult is returned when prestateTracer is configured with
// diffMode=true.
type PrestateDiffResult struct {
	Pre  map[string]*PrestateAccount `json:"pre"`
	Post map[string]*PrestateAccount `json:"post"`
}

type prestateSnapshot struct {
	exists  bool
	balance int64
	code    string
	storage map[tcommon.Hash]tcommon.Hash
}

// prestateTracer mirrors go-ethereum/Erigon's built-in "prestateTracer".
// In default mode it returns the pre-execution state of all accounts and
// storage slots touched during execution. In diffMode it returns {"pre", "post"}
// containing only accounts and fields whose values changed.
type prestateTracer struct {
	diffMode bool
	reader   vm.TraceStateReader
	pre      map[tcommon.Address]*prestateSnapshot
	created  map[tcommon.Address]bool
	deleted  map[tcommon.Address]bool
	started  bool
	ended    bool
	result   interface{}
}

var (
	_ vm.StateAwareTracer      = (*prestateTracer)(nil)
	_ vm.PreSStoreTracer       = (*prestateTracer)(nil)
	_ vm.PreSelfDestructTracer = (*prestateTracer)(nil)
	_ vm.StepTraceCapability   = (*prestateTracer)(nil)
)

func (t *prestateTracer) NeedsStepTrace() bool { return true }

func (t *prestateTracer) NeedsOpStep(op vm.OpCode) bool {
	switch op {
	case vm.SLOAD, vm.SSTORE, vm.BALANCE, vm.EXTCODESIZE, vm.EXTCODECOPY, vm.EXTCODEHASH, vm.SELFDESTRUCT,
		vm.CALLTOKEN, vm.TOKENBALANCE, vm.ISCONTRACT, vm.FREEZE, vm.UNFREEZE, vm.FREEZEEXPIRETIME,
		vm.VOTEWITNESS, vm.WITHDRAWREWARD, vm.FREEZEBALANCEV2, vm.UNFREEZEBALANCEV2, vm.CANCELALLUNFREEZEV2,
		vm.WITHDRAWEXPIREUNFREEZE, vm.DELEGATERESOURCE, vm.UNDELEGATERESOURCE:
		return true
	default:
		return false
	}
}

func (t *prestateTracer) PreStackWords(op vm.OpCode) int {
	switch op {
	case vm.FREEZE, vm.DELEGATERESOURCE, vm.UNDELEGATERESOURCE:
		return 3
	case vm.VOTEWITNESS:
		return 4
	}
	if t.NeedsOpStep(op) {
		return 2
	}
	return 0
}

func newPrestateTracerWithConfig(raw json.RawMessage) (*prestateTracer, error) {
	var cfg prestateTracerConfig
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("prestateTracer config: %w", err)
		}
	}
	return &prestateTracer{
		diffMode: cfg.DiffMode,
		pre:      make(map[tcommon.Address]*prestateSnapshot),
		created:  make(map[tcommon.Address]bool),
		deleted:  make(map[tcommon.Address]bool),
	}, nil
}

func (t *prestateTracer) SetStateReader(reader vm.TraceStateReader) {
	t.reader = reader
}

func (t *prestateTracer) CapturePreSStore(addr tcommon.Address, slot, prevVal tcommon.Hash) {
	t.lookupStorage(addr, slot, prevVal)
}

func (t *prestateTracer) CapturePreSelfDestruct(contractAddr, beneficiary tcommon.Address) {
	t.lookupAccount(contractAddr)
	t.lookupAccount(beneficiary)
}

func (t *prestateTracer) lookupAccount(addr tcommon.Address) *prestateSnapshot {
	if snap, ok := t.pre[addr]; ok {
		return snap
	}
	snap := &prestateSnapshot{
		storage: make(map[tcommon.Hash]tcommon.Hash),
	}
	// An all-zero 21-byte address carries an invalid TRON network prefix (0x00)
	// and only arises when a read-only call omits `from`. It never exists in
	// canonical TRON state, whereas its 20-byte AccountID (00..00) collides with
	// the active Blackhole account (0x41 00..00) in cold small-system routing,
	// forcing a full-history scan across every cold segment to head.
	if t.reader != nil && addr != (tcommon.Address{}) {
		snap.exists = t.reader.AccountExists(addr)
		if snap.exists {
			snap.balance = t.reader.GetBalance(addr)
			if code := t.reader.GetCode(addr); len(code) > 0 {
				snap.code = bytesHex(code)
			}
		}
	}
	t.pre[addr] = snap
	return snap
}

func (t *prestateTracer) lookupStorage(addr tcommon.Address, key tcommon.Hash, currentVal tcommon.Hash) {
	snap := t.lookupAccount(addr)
	if _, ok := snap.storage[key]; !ok {
		snap.storage[key] = currentVal
	}
}

func (t *prestateTracer) CaptureStart(from, to tcommon.Address, create bool, _ []byte, _ uint64, _ int64) {
	t.started = true
	t.lookupAccount(from)
	toSnap := t.lookupAccount(to)
	if create && !toSnap.exists {
		t.created[to] = true
	}
}

func (t *prestateTracer) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, _ []byte, _ uint64, _ int64) {
	t.lookupAccount(from)
	toSnap := t.lookupAccount(to)
	if (typ == vm.CREATE || typ == vm.CREATE2) && !toSnap.exists {
		t.created[to] = true
	}
}

func (t *prestateTracer) CaptureExit(_ []byte, _ uint64, _ error) {}

func (t *prestateTracer) CaptureState(_ uint64, op vm.OpCode, _, _ uint64, scope *vm.ScopeContext, _ []byte, _ int, err error) {
	if scope == nil || scope.Contract == nil {
		return
	}
	if op == vm.CALLTOKEN || op == vm.TOKENBALANCE || (op >= vm.ISCONTRACT && op <= vm.UNDELEGATERESOURCE) {
		t.lookupAccount(scope.Contract.Address)
	}
	if scope.Stack == nil {
		return
	}
	stackData := scope.Stack.Data()
	stackLen := len(stackData)
	switch op {
	case vm.SLOAD:
		if stackLen >= 1 {
			slot := tcommon.Hash(stackData[stackLen-1].Bytes32())
			var val tcommon.Hash
			if t.reader != nil {
				val = t.reader.GetStorageAt(scope.Contract.Address, slot)
			} else {
				val = scope.StorageAt(slot)
			}
			t.lookupStorage(scope.Contract.Address, slot, val)
		}
	case vm.SSTORE:
		if err != nil {
			// A pre-execute rejection (e.g. ErrWriteProtection in STATICCALL)
			// never ran CapturePreSStore and did not mutate storage; recording
			// a synthetic zero pre-value here would fabricate a phantom diff.
			return
		}
		// Pre-write value is already captured exactly via CapturePreSStore
		// before SSTORE executes; ensure the slot key is tracked even if
		// invoked through synthetic unit-test scopes without PreSStoreTracer.
		if stackLen >= 2 {
			slot := tcommon.Hash(stackData[stackLen-1].Bytes32())
			snap := t.lookupAccount(scope.Contract.Address)
			if _, ok := snap.storage[slot]; !ok {
				snap.storage[slot] = tcommon.Hash{}
			}
		}
	case vm.BALANCE, vm.EXTCODESIZE, vm.EXTCODECOPY, vm.EXTCODEHASH, vm.ISCONTRACT,
		vm.CALLTOKEN, vm.TOKENBALANCE, vm.UNFREEZE, vm.FREEZEEXPIRETIME,
		vm.FREEZE, vm.DELEGATERESOURCE, vm.UNDELEGATERESOURCE:
		pos := 1
		switch op {
		case vm.CALLTOKEN, vm.TOKENBALANCE, vm.UNFREEZE, vm.FREEZEEXPIRETIME:
			pos = 2
		case vm.FREEZE, vm.DELEGATERESOURCE, vm.UNDELEGATERESOURCE:
			pos = 3
		}
		if stackLen >= pos {
			b := stackData[stackLen-pos].Bytes32()
			addr := nativeAddress(b[:])
			// FREEZE may have already created the delegated receiver. Keep
			// its absent pre-state even when its new balance is zero.
			if op == vm.FREEZE && scope.FreezeReceiverMissing && t.pre[addr] == nil {
				t.pre[addr] = &prestateSnapshot{storage: make(map[tcommon.Hash]tcommon.Hash)}
			}
			t.lookupAccount(addr)
		}
	case vm.VOTEWITNESS:
		if err == nil && stackLen >= 4 && scope.Memory != nil && stackData[stackLen-3].Eq(&stackData[stackLen-1]) {
			offset, overflow := stackData[stackLen-4].Uint64WithOverflow()
			count, tooMany := stackData[stackLen-3].Uint64WithOverflow()
			mem := scope.Memory.Data()
			// The witness array begins with its ABI length. The processor
			// never looks up witness accounts for more than 30 votes.
			if overflow || tooMany || count > 30 || offset > uint64(len(mem)) || (count+1)*32 > uint64(len(mem))-offset {
				return
			}
			for i := range count {
				start := offset + 32*(i+1)
				t.lookupAccount(nativeAddress(mem[start : start+32]))
			}
		}
	case vm.SELFDESTRUCT:
		if err != nil {
			return
		}
		t.lookupAccount(scope.Contract.Address)
		t.deleted[scope.Contract.Address] = true
		if stackLen >= 1 {
			b := stackData[stackLen-1].Bytes32()
			var beneficiary tcommon.Address
			beneficiary[0] = tcommon.AddressPrefixMainnet
			copy(beneficiary[1:], b[32-20:])
			t.lookupAccount(beneficiary)
		}
	}
}

func nativeAddress(word []byte) (addr tcommon.Address) {
	addr[0] = tcommon.AddressPrefixMainnet
	copy(addr[1:], word[12:])
	return addr
}

func (t *prestateTracer) CaptureFault(_ uint64, _ vm.OpCode, _, _ uint64, _ *vm.ScopeContext, _ int, _ error) {
}

func (t *prestateTracer) CaptureEnd(_ []byte, _ uint64, err error) {
	t.ended = true
	if !t.diffMode {
		out := make(map[string]*PrestateAccount, len(t.pre))
		for addr, snap := range t.pre {
			if t.created[addr] && !snap.exists {
				continue
			}
			acct := &PrestateAccount{
				Balance: int64Hex(snap.balance),
				Code:    snap.code,
			}
			if len(snap.storage) > 0 {
				acct.Storage = make(map[string]string, len(snap.storage))
				for k, v := range snap.storage {
					if v != (tcommon.Hash{}) {
						acct.Storage[hashHex(k)] = hashHex(v)
					}
				}
				if len(acct.Storage) == 0 {
					acct.Storage = nil
				}
			}
			out[addrHex(addr)] = acct
		}
		t.result = out
		return
	}

	preOut := make(map[string]*PrestateAccount)
	postOut := make(map[string]*PrestateAccount)
	if err != nil {
		// Reverted or failed top-level execution leaves post-state unchanged.
		t.result = PrestateDiffResult{Pre: preOut, Post: postOut}
		return
	}
	for addr, preSnap := range t.pre {
		key := addrHex(addr)
		postExists := false
		var postBal int64
		var postCode string
		if t.reader != nil && addr != (tcommon.Address{}) {
			postExists = t.reader.AccountExists(addr)
			if postExists {
				postBal = t.reader.GetBalance(addr)
				if c := t.reader.GetCode(addr); len(c) > 0 {
					postCode = bytesHex(c)
				}
			}
		}
		if t.deleted[addr] && !postExists {
			if preSnap.exists {
				preAcct := &PrestateAccount{
					Balance: int64Hex(preSnap.balance),
					Code:    preSnap.code,
				}
				if len(preSnap.storage) > 0 {
					preAcct.Storage = make(map[string]string)
					for k, v := range preSnap.storage {
						if v != (tcommon.Hash{}) {
							preAcct.Storage[hashHex(k)] = hashHex(v)
						}
					}
					if len(preAcct.Storage) == 0 {
						preAcct.Storage = nil
					}
				}
				preOut[key] = preAcct
			}
			continue
		}

		preAcct := &PrestateAccount{}
		postAcct := &PrestateAccount{}
		changed := false

		if !preSnap.exists && postExists {
			changed = true
			if postBal != 0 {
				postAcct.Balance = int64Hex(postBal)
			}
			postAcct.Code = postCode
			for k := range preSnap.storage {
				var postVal tcommon.Hash
				if t.reader != nil {
					postVal = t.reader.GetStorageAt(addr, k)
				}
				if postVal != (tcommon.Hash{}) {
					if postAcct.Storage == nil {
						postAcct.Storage = make(map[string]string)
					}
					postAcct.Storage[hashHex(k)] = hashHex(postVal)
				}
			}
			postOut[key] = postAcct
			continue
		}

		if preSnap.balance != postBal {
			changed = true
			preAcct.Balance = int64Hex(preSnap.balance)
			postAcct.Balance = int64Hex(postBal)
		}
		if preSnap.code != postCode {
			changed = true
			preAcct.Code = preSnap.code
			postAcct.Code = postCode
		}
		for k, preVal := range preSnap.storage {
			var postVal tcommon.Hash
			if t.reader != nil {
				postVal = t.reader.GetStorageAt(addr, k)
			}
			if preVal != postVal {
				changed = true
				if preVal != (tcommon.Hash{}) {
					if preAcct.Storage == nil {
						preAcct.Storage = make(map[string]string)
					}
					preAcct.Storage[hashHex(k)] = hashHex(preVal)
				}
				if postVal != (tcommon.Hash{}) {
					if postAcct.Storage == nil {
						postAcct.Storage = make(map[string]string)
					}
					postAcct.Storage[hashHex(k)] = hashHex(postVal)
				}
			}
		}
		if changed {
			preOut[key] = preAcct
			postOut[key] = postAcct
		}
	}
	t.result = PrestateDiffResult{Pre: preOut, Post: postOut}
}

func (t *prestateTracer) GetResult() (interface{}, error) {
	if !t.started || !t.ended {
		return nil, fmt.Errorf("prestateTracer: execution did not complete")
	}
	return t.result, nil
}

func hashHex(h tcommon.Hash) string {
	return "0x" + hex.EncodeToString(h[:])
}

func int64Hex(v int64) string {
	if v < 0 {
		return "-0x" + strconv.FormatUint(uint64(-v), 16)
	}
	return "0x" + strconv.FormatUint(uint64(v), 16)
}
