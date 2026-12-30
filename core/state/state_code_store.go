package state

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// StateCodeCorruptError reports bytecode that does not match its content hash.
type StateCodeCorruptError struct {
	Hash, Actual tcommon.Hash
	detail       string
}

func (e *StateCodeCorruptError) Error() string {
	if e.detail != "" {
		return e.detail
	}
	return fmt.Sprintf("state code hash mismatch codeHash=%s", e.Hash.Hex())
}

type stateCodeReader interface {
	// ReadStateCode returns immutable bytecode that remains valid after return.
	// The caller may retain the slice but must not mutate it.
	ReadStateCode(hash tcommon.Hash) []byte
}

type stateCodeStrictReader interface {
	ReadStateCodeStrict(hash tcommon.Hash) ([]byte, bool, error)
}

type stateCodeWriter interface {
	WriteStateCode(hash tcommon.Hash, code []byte) error
}

type stateCodeStore interface {
	stateCodeReader
	stateCodeWriter
}

type rawDBStateCodeStore struct {
	reader ethdb.KeyValueReader
	writer ethdb.KeyValueWriter
}

func newRawDBStateCodeStore(db ethdb.Database) stateCodeStore {
	return rawDBStateCodeStore{reader: db, writer: db}
}

func newDefaultStateCodeStore(db *Database) stateCodeStore {
	if db == nil {
		return nil
	}
	return newRawDBStateCodeStore(db.DiskDB())
}

func (s rawDBStateCodeStore) ReadStateCode(hash tcommon.Hash) []byte {
	if s.reader == nil {
		return nil
	}
	return rawdb.ReadStateCodeImmutable(s.reader, hash)
}

func (s rawDBStateCodeStore) ReadStateCodeStrict(hash tcommon.Hash) ([]byte, bool, error) {
	if s.reader == nil {
		return nil, false, nil
	}
	return rawdb.ReadStateCodeStrict(s.reader, hash)
}

type baseReadCacheKeyInvalidator interface {
	InvalidateBaseReadCacheKey(key []byte)
}

func (s rawDBStateCodeStore) WriteStateCode(hash tcommon.Hash, code []byte) error {
	if s.writer == nil {
		return errors.New("state code store: nil writer")
	}
	if err := rawdb.WriteStateCode(s.writer, hash, code); err != nil {
		return err
	}
	// Direct durable code writes bypass blockbuffer layers while reads may route
	// through blockbuffer's bounded baseReadCache. Invalidate any cached miss
	// entry for this content hash so subsequent reads see the new bytecode.
	if inv, ok := s.reader.(baseReadCacheKeyInvalidator); ok && hash != (tcommon.Hash{}) && len(code) > 0 {
		inv.InvalidateBaseReadCacheKey(rawdb.StateCodeKey(hash))
	}
	return nil
}

func (s *StateDB) getStateCodeStore() stateCodeStore {
	if s == nil {
		return nil
	}
	if s.codeStore != nil {
		return s.codeStore
	}
	if s.db == nil {
		return nil
	}
	return newRawDBStateCodeStore(s.db.DiskDB())
}

// SetStateCodeReader routes immutable content-addressed bytecode reads through
// reader while preserving the durable code writer. Block application supplies
// its generation-safe blockbuffer here so repeated contract calls can use the
// same bounded two-hit base-read cache as flat latest state. Code bytes remain
// immutable and lifetime-stable at the stateCodeReader boundary.
func (s *StateDB) SetStateCodeReader(reader ethdb.KeyValueReader) {
	if s == nil || reader == nil {
		return
	}
	current, ok := s.getStateCodeStore().(rawDBStateCodeStore)
	if !ok {
		// Explicit typed-store overrides own both sides of their contract.
		return
	}
	current.reader = reader
	s.codeStore = current
}

func (s *StateDB) readStateCode(hash tcommon.Hash) []byte {
	return s.readStateCodeWithContext(hash, stateCodeDiagnosticContext{state: s, source: "cache_admission_hot"})
}

func (s *StateDB) readStateCodeWithContext(hash tcommon.Hash, diagnostic stateCodeDiagnosticContext) []byte {
	store := s.getStateCodeStore()
	if store == nil {
		return nil
	}
	if code, ok := s.cachedStateCode(hash, store); ok {
		return code
	}
	code := store.ReadStateCode(hash)
	if len(code) == 0 {
		return nil
	}
	// Admission can also fail for valid code (disabled, full or bypassed
	// cache). Verify those bytes independently before returning an owned copy.
	if !s.admitStateCode(hash, code, store, diagnostic) {
		if actual := tcommon.Keccak256(code); actual != hash {
			s.recordStateError("read state code", &StateCodeCorruptError{Hash: hash, Actual: actual})
			return nil
		}
	}
	return bytes.Clone(code)
}

func (s *StateDB) readStateCodeStrict(hash tcommon.Hash) ([]byte, bool, error) {
	return s.readStateCodeStrictWithContext(hash, stateCodeDiagnosticContext{state: s, source: "strict_hot"})
}

func (s *StateDB) readStateCodeStrictWithContext(hash tcommon.Hash, diagnostic stateCodeDiagnosticContext) ([]byte, bool, error) {
	store := s.getStateCodeStore()
	if store == nil {
		return nil, false, nil
	}
	if code, ok := s.cachedStateCode(hash, store); ok {
		stateCodeStrictSharedCacheHitCounter.Inc(1)
		return code, true, nil
	}
	if strict, ok := store.(stateCodeStrictReader); ok {
		code, found, err := strict.ReadStateCodeStrict(hash)
		if err == nil && found {
			if actual := tcommon.Keccak256(code); actual != hash {
				stateCodeCacheRejectCounter.Inc(1)
				diagnostic.report(hash, actual, len(code))
				return nil, false, &StateCodeCorruptError{Hash: hash, Actual: actual}
			}
			stateCodeStrictHotHitCounter.Inc(1)
			s.admitVerifiedStateCode(hash, code, store)
			if _, owned := store.(rawDBStateCodeStore); !owned {
				code = bytes.Clone(code)
			}
		} else if err == nil {
			stateCodeStrictHotMissCounter.Inc(1)
		}
		return code, found, err
	}
	code := store.ReadStateCode(hash)
	if len(code) == 0 {
		stateCodeStrictHotMissCounter.Inc(1)
		return nil, false, nil
	}
	if actual := tcommon.Keccak256(code); actual != hash {
		stateCodeCacheRejectCounter.Inc(1)
		diagnostic.report(hash, actual, len(code))
		return nil, false, &StateCodeCorruptError{Hash: hash, Actual: actual}
	}
	stateCodeStrictHotHitCounter.Inc(1)
	s.admitVerifiedStateCode(hash, code, store)
	return bytes.Clone(code), true, nil
}

func (s *StateDB) writeStateCode(hash tcommon.Hash, code []byte) error {
	store := s.getStateCodeStore()
	if store == nil {
		return errors.New("state code store: nil store")
	}
	return store.WriteStateCode(hash, code)
}

func (s *StateDB) cachedStateCode(hash tcommon.Hash, store stateCodeStore) ([]byte, bool) {
	if s == nil || s.db == nil || s.db.codeCache == nil {
		return nil, false
	}
	// Typed store overrides may represent a different logical database. Only
	// raw stores wired to this Database (including blockbuffer reader overrides)
	// participate in its cache.
	if _, ok := store.(rawDBStateCodeStore); !ok {
		return nil, false
	}
	return s.db.codeCache.get(hash)
}

func (s *StateDB) matchesCachedStateCode(hash tcommon.Hash, code []byte) bool {
	if s == nil || s.db == nil || s.db.codeCache == nil {
		return false
	}
	if _, ok := s.getStateCodeStore().(rawDBStateCodeStore); !ok {
		return false
	}
	return s.db.codeCache.matches(hash, code)
}

func (s *StateDB) cachedStateCodeReadOnly(hash tcommon.Hash, store stateCodeStore) ([]byte, bool) {
	if s == nil || s.db == nil || s.db.codeCache == nil {
		return nil, false
	}
	if _, ok := store.(rawDBStateCodeStore); !ok {
		return nil, false
	}
	return s.db.codeCache.getReadOnly(hash)
}

func (s *StateDB) admitStateCode(hash tcommon.Hash, code []byte, store stateCodeStore, diagnostic stateCodeDiagnosticContext) bool {
	if s == nil || s.db == nil || s.db.codeCache == nil {
		return false
	}
	if _, ok := store.(rawDBStateCodeStore); !ok {
		return false
	}
	return s.db.codeCache.admitWithContext(hash, code, diagnostic)
}

func (s *StateDB) admitVerifiedStateCode(hash tcommon.Hash, code []byte, store stateCodeStore) bool {
	if s == nil || s.db == nil || s.db.codeCache == nil {
		return false
	}
	if _, ok := store.(rawDBStateCodeStore); !ok {
		return false
	}
	return s.db.codeCache.admitVerified(hash, code)
}
