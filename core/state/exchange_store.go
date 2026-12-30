package state

import (
	"encoding/binary"
	"fmt"
	"sort"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// Phase 3d roots the Bancor exchange store into the reserved system account's
// SystemExchange KV so it rewinds with the full state root, replacing the flat
// `ex-`/`ex2-` rawdb buckets.
//
// java-tron keeps exchanges in two stores that coexist forever once V2 exists:
//
//   - V1 (ExchangeStore, `ex-`): the legacy bucket, keyed by exchange id, whose
//     token ids are the human-readable asset names. Frozen after the
//     AllowSameTokenName fork — no new V1 records are written post-fork, but the
//     historical ones must stay self-describing in every pre-fork root.
//   - V2 (ExchangeV2Store, `ex2-`): the post-fork bucket, identical layout but
//     with numeric token ids. Always written; the only bucket read post-fork.
//
// Both legs are rooted so a state root taken before the fork fully describes the
// exchange set under either bucket (the locked design decision). Within the one
// domain the two legs are disambiguated by a 1-byte discriminator prefixed to
// the 8-byte big-endian exchange id, mirroring the old two-prefix split:
//
//	V1 key: 0x00 || u64-BE(id)
//	V2 key: 0x01 || u64-BE(id)
//
// Values use a versioned, hand-written deterministic encoding. Legacy protobuf
// rows remain readable and are upgraded on their next write.
//
// Enumeration (ListExchanges) cannot prefix-scan the KV trie because its keys
// are Keccak256(domain||key) hashes; instead it walks ids 1..latestExchangeNum,
// exactly as java-tron's RpcApiService.getExchangeList does off
// getLatestExchangeNum. The caller supplies the count from the same rooted
// snapshot it enumerates against.
const (
	exchangeKVDiscriminatorV1 byte = 0x00
	exchangeKVDiscriminatorV2 byte = 0x01
)

// exchangeKVKey is the in-domain logical key: discriminator || u64-BE(id).
func exchangeKVKey(discriminator byte, id int64) []byte {
	k := make([]byte, 1+8)
	k[0] = discriminator
	binary.BigEndian.PutUint64(k[1:], uint64(id))
	return k
}

// readExchange resolves one exchange leg. Missing rows retain the legacy nil
// shape; unreadable or malformed rows poison the StateDB so callers cannot turn
// corruption into a semantic miss.
func (s *StateDB) readExchange(discriminator byte, id int64) *corepb.Exchange {
	ex, ok, err := s.readExchangeStrict(discriminator, id)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read exchange discriminator=%d id=%d", discriminator, id), err)
		return nil
	}
	if !ok {
		return nil
	}
	return ex
}

func (s *StateDB) readExchangeStrict(discriminator byte, id int64) (*corepb.Exchange, bool, error) {
	raw, ok, err := s.systemKVGetForDecoding(kvdomains.SystemExchange, exchangeKVKey(discriminator, id))
	if err != nil || !ok {
		return nil, ok, err
	}
	if len(raw) == 0 {
		return nil, true, fmt.Errorf("decode exchange %d: empty value", id)
	}
	ex, err := decodeExchange(raw)
	if err != nil {
		return nil, true, fmt.Errorf("decode exchange %d: %w", id, err)
	}
	return ex, true, nil
}

// writeExchange stages one exchange leg into the system-KV. The error is non-nil
// only for a codec failure or an unregistered domain (a programmer
// error), since SystemExchange is registered at init.
func (s *StateDB) writeExchange(discriminator byte, ex *corepb.Exchange) error {
	data, err := encodeExchange(ex)
	if err != nil {
		return err
	}
	return s.SystemKVPut(kvdomains.SystemExchange, exchangeKVKey(discriminator, ex.ExchangeId), data)
}

// ReadExchange returns the rooted V1 (legacy) exchange with id, or nil if absent.
func (s *StateDB) ReadExchange(id int64) *corepb.Exchange {
	return s.readExchange(exchangeKVDiscriminatorV1, id)
}

// ReadExchangeStrict returns the rooted V1 exchange with id and surfaces
// storage/corruption errors. Missing rows return (nil, false, nil).
func (s *StateDB) ReadExchangeStrict(id int64) (*corepb.Exchange, bool, error) {
	return s.readExchangeStrict(exchangeKVDiscriminatorV1, id)
}

// ReadExchangeV2 returns the rooted V2 exchange with id, or nil if absent.
func (s *StateDB) ReadExchangeV2(id int64) *corepb.Exchange {
	return s.readExchange(exchangeKVDiscriminatorV2, id)
}

// ReadExchangeV2Strict returns the rooted V2 exchange with id and surfaces
// storage/corruption errors. Missing rows return (nil, false, nil).
func (s *StateDB) ReadExchangeV2Strict(id int64) (*corepb.Exchange, bool, error) {
	return s.readExchangeStrict(exchangeKVDiscriminatorV2, id)
}

func (r *PersistentHistoryReader) readExchangeAt(discriminator byte, id int64, blockNum uint64) (*corepb.Exchange, error) {
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemExchange, exchangeKVKey(discriminator, id), blockNum)
	if err != nil || !ok {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("decode exchange %d at block %d: empty value", id, blockNum)
	}
	ex, err := decodeExchange(raw)
	if err != nil {
		return nil, fmt.Errorf("decode exchange %d at block %d: %w", id, blockNum, err)
	}
	return ex, nil
}

// ExchangeAt reconstructs a rooted V1 exchange at the end of blockNum.
func (r *PersistentHistoryReader) ExchangeAt(id int64, blockNum uint64) (*corepb.Exchange, error) {
	return r.readExchangeAt(exchangeKVDiscriminatorV1, id, blockNum)
}

// ExchangeV2At reconstructs a rooted V2 exchange at the end of blockNum.
func (r *PersistentHistoryReader) ExchangeV2At(id int64, blockNum uint64) (*corepb.Exchange, error) {
	return r.readExchangeAt(exchangeKVDiscriminatorV2, id, blockNum)
}

// WriteExchange stages the V1 (legacy) exchange keyed by its ExchangeId.
func (s *StateDB) WriteExchange(ex *corepb.Exchange) error {
	return s.writeExchange(exchangeKVDiscriminatorV1, ex)
}

// WriteExchangeV2 stages the V2 exchange keyed by its ExchangeId.
func (s *StateDB) WriteExchangeV2(ex *corepb.Exchange) error {
	return s.writeExchange(exchangeKVDiscriminatorV2, ex)
}

// DeleteExchange stages a tombstone for the V1 (legacy) exchange with id.
func (s *StateDB) DeleteExchange(id int64) error {
	return s.SystemKVDelete(kvdomains.SystemExchange, exchangeKVKey(exchangeKVDiscriminatorV1, id))
}

// DeleteExchangeV2 stages a tombstone for the V2 exchange with id.
func (s *StateDB) DeleteExchangeV2(id int64) error {
	return s.SystemKVDelete(kvdomains.SystemExchange, exchangeKVKey(exchangeKVDiscriminatorV2, id))
}

// ListExchanges enumerates the V1 (legacy) bucket over ids 1..latestID,
// skipping any id with no stored record. latestID is the caller's
// latest_exchange_num read from the same rooted snapshot.
func (s *StateDB) ListExchanges(latestID int64) []*corepb.Exchange {
	return s.listExchanges(exchangeKVDiscriminatorV1, latestID)
}

// ListExchangesStrict enumerates the V1 bucket over ids 1..latestID and
// surfaces storage/corruption errors instead of silently skipping bad rows.
func (s *StateDB) ListExchangesStrict(latestID int64) ([]*corepb.Exchange, error) {
	return s.listExchangesRangeStrict(exchangeKVDiscriminatorV1, 1, latestID)
}

// ListExchangesRangeStrict enumerates the V1 bucket over the inclusive numeric
// ID interval [startID, endID], skipping missing IDs and surfacing decode errors.
func (s *StateDB) ListExchangesRangeStrict(startID, endID int64) ([]*corepb.Exchange, error) {
	return s.listExchangesRangeStrict(exchangeKVDiscriminatorV1, startID, endID)
}

// ListExchangesV2 enumerates the V2 bucket over ids 1..latestID.
func (s *StateDB) ListExchangesV2(latestID int64) []*corepb.Exchange {
	return s.listExchanges(exchangeKVDiscriminatorV2, latestID)
}

// ListExchangesV2Strict enumerates the V2 bucket over ids 1..latestID and
// surfaces storage/corruption errors instead of silently skipping bad rows.
func (s *StateDB) ListExchangesV2Strict(latestID int64) ([]*corepb.Exchange, error) {
	return s.listExchangesRangeStrict(exchangeKVDiscriminatorV2, 1, latestID)
}

// ListExchangesV2RangeStrict enumerates the V2 bucket over the inclusive
// numeric ID interval [startID, endID], skipping missing IDs and surfacing
// decode errors.
func (s *StateDB) ListExchangesV2RangeStrict(startID, endID int64) ([]*corepb.Exchange, error) {
	return s.listExchangesRangeStrict(exchangeKVDiscriminatorV2, startID, endID)
}

// ListExchangesAt enumerates the V1 bucket over ids 1..latestID at blockNum.
func (r *PersistentHistoryReader) ListExchangesAt(latestID int64, blockNum uint64) ([]*corepb.Exchange, error) {
	return r.listExchangesRangeAt(exchangeKVDiscriminatorV1, 1, latestID, 0, blockNum)
}

// ListExchangesV2At enumerates the V2 bucket over ids 1..latestID at blockNum.
func (r *PersistentHistoryReader) ListExchangesV2At(latestID int64, blockNum uint64) ([]*corepb.Exchange, error) {
	return r.listExchangesRangeAt(exchangeKVDiscriminatorV2, 1, latestID, 0, blockNum)
}

// ListExchangesRangeAt batch-reads the V1 bucket over the inclusive numeric ID
// interval [startID, endID] at blockNum, skipping missing IDs.
func (r *PersistentHistoryReader) ListExchangesRangeAt(startID, endID int64, blockNum uint64) ([]*corepb.Exchange, error) {
	return r.listExchangesRangeAt(exchangeKVDiscriminatorV1, startID, endID, 0, blockNum)
}

// ListExchangesV2RangeAt batch-reads the V2 bucket over the inclusive numeric
// ID interval [startID, endID] at blockNum, skipping missing IDs.
func (r *PersistentHistoryReader) ListExchangesV2RangeAt(startID, endID int64, blockNum uint64) ([]*corepb.Exchange, error) {
	return r.listExchangesRangeAt(exchangeKVDiscriminatorV2, startID, endID, 0, blockNum)
}

// ListExchangesUpToAt enumerates the V1 bucket over ids 1..latestID at blockNum
// in bounded batches, stopping once maxCollect (>0) live exchanges are decoded.
func (r *PersistentHistoryReader) ListExchangesUpToAt(latestID int64, maxCollect int, blockNum uint64) ([]*corepb.Exchange, error) {
	return r.listExchangesRangeAt(exchangeKVDiscriminatorV1, 1, latestID, maxCollect, blockNum)
}

// ListExchangesV2UpToAt enumerates the V2 bucket over ids 1..latestID at
// blockNum in bounded batches, stopping once maxCollect (>0) live exchanges are
// decoded.
func (r *PersistentHistoryReader) ListExchangesV2UpToAt(latestID int64, maxCollect int, blockNum uint64) ([]*corepb.Exchange, error) {
	return r.listExchangesRangeAt(exchangeKVDiscriminatorV2, 1, latestID, maxCollect, blockNum)
}

func (s *StateDB) listExchanges(discriminator byte, latestID int64) []*corepb.Exchange {
	var out []*corepb.Exchange
	for id := range inclusiveIDs(1, latestID) {
		if ex := s.readExchange(discriminator, id); ex != nil {
			out = append(out, ex)
		}
	}
	return out
}

func (s *StateDB) listExchangesRangeStrict(discriminator byte, startID, endID int64) ([]*corepb.Exchange, error) {
	if startID <= 0 {
		startID = 1
	}
	if endID < startID {
		return nil, nil
	}
	var out []*corepb.Exchange
	for chunkStart := startID; ; {
		var chunkEnd int64
		if endID-chunkStart < historyKVBatchChunkSize-1 {
			chunkEnd = endID
		} else {
			chunkEnd = chunkStart + historyKVBatchChunkSize - 1
		}
		chunkLen := int(chunkEnd - chunkStart + 1)
		keys := make([][]byte, chunkLen)
		for i := 0; i < chunkLen; i++ {
			keys[i] = exchangeKVKey(discriminator, chunkStart+int64(i))
		}
		prevErr := s.Error()
		values, err := s.SystemKVGetBatch(kvdomains.SystemExchange, keys)
		if err != nil {
			return nil, err
		}
		if prevErr == nil {
			if stateErr := s.Error(); stateErr != nil {
				return nil, stateErr
			}
		}
		for i, key := range keys {
			raw, ok := values[string(key)]
			if !ok {
				continue
			}
			id := chunkStart + int64(i)
			if len(raw) == 0 {
				return nil, fmt.Errorf("decode exchange %d: empty value", id)
			}
			ex, err := decodeExchange(raw)
			if err != nil {
				return nil, fmt.Errorf("decode exchange %d: %w", id, err)
			}
			out = append(out, ex)
		}
		if chunkEnd == endID {
			break
		}
		chunkStart = chunkEnd + 1
	}
	return out, nil
}

func (r *PersistentHistoryReader) listExchangesRangeAt(discriminator byte, startID, endID int64, maxCollect int, blockNum uint64) ([]*corepb.Exchange, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	if startID <= 0 {
		startID = 1
	}
	if endID < startID {
		return nil, nil
	}
	var out []*corepb.Exchange
	for chunkStart := startID; chunkStart <= endID; {
		if err := r.contextError(); err != nil {
			return nil, err
		}
		var chunkEnd int64
		if endID-chunkStart < historyKVBatchChunkSize-1 {
			chunkEnd = endID
		} else {
			chunkEnd = chunkStart + historyKVBatchChunkSize - 1
		}
		count := int(chunkEnd - chunkStart + 1)
		keys := make([][]byte, count)
		for i := 0; i < count; i++ {
			keys[i] = exchangeKVKey(discriminator, chunkStart+int64(i))
		}
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemExchange, keys, blockNum)
		if err != nil {
			return nil, err
		}
		for i := 0; i < count; i++ {
			id := chunkStart + int64(i)
			raw, ok := vals[string(keys[i])]
			if !ok {
				continue
			}
			if len(raw) == 0 {
				return nil, fmt.Errorf("decode exchange %d at block %d: empty value", id, blockNum)
			}
			ex, err := decodeExchange(raw)
			if err != nil {
				return nil, fmt.Errorf("decode exchange %d at block %d: %w", id, blockNum, err)
			}
			if ex != nil {
				out = append(out, ex)
				if maxCollect > 0 && len(out) >= maxCollect {
					return out, nil
				}
			}
		}
		if chunkEnd == endID {
			break
		}
		chunkStart = chunkEnd + 1
	}
	return out, nil
}

func SortExchangesByCreateTimeDesc(rows []*corepb.Exchange) {
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].GetCreateTime() > rows[j].GetCreateTime() })
}

func (s *StateDB) ListExchangesJavaOrderStrict(latestID int64) ([]*corepb.Exchange, error) {
	rows, err := s.ListExchangesStrict(latestID)
	SortExchangesByCreateTimeDesc(rows)
	return rows, err
}

func (r *PersistentHistoryReader) ListExchangesJavaOrderAt(latestID int64, blockNum uint64) ([]*corepb.Exchange, error) {
	rows, err := r.ListExchangesAt(latestID, blockNum)
	SortExchangesByCreateTimeDesc(rows)
	return rows, err
}

func (s *StateDB) ListExchangesV2JavaOrderStrict(latestID int64) ([]*corepb.Exchange, error) {
	rows, err := s.ListExchangesV2Strict(latestID)
	SortExchangesByCreateTimeDesc(rows)
	return rows, err
}

func (r *PersistentHistoryReader) ListExchangesV2JavaOrderAt(latestID int64, blockNum uint64) ([]*corepb.Exchange, error) {
	rows, err := r.ListExchangesV2At(latestID, blockNum)
	SortExchangesByCreateTimeDesc(rows)
	return rows, err
}
