package rawdb

import (
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
)

const resetScanBatch = 10000

// ResetMutableState removes every replay-derived mutable state namespace while
// preserving immutable chain data (blocks and block-hash indexes). It is used
// by historical sync restart: after the reset, genesis side stores are seeded
// again and canonical blocks are replayed up to the requested height.
func ResetMutableState(db ethdb.KeyValueStore) error { return resetMutableState(db, false) }

// ResetMutableStateKeepingRestoreMarker is the explicitly unpublished live-fork
// replay transport. Its already-synced guard must survive every delete batch.
func ResetMutableStateKeepingRestoreMarker(db ethdb.KeyValueStore) error {
	return resetMutableState(db, true)
}
func resetMutableState(db ethdb.KeyValueStore, keepMarker bool) error {
	if db == nil {
		return errors.New("reset mutable state: nil database")
	}
	syncDB := func() error {
		if syncer, ok := db.(interface{ SyncKeyValue() error }); ok {
			return syncer.SyncKeyValue()
		}
		return nil
	}
	if !keepMarker {
		if err := db.Put(stateCommitmentRestoreMarkerKey, []byte{1}); err != nil {
			return fmt.Errorf("write reset intent marker: %w", err)
		}
		if err := syncDB(); err != nil {
			return fmt.Errorf("sync reset intent marker: %w", err)
		}
	}
	// Delete chaindata HEAD / commitment singletons and fsync BEFORE touching
	// history/ reference graphs so a mid-reset power loss never leaves
	// chaindata/ HEAD pointing at a tip whose history/ changesets were wiped.
	for _, key := range resetMutableSingletons {
		if string(key) == string(stateCommitmentRestoreMarkerKey) {
			continue
		}
		if err := db.Delete(key); err != nil {
			return fmt.Errorf("delete key %q: %w", key, err)
		}
	}
	if err := syncDB(); err != nil {
		return fmt.Errorf("sync singleton reset: %w", err)
	}
	if err := resetMutableHistoryReferences(db); err != nil {
		return err
	}
	for _, prefix := range resetMutablePrefixes {
		if err := deletePrefix(db, prefix); err != nil {
			return fmt.Errorf("delete prefix %q: %w", prefix, err)
		}
	}
	if !keepMarker {
		if err := db.Delete(stateCommitmentRestoreMarkerKey); err != nil {
			return fmt.Errorf("delete reset intent marker: %w", err)
		}
		if err := syncDB(); err != nil {
			return fmt.Errorf("sync clear reset intent marker: %w", err)
		}
	}
	return nil
}

var resetMutablePrefixes = [][]byte{
	blockStateRootPrefix,
	txPrefix,
	txInfoPrefix,
	txInfoBlockPrefix,
	cycleRewardPendingKey,
	accountPrefix,
	witnessPrefix,
	witnessLatestBlockPrefix,
	codePrefix,
	contractPrefix,
	storagePrefix,
	dynPropPrefix,
	delegationPrefix,
	delegationIndexPrefix,
	drAccIdxPagePrefix,
	brokeragePrefix,
	nullifierPrefix,
	noteCommitmentPrefix,
	zkProofPrefix,
	incrMerkleTreePrefix,
	merkleTreeIndexPrefix,
	shieldedRootChangePrefix,
	forkStatsPrefix,
	delegRewardPrefix,
	abiPrefix,
	contractStatePrefix,
	accountAssetPrefix,
	accountTracePrefix,
	stateKVLatestPrefix,
	stateAccountLatestPrefix,
	stateCodePrefix,
	stateStoragePreimagePrefix,
	stageProgressPrefix,
	syncStagedBlockPrefix,
	stateTxRangePrefix,
	stateChangePostingV4Prefix,
	stateChangeOwnerSpansPrefix,
	stateChangeKeyDirectoryPrefix,
	stateHistoryIndexMetaPrefix,
	stateCommitmentDomainPrefix,
	stateKVGenerationPrefix,
	sectionBloomPrefix,
	treeBlockIndexPrefix,
	pbftSignDataPrefix,
	balanceTracePrefix,
	rewardViPrefix,
	taposPrefix,
	drAccIdxPrefix,
	callTraceBlockPrefix,
	callTracePostingPrefix,
	callTraceMetaPrefix,
}

func resetMutableHistoryReferences(db ethdb.KeyValueStore) error {
	batch := db.NewBatch()
	defer func() {
		batch.Reset()
		if closer, ok := batch.(interface{ Close() }); ok {
			closer.Close()
		}
	}()
	for _, prefix := range [][]byte{stateChangeSetPrefix, stateHistorySharedChunkPrefix, stateHistorySharedBucketPrefix} {
		if err := batch.DeleteRange(prefix, prefixUpperBound(prefix)); err != nil {
			return fmt.Errorf("reset mutable history reference graph: %w", err)
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("reset mutable history reference graph: %w", err)
	}
	return nil
}

var resetMutableSingletons = [][]byte{
	stateMuHashCommitmentHeadKey,
	stateCommitmentRestoreMarkerKey,
	stateCommitmentUnwindCleanupKey,
	headBlockKey,
	headSolidBlockKey,
	totalTransactionCountKey,
	genesisStateRootKey,
	witnessScheduleKey,
	shuffledWitnessesKey,
	previousShuffledWitnessesKey,
	genesisWitnessesKey,
	noteCommitmentCountKey,
	latestPbftBlockNumKey,
}

func deletePrefix(db ethdb.KeyValueStore, prefix []byte) error {
	if deleter, ok := db.(ethdb.KeyValueRangeDeleter); ok {
		if err := deleter.DeleteRange(prefix, prefixUpperBound(prefix)); err == nil {
			return nil
		} else if !errors.Is(err, ethdb.ErrTooManyKeys) {
			return err
		}
	}
	return deletePrefixByScan(db, prefix)
}

func deletePrefixByScan(db ethdb.KeyValueStore, prefix []byte) error {
	for {
		it := db.NewIterator(prefix, nil)
		keys := make([][]byte, 0, resetScanBatch)
		for it.Next() {
			keys = append(keys, append([]byte(nil), it.Key()...))
			if len(keys) >= resetScanBatch {
				break
			}
		}
		err := it.Error()
		it.Release()
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return nil
		}
		batch := db.NewBatch()
		for _, key := range keys {
			if err := batch.Delete(key); err != nil {
				batch.Close()
				return err
			}
		}
		if err := batch.Write(); err != nil {
			batch.Close()
			return err
		}
		batch.Close()
		if len(keys) < resetScanBatch {
			return nil
		}
	}
}

func prefixUpperBound(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	limit := append([]byte(nil), prefix...)
	for i := len(limit) - 1; i >= 0; i-- {
		if limit[i] != 0xff {
			limit[i]++
			return limit[:i+1]
		}
	}
	return nil
}
