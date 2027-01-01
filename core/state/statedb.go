package state

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
	"unsafe"

	ethcommon "github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

var (
	ErrInsufficientBalance = errors.New("insufficient balance")

	singlePassAccountHashSeed = maphash.MakeSeed()

	stateObjectCachePreviousReuseCounter = metrics.NewRegisteredCounter("state/account_cache/reuse/previous", nil)
	stateObjectCacheOlderReuseCounter    = metrics.NewRegisteredCounter("state/account_cache/reuse/older", nil)
	stateObjectCacheOldestReuseCounter   = metrics.NewRegisteredCounter("state/account_cache/reuse/oldest", nil)
	stateObjectCacheAncientReuseCounter  = metrics.NewRegisteredCounter("state/account_cache/reuse/ancient", nil)
	stateObjectCacheCleanPromoteCounter  = metrics.NewRegisteredCounter("state/account_cache/clean_promote_hits", nil)
	stateObjectCacheHydrationCounter     = metrics.NewRegisteredCounter("state/account_cache/hydrations", nil)
	stateObjectCacheEvictionCounter      = metrics.NewRegisteredCounter("state/account_cache/evictions", nil)
	stateExecutionCopySourceCounter      = metrics.NewRegisteredCounter("state/copy/execution/source_objects", nil)
	stateExecutionCopyDirtyCounter       = metrics.NewRegisteredCounter("state/copy/execution/dirty_objects", nil)
	stateExecutionCopyCachedCodeCounter  = metrics.NewRegisteredCounter("state/copy/execution/cached_code_objects", nil)
	stateExecutionCopyOmittedCounter     = metrics.NewRegisteredCounter("state/copy/execution/omitted_clean_objects", nil)
)

// maxStateObjectCachedStorageSlots bounds the cross-block SLOAD cache of one
// repeatedly used contract. Large token contracts touch an effectively
// unbounded stream of mapping slots during a historical sync; retaining all of
// them made one hot stateObject pin hundreds of MiB even after older account
// objects were evicted. Slots remain fully cached within a block. At the
// successful commit boundary an oversized clean map is discarded and later
// reads reload through the bounded blockbuffer base-read cache.
const maxStateObjectCachedStorageSlots = 4096

// StateDB manages in-memory account state with Erigon-style flat latest-domain
// commits backed by a CommitmentDomain root.
type StateDB struct {
	db *Database
	// dbErr is the first durable-state read/decode failure observed by this
	// execution view. Getters whose public signatures cannot return an error must
	// never turn corruption into a semantic miss: they record it here, and the
	// transaction/commit boundaries fail closed before publishing mutations.
	dbErr error

	stateObjects map[tcommon.Address]*stateObject
	witnesses    map[tcommon.Address]*types.Witness

	// Test-observable counter for physical-storage conflict lookups.
	optConflictSlotVisits uint64
	// Copy-carried immutable effective published synthetic-owner, KV-generation,
	// live-owner, and physical KV/storage-slot baselines preserved across Copy /
	// CopyBlockExecutionBase (including nested copies and gen-0 synthetic
	// owners) independently of the copied journal and history writer (R13-P1-01,
	// R15-P1-01, R15-P2-01, R15-P3-02, R16-P1-01..03).
	copiedPublished *copiedPublishedState
	// Test-observable linear-work counter for snapshotCopiedPublishedState (R16-P3-03).
	copiedPublishedSnapshotWork uint64
	// Monotonic capture epoch retained across capture resets and commits so
	// stale DomainChangeStage handles can never reactivate (R15-P2-05).
	captureEpoch uint64
	// Authoritative rollback-invalidation, pending-reconstruction, and
	// unpublished-stage boundaries persisted on StateDB so implicit capture
	// reinitialization, nil-writer resets, Copy(), or Commit cannot silently
	// drop surviving work (R16-P2-02, R17-P2-02, R17-P2-03, R17-P2-04).
	domainCaptureRevertedPastAccepted            bool
	domainCaptureRevertedAcceptedMark            int
	domainCaptureRevertedToMark                  int
	domainCaptureReconstructPending              bool
	domainCaptureReconstructStartMark            int
	domainCaptureHasUnpublishedStage             bool
	domainCaptureUnpublishedStageStartMark       int
	domainCaptureUnpublishedStageEpoch           uint64
	domainCaptureActiveStage                     *DomainChangeStage
	domainCaptureActiveStageRev                  uint64
	domainCaptureSinglePassActive                bool
	domainCapturePendingPackedTransfer           bool
	domainPublishCheckpoint                      domainCapturePublishCheckpoint
	domainCaptureStaleFast                       map[uint64]map[kvWriterFastKey]stalePublishedWriterInfo
	domainCaptureStaleFallback                   map[uint64][]stalePublishedWriterInfo
	domainCaptureStaleWorkVisits                 uint64
	domainCapturePublishedNoJournal              bool
	domainCaptureAdoptedCopiedPrefix             bool
	hasDisabledCaptureUnreplayableMark           bool
	disabledCaptureUnreplayableMark              int
	disabledCaptureUnreplayableNoJournal         bool
	copiedUnpublishedJournal                     []journalChange
	copiedUnpublishedNoJournalAccounts           []accountFinalDomainTouch
	copiedUnpublishedNoJournalKVs                []kvFinalDomainTouch
	copiedUnpublishedUnreplayable                bool
	copiedFromTemporalCapture                    bool
	copiedHasUnpublishedStage                    bool
	domainStageRetainedCopiedUnpublishedJournal  []journalChange
	domainStageRetainedCopiedUnpublishedAccounts []accountFinalDomainTouch
	domainStageRetainedCopiedUnpublishedKVs      []kvFinalDomainTouch
	noJournalRevertVisits                        uint64

	// Small encoded logical keys are borrowed only for the duration of a
	// synchronous account-KV lookup/write. Keeping their backing arrays on the
	// execution-confined StateDB avoids one tiny heap object per TRC10, asset ID,
	// vote index, or frozen-row access. Writers own composite keys before return.
	trc10TokenKeyScratch     [20]byte
	assetIDKeyScratch        [9]byte
	assetBytesKeyScratch     [33]byte
	assetBandwidthKeyScratch [33]byte
	accountUint32KeyScratch  [4]byte
	votesKeyScratch          [40]byte
	votesCountScratch        [8]byte
	// Witness capsule keys are address-dependent but the witness set is tiny and
	// stable across a replay range. Cache one immutable fixed key per observed
	// witness so repeated lookups do not allocate a 23-byte temporary that
	// escapes through the generic account-KV reader interface.
	witnessCapsuleKeys map[tcommon.Address]*[rawdb.WitnessCapsuleStateKeyLength]byte
	// Account-local native rows normally fit in 64 bytes. Writers encode into
	// this execution-confined buffer before SetAccountKV copies the bytes into
	// its block arena, avoiding one short-lived allocation per hot row.
	accountRowMarshalScratch [64]byte
	// Standard cycle reward keys are at most 46 bytes (dl- + cycle +
	// separators + a 21-byte address + account-vote). The public APIs still
	// accept arbitrary address slices; append grows beyond this scratch when
	// necessary without changing key bytes.
	delegRewardKeyScratch [64]byte
	// Physical TVM legacy storage keys/values and V2 delegation/index keys are
	// borrowed synchronously across interface calls; keeping them on StateDB
	// prevents stack arrays from escaping to the heap.
	storageRowKeyScratch    [tcommon.HashLength]byte
	storageOptRowKeyScratch [OptimizedStorageRowKeyLength]byte
	storageRowValScratch    [tcommon.HashLength]byte
	kvDecodeScratch         [tcommon.HashLength]byte
	delegKeyScratch         [64]byte
	delegValScratch         [384]byte

	// lastStateObject is a single-entry lookup cache for the account map. TVM
	// execution commonly performs long runs of SLOAD/SSTORE and account queries
	// against the current contract, all of which otherwise hash the same address
	// in stateObjects. StateDB is execution-goroutine confined, so no locking is
	// needed. RevertToSnapshot clears the cache because journal replay may delete
	// or replace the mapped object.
	lastStateObject *stateObject
	// touchedStateObjects contains each account first accessed in the current
	// block. The four retained-state slices are the preceding four successful
	// blocks' working sets. At commit the five slices rotate and
	// clean accounts not reused for four complete blocks are evicted. This small
	// generational window captures common alternating-block account reuse without
	// letting a range-reused StateDB retain every account it has ever read. Slice
	// backing alternates in steady state, so rotation itself does not allocate.
	touchedStateObjects          []tcommon.Address
	touchedStateObjectPtrs       []*stateObject
	retainedStateObjects         []tcommon.Address
	olderRetainedStateObjects    []tcommon.Address
	oldestRetainedStateObjects   []tcommon.Address
	ancientRetainedStateObjects  []tcommon.Address
	stateObjectWorkingGeneration uint64

	// Storage-read counters are execution-goroutine confined and flushed to
	// registered metrics once per successful commit. oversizedStorageSamples is
	// a bounded exact probe of whether slots discarded from >4096-entry caches
	// are read again in the next four blocks; it is diagnostic-only state and is
	// intentionally excluded from Copy and consensus serialization.
	storageObservability    storageObservabilityBatch
	oversizedStorageSamples map[tcommon.Address]*oversizedStorageSample

	// loadedAccountProtoObjects tracks objects whose original flat-envelope
	// AccountProto is retained for a possible same-block journal pre-image.
	// Successful commit releases bytes that were never consumed by a mutation,
	// keeping this optimization bounded to one block without scanning the whole
	// range-accumulated stateObjects map.
	loadedAccountProtoObjects []*stateObject

	// dirtyWitnesses tracks addresses whose VoteCount or URL changed in
	// the current block. FlushWitnesses iterates this set instead of the
	// full witnesses map so no-op blocks (the common case — no VoteWitness
	// or WitnessUpdate tx) skip witness persistence entirely.
	//
	// Population: every mutator that changes VoteCount or URL marks dirty
	// (PutWitness, SetWitnessURL, AddWitnessVoteCount). Preload via
	// GetWitness / LoadWitness does NOT mark dirty — it just hydrates the
	// in-memory cache.
	//
	// Each witness change restores the preceding dirty mark on rollback,
	// so rebinding a clean witness never carries a reverted edit forward.
	dirtyWitnesses map[tcommon.Address]struct{}

	// standbyWitnessVersion changes only when the membership or vote weights
	// used by the top-127 standby reward calculation change. It is deliberately
	// monotonic across journal reverts: a false-positive cache rebuild is safe,
	// while reusing a set after a reverted speculative mutation is not worth the
	// bookkeeping risk. Production/missed counters and URL-only updates do not
	// affect standby ranking and therefore leave this version unchanged.
	standbyWitnessVersion uint64

	// txFinalizeDirty tracks addresses whose contract storage was written
	// (SetState) or which were self-destructed since the last
	// FinalizeTransaction. FinalizeTransaction iterates this set instead of the
	// full stateObjects map to flip zero-valued storage rows non-existent and
	// delete self-destructed accounts at the transaction boundary.
	//
	// Completeness: a zero-valued slot that needs a present→absent transition can
	// only come from SetState. GetStateWithExist may cache a durable miss as an
	// already-absent clean slot, but it never enters dirtyStorage and needs no
	// transaction-finalization work. Thus every object the old full scan would
	// have changed is in this set. Self-destructs are the only other thing the
	// scan acted on, and SelfDestruct populates the set too.
	//
	// Stale entries (left by a reverted write/self-destruct) are harmless:
	// FinalizeTransaction re-resolves the live object by address via
	// stateObjects, and the v==0 / (selfDestructed && !deleted) guards no-op on
	// a reverted object. It is therefore deliberately NOT cleared by
	// RevertToSnapshot. It IS cleared at the end of
	// every FinalizeTransaction (per-transaction scope).
	txFinalizeDirty           map[tcommon.Address]struct{}
	txZeroStorageSlots        []txZeroStorageSlot
	storageOverlayEpoch       uint64
	storageTxEpoch            uint64
	txFinalizeEpoch           uint64
	needStorageOptReconcile   bool
	needContractMetaReconcile bool

	// dirtyObjects tracks the addresses of every stateObject marked dirty since
	// the last commit. dirtyAccountCommitPlans iterates this set instead of
	// scanning the whole stateObjects map (which, on the reused-StateDB sync
	// path, accumulates the entire range's mostly read-only working set).
	//
	// Population: markDirty records s.address through the stateObject's dirtySet
	// back-pointer (set when an object enters the cache via getStateObject), and
	// GetOrCreateAccount records the born-dirty address it creates. Every forward
	// mutator obtains its object via getStateObject / GetOrCreateAccount before
	// calling markDirty, so the back-pointer is always set first; the set is thus
	// a complete superset of {addr : stateObjects[addr].dirty}.
	//
	// Revert: an object re-dirtied during RevertToSnapshot (journal replay) is
	// already in the set from the forward mutation that journaled it, and an
	// address stays in the set until the next commit clears it, so the set is
	// never cleared by RevertToSnapshot. Stale entries
	// (a created-then-reverted address, or one re-dirtied to its original value)
	// are harmless: dirtyAccountCommitPlans re-resolves the live object by
	// address and the obj == nil / !obj.dirty guards skip it.
	//
	// Lifecycle is PER-BLOCK: cleared once after the finalizeAccountCommitPlan
	// loop. dirtyAccountCommitPlans and the finalize loop both run on the
	// committing goroutine (the deferred-fold worker only folds captured data and
	// never touches stateObjects/dirtyObjects), so there is no exec/worker race.
	dirtyObjects map[tcommon.Address]struct{}
	// dirtyContractMeta is the per-block superset of addresses whose
	// contractMetaDirty was set (new accounts, SetContract, DeleteAccount).
	// Cleared alongside dirtyObjects after commit finalization so
	// stageFinalContractABIHistory only inspects accounts with metadata intent.
	dirtyContractMeta map[tcommon.Address]struct{}
	// systemRewardCycleDataDirty records in O(1) whether this uncommitted block
	// has mutated any cycle reward/vote/VI key under SystemAccountAddress's
	// SystemReward domain, replacing O(len(kvDirty)) scans on every reward lookup.
	systemRewardCycleDataDirty bool

	// accountCommitPlans owns the address ordering, stable plan records, and
	// pointer view used by one block's commit planning. The sync path reuses one
	// StateDB across a range, so retaining bounded capacity here removes three
	// otherwise per-block allocations. The storage composite-key arena is
	// intentionally excluded: successful commits may transfer borrowed key bytes
	// into the unsolidified blockbuffer, so those bytes must remain immutable.
	accountCommitPlans accountCommitPlanWorkspace

	// kvEntryArena owns immutable value/pre-image chunks for the current block's
	// account-KV dirty overlay. Successful commit drops only the arena's current
	// reference: slices transferred to blockbuffer retain their backing arrays.
	// Failed commits deliberately keep the arena intact with the dirty entries.
	kvEntryArena kvEntryArena
	// journalLatestArena slabs account-latest pre-images recorded for temporal
	// history capture across a block, reset alongside the journal at commit.
	journalLatestArena kvEntryArena

	journal   *journal
	snapshots []int // journal length at each snapshot

	balanceTrace *balanceTraceRecorder
	// balanceTraceSnapshots mirrors snapshots so balance-history capture rolls
	// back with failed TVM calls and transactions.
	balanceTraceSnapshots []balanceTraceSnapshot
	// accountJournalPos remembers the most recent full or scalar Account journal
	// entry for each address. Account journal helpers use it to coalesce writes
	// within one snapshot/history interval. Positions are validated against the
	// live journal before reuse, so entries truncated by RevertToSnapshot cannot
	// become false hits after the slice grows again.
	accountJournalPos map[tcommon.Address]int

	// transientStorage holds EIP-1153 (Cancun) TLOAD/TSTORE slots for the
	// current transaction, keyed by (contract address, slot) — the same
	// namespacing persistent storage uses. Writes are journaled
	// (transientStorageChange) so RevertToSnapshot rolls them back with the
	// enclosing call frame, mirroring java-tron's per-frame child
	// RepositoryImpl that commits transient storage to its parent only on
	// success and discards it on revert. The whole map is cleared at every
	// FinalizeTransaction — the EIP-1153 end-of-transaction discard. Lazily
	// allocated on first SetTransientState. Copy owns an exact private clone;
	// ordinary transaction-boundary copies observe the expected empty map, while
	// a deliberate mid-transaction diagnostic cannot silently lose TSTORE state.
	transientStorage map[transientStorageKey]tcommon.Hash

	// selfDestructMarks tracks successful SELFDESTRUCTs for the current TVM
	// transaction, including restricted operations that keep the account.
	selfDestructMarks map[tcommon.Address]struct{}
	newContractMarks  map[tcommon.Address]struct{}

	// domainChangeNoJournalAccounts and domainChangeNoJournalKVs mirror
	// block-final writes that intentionally bypass the snapshot/revert journal
	// but still need temporal change rows without interface boxing.
	// domainStageRetainedNoJournal* preserve stage-buffered no-journal touches
	// until FlushFinal/CollectFinal succeeds so failed publication or stage
	// reconstruction never loses replayable before-images (R18-P2-04).
	domainChangeNoJournalAccounts        []accountFinalDomainTouch
	domainChangeNoJournalKVs             []kvFinalDomainTouch
	domainStageRetainedNoJournalAccounts []accountFinalDomainTouch
	domainStageRetainedNoJournalKVs      []kvFinalDomainTouch

	// storagePreimages buffers opt-in physical-row-key -> raw-32B-slot reverse
	// mappings for the current uncommitted block. Entries recorded during
	// transaction execution are journaled via storagePreimageChange so reverted
	// calls/transactions roll them back cleanly before Commit flushes them to
	// chaindata under the sp1- prefix. On async deferFold commits, ownership of
	// the slice (and its optional pool wrapper) transfers zero-copy to
	// CapturedCommit and recycles in CapturedCommit.Release().
	storagePreimages           []StoragePreimageRecord
	storagePreimagesPoolPtr    *[]StoragePreimageRecord
	storagePreimagesPreferPool bool

	dynProps *DynamicProperties

	// originRoot is the CommitmentDomain root at the time of the last successful
	// Commit (or the root passed to New).
	originRoot ethcommon.Hash

	// deferFold, when set, makes commitWithStatsOptions stop after capturing the
	// commitment-fold inputs instead of folding inline: it stashes them in
	// capturedFold (consumed synchronously by the same goroutine via
	// TakeCapturedFold before the next block runs) and resets the journal so the
	// reused StateDB can proceed. The async commit worker then runs the fold off
	// the chainmu critical path. With deferFold false (the default) the commit
	// path is byte-identical to the synchronous one — the deferFold branch is
	// simply not taken. See CapturedCommit.
	deferFold                      bool
	capturedFold                   *CapturedCommit
	activeAtomicScope              *CommitScope
	borrowedAtomicBuffer           bool
	borrowedAtomicCommits          uint64
	copiedFromUnflushedAtomicScope bool

	// accountKVIndexStore is the physical latest-state index view. It defaults
	// to the disk DB, but block application points it at blockbuffer so latest
	// rows rewind with unsolidified blocks.
	accountKVIndexStore interface {
		ethdb.KeyValueReader
		ethdb.KeyValueWriter
		ethdb.Iteratee
	}
	accountKVLatestReader   statedomains.LatestReader
	accountKVLatestIterator statedomains.Iterator
	flatLatestReader        domainCommitmentLatestReader

	changeSet domainChangeSetCapture

	codeStore       stateCodeStore
	codeColdHistory StateCodeColdHistoryAtOrBefore
	codeColdTxNum   uint64

	cycleRewardSink  CycleRewardSink
	oldRewardVICache *OldRewardVICache

	// This execution-confined scope is deliberately omitted from Copy. Shared
	// commit readers must never recover it through their original StateDB.
	storageReadScope       *blockbuffer.StorageReadScope
	storageReadScopeReader *commitScopeLatestReader

	// Execution-confined fast-path cache for SystemShielded transparent blocks.
	shieldedBest shieldedBestCache

	// Execution-confined caches for committed ContractRuntimeMetadata,
	// committed account permissions (id 0/2, both absent and read-only decoded
	// hits across a 2-generation hot/warm rotation to avoid cliff wipes), and
	// the genesis Blackhole account index row. All survive the 4-block
	// stateObject eviction window and are cleared on view/store switches,
	// scope abort/discard, Copy, and mutated-domain writes.
	contractRuntimeCache           map[tcommon.Address]cachedContractRuntime
	defaultPermissionMissCache     map[accountPermissionMissKey]accountPermissionCacheEntry
	defaultPermissionMissCachePrev map[accountPermissionMissKey]accountPermissionCacheEntry
	// cleanAccountCache / cleanAccountCachePrev form a strictly bounded
	// 2-generation hot/warm cache for clean stateObjects evicted past the
	// 4-block stateObjects working window. Keeping them outside stateObjects
	// preserves small stateObjects maps for Copy / CopyBlockExecutionBase
	// while avoiding repeated account hydration and V4 decoding for active
	// addresses reused across 5-500 blocks.
	cleanAccountCache     map[tcommon.Address]*stateObject
	cleanAccountCachePrev map[tcommon.Address]*stateObject
	// Execution-confined hot-contract storage tiering (Tier 1 / Tier 2) and
	// demoted clean-contract storage FIFO budget tracking.
	promotedStorageObjects  map[tcommon.Address]*stateObject
	promotedTier1Count      int
	promotedTier2Count      int
	cleanStorageQueue       []demotedStorageQueueEntry
	cleanStorageHead        int
	demotedStorageSlots     int
	demotedStorageContracts int
	demotedAttachSeq        uint64
	// Execution-confined bounded caches for committed TRC10 SystemAsset static
	// metadata (tags 0x01/0x02) and split mutable bandwidth counters (0x06/0x07).
	assetStaticCache         map[string]cachedAssetStaticMeta
	assetBandwidthCache      map[string]cachedAssetBandwidth
	explicitBlackholeAddr    tcommon.Address
	hasExplicitBlackholeAddr bool
	blackholeAddr            tcommon.Address
	blackholeAddrCached      bool
	shortLivedReadView       bool
	// Execution-confined cache for the immutable genesis witness set keyed by
	// db identity once a non-empty genesis witness list is observed.
	genesisWitnessDB ethdb.KeyValueReader
	genesisWitnesses map[tcommon.Address]struct{}

	// Execution-confined single-transaction slot observer for StateReadAhead slot learning.
	storageReadObserverActive   bool
	storageReadObserverContract tcommon.Address
	storageReadObserverSlots    *[32]tcommon.Hash
	storageReadObserverCount    int
}

const (
	maxContractRuntimeCacheEntries = 4096
	// 7/8 of 65,536 SwissTable slots (~114k hot+warm entries). Including non-nil
	// *corepb.Permission allocations (~288B each post-AllowMultiSign), total live
	// heap across both banks stays ~38-45 MiB under GOMEMLIMIT=8GiB at #50M-#88M+.
	maxDefaultPermissionMissCacheEntries = 57344
	// 7/8 of 32,768 SwissTable slots (~57.3k hot+warm clean stateObjects ≈ ~70-80 MiB
	// live heap, covering ~40-80 dense 70M-89M+ blocks without inflating Copy / ExecutionCopy).
	maxCleanAccountCacheEntries    = 28672
	maxCleanAccountBlockStartBytes = 512
	maxCachedPermissionValueBytes  = 1024
	maxAssetCacheEntries           = 1024
)

type accountPermissionMissKey struct {
	addr tcommon.Address
	id   int32
}

type accountPermissionCacheEntry struct {
	generation uint64
	perm       *corepb.Permission // nil = verified default/absent; non-nil = read-only decoded permission
}

type cachedContractRuntime struct {
	generation     uint64
	meta           ContractRuntimeMetadata
	exists         bool
	runtimeLoaded  bool
	constSelectors *contractConstantSelectors
}

type shieldedBestCache struct {
	valid          bool
	blockNum       int64
	root           [32]byte
	currentMatches bool
}

// BeginStorageReadObservation enables capture of ContractStorage logical slots
// read for contract during the current transaction execution.
func (s *StateDB) BeginStorageReadObservation(contract tcommon.Address) {
	if s == nil {
		return
	}
	if s.storageReadObserverSlots == nil {
		s.storageReadObserverSlots = new([32]tcommon.Hash)
	}
	s.storageReadObserverContract = contract
	s.storageReadObserverCount = 0
	s.storageReadObserverActive = true
}

// FinishStorageReadObservation stops capture and returns the observed logical
// storage slots from the current transaction execution.
func (s *StateDB) FinishStorageReadObservation() []tcommon.Hash {
	if s == nil || !s.storageReadObserverActive {
		return nil
	}
	s.storageReadObserverActive = false
	count := s.storageReadObserverCount
	s.storageReadObserverCount = 0
	if s.storageReadObserverSlots == nil || count == 0 {
		return nil
	}
	return s.storageReadObserverSlots[:count]
}

func (s *StateDB) recordObservedStorageSlot(addr tcommon.Address, slot tcommon.Hash) {
	if s.storageReadObserverActive && addr == s.storageReadObserverContract && s.storageReadObserverSlots != nil && s.storageReadObserverCount < len(s.storageReadObserverSlots) {
		for i := 0; i < s.storageReadObserverCount; i++ {
			if s.storageReadObserverSlots[i] == slot {
				return
			}
		}
		s.storageReadObserverSlots[s.storageReadObserverCount] = slot
		s.storageReadObserverCount++
	}
}

// PeekAccountKVGeneration returns the contract's cached KV generation without
// triggering a durable lookup when the object is not loaded yet.
func (s *StateDB) PeekAccountKVGeneration(addr tcommon.Address) (uint64, bool) {
	if s == nil {
		return 0, false
	}
	if s.lastStateObject != nil && s.lastStateObject.address == addr {
		if s.lastStateObject.deleted {
			return 0, false
		}
		return s.lastStateObject.accountKVGeneration, true
	}
	obj := s.stateObjects[addr]
	if obj == nil || obj.deleted {
		return 0, false
	}
	return obj.accountKVGeneration, true
}

// CommitStats breaks StateDB.Commit wall-clock time into the write phases that
// matter during sync. With zero-value CommitOptions it is intentionally
// observational: Commit and CommitWithStats execute the same state transition
// and persist the same keys.
type CommitStats struct {
	Prepare           time.Duration
	FlatWrite         time.Duration
	FlatFlush         time.Duration
	KVCompute         time.Duration
	KVNodeWrite       time.Duration
	AccountTrieUpdate time.Duration
	// AccountTrie* names are retained for metrics compatibility. In the flat
	// layout they measure account-latest envelope update and CommitmentDomain
	// root work, not full-state trie writes.
	AccountTrieMarshal    time.Duration
	AccountTrieGeneration time.Duration
	AccountTrieWrite      time.Duration
	Finalize              time.Duration
	AccountTrieCommit     time.Duration
	TrieNodeWrite         time.Duration
	TrieNodeFlush         time.Duration
	Reopen                time.Duration

	Accounts   int
	KVAccounts int
	KVItems    int
	// DeferredKV* is retained for metrics compatibility and is always zero in
	// the flat-only commit path.
	DeferredKVAccounts int
	DeferredKVItems    int
	// RebuiltKV* is retained for metrics compatibility and is always zero in
	// the flat-only commit path.
	RebuiltKVAccounts int
	RebuiltKVItems    int

	// CommitmentUpdates is the exact number of unique, sorted latest-domain
	// updates handed to the commitment fold after same-block overwrite
	// collapse. It is a workload counter, not part of Total.
	CommitmentUpdates int

	Mutations CommitMutationStats
}

// CommitOptions is intentionally empty after the state commit path was
// collapsed onto flat latest domains plus CommitmentDomain. The type remains as
// an API shim for call sites that still route through CommitWithStatsOptions.
type CommitOptions struct {
	// FlushLatestDomain lets a staged execution plan own the scoped
	// account-KV latest flush. The scoped commitment reader can consume the
	// pending latest batch before it is physically flushed. It is only valid
	// together with CommitWithStatsOptionsInScope.
	FlushLatestDomain func() error
	// BlockNumber is the number of the block being committed. It tags the scoped
	// latest writer's read-your-writes overlay entries so a later partial flush
	// can prune the ones whose puts are durable in the buffer's committed layers
	// (deep async-commit overlay pruning). It must match the buffer active-layer
	// number the latest-domain ops bind to — BeginBlock(block.Number()) precedes
	// the commit, so callers pass block.Number() here. Required on the scoped
	// (CommitWithStatsOptionsInScope) path; ignored on the per-block fresh-writer
	// path, which fully flushes and clears its overlay every commit.
	BlockNumber           uint64
	BlockHash, ParentHash tcommon.Hash
	CommitmentTxNum       uint64
	// DeepAsync marks the deep async-commit pipeline (GTRON_ASYNC_COMMIT_DEPTH >
	// 2). It makes the scoped latest writer's prunePending verify each overlay
	// entry is actually durable in the underlying store before dropping it, rather
	// than trusting the BlockNumber tag — the guard against a read-your-writes lost
	// write if the tag ever diverges from the buffer layer the op bound to. At
	// depth 2 it is false and the fast tag-based prune (byte-identical to the
	// synchronous path) is kept.
	DeepAsync bool
}

type pendingScopeHistory struct {
	blockNum uint64
	writer   ethdb.KeyValueWriter
}

// CommitScope carries the domain transaction objects reused by a staged range
// import. A scope is tied to one live StateDB instance; each block still emits
// its own state root and history range, but generic account-KV writes flow
// through the same SharedDomainTx/latest writer instead of allocating a fresh
// domain transaction per block.
type CommitScope struct {
	atomicBuffer       *blockbuffer.Buffer
	atomicBase         accountKVIndexStore
	originalIndex      accountKVIndexStore
	atomicReady        bool
	atomicPending      bool
	atomicCommitted    bool
	atomicUnflushed    bool
	atomicClosed       bool
	borrowedAtomic     bool
	atomicParent       rawdb.StateCommitmentHead
	atomicParentErr    error
	atomicFlushErr     error
	pendingHistory     []pendingScopeHistory
	state              *StateDB
	generationResolver statedomains.GenerationResolver
	history            *DomainHistoryState
	commitment         *commitScopeCommitment
	commitmentState    *DomainCommitmentState
	latestWriter       *accountKVLatestBatch
	latestReader       *commitScopeLatestReader
	tx                 *statedomains.SharedDomainTx
	commits            uint64
	flushRequested     bool
}

type commitScopeCommitment struct {
	current *DomainCommitmentState
}

// NewCommitScope prepares reusable domain-transaction state for staged range
// execution. The caller must create the scope after the StateDB has been
// configured with its active latest-domain index store.
func (s *StateDB) NewCommitScope() *CommitScope {
	scope := &CommitScope{state: s}
	resolveGeneration := func(owner tcommon.Address) (uint64, error) {
		if scope.generationResolver == nil {
			return 0, fmt.Errorf("state commit scope: missing account kv generation for %s", owner.Hex())
		}
		return scope.generationResolver(owner)
	}
	index := s.accountKVIndex()
	if _, layered := index.(*blockbuffer.Buffer); !layered {
		scope.originalIndex = s.accountKVIndexStore
		scope.atomicBase = index
		head, present, err := rawdb.ReadStateCommitmentHead(index)
		if err != nil {
			scope.atomicParentErr = err
		} else if !present || head.Root != tcommon.Hash(s.originRoot) {
			scope.atomicParentErr = errors.New("standalone state has a stale commitment parent")
		}
		scope.atomicParent = head
		scope.atomicBuffer = blockbuffer.New(index)
		scope.atomicBuffer.SetBaseReadCacheSize(0)
		scope.atomicBuffer.BeginBlock(tcommon.Hash{}, 0)
		index = scope.atomicBuffer
		s.accountKVIndexStore = index
		s.activeAtomicScope = scope
	} else if s.activeAtomicScope != nil || s.borrowedAtomicBuffer {
		scope.borrowedAtomic = true
	}
	scope.history = NewDomainHistoryState(s, 0)
	scope.commitment = &commitScopeCommitment{}
	scope.commitmentState = NewDomainCommitmentState(s)
	scope.latestWriter = newAccountKVLatestDomainBatch(index, resolveGeneration, &s.changeSet, nil)
	// The scope's read-your-writes overlay can satisfy a storage-cache miss
	// before the request reaches blockbuffer/Pebble. cold_pending_resolved is a
	// strict subset of cold; their difference crossed the scope pending overlay.
	scope.latestWriter.storagePendingResolved = &s.storageObservability.coldPendingResolved
	scope.latestReader = &commitScopeLatestReader{writer: scope.latestWriter, state: s}
	if scope.atomicBuffer != nil {
		scope.latestReader.atomicScope = scope
	}
	scope.tx = statedomains.NewSharedDomainTx(statedomains.SharedDomainTxConfig{
		Latest:          scope.latestReader,
		Writer:          scope.latestWriter,
		History:         scope.history,
		Commitment:      scope.commitment,
		UnindexedWrites: true,
	})
	if !scope.borrowedAtomic {
		if scope.atomicBuffer == nil {
			s.setAccountKVLatestView(scope.latestReader, scope.latestReader)
		} else {
			// The private atomic writer changes transport only, not this StateDB's
			// logical parent cut. Retain its owned decoded working-set cache.
			s.accountKVLatestReader = scope.latestReader
			s.accountKVLatestIterator = scope.latestReader
		}
		s.flatLatestReader = scope.latestReader
	}
	return scope
}

func (s *StateDB) CommitWithStatsOptionsInScope(scope *CommitScope, opts CommitOptions) (tcommon.Hash, CommitStats, error) {
	return s.commitWithStatsOptions(opts, scope)
}

func (scope *CommitScope) Close() error {
	if scope == nil || scope.tx == nil || scope.atomicClosed {
		return nil
	}
	if err := scope.FlushLatest(); err != nil {
		if scope.state != nil {
			scope.state.clearLegacyStorageRowCache()
		}
		return err
	}
	if err := scope.tx.Close(); err != nil {
		if scope.state != nil {
			scope.state.clearLegacyStorageRowCache()
		}
		return err
	}
	scope.discardWithCachePolicy(scope.atomicBuffer != nil)
	return nil
}

func (scope *CommitScope) recordAtomicTerminalFailure(err error) error {
	if scope == nil || err == nil {
		return err
	}
	scope.markPendingHistoryStale()
	if scope.atomicUnflushed && scope.state != nil {
		scope.state.recordStateError("standalone commit scope flush failed", err)
	}
	return err
}

func (scope *CommitScope) checkAtomicParent() error {
	if scope == nil || scope.atomicBuffer == nil {
		return nil
	}
	if scope.atomicFlushErr != nil {
		return scope.recordAtomicTerminalFailure(scope.atomicFlushErr)
	}
	if scope.atomicParentErr != nil {
		return scope.recordAtomicTerminalFailure(scope.atomicParentErr)
	}
	head, present, err := rawdb.ReadStateCommitmentHead(scope.atomicBase)
	if err != nil {
		scope.atomicParentErr = err
		return scope.recordAtomicTerminalFailure(err)
	}
	if !present || head != scope.atomicParent {
		scope.atomicParentErr = errors.New("standalone commitment parent changed during scope")
		return scope.recordAtomicTerminalFailure(scope.atomicParentErr)
	}
	return nil
}

func (scope *CommitScope) markPendingHistoryStale() {
	if scope == nil || scope.state == nil || len(scope.pendingHistory) == 0 {
		return
	}
	for _, h := range scope.pendingHistory {
		if h.writer != nil {
			scope.state.recordStalePublishedWriter(h.blockNum, h.writer)
		}
	}
}

func (scope *CommitScope) FlushLatest() error {
	if scope == nil || scope.latestWriter == nil {
		return nil
	}
	if scope.atomicClosed {
		return errors.New("standalone commit scope is closed")
	}
	if err := scope.checkAtomicParent(); err != nil {
		return err
	}
	if scope.atomicPending {
		return errors.New("standalone commit scope must join captured fold before flush")
	}
	scope.flushRequested = true
	if err := scope.latestWriter.flush(); err != nil {
		return scope.recordAtomicTerminalFailure(err)
	}
	if scope.atomicBuffer != nil && scope.atomicReady {
		head, present, err := rawdb.ReadStateCommitmentHead(scope.atomicBuffer)
		if err != nil {
			return scope.recordAtomicTerminalFailure(err)
		}
		if !present {
			return scope.recordAtomicTerminalFailure(rawdb.ErrStateCommitmentHead)
		}
		if !scope.atomicCommitted {
			scope.atomicBuffer.CommitBlock()
			scope.atomicCommitted = true
		}
		writer, ok := scope.atomicBase.(ethdb.KeyValueStore)
		if !ok {
			scope.atomicFlushErr = errors.New("standalone scope requires atomic backend batch")
			return scope.recordAtomicTerminalFailure(scope.atomicFlushErr)
		}
		if err := scope.atomicBuffer.Flush(writer); err != nil {
			// R23-P2-01 / R23-P1-02 / R25-P2-01: Latch terminal flush error so
			// a subsequent FlushLatest()/Close() never panics calling CommitBlock()
			// a second time without an in-flight layer, and invalidate StateDB
			// whenever finalized objects were already exposed against the parent.
			scope.atomicFlushErr = err
			return scope.recordAtomicTerminalFailure(err)
		}
		if len(scope.pendingHistory) > 0 {
			clear(scope.pendingHistory)
			scope.pendingHistory = scope.pendingHistory[:0]
		}
		scope.atomicParent = head
		scope.state.originRoot = ethcommon.Hash(head.Root)
		scope.atomicBuffer.BeginBlock(tcommon.Hash{}, 0)
		scope.atomicReady = false
		scope.atomicCommitted = false
		scope.atomicUnflushed = false
		scope.flushRequested = false
	}
	return nil
}

func (scope *CommitScope) FlushLatestUpTo(cutoff uint64) error {
	if scope == nil || scope.latestWriter == nil {
		return nil
	}
	return scope.latestWriter.flushUpTo(cutoff)
}

func (scope *CommitScope) Abort() error {
	if scope == nil {
		return nil
	}
	if scope.atomicBuffer != nil && scope.atomicClosed {
		return nil
	}
	err := scope.FlushLatestCommitted()
	if scope.tx != nil {
		if closeErr := scope.tx.Close(); err == nil {
			err = closeErr
		}
	}
	scope.discard()
	return err
}

func (scope *CommitScope) Discard() {
	if scope == nil {
		return
	}
	if scope.atomicBuffer != nil && scope.atomicClosed {
		return
	}
	if scope.tx != nil {
		_ = scope.tx.Close()
	}
	scope.discard()
}

func (scope *CommitScope) FlushLatestCommitted() error {
	if scope == nil || scope.latestWriter == nil {
		return nil
	}
	return scope.latestWriter.flushCommitted(true)
}

func (scope *CommitScope) discard() {
	scope.discardWithCachePolicy(false)
}

func (scope *CommitScope) discardWithCachePolicy(preserveAtomicCaches bool) {
	if scope == nil {
		return
	}
	// R27-P2-03: Idempotent atomic scope discard — a delayed Discard() on an
	// already-closed scope must never touch a newer scope's active index store.
	if scope.atomicBuffer != nil && scope.atomicClosed {
		return
	}
	if scope.tx != nil {
		scope.tx.Discard()
	}
	if scope.latestWriter != nil {
		scope.latestWriter.reset()
	}
	if scope.commitment != nil {
		scope.commitment.current = nil
	}
	if scope.commitmentState != nil {
		scope.commitmentState.release()
	}
	if scope.latestReader != nil {
		scope.latestReader.generation = nil
	}
	ownsActiveAtomic := scope.atomicBuffer == nil || (scope.state != nil && scope.state.activeAtomicScope == scope)
	if ownsActiveAtomic {
		scope.detachLatestView(preserveAtomicCaches)
	}
	if scope.atomicBuffer != nil {
		// R22-P1-04: Any un-flushed or un-joined bare-store scope that already
		// wrote external history must mark those history writers stale when
		// discarded (failed Fold, abandoned CapturedCommit.Release, Discard,
		// Abort, or failed FlushLatest).
		if len(scope.pendingHistory) > 0 {
			scope.markPendingHistoryStale()
			clear(scope.pendingHistory)
			scope.pendingHistory = nil
		}
		// R23-P1-02: Abandoning a bare-store scope with finalized uncommitted
		// commits leaves clean objects and blockStartLatest diverged from the
		// durable parent; invalidate StateDB so callers must reopen from parent.
		if (scope.atomicUnflushed || scope.atomicPending) && scope.state != nil {
			scope.state.recordStateError("abandoned uncommitted standalone commit scope", errors.New("standalone commit scope discarded with uncommitted finalized state; reopen StateDB from durable parent"))
		}
		scope.atomicClosed = true
		scope.atomicPending = false
		scope.atomicReady = false
		scope.atomicCommitted = false
		scope.atomicUnflushed = false
		scope.atomicBuffer.Discard()
		if ownsActiveAtomic && scope.state != nil {
			scope.state.accountKVIndexStore = scope.originalIndex
			scope.state.activeAtomicScope = nil
		}
	}

	scope.generationResolver = nil
}

func (scope *CommitScope) prepare(generation statedomains.GenerationResolver, commitment *DomainCommitmentState, txNum uint64) error {
	if scope == nil || scope.tx == nil || scope.latestWriter == nil || scope.latestReader == nil || scope.history == nil || scope.commitment == nil {
		return errors.New("state commit scope: incomplete scope")
	}
	if scope.atomicBuffer != nil {
		if scope.atomicClosed || scope.atomicPending {
			return errors.New("standalone scope has an unfinished or closed captured fold")
		}
		// Any pre-fold transport flush must retain the new source with its old
		// HEAD privately, even if the preceding commit was ready to publish.
		scope.atomicReady = false
	}
	scope.latestWriter.commitment = commitment
	if commitment != nil && scope.atomicBuffer != nil {
		commitment.afterCompute = func() { scope.atomicReady = true }
	}
	scope.generationResolver = generation
	scope.latestReader.generation = generation
	if commitment != nil {
		commitment.latestReader = scope.latestReader
	}
	scope.commitment.current = commitment
	scope.history.SetHeadTxNum(txNum)
	scope.tx.SetTxNum(txNum)
	scope.commits++
	return nil
}

type commitScopeLatestReader struct {
	atomicScope                 *CommitScope
	writer                      *accountKVLatestBatch
	state                       *StateDB
	generation                  statedomains.GenerationResolver
	disableStoragePendingMetric bool
}

func (r *commitScopeLatestReader) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	generation, err := r.resolveGeneration(owner)
	if err != nil {
		return nil, false, err
	}
	return r.writer.readLatest(owner, generation, domain, key)
}

func (r *commitScopeLatestReader) resolveGeneration(owner tcommon.Address) (uint64, error) {
	if r == nil {
		return 0, nil
	}
	if r.generation != nil {
		return r.generation(owner)
	}
	if r.state != nil {
		if obj := r.state.getStateObject(owner); obj != nil {
			return obj.accountKVGeneration, nil
		}
		generation, ok, err := r.state.readStateKVGeneration(owner)
		if err != nil || ok {
			return generation, err
		}
	}
	return 0, nil
}

func (r *commitScopeLatestReader) AccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	return r.writer.readAccountLatest(owner)
}

func (r *commitScopeLatestReader) accountLatestForCommitment(owner tcommon.Address) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	return r.writer.readAccountLatestForCommitment(owner)
}

func (r *commitScopeLatestReader) accountLatestForHydration(owner tcommon.Address) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	return r.writer.readAccountLatestForHydration(owner)
}

func (r *commitScopeLatestReader) KVGeneration(owner tcommon.Address) (uint64, bool, error) {
	if r == nil || r.writer == nil {
		return 0, false, nil
	}
	return r.writer.readKVGeneration(owner)
}

func (r *commitScopeLatestReader) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	return r.writer.readLatest(owner, generation, domain, key)
}

func (r *commitScopeLatestReader) kvLatestForDecoding(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	return r.writer.readLatestBorrowed(owner, generation, domain, key, !r.disableStoragePendingMetric)
}

func (r *commitScopeLatestReader) kvLatestForDecodingInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, scratch *[tcommon.HashLength]byte) ([]byte, bool, error) {
	if r == nil || r.writer == nil {
		return nil, false, nil
	}
	return r.writer.readLatestBorrowedInto(owner, generation, domain, key, !r.disableStoragePendingMetric, scratch)
}

func (r *commitScopeLatestReader) KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if r == nil || r.writer == nil {
		return nil
	}
	return r.writer.iterateLatestPrefix(owner, generation, domain, prefix, fn)
}

func (r *commitScopeLatestReader) collectKVLatestPrefixInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) error {
	if r == nil || r.writer == nil {
		return nil
	}
	return r.writer.collectLatestPrefixInto(owner, generation, domain, prefix, entries)
}

func (r *commitScopeLatestReader) KVLatestDomainGroup(owner tcommon.Address, generation uint64, domainHighByte byte, fn func(domain kvdomains.KVDomain, key, value []byte) (bool, error)) error {
	if r == nil || r.writer == nil {
		return nil
	}
	return r.writer.iterateLatestDomainGroup(owner, generation, domainHighByte, fn)
}

func (r *commitScopeLatestReader) DomainIterate(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, fn statedomains.IterateFunc) error {
	if r == nil || r.writer == nil {
		return nil
	}
	generation, err := r.resolveGeneration(owner)
	if err != nil {
		return err
	}
	return r.writer.iterateLatestPrefix(owner, generation, domain, prefix, fn)
}

func (scope *CommitScope) detachLatestView(preserveAtomicCaches bool) {
	if scope == nil || scope.state == nil {
		return
	}
	if scope.state.accountKVLatestReader == scope.latestReader {
		if scope.atomicBuffer == nil {
			scope.state.clearLegacyDelegationCache()
		}
		if !preserveAtomicCaches {
			scope.state.clearLegacyStorageRowCache()
		}
		scope.state.accountKVLatestReader = nil
	}
	if scope.state.accountKVLatestIterator == scope.latestReader {
		scope.state.accountKVLatestIterator = nil
	}
	if scope.state.flatLatestReader == scope.latestReader {
		scope.state.flatLatestReader = nil
	}
}

func (c *commitScopeCommitment) RecordCommitmentMutations(ctx context.Context, mutations []statedomains.Mutation) error {
	if c == nil || c.current == nil {
		return nil
	}
	return c.current.RecordCommitmentMutations(ctx, mutations)
}

func (c *commitScopeCommitment) SeekCommitment(ctx context.Context) (uint64, uint64, error) {
	if c == nil || c.current == nil {
		return 0, 0, statedomains.ErrNilCommitmentProcessor
	}
	return c.current.SeekCommitment(ctx)
}

func (c *commitScopeCommitment) ComputeCommitment(ctx context.Context, blockNum, txNum uint64) (tcommon.Hash, error) {
	if c == nil || c.current == nil {
		return tcommon.Hash{}, statedomains.ErrNilCommitmentProcessor
	}
	return c.current.ComputeCommitment(ctx, blockNum, txNum)
}

// Add folds another commit breakdown into this one.
func (s *CommitStats) Add(o CommitStats) {
	s.Prepare += o.Prepare
	s.FlatWrite += o.FlatWrite
	s.FlatFlush += o.FlatFlush
	s.KVCompute += o.KVCompute
	s.KVNodeWrite += o.KVNodeWrite
	s.AccountTrieUpdate += o.AccountTrieUpdate
	s.AccountTrieMarshal += o.AccountTrieMarshal
	s.AccountTrieGeneration += o.AccountTrieGeneration
	s.AccountTrieWrite += o.AccountTrieWrite
	s.Finalize += o.Finalize
	s.AccountTrieCommit += o.AccountTrieCommit
	s.TrieNodeWrite += o.TrieNodeWrite
	s.TrieNodeFlush += o.TrieNodeFlush
	s.Reopen += o.Reopen
	s.Accounts += o.Accounts
	s.KVAccounts += o.KVAccounts
	s.KVItems += o.KVItems
	s.DeferredKVAccounts += o.DeferredKVAccounts
	s.DeferredKVItems += o.DeferredKVItems
	s.RebuiltKVAccounts += o.RebuiltKVAccounts
	s.RebuiltKVItems += o.RebuiltKVItems
	s.CommitmentUpdates += o.CommitmentUpdates
	s.Mutations.Add(o.Mutations)
}

// Total returns the sum of measured Commit subphases.
func (s CommitStats) Total() time.Duration {
	return s.Prepare +
		s.FlatWrite +
		s.FlatFlush +
		s.KVCompute +
		s.KVNodeWrite +
		s.AccountTrieUpdate +
		s.Finalize +
		s.AccountTrieCommit +
		s.TrieNodeWrite +
		s.TrieNodeFlush +
		s.Reopen
}

type copiedPublishedGenInfo struct {
	hasGen       bool
	gen          uint64
	liveOwner    bool
	liveOwnerGen uint64
	hasSynthetic bool
	synthetic    flushedSyntheticOwnerState
}

// copiedPublishedState stores O(1)-indexed published generation, synthetic
// owner, physical KV, and storage-slot baselines inherited across Copy /
// CopyBlockExecutionBase (R15-P2-01, R15-P3-02). It is nil when empty so common
// block-execution copies perform zero allocations.
type copiedPublishedPrefix struct {
	valid              bool
	blockNum           uint64
	blockHash          tcommon.Hash
	writer             ethdb.KeyValueWriter
	packedBlock        bool
	packedRows         []*rawdb.StateDomainChange
	publishedSeq       uint64
	publishedNoJournal bool
	incomplete         bool
	beginTxNum         uint64
	endTxNum           uint64
	lastTxNum          uint64
	hasLastTxNum       bool
}

func (p copiedPublishedPrefix) toCheckpoint() domainCapturePublishCheckpoint {
	return domainCapturePublishCheckpoint{
		valid:                  true,
		hasWrittenRows:         true,
		blockNum:               p.blockNum,
		blockHash:              p.blockHash,
		writer:                 p.writer,
		packedBlock:            p.packedBlock,
		packedRows:             slices.Clone(p.packedRows),
		publishedMark:          0,
		publishedSeq:           p.publishedSeq,
		publishedNoJournal:     p.publishedNoJournal,
		fromCopiedPrefix:       true,
		incompleteCopiedPrefix: p.incomplete,
		beginTxNum:             p.beginTxNum,
		endTxNum:               p.endTxNum,
		lastTxNum:              p.lastTxNum,
		hasLastTxNum:           p.hasLastTxNum,
	}
}

func checkpointSupersedesCopiedPrefix(cp domainCapturePublishCheckpoint, p copiedPublishedPrefix) bool {
	return cp.valid && cp.hasWrittenRows &&
		cp.blockNum == p.blockNum && cp.blockHash == p.blockHash &&
		cp.writer != nil && p.writer != nil &&
		compareKVWriters(cp.writer, p.writer) == kvWriterSame
}

type copiedPublishedState struct {
	gens                  map[tcommon.Address]copiedPublishedGenInfo
	syntheticCount        int
	physicalKV            map[flushedPhysicalKVKey]flushedPhysicalKVState
	kvByAddrGen           map[flushedAddrGenKey]map[flushedPhysicalKVKey]struct{}
	storageSlots          map[flushedStorageSlotKey]tcommon.Hash
	storageSlotsByAddrGen map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}
	prefix                copiedPublishedPrefix
}

func cloneFlushedSyntheticOwnerState(st flushedSyntheticOwnerState) flushedSyntheticOwnerState {
	st.envelope = bytes.Clone(st.envelope)
	return st
}

func cloneFlushedPhysicalKVState(st flushedPhysicalKVState) flushedPhysicalKVState {
	st.origVal = bytes.Clone(st.origVal)
	st.curVal = bytes.Clone(st.curVal)
	return st
}

func cloneFlushedPhysicalKVKey(fk flushedPhysicalKVKey) flushedPhysicalKVKey {
	if len(fk.key) > 0 {
		fk.key = strings.Clone(fk.key)
	}
	return fk
}

// domainPublishedBaseline stores an incremental O(delta) view of genuinely
// published state layered on top of immutable baseCopied (s.copiedPublished),
// avoiding O(N) re-cloning of copiedPublished on every individual flush while
// serving as the single authoritative rollback baseline for both execution
// occupancy and raw history previews (R19-P1-01, R19-P3-01, R19-P3-03).
type domainPublishedBaseline struct {
	baseCopied          *copiedPublishedState
	gens                map[tcommon.Address]flushedKVGenState
	syntheticOwners     map[tcommon.Address]flushedSyntheticOwnerState
	syntheticOwnersDel  map[tcommon.Address]struct{}
	copiedSynthRemoved  int
	liveOwners          map[tcommon.Address]flushedLiveOwnerState
	physicalKV          map[flushedPhysicalKVKey]flushedPhysicalKVState
	kvByAddrGen         map[flushedAddrGenKey][]flushedPhysicalKVKey
	kvCleared           map[flushedAddrGenKey]bool
	storageSlots        map[flushedStorageSlotKey]tcommon.Hash
	storageSlotsDel     map[flushedStorageSlotKey]struct{}
	storageSlotsByAG    map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}
	storageSlotsByAGCap map[flushedAddrGenKey]int
	storageSlotsCleared map[flushedAddrGenKey]struct{}
}

type domainPublishedDelta struct {
	priorOv              *domainPublishedDelta
	resetClears          []pendingFlushedGenClear
	slotOnlyClears       []flushedAddrGenKey
	physicalKV           []pendingFlushedPhysicalKV
	slots                []pendingFlushedStorageSlot
	generations          []pendingFlushedKVGen
	syntheticOwners      []pendingSyntheticOwnerUpdate
	syntheticEvictPurged []bool
	liveOwners           []pendingLiveOwnerUpdate
	hadNoJournal         bool
}

type stalePublishedWriterInfo struct {
	blockNum        uint64
	writer          ethdb.KeyValueWriter
	retryStageEpoch uint64 // 0 = permanently stale until resetJournal; >0 = only idempotent retry of that exact stage epoch may clear it
}

type kvWriterRelation uint8

const (
	kvWriterDifferent kvWriterRelation = iota
	kvWriterSame
	kvWriterUnknown
)

var kvWriterInterfaceType = reflect.TypeOf((*ethdb.KeyValueWriter)(nil)).Elem()

// kvWriterFastKey identifies concrete leaf pointer/map writers in O(1) for the
// per-blockNum stale-writer index (R21-P3-02).
type kvWriterFastKey struct {
	typ reflect.Type
	ptr uintptr
}

// collectDelegatedKVWriters extracts nested leaf writers referenced through
// interface-typed or anonymous/embedded ethdb.KeyValueWriter fields so two
// metadata-distinct wrappers delegating to the same physical batch are caught
// without conflating independent concrete batches (such as *memorydb.batch
// instances sharing a *memorydb.Database field) (R21-P1-04).
func collectDelegatedKVWriters(v reflect.Value, out *[]reflect.Value, ambiguous *bool, depth int) {
	if !v.IsValid() {
		return
	}
	if depth > 8 {
		*ambiguous = true
		return
	}
	for v.Kind() == reflect.Interface {
		if v.IsNil() {
			return
		}
		v = v.Elem()
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return
		}
		elem := v.Elem()
		if elem.Kind() != reflect.Struct {
			return
		}
		v = elem
	}
	if v.Kind() != reflect.Struct {
		return
	}
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.Type.Implements(kvWriterInterfaceType) {
			continue
		}
		if sf.Type.Kind() != reflect.Interface && !sf.Anonymous {
			continue
		}
		fv := v.Field(i)
		for fv.Kind() == reflect.Interface {
			if fv.IsNil() {
				fv = reflect.Value{}
				break
			}
			fv = fv.Elem()
		}
		if !fv.IsValid() {
			continue
		}
		before := len(*out)
		collectDelegatedKVWriters(fv, out, ambiguous, depth+1)
		if len(*out) == before {
			*out = append(*out, fv)
		}
	}
}

func extractLeafKVWriterFastKey(v reflect.Value) (kvWriterFastKey, bool) {
	if !v.IsValid() {
		return kvWriterFastKey{}, false
	}
	for v.Kind() == reflect.Interface {
		if v.IsNil() {
			return kvWriterFastKey{}, false
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.UnsafePointer, reflect.Chan:
		var delegated []reflect.Value
		ambiguous := false
		collectDelegatedKVWriters(v, &delegated, &ambiguous, 0)
		if ambiguous || len(delegated) > 0 {
			return kvWriterFastKey{}, false
		}
		return kvWriterFastKey{typ: v.Type(), ptr: v.Pointer()}, true
	default:
		return kvWriterFastKey{}, false
	}
}

// compareReflectValues performs a panic-free value-level identity comparison so
// comparable structs holding uncomparable dynamic interface values (e.g. slices)
// never panic, non-reflexive NaN floats/complexes return kvWriterUnknown, and
// direct uncomparable writers (maps, funcs, slices) produce an explicit
// same / different / unknown relation (R20-P2-01, R21-P1-04).
func compareReflectValues(va, vb reflect.Value) kvWriterRelation {
	if !va.IsValid() && !vb.IsValid() {
		return kvWriterSame
	}
	if !va.IsValid() || !vb.IsValid() {
		return kvWriterDifferent
	}
	if va.Type() != vb.Type() {
		return kvWriterDifferent
	}
	switch va.Kind() {
	case reflect.Bool:
		if va.Bool() == vb.Bool() {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if va.Int() == vb.Int() {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if va.Uint() == vb.Uint() {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.Float32, reflect.Float64:
		fa, fb := va.Float(), vb.Float()
		if math.IsNaN(fa) || math.IsNaN(fb) {
			return kvWriterUnknown
		}
		if fa == fb {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.Complex64, reflect.Complex128:
		ca, cb := va.Complex(), vb.Complex()
		if math.IsNaN(real(ca)) || math.IsNaN(imag(ca)) || math.IsNaN(real(cb)) || math.IsNaN(imag(cb)) {
			return kvWriterUnknown
		}
		if ca == cb {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.String:
		if va.String() == vb.String() {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map:
		if va.Pointer() == vb.Pointer() {
			return kvWriterSame
		}
		return kvWriterDifferent
	case reflect.Slice:
		if va.IsNil() && vb.IsNil() {
			return kvWriterSame
		}
		if !va.IsNil() && !vb.IsNil() && va.Pointer() == vb.Pointer() && va.Len() == vb.Len() && va.Cap() == vb.Cap() {
			return kvWriterSame
		}
		return kvWriterUnknown
	case reflect.Func:
		if va.IsNil() && vb.IsNil() {
			return kvWriterSame
		}
		return kvWriterUnknown
	case reflect.Interface:
		if va.IsNil() && vb.IsNil() {
			return kvWriterSame
		}
		if va.IsNil() != vb.IsNil() {
			return kvWriterDifferent
		}
		return compareReflectValues(va.Elem(), vb.Elem())
	case reflect.Struct:
		sawUnknown := false
		for i := 0; i < va.NumField(); i++ {
			rel := compareReflectValues(va.Field(i), vb.Field(i))
			if rel == kvWriterDifferent {
				return kvWriterDifferent
			}
			if rel == kvWriterUnknown {
				sawUnknown = true
			}
		}
		if sawUnknown {
			return kvWriterUnknown
		}
		return kvWriterSame
	case reflect.Array:
		sawUnknown := false
		for i := 0; i < va.Len(); i++ {
			rel := compareReflectValues(va.Index(i), vb.Index(i))
			if rel == kvWriterDifferent {
				return kvWriterDifferent
			}
			if rel == kvWriterUnknown {
				sawUnknown = true
			}
		}
		if sawUnknown {
			return kvWriterUnknown
		}
		return kvWriterSame
	default:
		return kvWriterUnknown
	}
}

func compareKVWriters(a, b ethdb.KeyValueWriter) kvWriterRelation {
	if a == nil && b == nil {
		return kvWriterSame
	}
	if a == nil || b == nil {
		return kvWriterDifferent
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	direct := compareReflectValues(va, vb)
	if direct != kvWriterDifferent {
		return direct
	}
	// R21-P1-04: Even when outer wrapper values or types differ (e.g. two
	// wrappers carrying different metadata over the same batch, or a wrapper
	// vs its underlying batch), check delegated ethdb.KeyValueWriter leaves and
	// fail closed (kvWriterUnknown) whenever any underlying writer matches or
	// cannot be proven distinct.
	var da, db []reflect.Value
	ambA, ambB := false, false
	collectDelegatedKVWriters(va, &da, &ambA, 0)
	collectDelegatedKVWriters(vb, &db, &ambB, 0)
	if ambA || ambB {
		return kvWriterUnknown
	}
	if len(da) == 0 && len(db) == 0 {
		return kvWriterDifferent
	}
	if len(da) == 0 {
		da = []reflect.Value{va}
	}
	if len(db) == 0 {
		db = []reflect.Value{vb}
	}
	for _, xa := range da {
		for _, xb := range db {
			if compareReflectValues(xa, xb) != kvWriterDifferent {
				return kvWriterUnknown
			}
		}
	}
	return kvWriterDifferent
}

func (s *StateDB) hasAnyStalePublishedWriters() bool {
	if s == nil {
		return false
	}
	return len(s.domainCaptureStaleFast) > 0 || len(s.domainCaptureStaleFallback) > 0
}

func (s *StateDB) recordStalePublishedWriter(blockNum uint64, writer ethdb.KeyValueWriter) {
	s.recordStalePublishedWriterWithEpoch(blockNum, writer, 0)
}

func (s *StateDB) recordStalePublishedWriterWithEpoch(blockNum uint64, writer ethdb.KeyValueWriter, retryStageEpoch uint64) {
	if s == nil || writer == nil {
		return
	}
	if key, ok := extractLeafKVWriterFastKey(reflect.ValueOf(writer)); ok {
		s.domainCaptureStaleWorkVisits++
		if s.domainCaptureStaleFast == nil {
			s.domainCaptureStaleFast = make(map[uint64]map[kvWriterFastKey]stalePublishedWriterInfo, 2)
		}
		perBlock := s.domainCaptureStaleFast[blockNum]
		if perBlock == nil {
			perBlock = make(map[kvWriterFastKey]stalePublishedWriterInfo, 4)
			s.domainCaptureStaleFast[blockNum] = perBlock
		}
		if existing, exists := perBlock[key]; exists {
			if retryStageEpoch == 0 {
				existing.retryStageEpoch = 0
				perBlock[key] = existing
			}
			return
		}
		perBlock[key] = stalePublishedWriterInfo{
			blockNum:        blockNum,
			writer:          writer,
			retryStageEpoch: retryStageEpoch,
		}
		return
	}
	if s.domainCaptureStaleFallback == nil {
		s.domainCaptureStaleFallback = make(map[uint64][]stalePublishedWriterInfo, 2)
	}
	list := s.domainCaptureStaleFallback[blockNum]
	for i := range list {
		s.domainCaptureStaleWorkVisits++
		if compareKVWriters(list[i].writer, writer) == kvWriterSame {
			if retryStageEpoch == 0 {
				list[i].retryStageEpoch = 0
			}
			return
		}
	}
	s.domainCaptureStaleWorkVisits++
	s.domainCaptureStaleFallback[blockNum] = append(list, stalePublishedWriterInfo{
		blockNum:        blockNum,
		writer:          writer,
		retryStageEpoch: retryStageEpoch,
	})
}

func (s *StateDB) clearRetryableStalePublishedWriter(blockNum uint64, writer ethdb.KeyValueWriter, retryStageEpoch uint64) {
	if s == nil || writer == nil || retryStageEpoch == 0 {
		return
	}
	if key, ok := extractLeafKVWriterFastKey(reflect.ValueOf(writer)); ok {
		if perBlock := s.domainCaptureStaleFast[blockNum]; len(perBlock) > 0 {
			s.domainCaptureStaleWorkVisits++
			if existing, exists := perBlock[key]; exists && existing.retryStageEpoch == retryStageEpoch {
				delete(perBlock, key)
				if len(perBlock) == 0 {
					delete(s.domainCaptureStaleFast, blockNum)
				}
			}
		}
		return
	}
	list := s.domainCaptureStaleFallback[blockNum]
	if len(list) == 0 {
		return
	}
	dst := 0
	for _, entry := range list {
		s.domainCaptureStaleWorkVisits++
		if entry.retryStageEpoch == retryStageEpoch && compareKVWriters(entry.writer, writer) == kvWriterSame {
			continue
		}
		list[dst] = entry
		dst++
	}
	clear(list[dst:])
	if dst == 0 {
		delete(s.domainCaptureStaleFallback, blockNum)
	} else {
		s.domainCaptureStaleFallback[blockNum] = list[:dst]
	}
}

func (s *StateDB) hasStalePublishedWriter(blockNum uint64, writer ethdb.KeyValueWriter) bool {
	return s.hasStalePublishedWriterExceptRetryEpoch(blockNum, writer, 0)
}

func (s *StateDB) hasStalePublishedWriterExceptRetryEpoch(blockNum uint64, writer ethdb.KeyValueWriter, allowRetryEpoch uint64) bool {
	if s == nil || writer == nil {
		return false
	}
	perBlockFast := s.domainCaptureStaleFast[blockNum]
	fallback := s.domainCaptureStaleFallback[blockNum]
	if len(perBlockFast) == 0 && len(fallback) == 0 {
		return false
	}
	rv := reflect.ValueOf(writer)
	if len(perBlockFast) > 0 {
		if key, ok := extractLeafKVWriterFastKey(rv); ok {
			s.domainCaptureStaleWorkVisits++
			if entry, exists := perBlockFast[key]; exists {
				if !(allowRetryEpoch != 0 && entry.retryStageEpoch == allowRetryEpoch) {
					return true
				}
			}
		} else {
			// Wrapper or non-leaf writer: check every delegated leaf writer
			// against the O(1) fast table (fail closed if delegation is cyclic).
			var delegated []reflect.Value
			ambiguous := false
			collectDelegatedKVWriters(rv, &delegated, &ambiguous, 0)
			if ambiguous {
				return true
			}
			for _, leaf := range delegated {
				if key, ok := extractLeafKVWriterFastKey(leaf); ok {
					s.domainCaptureStaleWorkVisits++
					if _, exists := perBlockFast[key]; exists {
						return true
					}
				} else {
					for _, entry := range perBlockFast {
						s.domainCaptureStaleWorkVisits++
						if compareReflectValues(reflect.ValueOf(entry.writer), leaf) != kvWriterDifferent {
							return true
						}
					}
				}
			}
		}
	}
	for _, entry := range fallback {
		s.domainCaptureStaleWorkVisits++
		rel := compareKVWriters(entry.writer, writer)
		if rel == kvWriterDifferent {
			continue
		}
		if allowRetryEpoch != 0 && rel == kvWriterSame && entry.retryStageEpoch == allowRetryEpoch {
			continue
		}
		return true
	}
	return false
}

// domainCapturePublishCheckpoint records the last genuinely published block
// history prefix so continuations (including publishedMark==0) preserve
// sequence numbers, transaction bounds, effective ownership/physical-KV/slot
// baselines, writer identity, and complete packed block history without
// overwriting already-published rows (R18-P1-02, R19-P1-02..04, R19-P2-01..02).
type domainCapturePublishCheckpoint struct {
	valid                  bool
	blockNum               uint64
	blockHash              tcommon.Hash
	writer                 ethdb.KeyValueWriter
	beginTxNum             uint64
	endTxNum               uint64
	lastTxNum              uint64
	hasLastTxNum           bool
	publishedMark          int
	publishedSeq           uint64
	hasWrittenRows         bool
	publishedNoJournal     bool
	fromCopiedPrefix       bool
	incompleteCopiedPrefix bool
	packedBlock            bool
	singlePassOnly         bool
	publishedBaseline      *domainPublishedBaseline
	packedRows             []*rawdb.StateDomainChange
}

func (cp domainCapturePublishCheckpoint) hasAcceptedState() bool {
	if !cp.valid {
		return false
	}
	if cp.hasWrittenRows || cp.publishedMark > 0 || cp.publishedNoJournal || cp.singlePassOnly {
		return true
	}
	return cp.publishedBaseline != nil && !cp.publishedBaseline.isEmpty()
}

func cloneStateDomainChangesWithVisits(src []*rawdb.StateDomainChange, visits *uint64) []*rawdb.StateDomainChange {
	if len(src) == 0 {
		return nil
	}
	out := make([]*rawdb.StateDomainChange, len(src))
	for i, ch := range src {
		if visits != nil {
			*visits++
		}
		if ch == nil {
			continue
		}
		cp := *ch
		cp.Key = bytes.Clone(ch.Key)
		cp.Prev = bytes.Clone(ch.Prev)
		cp.Next = bytes.Clone(ch.Next)
		out[i] = &cp
	}
	return out
}

func (b *domainPublishedBaseline) isKVCleared(fk flushedPhysicalKVKey) bool {
	if b == nil || len(b.kvCleared) == 0 {
		return false
	}
	keepRT, cleared := b.kvCleared[flushedAddrGenKey{addr: fk.addr, gen: fk.gen}]
	if !cleared {
		return false
	}
	return !keepRT || !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey))
}

func (b *domainPublishedBaseline) syntheticOwner(addr tcommon.Address, fallbackCopied *copiedPublishedState) (flushedSyntheticOwnerState, bool) {
	base := fallbackCopied
	if b != nil {
		if st, ok := b.syntheticOwners[addr]; ok {
			return st, true
		}
		if _, del := b.syntheticOwnersDel[addr]; del {
			return flushedSyntheticOwnerState{}, false
		}
		base = b.baseCopied
	}
	if base != nil {
		if cg, ok := base.gens[addr]; ok && cg.hasSynthetic {
			return cg.synthetic, true
		}
	}
	return flushedSyntheticOwnerState{}, false
}

func (b *domainPublishedBaseline) hasSyntheticOwners(fallbackCopied *copiedPublishedState) bool {
	base := fallbackCopied
	removed := 0
	if b != nil {
		if len(b.syntheticOwners) > 0 {
			return true
		}
		base = b.baseCopied
		removed = b.copiedSynthRemoved
	}
	return base != nil && base.syntheticCount > removed
}

func (b *domainPublishedBaseline) kvGeneration(addr tcommon.Address, fallbackCopied *copiedPublishedState) (flushedKVGenState, bool) {
	base := fallbackCopied
	if b != nil {
		if st, ok := b.gens[addr]; ok {
			return st, true
		}
		base = b.baseCopied
	}
	if base != nil {
		if cg, ok := base.gens[addr]; ok && cg.hasGen {
			return flushedKVGenState{
				origExists: true,
				origGen:    cg.gen,
				curExists:  true,
				curGen:     cg.gen,
			}, true
		}
	}
	return flushedKVGenState{}, false
}

func (b *domainPublishedBaseline) liveOwner(addr tcommon.Address, fallbackCopied *copiedPublishedState) (uint64, bool) {
	base := fallbackCopied
	if b != nil {
		if lo, ok := b.liveOwners[addr]; ok {
			return lo.gen, lo.live
		}
		base = b.baseCopied
	}
	if base != nil {
		if cg, ok := base.gens[addr]; ok && cg.liveOwner {
			return cg.liveOwnerGen, true
		}
	}
	return 0, false
}

func (b *domainPublishedBaseline) physicalKVState(fk flushedPhysicalKVKey, fallbackCopied *copiedPublishedState, copiedLookups *uint64) (flushedPhysicalKVState, bool) {
	base := fallbackCopied
	if b != nil {
		if st, ok := b.physicalKV[fk]; ok {
			return st, true
		}
		if b.isKVCleared(fk) {
			return flushedPhysicalKVState{}, false
		}
		base = b.baseCopied
	}
	if base != nil && len(base.physicalKV) > 0 {
		if copiedLookups != nil {
			*copiedLookups++
		}
		if st, ok := base.physicalKV[fk]; ok {
			return st, true
		}
	}
	return flushedPhysicalKVState{}, false
}

func (b *domainPublishedBaseline) storageSlot(sk flushedStorageSlotKey, fallbackCopied *copiedPublishedState) (tcommon.Hash, bool) {
	base := fallbackCopied
	if b != nil {
		if row, ok := b.storageSlots[sk]; ok {
			return row, true
		}
		if _, del := b.storageSlotsDel[sk]; del {
			return tcommon.Hash{}, false
		}
		if len(b.storageSlotsCleared) > 0 {
			if _, cleared := b.storageSlotsCleared[flushedAddrGenKey{addr: sk.addr, gen: sk.gen}]; cleared {
				return tcommon.Hash{}, false
			}
		}
		base = b.baseCopied
	}
	if base != nil && len(base.storageSlots) > 0 {
		if row, ok := base.storageSlots[sk]; ok {
			return row, true
		}
	}
	return tcommon.Hash{}, false
}

func (b *domainPublishedBaseline) hasAnyKV(fallbackCopied *copiedPublishedState) bool {
	base := fallbackCopied
	if b != nil {
		if len(b.kvByAddrGen) > 0 {
			return true
		}
		base = b.baseCopied
	}
	return base != nil && len(base.physicalKV) > 0
}

func (b *domainPublishedBaseline) hasAnyStorageSlots(fallbackCopied *copiedPublishedState) bool {
	base := fallbackCopied
	if b != nil {
		if len(b.storageSlotsByAG) > 0 {
			return true
		}
		base = b.baseCopied
	}
	return base != nil && len(base.storageSlots) > 0
}

func (b *domainPublishedBaseline) combinedCopiedKVClear(ag flushedAddrGenKey, ovKeepRT, ovCleared bool) (keepRT, cleared bool) {
	cleared = ovCleared
	keepRT = ovKeepRT
	if b != nil && len(b.kvCleared) > 0 {
		if fKeepRT, fCleared := b.kvCleared[ag]; fCleared {
			if !cleared {
				cleared = true
				keepRT = fKeepRT
			} else {
				keepRT = keepRT && fKeepRT
			}
		}
	}
	return keepRT, cleared
}

func (b *domainPublishedBaseline) hasGenState(ag flushedAddrGenKey, fallbackCopied *copiedPublishedState, ovKeepRT, ovKVCleared, ovSlotCleared bool, slotVisits *uint64) bool {
	base := fallbackCopied
	if b != nil {
		base = b.baseCopied
		if !ovKVCleared {
			if len(b.kvByAddrGen[ag]) > 0 {
				return true
			}
		} else if ovKeepRT {
			if _, ok := b.physicalKV[flushedPhysicalKVKey{
				addr:   ag.addr,
				gen:    ag.gen,
				domain: kvdomains.ContractRuntimeState,
				key:    string(contractStateKVKey),
			}]; ok {
				return true
			}
		}
		if !ovSlotCleared {
			if len(b.storageSlotsByAG[ag]) > 0 {
				return true
			}
		}
	}
	if base != nil {
		if len(base.kvByAddrGen[ag]) > 0 {
			keepRT, cleared := b.combinedCopiedKVClear(ag, ovKeepRT, ovKVCleared)
			if !cleared {
				return true
			}
			if keepRT {
				if _, ok := base.physicalKV[flushedPhysicalKVKey{
					addr:   ag.addr,
					gen:    ag.gen,
					domain: kvdomains.ContractRuntimeState,
					key:    string(contractStateKVKey),
				}]; ok {
					return true
				}
			}
		}
		if !ovSlotCleared && (b == nil || b.storageSlotsCleared == nil || !hasAddrGenKey(b.storageSlotsCleared, ag)) {
			slots := base.storageSlotsByAddrGen[ag]
			if len(slots) > 0 {
				if b == nil || len(b.storageSlotsDel) == 0 {
					return true
				}
				for sk := range slots {
					if slotVisits != nil {
						*slotVisits++
					}
					if _, del := b.storageSlotsDel[sk]; !del {
						return true
					}
				}
			}
		}
	}
	return false
}

func hasAddrGenKey(m map[flushedAddrGenKey]struct{}, ag flushedAddrGenKey) bool {
	_, ok := m[ag]
	return ok
}

func (b *domainPublishedBaseline) forEachKVInAddrGen(ag flushedAddrGenKey, fallbackCopied *copiedPublishedState, ov *domainChangeCollectedOverlay, visits *uint64, fn func(fk flushedPhysicalKVKey, st flushedPhysicalKVState)) {
	var keepRT, cleared bool
	if ov != nil {
		if keys := ov.kvByAddrGen[ag]; len(keys) > 0 {
			for fk := range keys {
				if visits != nil {
					*visits++
				}
				if st, ok := ov.physicalKV[fk]; ok {
					fn(fk, st)
				}
			}
		}
		keepRT, cleared = ov.kvCleared[ag]
		if cleared && !keepRT {
			return
		}
	}
	base := fallbackCopied
	if b != nil {
		base = b.baseCopied
		for _, fk := range b.kvByAddrGen[ag] {
			if visits != nil {
				*visits++
			}
			if cleared && keepRT && !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey)) {
				continue
			}
			if ov != nil {
				if _, inOv := ov.physicalKV[fk]; inOv {
					continue
				}
			}
			if st, ok := b.physicalKV[fk]; ok {
				fn(fk, st)
			}
		}
	}
	if base != nil {
		cKeepRT, cCleared := b.combinedCopiedKVClear(ag, keepRT, cleared)
		if cCleared && !cKeepRT {
			return
		}
		for fk := range base.kvByAddrGen[ag] {
			if visits != nil {
				*visits++
			}
			if cCleared && cKeepRT && !(fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey)) {
				continue
			}
			if ov != nil {
				if _, inOv := ov.physicalKV[fk]; inOv {
					continue
				}
			}
			if b != nil {
				if _, inB := b.physicalKV[fk]; inB {
					continue
				}
			}
			if st, ok := base.physicalKV[fk]; ok {
				fn(fk, st)
			}
		}
	}
}

func (b *domainPublishedBaseline) forEachStorageSlotInAddrGen(ag flushedAddrGenKey, fallbackCopied *copiedPublishedState, ov *domainChangeCollectedOverlay, visits *uint64, fn func(sk flushedStorageSlotKey, rowKey tcommon.Hash) error) error {
	if ov != nil {
		if slots := ov.storageSlotsByAG[ag]; len(slots) > 0 {
			for sk := range slots {
				if visits != nil {
					*visits++
				}
				if rowKey, ok := ov.storageSlots[sk]; ok {
					if err := fn(sk, rowKey); err != nil {
						return err
					}
				}
			}
		}
		if _, cleared := ov.storageSlotsCleared[ag]; cleared {
			return nil
		}
	}
	base := fallbackCopied
	if b != nil {
		base = b.baseCopied
		for sk := range b.storageSlotsByAG[ag] {
			if visits != nil {
				*visits++
			}
			if ov != nil {
				if _, inOv := ov.storageSlots[sk]; inOv {
					continue
				}
				if _, del := ov.storageSlotsDel[sk]; del {
					continue
				}
			}
			if rowKey, ok := b.storageSlots[sk]; ok {
				if err := fn(sk, rowKey); err != nil {
					return err
				}
			}
		}
	}
	if base != nil && (b == nil || !hasAddrGenKey(b.storageSlotsCleared, ag)) {
		for sk := range base.storageSlotsByAddrGen[ag] {
			if visits != nil {
				*visits++
			}
			if ov != nil {
				if _, inOv := ov.storageSlots[sk]; inOv {
					continue
				}
				if _, del := ov.storageSlotsDel[sk]; del {
					continue
				}
			}
			if b != nil {
				if _, inB := b.storageSlots[sk]; inB {
					continue
				}
				if _, del := b.storageSlotsDel[sk]; del {
					continue
				}
			}
			if rowKey, ok := base.storageSlots[sk]; ok {
				if err := fn(sk, rowKey); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func isEmptyPublishedDeltas(deltas []*domainPublishedDelta) bool {
	for _, d := range deltas {
		if d == nil {
			continue
		}
		if d.priorOv != nil && !isEmptyPublishedDeltas([]*domainPublishedDelta{d.priorOv}) {
			return false
		}
		if d.hadNoJournal ||
			len(d.resetClears) > 0 ||
			len(d.slotOnlyClears) > 0 ||
			len(d.physicalKV) > 0 ||
			len(d.slots) > 0 ||
			len(d.generations) > 0 ||
			len(d.syntheticOwners) > 0 ||
			len(d.liveOwners) > 0 {
			return false
		}
	}
	return true
}

func (b *domainPublishedBaseline) purgeKVAddrGen(ag flushedAddrGenKey, preserveContractRuntimeState bool, visits *uint64) {
	if keys := b.kvByAddrGen[ag]; len(keys) > 0 {
		if !preserveContractRuntimeState {
			for _, fk := range keys {
				if visits != nil {
					*visits++
				}
				delete(b.physicalKV, fk)
			}
			delete(b.kvByAddrGen, ag)
		} else {
			kept := keys[:0]
			for _, fk := range keys {
				if visits != nil {
					*visits++
				}
				if fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey) {
					kept = append(kept, fk)
					continue
				}
				delete(b.physicalKV, fk)
			}
			if len(kept) == 0 {
				delete(b.kvByAddrGen, ag)
			} else {
				clear(keys[len(kept):])
				b.kvByAddrGen[ag] = kept
			}
		}
	}
	if b.baseCopied != nil && len(b.baseCopied.kvByAddrGen[ag]) > 0 {
		if b.kvCleared == nil {
			b.kvCleared = make(map[flushedAddrGenKey]bool, 4)
		}
		if !preserveContractRuntimeState {
			b.kvCleared[ag] = false
		} else if _, already := b.kvCleared[ag]; !already {
			b.kvCleared[ag] = true
		}
	}
}

func (b *domainPublishedBaseline) purgeStorageSlotsAddrGen(ag flushedAddrGenKey, visits *uint64) {
	if slots := b.storageSlotsByAG[ag]; len(slots) > 0 {
		for sk := range slots {
			if visits != nil {
				*visits++
			}
			delete(b.storageSlots, sk)
		}
		delete(b.storageSlotsByAG, ag)
		delete(b.storageSlotsByAGCap, ag)
	}
	if b.baseCopied != nil && len(b.baseCopied.storageSlotsByAddrGen[ag]) > 0 {
		if b.storageSlotsCleared == nil {
			b.storageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
		}
		b.storageSlotsCleared[ag] = struct{}{}
	}
}

func (b *domainPublishedBaseline) deleteStorageSlot(sk flushedStorageSlotKey, visits *uint64) {
	ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
	if b.baseCopied != nil {
		if _, cleared := b.storageSlotsCleared[ag]; !cleared {
			if copiedSlots := b.baseCopied.storageSlotsByAddrGen[ag]; len(copiedSlots) > 0 {
				if b.storageSlotsCleared == nil {
					b.storageSlotsCleared = make(map[flushedAddrGenKey]struct{}, 4)
				}
				b.storageSlotsCleared[ag] = struct{}{}
				for csk := range copiedSlots {
					if visits != nil {
						*visits++
					}
					if csk == sk {
						continue
					}
					if _, alreadyLocal := b.storageSlots[csk]; alreadyLocal {
						continue
					}
					if _, alreadyDel := b.storageSlotsDel[csk]; alreadyDel {
						continue
					}
					if rowKey, ok := b.baseCopied.storageSlots[csk]; ok {
						if b.storageSlots == nil {
							b.storageSlots = make(map[flushedStorageSlotKey]tcommon.Hash, len(copiedSlots))
						}
						if b.storageSlotsByAG == nil {
							b.storageSlotsByAG = make(map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}, 4)
						}
						slots := b.storageSlotsByAG[ag]
						if slots == nil {
							slots = make(map[flushedStorageSlotKey]struct{}, len(copiedSlots))
							b.storageSlotsByAG[ag] = slots
							if b.storageSlotsByAGCap == nil {
								b.storageSlotsByAGCap = make(map[flushedAddrGenKey]int, 4)
							}
							b.storageSlotsByAGCap[ag] = len(copiedSlots)
						}
						slots[csk] = struct{}{}
						b.storageSlots[csk] = rowKey
					}
				}
				if slots := b.storageSlotsByAG[ag]; len(slots) > b.storageSlotsByAGCap[ag] {
					if b.storageSlotsByAGCap == nil {
						b.storageSlotsByAGCap = make(map[flushedAddrGenKey]int, 4)
					}
					b.storageSlotsByAGCap[ag] = len(slots)
				}
			}
		}
	}
	if visits != nil {
		*visits++
	}
	delete(b.storageSlots, sk)
	if slots := b.storageSlotsByAG[ag]; len(slots) > 0 {
		delete(slots, sk)
		if len(slots) == 0 {
			delete(b.storageSlotsByAG, ag)
			delete(b.storageSlotsByAGCap, ag)
		} else if capHint := b.storageSlotsByAGCap[ag]; capHint >= 16 && len(slots)*4 <= capHint {
			compact := make(map[flushedStorageSlotKey]struct{}, len(slots))
			for rem := range slots {
				if visits != nil {
					*visits++
				}
				compact[rem] = struct{}{}
			}
			b.storageSlotsByAG[ag] = compact
			b.storageSlotsByAGCap[ag] = len(compact)
		}
	}
}

func (b *domainPublishedBaseline) putStorageSlot(sk flushedStorageSlotKey, rowKey tcommon.Hash, visits *uint64) {
	if visits != nil {
		*visits++
	}
	if b.storageSlots == nil {
		b.storageSlots = make(map[flushedStorageSlotKey]tcommon.Hash, 4)
	}
	if b.storageSlotsByAG == nil {
		b.storageSlotsByAG = make(map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}, 4)
	}
	delete(b.storageSlotsDel, sk)
	ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
	slots := b.storageSlotsByAG[ag]
	if slots == nil {
		slots = make(map[flushedStorageSlotKey]struct{}, 4)
		b.storageSlotsByAG[ag] = slots
	}
	slots[sk] = struct{}{}
	if len(slots) > b.storageSlotsByAGCap[ag] {
		if b.storageSlotsByAGCap == nil {
			b.storageSlotsByAGCap = make(map[flushedAddrGenKey]int, 4)
		}
		b.storageSlotsByAGCap[ag] = len(slots)
	}
	b.storageSlots[sk] = rowKey
}

func (b *domainPublishedBaseline) applyDelta(d *domainPublishedDelta, visits *uint64) {
	if b == nil || d == nil {
		return
	}
	if d.priorOv != nil {
		b.applyDelta(d.priorOv, visits)
	}
	for _, clr := range d.resetClears {
		ag := flushedAddrGenKey{addr: clr.addr, gen: clr.gen}
		b.purgeKVAddrGen(ag, clr.preserveContractRuntimeState, visits)
		b.purgeStorageSlotsAddrGen(ag, visits)
	}
	for _, ag := range d.slotOnlyClears {
		b.purgeStorageSlotsAddrGen(ag, visits)
	}
	if len(d.physicalKV) > 0 {
		if b.physicalKV == nil {
			b.physicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, len(d.physicalKV))
		}
		if b.kvByAddrGen == nil {
			b.kvByAddrGen = make(map[flushedAddrGenKey][]flushedPhysicalKVKey, 4)
		}
		for _, item := range d.physicalKV {
			if visits != nil {
				*visits++
			}
			if st, ok := b.physicalKV[item.key]; ok {
				st.curExists = item.nextExists
				st.curVal = bytes.Clone(item.nextVal)
				b.physicalKV[item.key] = st
			} else {
				origExists := item.prevExists
				origVal := item.prevVal
				if !b.isKVCleared(item.key) && b.baseCopied != nil {
					if base, okBase := b.baseCopied.physicalKV[item.key]; okBase {
						origExists = base.origExists
						origVal = base.origVal
					}
				}
				b.physicalKV[item.key] = flushedPhysicalKVState{
					origExists: origExists,
					origVal:    bytes.Clone(origVal),
					curExists:  item.nextExists,
					curVal:     bytes.Clone(item.nextVal),
				}
				ag := flushedAddrGenKey{addr: item.key.addr, gen: item.key.gen}
				b.kvByAddrGen[ag] = append(b.kvByAddrGen[ag], item.key)
			}
		}
	}
	for _, item := range d.slots {
		if item.remove {
			b.deleteStorageSlot(item.key, visits)
		} else {
			b.putStorageSlot(item.key, item.rowKey, visits)
		}
	}
	if len(d.generations) > 0 {
		if b.gens == nil {
			b.gens = make(map[tcommon.Address]flushedKVGenState, len(d.generations))
		}
		for _, item := range d.generations {
			if visits != nil {
				*visits++
			}
			if st, ok := b.gens[item.addr]; ok {
				st.curExists = item.nextExists
				st.curGen = item.nextGen
				b.gens[item.addr] = st
			} else {
				b.gens[item.addr] = flushedKVGenState{
					origExists: item.prevExists,
					origGen:    item.prevGen,
					curExists:  item.nextExists,
					curGen:     item.nextGen,
				}
			}
		}
	}
	for i, item := range d.syntheticOwners {
		if visits != nil {
			*visits++
		}
		if item.remove {
			prevSt, hadSynth := b.syntheticOwner(item.addr, b.baseCopied)
			delete(b.syntheticOwners, item.addr)
			if b.syntheticOwnersDel == nil {
				b.syntheticOwnersDel = make(map[tcommon.Address]struct{}, 2)
			}
			if _, alreadyDel := b.syntheticOwnersDel[item.addr]; !alreadyDel {
				b.syntheticOwnersDel[item.addr] = struct{}{}
				if b.baseCopied != nil {
					if cg, ok := b.baseCopied.gens[item.addr]; ok && cg.hasSynthetic {
						b.copiedSynthRemoved++
					}
				}
			}
			if item.evictIfNonMaterial {
				if b.liveOwners == nil {
					b.liveOwners = make(map[tcommon.Address]flushedLiveOwnerState, 4)
				}
				b.liveOwners[item.addr] = flushedLiveOwnerState{live: false}
				if i < len(d.syntheticEvictPurged) && d.syntheticEvictPurged[i] {
					if item.hasEvictGen {
						ag := flushedAddrGenKey{addr: item.addr, gen: item.evictGen}
						b.purgeKVAddrGen(ag, false, visits)
						b.purgeStorageSlotsAddrGen(ag, visits)
					} else if hadSynth {
						ag := flushedAddrGenKey{addr: item.addr, gen: prevSt.gen}
						b.purgeKVAddrGen(ag, false, visits)
						b.purgeStorageSlotsAddrGen(ag, visits)
					}
				}
			}
		} else {
			if _, wasDel := b.syntheticOwnersDel[item.addr]; wasDel {
				delete(b.syntheticOwnersDel, item.addr)
				if b.baseCopied != nil {
					if cg, ok := b.baseCopied.gens[item.addr]; ok && cg.hasSynthetic && b.copiedSynthRemoved > 0 {
						b.copiedSynthRemoved--
					}
				}
			}
			if b.syntheticOwners == nil {
				b.syntheticOwners = make(map[tcommon.Address]flushedSyntheticOwnerState, 4)
			}
			b.syntheticOwners[item.addr] = cloneFlushedSyntheticOwnerState(item.state)
			if b.liveOwners == nil {
				b.liveOwners = make(map[tcommon.Address]flushedLiveOwnerState, 4)
			}
			b.liveOwners[item.addr] = flushedLiveOwnerState{live: true, gen: item.state.gen}
		}
	}
	if len(d.liveOwners) > 0 {
		if b.liveOwners == nil {
			b.liveOwners = make(map[tcommon.Address]flushedLiveOwnerState, len(d.liveOwners))
		}
		for _, item := range d.liveOwners {
			if visits != nil {
				*visits++
			}
			b.liveOwners[item.addr] = item.state
		}
	}
}

type dirtySynthEntry struct {
	addr tcommon.Address
	rev  uint64
}

type singlePassAccountHashState struct {
	exists bool
	size   int
	hash   uint64
}

type pendingSinglePassAccountHash struct {
	addr  tcommon.Address
	state singlePassAccountHashState
}

func singlePassAccountLatestHash(exists bool, data []byte) singlePassAccountHashState {
	if !exists {
		return singlePassAccountHashState{}
	}
	return singlePassAccountHashState{
		exists: true,
		size:   len(data),
		hash:   maphash.Bytes(singlePassAccountHashSeed, data),
	}
}

type domainChangeSetCapture struct {
	writer                         ethdb.KeyValueWriter
	blockNum                       uint64
	blockHash                      tcommon.Hash
	beginTxNum                     uint64
	endTxNum                       uint64
	txNum                          uint64
	seq                            uint64
	journalMark                    int
	flushedJournalMark             int
	revertedPastAccepted           bool
	revertedAcceptedMark           int
	revertedToMark                 int
	reconstructPrefixPending       bool
	reconstructStartMark           int
	captureAtCommit                bool
	enabled                        bool
	implicitInitErr                error
	invalidTxNumErr                error
	attemptedCommitWrite           bool
	scratch                        *domainChangeCollectScratch
	arena                          *domainChangeBlockArena
	flushedValSlab                 []byte
	flushedValSlabs                [][]byte
	flushedPhysicalKV              map[flushedPhysicalKVKey]flushedPhysicalKVState
	flushedKVByAddrGenHead         map[flushedAddrGenKey]int32
	flushedKVByAddrGenPool         []flushedKVAddrGenNode
	flushedKVCleared               map[flushedAddrGenKey]bool
	flushedStorageSlots            map[flushedStorageSlotKey]int32
	flushedStorageSlotsDel         map[flushedStorageSlotKey]struct{}
	flushedStorageSlotHeads        map[flushedAddrGenKey]int32
	flushedStorageSlotNodes        []flushedStorageSlotNode
	flushedStorageSlotFreeHead     int32
	flushedStorageSlotsCleared     map[flushedAddrGenKey]struct{}
	flushedKVGenerations           map[tcommon.Address]flushedKVGenState
	flushedSyntheticOwners         map[tcommon.Address]flushedSyntheticOwnerState
	flushedSyntheticOwnersDel      map[tcommon.Address]struct{}
	flushedCopiedSynthRemoved      int
	flushedLiveOwners              map[tcommon.Address]flushedLiveOwnerState
	dirtySyntheticOwners           map[tcommon.Address]uint64
	dirtySyntheticRev              uint64
	pendingFlushedPhysicalKV       []pendingFlushedPhysicalKV
	pendingFlushedSlots            []pendingFlushedStorageSlot
	pendingFlushedGenerations      []pendingFlushedKVGen
	pendingFlushedGenMap           map[tcommon.Address]pendingFlushedKVGen
	pendingResetClears             []pendingFlushedGenClear
	pendingSyntheticOwners         []pendingSyntheticOwnerUpdate
	pendingSyntheticOwnerMap       map[tcommon.Address]pendingSyntheticOwnerUpdate
	pendingLiveOwners              []pendingLiveOwnerUpdate
	pendingLiveOwnerMap            map[tcommon.Address]pendingLiveOwnerUpdate
	pendingProcessedDirtySynth     []dirtySynthEntry
	flushedKVLookupVisits          uint64
	copiedPhysicalKVLookups        uint64
	copiedSynthOwnerChecks         uint64
	flushedSlotSecondaryVisits     uint64
	dirtyStorageScanVisits         uint64
	checkpointWorkVisits           uint64
	v0AliasVisits                  uint64
	pendingSlotRestages            uint64
	deletedGenDedupChecks          uint64
	discardFilterVisits            uint64
	synthDisappearChecks           uint64
	synthDirtyLookupVisits         uint64
	dirtySynthCandidateVisits      uint64
	journalScanEntries             uint64
	overlayTempRewindFrames        uint64
	overlayTempRewindEntries       uint64
	overlayTempRewindRetiredDirty  uint64
	collectedOverlay               *domainChangeCollectedOverlay
	hasPendingCollected            bool
	pendingIsEarlierPreview        bool
	pendingCollectStart            int
	pendingCollectEnd              int
	pendingCollectEndSeq           uint64
	pendingCollectTxNum            uint64
	hasPendingCollectTxNum         bool
	hasUnacceptedPreviewMark       bool
	earliestUnacceptedPreviewStart int
	latestUnacceptedPreviewEnd     int
	inPreview                      bool
	flushedSinglePassAccountHashes map[tcommon.Address]singlePassAccountHashState
	pendingSinglePassAccountHashes []pendingSinglePassAccountHash
	lastCollectedStartMark         int
	oversizedMaps                  bool
}

type flushedKVAddrGenNode struct {
	key  flushedPhysicalKVKey
	next int32
}

type flushedStorageSlotNode struct {
	key    flushedStorageSlotKey
	rowKey tcommon.Hash
	prev   int32
	next   int32
}

const (
	domainChangeReuseMaxMapEntries = 4096
	domainChangeReuseMaxSliceCap   = 1024
	flushedValSlabInitCap          = 32 << 10
	flushedValSlabMaxRetainCap     = 256 << 10
)

// copyFlushedVal copies src into a capture-owned byte slab whose lifetime
// matches flushedPhysicalKV (released/reused strictly at resetForReuse). Unlike
// domainChangeBlockArena, it is never detached or recycled by FlushFinal /
// async commit, and eliminates per-row bytes.Clone heap allocations.
func (c *domainChangeSetCapture) copyFlushedVal(src []byte) []byte {
	if src == nil {
		return nil
	}
	if len(src) == 0 {
		return []byte{}
	}
	n := len(src)
	if n > cap(c.flushedValSlab)-len(c.flushedValSlab) {
		if c.flushedValSlab != nil {
			c.flushedValSlabs = append(c.flushedValSlabs, c.flushedValSlab)
		}
		nextCap := flushedValSlabInitCap
		if prevCap := cap(c.flushedValSlab); prevCap > 0 {
			nextCap = min(prevCap*2, flushedValSlabMaxRetainCap)
		}
		if n > nextCap {
			nextCap = n
		}
		c.flushedValSlab = make([]byte, 0, nextCap)
	}
	start := len(c.flushedValSlab)
	c.flushedValSlab = append(c.flushedValSlab, src...)
	return c.flushedValSlab[start : start+n : start+n]
}

// copyFlushedKey copies a physical KV key into the capture-owned byte slab and
// returns a string view with the exact same lifetime as flushedValSlab
// (released/reused strictly at resetForReuse). Every escape boundary out of
// domainChangeSetCapture (checkpoint delta, collected overlay, StateDB.Copy)
// clones via cloneFlushedPhysicalKVKey so no slab-backed string can outlive
// resetForReuse.
func (c *domainChangeSetCapture) copyFlushedKey(src []byte) string {
	if len(src) == 0 {
		return ""
	}
	b := c.copyFlushedVal(src)
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (c *domainChangeSetCapture) addFlushedKVAddrGen(ag flushedAddrGenKey, fk flushedPhysicalKVKey) {
	if c.flushedKVByAddrGenHead == nil {
		c.flushedKVByAddrGenHead = make(map[flushedAddrGenKey]int32, 4)
	}
	prevHead, ok := c.flushedKVByAddrGenHead[ag]
	if !ok {
		prevHead = -1
	}
	idx := int32(len(c.flushedKVByAddrGenPool))
	c.flushedKVByAddrGenPool = append(c.flushedKVByAddrGenPool, flushedKVAddrGenNode{
		key:  fk,
		next: prevHead,
	})
	c.flushedKVByAddrGenHead[ag] = idx
}

func (c *domainChangeSetCapture) hasFlushedKVAddrGen(ag flushedAddrGenKey) bool {
	if len(c.flushedKVByAddrGenHead) == 0 {
		return false
	}
	_, ok := c.flushedKVByAddrGenHead[ag]
	return ok
}

func (c *domainChangeSetCapture) getFlushedStorageSlot(sk flushedStorageSlotKey) (tcommon.Hash, bool) {
	if len(c.flushedStorageSlots) == 0 {
		return tcommon.Hash{}, false
	}
	idx, ok := c.flushedStorageSlots[sk]
	if !ok {
		return tcommon.Hash{}, false
	}
	return c.flushedStorageSlotNodes[idx].rowKey, true
}

func (c *domainChangeSetCapture) setFlushedStorageSlot(sk flushedStorageSlotKey, rowKey tcommon.Hash) {
	if c.flushedStorageSlots == nil {
		c.flushedStorageSlots = make(map[flushedStorageSlotKey]int32, 4)
	}
	if idx, exists := c.flushedStorageSlots[sk]; exists {
		c.flushedStorageSlotNodes[idx].rowKey = rowKey
		return
	}
	var idx int32
	if c.flushedStorageSlotFreeHead != 0 {
		idx = c.flushedStorageSlotFreeHead - 1
		nextFree := c.flushedStorageSlotNodes[idx].next
		if nextFree >= 0 {
			c.flushedStorageSlotFreeHead = nextFree + 1
		} else {
			c.flushedStorageSlotFreeHead = 0
		}
	} else {
		idx = int32(len(c.flushedStorageSlotNodes))
		c.flushedStorageSlotNodes = append(c.flushedStorageSlotNodes, flushedStorageSlotNode{})
	}
	ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
	if c.flushedStorageSlotHeads == nil {
		c.flushedStorageSlotHeads = make(map[flushedAddrGenKey]int32, 4)
	}
	oldHead, hasHead := c.flushedStorageSlotHeads[ag]
	if !hasHead {
		oldHead = -1
	} else {
		c.flushedStorageSlotNodes[oldHead].prev = idx
	}
	c.flushedStorageSlotNodes[idx] = flushedStorageSlotNode{
		key:    sk,
		rowKey: rowKey,
		prev:   -1,
		next:   oldHead,
	}
	c.flushedStorageSlotHeads[ag] = idx
	c.flushedStorageSlots[sk] = idx
}

func (c *domainChangeSetCapture) deleteFlushedStorageSlotLocal(sk flushedStorageSlotKey) {
	if len(c.flushedStorageSlots) == 0 {
		return
	}
	idx, ok := c.flushedStorageSlots[sk]
	if !ok {
		return
	}
	delete(c.flushedStorageSlots, sk)
	node := c.flushedStorageSlotNodes[idx]
	ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
	if node.prev >= 0 {
		c.flushedStorageSlotNodes[node.prev].next = node.next
	} else if node.next >= 0 {
		c.flushedStorageSlotHeads[ag] = node.next
	} else {
		delete(c.flushedStorageSlotHeads, ag)
	}
	if node.next >= 0 {
		c.flushedStorageSlotNodes[node.next].prev = node.prev
	}
	nextFree := int32(-1)
	if c.flushedStorageSlotFreeHead != 0 {
		nextFree = c.flushedStorageSlotFreeHead - 1
	}
	c.flushedStorageSlotNodes[idx] = flushedStorageSlotNode{prev: -1, next: nextFree}
	c.flushedStorageSlotFreeHead = idx + 1
}

func (c *domainChangeSetCapture) purgeFlushedStorageSlotsAddrGenLocal(ag flushedAddrGenKey) {
	if len(c.flushedStorageSlotHeads) == 0 {
		return
	}
	head, ok := c.flushedStorageSlotHeads[ag]
	if !ok {
		return
	}
	delete(c.flushedStorageSlotHeads, ag)
	for idx := head; idx >= 0; {
		c.flushedSlotSecondaryVisits++
		node := c.flushedStorageSlotNodes[idx]
		next := node.next
		delete(c.flushedStorageSlots, node.key)
		nextFree := int32(-1)
		if c.flushedStorageSlotFreeHead != 0 {
			nextFree = c.flushedStorageSlotFreeHead - 1
		}
		c.flushedStorageSlotNodes[idx] = flushedStorageSlotNode{prev: -1, next: nextFree}
		c.flushedStorageSlotFreeHead = idx + 1
		idx = next
	}
}

func (c *domainChangeSetCapture) hasFlushedStorageSlotAddrGen(ag flushedAddrGenKey) bool {
	if len(c.flushedStorageSlotHeads) == 0 {
		return false
	}
	_, ok := c.flushedStorageSlotHeads[ag]
	return ok
}

func (c *domainChangeSetCapture) flushedStorageSlotCount(ag flushedAddrGenKey) int {
	head, ok := c.flushedStorageSlotHeads[ag]
	if !ok {
		return 0
	}
	count := 0
	for idx := head; idx >= 0; idx = c.flushedStorageSlotNodes[idx].next {
		count++
	}
	return count
}

func (c *domainChangeSetCapture) hasFlushedStorageSlotInAddrGen(ag flushedAddrGenKey, sk flushedStorageSlotKey) bool {
	if sk.addr != ag.addr || sk.gen != ag.gen {
		return false
	}
	_, ok := c.flushedStorageSlots[sk]
	return ok
}

func resetMapForReuse[K comparable, V any](m map[K]V, maxEntries int) map[K]V {
	if m == nil || len(m) > maxEntries {
		return nil
	}
	if len(m) > 0 {
		clear(m)
	}
	return m
}

func resetSliceForReuse[T any](s []T, maxCap int) []T {
	if cap(s) == 0 || cap(s) > maxCap {
		return nil
	}
	if len(s) > 0 {
		clear(s)
	}
	return s[:0]
}

func (c *domainChangeSetCapture) noteMapOversized() {
	if c.oversizedMaps {
		return
	}
	if len(c.flushedPhysicalKV) > domainChangeReuseMaxMapEntries ||
		len(c.flushedKVByAddrGenHead) > domainChangeReuseMaxMapEntries ||
		len(c.flushedKVByAddrGenPool) > domainChangeReuseMaxMapEntries ||
		len(c.flushedKVCleared) > domainChangeReuseMaxMapEntries ||
		len(c.flushedStorageSlots) > domainChangeReuseMaxMapEntries ||
		len(c.flushedStorageSlotsDel) > domainChangeReuseMaxMapEntries ||
		len(c.flushedStorageSlotHeads) > domainChangeReuseMaxMapEntries ||
		len(c.flushedStorageSlotNodes) > domainChangeReuseMaxMapEntries ||
		len(c.flushedStorageSlotsCleared) > domainChangeReuseMaxMapEntries ||
		len(c.flushedKVGenerations) > domainChangeReuseMaxMapEntries ||
		len(c.flushedSyntheticOwners) > domainChangeReuseMaxMapEntries ||
		len(c.flushedSyntheticOwnersDel) > domainChangeReuseMaxMapEntries ||
		len(c.flushedLiveOwners) > domainChangeReuseMaxMapEntries ||
		len(c.dirtySyntheticOwners) > domainChangeReuseMaxMapEntries ||
		len(c.pendingFlushedGenMap) > domainChangeReuseMaxMapEntries ||
		len(c.pendingSyntheticOwnerMap) > domainChangeReuseMaxMapEntries ||
		len(c.pendingLiveOwnerMap) > domainChangeReuseMaxMapEntries ||
		len(c.flushedSinglePassAccountHashes) > domainChangeReuseMaxMapEntries {
		c.oversizedMaps = true
	}
}

// resetForReuse returns a freshly zeroed domainChangeSetCapture while
// preserving bounded, cleared map and slice backing storage across blocks on
// the reused-StateDB sync path. Oversized structures from outlier blocks
// (including maps that exceeded the retention cap earlier in the block and
// later shrank via deletion/purge) are dropped so they cannot pin heap memory.
func (c *domainChangeSetCapture) resetForReuse() domainChangeSetCapture {
	if c.oversizedMaps {
		return domainChangeSetCapture{
			scratch: c.scratch,
		}
	}
	var reusedValSlab []byte
	if cap(c.flushedValSlab) > 0 && cap(c.flushedValSlab) <= flushedValSlabMaxRetainCap {
		reusedValSlab = c.flushedValSlab[:0]
	} else if len(c.flushedValSlabs) > 0 && cap(c.flushedValSlabs[0]) <= flushedValSlabMaxRetainCap {
		reusedValSlab = c.flushedValSlabs[0][:0]
	}
	return domainChangeSetCapture{
		scratch:                        c.scratch,
		flushedValSlab:                 reusedValSlab,
		flushedPhysicalKV:              resetMapForReuse(c.flushedPhysicalKV, domainChangeReuseMaxMapEntries),
		flushedKVByAddrGenHead:         resetMapForReuse(c.flushedKVByAddrGenHead, domainChangeReuseMaxMapEntries),
		flushedKVByAddrGenPool:         resetSliceForReuse(c.flushedKVByAddrGenPool, domainChangeReuseMaxMapEntries),
		flushedKVCleared:               resetMapForReuse(c.flushedKVCleared, domainChangeReuseMaxMapEntries),
		flushedStorageSlots:            resetMapForReuse(c.flushedStorageSlots, domainChangeReuseMaxMapEntries),
		flushedStorageSlotsDel:         resetMapForReuse(c.flushedStorageSlotsDel, domainChangeReuseMaxMapEntries),
		flushedStorageSlotHeads:        resetMapForReuse(c.flushedStorageSlotHeads, domainChangeReuseMaxMapEntries),
		flushedStorageSlotNodes:        resetSliceForReuse(c.flushedStorageSlotNodes, domainChangeReuseMaxMapEntries),
		flushedStorageSlotsCleared:     resetMapForReuse(c.flushedStorageSlotsCleared, domainChangeReuseMaxMapEntries),
		flushedKVGenerations:           resetMapForReuse(c.flushedKVGenerations, domainChangeReuseMaxMapEntries),
		flushedSyntheticOwners:         resetMapForReuse(c.flushedSyntheticOwners, domainChangeReuseMaxMapEntries),
		flushedSyntheticOwnersDel:      resetMapForReuse(c.flushedSyntheticOwnersDel, domainChangeReuseMaxMapEntries),
		flushedLiveOwners:              resetMapForReuse(c.flushedLiveOwners, domainChangeReuseMaxMapEntries),
		dirtySyntheticOwners:           resetMapForReuse(c.dirtySyntheticOwners, domainChangeReuseMaxMapEntries),
		pendingFlushedPhysicalKV:       resetSliceForReuse(c.pendingFlushedPhysicalKV, domainChangeReuseMaxSliceCap),
		pendingFlushedSlots:            resetSliceForReuse(c.pendingFlushedSlots, domainChangeReuseMaxSliceCap),
		pendingFlushedGenerations:      resetSliceForReuse(c.pendingFlushedGenerations, domainChangeReuseMaxSliceCap),
		pendingFlushedGenMap:           resetMapForReuse(c.pendingFlushedGenMap, domainChangeReuseMaxMapEntries),
		pendingResetClears:             resetSliceForReuse(c.pendingResetClears, domainChangeReuseMaxSliceCap),
		pendingSyntheticOwners:         resetSliceForReuse(c.pendingSyntheticOwners, domainChangeReuseMaxSliceCap),
		pendingSyntheticOwnerMap:       resetMapForReuse(c.pendingSyntheticOwnerMap, domainChangeReuseMaxMapEntries),
		pendingLiveOwners:              resetSliceForReuse(c.pendingLiveOwners, domainChangeReuseMaxSliceCap),
		pendingLiveOwnerMap:            resetMapForReuse(c.pendingLiveOwnerMap, domainChangeReuseMaxMapEntries),
		pendingProcessedDirtySynth:     resetSliceForReuse(c.pendingProcessedDirtySynth, domainChangeReuseMaxSliceCap),
		flushedSinglePassAccountHashes: resetMapForReuse(c.flushedSinglePassAccountHashes, domainChangeReuseMaxMapEntries),
		pendingSinglePassAccountHashes: resetSliceForReuse(c.pendingSinglePassAccountHashes, domainChangeReuseMaxSliceCap),
	}
}

func isSyntheticOwnerAccountCandidate(obj *stateObject) bool {
	return obj != nil && !obj.deleted && !obj.selfDestructed &&
		obj.blockStartLatestLoaded && !obj.blockStartLatestExists &&
		!obj.created && !obj.accountDirty && !obj.codeDirty && !obj.accountKVGenerationDirty
}

func (s *StateDB) isUnpublishedSyntheticOwner(addr tcommon.Address, obj *stateObject) bool {
	if s == nil || !isSyntheticOwnerAccountCandidate(obj) {
		return false
	}
	if _, published := s.effectiveCurrentSyntheticOwner(addr); published {
		return false
	}
	return true
}

func (s *StateDB) markFlushedSyntheticOwnerDirty(addr tcommon.Address) {
	if s == nil {
		return
	}
	tracked := false
	if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview && len(s.changeSet.pendingSyntheticOwnerMap) > 0 {
		s.changeSet.synthDirtyLookupVisits++
		if item, ok := s.changeSet.pendingSyntheticOwnerMap[addr]; ok {
			if item.remove {
				return
			}
			tracked = true
		}
	}
	if !tracked && s.changeSet.collectedOverlay != nil {
		ov := s.changeSet.collectedOverlay
		if len(ov.syntheticOwners) > 0 {
			s.changeSet.synthDirtyLookupVisits++
			if _, ok := ov.syntheticOwners[addr]; ok {
				tracked = true
			}
		}
		if !tracked && len(ov.syntheticOwnersDel) > 0 {
			s.changeSet.synthDirtyLookupVisits++
			if _, del := ov.syntheticOwnersDel[addr]; del {
				return
			}
		}
	}
	if !tracked && len(s.changeSet.flushedSyntheticOwners) > 0 {
		s.changeSet.synthDirtyLookupVisits++
		_, tracked = s.changeSet.flushedSyntheticOwners[addr]
	}
	if !tracked && len(s.changeSet.flushedSyntheticOwnersDel) > 0 {
		s.changeSet.synthDirtyLookupVisits++
		if _, del := s.changeSet.flushedSyntheticOwnersDel[addr]; del {
			return
		}
	}
	if !tracked && s.copiedPublished != nil && s.copiedPublished.syntheticCount > s.changeSet.flushedCopiedSynthRemoved {
		s.changeSet.synthDirtyLookupVisits++
		if cg, ok := s.copiedPublished.gens[addr]; ok && cg.hasSynthetic {
			tracked = true
		}
	}
	if !tracked {
		return
	}
	if s.changeSet.dirtySyntheticOwners == nil {
		s.changeSet.dirtySyntheticOwners = make(map[tcommon.Address]uint64, 4)
	}
	s.changeSet.dirtySyntheticRev++
	s.changeSet.dirtySyntheticOwners[addr] = s.changeSet.dirtySyntheticRev
	if len(s.changeSet.dirtySyntheticOwners) > domainChangeReuseMaxMapEntries {
		s.changeSet.oversizedMaps = true
	}
}

func (c *domainChangeSetCapture) ensureArena() *domainChangeBlockArena {
	if c.arena == nil {
		c.arena = acquireDomainChangeBlockArena()
	}
	return c.arena
}

func (s *StateDB) detachDomainChangeArena() *domainChangeBlockArena {
	if s == nil {
		return nil
	}
	arena := s.changeSet.arena
	s.changeSet.arena = nil
	return arena
}

// AccountSnapshot is a compact view of the account envelope needed to hydrate
// a state object without re-reading account latest rows. It intentionally
// carries the generic-KV generation and code hash alongside the account proto.
type AccountSnapshot struct {
	Account             *types.Account
	AccountProto        []byte
	AccountKVRoot       tcommon.Hash
	AccountKVGeneration uint64
	CodeHash            tcommon.Hash
}

// New creates a flat-domain StateDB from the given CommitmentDomain root.
func New(root tcommon.Hash, db *Database) (*StateDB, error) {
	if root == tcommon.Hash(ethtypes.EmptyRootHash) || root == (tcommon.Hash{}) {
		if err := rawdb.InitializeStateCommitment(db.DiskDB()); err != nil {
			return nil, err
		}
		head, present, err := rawdb.ReadStateCommitmentHead(db.DiskDB())
		if err != nil {
			return nil, err
		}
		if !present {
			return nil, rawdb.ErrStateCommitmentHead
		}
		root = head.Root
	}
	return &StateDB{
		db:              db,
		stateObjects:    make(map[tcommon.Address]*stateObject),
		witnesses:       make(map[tcommon.Address]*types.Witness),
		dirtyWitnesses:  make(map[tcommon.Address]struct{}),
		txFinalizeDirty: make(map[tcommon.Address]struct{}),
		dirtyObjects:    make(map[tcommon.Address]struct{}),
		journal:         newJournal(),
		dynProps:        NewDynamicProperties(),
		originRoot:      ethcommon.Hash(root),
		codeStore:       newDefaultStateCodeStore(db),
	}, nil
}

// Error returns the first durable-state access error observed by this view.
// It intentionally survives journal reverts: reverting mutations cannot repair
// a corrupt or unreadable rooted row.
func (s *StateDB) Error() error {
	if s == nil {
		return nil
	}
	return s.dbErr
}

func (s *StateDB) setError(err error) {
	if s != nil && err != nil && s.dbErr == nil {
		s.dbErr = err
	}
}

// recordStateError makes a durable-state read, decode or write failure sticky
// while returning the same contextual error to strict callers. State mutations
// may be journal-reverted, but a corrupt or unreadable rooted row cannot be
// repaired by continuing the transaction with a zero-value substitute.
func (s *StateDB) recordStateError(context string, err error) error {
	if err == nil {
		return nil
	}
	wrapped := fmt.Errorf("%s: %w", context, err)
	s.setError(wrapped)
	return wrapped
}

// latchStoreError also covers callers that handle a failed operation as
// a TVM soft failure. The first storage error survives frame rollback.
func (s *StateDB) latchStoreError(operation string, err *error) {
	if *err != nil && s.Error() == nil {
		s.recordStateError(operation, *err)
	}
}

// NewFlat is an explicit alias for New. New databases have only one state
// layout: flat latest domains plus CommitmentDomain.
func NewFlat(root tcommon.Hash, db *Database) (*StateDB, error) {
	return New(root, db)
}

// SetAccountKVIndexStore overrides the physical latest-state index view used
// by account-KV iteration and commit-time index writes. Block execution passes
// the blockbuffer here so unsolidified latest rows are fork-rewindable.
func (s *StateDB) SetAccountKVIndexStore(store interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}) {
	// Canonical range execution rebinds its same blockbuffer before every
	// block. That pointer still names the same live view, whose writes already
	// invalidate affected cache rows; discarding here would defeat cross-block
	// residency. Value wrappers are conservatively treated as new views, and
	// must not reach interface equality because they may be non-comparable.
	if s.activeAtomicScope != nil {
		if reader, ok := s.accountKVLatestReader.(*commitScopeLatestReader); ok && reader.atomicScope != nil {
			base := reader.atomicScope.atomicBase
			typ := reflect.TypeOf(store)
			if typ != nil && typ.Kind() == reflect.Pointer && reflect.TypeOf(base) == typ && base == store {
				return
			}
		}
	}
	_, historical := s.flatLatestReader.(historicalLatestView)
	if historical {
		s.flatLatestReader = nil
		s.accountKVLatestReader = nil
		s.accountKVLatestIterator = nil
	}
	storeType := reflect.TypeOf(store)
	sameView := !historical && storeType != nil && storeType.Kind() == reflect.Pointer &&
		reflect.TypeOf(s.accountKVIndexStore) == storeType && s.accountKVIndexStore == store
	if !sameView {
		s.clearLegacyDelegationCache()
		s.clearLegacyStorageRowCache()
		s.evictCleanViewObjects()
		s.oldRewardVICache = nil
		if s.borrowedAtomicBuffer {
			s.borrowedAtomicBuffer = false
			checkBorrowedScope := func(r *commitScopeLatestReader) bool {
				if r == nil || r.atomicScope == nil || r.atomicScope == s.activeAtomicScope {
					return false
				}
				if r.atomicScope.atomicPending || r.atomicScope.atomicUnflushed || r.atomicScope.commits != s.borrowedAtomicCommits {
					s.copiedFromUnflushedAtomicScope = true
				}
				return true
			}
			if reader, ok := s.accountKVLatestReader.(*commitScopeLatestReader); ok && checkBorrowedScope(reader) {
				s.accountKVLatestReader = nil
			}
			if iter, ok := s.accountKVLatestIterator.(*commitScopeLatestReader); ok && checkBorrowedScope(iter) {
				s.accountKVLatestIterator = nil
			}
			if flr, ok := s.flatLatestReader.(*commitScopeLatestReader); ok && checkBorrowedScope(flr) {
				s.flatLatestReader = nil
			}
			s.borrowedAtomicCommits = 0
		}
	}
	s.accountKVIndexStore = store
}

// hasUnflushedAtomicScopeHeritage reports whether this copy originated from an
// unflushed or pending standalone atomic commit scope, or currently borrows a
// scope whose private buffer has pending, unflushed, or post-copy commits.
func (s *StateDB) hasUnflushedAtomicScopeHeritage() bool {
	if s == nil {
		return false
	}
	if s.copiedFromUnflushedAtomicScope {
		return true
	}
	if !s.borrowedAtomicBuffer {
		return false
	}
	checkBorrowedScope := func(r *commitScopeLatestReader) bool {
		return r != nil && r.atomicScope != nil && r.atomicScope != s.activeAtomicScope &&
			(r.atomicScope.atomicPending || r.atomicScope.atomicUnflushed || r.atomicScope.commits != s.borrowedAtomicCommits)
	}
	if reader, ok := s.accountKVLatestReader.(*commitScopeLatestReader); ok && checkBorrowedScope(reader) {
		return true
	}
	if iter, ok := s.accountKVLatestIterator.(*commitScopeLatestReader); ok && checkBorrowedScope(iter) {
		return true
	}
	if flr, ok := s.flatLatestReader.(*commitScopeLatestReader); ok && checkBorrowedScope(flr) {
		return true
	}
	return false
}

func (s *StateDB) evictCleanViewObjects() {
	s.lastStateObject = nil
	for addr, obj := range s.stateObjects {
		if obj == nil || !obj.dirty {
			delete(s.stateObjects, addr)
		}
	}
	for addr := range s.witnesses {
		if _, dirty := s.dirtyWitnesses[addr]; !dirty {
			delete(s.witnesses, addr)
		}
	}
	if !s.hasExplicitBlackholeAddr {
		s.blackholeAddrCached = false
	}
	s.shieldedBest = shieldedBestCache{}
}

func (s *StateDB) clearLegacyStorageRowCache() {
	if s == nil {
		return
	}
	for _, obj := range s.stateObjects {
		if obj != nil {
			if len(obj.dirtyStorage) == 0 {
				obj.releaseStorage()
			} else {
				for k := range obj.storage {
					if _, dirty := obj.dirtyStorage[k]; !dirty {
						delete(obj.storage, k)
					}
				}
			}
			obj.releaseLegacyStorageRows()
			obj.storageCacheHits = 0
			obj.storageCacheTier = 0
			obj.demotedSlots = 0
			obj.demotedSeq = 0
			obj.codeReadOnly = nil
			obj.codeReadOnlyHash = tcommon.Hash{}
			if !obj.contractMetaDirty {
				obj.contractMeta = nil
				obj.contractMetaEncoded = nil
			}
			obj.contractRuntime = ContractRuntimeMetadata{}
			obj.contractRuntimeLoaded = false
			obj.contractRuntimeExists = false
			obj.invalidateStorageKeyLayout()
			clearCleanSplitDomainCaches(obj)
		}
	}
	if len(s.contractRuntimeCache) > 0 {
		clear(s.contractRuntimeCache)
	}
	if len(s.defaultPermissionMissCache) > 0 {
		clear(s.defaultPermissionMissCache)
	}
	// Release warm bank buckets immediately; storePermissionCache replaces this
	// map on rotation rather than inserting into it directly.
	s.defaultPermissionMissCachePrev = nil
	s.clearLegacyDelegationCache()
	s.clearCleanAccountCache()
	s.resetStorageCacheTierTracking()
	s.clearAssetReadCaches()
	s.shieldedBest = shieldedBestCache{}
	s.genesisWitnessDB = nil
	s.genesisWitnesses = nil
}

func (s *StateDB) clearAssetReadCaches() {
	if s == nil {
		return
	}
	if len(s.assetStaticCache) > 0 {
		clear(s.assetStaticCache)
	}
	if len(s.assetBandwidthCache) > 0 {
		clear(s.assetBandwidthCache)
	}
}

func (s *StateDB) evictCleanAccount(addr tcommon.Address) {
	if s == nil {
		return
	}
	if len(s.cleanAccountCache) > 0 {
		if obj, ok := s.cleanAccountCache[addr]; ok {
			delete(s.cleanAccountCache, addr)
			clearAccountFrozenBandwidthCache(obj)
			s.releaseStateObject(obj)
		}
	}
	if len(s.cleanAccountCachePrev) > 0 {
		if obj, ok := s.cleanAccountCachePrev[addr]; ok {
			delete(s.cleanAccountCachePrev, addr)
			clearAccountFrozenBandwidthCache(obj)
			s.releaseStateObject(obj)
		}
	}
}

func (s *StateDB) clearCleanAccountCache() {
	if s == nil {
		return
	}
	s.releaseStateObjectMap(s.cleanAccountCache)
	s.releaseStateObjectMap(s.cleanAccountCachePrev)
	s.cleanAccountCachePrev = nil
}

func prepareCleanAccountForDemotion(obj *stateObject, retainStorage bool) bool {
	if obj == nil || obj.account == nil ||
		obj.dirty || obj.deleted || obj.created || obj.wrapperEscaped ||
		obj.accountDirty || obj.codeDirty || obj.contractMetaDirty ||
		obj.accountKVGenerationDirty || obj.selfDestructed ||
		obj.overrideClearedStorage ||
		obj.address == tcommon.SystemAccountAddress {
		return false
	}
	// Release bulky per-object maps and transient buffers so the 2-gen clean
	// cache stays strictly memory-bounded across #0-#88M+. Eligible warm
	// contracts optionally retain their pointer-free noscan storage cache
	// under StateDB's 524,288-slot global FIFO budget.
	if !retainStorage {
		obj.releaseStorage()
		obj.releaseLegacyStorageRows()
	}
	obj.releaseDirtyStorage()
	obj.releaseKVDirty()
	obj.accountProto = nil
	obj.accountProtoLoaded = false
	obj.code = nil
	obj.codeReadOnly = nil
	obj.codeReadOnlyHash = tcommon.Hash{}
	obj.contractMeta = nil
	if !retainStorage {
		obj.contractRuntime = ContractRuntimeMetadata{}
		obj.contractRuntimeLoaded = false
		obj.contractRuntimeExists = false
		obj.invalidateStorageKeyLayout()
	} else {
		obj.dropNon32LegacyRowsForDemotion()
		if obj.storageLayoutFromMeta || obj.storageLayoutTrxHashLen == 0xff {
			// Enforce storage_key.go's layout-transition invariant on logical
			// obj.storage while preserving layout-independent physical
			// legacyStorageRows.
			obj.invalidateStorageKeyLayout()
		}
	}
	obj.legacyDelegation = nil
	obj.trc10PointDomain = 0
	obj.trc10PointKey = ""
	obj.trc10PointValue = 0
	obj.trc10PointExists = false
	obj.trc10PointLoaded = false

	// Unconditionally strip all non-canonical split-domain proto subfields
	// (even if a prior KV write or revert cleared *Loaded without clearing pb.*)
	// and release pooled canonical frozen-bandwidth slices so clean cache
	// entries retain only core V4 account scalars plus tiny non-pooled hot
	// point-caches (frozen bandwidth miss mask / point cache, FrozenV2 point
	// amounts, and an unaliased small blockStartLatest envelope).
	pb := obj.account.Proto()
	clearAccountAuxProto(pb)
	obj.accountMapsLoaded = false
	clearAccountPermissionProto(pb)
	obj.accountPermissionsLoaded = false
	// Clear custom permission pointers on demotion so cleanAccountCache does
	// not retain extra *corepb.Permission graphs, while preserving nil (default
	// permission) point misses so promoted accounts avoid a permission-cache map
	// probe on ValidateTxEnvelope.
	if obj.accountPermissionPoint != nil {
		obj.accountPermissionPoint = nil
		obj.accountPermissionPointID = 0
		obj.accountPermissionPointLoaded = false
	}
	clearAccountVotesProto(pb)
	obj.accountVotesLoaded = false
	clearAccountStakeV2Proto(pb)
	obj.accountStakeV2Loaded = false
	clearAccountFrozenSupplyProto(pb)
	obj.accountFrozenSupplyLoaded = false
	clearAccountResourceProto(pb)
	obj.accountResourceLoaded = false
	clearAccountResourceRawCache(obj)
	pb.TronPower = nil
	obj.accountTronPowerLoaded = false
	clearAccountFrozenBandwidthMaterialization(obj)
	if obj.accountFrozenBandwidthPoints != nil && obj.accountFrozenBandwidthPoints.generation != obj.accountKVGeneration {
		obj.accountFrozenBandwidthPoints = nil
	}
	if obj.blockStartLatestLoaded {
		if len(obj.blockStartLatest) > maxCleanAccountBlockStartBytes {
			obj.blockStartLatest = nil
			obj.blockStartLatestExists = false
			obj.blockStartLatestLoaded = false
			obj.blockStartLatestAliased = false
		} else if obj.blockStartLatestAliased && len(obj.blockStartLatest) > 0 {
			obj.blockStartLatest = bytes.Clone(obj.blockStartLatest)
			obj.blockStartLatestAliased = false
		}
	}
	obj.cacheTouched = false
	return true
}

func (s *StateDB) demoteCleanAccount(addr tcommon.Address, obj *stateObject) bool {
	if !s.supportsExecutionReadCaches() {
		return false
	}
	retainStorage := s.shouldRetainStorageOnDemotion(obj)
	if !prepareCleanAccountForDemotion(obj, retainStorage) {
		return false
	}
	if !retainStorage {
		s.resetObjectStorageCacheTier(obj)
	}
	if s.cleanAccountCache == nil {
		s.cleanAccountCache = make(map[tcommon.Address]*stateObject, 256)
	} else if len(s.cleanAccountCache) >= maxCleanAccountCacheEntries {
		evicted := s.cleanAccountCachePrev
		s.cleanAccountCachePrev = s.cleanAccountCache
		if evicted != nil {
			s.releaseStateObjectMap(evicted)
			s.cleanAccountCache = evicted
		} else {
			s.cleanAccountCache = make(map[tcommon.Address]*stateObject, 256)
		}
	}
	if len(s.cleanAccountCachePrev) > 0 {
		if prev, ok := s.cleanAccountCachePrev[addr]; ok {
			delete(s.cleanAccountCachePrev, addr)
			clearAccountFrozenBandwidthCache(prev)
			s.releaseStateObject(prev)
		}
	}
	if existing, ok := s.cleanAccountCache[addr]; ok && existing != obj {
		clearAccountFrozenBandwidthCache(existing)
		s.releaseStateObject(existing)
	}
	s.cleanAccountCache[addr] = obj
	// Decay lifetime hit count by 25% on each 4-block idle demotion so historical
	// contracts gradually yield Tier 1/2 slots to active contracts in newer eras.
	obj.storageCacheHits -= obj.storageCacheHits >> 2
	if retainStorage {
		s.attachDemotedStorage(addr, obj)
	}
	return true
}

func (s *StateDB) promoteCleanAccount(addr tcommon.Address) *stateObject {
	if !s.supportsExecutionReadCaches() {
		return nil
	}
	if len(s.cleanAccountCache) > 0 {
		if obj, ok := s.cleanAccountCache[addr]; ok {
			delete(s.cleanAccountCache, addr)
			if obj != nil && obj.demotedSlots > 0 {
				s.storageObservability.demotedContractPromotions++
				s.detachDemotedStorage(obj)
			}
			return obj
		}
	}
	if len(s.cleanAccountCachePrev) > 0 {
		if obj, ok := s.cleanAccountCachePrev[addr]; ok {
			delete(s.cleanAccountCachePrev, addr)
			if obj != nil && obj.demotedSlots > 0 {
				s.storageObservability.demotedContractPromotions++
				s.detachDemotedStorage(obj)
			}
			return obj
		}
	}
	return nil
}

// SetShortLivedReadView disables cross-object execution read caches on this
// StateDB (such as defaultPermissionMissCache, contractRuntimeCache,
// cleanAccountCache, and asset read caches). Single-transaction and RPC views
// still cache repeated lookups on the same account via per-object fields (such
// as obj.accountPermissionPoint) without allocating cross-block cache maps.
func (s *StateDB) SetShortLivedReadView() {
	if s == nil {
		return
	}
	s.shortLivedReadView = true
	s.clearCleanAccountCache()
	s.resetStorageCacheTierTracking()
}

// supportsExecutionReadCaches reports whether this StateDB is reading live
// canonical/head state (rather than a historical, short-lived, or custom
// archive LatestReader view), permitting execution-confined derived caches such
// as BlackholeAddress, contractRuntimeCache, and defaultPermissionMissCache.
func (s *StateDB) supportsExecutionReadCaches() bool {
	if s == nil || s.shortLivedReadView {
		return false
	}
	if s.accountKVLatestReader == nil {
		return true
	}
	_, ok := s.accountKVLatestReader.(*commitScopeLatestReader)
	return ok
}

func (s *StateDB) invalidateDefaultPermissionMissCache(owner tcommon.Address) {
	if s == nil {
		return
	}
	if len(s.defaultPermissionMissCache) > 0 {
		delete(s.defaultPermissionMissCache, accountPermissionMissKey{addr: owner, id: 0})
		delete(s.defaultPermissionMissCache, accountPermissionMissKey{addr: owner, id: 2})
	}
	if len(s.defaultPermissionMissCachePrev) > 0 {
		delete(s.defaultPermissionMissCachePrev, accountPermissionMissKey{addr: owner, id: 0})
		delete(s.defaultPermissionMissCachePrev, accountPermissionMissKey{addr: owner, id: 2})
	}
}

func (s *StateDB) invalidateDerivedKVCache(owner tcommon.Address, domain kvdomains.KVDomain) {
	s.invalidateDerivedKVKeyCache(owner, domain, nil)
}

func (s *StateDB) invalidateDerivedKVKeyCache(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) {
	if s == nil {
		return
	}
	switch domain {
	case kvdomains.WitnessCapsule:
		if bytes.Equal(key, s.witnessCapsuleStateKey(owner)) {
			delete(s.witnesses, owner)
		}
	case kvdomains.ContractMetadata:
		delete(s.contractRuntimeCache, owner)
	case kvdomains.AccountPermissionAux:
		s.invalidateDefaultPermissionMissCache(owner)
	case kvdomains.SystemReward:
		if owner == tcommon.SystemAccountAddress {
			if len(key) == 0 {
				s.systemRewardCycleDataDirty = true
				if s.oldRewardVICache != nil {
					s.oldRewardVICache.Reset()
				}
			} else if !isVoterOrBrokerageSystemRewardKey(key) {
				s.systemRewardCycleDataDirty = true
				if s.oldRewardVICache != nil {
					if cycle, ok := parseSystemRewardCycleKey(key); ok {
						s.oldRewardVICache.InvalidateCycle(cycle)
					} else {
						s.oldRewardVICache.Reset()
					}
				}
			}
		}
	case kvdomains.SystemAsset:
		if owner == tcommon.SystemAccountAddress {
			if len(key) == 0 {
				s.clearAssetReadCaches()
			} else {
				switch key[0] {
				case assetV2BandwidthTag, assetLegacyBandwidthTag:
					if len(s.assetBandwidthCache) > 0 {
						delete(s.assetBandwidthCache, string(key))
					}
				case assetV2Tag, assetLegacyTag:
					if len(s.assetStaticCache) > 0 {
						delete(s.assetStaticCache, string(key))
					}
				}
			}
		}
	}
	if owner != tcommon.SystemAccountAddress {
		if _, active := s.stateObjects[owner]; !active {
			s.evictCleanAccount(owner)
		}
	}
}

// SetCodeColdHistory enables content-addressed CodeDomain snapshot fallback
// for live code reads. txNum is the latest state txNum this StateDB may read
// from; code is immutable, so older CodeDomain snapshots at or before txNum
// are valid fallback sources when hot state-code rows have been pruned.
func (s *StateDB) SetCodeColdHistory(source StateCodeColdHistoryAtOrBefore, txNum uint64) {
	s.codeColdHistory = source
	s.codeColdTxNum = txNum
}

// SetDomainChangeSetWriter enables block-level domain change capture for the
// next Commit. This compatibility helper writes a single block-final txNum.
func (s *StateDB) SetDomainChangeSetWriter(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash) {
	s.SetDomainChangeSetWriterRange(writer, blockNum, blockHash, blockNum, blockNum)
}

// SetDomainChangeSetWriterRange enables block-level domain change capture for
// the next Commit and records the txNum range reserved for the block. Domain
// changes written by this Commit are still tagged with the block-final txNum;
// the range is present so later per-transaction flushes can fill earlier txNums
// without changing the persisted StateTxRange contract.
func (s *StateDB) hasCopiedUnpublishedHistory() bool {
	if s == nil {
		return false
	}
	return len(s.copiedUnpublishedJournal) > 0 ||
		len(s.copiedUnpublishedNoJournalAccounts) > 0 ||
		len(s.copiedUnpublishedNoJournalKVs) > 0
}

func (s *StateDB) hasAnyCopiedUnpublishedHistory() bool {
	if s == nil {
		return false
	}
	return s.hasCopiedUnpublishedHistory() ||
		len(s.domainStageRetainedCopiedUnpublishedJournal) > 0 ||
		len(s.domainStageRetainedCopiedUnpublishedAccounts) > 0 ||
		len(s.domainStageRetainedCopiedUnpublishedKVs) > 0
}

func (s *StateDB) mustRecordReplayableTemporalHistory() bool {
	return (s.changeSet.enabled && !s.changeSet.captureAtCommit) ||
		s.domainCaptureRevertedPastAccepted ||
		s.domainCaptureReconstructPending ||
		s.domainCaptureHasUnpublishedStage ||
		s.domainPublishCheckpoint.valid ||
		s.copiedPublished != nil ||
		s.copiedFromTemporalCapture ||
		len(s.domainChangeNoJournalAccounts) > 0 ||
		len(s.domainChangeNoJournalKVs) > 0 ||
		len(s.domainStageRetainedNoJournalAccounts) > 0 ||
		len(s.domainStageRetainedNoJournalKVs) > 0 ||
		s.hasAnyCopiedUnpublishedHistory()
}

func (s *StateDB) checkReconstructionReplayableFromMark(startMark int) error {
	if s.hasDisabledCaptureUnreplayableMark && startMark <= s.disabledCaptureUnreplayableMark {
		return fmt.Errorf("state domain change capture: cannot reconstruct across unreplayable disabled-capture deletion at journal mark %d", s.disabledCaptureUnreplayableMark)
	}
	if s.disabledCaptureUnreplayableNoJournal {
		return fmt.Errorf("state domain change capture: cannot reconstruct after unreplayable disabled-capture no-journal mutation")
	}
	if s.copiedUnpublishedUnreplayable {
		return fmt.Errorf("state domain change capture: cannot reconstruct across unreplayable pre-copy disabled-capture mutation")
	}
	for i := startMark; i < s.journal.length(); i++ {
		if _, isScalar := s.journal.entries[i].(*accountScalarChange); isScalar {
			return fmt.Errorf("state domain change capture: cannot reconstruct across unreplayable disabled-capture scalar entry at journal mark %d", i)
		}
	}
	return nil
}

func (s *StateDB) recordDisabledCaptureUnreplayableMark() {
	if s == nil {
		return
	}
	pos := s.journal.length()
	if !s.hasDisabledCaptureUnreplayableMark || pos < s.disabledCaptureUnreplayableMark {
		s.hasDisabledCaptureUnreplayableMark = true
		s.disabledCaptureUnreplayableMark = pos
	}
}

// hasMeaningfulPendingFlushDelta reports whether the pending flush state
// contains any non-empty overlay, physical KV, slot, generation, owner, or
// no-journal delta, matching !isEmptyPublishedDeltas([]*domainPublishedDelta{capturePendingFlushDeltaForCheckpoint()})
// with zero allocations for single-pass commit stages.
func (s *StateDB) hasMeaningfulPendingFlushDelta() bool {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return false
	}
	if len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 || s.hasCopiedUnpublishedHistory() {
		return true
	}
	ov := s.changeSet.collectedOverlay
	if ov != nil && s.changeSet.lastCollectedStartMark < ov.validAtMark {
		s.rewindCollectedOverlayToMark(s.changeSet.lastCollectedStartMark)
		ov = s.changeSet.collectedOverlay
	}
	if ov != nil && (len(ov.kvCleared) > 0 || len(ov.physicalKV) > 0 || len(ov.storageSlotsCleared) > 0 ||
		len(ov.storageSlotsDel) > 0 || len(ov.storageSlots) > 0 || len(ov.kvGenerations) > 0 ||
		len(ov.syntheticOwnersDel) > 0 || len(ov.syntheticOwners) > 0 || len(ov.liveOwners) > 0) {
		return true
	}
	return len(s.changeSet.pendingResetClears) > 0 || len(s.changeSet.pendingFlushedPhysicalKV) > 0 ||
		len(s.changeSet.pendingFlushedSlots) > 0 || len(s.changeSet.pendingFlushedGenerations) > 0 ||
		len(s.changeSet.pendingSyntheticOwners) > 0 || len(s.changeSet.pendingLiveOwners) > 0
}

// capturePendingFlushDeltaForCheckpoint extracts ONLY the incremental O(delta)
// overlay and pending flush updates right before finishDomainChangeFlush clears
// them, avoiding O(N) re-cloning of immutable s.copiedPublished on every flush
// (R19-P3-03).
func (s *StateDB) capturePendingFlushDeltaForCheckpoint() *domainPublishedDelta {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return nil
	}
	hadNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 || s.hasCopiedUnpublishedHistory()
	ov := s.changeSet.collectedOverlay
	if ov != nil && s.changeSet.lastCollectedStartMark < ov.validAtMark {
		s.rewindCollectedOverlayToMark(s.changeSet.lastCollectedStartMark)
		ov = s.changeSet.collectedOverlay
	}
	hasOv := ov != nil && (len(ov.kvCleared) > 0 || len(ov.physicalKV) > 0 || len(ov.storageSlotsCleared) > 0 ||
		len(ov.storageSlotsDel) > 0 || len(ov.storageSlots) > 0 || len(ov.kvGenerations) > 0 ||
		len(ov.syntheticOwnersDel) > 0 || len(ov.syntheticOwners) > 0 || len(ov.liveOwners) > 0)
	hasPending := len(s.changeSet.pendingResetClears) > 0 || len(s.changeSet.pendingFlushedPhysicalKV) > 0 ||
		len(s.changeSet.pendingFlushedSlots) > 0 || len(s.changeSet.pendingFlushedGenerations) > 0 ||
		len(s.changeSet.pendingSyntheticOwners) > 0 || len(s.changeSet.pendingLiveOwners) > 0
	if !hasOv && !hasPending && !hadNoJournal {
		return nil
	}
	d := &domainPublishedDelta{hadNoJournal: hadNoJournal}
	visits := &s.changeSet.checkpointWorkVisits
	if hasOv {
		ovDelta := &domainPublishedDelta{}
		for ag, keepRT := range ov.kvCleared {
			*visits++
			ovDelta.resetClears = append(ovDelta.resetClears, pendingFlushedGenClear{
				addr:                         ag.addr,
				gen:                          ag.gen,
				preserveContractRuntimeState: keepRT,
			})
		}
		for fk, st := range ov.physicalKV {
			*visits++
			ovDelta.physicalKV = append(ovDelta.physicalKV, pendingFlushedPhysicalKV{
				key:        fk,
				prevExists: st.origExists,
				prevVal:    bytes.Clone(st.origVal),
				nextExists: st.curExists,
				nextVal:    bytes.Clone(st.curVal),
			})
		}
		for ag := range ov.storageSlotsCleared {
			*visits++
			if _, hasKVClear := ov.kvCleared[ag]; !hasKVClear {
				ovDelta.slotOnlyClears = append(ovDelta.slotOnlyClears, ag)
			}
		}
		for sk := range ov.storageSlotsDel {
			*visits++
			ovDelta.slots = append(ovDelta.slots, pendingFlushedStorageSlot{key: sk, remove: true})
		}
		for sk, rowKey := range ov.storageSlots {
			*visits++
			ovDelta.slots = append(ovDelta.slots, pendingFlushedStorageSlot{key: sk, rowKey: rowKey})
		}
		for addr, st := range ov.kvGenerations {
			*visits++
			ovDelta.generations = append(ovDelta.generations, pendingFlushedKVGen{
				addr:       addr,
				prevExists: st.origExists,
				prevGen:    st.origGen,
				nextExists: st.curExists,
				nextGen:    st.curGen,
			})
		}
		for addr := range ov.syntheticOwnersDel {
			*visits++
			_, evict := ov.syntheticOwnersEvict[addr]
			ovDelta.syntheticOwners = append(ovDelta.syntheticOwners, pendingSyntheticOwnerUpdate{
				addr:               addr,
				remove:             true,
				evictIfNonMaterial: evict,
			})
		}
		for addr, st := range ov.syntheticOwners {
			*visits++
			ovDelta.syntheticOwners = append(ovDelta.syntheticOwners, pendingSyntheticOwnerUpdate{
				addr:  addr,
				state: cloneFlushedSyntheticOwnerState(st),
			})
		}
		for addr, lo := range ov.liveOwners {
			*visits++
			ovDelta.liveOwners = append(ovDelta.liveOwners, pendingLiveOwnerUpdate{addr: addr, state: lo})
		}
		d.priorOv = ovDelta
	}
	if len(s.changeSet.pendingResetClears) > 0 {
		*visits += uint64(len(s.changeSet.pendingResetClears))
		d.resetClears = append(d.resetClears, s.changeSet.pendingResetClears...)
	}
	if len(s.changeSet.pendingFlushedPhysicalKV) > 0 {
		for _, item := range s.changeSet.pendingFlushedPhysicalKV {
			*visits++
			d.physicalKV = append(d.physicalKV, pendingFlushedPhysicalKV{
				key:        cloneFlushedPhysicalKVKey(item.key),
				prevExists: item.prevExists,
				prevVal:    bytes.Clone(item.prevVal),
				nextExists: item.nextExists,
				nextVal:    bytes.Clone(item.nextVal),
			})
		}
	}
	if len(s.changeSet.pendingFlushedSlots) > 0 {
		*visits += uint64(len(s.changeSet.pendingFlushedSlots))
		d.slots = append(d.slots, s.changeSet.pendingFlushedSlots...)
	}
	if len(s.changeSet.pendingFlushedGenerations) > 0 {
		*visits += uint64(len(s.changeSet.pendingFlushedGenerations))
		d.generations = append(d.generations, s.changeSet.pendingFlushedGenerations...)
	}
	if len(s.changeSet.pendingSyntheticOwners) > 0 {
		for _, item := range s.changeSet.pendingSyntheticOwners {
			*visits++
			cp := item
			cp.state = cloneFlushedSyntheticOwnerState(item.state)
			d.syntheticOwners = append(d.syntheticOwners, cp)
		}
	}
	if len(s.changeSet.pendingLiveOwners) > 0 {
		*visits += uint64(len(s.changeSet.pendingLiveOwners))
		d.liveOwners = append(d.liveOwners, s.changeSet.pendingLiveOwners...)
	}
	return d
}

func (s *StateDB) finalizeCapturedFlushDeltaEvictions(d *domainPublishedDelta) {
	if s == nil || d == nil {
		return
	}
	if d.priorOv != nil {
		s.finalizeCapturedFlushDeltaEvictions(d.priorOv)
	}
	if len(d.syntheticOwners) == 0 {
		return
	}
	d.syntheticEvictPurged = make([]bool, len(d.syntheticOwners))
	for i, item := range d.syntheticOwners {
		if item.remove && item.evictIfNonMaterial {
			d.syntheticEvictPurged[i] = s.stateObjects[item.addr] == nil
		}
	}
}

func (b *domainPublishedBaseline) isEmpty() bool {
	if b == nil {
		return true
	}
	return len(b.gens) == 0 && len(b.syntheticOwners) == 0 && len(b.syntheticOwnersDel) == 0 &&
		len(b.liveOwners) == 0 && len(b.physicalKV) == 0 && len(b.kvCleared) == 0 &&
		len(b.storageSlots) == 0 && len(b.storageSlotsDel) == 0 && len(b.storageSlotsCleared) == 0
}

func (b *domainPublishedBaseline) snapshotToCopiedPublishedState(fallbackCopied *copiedPublishedState, isLocallyDeleted func(tcommon.Address) bool) (*copiedPublishedState, uint64) {
	var work uint64
	base := fallbackCopied
	if b != nil {
		base = b.baseCopied
	}
	hasBase := base != nil && (len(base.gens) > 0 || len(base.physicalKV) > 0 || len(base.storageSlots) > 0)
	hasB := !b.isEmpty()
	if !hasBase && !hasB {
		return nil, 0
	}
	out := &copiedPublishedState{}
	// Phase 1: gens / syntheticOwners / liveOwners
	addrs := make(map[tcommon.Address]struct{}, 4)
	if base != nil {
		for addr := range base.gens {
			addrs[addr] = struct{}{}
			work++
		}
	}
	if b != nil {
		for addr := range b.gens {
			addrs[addr] = struct{}{}
			work++
		}
		for addr := range b.syntheticOwners {
			addrs[addr] = struct{}{}
			work++
		}
		for addr := range b.syntheticOwnersDel {
			addrs[addr] = struct{}{}
			work++
		}
		for addr := range b.liveOwners {
			addrs[addr] = struct{}{}
			work++
		}
	}
	if len(addrs) > 0 {
		out.gens = make(map[tcommon.Address]copiedPublishedGenInfo, len(addrs))
		for addr := range addrs {
			work++
			var info copiedPublishedGenInfo
			if st, ok := b.kvGeneration(addr, fallbackCopied); ok && st.curExists {
				info.gen = st.curGen
				info.hasGen = true
			}
			if st, ok := b.syntheticOwner(addr, fallbackCopied); ok {
				info.synthetic = cloneFlushedSyntheticOwnerState(st)
				info.hasSynthetic = true
				out.syntheticCount++
			}
			// R21-P2-02: Apply the exact same local-deletion / self-destruct
			// live-owner masking as snapshotCopiedPublishedState so enabled and
			// writer-disabled copies produce identical ownership state.
			if gen, live := b.liveOwner(addr, fallbackCopied); live && (isLocallyDeleted == nil || !isLocallyDeleted(addr)) {
				info.liveOwnerGen = gen
				info.liveOwner = true
			}
			if info.hasGen || info.hasSynthetic || info.liveOwner {
				out.gens[addr] = info
			}
		}
		if len(out.gens) == 0 {
			out.gens = nil
		}
	}
	// Phase 2: physicalKV
	if (base != nil && len(base.physicalKV) > 0) || (b != nil && len(b.physicalKV) > 0) {
		capHint := 0
		if base != nil {
			capHint += len(base.physicalKV)
		}
		if b != nil {
			capHint += len(b.physicalKV)
		}
		out.physicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, capHint)
		out.kvByAddrGen = make(map[flushedAddrGenKey]map[flushedPhysicalKVKey]struct{}, 4)
		addKV := func(fk flushedPhysicalKVKey, st flushedPhysicalKVState) {
			out.physicalKV[fk] = cloneFlushedPhysicalKVState(st)
			ag := flushedAddrGenKey{addr: fk.addr, gen: fk.gen}
			m := out.kvByAddrGen[ag]
			if m == nil {
				m = make(map[flushedPhysicalKVKey]struct{}, 4)
				out.kvByAddrGen[ag] = m
			}
			m[fk] = struct{}{}
		}
		if base != nil {
			for fk, st := range base.physicalKV {
				work++
				if b != nil && b.isKVCleared(fk) {
					continue
				}
				if b != nil {
					if _, inB := b.physicalKV[fk]; inB {
						continue
					}
				}
				addKV(fk, st)
			}
		}
		if b != nil {
			for fk, st := range b.physicalKV {
				work++
				addKV(fk, st)
			}
		}
		if len(out.physicalKV) == 0 {
			out.physicalKV = nil
			out.kvByAddrGen = nil
		}
	}
	// Phase 3: storageSlots
	if (base != nil && len(base.storageSlots) > 0) || (b != nil && len(b.storageSlots) > 0) {
		capHint := 0
		if base != nil {
			capHint += len(base.storageSlots)
		}
		if b != nil {
			capHint += len(b.storageSlots)
		}
		out.storageSlots = make(map[flushedStorageSlotKey]tcommon.Hash, capHint)
		out.storageSlotsByAddrGen = make(map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}, 4)
		addSlot := func(sk flushedStorageSlotKey, row tcommon.Hash) {
			out.storageSlots[sk] = row
			ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
			m := out.storageSlotsByAddrGen[ag]
			if m == nil {
				m = make(map[flushedStorageSlotKey]struct{}, 4)
				out.storageSlotsByAddrGen[ag] = m
			}
			m[sk] = struct{}{}
		}
		if base != nil {
			for sk, row := range base.storageSlots {
				work++
				if b != nil {
					if _, cleared := b.storageSlotsCleared[flushedAddrGenKey{addr: sk.addr, gen: sk.gen}]; cleared {
						continue
					}
					if _, del := b.storageSlotsDel[sk]; del {
						continue
					}
					if _, inB := b.storageSlots[sk]; inB {
						continue
					}
				}
				addSlot(sk, row)
			}
		}
		if b != nil {
			for sk, row := range b.storageSlots {
				work++
				addSlot(sk, row)
			}
		}
		if len(out.storageSlots) == 0 {
			out.storageSlots = nil
			out.storageSlotsByAddrGen = nil
		}
	}
	if len(out.gens) == 0 && len(out.physicalKV) == 0 && len(out.storageSlots) == 0 {
		return nil, work
	}
	return out, work
}

func (s *StateDB) recordSinglePassDomainPublishCheckpoint(packed bool, wroteRows bool, hadNoJournal bool, beginTxNum, endTxNum uint64, lastPublishedTxNum uint64, hasLastPublishedTxNum bool) {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return
	}
	if hadNoJournal {
		s.domainCapturePublishedNoJournal = true
	}
	cp := domainCapturePublishCheckpoint{
		valid:              true,
		singlePassOnly:     true,
		blockNum:           s.changeSet.blockNum,
		blockHash:          s.changeSet.blockHash,
		writer:             s.changeSet.writer,
		beginTxNum:         beginTxNum,
		endTxNum:           endTxNum,
		publishedMark:      s.changeSet.flushedJournalMark,
		publishedSeq:       s.changeSet.seq,
		hasWrittenRows:     wroteRows,
		publishedNoJournal: hadNoJournal || s.domainCapturePublishedNoJournal,
		packedBlock:        packed,
	}
	if wroteRows && hasLastPublishedTxNum {
		cp.lastTxNum = lastPublishedTxNum
		cp.hasLastTxNum = true
	}
	if packed && wroteRows {
		s.domainCapturePendingPackedTransfer = false
	}
	s.domainPublishCheckpoint = cp
}

func (s *StateDB) recordDomainPublishCheckpoint(packed bool, wroteRows bool, newPackedSuffix []*rawdb.StateDomainChange, lastPublishedTxNum uint64, hasLastPublishedTxNum bool, deltas []*domainPublishedDelta) {
	if s == nil || !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return
	}
	prev := s.domainPublishCheckpoint
	sameBlock := prev.valid && prev.blockNum == s.changeSet.blockNum && prev.blockHash == s.changeSet.blockHash
	var baseline *domainPublishedBaseline
	if sameBlock && prev.publishedBaseline != nil {
		baseline = prev.publishedBaseline
	} else {
		baseline = &domainPublishedBaseline{baseCopied: s.copiedPublished}
	}
	publishedNoJournal := sameBlock && prev.publishedNoJournal
	for _, d := range deltas {
		if d == nil {
			continue
		}
		if d.hadNoJournal || (d.priorOv != nil && d.priorOv.hadNoJournal) {
			publishedNoJournal = true
			// R20-P1-01: Latch sticky StateDB-level publishedNoJournal so
			// checkpoint invalidation or finalized zero-net ordinals can never
			// allow incomplete replay across drained no-journal mutations.
			s.domainCapturePublishedNoJournal = true
		}
		baseline.applyDelta(d, &s.changeSet.checkpointWorkVisits)
	}
	cp := domainCapturePublishCheckpoint{
		valid:              true,
		blockNum:           s.changeSet.blockNum,
		blockHash:          s.changeSet.blockHash,
		writer:             s.changeSet.writer,
		beginTxNum:         s.changeSet.beginTxNum,
		endTxNum:           s.changeSet.endTxNum,
		publishedMark:      s.changeSet.flushedJournalMark,
		publishedSeq:       s.changeSet.seq,
		publishedNoJournal: publishedNoJournal,
		fromCopiedPrefix:   sameBlock && prev.fromCopiedPrefix,
		publishedBaseline:  baseline,
	}
	if sameBlock && prev.hasWrittenRows {
		if prev.beginTxNum < cp.beginTxNum {
			cp.beginTxNum = prev.beginTxNum
		}
		if prev.endTxNum > cp.endTxNum {
			cp.endTxNum = prev.endTxNum
		}
		cp.lastTxNum = prev.lastTxNum
		cp.hasLastTxNum = prev.hasLastTxNum
		if cp.writer == nil {
			cp.writer = prev.writer
		}
	}
	if wroteRows {
		cp.hasWrittenRows = true
		cp.packedBlock = packed
		if hasLastPublishedTxNum && (!cp.hasLastTxNum || lastPublishedTxNum > cp.lastTxNum) {
			cp.lastTxNum = lastPublishedTxNum
			cp.hasLastTxNum = true
		}
		if packed {
			// R20-P3-02: Retain owned immutable prev.packedRows and clone ONLY
			// the newly published suffix (O(len(newPackedSuffix)) per flush).
			if sameBlock && prev.hasWrittenRows && prev.packedBlock && len(prev.packedRows) > 0 {
				if len(newPackedSuffix) > 0 {
					clonedSuffix := cloneStateDomainChangesWithVisits(newPackedSuffix, &s.changeSet.checkpointWorkVisits)
					cp.packedRows = append(prev.packedRows, clonedSuffix...)
				} else {
					cp.packedRows = prev.packedRows
				}
			} else {
				cp.packedRows = cloneStateDomainChangesWithVisits(newPackedSuffix, &s.changeSet.checkpointWorkVisits)
			}
			if len(cp.packedRows) > 0 {
				if lastRow := cp.packedRows[len(cp.packedRows)-1]; lastRow != nil && (!cp.hasLastTxNum || lastRow.TxNum > cp.lastTxNum) {
					cp.lastTxNum = lastRow.TxNum
					cp.hasLastTxNum = true
				}
			}
		}
		// R20-P1-02 / R20-P2-06 / R21-P2-03: When packed ownership transfers to
		// a proven different writer for the same block height, mark the
		// superseded old writer stale (never self-staling on kvWriterUnknown).
		if sameBlock && prev.hasWrittenRows && prev.writer != nil && cp.writer != nil &&
			compareKVWriters(cp.writer, prev.writer) == kvWriterDifferent {
			s.recordStalePublishedWriter(prev.blockNum, prev.writer)
		}
		if packed {
			s.domainCapturePendingPackedTransfer = false
		}
	} else if sameBlock {
		cp.hasWrittenRows = prev.hasWrittenRows
		cp.packedBlock = prev.packedBlock
		cp.packedRows = prev.packedRows
		if prev.hasWrittenRows {
			// R20-P2-06: Skipping an empty write must NEVER silently transfer
			// checkpoint writer ownership away from the writer that owns the rows.
			cp.writer = prev.writer
			if isEmptyPublishedDeltas(deltas) {
				cp.publishedMark = prev.publishedMark
				cp.publishedSeq = prev.publishedSeq
			}
		}
	} else {
		cp.packedBlock = packed
	}
	// R25-P2-03 / R26-P1-01 / R26-P2-04: Whenever a Copy() accepts real
	// publication state (either written rows or a finalized zero-row
	// checkpoint) without adopting parent's copied published prefix (or over an
	// already-incomplete copied prefix), mark parent's writer stale under its
	// original block height and mark this checkpoint incomplete so neither this
	// copy nor any nested copy can authoritatively commit missing block history.
	if wroteRows || cp.hasAcceptedState() {
		if (sameBlock && prev.incompleteCopiedPrefix) ||
			(s.copiedPublished != nil && s.copiedPublished.prefix.valid &&
				(!s.domainCaptureAdoptedCopiedPrefix || s.copiedPublished.prefix.incomplete)) {
			cp.incompleteCopiedPrefix = true
		}
		if s.copiedPublished != nil && s.copiedPublished.prefix.valid && s.copiedPublished.prefix.writer != nil &&
			!checkpointSupersedesCopiedPrefix(cp, s.copiedPublished.prefix) {
			s.recordStalePublishedWriter(s.copiedPublished.prefix.blockNum, s.copiedPublished.prefix.writer)
		}
	}
	s.domainPublishCheckpoint = cp
}

func (s *StateDB) restoreFlushedFromPublishedBaseline(b *domainPublishedBaseline) {
	if s == nil || b == nil {
		return
	}
	visits := &s.changeSet.checkpointWorkVisits
	if len(b.gens) > 0 {
		s.changeSet.flushedKVGenerations = make(map[tcommon.Address]flushedKVGenState, len(b.gens))
		for addr, st := range b.gens {
			*visits++
			s.changeSet.flushedKVGenerations[addr] = st
		}
	}
	if len(b.syntheticOwners) > 0 {
		s.changeSet.flushedSyntheticOwners = make(map[tcommon.Address]flushedSyntheticOwnerState, len(b.syntheticOwners))
		for addr, st := range b.syntheticOwners {
			*visits++
			s.changeSet.flushedSyntheticOwners[addr] = cloneFlushedSyntheticOwnerState(st)
			// R20-P1-04: If an already-published synthetic owner's wrapper was
			// evicted or became non-material before reconstruction, seed it into
			// dirtySyntheticOwners so the next flush emits its disappearance.
			if obj := s.stateObjects[addr]; obj == nil || !stateObjectHasMaterialLocalState(obj) {
				s.markFlushedSyntheticOwnerDirty(addr)
			}
		}
	}
	if len(b.syntheticOwnersDel) > 0 {
		s.changeSet.flushedSyntheticOwnersDel = make(map[tcommon.Address]struct{}, len(b.syntheticOwnersDel))
		for addr := range b.syntheticOwnersDel {
			*visits++
			s.changeSet.flushedSyntheticOwnersDel[addr] = struct{}{}
		}
		s.changeSet.flushedCopiedSynthRemoved = b.copiedSynthRemoved
	}
	if len(b.liveOwners) > 0 {
		s.changeSet.flushedLiveOwners = make(map[tcommon.Address]flushedLiveOwnerState, len(b.liveOwners))
		for addr, lo := range b.liveOwners {
			*visits++
			s.changeSet.flushedLiveOwners[addr] = lo
		}
	}
	if len(b.kvCleared) > 0 {
		s.changeSet.flushedKVCleared = make(map[flushedAddrGenKey]bool, len(b.kvCleared))
		for ag, keepRT := range b.kvCleared {
			*visits++
			s.changeSet.flushedKVCleared[ag] = keepRT
		}
	}
	if len(b.physicalKV) > 0 {
		s.changeSet.flushedPhysicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, len(b.physicalKV))
		s.changeSet.flushedKVByAddrGenHead = make(map[flushedAddrGenKey]int32, len(b.kvByAddrGen))
		s.changeSet.flushedKVByAddrGenPool = make([]flushedKVAddrGenNode, 0, len(b.physicalKV))
		for fk, st := range b.physicalKV {
			*visits++
			s.changeSet.flushedPhysicalKV[fk] = cloneFlushedPhysicalKVState(st)
		}
		for ag, keys := range b.kvByAddrGen {
			*visits += uint64(len(keys))
			for _, fk := range keys {
				s.changeSet.addFlushedKVAddrGen(ag, fk)
			}
		}
	}
	if len(b.storageSlotsCleared) > 0 {
		s.changeSet.flushedStorageSlotsCleared = make(map[flushedAddrGenKey]struct{}, len(b.storageSlotsCleared))
		for ag := range b.storageSlotsCleared {
			*visits++
			s.changeSet.flushedStorageSlotsCleared[ag] = struct{}{}
		}
	}
	if len(b.storageSlotsDel) > 0 {
		s.changeSet.flushedStorageSlotsDel = make(map[flushedStorageSlotKey]struct{}, len(b.storageSlotsDel))
		for sk := range b.storageSlotsDel {
			*visits++
			s.changeSet.flushedStorageSlotsDel[sk] = struct{}{}
		}
	}
	if len(b.storageSlots) > 0 {
		s.changeSet.flushedStorageSlots = make(map[flushedStorageSlotKey]int32, len(b.storageSlots))
		s.changeSet.flushedStorageSlotHeads = make(map[flushedAddrGenKey]int32, len(b.storageSlotsByAG))
		s.changeSet.flushedStorageSlotNodes = make([]flushedStorageSlotNode, 0, len(b.storageSlots))
		s.changeSet.flushedStorageSlotFreeHead = 0
		for _, slots := range b.storageSlotsByAG {
			for sk := range slots {
				*visits++
				if rowKey, ok := b.storageSlots[sk]; ok {
					s.changeSet.setFlushedStorageSlot(sk, rowKey)
				}
			}
		}
	}
	s.changeSet.noteMapOversized()
}

func (s *StateDB) restoreAndRetainNoJournalTouchesFromMark(startMark int) {
	if len(s.domainStageRetainedNoJournalAccounts) > 0 || len(s.domainChangeNoJournalAccounts) > 0 {
		total := len(s.domainStageRetainedNoJournalAccounts) + len(s.domainChangeNoJournalAccounts)
		merged := make([]accountFinalDomainTouch, 0, total)
		for _, item := range s.domainStageRetainedNoJournalAccounts {
			if item.journalPos >= startMark {
				merged = append(merged, item)
			}
		}
		for _, item := range s.domainChangeNoJournalAccounts {
			if item.journalPos >= startMark {
				merged = append(merged, item)
			}
		}
		clear(s.domainStageRetainedNoJournalAccounts)
		s.domainStageRetainedNoJournalAccounts = s.domainStageRetainedNoJournalAccounts[:0]
		clear(s.domainChangeNoJournalAccounts)
		s.domainChangeNoJournalAccounts = merged
	}
	if len(s.domainStageRetainedNoJournalKVs) > 0 || len(s.domainChangeNoJournalKVs) > 0 {
		total := len(s.domainStageRetainedNoJournalKVs) + len(s.domainChangeNoJournalKVs)
		merged := make([]kvFinalDomainTouch, 0, total)
		for _, item := range s.domainStageRetainedNoJournalKVs {
			if item.journalPos >= startMark {
				merged = append(merged, item)
			}
		}
		for _, item := range s.domainChangeNoJournalKVs {
			if item.journalPos >= startMark {
				merged = append(merged, item)
			}
		}
		clear(s.domainStageRetainedNoJournalKVs)
		s.domainStageRetainedNoJournalKVs = s.domainStageRetainedNoJournalKVs[:0]
		clear(s.domainChangeNoJournalKVs)
		s.domainChangeNoJournalKVs = merged
	}
	if startMark == 0 {
		if len(s.domainStageRetainedCopiedUnpublishedJournal) > 0 {
			if len(s.copiedUnpublishedJournal) == 0 {
				s.copiedUnpublishedJournal = append(s.copiedUnpublishedJournal[:0], s.domainStageRetainedCopiedUnpublishedJournal...)
			} else {
				merged := make([]journalChange, 0, len(s.domainStageRetainedCopiedUnpublishedJournal)+len(s.copiedUnpublishedJournal))
				merged = append(merged, s.domainStageRetainedCopiedUnpublishedJournal...)
				merged = append(merged, s.copiedUnpublishedJournal...)
				s.copiedUnpublishedJournal = merged
			}
			clear(s.domainStageRetainedCopiedUnpublishedJournal)
			s.domainStageRetainedCopiedUnpublishedJournal = s.domainStageRetainedCopiedUnpublishedJournal[:0]
		}
		if len(s.domainStageRetainedCopiedUnpublishedAccounts) > 0 {
			if len(s.copiedUnpublishedNoJournalAccounts) == 0 {
				s.copiedUnpublishedNoJournalAccounts = append(s.copiedUnpublishedNoJournalAccounts[:0], s.domainStageRetainedCopiedUnpublishedAccounts...)
			} else {
				merged := make([]accountFinalDomainTouch, 0, len(s.domainStageRetainedCopiedUnpublishedAccounts)+len(s.copiedUnpublishedNoJournalAccounts))
				merged = append(merged, s.domainStageRetainedCopiedUnpublishedAccounts...)
				merged = append(merged, s.copiedUnpublishedNoJournalAccounts...)
				s.copiedUnpublishedNoJournalAccounts = merged
			}
			clear(s.domainStageRetainedCopiedUnpublishedAccounts)
			s.domainStageRetainedCopiedUnpublishedAccounts = s.domainStageRetainedCopiedUnpublishedAccounts[:0]
		}
		if len(s.domainStageRetainedCopiedUnpublishedKVs) > 0 {
			if len(s.copiedUnpublishedNoJournalKVs) == 0 {
				s.copiedUnpublishedNoJournalKVs = append(s.copiedUnpublishedNoJournalKVs[:0], s.domainStageRetainedCopiedUnpublishedKVs...)
			} else {
				merged := make([]kvFinalDomainTouch, 0, len(s.domainStageRetainedCopiedUnpublishedKVs)+len(s.copiedUnpublishedNoJournalKVs))
				merged = append(merged, s.domainStageRetainedCopiedUnpublishedKVs...)
				merged = append(merged, s.copiedUnpublishedNoJournalKVs...)
				s.copiedUnpublishedNoJournalKVs = merged
			}
			clear(s.domainStageRetainedCopiedUnpublishedKVs)
			s.domainStageRetainedCopiedUnpublishedKVs = s.domainStageRetainedCopiedUnpublishedKVs[:0]
		}
	}
}

func (s *StateDB) clearStageRetainedNoJournalTouches() {
	if len(s.domainStageRetainedNoJournalAccounts) > 0 {
		clear(s.domainStageRetainedNoJournalAccounts)
		s.domainStageRetainedNoJournalAccounts = s.domainStageRetainedNoJournalAccounts[:0]
	}
	if len(s.domainStageRetainedNoJournalKVs) > 0 {
		clear(s.domainStageRetainedNoJournalKVs)
		s.domainStageRetainedNoJournalKVs = s.domainStageRetainedNoJournalKVs[:0]
	}
	if len(s.domainStageRetainedCopiedUnpublishedJournal) > 0 {
		clear(s.domainStageRetainedCopiedUnpublishedJournal)
		s.domainStageRetainedCopiedUnpublishedJournal = s.domainStageRetainedCopiedUnpublishedJournal[:0]
	}
	if len(s.domainStageRetainedCopiedUnpublishedAccounts) > 0 {
		clear(s.domainStageRetainedCopiedUnpublishedAccounts)
		s.domainStageRetainedCopiedUnpublishedAccounts = s.domainStageRetainedCopiedUnpublishedAccounts[:0]
	}
	if len(s.domainStageRetainedCopiedUnpublishedKVs) > 0 {
		clear(s.domainStageRetainedCopiedUnpublishedKVs)
		s.domainStageRetainedCopiedUnpublishedKVs = s.domainStageRetainedCopiedUnpublishedKVs[:0]
	}
}

// validateCopiedPublishedPrefixForInit enforces R24-P2-04: when a Copy()
// inherits a written publication prefix from its parent and initializes capture
// at the same block height onto a writer that is not proven distinct from the
// parent's published writer, reject mismatched hash/format/tx-range/unknown
// writer identity and return inherit=true for valid same-writer continuation.
func (s *StateDB) validateCopiedPublishedPrefixForInit(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64, checkFormat, wantPacked, enforceBeginRange bool) (bool, error) {
	if s == nil || writer == nil || s.copiedPublished == nil || !s.copiedPublished.prefix.valid {
		return false, nil
	}
	p := s.copiedPublished.prefix
	// R25-P2-03: Only treat s.domainPublishCheckpoint as superseding p when it
	// already represents p's written publication (never skip on an unwritten
	// empty checkpoint or a diverged checkpoint).
	if checkpointSupersedesCopiedPrefix(s.domainPublishCheckpoint, p) {
		return false, nil
	}
	if p.blockNum != blockNum || p.writer == nil {
		return false, nil
	}
	rel := compareKVWriters(writer, p.writer)
	if rel == kvWriterDifferent {
		return false, nil
	}
	if rel == kvWriterUnknown {
		return false, fmt.Errorf("state domain change capture: cannot continue copied block %d publication onto a writer with unidentifiable relationship to parent writer", blockNum)
	}
	// R26-P1-01: Never replace a finalized local checkpoint (including a
	// zero-row checkpoint with publishedMark > 0, publishedNoJournal, or a
	// non-empty baseline) or sticky no-journal/adopted state with p.toCheckpoint().
	if s.domainPublishCheckpoint.hasAcceptedState() || s.domainCapturePublishedNoJournal || s.domainCaptureAdoptedCopiedPrefix {
		return false, fmt.Errorf("state domain change capture: cannot adopt copied published prefix for block %d over an existing accepted local checkpoint or finalized no-journal state", blockNum)
	}
	if p.blockHash != blockHash {
		return false, fmt.Errorf("state domain change capture: cannot reuse writer containing copied published history for block %d under a different block hash; supply a fresh writer", blockNum)
	}
	if checkFormat {
		if p.packedBlock && !wantPacked {
			return false, fmt.Errorf("state domain change capture: cannot continue copied packed block %d history with row-based publisher", blockNum)
		}
		if !p.packedBlock && wantPacked {
			return false, fmt.Errorf("state domain change capture: cannot continue copied row-based block %d history with packed block publisher", blockNum)
		}
	}
	if enforceBeginRange && beginTxNum > p.beginTxNum {
		return false, fmt.Errorf("state domain change capture: continuation beginTxNum %d excludes copied published beginTxNum %d", beginTxNum, p.beginTxNum)
	}
	if p.hasLastTxNum && endTxNum < p.lastTxNum {
		return false, fmt.Errorf("state domain change capture: continuation endTxNum %d precedes copied published row txNum %d", endTxNum, p.lastTxNum)
	}
	return true, nil
}

func (s *StateDB) setDomainChangeSetWriterRangeInternal(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64, keepNoJournal bool) {
	s.captureEpoch++
	s.domainCaptureActiveStage = nil
	s.domainCaptureActiveStageRev = 0
	hasSurvivingNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 ||
		len(s.domainStageRetainedNoJournalAccounts) > 0 || len(s.domainStageRetainedNoJournalKVs) > 0 ||
		s.hasAnyCopiedUnpublishedHistory()
	hasSurvivingWork := s.journal.length() > 0 || hasSurvivingNoJournal
	// R16-P2-02 / R17-P2-02 / R17-P2-04 / R18-P2-01 / R18-P2-04 / R19-P2-05 /
	// R21-P1-02: Preserve rollback invalidation, pending reconstruction,
	// unpublished stage ownership, valid publish checkpoints, and unconsumed
	// no-journal touches across implicit capture reinitialization or nil-writer
	// resets (no-journal touches are only cleared by flush, revert, or resetJournal).
	if !hasSurvivingWork {
		if s.domainCaptureRevertedPastAccepted && !s.hasAnyStalePublishedWriters() && !s.domainCapturePublishedNoJournal {
			s.domainCaptureRevertedPastAccepted = false
			s.domainCaptureRevertedAcceptedMark = 0
			s.domainCaptureRevertedToMark = 0
		}
		if s.domainCaptureHasUnpublishedStage {
			s.domainCaptureHasUnpublishedStage = false
			s.domainCaptureUnpublishedStageStartMark = 0
			s.domainCaptureUnpublishedStageEpoch = 0
		}
	}
	if s.domainCaptureReconstructPending && s.journal.length() <= s.domainCaptureReconstructStartMark && !hasSurvivingNoJournal {
		s.domainCaptureReconstructPending = false
		s.domainCaptureReconstructStartMark = 0
	}
	// R22-P2-05(A) / R23-P2-04 / R23-P1-01 / R24-P1-01 / R24-P2-04: Validate
	// stale writer identity, copied same-writer prefix compatibility,
	// same-height different-hash writer reuse, sticky finalized no-journal
	// replay protection, and unreplayable implicit reconstruction (including
	// empty-journal surviving no-journal inputs) BEFORE displacing
	// s.domainPublishCheckpoint.
	var implicitInitErr error
	var inheritCopiedPrefix bool
	if !keepNoJournal && writer != nil {
		if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
			implicitInitErr = fmt.Errorf("state domain change capture: cannot reinitialize capture after single-pass commit stage; commit or reset StateDB first")
		}
		if implicitInitErr == nil && s.copiedHasUnpublishedStage {
			implicitInitErr = fmt.Errorf("state domain change capture: copy inherited buffered unpublished stage work whose per-transaction boundaries cannot be reconstructed; finish parent stage before copying")
		}
		if implicitInitErr == nil && s.copiedUnpublishedUnreplayable {
			implicitInitErr = fmt.Errorf("state domain change capture: cannot reconstruct across unreplayable pre-copy disabled-capture or detached versioned-reader mutation")
		}
		if implicitInitErr == nil && s.hasStalePublishedWriter(blockNum, writer) {
			implicitInitErr = fmt.Errorf("state domain change capture: cannot reuse writer containing stale published history for block %d; supply a fresh writer", blockNum)
		}
		if implicitInitErr == nil {
			var err error
			inheritCopiedPrefix, err = s.validateCopiedPublishedPrefixForInit(writer, blockNum, blockHash, beginTxNum, endTxNum, false, false, false)
			if err != nil {
				implicitInitErr = err
			}
		}
		if implicitInitErr == nil {
			cp := s.domainPublishCheckpoint
			if cp.valid && cp.hasWrittenRows && cp.blockNum == blockNum && cp.blockHash != blockHash &&
				cp.writer != nil && compareKVWriters(writer, cp.writer) != kvWriterDifferent {
				implicitInitErr = fmt.Errorf("state domain change capture: cannot reuse writer containing published history for block %d under a different block hash; supply a fresh writer", blockNum)
			}
		}
		sameBlockForCheck := (s.domainPublishCheckpoint.hasAcceptedState() &&
			s.domainPublishCheckpoint.blockNum == blockNum && s.domainPublishCheckpoint.blockHash == blockHash) ||
			inheritCopiedPrefix
		if s.domainCapturePublishedNoJournal && !sameBlockForCheck && implicitInitErr == nil {
			implicitInitErr = fmt.Errorf("state domain change capture: cannot restart block %d implicitly across previously finalized no-journal mutations", blockNum)
		}
		if s.domainCaptureAdoptedCopiedPrefix && !sameBlockForCheck && implicitInitErr == nil {
			implicitInitErr = fmt.Errorf("state domain change capture: cannot restart block %d implicitly across an adopted pre-copy published prefix", blockNum)
		}
		if implicitInitErr == nil && !sameBlockForCheck && hasSurvivingNoJournal {
			if err := s.checkReconstructionReplayableFromMark(0); err != nil {
				implicitInitErr = err
			}
		}
	}
	if inheritCopiedPrefix && implicitInitErr == nil && !s.domainPublishCheckpoint.hasAcceptedState() {
		s.domainPublishCheckpoint = s.copiedPublished.prefix.toCheckpoint()
		s.domainCaptureAdoptedCopiedPrefix = true
		if s.domainPublishCheckpoint.publishedNoJournal {
			s.domainCapturePublishedNoJournal = true
		}
	}
	// R21-P1-03: Whenever any written checkpoint is displaced by an accepted
	// switch to a different blockNum or blockHash without continuation,
	// unconditionally record its writer stale under its OWN cp.blockNum so
	// switching H -> H+1 -> H cannot forget stale higher-sequence rows.
	if writer != nil && implicitInitErr == nil && s.domainPublishCheckpoint.valid &&
		(s.domainPublishCheckpoint.blockNum != blockNum || s.domainPublishCheckpoint.blockHash != blockHash) {
		if s.domainPublishCheckpoint.hasWrittenRows && s.domainPublishCheckpoint.writer != nil {
			s.recordStalePublishedWriter(s.domainPublishCheckpoint.blockNum, s.domainPublishCheckpoint.writer)
		}
		s.domainPublishCheckpoint = domainCapturePublishCheckpoint{}
		s.domainCapturePendingPackedTransfer = false
	}
	if writer == nil {
		var nilWriterErr error
		if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
			nilWriterErr = fmt.Errorf("state domain change capture: cannot disable capture writer while single-pass commit stage is active; commit or reset StateDB first")
		}
		reused := s.changeSet.resetForReuse()
		reused.implicitInitErr = nilWriterErr
		reused.revertedPastAccepted = s.domainCaptureRevertedPastAccepted
		reused.revertedAcceptedMark = s.domainCaptureRevertedAcceptedMark
		reused.revertedToMark = s.domainCaptureRevertedToMark
		reused.reconstructPrefixPending = s.domainCaptureReconstructPending
		reused.reconstructStartMark = s.domainCaptureReconstructStartMark
		s.changeSet = reused
		return
	}
	// R19-P2-01 / R20-P2-04 / R21-P1-01 / R21-P2-03 / R21-P2-05 / R22-P1-03:
	// Validate implicit same-block checkpoint continuations (including zero-row
	// checkpoints with positive publishedMark, publishedNoJournal, or non-empty
	// publishedBaseline) and guard unconsumed no-journal inputs coexisting with
	// surviving journal entries.
	implicitSameBlockCP := !keepNoJournal && implicitInitErr == nil && s.domainPublishCheckpoint.hasAcceptedState() &&
		s.domainPublishCheckpoint.blockNum == blockNum && s.domainPublishCheckpoint.blockHash == blockHash
	if implicitSameBlockCP {
		cp := s.domainPublishCheckpoint
		if cp.hasWrittenRows {
			if !cp.packedBlock && cp.writer != nil && compareKVWriters(writer, cp.writer) != kvWriterSame {
				implicitInitErr = fmt.Errorf("state domain change capture: cannot continue row-based block %d publication onto a different or unidentifiable writer", blockNum)
			}
			if cp.packedBlock && cp.writer != nil && compareKVWriters(writer, cp.writer) == kvWriterUnknown {
				implicitInitErr = fmt.Errorf("state domain change capture: cannot continue packed block %d publication onto a writer with unidentifiable relationship to previous writer", blockNum)
			}
			if cp.packedBlock && len(cp.packedRows) > 0 && (cp.writer == nil || compareKVWriters(writer, cp.writer) == kvWriterDifferent) {
				s.domainCapturePendingPackedTransfer = true
			}
			if cp.beginTxNum < beginTxNum {
				beginTxNum = cp.beginTxNum
			}
			if cp.hasLastTxNum && cp.lastTxNum > endTxNum {
				endTxNum = cp.lastTxNum
			}
			if cp.endTxNum > endTxNum {
				endTxNum = cp.endTxNum
			}
		}
		if (cp.hasWrittenRows && cp.packedBlock) || cp.publishedMark < s.journal.length() || hasSurvivingNoJournal {
			s.domainCaptureReconstructPending = true
			s.domainCaptureReconstructStartMark = cp.publishedMark
		}
	} else if !keepNoJournal && implicitInitErr == nil && (s.hasAnyCopiedUnpublishedHistory() || ((hasSurvivingNoJournal || s.copiedFromTemporalCapture) && s.journal.length() > 0)) {
		// R22-P1-03 / R26-P1-03 / R29-P2-01: Unconsumed no-journal inputs or
		// pre-capture journal entries on a temporal-capture copy, OR inherited
		// pre-copy unpublished history, require reconstruction from mark 0
		// before commit.
		s.domainCaptureReconstructPending = true
		s.domainCaptureReconstructStartMark = 0
	}
	// R23-P1-01 / R24-P1-01: Apply the same replayability validation as
	// explicit FromMark whenever an implicit re-enablement requires
	// reconstructing a journal prefix or carries surviving no-journal inputs
	// (including on an empty ordinary journal).
	if !keepNoJournal && implicitInitErr == nil && (s.domainCaptureReconstructPending || hasSurvivingNoJournal) {
		startMark := s.domainCaptureReconstructStartMark
		if !s.domainCaptureReconstructPending {
			startMark = 0
		}
		if err := s.checkReconstructionReplayableFromMark(startMark); err != nil {
			implicitInitErr = err
		}
	}
	reused := s.changeSet.resetForReuse()
	reused.writer = writer
	reused.blockNum = blockNum
	reused.blockHash = blockHash
	reused.beginTxNum = beginTxNum
	reused.endTxNum = endTxNum
	reused.txNum = endTxNum
	reused.journalMark = s.journal.length()
	reused.revertedPastAccepted = s.domainCaptureRevertedPastAccepted
	reused.revertedAcceptedMark = s.domainCaptureRevertedAcceptedMark
	reused.revertedToMark = s.domainCaptureRevertedToMark
	reused.reconstructPrefixPending = s.domainCaptureReconstructPending
	reused.reconstructStartMark = s.domainCaptureReconstructStartMark
	reused.captureAtCommit = true
	reused.enabled = true
	reused.implicitInitErr = implicitInitErr
	reused.arena = acquireDomainChangeBlockArena()
	s.changeSet = reused
	if implicitSameBlockCP {
		cp := s.domainPublishCheckpoint
		s.changeSet.flushedJournalMark = cp.publishedMark
		s.changeSet.seq = cp.publishedSeq
		s.restoreFlushedFromPublishedBaseline(cp.publishedBaseline)
	}
}

func (s *StateDB) SetDomainChangeSetWriterRange(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64) {
	s.setDomainChangeSetWriterRangeInternal(writer, blockNum, blockHash, beginTxNum, endTxNum, false)
}

// BeginDomainChangeJournalCapture enables Erigon-style temporal capture for
// the current block. Domain changes are emitted from journal deltas at
// transaction/block-final boundaries; Commit only writes latest rows and the
// StateTxRange metadata.
func (s *StateDB) BeginDomainChangeJournalCapture(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64) {
	s.SetDomainChangeSetWriterRange(writer, blockNum, blockHash, beginTxNum, endTxNum)
	s.changeSet.captureAtCommit = false
	s.changeSet.journalMark = s.journal.length()
	// R24-P1-01 / R26-P1-03: Reject starting temporal journal capture after an
	// uncommitted disabled-capture no-journal or unreplayable pre-copy mutation.
	if writer != nil && s.changeSet.implicitInitErr == nil && (s.disabledCaptureUnreplayableNoJournal || s.copiedUnpublishedUnreplayable) {
		s.changeSet.implicitInitErr = fmt.Errorf("state domain change capture: cannot reconstruct after unreplayable disabled-capture mutation")
	}
}

// BeginDomainChangeJournalCaptureFromMark resets temporal journal capture and
// sets its starting journal replay boundary explicitly (for example startMark=0
// when reconstructing capture after reverting across an accepted flush,
// R15-P2-04, R16-P2-02, R16-P2-03, R17-P2-02, R17-P2-03, R17-P2-04, R18-P1-02,
// R19-P1-03, R19-P1-04, R19-P2-02, R19-P2-05).
func (s *StateDB) BeginDomainChangeJournalCaptureFromMark(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64, startMark int) error {
	return s.beginDomainChangeJournalCaptureFromMarkInternal(writer, blockNum, blockHash, beginTxNum, endTxNum, startMark, false, false)
}

func (s *StateDB) beginDomainChangeJournalCaptureFromMarkInternal(writer ethdb.KeyValueWriter, blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64, startMark int, fromStage, wantPacked bool) error {
	if s == nil {
		return nil
	}
	if endTxNum < beginTxNum {
		return fmt.Errorf("state domain change capture: invalid tx range for block %d: [%d,%d]", blockNum, beginTxNum, endTxNum)
	}
	if startMark < 0 || startMark > s.journal.length() {
		return fmt.Errorf("state domain change capture: invalid startMark %d for journal length %d", startMark, s.journal.length())
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return fmt.Errorf("state domain change capture: cannot reconstruct or continue from single-pass commit stage; commit or reset StateDB first")
	}
	if s.copiedHasUnpublishedStage {
		return fmt.Errorf("state domain change capture: copy inherited buffered unpublished stage work whose per-transaction boundaries cannot be reconstructed; finish parent stage before copying")
	}
	hasSurvivingNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 ||
		len(s.domainStageRetainedNoJournalAccounts) > 0 || len(s.domainStageRetainedNoJournalKVs) > 0 ||
		s.hasAnyCopiedUnpublishedHistory()
	if writer == nil && (s.domainCaptureRevertedPastAccepted || s.domainCaptureReconstructPending || s.domainCaptureHasUnpublishedStage || startMark < s.journal.length() || hasSurvivingNoJournal) {
		return fmt.Errorf("state domain change capture: cannot reconstruct capture with nil writer")
	}
	if s.domainCaptureRevertedPastAccepted {
		maxStart := s.domainCaptureRevertedToMark
		if s.domainCaptureHasUnpublishedStage && s.domainCaptureUnpublishedStageStartMark < maxStart {
			maxStart = s.domainCaptureUnpublishedStageStartMark
		}
		if startMark > maxStart {
			return fmt.Errorf("state domain change capture: reconstruction startMark %d skips surviving work past required mark %d", startMark, maxStart)
		}
	}
	if s.domainCaptureHasUnpublishedStage && startMark > s.domainCaptureUnpublishedStageStartMark {
		return fmt.Errorf("state domain change capture: reconstruction startMark %d skips unpublished staged work starting at mark %d", startMark, s.domainCaptureUnpublishedStageStartMark)
	}
	if s.domainCaptureReconstructPending && startMark > s.domainCaptureReconstructStartMark {
		return fmt.Errorf("state domain change capture: reconstruction startMark %d skips pending reconstructed journal prefix starting at mark %d", startMark, s.domainCaptureReconstructStartMark)
	}
	// R18-P2-05 / R19-P2-05 / R23-P1-01: Reject explicit reconstruction over any
	// unreplayable disabled-capture mutations (scalar entries, skipped
	// deletion-generation entries, or disabled-capture no-journal writes).
	if err := s.checkReconstructionReplayableFromMark(startMark); err != nil {
		return err
	}
	// R19-P1-04 / R20-P1-02 / R20-P2-01: Reject reusing ANY writer recorded
	// stale for this block height (keyed by blockNum only, matching rawdb
	// stateChangeSetKey; fail closed when writer identity is unknown).
	if s.hasStalePublishedWriter(blockNum, writer) {
		return fmt.Errorf("state domain change capture: cannot reuse writer containing stale published history for block %d; supply a fresh writer", blockNum)
	}
	// R24-P2-04: Validate copied same-writer prefix compatibility before
	// reading s.domainPublishCheckpoint so FromMark(0) inherits parent's
	// published sequence/format/tx-range instead of overwriting seq 1.
	inheritCopiedPrefix, err := s.validateCopiedPublishedPrefixForInit(writer, blockNum, blockHash, beginTxNum, endTxNum, true, fromStage && wantPacked, true)
	if err != nil {
		return err
	}
	// R18-P1-02 / R19-P1-03 / R19-P1-04 / R19-P2-02 / R20-P1-01 / R20-P1-02:
	// Validate checkpoint continuations, enforce writer & tx-range compatibility,
	// and block unsafe replays across stale writers or drained no-journal work.
	cp := s.domainPublishCheckpoint
	if inheritCopiedPrefix && !cp.hasAcceptedState() {
		cp = s.copiedPublished.prefix.toCheckpoint()
	}
	if cp.valid && cp.hasWrittenRows && cp.blockNum == blockNum && cp.blockHash != blockHash &&
		cp.writer != nil && compareKVWriters(writer, cp.writer) != kvWriterDifferent {
		return fmt.Errorf("state domain change capture: cannot reuse writer containing published history for block %d under a different block hash; supply a fresh writer", blockNum)
	}
	sameBlockCP := cp.valid && cp.blockNum == blockNum && cp.blockHash == blockHash
	var continueCP domainCapturePublishCheckpoint
	if startMark > 0 {
		if !sameBlockCP || cp.publishedMark != startMark {
			return fmt.Errorf("state domain change capture: nonzero startMark %d has no matching published checkpoint for block %d (%s)", startMark, blockNum, blockHash.Hex())
		}
		continueCP = cp
	} else if sameBlockCP && cp.hasWrittenRows {
		if cp.publishedMark == 0 {
			// R19-P1-03: Genuine zero-mark publication (e.g. final reward/KV
			// with empty journal) continues from the existing checkpoint rather
			// than overwriting seq 1.
			continueCP = cp
		} else {
			// Restarting from mark 0 across a genuinely published positive-mark prefix.
			if cp.publishedNoJournal || s.domainCapturePublishedNoJournal {
				return fmt.Errorf("state domain change capture: cannot replay block %d from mark 0 across previously published no-journal mutations", blockNum)
			}
			if cp.fromCopiedPrefix || s.domainCaptureAdoptedCopiedPrefix {
				return fmt.Errorf("state domain change capture: cannot replay block %d from mark 0 across an adopted pre-copy published prefix absent from the copied journal", blockNum)
			}
			if cp.writer != nil && compareKVWriters(writer, cp.writer) != kvWriterDifferent {
				return fmt.Errorf("state domain change capture: cannot replay block %d from mark 0 onto the same or unidentifiable writer containing published prefix up to mark %d; supply a fresh writer", blockNum, cp.publishedMark)
			}
		}
	} else if sameBlockCP && cp.publishedMark == 0 && s.domainCapturePublishedNoJournal {
		// Net-zero finalized zero-mark publication (e.g. +50/-50 at mark 0):
		// safe to continue from mark 0 with the drained checkpoint.
		continueCP = cp
	}
	// R20-P1-01 / R25-P2-04: Sticky StateDB-level guards against replaying
	// across previously published/finalized no-journal work or an adopted
	// pre-copy published prefix unavailable in the copied journal.
	if s.domainCapturePublishedNoJournal && !continueCP.valid {
		return fmt.Errorf("state domain change capture: cannot reconstruct block %d from mark %d across previously published no-journal mutations", blockNum, startMark)
	}
	if s.domainCaptureAdoptedCopiedPrefix && !continueCP.valid {
		return fmt.Errorf("state domain change capture: cannot reconstruct block %d from mark %d across an adopted pre-copy published prefix absent from the copied journal", blockNum, startMark)
	}
	if continueCP.valid && continueCP.hasWrittenRows {
		if continueCP.packedBlock && (!fromStage || !wantPacked) {
			return fmt.Errorf("state domain change capture: cannot continue packed block %d history from mark %d with row-based publisher", blockNum, startMark)
		}
		if !continueCP.packedBlock && fromStage && wantPacked {
			return fmt.Errorf("state domain change capture: cannot continue row-based block %d history from mark %d with packed block publisher", blockNum, startMark)
		}
		if !continueCP.packedBlock && continueCP.writer != nil && compareKVWriters(writer, continueCP.writer) != kvWriterSame {
			return fmt.Errorf("state domain change capture: cannot continue row-based block %d publication from mark %d onto a different or unidentifiable writer", blockNum, startMark)
		}
		// R21-P2-03: Reject packed continuation when destination writer
		// identity cannot be distinguished from the previous checkpoint writer
		// (matching row-based fail-closed semantics without self-staling).
		if continueCP.packedBlock && continueCP.writer != nil && compareKVWriters(writer, continueCP.writer) == kvWriterUnknown {
			return fmt.Errorf("state domain change capture: cannot continue packed block %d publication from mark %d onto a writer with unidentifiable relationship to previous writer", blockNum, startMark)
		}
		if beginTxNum > continueCP.beginTxNum {
			return fmt.Errorf("state domain change capture: continuation beginTxNum %d excludes previously published beginTxNum %d", beginTxNum, continueCP.beginTxNum)
		}
		if continueCP.hasLastTxNum && endTxNum < continueCP.lastTxNum {
			return fmt.Errorf("state domain change capture: continuation endTxNum %d precedes published row txNum %d", endTxNum, continueCP.lastTxNum)
		}
	}
	s.domainCaptureRevertedPastAccepted = false
	s.domainCaptureRevertedAcceptedMark = 0
	s.domainCaptureRevertedToMark = 0
	s.domainCaptureHasUnpublishedStage = false
	s.domainCaptureUnpublishedStageStartMark = 0
	s.domainCaptureUnpublishedStageEpoch = 0
	if !continueCP.valid {
		// R21-P1-03: Always record any displaced written checkpoint's writer
		// stale under its own cp.blockNum, even across height switches.
		if cp.valid && cp.hasWrittenRows && cp.writer != nil {
			s.recordStalePublishedWriter(cp.blockNum, cp.writer)
		}
		s.domainPublishCheckpoint = domainCapturePublishCheckpoint{}
		s.domainCapturePendingPackedTransfer = false
	}
	s.restoreAndRetainNoJournalTouchesFromMark(startMark)
	s.setDomainChangeSetWriterRangeInternal(writer, blockNum, blockHash, beginTxNum, endTxNum, true)
	s.changeSet.captureAtCommit = false
	s.changeSet.journalMark = startMark
	if continueCP.valid {
		if inheritCopiedPrefix && !s.domainPublishCheckpoint.hasAcceptedState() {
			s.domainPublishCheckpoint = continueCP
			s.domainCaptureAdoptedCopiedPrefix = true
			if continueCP.publishedNoJournal {
				s.domainCapturePublishedNoJournal = true
			}
		}
		s.changeSet.flushedJournalMark = startMark
		s.changeSet.seq = continueCP.publishedSeq
		if continueCP.hasWrittenRows {
			if continueCP.beginTxNum < s.changeSet.beginTxNum {
				s.changeSet.beginTxNum = continueCP.beginTxNum
			}
			if continueCP.hasLastTxNum && continueCP.lastTxNum > s.changeSet.endTxNum {
				s.changeSet.endTxNum = continueCP.lastTxNum
			}
		}
		s.restoreFlushedFromPublishedBaseline(continueCP.publishedBaseline)
		// R21-P2-05: Latch pending packed-prefix transfer obligation whenever
		// continuing a written packed checkpoint onto a proven fresh writer so
		// Commit cannot write TxRange before FlushFinal/CollectFinal transfers
		// the packed prefix.
		s.domainCapturePendingPackedTransfer = continueCP.hasWrittenRows && continueCP.packedBlock &&
			len(continueCP.packedRows) > 0 &&
			(continueCP.writer == nil || compareKVWriters(writer, continueCP.writer) == kvWriterDifferent)
	} else {
		s.domainCapturePendingPackedTransfer = false
	}
	if startMark < s.journal.length() || len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 || s.hasCopiedUnpublishedHistory() {
		s.domainCaptureReconstructPending = true
		s.domainCaptureReconstructStartMark = startMark
		s.changeSet.reconstructPrefixPending = true
		s.changeSet.reconstructStartMark = startMark
	} else {
		s.domainCaptureReconstructPending = false
		s.domainCaptureReconstructStartMark = 0
		s.changeSet.reconstructPrefixPending = false
		s.changeSet.reconstructStartMark = 0
	}
	return nil
}

// SetDomainChangeTxNum sets the txNum stamped on subsequently flushed
// StateDomainChange rows. If the txNum falls outside the currently reserved
// block range, the range is widened so the persisted StateTxRange still covers
// every change emitted by this StateDB instance.
func (s *StateDB) SetDomainChangeTxNum(txNum uint64) {
	if !s.changeSet.enabled {
		return
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		if s.changeSet.invalidTxNumErr != nil {
			return
		}
		if s.domainPublishCheckpoint.valid && s.domainPublishCheckpoint.singlePassOnly && s.domainCaptureActiveStage == nil {
			s.changeSet.invalidTxNumErr = fmt.Errorf("state domain change capture: cannot modify txNum %d after single-pass stage finalization for block %d", txNum, s.changeSet.blockNum)
			return
		}
		if txNum < s.changeSet.beginTxNum || txNum > s.changeSet.endTxNum {
			s.changeSet.invalidTxNumErr = fmt.Errorf("state domain change capture: txNum %d outside single-pass planned range [%d,%d] for block %d", txNum, s.changeSet.beginTxNum, s.changeSet.endTxNum, s.changeSet.blockNum)
			return
		}
		s.changeSet.txNum = txNum
		return
	}
	// R20-P2-04: Reject decreasing txNum below a surviving written checkpoint.
	if cp := s.domainPublishCheckpoint; cp.valid && cp.hasWrittenRows &&
		cp.blockNum == s.changeSet.blockNum && cp.hasLastTxNum && txNum < cp.lastTxNum {
		s.changeSet.invalidTxNumErr = fmt.Errorf("state domain change capture: txNum %d precedes published txNum %d for block %d", txNum, cp.lastTxNum, s.changeSet.blockNum)
		return
	}
	s.changeSet.invalidTxNumErr = nil
	s.changeSet.txNum = txNum
	if txNum < s.changeSet.beginTxNum {
		s.changeSet.beginTxNum = txNum
	}
	if txNum > s.changeSet.endTxNum {
		s.changeSet.endTxNum = txNum
	}
}

func (s *StateDB) DomainChangeTxNumAtOrdinal(ordinal uint64) (uint64, error) {
	if s == nil || !s.changeSet.enabled {
		return rawdb.StateTxNumAt(0, ordinal)
	}
	return rawdb.StateTxNumAt(s.changeSet.beginTxNum, ordinal)
}

func (s *StateDB) DomainChangeJournalMark() int {
	if s == nil {
		return 0
	}
	return s.journal.length()
}

func (s *StateDB) FlushPendingDomainChanges(txNum uint64) error {
	if s == nil {
		return nil
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return fmt.Errorf("state domain change capture: direct FlushPendingDomainChanges is unsupported while single-pass commit stage is active; use DomainChangeStage")
	}
	if !s.changeSet.enabled || s.changeSet.captureAtCommit {
		return nil
	}
	return s.FlushDomainChangesSince(s.changeSet.journalMark, txNum)
}

// GetAccount returns the account at addr, or nil if not found.
func (s *StateDB) GetAccount(addr tcommon.Address) *types.Account {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if err := s.materializeAccountAllSplitDomains(obj); err != nil {
		return nil
	}
	if s.domainPublishCheckpoint.valid && s.domainPublishCheckpoint.singlePassOnly && s.domainCaptureActiveStage == nil {
		return obj.account.Copy()
	}
	return obj.account
}

// LoadAccount hydrates an account into the in-memory object cache without
// marking it dirty or appending to the journal. The caller must provide an
// account matching this StateDB's origin root.
func (s *StateDB) LoadAccount(acc *types.Account) {
	if acc == nil {
		return
	}
	addr := acc.Address()
	if obj, ok := s.stateObjects[addr]; ok {
		if !obj.deleted || obj.dirty {
			s.touchStateObject(obj)
			return
		}
		delete(s.stateObjects, addr)
		if s.lastStateObject == obj {
			s.lastStateObject = nil
		}
	}
	if obj := s.getStateObject(addr); obj != nil && !obj.deleted {
		clearCleanSplitDomainCaches(obj)
		obj.releaseStorage()
		obj.releaseLegacyStorageRows()
		s.resetObjectStorageCacheTier(obj)
		obj.storageCacheHits = 0
		obj.invalidateAccountProto()
		obj.account = acc.Copy()
		return
	}
	s.evictCleanAccount(addr)
	obj := s.newStateObject(addr, acc.Copy())
	obj.dirtySet = s.dirtyObjects
	s.stateObjects[addr] = obj
	s.lastStateObject = obj
	s.touchStateObject(obj)
}

// LoadAccountReference hydrates an account into the in-memory object cache
// without copying it. This is only for per-block hot-path caches that are
// cleared if block processing fails before commit.
func (s *StateDB) LoadAccountReference(acc *types.Account) {
	if acc == nil {
		return
	}
	addr := acc.Address()
	if obj, ok := s.stateObjects[addr]; ok {
		if !obj.deleted || obj.dirty {
			s.touchStateObject(obj)
			return
		}
		delete(s.stateObjects, addr)
		if s.lastStateObject == obj {
			s.lastStateObject = nil
		}
	}
	if obj := s.getStateObject(addr); obj != nil && !obj.deleted {
		clearCleanSplitDomainCaches(obj)
		obj.releaseStorage()
		obj.releaseLegacyStorageRows()
		s.resetObjectStorageCacheTier(obj)
		obj.storageCacheHits = 0
		obj.invalidateAccountProto()
		obj.account = acc
		return
	}
	s.evictCleanAccount(addr)
	obj := s.newStateObject(addr, acc)
	obj.dirtySet = s.dirtyObjects
	s.stateObjects[addr] = obj
	s.lastStateObject = obj
	s.touchStateObject(obj)
}

// LoadAccountSnapshotReference hydrates an account envelope into the in-memory
// object cache without copying the account. It is for hot-path block caches
// that are discarded if block processing fails before commit.
func (s *StateDB) LoadAccountSnapshotReference(snapshot *AccountSnapshot) {
	if snapshot == nil || snapshot.Account == nil {
		return
	}
	addr := snapshot.Account.Address()
	if obj, ok := s.stateObjects[addr]; ok {
		if !obj.deleted || obj.dirty {
			s.touchStateObject(obj)
			return
		}
		delete(s.stateObjects, addr)
		if s.lastStateObject == obj {
			s.lastStateObject = nil
		}
	}
	s.evictCleanAccount(addr)
	obj := s.newStateObject(addr, snapshot.Account)
	obj.accountProto = snapshot.AccountProto
	obj.accountKVRoot = snapshot.AccountKVRoot
	obj.accountKVGeneration = snapshot.AccountKVGeneration
	obj.accountKVGenerationDirty = false
	obj.codeHash = snapshot.CodeHash
	obj.dirtySet = s.dirtyObjects
	s.stateObjects[addr] = obj
	s.lastStateObject = obj
	s.touchStateObject(obj)
}

// CopyAccount returns a detached copy of the cached/live account.
func (s *StateDB) CopyAccount(addr tcommon.Address) *types.Account {
	account := s.GetAccount(addr)
	if account == nil {
		return nil
	}
	return account.Copy()
}

// AccountReference returns the cached/live account pointer without copying it.
// Callers must treat the returned account as immutable unless they own the
// StateDB lifecycle and clear any external cache on failure.
func (s *StateDB) AccountReference(addr tcommon.Address) *types.Account {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if s.domainPublishCheckpoint.valid && s.domainPublishCheckpoint.singlePassOnly && s.domainCaptureActiveStage == nil {
		return obj.account.Copy()
	}
	return obj.account
}

// AccountResourceReference returns the live account with only its resource row
// materialized.
func (s *StateDB) AccountResourceReference(addr tcommon.Address) *types.Account {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return nil
	}
	return obj.account
}

// AccountResourceUsageReference returns the live account with only the fields
// required to recover/fold per-resource usage for resource. BANDWIDTH usage
// lives entirely in the compact account envelope, avoiding an AccountResourceAux
// lookup on BANDWIDTH undelegations and self-destruct merges.
func (s *StateDB) AccountResourceUsageReference(addr tcommon.Address, resource corepb.ResourceCode) *types.Account {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if resource != corepb.ResourceCode_BANDWIDTH {
		if err := s.materializeAccountResource(obj); err != nil {
			return nil
		}
	}
	return obj.account
}

// AccountDelegationResourceReference is the read-only resource projection used
// by delegation's balance/usage calculations. BANDWIDTH uses the canonical
// index-0 point lookup (matching accountFrozenBandwidthForLimit) and skips
// AccountResourceAux (which stores Energy-only fields): valid java-tron state
// enforces MAX_FROZEN_NUMBER == 1, avoiding full KV prefix scans on every
// DelegateResource/UnDelegateResource transaction. V2 balances remain
// point-addressable via GetFrozenV2Amount.
func (s *StateDB) AccountDelegationResourceReference(addr tcommon.Address, resource corepb.ResourceCode) *types.Account {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if resource == corepb.ResourceCode_BANDWIDTH {
		if err := s.materializeAccountFrozenBandwidthCanonical(obj); err != nil {
			return nil
		}
	}
	if _, _, err := s.accountFrozenV2Amount(obj, resource); err != nil {
		return nil
	}
	if resource != corepb.ResourceCode_BANDWIDTH {
		if err := s.materializeAccountResource(obj); err != nil {
			return nil
		}
	}
	return obj.account
}

// AccountSnapshotReferenceInto refreshes snapshot with a cacheable view of the
// account envelope without copying the account proto. A nil snapshot allocates
// one; callers that cache the result across successful blocks can pass it back
// to avoid replacing the same small envelope on every block. Mutating the
// returned Account mutates the cached state object, so callers must only keep
// this across block boundaries where the snapshot is refreshed immediately
// after Commit.
func (s *StateDB) AccountSnapshotReferenceInto(addr tcommon.Address, snapshot *AccountSnapshot) *AccountSnapshot {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if snapshot == nil {
		snapshot = new(AccountSnapshot)
	}
	*snapshot = AccountSnapshot{
		Account:             obj.account,
		AccountProto:        obj.accountProto,
		AccountKVRoot:       obj.accountKVRoot,
		AccountKVGeneration: obj.accountKVGeneration,
		CodeHash:            obj.codeHash,
	}
	return snapshot
}

// AccountSnapshotReference returns a newly allocated cacheable account
// envelope. Long-lived hot-path caches should use AccountSnapshotReferenceInto
// to refresh their existing storage.
func (s *StateDB) AccountSnapshotReference(addr tcommon.Address) *AccountSnapshot {
	return s.AccountSnapshotReferenceInto(addr, nil)
}

// GetOrCreateAccount returns the state object at addr, creating it if it doesn't exist.
// When a new account is created, a nil-prev journal entry is recorded so that
// snapshot revert can delete it. Because this exported method exposes the
// otherwise-private wrapper identity, that wrapper is not reused after cache
// eviction. StateDB's own mutators use getOrCreateAccount instead.
//
// If creation fails due to a prior or current durable-state read error, the
// sticky StateDB error remains set (failing closed on Commit and mutation APIs)
// and a detached placeholder wrapper is returned without installing it into
// stateObjects, dirtyObjects, or the journal so existing callers that access
// Account() directly cannot nil-dereference.
func (s *StateDB) GetOrCreateAccount(addr tcommon.Address) *stateObject {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		placeholder := s.newEmptyStateObject(addr)
		placeholder.wrapperEscaped = true
		return placeholder
	}
	obj.wrapperEscaped = true
	return obj
}

func (s *StateDB) getOrCreateAccount(addr tcommon.Address) *stateObject {
	return s.getOrCreateAccountLoaded(addr, s.getStateObject(addr))
}

func (s *StateDB) getOrCreateAccountLoaded(addr tcommon.Address, obj *stateObject) *stateObject {
	if s.Error() != nil {
		return nil
	}
	if obj != nil && !obj.deleted {
		return obj
	}
	nextGeneration, durableGen, durableGenExists, err := s.nextAccountKVGenerationWithDurable(addr, obj)
	if err != nil {
		return nil
	}
	var (
		prevSynth    flushedSyntheticOwnerState
		hasPrevSynth bool
	)
	if obj == nil {
		// Preserve settled (overlay -> flushed -> copied) synthetic occupancy
		// even if an unaccepted disappearance preview temporarily hid it in pending*.
		if prevSynth, hasPrevSynth = s.effectiveCurrentSyntheticOwner(addr); !hasPrevSynth {
			prevSynth, hasPrevSynth = s.settledSyntheticOwner(addr)
		}
	}
	prevStartLatestLoaded := false
	var prevStartLatest []byte
	prevStartLatestExists := false
	prevStartLatestAliased := false
	if obj != nil && obj.deleted {
		prevStartLatestLoaded = obj.blockStartLatestLoaded
		prevStartLatest = obj.blockStartLatest
		prevStartLatestExists = obj.blockStartLatestExists
		prevStartLatestAliased = obj.blockStartLatestAliased
	} else if s.Error() == nil {
		prevStartLatestLoaded = true
	}
	// Journal the pre-create shape so revert can restore either a truly
	// missing account or a pending-delete object from an earlier tx in the
	// same block.
	beforeJournalLen := s.journal.length()
	s.journalAccount(addr, obj)
	if hasPrevSynth && s.journal.length() > beforeJournalLen {
		// Preserve the published synthetic owner's envelope for history while
		// keeping e.prev == nil for rollback, and resolve dynamically against
		// the collection boundary via prevSyntheticCandidate so discarded
		// previews still emit absent->new.
		if ac, ok := s.journal.entries[s.journal.length()-1].(*accountChange); ok && ac != nil && ac.address == addr && ac.prev == nil {
			ac.prevSyntheticCandidate = true
			if len(prevSynth.envelope) > 0 {
				ac.prevLatest = bytes.Clone(prevSynth.envelope)
			}
		}
	}
	prevObj := obj
	// If a contract was self-destructed and recreated in the same block, carry
	// forward any uncommitted in-memory ContractRuntimeState (TIP-1327 dynamic
	// energy state) without doing disk reads; prior-block ContractRuntimeState
	// is resolved by ReadContractState walking prior generations.
	var preservedInMemoryRuntimeState []byte
	if nextGeneration > 0 && prevObj != nil {
		if e, ok := prevObj.kvDirty[contractStateCompositeKey]; ok && persistsDirtyKVOnAccountDelete(kvdomains.ContractRuntimeState, string(contractStateKVKey), e) && len(e.val) > 0 {
			preservedInMemoryRuntimeState = append([]byte(nil), e.val...)
		}
	}
	// Any exact storage sample belongs to the old object/incarnation. Settle it
	// before replacing the stateObjects entry so the recreated account cannot
	// produce false sampled-key reuse.
	s.settleOversizedStorageSample(addr)
	obj = s.newEmptyStateObject(addr)
	obj.accountKVGeneration = nextGeneration
	obj.blockStartLatest = prevStartLatest
	obj.blockStartLatestExists = prevStartLatestExists
	obj.blockStartLatestLoaded = prevStartLatestLoaded
	obj.blockStartLatestAliased = prevStartLatestAliased
	// A non-zero generation means this is a recreate after SELFDESTRUCT: the
	// counter was bumped past the destroyed incarnation, which is semantically a
	// generation reset (a fresh KV namespace). Record it exactly as
	// ResetAccountKV does so the bump is reflected everywhere archive history is
	// built:
	//   - mark the generation dirty so Commit writes the bumped KVGeneration row
	//     (writeAccountKVGeneration);
	//   - journal a kvResetChange so the journal-capture path emits the
	//     StateFlatDomainKVGeneration change-set entry (collectJournalDomainChanges
	//     only derives generation changes from kvResetChange).
	// Without the change-set entry, row-seeded archive readers
	// (rawdb.ReadStateAccountKVAsOfTxNum, reached via GetAccountKVAsOf) cannot
	// cross the generation boundary and leak the destroyed account's storage into
	// the recreated account. Live execution and StorageAt read the generation
	// from the in-memory object / envelope, so this never affected execution or
	// the java AccountStateRoot. A fresh account (generation 0) records nothing,
	// matching prior behavior.
	if nextGeneration > 0 {
		var prevDirty map[string]kvEntry
		var prevKVDirtyLiveCount int
		var prevGenerationDirty bool
		var prevContractMeta *contractpb.SmartContract
		var prevContractMetaEncoded []byte
		var prevContractMetaDirty bool
		var prevStorage map[tcommon.Hash]storageSlot
		var prevStorageHighWater int
		var prevDirtyStorage map[tcommon.Hash]storageOrigin
		var prevDirtyStorageHighWater int
		if prevObj != nil {
			prevGenerationDirty = prevObj.accountKVGenerationDirty
			if len(prevObj.kvDirty) > 0 {
				prevDirty = make(map[string]kvEntry, len(prevObj.kvDirty))
				for k, v := range prevObj.kvDirty {
					prevDirty[k] = v
				}
				prevKVDirtyLiveCount = prevObj.kvDirtyLiveCount
			}
			prevContractMeta = prevObj.contractMeta
			prevContractMetaEncoded = bytes.Clone(prevObj.contractMetaEncoded)
			prevContractMetaDirty = prevObj.contractMetaDirty
			prevStorage = prevObj.storage
			prevStorageHighWater = prevObj.storageHighWater
			prevDirtyStorage = prevObj.dirtyStorage
			prevDirtyStorageHighWater = prevObj.dirtyStorageHighWater
		}
		if prevDirty == nil {
			prevDirty = make(map[string]kvEntry)
		}
		prevRoot := EmptyKVRoot
		if prevObj != nil {
			prevRoot = prevObj.accountKVRoot
		}
		s.journal.append(kvResetChange{
			address:                   addr,
			prevRoot:                  prevRoot,
			prevGeneration:            nextGeneration - 1,
			prevGenerationExists:      true,
			prevGenerationDirty:       prevGenerationDirty,
			historyPrevGen:            durableGen,
			historyPrevGenExists:      durableGenExists,
			hasHistoryPrevGen:         prevObj == nil,
			fromAccountCreate:         true,
			prevDirty:                 prevDirty,
			prevKVDirtyLiveCount:      prevKVDirtyLiveCount,
			prevContractMeta:          prevContractMeta,
			prevContractMetaEncoded:   prevContractMetaEncoded,
			prevContractMetaDirty:     prevContractMetaDirty,
			prevStorage:               prevStorage,
			prevStorageHighWater:      prevStorageHighWater,
			prevDirtyStorage:          prevDirtyStorage,
			prevDirtyStorageHighWater: prevDirtyStorageHighWater,
			resetAtFinalizeEpoch:      s.txFinalizeEpoch,
		})
		obj.accountKVGenerationDirty = true
	}
	// Recreating an address after SELFDESTRUCT must not resurrect stale code
	// or contract metadata from rawdb. java-tron deletes CodeStore and
	// ContractStore alongside the account; keep that deletion intent on the
	// new in-memory object until Commit removes the raw keys.
	obj.codeDirty = true
	obj.contractMetaDirty = true
	s.markContractMetaDirty(addr)
	// The new object is born dirty (created/accountDirty); record it directly
	// since this path constructs the object instead of going through markDirty.
	obj.dirtySet = s.dirtyObjects
	s.evictCleanAccount(addr)
	s.dirtyObjects[addr] = struct{}{}
	s.stateObjects[addr] = obj
	s.lastStateObject = obj
	s.touchStateObject(obj)
	if len(preservedInMemoryRuntimeState) > 0 {
		if err := s.SetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey, preservedInMemoryRuntimeState); err != nil {
			s.recordStateError(fmt.Sprintf("preserve contract runtime state %s", addr.Hex()), err)
		}
	}
	return obj
}

// GetBalance returns the TRX balance of the account.
func (s *StateDB) GetBalance(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.Balance()
}

// AddBalance adds amount to the account's balance.
func (s *StateDB) AddBalance(addr tcommon.Address, amount int64) {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldBalance)
	obj.account.SetBalance(obj.account.Balance() + amount)
	obj.markDirty()
	s.recordBalanceTraceChange(addr, amount)
}

// AddSettlementBalance performs the same canonical serial mutation as
// AddBalance for protocol fee settlements (e.g. blackhole account credits).
func (s *StateDB) AddSettlementBalance(addr tcommon.Address, amount int64) {
	if s == nil {
		return
	}
	s.AddBalance(addr, amount)
}

// SubBalance subtracts amount from the account's balance.
func (s *StateDB) SubBalance(addr tcommon.Address, amount int64) error {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return ErrInsufficientBalance
	}
	if obj.account.Balance() < amount {
		return ErrInsufficientBalance
	}
	s.journalAccountScalarField(addr, obj, localAccFieldBalance)
	obj.account.SetBalance(obj.account.Balance() - amount)
	obj.markDirty()
	s.recordBalanceTraceChange(addr, -amount)
	return nil
}

// GetTRC10Balance returns the split Account.assetV2 value for tokenID.
func (s *StateDB) GetTRC10Balance(addr tcommon.Address, tokenID int64) int64 {
	return s.trc10Balance(addr, kvdomains.AccountAssetV2, s.trc10TokenKey(tokenID))
}

// GetTRC10BalanceByName returns the legacy pre-AllowSameTokenName TRC10
// balance stored in Account.asset keyed by token name.
func (s *StateDB) GetTRC10BalanceByName(addr tcommon.Address, name []byte) int64 {
	return s.trc10Balance(addr, kvdomains.AccountAsset, name)
}

// SetTRC10Balance writes one split Account.assetV2 row.
func (s *StateDB) SetTRC10Balance(addr tcommon.Address, tokenID int64, amount int64) {
	s.setTRC10BalanceKey(addr, kvdomains.AccountAssetV2, s.trc10TokenKey(tokenID), amount)
}

// SetTRC10BalanceByName sets the legacy Account.asset balance keyed by token name.
func (s *StateDB) SetTRC10BalanceByName(addr tcommon.Address, name []byte, amount int64) {
	s.setTRC10BalanceKey(addr, kvdomains.AccountAsset, name, amount)
}

// SetTRC10BalanceLegacyAndV2 mirrors java-tron AccountCapsule.addAssetAmountV2
// before AllowSameTokenName: the legacy Account.asset value is authoritative,
// and Account.assetV2 is kept in lockstep under the token ID.
func (s *StateDB) SetTRC10BalanceLegacyAndV2(addr tcommon.Address, name []byte, tokenID int64, amount int64) {
	s.setTRC10BalanceKey(addr, kvdomains.AccountAsset, name, amount)
	if tokenID > 0 {
		s.setTRC10BalanceKey(addr, kvdomains.AccountAssetV2, s.trc10TokenKey(tokenID), amount)
	}
}

// setTRC10BalanceLegacyAndV2Changed is the arithmetic-mutation counterpart of
// SetTRC10BalanceLegacyAndV2. The legacy balance was just read to compute
// amount, while the pre-AllowSameTokenName V2 row is a required mirror. Avoid
// rereading that mirror only to establish its pre-image; rollback and optional
// history capture retain their exact semantics through the journal path.
func (s *StateDB) setTRC10BalanceLegacyAndV2Changed(addr tcommon.Address, name []byte, tokenID int64, amount int64) {
	s.setTRC10BalanceKey(addr, kvdomains.AccountAsset, name, amount)
	if tokenID > 0 {
		_ = s.setAccountAuxValueUnconditional(addr, kvdomains.AccountAssetV2, s.trc10TokenKey(tokenID), amount)
	}
}

func (s *StateDB) GetTRC10BalanceFinal(addr tcommon.Address, name []byte, tokenID int64, allowSameTokenName bool) int64 {
	value, _ := s.GetTRC10BalanceFinalStrict(addr, name, tokenID, allowSameTokenName)
	return value
}

// GetTRC10BalanceFinalStrict is the consensus-path balance reader. Unlike the
// compatibility getter, it surfaces malformed split rows directly while also
// poisoning the StateDB so transaction boundaries cannot continue execution.
func (s *StateDB) GetTRC10BalanceFinalStrict(addr tcommon.Address, name []byte, tokenID int64, allowSameTokenName bool) (int64, error) {
	var domain kvdomains.KVDomain
	var key []byte
	if allowSameTokenName {
		domain = kvdomains.AccountAssetV2
		key = s.trc10TokenKey(tokenID)
	} else {
		domain = kvdomains.AccountAsset
		key = name
	}
	value, _, err := s.accountAuxValue(addr, domain, key)
	return value, err
}

// SetTRC10BalanceFinal writes an already-computed final balance without first
// reading the current balance again. Callers that validated the arithmetic can
// therefore carry the same read through execution. Before
// AllowSameTokenName, the legacy name-keyed value remains authoritative and
// the V2 id-keyed value is updated as java-tron's mandatory migration mirror.
func (s *StateDB) SetTRC10BalanceFinal(addr tcommon.Address, name []byte, tokenID int64, amount int64, allowSameTokenName bool) {
	_ = s.SetTRC10BalanceFinalStrict(addr, name, tokenID, amount, allowSameTokenName)
}

// SetTRC10BalanceFinalStrict is the error-returning execution counterpart used
// by TransferAsset. Before AllowSameTokenName both authoritative and mirror
// legs remain transaction-journaled, but no write error is discarded.
func (s *StateDB) SetTRC10BalanceFinalStrict(addr tcommon.Address, name []byte, tokenID int64, amount int64, allowSameTokenName bool) error {
	if allowSameTokenName {
		return s.setAccountAuxValue(addr, kvdomains.AccountAssetV2, s.trc10TokenKey(tokenID), amount)
	}
	if err := s.setAccountAuxValue(addr, kvdomains.AccountAsset, name, amount); err != nil {
		return err
	}
	if tokenID <= 0 {
		return nil
	}
	return s.setAccountAuxValueUnconditional(addr, kvdomains.AccountAssetV2, s.trc10TokenKey(tokenID), amount)
}

func (s *StateDB) AddTRC10BalanceFinal(addr tcommon.Address, name []byte, tokenID int64, amount int64, allowSameTokenName bool) {
	if allowSameTokenName {
		s.AddTRC10Balance(addr, tokenID, amount)
		return
	}
	current := s.GetTRC10BalanceByName(addr, name)
	s.setTRC10BalanceLegacyAndV2Changed(addr, name, tokenID, current+amount)
}

func (s *StateDB) SubTRC10BalanceFinal(addr tcommon.Address, name []byte, tokenID int64, amount int64, allowSameTokenName bool) error {
	if allowSameTokenName {
		return s.SubTRC10Balance(addr, tokenID, amount)
	}
	current := s.GetTRC10BalanceByName(addr, name)
	if current < amount {
		return ErrInsufficientBalance
	}
	s.setTRC10BalanceLegacyAndV2Changed(addr, name, tokenID, current-amount)
	return nil
}

// SetAssetIssued records the issued TRC10 token's name and ID on the issuer
// account, mirroring java-tron's AssetIssueActuator (accountCapsule
// .setAssetIssuedName / .setAssetIssuedID). These fields are part of the
// persisted account proto, so they must live in state — not be derived at
// read time — or the conformance digest diverges at the issuance block.
func (s *StateDB) SetAssetIssued(addr tcommon.Address, name []byte, id string) {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldAssetIssued)
	pb := obj.account.Proto()
	pb.AssetIssuedName = bytes.Clone(name)
	pb.AssetIssued_ID = []byte(id)
	obj.markDirty()
}

// AddFrozenSupply appends split frozen-supply rows in java-tron list order.
func (s *StateDB) AddFrozenSupply(addr tcommon.Address, frozen []*corepb.Account_Frozen) {
	if len(frozen) == 0 {
		return
	}
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	s.recordStateError("addAccountFrozenSupply", s.addAccountFrozenSupply(obj, frozen))
}

func (s *StateDB) RemoveExpiredFrozenSupply(addr tcommon.Address, now int64) int64 {
	obj := s.getStateObject(addr)
	if obj == nil {
		return 0
	}
	amount, err := s.removeExpiredAccountFrozenSupply(obj, now)
	if err != nil {
		return 0
	}
	return amount
}

// AddTRC10Balance credits amount TRC10 tokens to addr.
func (s *StateDB) AddTRC10Balance(addr tcommon.Address, tokenID int64, amount int64) {
	s.SetTRC10Balance(addr, tokenID, s.GetTRC10Balance(addr, tokenID)+amount)
}

// SubTRC10Balance debits amount TRC10 tokens from addr.
// Returns ErrInsufficientBalance if addr has fewer than amount tokens.
func (s *StateDB) SubTRC10Balance(addr tcommon.Address, tokenID int64, amount int64) error {
	current := s.GetTRC10Balance(addr, tokenID)
	if current < amount {
		return ErrInsufficientBalance
	}
	s.SetTRC10Balance(addr, tokenID, current-amount)
	return nil
}

// MarkJavaAccountStorePut records that java-tron unconditionally invoked
// AccountStore.put(addr) without necessarily modifying any flat-state Account
// field (e.g. MUtil.transferAllToken on an empty asset map, SELFDESTRUCT
// freeze/freezeV2 inheritor updates, or TransactionTrace's Proposal 103
// zero-energy origin/caller put). The journal entry ensures
// JavaAccountStateRoot refreshes addr's accountTrie leaf on commit while
// rolling back automatically if the enclosing VM frame or transaction reverts.
func (s *StateDB) MarkJavaAccountStorePut(addr tcommon.Address) {
	if addr == (tcommon.Address{}) {
		return
	}
	if obj := s.getStateObject(addr); obj == nil || obj.deleted {
		return
	}
	s.journal.append(javaAccountPutChange{address: addr})
}

// TransferAllTRC10Balance moves every AssetV2 token balance from one account
// to another, leaving explicit zero entries on the source account. This
// mirrors java-tron MUtil.transferAllToken, used by SELFDESTRUCT.
func (s *StateDB) TransferAllTRC10Balance(from, to tcommon.Address) {
	fromObj := s.getStateObject(from)
	if fromObj == nil || fromObj.deleted || fromObj.account == nil {
		return
	}
	balances := make(map[string]int64)
	if err := s.IterateAccountKV(from, kvdomains.AccountAssetV2, nil, func(key, value []byte) (bool, error) {
		amount, err := decodeAccountAuxInt64(value)
		if err != nil {
			return false, err
		}
		balances[string(key)] = amount
		return true, nil
	}); err != nil {
		s.recordStateError("transfer all TRC10 balances", err)
		return
	}
	for tokenID, amount := range balances {
		key := ownedStringBytes(tokenID)
		toAmount := s.trc10Balance(to, kvdomains.AccountAssetV2, key)
		s.setTRC10BalanceKey(to, kvdomains.AccountAssetV2, key, toAmount+amount)
		s.setTRC10BalanceKey(from, kvdomains.AccountAssetV2, key, 0)
	}
	clearTRC10PointCache(fromObj)
	// MUtil.transferAllToken (MUtil.java:39-40) unconditionally calls
	// deposit.putAccountValue(fromAddress, ...) and putAccountValue(toAddress, ...)
	// even when fromAccountCap.getAssetMapV2() is empty, which triggers
	// AccountStore.put -> AccountStateCallBack -> accountTrie updates for both.
	s.MarkJavaAccountStorePut(from)
	s.MarkJavaAccountStorePut(to)
}

// IsFrozenClaimed returns whether frozen_supply entry at index has been claimed.
func (s *StateDB) IsFrozenClaimed(addr tcommon.Address, tokenID int64, index uint32) bool {
	v := s.GetState(addr, trc10FrozenClaimedSlot(tokenID, index))
	return v[31] != 0
}

// SetFrozenClaimed marks frozen_supply entry at index as claimed.
//
// Pre-warms the storage cache via GetState so that SetState's journal entry
// records the real disk pre-value (not zero). Callers in production today
// (UnfreezeSupplyActuator) already pre-warm via IsFrozenClaimed, but the
// pre-warm here defends against future direct callers and keeps this
// function structurally aligned with writeHistoryBlockHash's fix — both
// are direct-SetState paths bypassing the TVM's opSload pre-warm.
func (s *StateDB) SetFrozenClaimed(addr tcommon.Address, tokenID int64, index uint32) {
	slot := trc10FrozenClaimedSlot(tokenID, index)
	_ = s.GetState(addr, slot)
	var v tcommon.Hash
	v[31] = 0x01
	s.SetState(addr, slot, v)
}

// AddFreezeV2 adds a freeze entry for the given resource type.
func (s *StateDB) AddFreezeV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.recordStateError("addAccountFrozenV2", s.addAccountFrozenV2(obj, resourceType, amount))
}

// ClearV2Freeze zeroes an account's Stake-2.0 freeze state in place, mirroring
// java-tron's clearOwnerFreezeV2 (clearFrozenV2 + setNetUsage(0) +
// setNewWindowSize(BANDWIDTH,0) + setEnergyUsage(0) + setNewWindowSize(ENERGY,0)
// + clearUnfrozenV2) used by the SELFDESTRUCT path under allow_tvm_freeze_v2.
// Only the window *size* is zeroed (the optimized flag is left as the preceding
// usage recovery set it, matching java setNewWindowSize); the latest-consume
// times are likewise left untouched here.
func (s *StateDB) ClearV2Freeze(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldNetUsage|localAccFieldNetWindow)
	_ = s.clearAccountFrozenV2(obj)
	obj.account.SetNetUsage(0)
	obj.account.SetNewNetWindowSize(0)
	obj.account.SetEnergyUsage(0)
	obj.account.SetNewEnergyWindowSize(0)
	_ = s.writeAccountResource(obj)
	_ = s.clearAccountUnfrozenV2(obj)
	obj.markDirty()
}

// --- V1 Stake (Stake 1.0) StateDB methods ---

// GetFreezeV1BandwidthCount returns the number of legacy bandwidth-frozen
// entries stored for addr. FreezeBalanceProcessor validates this exact protobuf
// cardinality before either BANDWIDTH or ENERGY freezes: java-tron accepts only
// zero or one entry and rejects malformed/migrated accounts with any other
// count. The fast materializer probes indexes 0 and 1 on every transaction so
// speculative execution depends on the same physical rows even when the value
// was cached by an earlier transaction.
func (s *StateDB) GetFreezeV1BandwidthCount(addr tcommon.Address) (int, error) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0, nil
	}
	if err := s.materializeAccountFrozenBandwidthFast(obj); err != nil {
		return 0, err
	}
	return len(obj.account.FrozenBandwidthList()), nil
}

func (s *StateDB) FreezeV1Bandwidth(addr tcommon.Address, amount, expireTimeMs int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	rows, err := s.accountFrozenBandwidthRows(obj)
	if err != nil {
		return
	}
	var total int64
	for _, row := range rows {
		total += row.entry.FrozenBalance
	}
	_ = s.writeAccountFrozenBandwidthReplacing(obj, rows, []*corepb.Account_Frozen{{
		FrozenBalance: total + amount,
		ExpireTime:    expireTimeMs,
	}})
}

func (s *StateDB) UnfreezeV1Bandwidth(addr tcommon.Address, blockTimeMs int64) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	refunded, err := s.removeExpiredAccountFrozenBandwidth(obj, blockTimeMs)
	if err != nil {
		return 0
	}
	return refunded
}

func (s *StateDB) FreezeV1Energy(addr tcommon.Address, amount, expireTimeMs int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
		// java-tron FreezeBalanceActuator/FreezeBalanceProcessor accumulate the
		// amount but set the slot expiry to this freeze's newly calculated time
		// unconditionally. Taking max(expiry) diverges when frozen duration is
		// shortened or imported state carries a later timestamp.
		obj.account.SetFrozenEnergy(obj.account.FrozenEnergyAmount()+amount, expireTimeMs)
	})
}

// ClearV1Freeze zeroes an account's V1 frozen bandwidth and energy slots in
// place, mirroring java-tron's clearOwnerFreeze (AccountCapsule
// setFrozenForBandwidth(0,0) / setFrozenForEnergy(0,0)) used by the SELFDESTRUCT
// path under allow_tvm_selfdestruct_restriction. Both slots are left
// present-but-zero to match java's proto encoding.
func (s *StateDB) ClearV1Freeze(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return
	}
	_ = s.setAccountFrozenBandwidth(obj, 0, 0)
	obj.account.SetFrozenEnergy(0, 0)
	_ = s.writeAccountResource(obj)
}

func (s *StateDB) FreezeV1TronPower(addr tcommon.Address, amount, expireTimeMs int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.addAccountTronPower(obj, amount, expireTimeMs)
}

func (s *StateDB) UnfreezeV1TronPower(addr tcommon.Address, blockTimeMs int64) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	amount, err := s.removeExpiredAccountTronPower(obj, blockTimeMs)
	if err != nil {
		return 0
	}
	return amount
}

func (s *StateDB) UnfreezeV1Energy(addr tcommon.Address, blockTimeMs int64) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return 0
	}
	if obj.account.FrozenEnergyExpireTime() > blockTimeMs {
		return 0
	}
	amount := obj.account.FrozenEnergyAmount()
	if amount == 0 {
		return 0
	}
	obj.account.ClearFrozenEnergy()
	_ = s.writeAccountResource(obj)
	return amount
}

func (s *StateDB) GetDelegatedFrozenV1Bandwidth(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.DelegatedFrozenBandwidth()
}

func (s *StateDB) GetDelegatedFrozenV1Energy(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return 0
	}
	return obj.account.DelegatedFrozenEnergy()
}

func (s *StateDB) FreezeV1DelegatedBandwidth(owner, receiver tcommon.Address, amount int64) {
	ownerObj := s.getStateObject(owner)
	if ownerObj == nil || ownerObj.deleted {
		return
	}
	s.journalAccountWithMask(owner, ownerObj, localAccFieldDelegatedV1Bandwidth)
	ownerObj.account.SetDelegatedFrozenBandwidth(ownerObj.account.DelegatedFrozenBandwidth() + amount)
	ownerObj.markDirty()

	recvObj := s.getStateObject(receiver)
	if recvObj == nil || recvObj.deleted {
		return
	}
	s.journalAccountWithMask(receiver, recvObj, localAccFieldAcquiredDelegatedV1Bandwidth)
	recvObj.account.SetAcquiredDelegatedFrozenBandwidth(recvObj.account.AcquiredDelegatedFrozenBandwidth() + amount)
	recvObj.markDirty()
}

func (s *StateDB) UnfreezeV1DelegatedBandwidth(owner, receiver tcommon.Address, amount int64) {
	ownerObj := s.getStateObject(owner)
	if ownerObj == nil || ownerObj.deleted {
		return
	}
	s.journalAccountWithMask(owner, ownerObj, localAccFieldDelegatedV1Bandwidth)
	ownerObj.account.SetDelegatedFrozenBandwidth(ownerObj.account.DelegatedFrozenBandwidth() - amount)
	ownerObj.markDirty()

	recvObj := s.getStateObject(receiver)
	if recvObj == nil || recvObj.deleted {
		return
	}
	s.journalAccountWithMask(receiver, recvObj, localAccFieldAcquiredDelegatedV1Bandwidth)
	v := recvObj.account.AcquiredDelegatedFrozenBandwidth() - amount
	if v < 0 {
		v = 0
	}
	recvObj.account.SetAcquiredDelegatedFrozenBandwidth(v)
	recvObj.markDirty()
}

func (s *StateDB) FreezeV1DelegatedEnergy(owner, receiver tcommon.Address, amount int64) {
	ownerObj := s.getStateObject(owner)
	if ownerObj == nil || ownerObj.deleted {
		return
	}
	if err := s.mutateAccountResource(ownerObj, func(_ *corepb.Account_AccountResource) {
		ownerObj.account.SetDelegatedFrozenEnergy(ownerObj.account.DelegatedFrozenEnergy() + amount)
	}); err != nil {
		return
	}

	recvObj := s.getStateObject(receiver)
	if recvObj == nil || recvObj.deleted {
		return
	}
	_ = s.mutateAccountResource(recvObj, func(_ *corepb.Account_AccountResource) {
		recvObj.account.SetAcquiredDelegatedFrozenEnergy(recvObj.account.AcquiredDelegatedFrozenEnergy() + amount)
	})
}

func (s *StateDB) UnfreezeV1DelegatedEnergy(owner, receiver tcommon.Address, amount int64) {
	ownerObj := s.getStateObject(owner)
	if ownerObj == nil || ownerObj.deleted {
		return
	}
	if err := s.mutateAccountResource(ownerObj, func(_ *corepb.Account_AccountResource) {
		ownerObj.account.SetDelegatedFrozenEnergy(ownerObj.account.DelegatedFrozenEnergy() - amount)
	}); err != nil {
		return
	}

	recvObj := s.getStateObject(receiver)
	if recvObj == nil || recvObj.deleted {
		return
	}
	_ = s.mutateAccountResource(recvObj, func(_ *corepb.Account_AccountResource) {
		v := recvObj.account.AcquiredDelegatedFrozenEnergy() - amount
		if v < 0 {
			v = 0
		}
		recvObj.account.SetAcquiredDelegatedFrozenEnergy(v)
	})
}

// trxPrecisionState is SUN per TRX, used for V1 delegated-weight rounding.
const trxPrecisionState = 1_000_000

// UnfreezeV1DelegatedOwner decrements ONLY the owner's delegated frozen balance
// for the resource. The receiver's acquired-delegated balance is handled
// separately (see DecrementReceiverAcquired) so the actuator can mirror
// java-tron UnfreezeBalanceActuator's contract-receiver skip: for a Contract
// receiver under allow_tvm_constantinople java never touches the receiver.
func (s *StateDB) UnfreezeV1DelegatedOwner(owner tcommon.Address, amount int64, resource corepb.ResourceCode) {
	obj := s.getStateObject(owner)
	if obj == nil || obj.deleted {
		return
	}
	switch resource {
	case corepb.ResourceCode_BANDWIDTH:
		s.journalAccountWithMask(owner, obj, localAccFieldDelegatedV1Bandwidth)
		obj.account.SetDelegatedFrozenBandwidth(obj.account.DelegatedFrozenBandwidth() - amount)
		obj.markDirty()
	case corepb.ResourceCode_ENERGY:
		_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
			obj.account.SetDelegatedFrozenEnergy(obj.account.DelegatedFrozenEnergy() - amount)
		})
	}
}

// DecrementReceiverAcquired mirrors java-tron UnfreezeBalanceActuator's
// non-contract receiver branch: it decrements the receiver's acquired-delegated
// frozen balance for the resource and returns the exact weight delta
// (newWeight - oldWeight, in TRX). With AllowTvmSolidity059 active the acquired
// balance is clamped to 0 on underflow and oldWeight is taken as amount/TRX
// (java's underflow guard); otherwise it decrements raw (may go negative,
// matching java's pre-Solidity059 addAcquired(-amount)).
func (s *StateDB) DecrementReceiverAcquired(receiver tcommon.Address, amount int64, resource corepb.ResourceCode, solidity059 bool) int64 {
	obj := s.getStateObject(receiver)
	if obj == nil || obj.deleted {
		return 0
	}
	var acquired int64
	switch resource {
	case corepb.ResourceCode_BANDWIDTH:
		s.journalAccountWithMask(receiver, obj, localAccFieldAcquiredDelegatedV1Bandwidth)
		acquired = obj.account.AcquiredDelegatedFrozenBandwidth()
	case corepb.ResourceCode_ENERGY:
		if err := s.materializeAccountResource(obj); err != nil {
			return 0
		}
		acquired = obj.account.AcquiredDelegatedFrozenEnergy()
	default:
		return 0
	}
	var oldW, newAcquired int64
	if solidity059 && acquired < amount {
		oldW = amount / trxPrecisionState
		newAcquired = 0
	} else {
		oldW = acquired / trxPrecisionState
		newAcquired = acquired - amount
	}
	switch resource {
	case corepb.ResourceCode_BANDWIDTH:
		obj.account.SetAcquiredDelegatedFrozenBandwidth(newAcquired)
		obj.markDirty()
	case corepb.ResourceCode_ENERGY:
		obj.account.SetAcquiredDelegatedFrozenEnergy(newAcquired)
		_ = s.writeAccountResource(obj)
	}
	return newAcquired/trxPrecisionState - oldW
}

// GetStateObject returns the account for addr (nil if not found). Used by tests and later tasks.
func (s *StateDB) GetStateObject(addr tcommon.Address) *types.Account {
	return s.GetAccount(addr)
}

// GetWitness returns the witness at addr.
func (s *StateDB) GetWitness(addr tcommon.Address) *types.Witness {
	if w := s.getWitnessRef(addr); w != nil {
		return w.Copy()
	}
	return nil
}

func (s *StateDB) getWitnessRef(addr tcommon.Address) *types.Witness {
	if obj := s.stateObjects[addr]; obj != nil && (obj.deleted || obj.selfDestructed) {
		return nil
	}
	if w := s.witnesses[addr]; w != nil {
		return w
	}
	w, err := s.readWitnessCapsule(addr)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read witness %s", addr.Hex()), err)
		return nil
	}
	if w == nil {
		return nil
	}
	s.witnesses[addr] = w.Copy()
	return s.witnesses[addr]
}

// LoadWitness hydrates the in-memory witness cache from an external record
// without marking the address dirty or appending to the journal. Legacy tests
// and compatibility fallback paths use it to seed records that are not yet in
// the native witness domain.
//
// Stores a deep copy of w so the in-memory map does not alias the
// caller's record (the caller typically discards w after this call, but
// subsequent mutations would otherwise leak back into the rawdb-returned
// pointer).
func (s *StateDB) LoadWitness(w *types.Witness) {
	if w == nil {
		return
	}
	s.witnesses[w.Address()] = w.Copy()
}

// PutWitness stores a witness, journaling the previous state for revert.
// The new record carries only the URL; counters reset to zero. Use
// SetWitnessURL when updating an existing witness so that VoteCount /
// production counters survive the URL change (java-tron parity).
//
// Marks the address dirty so FlushWitnesses persists it. For preload use
// GetWitness (native domain) or LoadWitness (external record) instead.
func (s *StateDB) PutWitness(addr tcommon.Address, url string) {
	s.journalWitness(addr)
	s.witnesses[addr] = types.NewWitness(addr, url)
	s.dirtyWitnesses[addr] = struct{}{}
	s.standbyWitnessVersion++
}

// SetWitnessURL updates the URL on the existing in-memory witness without
// resetting VoteCount / production counters. Mirrors java-tron's
// WitnessCapsule.setUrl semantics where only the URL field is mutated.
//
// Marks the address dirty so FlushWitnesses persists it.
func (s *StateDB) SetWitnessURL(addr tcommon.Address, url string) {
	existing := s.getWitnessRef(addr)
	if existing == nil {
		// No in-memory record — promote a fresh one. Caller is responsible
		// for ensuring counters are loaded separately if needed.
		s.journalWitness(addr)
		s.witnesses[addr] = types.NewWitness(addr, url)
		s.dirtyWitnesses[addr] = struct{}{}
		s.standbyWitnessVersion++
		return
	}
	s.journalWitness(addr)
	existing.Proto().Url = url
	s.dirtyWitnesses[addr] = struct{}{}
}

// FlushWitnesses persists the in-memory witness deltas (VoteCount, URL) into
// the native witness account-KV domain. Called by applyBlock between
// ProcessBlock and ApplyBlockStatistics so VoteWitness / Unfreeze /
// WitnessUpdate effects on VoteCount and URL survive across blocks.
//
// Mirrors java-tron's pattern where VoteWitnessActuator writes to
// VotesStore and MaintenanceManager.countVote drains it into WitnessStore;
// the per-block merge here keeps the in-memory cache aligned with the rooted
// capsule so the next block sees the updated VoteCount.
//
// Only addresses in s.dirtyWitnesses are flushed: a no-op block (no
// VoteWitness, no WitnessUpdate, no Unfreeze touching votes) does zero
// persistence work. The dirty set is cleared at the end so a
// subsequent applyBlock on the same StateDB instance starts clean.
func (s *StateDB) FlushWitnesses() {
	for addr := range s.dirtyWitnesses {
		w := s.witnesses[addr]
		if w == nil {
			// A direct capsule deletion may have invalidated the cached value.
			continue
		}
		if obj := s.getStateObject(addr); obj != nil && (obj.deleted || obj.selfDestructed) {
			continue
		}
		stored, err := s.readWitnessCapsule(addr)
		if err != nil {
			s.recordStateError("flush witness", err)
			continue
		}
		if stored == nil {
			// Witness not yet persisted (e.g. WitnessCreateActuator
			// already wrote it via ctx.DB earlier in this block, OR a
			// new witness materialised purely in memory). Write the
			// in-memory record so its VoteCount/URL land — counters
			// default to 0, which ApplyBlockStatistics will populate
			// when the witness produces or misses.
			if err := s.SetWitnessCapsule(w.Copy()); err != nil {
				s.recordStateError(fmt.Sprintf("flush new witness capsule %s", addr.Hex()), err)
			}
			continue
		}
		// Merge: only override fields the in-memory record owns.
		// TotalProduced / TotalMissed / LatestBlockNum / LatestSlotNum
		// are written by ApplyBlockStatistics on the same buffer and
		// must not be clobbered.
		stored.SetVoteCount(w.VoteCount())
		stored.Proto().Url = w.URL()
		if err := s.SetWitnessCapsule(stored); err != nil {
			s.recordStateError(fmt.Sprintf("flush witness capsule %s", addr.Hex()), err)
		}
	}
	if len(s.dirtyWitnesses) > 0 && len(s.snapshots) > 0 {
		prevDirty := make([]tcommon.Address, 0, len(s.dirtyWitnesses))
		for addr := range s.dirtyWitnesses {
			prevDirty = append(prevDirty, addr)
		}
		s.journal.append(witnessDirtyClearChange{prev: prevDirty})
	}
	clear(s.dirtyWitnesses)
}

// DynamicProperties returns the dynamic properties.
func (s *StateDB) DynamicProperties() *DynamicProperties {
	return s.dynProps
}

// SetDynamicProperties sets the dynamic properties (used during genesis setup).
func (s *StateDB) SetDynamicProperties(dp *DynamicProperties) {
	s.dynProps = dp
}

// Snapshot returns a snapshot ID for later revert.
func (s *StateDB) Snapshot() int {
	id := len(s.snapshots)
	s.snapshots = append(s.snapshots, s.journal.length())
	if s.balanceTrace != nil {
		s.balanceTraceSnapshots = append(s.balanceTraceSnapshots, s.balanceTrace.snapshot())
	} else {
		s.balanceTraceSnapshots = append(s.balanceTraceSnapshots, balanceTraceSnapshot{})
	}
	return id
}

// RevertToSnapshot reverts state changes to the given snapshot.
func (s *StateDB) RevertToSnapshot(id int) {
	if id < 0 || id >= len(s.snapshots) {
		return
	}
	journalLen := s.snapshots[id]
	if journalLen > s.journal.length() {
		journalLen = s.journal.length()
	}
	// R16-P1-03: Rewind superseded pending/overlay capture state and latch
	// accepted-flush rollback invalidation BEFORE replaying journal reverts so
	// durable-absent generation repair inside revertForState never observes
	// rolled-back flushed/overlay generations (e.g. an accepted ResetAccountKV
	// whose flush is being unwound).
	if s.changeSet.hasPendingCollected && journalLen < s.changeSet.pendingCollectEnd {
		s.clearPendingDomainChangeFlushState()
	}
	if s.changeSet.collectedOverlay != nil && journalLen < s.changeSet.collectedOverlay.validAtMark {
		// R12-P2-03: Rewind only superseded tail overlay frames above
		// journalLen so surviving earlier collected prefix frames remain intact.
		s.rewindCollectedOverlayToMark(journalLen)
	}
	if s.changeSet.hasUnacceptedPreviewMark {
		if journalLen <= s.changeSet.earliestUnacceptedPreviewStart || journalLen <= s.changeSet.journalMark {
			s.changeSet.hasUnacceptedPreviewMark = false
			s.changeSet.earliestUnacceptedPreviewStart = 0
			s.changeSet.latestUnacceptedPreviewEnd = 0
		} else if journalLen < s.changeSet.latestUnacceptedPreviewEnd {
			s.changeSet.latestUnacceptedPreviewEnd = journalLen
		}
	}
	// R14-P2-08 / R15-P2-04 / R16-P2-02 / R16-P2-03 / R17-P2-02 / R17-P2-04 /
	// R18-P1-02 / R18-P2-03 / R18-P3-04: Clamp journalMark & flushedJournalMark,
	// invalidate any publish checkpoint past journalLen, and latch authoritative
	// domainCaptureRevertedPastAccepted on StateDB. No-journal touch survival
	// and O(1)-fast-path suffix clamping are handled inside journal.revertForState.
	if s.domainPublishCheckpoint.valid && journalLen < s.domainPublishCheckpoint.publishedMark {
		if s.domainPublishCheckpoint.hasWrittenRows && s.domainPublishCheckpoint.writer != nil {
			s.recordStalePublishedWriter(s.domainPublishCheckpoint.blockNum, s.domainPublishCheckpoint.writer)
		}
		// R21-P1-01(B): Crossing a surviving publish checkpoint's publishedMark
		// MUST latch domainCaptureRevertedPastAccepted even while the writer is
		// temporarily disabled (!s.changeSet.enabled), and clears any pending
		// packed transfer against the invalidated checkpoint.
		s.domainCaptureRevertedPastAccepted = true
		if s.domainPublishCheckpoint.publishedMark > s.domainCaptureRevertedAcceptedMark {
			s.domainCaptureRevertedAcceptedMark = s.domainPublishCheckpoint.publishedMark
		}
		s.domainCaptureRevertedToMark = journalLen
		if s.changeSet.enabled && !s.changeSet.captureAtCommit {
			s.changeSet.revertedPastAccepted = true
			s.changeSet.revertedAcceptedMark = s.domainCaptureRevertedAcceptedMark
			s.changeSet.revertedToMark = s.domainCaptureRevertedToMark
		}
		s.domainCapturePendingPackedTransfer = false
		s.domainPublishCheckpoint = domainCapturePublishCheckpoint{}
	}
	if s.hasDisabledCaptureUnreplayableMark && journalLen <= s.disabledCaptureUnreplayableMark {
		s.hasDisabledCaptureUnreplayableMark = false
		s.disabledCaptureUnreplayableMark = 0
	}
	if s.domainCaptureRevertedPastAccepted && journalLen < s.domainCaptureRevertedToMark {
		s.domainCaptureRevertedToMark = journalLen
		s.changeSet.revertedToMark = journalLen
	}
	if s.domainCaptureActiveStage != nil && s.domainCaptureActiveStage.singlePassCommit &&
		journalLen < s.domainCaptureActiveStage.singlePassExpectedMark {
		s.domainCaptureRevertedPastAccepted = true
		if s.domainCaptureActiveStage.singlePassExpectedMark > s.domainCaptureRevertedAcceptedMark {
			s.domainCaptureRevertedAcceptedMark = s.domainCaptureActiveStage.singlePassExpectedMark
		}
		s.domainCaptureRevertedToMark = journalLen
		if s.changeSet.enabled && !s.changeSet.captureAtCommit {
			s.changeSet.revertedPastAccepted = true
			s.changeSet.revertedAcceptedMark = s.domainCaptureRevertedAcceptedMark
			s.changeSet.revertedToMark = s.domainCaptureRevertedToMark
		}
	}
	if s.changeSet.enabled && !s.changeSet.captureAtCommit {
		if journalLen < s.changeSet.flushedJournalMark {
			s.domainCaptureRevertedPastAccepted = true
			if s.changeSet.flushedJournalMark > s.domainCaptureRevertedAcceptedMark {
				s.domainCaptureRevertedAcceptedMark = s.changeSet.flushedJournalMark
			}
			s.domainCaptureRevertedToMark = journalLen
			s.changeSet.revertedPastAccepted = true
			s.changeSet.revertedAcceptedMark = s.domainCaptureRevertedAcceptedMark
			s.changeSet.revertedToMark = s.domainCaptureRevertedToMark
			s.changeSet.flushedJournalMark = journalLen
		}
		if journalLen < s.changeSet.journalMark {
			s.changeSet.journalMark = journalLen
		}
	}
	if s.journal.revertForState(s, journalLen) {
		s.shieldedBest = shieldedBestCache{}
	}
	if (s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending) &&
		journalLen <= s.domainCaptureReconstructStartMark &&
		len(s.domainChangeNoJournalAccounts) == 0 && len(s.domainChangeNoJournalKVs) == 0 &&
		len(s.domainStageRetainedNoJournalAccounts) == 0 && len(s.domainStageRetainedNoJournalKVs) == 0 &&
		!s.hasAnyCopiedUnpublishedHistory() {
		s.domainCaptureReconstructPending = false
		s.domainCaptureReconstructStartMark = 0
		s.changeSet.reconstructPrefixPending = false
		s.changeSet.reconstructStartMark = 0
	}
	// accountChange/codeChange/contractMetaChange may delete or replace an
	// object in stateObjects. Never retain a pointer across journal replay.
	s.lastStateObject = nil
	s.snapshots = s.snapshots[:id]
	if id < len(s.balanceTraceSnapshots) {
		snap := s.balanceTraceSnapshots[id]
		if snap.recorder == nil {
			s.balanceTrace = nil
		} else {
			s.balanceTrace = snap.recorder
			s.balanceTrace.revert(snap)
		}
		clear(s.balanceTraceSnapshots[id:])
		s.balanceTraceSnapshots = s.balanceTraceSnapshots[:id]
	}
}

func (s *StateDB) finalizeTxZeroStorageSlots() {
	for _, item := range s.txZeroStorageSlots {
		// Re-resolve the live object by address: a reverted create/recreate may
		// have replaced or removed the object since it was recorded, so the
		// stale-pointer it was recorded under must not be used. Also finalize
		// matching zero slots on overlays temporarily hidden by a versioned
		// account tombstone so unbinding never leaks present-zero (0, true) rows.
		finalizeZero := func(obj *stateObject) {
			if obj == nil {
				return
			}
			if slot, ok := obj.storage[item.key]; ok && slot.value == (tcommon.Hash{}) && slot.exists {
				slot.exists = false
				obj.cacheStorageSlot(item.key, slot)
			}
		}
		finalizeZero(s.stateObjects[item.addr])
		s.markFlushedSyntheticOwnerDirty(item.addr)
	}
	if len(s.txZeroStorageSlots) > 0 {
		clear(s.txZeroStorageSlots)
		if cap(s.txZeroStorageSlots) > maxRetainedTxZeroStorageSlots {
			s.txZeroStorageSlots = nil
		} else {
			s.txZeroStorageSlots = s.txZeroStorageSlots[:0]
		}
	}
}

// Reset discards uncommitted execution state and reopens the current view at
// its committed root. Active scopes own their buffers and must be closed first.
func (s *StateDB) Reset() error {
	if s.activeAtomicScope != nil || s.borrowedAtomicBuffer || s.storageReadScope != nil || s.hasUnflushedAtomicScopeHeritage() {
		return errors.New("state: cannot reset a view with an active or unflushed scope")
	}
	fresh, err := New(tcommon.Hash(s.originRoot), s.db)
	if err != nil {
		return err
	}
	fresh.accountKVIndexStore = s.accountKVIndexStore
	fresh.accountKVLatestReader, fresh.accountKVLatestIterator = s.accountKVLatestReader, s.accountKVLatestIterator
	fresh.flatLatestReader = s.flatLatestReader
	fresh.codeStore, fresh.codeColdHistory, fresh.codeColdTxNum = s.codeStore, s.codeColdHistory, s.codeColdTxNum
	fresh.explicitBlackholeAddr, fresh.hasExplicitBlackholeAddr = s.explicitBlackholeAddr, s.hasExplicitBlackholeAddr
	fresh.blackholeAddr, fresh.blackholeAddrCached = s.blackholeAddr, s.blackholeAddrCached
	fresh.shortLivedReadView = s.shortLivedReadView
	*s = *fresh
	return nil
}

// PrepareForNextBlock clears transaction-local execution metadata when a
// committed view is reused. It does not commit or discard pending writes.
func (s *StateDB) PrepareForNextBlock() { s.clearTVMTransactionState() }

func (s *StateDB) clearTVMTransactionState() {
	clear(s.transientStorage)
	clear(s.selfDestructMarks)
	clear(s.newContractMarks)
}

// FinalizeTransaction mirrors java-tron's rootRepository.commit() boundary for
// storage-row existence. java-tron keeps a zero StorageRow visible inside the
// executing transaction, then commit() deletes it before the next transaction.
// StateDB commits only once per block, so keep the zero value cached for the
// eventual disk delete but make later SSTORE cost checks see the row as absent.
func (s *StateDB) FinalizeTransaction() {
	s.storageOverlayEpoch++
	s.storageTxEpoch++
	s.txFinalizeEpoch++
	s.finalizeTxZeroStorageSlots()
	for addr := range s.txFinalizeDirty {
		obj := s.stateObjects[addr]
		if obj != nil && obj.selfDestructed && !obj.deleted {
			s.DeleteAccount(obj.address)
		}
	}
	clear(s.txFinalizeDirty)
	// EIP-1153: transient storage is discarded at the end of every
	// transaction. clear() on a nil map is a no-op, and it preserves the map
	// header so any journal entries still referencing it stay valid.
	s.clearTVMTransactionState()
}

const maxRetainedTxZeroStorageSlots = 4096

type txZeroStorageSlot struct {
	addr tcommon.Address
	key  tcommon.Hash
}

// MarkTVMSelfDestruct records a successful SELFDESTRUCT in the current frame.
// The marker is reverted with its enclosing frame and discarded at the
// transaction boundary.
func (s *StateDB) MarkTVMSelfDestruct(addr tcommon.Address) {
	if s.HasTVMSelfDestructMark(addr) {
		return
	}
	if s.selfDestructMarks == nil {
		s.selfDestructMarks = make(map[tcommon.Address]struct{})
	}
	s.journal.append(tvmSelfDestructMarkChange{marks: s.selfDestructMarks, address: addr})
	s.selfDestructMarks[addr] = struct{}{}
}

func (s *StateDB) HasTVMSelfDestructMark(addr tcommon.Address) bool {
	_, ok := s.selfDestructMarks[addr]
	return ok
}

// MarkTVMNewContract records contract creation in the current frame.
// The marker is reverted with its enclosing frame and discarded at the
// transaction boundary.
func (s *StateDB) MarkTVMNewContract(addr tcommon.Address) {
	if s.HasTVMNewContractMark(addr) {
		return
	}
	if s.newContractMarks == nil {
		s.newContractMarks = make(map[tcommon.Address]struct{})
	}
	s.journal.append(tvmNewContractMarkChange{marks: s.newContractMarks, address: addr})
	s.newContractMarks[addr] = struct{}{}
}

func (s *StateDB) HasTVMNewContractMark(addr tcommon.Address) bool {
	_, ok := s.newContractMarks[addr]
	return ok
}

// transientStorageKey identifies an EIP-1153 transient storage slot by
// (account address, 32-byte slot). Transient storage is namespaced per
// contract address exactly like persistent storage.
type transientStorageKey struct {
	addr tcommon.Address
	key  tcommon.Hash
}

// GetTransientState returns the transient storage value at (addr, key) for the
// current transaction, or the zero hash if unset. EIP-1153 (Cancun).
func (s *StateDB) GetTransientState(addr tcommon.Address, key tcommon.Hash) tcommon.Hash {
	return s.transientStorage[transientStorageKey{addr: addr, key: key}]
}

// SetTransientState writes value to the transient storage slot (addr, key) for
// the current transaction. The write is journaled so RevertToSnapshot undoes it
// with the enclosing call frame; the whole map is discarded at
// FinalizeTransaction. A write that does not change the slot is skipped (no
// journal entry), matching go-ethereum. EIP-1153 (Cancun).
func (s *StateDB) SetTransientState(addr tcommon.Address, key, value tcommon.Hash) {
	tk := transientStorageKey{addr: addr, key: key}
	prev := s.transientStorage[tk] // zero hash if absent
	if prev == value {
		return
	}
	if s.transientStorage == nil {
		s.transientStorage = make(map[transientStorageKey]tcommon.Hash)
	}
	s.journal.append(transientStorageChange{storage: s.transientStorage, tk: tk, prev: prev})
	s.transientStorage[tk] = value
}

// AccountExists returns whether an account exists (non-nil and not deleted).
func (s *StateDB) AccountExists(addr tcommon.Address) bool {
	obj := s.getStateObject(addr)
	return obj != nil && !obj.deleted
}

// GetAccountType returns the compact account-envelope type and existence bit.
func (s *StateDB) GetAccountType(addr tcommon.Address) (corepb.AccountType, bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted || obj.account == nil {
		return corepb.AccountType_Normal, false
	}
	return obj.account.Type(), true
}

// SetAccountType updates the typed account-envelope field. Account creation
// remains the responsibility of CreateAccount/CreateAccountWithTime.
func (s *StateDB) SetAccountType(addr tcommon.Address, accountType corepb.AccountType) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted || obj.account == nil {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldAccountType)
	obj.account.SetAccountType(accountType)
	obj.markDirty()
}

// CreateAccount creates a new account at addr with the given type.
// If the account already exists, it returns the existing account.
//
// NOTE: This entry point leaves Account.create_time at 0. New on-chain
// account-creation paths must use CreateAccountWithTime so the field mirrors
// java-tron's `dynamicStore.getLatestBlockHeaderTimestamp()`. This 2-arg form
// is retained for VM-internal call sites (slice 2c) and tests/genesis paths
// where create_time is irrelevant.
func (s *StateDB) CreateAccount(addr tcommon.Address, accountType corepb.AccountType) *types.Account {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return nil
	}
	s.journalAccountWithMask(addr, obj, localAccFieldAccountType)
	obj.account.SetAccountType(accountType)
	obj.markDirty()
	return obj.account
}

// CreateAccountWithTime creates a new account at addr with the given type and
// stamps Account.create_time = createTime. Mirrors java-tron's AccountCapsule
// 5-arg constructor (AccountCapsule.java:158-180), which sets create_time on
// both the with-default-permission and without-default-permission branches —
// i.e. createTime is unconditional, independent of AllowMultiSign.
//
// Callers should pass `dp.LatestBlockHeaderTimestamp()` so the value matches
// java-tron's `dynamicStore.getLatestBlockHeaderTimestamp()`.
//
// This is the entry point for actuators creating new on-chain accounts
// (Transfer / TransferAsset / CreateAccount / ShieldedTransfer). Like
// CreateAccount, it overwrites type/create_time on an existing account, so
// callers must first gate on !AccountExists(addr) to preserve real stored
// values — every actuator call site already does this.
func (s *StateDB) CreateAccountWithTime(addr tcommon.Address, accountType corepb.AccountType, createTime int64) *types.Account {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return nil
	}
	s.journalAccountWithMask(addr, obj, localAccFieldAccountType|localAccFieldCreateTime)
	obj.account.SetAccountType(accountType)
	obj.account.SetCreateTime(createTime)
	obj.markDirty()
	return obj.account
}

// ClearAcquiredDelegatedResource clears incoming delegated-resource fields.
// java-tron's CREATE2 collision path uses this when an existing account is
// upgraded to a contract account.
func (s *StateDB) ClearAcquiredDelegatedResource(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldAcquiredDelegatedV1Bandwidth|localAccFieldAcquiredDelegatedV2Bandwidth)
	pb := obj.account.Proto()
	pb.AcquiredDelegatedFrozenBalanceForBandwidth = 0
	pb.AcquiredDelegatedFrozenV2BalanceForBandwidth = 0
	if pb.AccountResource == nil {
		pb.AccountResource = &corepb.Account_AccountResource{}
	} else {
		pb.AccountResource.AcquiredDelegatedFrozenBalanceForEnergy = 0
		pb.AccountResource.AcquiredDelegatedFrozenV2BalanceForEnergy = 0
	}
	_ = s.writeAccountResource(obj)
	obj.markDirty()
}

// IsWitness returns whether the account is marked as a witness.
func (s *StateDB) IsWitness(addr tcommon.Address) bool {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return false
	}
	return obj.account.IsWitness()
}

// SetIsWitness sets the witness flag on an account.
func (s *StateDB) SetIsWitness(addr tcommon.Address, isWitness bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldIsWitness)
	obj.account.SetIsWitness(isWitness)
	obj.markDirty()
}

// GetFrozenV2Amount returns the frozen amount for a specific resource type.
func (s *StateDB) GetFrozenV2Amount(addr tcommon.Address, resourceType corepb.ResourceCode) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	amount, _, err := s.accountFrozenV2Amount(obj, resourceType)
	if err != nil {
		return 0
	}
	return amount
}

// ReduceFreezeV2 reduces the frozen amount for a resource type.
func (s *StateDB) ReduceFreezeV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.reduceAccountFrozenV2(obj, resourceType, amount)
}

// AddUnfreezeV2 adds a pending unfreeze entry with expiration time.
func (s *StateDB) AddUnfreezeV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount, expireTime int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.recordStateError("addAccountUnfrozenV2", s.addAccountUnfrozenV2(obj, resourceType, amount, expireTime))
}

// GetFreezeV1ExpireTime returns the expire time (ms) of the V1 frozen balance
// for the given resource type (0=BANDWIDTH, 1=ENERGY).
func (s *StateDB) GetFreezeV1ExpireTime(addr tcommon.Address, resourceType int64) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	switch resourceType {
	case 0: // BANDWIDTH: max expire time across Frozen list
		maxExpire, err := s.accountFrozenBandwidthMaxExpire(obj)
		if err != nil {
			return 0
		}
		return maxExpire
	case 1: // ENERGY
		if err := s.materializeAccountResource(obj); err != nil {
			return 0
		}
		return obj.account.FrozenEnergyExpireTime()
	}
	return 0
}

// GetFreezeV1BalanceAndExpire returns the exact V1 slot observed by java-tron's
// Program.freezeExpireTime: bandwidth uses only Frozen[0] (not the maximum over
// malformed extra rows), while energy uses frozen_balance_for_energy.
func (s *StateDB) GetFreezeV1BalanceAndExpire(addr tcommon.Address, resourceType int64) (int64, int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0, 0
	}
	switch resourceType {
	case 0:
		if err := s.materializeAccountFrozenBandwidthFast(obj); err != nil {
			return 0, 0
		}
		frozen := obj.account.FrozenBandwidthList()
		if len(frozen) == 0 || frozen[0] == nil {
			return 0, 0
		}
		return frozen[0].FrozenBalance, frozen[0].ExpireTime
	case 1:
		if err := s.materializeAccountResource(obj); err != nil {
			return 0, 0
		}
		return obj.account.FrozenEnergyAmount(), obj.account.FrozenEnergyExpireTime()
	default:
		return 0, 0
	}
}

// frozenV2WeightWithDelegated returns the V2 stake weight (in TRX) for a
// resource on this account, mirroring java AccountCapsule
// getFrozenV2BalanceWithDelegated for BANDWIDTH/ENERGY (frozen + outgoing
// delegated) and getTronPowerFrozenV2Balance for TRON_POWER (no delegated leg).
// Used to compute (newWeight - oldWeight) when refreezing cancelled unstakes.
func (s *StateDB) frozenV2WeightWithDelegated(addr tcommon.Address, resource corepb.ResourceCode) int64 {
	balance := s.GetFrozenV2Amount(addr, resource)
	if resource != corepb.ResourceCode_TRON_POWER {
		balance += s.GetDelegatedFrozenV2(addr, resource)
	}
	return balance / trxPrecisionState
}

// CancelAllUnfreezeV2 cancels the account's pending V2 unfreeze queue, splitting
// each entry on `now` exactly like java CancelAllUnfreezeV2Processor.execute
// (now = getLatestBlockHeaderTimestamp) and go actuator
// CancelAllUnfreezeV2Actuator.Execute:
//   - UnfreezeExpireTime  > now  -> refrozen into FrozenV2; the per-resource
//     total_{net,energy,tron_power}_weight delta (newWeight - oldWeight) is
//     accumulated into the returned map.
//   - UnfreezeExpireTime <= now  -> expired; its amount is accumulated and
//     RETURNED so the caller can add it to balance.
//
// The queue is always cleared. The weight deltas are NOT applied here: the caller
// must apply them to the LIVE DynamicProperties (the StateDB's own dp is the empty
// genesis default in production) through a journaled path so a VM-frame revert
// rolls them back — mirrors how the FREEZE/UNFREEZE opcodes own the weight
// mutation via tvmAddResourceWeight. Returns (total expired, per-resource weight
// delta in TRX units).
func (s *StateDB) CancelAllUnfreezeV2(addr tcommon.Address, now int64) (int64, map[corepb.ResourceCode]int64) {
	expired, weightDeltas, _ := s.CancelAllUnfreezeV2Detailed(addr, now)
	return expired, weightDeltas
}

// CancelAllUnfreezeV2Detailed is the VM-facing form of CancelAllUnfreezeV2.
// cancelledByResource preserves the exact unexpired SUN totals that java's
// CancelAllUnfreezeV2Processor returns for optional internal-transaction Extra
// serialization; weight deltas are independently rounded in whole TRX.
func (s *StateDB) CancelAllUnfreezeV2Detailed(addr tcommon.Address, now int64) (int64, map[corepb.ResourceCode]int64, map[corepb.ResourceCode]int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0, nil, nil
	}
	rows, err := s.accountUnfrozenV2Rows(obj)
	if err != nil || len(rows) == 0 {
		s.recordStateError("read pending unfreezes", err)
		return 0, nil, nil
	}
	var withdrawExpire int64
	weightDeltas := make(map[corepb.ResourceCode]int64, 3)
	cancelledByResource := make(map[corepb.ResourceCode]int64, 3)
	for _, row := range rows {
		u := row.entry
		if u.UnfreezeExpireTime > now {
			cancelledByResource[u.Type] += u.UnfreezeAmount
			// Java's CancelAllUnfreezeV2Processor records an unknown enum in
			// its result map, but updateFrozenInfoAndTotalResourceWeight takes
			// the switch default and does not create a FrozenV2 entry. This is
			// relevant for forward/unknown protobuf values: clearing the queue
			// must not silently turn one into a new resource row.
			switch u.Type {
			case corepb.ResourceCode_BANDWIDTH,
				corepb.ResourceCode_ENERGY,
				corepb.ResourceCode_TRON_POWER:
			default:
				continue
			}
			// Refreeze and record the global resource weight delta for the caller.
			oldWeight := s.frozenV2WeightWithDelegated(addr, u.Type)
			if err := s.addAccountFrozenV2(obj, u.Type, u.UnfreezeAmount); err != nil {
				s.recordStateError("refreeze cancelled balance", err)
				return 0, nil, nil
			}
			newWeight := s.frozenV2WeightWithDelegated(addr, u.Type)
			weightDeltas[u.Type] += newWeight - oldWeight
		} else {
			withdrawExpire += u.UnfreezeAmount
		}
	}
	if err := s.clearAccountUnfrozenV2(obj); err != nil {
		s.recordStateError("clear cancelled unfreezes", err)
		return 0, nil, nil
	}
	return withdrawExpire, weightDeltas, cancelledByResource
}

// applyResourceWeight adds delta to dp's matching total_*_weight, mirroring java
// repo.addTotalNet/Energy/TronPowerWeight. Non-journaled: callers that need the
// delta rolled back on a VM revert use StateDB.AddResourceWeightJournaled.
func applyResourceWeight(dp *DynamicProperties, resource corepb.ResourceCode, delta int64) {
	if delta == 0 || dp == nil {
		return
	}
	switch resource {
	case corepb.ResourceCode_BANDWIDTH:
		dp.AddTotalNetWeight(delta)
	case corepb.ResourceCode_ENERGY:
		dp.AddTotalEnergyWeight(delta)
	case corepb.ResourceCode_TRON_POWER:
		dp.AddTotalTronPowerWeight(delta)
	}
}

// AddResourceWeightJournaled applies a resource-weight delta to dp AND records a
// journal entry so a later RevertToSnapshot rolls it back. The TVM staking
// opcodes (FREEZE/UNFREEZE) and the selfdestruct resource release must use this:
// java applies these to a discardable Repository whose delta is dropped on
// revert, but gtron mutates the shared DynamicProperties directly and Set is not
// journaled — so a freeze-opcode-then-revert would otherwise leak the weight and
// over-count total_energy_weight. dp is passed explicitly (not s.dynProps)
// because a VM frame may run against a DynamicProperties distinct from the
// StateDB's own (the never-committed simulation path loads a fresh one); journal
// and mutate the exact object the frame uses and commits.
func (s *StateDB) AddResourceWeightJournaled(dp *DynamicProperties, resource corepb.ResourceCode, delta int64) {
	if delta == 0 || dp == nil {
		return
	}
	key, ok := resourceWeightDPKey(resource)
	if !ok {
		return
	}
	dp.ensureLazyInt(key)
	prevValue, existed := dp.props[key]
	_, dirty := dp.dirty[key]
	s.journal.append(resourceWeightChange{
		dp:        dp,
		key:       key,
		prevValue: prevValue,
		existed:   existed,
		dirty:     dirty,
	})
	// Mirror java-tron RepositoryImpl.addTotal{Net,Energy,TronPower}Weight
	// (unclamped signed 64-bit addition).
	dp.setIntUnjournaled(key, prevValue+delta)
}

// UnfreezeV2Count returns the number of pending unfreeze entries.
func (s *StateDB) UnfreezeV2Count(addr tcommon.Address) int {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	rows, err := s.accountUnfrozenV2Rows(obj)
	if err != nil {
		return 0
	}
	return len(rows)
}

// RemoveExpiredUnfreezeV2 removes expired entries and returns the total withdrawn.
func (s *StateDB) RemoveExpiredUnfreezeV2(addr tcommon.Address, now int64) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	rows, err := s.accountUnfrozenV2Rows(obj)
	if err != nil {
		return 0
	}
	var amount int64
	removed := false
	for _, row := range rows {
		if row.entry.UnfreezeExpireTime > now {
			continue
		}
		if err := s.DeleteAccountKV(addr, kvdomains.AccountUnfrozenV2Aux, row.key); err != nil {
			return 0
		}
		amount += row.entry.UnfreezeAmount
		removed = true
	}
	if removed {
		s.invalidateAccountStakeV2(obj)
	}
	return amount
}

// TotalFrozenV2 returns the total frozen balance across all resource types.
func (s *StateDB) TotalFrozenV2(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	rows, err := s.accountFrozenV2Rows(obj)
	if err != nil {
		return 0
	}
	var total int64
	for _, row := range rows {
		total += row.amount
	}
	return total
}

// GetLegacyTronPower returns the pre-AllowNewResourceModel voting power in drops.
func (s *StateDB) GetLegacyTronPower(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	power, err := s.legacyTronPower(obj)
	if err != nil {
		return 0
	}
	return power
}

// legacyTronPower computes java-tron's getTronPower from the exact resource
// rows it uses. In particular it does not scan the unrelated V2 unfreeze queue
// or materialize the whole StakeV2 account domain.
func (s *StateDB) legacyTronPower(obj *stateObject) (int64, error) {
	bandwidthRows, err := s.accountFrozenBandwidthFastRows(obj)
	if err != nil {
		return 0, err
	}
	var bandwidth int64
	for _, row := range bandwidthRows {
		bandwidth += row.entry.FrozenBalance
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return 0, err
	}
	frozenV2Bandwidth, _, err := s.accountFrozenV2Amount(obj, corepb.ResourceCode_BANDWIDTH)
	if err != nil {
		return 0, err
	}
	frozenV2Energy, _, err := s.accountFrozenV2Amount(obj, corepb.ResourceCode_ENERGY)
	if err != nil {
		return 0, err
	}
	acct := obj.account
	return bandwidth +
		acct.FrozenEnergyAmount() +
		acct.DelegatedFrozenBandwidth() +
		acct.DelegatedFrozenEnergy() +
		frozenV2Bandwidth +
		frozenV2Energy +
		acct.DelegatedFrozenV2BalanceForBandwidth() +
		acct.DelegatedFrozenV2BalanceForEnergy(), nil
}

// GetAllTronPower returns the AllowNewResourceModel voting power in drops.
func (s *StateDB) GetAllTronPower(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	v1TronPower, _, err := s.accountTronPower(obj)
	if err != nil {
		return 0
	}
	var v1Amount int64
	if v1TronPower != nil {
		v1Amount = v1TronPower.FrozenBalance
	}
	v2Amount, _, err := s.accountFrozenV2Amount(obj, corepb.ResourceCode_TRON_POWER)
	if err != nil {
		return 0
	}
	switch oldPower := obj.account.OldTronPower(); {
	case oldPower == -1:
		return v1Amount + v2Amount
	case oldPower == 0:
		legacy, err := s.legacyTronPower(obj)
		if err != nil {
			return 0
		}
		return legacy + v1Amount + v2Amount
	default:
		return oldPower + v1Amount + v2Amount
	}
}

// InitializeOldTronPowerIfNeeded snapshots LegacyTronPower into old_tron_power
// when the field is still uninitialized (== 0). No-op otherwise.
func (s *StateDB) InitializeOldTronPowerIfNeeded(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted || !obj.account.OldTronPowerIsNotInitialized() {
		return
	}
	value, err := s.legacyTronPower(obj)
	if err != nil {
		return
	}
	if value == 0 {
		value = -1
	}
	s.journalAccountWithMask(addr, obj, localAccFieldOldTronPower)
	obj.account.SetOldTronPower(value)
	obj.markDirty()
}

// InvalidateOldTronPower sets old_tron_power to -1 (invalid), consuming the
// legacy snapshot. No-op if already invalid.
func (s *StateDB) InvalidateOldTronPower(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted || obj.account.OldTronPowerIsInvalid() {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldOldTronPower)
	obj.account.InvalidateOldTronPower()
	obj.markDirty()
}

// GetVotesReadOnly returns a read-only view of the account's votes without
// cloning each Vote entry. Callers must not mutate the returned slice or its
// elements and must consume it before mutating votes on addr.
func (s *StateDB) GetVotesReadOnly(addr tcommon.Address) []*corepb.Vote {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if err := s.materializeAccountVotes(obj); err != nil {
		return nil
	}
	votes := obj.account.Votes()
	if len(votes) == 0 {
		return nil
	}
	return votes
}

// GetVotes returns the votes for an account.
func (s *StateDB) GetVotes(addr tcommon.Address) []*corepb.Vote {
	votes := s.GetVotesReadOnly(addr)
	if len(votes) == 0 {
		return nil
	}
	cloned := make([]*corepb.Vote, len(votes))
	for i, v := range votes {
		if v != nil {
			cloned[i] = proto.Clone(v).(*corepb.Vote)
		}
	}
	return cloned
}

// SetVotes sets the vote list on an account.
func (s *StateDB) SetVotes(addr tcommon.Address, votes []*corepb.Vote) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.recordStateError("write votes", s.writeAccountVotes(obj, votes))
}

// ClearVotes clears all votes on an account.
func (s *StateDB) ClearVotes(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.recordStateError("clear votes", s.writeAccountVotes(obj, nil))
}

// AddWitnessVoteCount adds delta to a witness's vote count. Marks the
// address dirty so FlushWitnesses persists the new VoteCount.
func (s *StateDB) AddWitnessVoteCount(addr tcommon.Address, delta int64) {
	w := s.getWitnessRef(addr)
	if w == nil {
		return
	}
	s.journalWitness(addr)
	w.SetVoteCount(w.VoteCount() + delta)
	s.dirtyWitnesses[addr] = struct{}{}
	if delta != 0 {
		s.standbyWitnessVersion++
	}
}

// StandbyWitnessVersion returns the execution-view generation of the witness
// membership/vote inputs used by standby reward selection.
func (s *StateDB) StandbyWitnessVersion() uint64 { return s.standbyWitnessVersion }

// GetAllowance returns the witness reward allowance.
func (s *StateDB) GetAllowance(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.Allowance()
}

// SetAllowance sets the witness reward allowance.
func (s *StateDB) SetAllowance(addr tcommon.Address, allowance int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldAllowance)
	obj.account.SetAllowance(allowance)
	obj.markDirty()
}

// AddAllowance adds amount to the witness reward allowance.
func (s *StateDB) AddAllowance(addr tcommon.Address, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldAllowance)
	obj.account.SetAllowance(obj.account.Allowance() + amount)
	obj.markDirty()
}

// AddAllowanceFinalReward adds a block-final witness reward without legacy SHI
// journaling. Reward payment runs after transaction execution and after java
// account-state-root calculation; flat temporal history captures the rooted
// writes through the domain-change no-journal path.
func (s *StateDB) AddAllowanceFinalReward(addr tcommon.Address, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if s.mustRecordReplayableTemporalHistory() {
		var prevLatest []byte
		prevSynthCand := isSyntheticOwnerAccountCandidate(obj)
		if !s.isUnpublishedSyntheticOwner(addr, obj) {
			if obj.blockStartLatestLoaded && obj.blockStartLatestExists && len(obj.blockStartLatest) > 0 &&
				!obj.accountDirty && !obj.created && !obj.codeDirty && !obj.accountKVGenerationDirty &&
				!obj.deleted && !obj.selfDestructed && isCanonicalFlatStateAccountV5(obj.blockStartLatest) {
				prevLatest = obj.blockStartLatest
			} else if encoded, exists := s.encodeAccountLatestIntoJournalArena(obj); exists {
				prevLatest = encoded
			}
		}
		s.domainChangeNoJournalAccounts = append(s.domainChangeNoJournalAccounts, accountFinalDomainTouch{
			journalPos:             s.journal.length(),
			address:                addr,
			prevLatest:             prevLatest,
			prevDeleted:            obj.deleted,
			prevSyntheticCandidate: prevSynthCand,
		})
	} else if amount != 0 {
		s.disabledCaptureUnreplayableNoJournal = true
	}
	obj.account.SetAllowance(obj.account.Allowance() + amount)
	obj.invalidateAccountProto()
	obj.accountDirty = true
	obj.localAccountFields |= localAccFieldAllowance
	obj.markDirty()
}

// encodeAccountLatestIntoJournalArena serializes obj's current flat V5
// AccountLatest pre-image directly into s.journalLatestArena using a stack
// buffer for the core encoding, matching encodeAccountLatestObject(obj, true)
// without per-call heap allocations.
func (s *StateDB) encodeAccountLatestIntoJournalArena(obj *stateObject) ([]byte, bool) {
	if obj == nil || obj.deleted || obj.selfDestructed || obj.account == nil {
		return nil, false
	}
	var core []byte
	var scratch [256]byte
	if obj.accountProto != nil && types.IsAccountStorageCoreV4(obj.accountProto) {
		core = obj.accountProto
	} else {
		encoded, err := obj.account.AppendStorageCoreV4(scratch[:0], obj.address)
		if err != nil {
			return nil, false
		}
		core = encoded
	}
	size := stateAccountV5EncodedSize(core, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
	buf := s.journalLatestArena.alloc(size)
	out := appendStateAccountV3Fields(buf[:0], StateAccountVersion, core, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
	return out[:len(out):len(out)], true
}

// GetLatestWithdrawTime returns the latest withdraw timestamp.
func (s *StateDB) GetLatestWithdrawTime(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.LatestWithdrawTime()
}

// SetLatestWithdrawTime sets the latest withdraw timestamp.
func (s *StateDB) SetLatestWithdrawTime(addr tcommon.Address, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldLatestWithdrawTime)
	obj.account.SetLatestWithdrawTime(t)
	obj.markDirty()
}

// SetOldTronPower sets the account's old_tron_power field directly. Mirrors
// java AccountCapsule.setOldTronPower; used by the suicide vote-cancel path.
func (s *StateDB) SetOldTronPower(addr tcommon.Address, v int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldOldTronPower)
	obj.account.SetOldTronPower(v)
	obj.markDirty()
}

// GetNetUsage returns the net (bandwidth) usage for an account.
func (s *StateDB) GetNetUsage(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.NetUsage()
}

// SetNetUsage sets the net (bandwidth) usage for an account.
func (s *StateDB) SetNetUsage(addr tcommon.Address, usage int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if obj.account.NetUsage() == usage && s.hasJournaledAccount(addr) {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldNetUsage)
	obj.account.SetNetUsage(usage)
	obj.markDirty()
}

// GetLatestOperationTime returns the latest account operation timestamp.
func (s *StateDB) GetLatestOperationTime(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.LatestOperationTime()
}

// SetLatestOperationTime sets the latest account operation timestamp.
func (s *StateDB) SetLatestOperationTime(addr tcommon.Address, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if obj.account.LatestOperationTime() == t && s.hasJournaledAccount(addr) {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldLatestOperationTime)
	obj.account.SetLatestOperationTime(t)
	obj.markDirty()
}

// GetLatestConsumeTime returns the latest consume time for an account.
func (s *StateDB) GetLatestConsumeTime(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.LatestConsumeTime()
}

// SetLatestConsumeTime sets the latest consume time for an account.
func (s *StateDB) SetLatestConsumeTime(addr tcommon.Address, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if obj.account.LatestConsumeTime() == t && s.hasJournaledAccount(addr) {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldLatestConsumeTime)
	obj.account.SetLatestConsumeTime(t)
	obj.markDirty()
}

// GetFreeNetUsage returns the free net (bandwidth) usage for an account.
func (s *StateDB) GetFreeNetUsage(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.FreeNetUsage()
}

// SetFreeNetUsage sets the free net (bandwidth) usage for an account.
func (s *StateDB) SetFreeNetUsage(addr tcommon.Address, usage int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if obj.account.FreeNetUsage() == usage && s.hasJournaledAccount(addr) {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldFreeNetUsage)
	obj.account.SetFreeNetUsage(usage)
	obj.markDirty()
}

// GetLatestConsumeFreeTime returns the latest consume free time for an account.
func (s *StateDB) GetLatestConsumeFreeTime(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return obj.account.LatestConsumeFreeTime()
}

// SetLatestConsumeFreeTime sets the latest consume free time for an account.
func (s *StateDB) SetLatestConsumeFreeTime(addr tcommon.Address, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if obj.account.LatestConsumeFreeTime() == t && s.hasJournaledAccount(addr) {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldLatestConsumeFreeTime)
	obj.account.SetLatestConsumeFreeTime(t)
	obj.markDirty()
}

func (s *StateDB) GetFreeAssetNetUsage(addr tcommon.Address, key string) int64 {
	return s.trc10Balance(addr, kvdomains.AccountFreeAssetNetUsage, ownedStringBytes(key))
}

func (s *StateDB) SetFreeAssetNetUsage(addr tcommon.Address, key string, usage int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.setAccountAuxValue(addr, kvdomains.AccountFreeAssetNetUsage, ownedStringBytes(key), usage)
}

func (s *StateDB) GetFreeAssetNetUsageV2(addr tcommon.Address, key string) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return s.trc10Balance(addr, kvdomains.AccountFreeAssetNetUsageV2, ownedStringBytes(key))
}

func (s *StateDB) SetFreeAssetNetUsageV2(addr tcommon.Address, key string, usage int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.setAccountAuxValue(addr, kvdomains.AccountFreeAssetNetUsageV2, ownedStringBytes(key), usage)
}

func (s *StateDB) GetLatestAssetOperationTime(addr tcommon.Address, key string) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return s.trc10Balance(addr, kvdomains.AccountAssetOperationTime, ownedStringBytes(key))
}

func (s *StateDB) SetLatestAssetOperationTime(addr tcommon.Address, key string, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.setAccountAuxValue(addr, kvdomains.AccountAssetOperationTime, ownedStringBytes(key), t)
}

func (s *StateDB) GetLatestAssetOperationTimeV2(addr tcommon.Address, key string) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	return s.trc10Balance(addr, kvdomains.AccountAssetOperationTimeV2, ownedStringBytes(key))
}

func (s *StateDB) SetLatestAssetOperationTimeV2(addr tcommon.Address, key string, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.setAccountAuxValue(addr, kvdomains.AccountAssetOperationTimeV2, ownedStringBytes(key), t)
}

// GetEnergyUsage returns the energy usage for an account.
func (s *StateDB) GetEnergyUsage(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return 0
	}
	return obj.account.EnergyUsage()
}

// SetEnergyUsage sets the energy usage for an account.
func (s *StateDB) SetEnergyUsage(addr tcommon.Address, usage int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
		obj.account.SetEnergyUsage(usage)
	})
}

// GetLatestConsumeTimeForEnergy returns the latest energy consume time for an account.
func (s *StateDB) GetLatestConsumeTimeForEnergy(addr tcommon.Address) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return 0
	}
	return obj.account.LatestConsumeTimeForEnergy()
}

// SetLatestConsumeTimeForEnergy sets the latest energy consume time for an account.
func (s *StateDB) SetLatestConsumeTimeForEnergy(addr tcommon.Address, t int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
		obj.account.SetLatestConsumeTimeForEnergy(t)
	})
}

// SetEnergyUsageAndLatestConsumeTime updates the legacy energy settlement
// fields in one AccountResource write. Energy billing always changes these two
// fields together; serializing the split resource once preserves the same final
// state and journal predecessor while avoiding a redundant protobuf encode and
// KV mutation.
func (s *StateDB) SetEnergyUsageAndLatestConsumeTime(addr tcommon.Address, usage, t int64) {
	s.setEnergySettlement(addr, usage, t, 0, false, false)
}

// SetEnergyUsageWindowAndLatestConsumeTime updates all Stake 2.0 energy
// settlement fields in one AccountResource write.
func (s *StateDB) SetEnergyUsageWindowAndLatestConsumeTime(addr tcommon.Address, usage, rawWindow, t int64, optimized bool) {
	s.setEnergySettlement(addr, usage, t, rawWindow, optimized, true)
}

func (s *StateDB) setEnergySettlement(addr tcommon.Address, usage, t, rawWindow int64, optimized, updateWindow bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return
	}
	if res := obj.account.Proto().AccountResource; res != nil &&
		res.EnergyUsage == usage &&
		res.LatestConsumeTimeForEnergy == t &&
		(!updateWindow || (res.EnergyWindowSize == rawWindow && res.EnergyWindowOptimized == optimized)) &&
		s.hasJournaledAccount(addr) {
		return
	}
	obj.account.SetEnergyUsage(usage)
	if updateWindow {
		obj.account.SetEnergyWindow(rawWindow, optimized)
	}
	obj.account.SetLatestConsumeTimeForEnergy(t)
	_ = s.writeAccountResource(obj)
}

// SetEnergyWindow sets the per-account energy recovery window (raw field +
// optimized flag) for an account. Mirrors java-tron's
// setNewWindowSize / setNewWindowSizeV2 persistence.
func (s *StateDB) SetEnergyWindow(addr tcommon.Address, raw int64, optimized bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
		obj.account.SetEnergyWindow(raw, optimized)
	})
}

// SetNetWindow sets the per-account bandwidth recovery window (raw field +
// optimized flag) for an account. Mirrors java-tron's
// setNewWindowSize / setNewWindowSizeV2 persistence for BANDWIDTH.
func (s *StateDB) SetNetWindow(addr tcommon.Address, raw int64, optimized bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if obj.account.RawNetWindowSize() == raw && obj.account.NetWindowOptimized() == optimized && s.hasJournaledAccount(addr) {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldNetWindow)
	obj.account.SetNetWindow(raw, optimized)
	obj.markDirty()
}

// GetNetWindow returns the per-account bandwidth recovery window.
func (s *StateDB) GetNetWindow(addr tcommon.Address) (raw int64, optimized bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0, false
	}
	return obj.account.RawNetWindowSize(), obj.account.NetWindowOptimized()
}

// --- Contract support ---

var (
	contractMetaKVKey         = []byte("meta")
	contractABIKVKey          = []byte("abi")
	contractStateKVKey        = []byte("state")
	contractMetaCompositeKey  = kvCompositeKeyString(kvdomains.ContractMetadata, contractMetaKVKey)
	contractABICompositeKey   = kvCompositeKeyString(kvdomains.ContractABI, contractABIKVKey)
	contractStateCompositeKey = kvCompositeKeyString(kvdomains.ContractRuntimeState, contractStateKVKey)
)

// persistsDirtyKVOnAccountDelete reports whether a dirty account-KV entry
// survives account deletion / SELFDESTRUCT and must therefore be persisted on
// Commit and captured in domain-change history.
// Mirrors java-tron RepositoryImpl.deleteContract: ContractStateStore (TIP-1327
// dynamic energy usage/factor) survives SELFDESTRUCT so a later CREATE2
// recreation observes the destruction block's energy usage.
func persistsDirtyKVOnAccountDelete(domain kvdomains.KVDomain, keyStr string, entry kvEntry) bool {
	return domain == kvdomains.ContractRuntimeState && keyStr == string(contractStateKVKey) && !entry.deleted
}

func (s *StateDB) markContractMetaDirty(addr tcommon.Address) {
	if s.dirtyContractMeta == nil {
		s.dirtyContractMeta = make(map[tcommon.Address]struct{}, 8)
	}
	s.dirtyContractMeta[addr] = struct{}{}
}

// IsGenesisWitness reports whether addr is one of the immutable genesis
// witnesses stored in db. Once a non-empty genesis witness list is observed for
// a comparable db reader, subsequent checks resolve in O(1) without DB reads.
func (s *StateDB) IsGenesisWitness(db ethdb.KeyValueReader, addr tcommon.Address) bool {
	if db == nil {
		return false
	}
	if s != nil && s.genesisWitnessDB != nil && s.genesisWitnessDB == db && len(s.genesisWitnesses) > 0 {
		_, ok := s.genesisWitnesses[addr]
		return ok
	}
	witnesses, present, err := rawdb.ReadGenesisWitnessesStrict(db)
	if err != nil {
		if s != nil {
			s.recordStateError("read genesis witnesses", err)
		}
		return false
	}
	if !present || len(witnesses) == 0 {
		return false
	}
	if s != nil && reflect.TypeOf(db).Kind() == reflect.Pointer {
		set := make(map[tcommon.Address]struct{}, len(witnesses))
		for _, w := range witnesses {
			set[w.Address] = struct{}{}
		}
		s.genesisWitnessDB = db
		s.genesisWitnesses = set
		_, ok := set[addr]
		return ok
	}
	for _, w := range witnesses {
		if w.Address == addr {
			return true
		}
	}
	return false
}

// GetCode returns the contract bytecode at addr.
func (s *StateDB) GetCode(addr tcommon.Address) []byte {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	if obj.code == nil && !obj.codeDirty && obj.codeHash != (tcommon.Hash{}) && obj.codeHash != emptyCodeHash {
		if _, err := s.getCodeStrictLoaded(addr, obj); err != nil {
			s.recordStateError("read state code", err)
			return nil
		}
	}
	return obj.code
}

// SetCode sets the contract bytecode at addr. Creates the account if needed.
func (s *StateDB) SetCode(addr tcommon.Address, code []byte) {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	prevDirty := obj.dirty
	prevCodeDirty := obj.codeDirty
	prevCode := append([]byte(nil), s.GetCode(addr)...)
	var prevLatest []byte
	prevSynthCand := isSyntheticOwnerAccountCandidate(obj)
	if !s.isUnpublishedSyntheticOwner(addr, obj) {
		if latest, exists, err := encodeAccountLatestObject(obj, true); err == nil && exists {
			prevLatest = latest
		}
	}
	s.journal.append(codeChange{
		address:                addr,
		prevCode:               prevCode,
		prevHash:               obj.codeHash,
		prevLatest:             prevLatest,
		hasPrevDirty:           true,
		prevDirty:              prevDirty,
		prevCodeDirty:          prevCodeDirty,
		prevAccountDirty:       obj.accountDirty,
		prevCreated:            obj.created,
		prevGenDirty:           obj.accountKVGenerationDirty,
		prevLocalAccountFields: obj.localAccountFields,
		prevSyntheticCandidate: prevSynthCand,
	})
	obj.setCode(code)
}

// GetCodeSize returns the length of the contract bytecode.
// GetCodeAndHashReadOnly returns contract bytecode and its hash for read-only
// execution paths (VM calls, EXTCODESIZE, EXTCODECOPY). When the contract is
// unmodified and its hash-verified bytecode resides in the shared code cache,
// this avoids cloning the bytecode slice and resolves code+hash in one
// stateObject lookup. Callers MUST treat the returned slice as immutable.
func (s *StateDB) GetCodeAndHashReadOnly(addr tcommon.Address) ([]byte, tcommon.Hash) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil, tcommon.Hash{}
	}
	codeHash := obj.codeHash
	if codeHash == emptyCodeHash && len(obj.code) == 0 {
		return nil, codeHash
	}
	if !obj.codeDirty && codeHash != (tcommon.Hash{}) {
		if len(obj.codeReadOnly) > 0 && obj.codeReadOnlyHash == codeHash {
			return obj.codeReadOnly, codeHash
		}
		if code, ok := s.cachedStateCodeReadOnly(codeHash, s.getStateCodeStore()); ok {
			obj.codeReadOnly = code
			obj.codeReadOnlyHash = codeHash
			return code, codeHash
		}
	}
	if obj.code != nil {
		if codeHash == (tcommon.Hash{}) {
			if len(obj.code) > 0 {
				obj.codeHash = tcommon.Keccak256(obj.code)
				codeHash = obj.codeHash
			} else {
				return obj.code, emptyCodeHash
			}
		}
		return obj.code, codeHash
	}
	if codeHash == (tcommon.Hash{}) {
		return nil, emptyCodeHash
	}
	code := s.GetCode(addr)
	if obj.codeHash == (tcommon.Hash{}) {
		if len(code) > 0 {
			obj.codeHash = tcommon.Keccak256(code)
		} else {
			return nil, emptyCodeHash
		}
	}
	codeHash = obj.codeHash
	if len(code) > 0 && !obj.codeDirty && codeHash != (tcommon.Hash{}) {
		if ro, ok := s.cachedStateCodeReadOnly(codeHash, s.getStateCodeStore()); ok {
			obj.codeReadOnly = ro
			obj.codeReadOnlyHash = codeHash
			return ro, codeHash
		}
	}
	return code, codeHash
}

// GetCodeSize returns the byte length of contract code at addr without copying
// cached bytecode. When StateAccountV3 carries a clean non-empty CodeHash, it
// resolves len(code) in ~30 ns through the store-local GC-invisible .cidx
// CodeSizeIndex without reading or decompressing full bytecode from Pebble,
// while leaving GetCodeHash and Proposal 102 SmartContract.CodeHash untouched.
func (s *StateDB) GetCodeSize(addr tcommon.Address) int {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	codeHash := obj.codeHash
	if codeHash == emptyCodeHash && len(obj.code) == 0 {
		return 0
	}
	if !obj.codeDirty && codeHash != (tcommon.Hash{}) {
		if len(obj.codeReadOnly) > 0 && obj.codeReadOnlyHash == codeHash {
			if idx := s.resolveCodeSizeIndex(); idx != nil {
				idx.PutIfAbsent(codeHash, uint32(len(obj.codeReadOnly)))
			}
			return len(obj.codeReadOnly)
		}
		if obj.code != nil {
			if idx := s.resolveCodeSizeIndex(); idx != nil && len(obj.code) > 0 {
				idx.PutIfAbsent(codeHash, uint32(len(obj.code)))
			}
			return len(obj.code)
		}
		if idx := s.resolveCodeSizeIndex(); idx != nil {
			if size, ok := idx.Lookup(codeHash); ok && size > 0 {
				return int(size)
			}
			store := s.getStateCodeStore()
			if code, ok := s.cachedStateCodeReadOnly(codeHash, store); ok {
				obj.codeReadOnly = code
				obj.codeReadOnlyHash = codeHash
				if len(code) > 0 {
					idx.Put(codeHash, uint32(len(code)))
				}
				return len(code)
			}
			code, resolvedHash := s.GetCodeAndHashReadOnly(addr)
			if len(code) > 0 && !obj.codeDirty && resolvedHash == codeHash {
				idx.Put(codeHash, uint32(len(code)))
			}
			return len(code)
		}
	}
	code, _ := s.GetCodeAndHashReadOnly(addr)
	return len(code)
}

func (s *StateDB) resolveCodeSizeIndex() *rawdb.CodeSizeIndex {
	if s == nil {
		return nil
	}
	store := s.getStateCodeStore()
	rawStore, ok := store.(rawDBStateCodeStore)
	if !ok {
		return nil
	}
	if rawStore.writer != nil {
		if idx := rawdb.ResolveCodeSizeIndex(rawStore.writer); idx != nil {
			return idx
		}
	}
	if s.db != nil && s.db.DiskDB() != nil {
		return rawdb.ResolveCodeSizeIndex(s.db.DiskDB())
	}
	return nil
}

// GetCodeHash returns the java-tron EXTCODEHASH value for an existing account:
// Keccak-256(code) for contracts and Keccak-256(empty) for existing accounts
// without contract code. Missing accounts return zero.
func (s *StateDB) GetCodeHash(addr tcommon.Address) tcommon.Hash {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return tcommon.Hash{}
	}
	if obj.codeHash != (tcommon.Hash{}) {
		return obj.codeHash
	}
	if len(obj.code) > 0 {
		obj.codeHash = tcommon.Keccak256(obj.code)
		return obj.codeHash
	}
	return emptyCodeHash
}

// GetState returns a storage value from a contract.
func (s *StateDB) GetState(addr tcommon.Address, key tcommon.Hash) tcommon.Hash {
	v, _ := s.GetStateWithExist(addr, key)
	return v
}

// GetStateWithExist returns a storage value and whether the java-tron
// StorageRow exists. A present zero row can exist inside the same transaction
// before commit; SSTORE energy accounting distinguishes that from a missing
// row even though both read as zero. Under Proposal 99/102, 48-byte
// OptimizedStorageRowKey rows take precedence over unmigrated 32-byte legacy
// rows (with an explicit 48-byte zero row shadowing any older 32-byte value
// without mutating state).
func (s *StateDB) GetStateWithExist(addr tcommon.Address, key tcommon.Hash) (tcommon.Hash, bool) {
	s.recordObservedStorageSlot(addr, key)
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		s.storageObservability.accountMissingZero++
		return tcommon.Hash{}, false
	}
	// Authoritative local logical writes (including same-tx present-zero slots
	// prior to FinalizeTransaction) take precedence over earlier physical rows.
	if _, dirty := obj.dirtyStorage[key]; dirty {
		slot := obj.storage[key]
		s.storageObservability.objectCacheHits++
		return slot.value, slot.exists
	}
	var (
		layoutAddrHash tcommon.Hash
		layoutPrefix   [storageKeyPrefixBytes]byte
		layoutHashSlot bool
		layoutResolved bool
		optTombstoned  bool
	)
	// Consult physical ContractStorage overlays before using a clean logical-slot
	// cache: Proposal 99/102 48-byte optimized rows take precedence over 32-byte
	// legacy rows unless explicitly tombstoned in kvDirty (e.g. by SetState).
	if len(obj.kvDirty) > 0 {
		var okLayout bool
		layoutAddrHash, layoutPrefix, layoutHashSlot, okLayout = s.resolveStorageLayoutForObject(obj)
		if !okLayout {
			return tcommon.Hash{}, false
		}
		layoutResolved = true
		var optKeyBuf [OptimizedStorageRowKeyLength]byte
		optRow := appendOptimizedStorageRowKeyWithAddrHash(optKeyBuf[:0], layoutAddrHash, key)
		if optEntry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, optRow); ok {
			if !optEntry.deleted {
				if len(optEntry.val) == 0 {
					return tcommon.Hash{}, false
				}
				value, err := decodeStorageValueHash("read dirty optimized contract storage", optEntry.val)
				if err != nil {
					s.recordStateError("read dirty optimized contract storage", err)
					return tcommon.Hash{}, false
				}
				return value, value != (tcommon.Hash{})
			}
			optTombstoned = true
		}
		row := storageRowKeyWithLayout(key, layoutPrefix, layoutHashSlot)
		if entry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, row[:]); ok {
			if !optTombstoned && !obj.created && !obj.overrideClearedStorage && !hasFreshAccountKVGeneration(obj) && s.mayHaveDurableOptimizedStorage() {
				optRaw, optOK, optErr := s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, optRow)
				if optErr != nil {
					return tcommon.Hash{}, false
				}
				if optOK {
					if len(optRaw) == 0 {
						return tcommon.Hash{}, false
					}
					value, err := decodeStorageValueHash("read optimized contract storage", optRaw)
					if err != nil {
						s.recordStateError("read optimized contract storage", err)
						return tcommon.Hash{}, false
					}
					return value, value != (tcommon.Hash{})
				}
			}
			if entry.deleted || len(entry.val) == 0 {
				return tcommon.Hash{}, false
			}
			value, err := decodeStorageValueHash("read dirty legacy contract storage", entry.val)
			if err != nil {
				s.recordStateError("read dirty legacy contract storage", err)
				return tcommon.Hash{}, false
			}
			return value, value != (tcommon.Hash{})
		}
	}
	txTag := s.currentStorageHitTxTag()
	if slot, cached := obj.storage[key]; cached {
		if _, dirty := obj.dirtyStorage[key]; !dirty && (slot.txTag == 0 || slot.txTag != txTag) {
			slot.hot = true
			slot.txTag = txTag
			obj.storage[key] = slot
			obj.recordStorageCacheHit()
		}
		s.storageObservability.objectCacheHits++
		return slot.value, slot.exists
	}
	if obj.created || obj.overrideClearedStorage || hasFreshAccountKVGeneration(obj) {
		s.storageObservability.createdZero++
		return tcommon.Hash{}, false
	}
	// Load from persistent storage on cache miss: probe the 48-byte Proposal
	// 99/102 optimized row first (a present zero row stops fallback), then fall
	// back to the 32-byte legacy row.
	s.storageObservability.coldReads++
	var resolvedKey tcommon.Hash
	if !optTombstoned && s.mayHaveDurableOptimizedStorage() {
		if !layoutResolved {
			var okLayout bool
			layoutAddrHash, layoutPrefix, layoutHashSlot, okLayout = s.resolveStorageLayoutForObject(obj)
			if !okLayout {
				s.storageObservability.coldErrors++
				return tcommon.Hash{}, false
			}
			layoutResolved = true
		}
		var optKeyBuf [OptimizedStorageRowKeyLength]byte
		optRow := appendOptimizedStorageRowKeyWithAddrHash(optKeyBuf[:0], layoutAddrHash, key)
		optRaw, optOK, optErr := s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, optRow)
		if optErr != nil {
			s.storageObservability.coldErrors++
			return tcommon.Hash{}, false
		}
		if optOK {
			// A present 48-byte row (even all-zero bytes) explicitly shadows any
			// unmigrated 32-byte legacy row under Proposal 99/102. Do not cache
			// 48-byte rows in obj.storage so obj.storage remains strictly the
			// 32-byte legacy before-image cache for SetState.
			if len(optRaw) == 0 {
				s.storageObservability.coldMissing++
				s.recordOversizedStorageReload(obj, key)
				return tcommon.Hash{}, false
			}
			var h tcommon.Hash
			if len(optRaw) > len(h) {
				s.storageObservability.coldErrors++
				s.recordStateError("read optimized contract storage", fmt.Errorf("storage value length %d exceeds %d", len(optRaw), len(h)))
				return tcommon.Hash{}, false
			}
			copy(h[len(h)-len(optRaw):], optRaw)
			if h == (tcommon.Hash{}) {
				s.storageObservability.coldMissing++
				s.recordOversizedStorageReload(obj, key)
				return tcommon.Hash{}, false
			}
			s.storageObservability.coldFound++
			s.recordOversizedStorageReload(obj, key)
			return h, true
		}
	}
	if layoutResolved {
		resolvedKey = storageRowKeyWithLayout(key, layoutPrefix, layoutHashSlot)
	} else {
		var okKey bool
		resolvedKey, okKey = s.resolveStorageRowKeyForObject(obj, key)
		if !okKey {
			s.storageObservability.coldErrors++
			return tcommon.Hash{}, false
		}
	}
	s.storageRowKeyScratch = resolvedKey
	raw, ok, err := s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractStorage, s.storageRowKeyScratch[:])
	if err != nil {
		s.storageObservability.coldErrors++
		return tcommon.Hash{}, false
	}
	// Cache durable misses as an explicit non-existent slot. Contracts often
	// probe the same empty mapping/array position repeatedly; without this entry
	// every SLOAD crosses the blockbuffer and reaches Pebble again. Keep errors
	// uncached above because a transient read failure must remain retryable.
	if !ok || len(raw) == 0 {
		s.storageObservability.coldMissing++
		marker := uint8(1)
		if ok {
			marker = 2
		}
		obj.cacheStorageSlot(key, storageSlot{physicalZero: marker, txTag: txTag})
		s.recordOversizedStorageReload(obj, key)
		return tcommon.Hash{}, false
	}
	var h tcommon.Hash
	if len(raw) > len(h) {
		s.storageObservability.coldErrors++
		s.recordStateError("read legacy contract storage", fmt.Errorf("storage value length %d exceeds %d", len(raw), len(h)))
		return tcommon.Hash{}, false
	}
	copy(h[len(h)-len(raw):], raw)
	if h == (tcommon.Hash{}) {
		s.storageObservability.coldMissing++
		obj.cacheStorageSlot(key, storageSlot{physicalZero: 2 + uint8(len(raw)), txTag: txTag})
		s.recordOversizedStorageReload(obj, key)
		return tcommon.Hash{}, false
	}
	s.storageObservability.coldFound++
	var nonZeroLen uint8
	if len(raw) < len(h) {
		nonZeroLen = uint8(len(raw))
	}
	obj.cacheStorageSlot(key, storageSlot{value: h, exists: true, physicalNonZeroLen: nonZeroLen, txTag: txTag})
	s.recordOversizedStorageReload(obj, key)
	return h, true
}

// mayHaveDurableOptimizedStorage reports whether Proposal 99/102 48-byte
// OptimizedStorageRowKey rows can exist in durable/pending state for s.
// Pre-activation chains (and legacy unit tests with zero 48-byte rows) resolve
// to false once per Database so cold 32-byte legacy reads incur zero extra I/O.
func (s *StateDB) mayHaveDurableOptimizedStorage() bool {
	if s == nil {
		return false
	}
	if s.dynProps != nil && (s.dynProps.AllowOptimizeTvmStorage() || s.dynProps.AllowOptimizeTvmStorageKey()) {
		s.db.markOptimizedStorageActive()
		return true
	}
	if s.db != nil {
		switch s.db.optStorageState.Load() {
		case optStorageStateActive:
			return true
		case optStorageStateAbsent:
			if scopeReader, ok := s.accountKVLatestReader.(*commitScopeLatestReader); ok && scopeReader != nil && scopeReader.writer != nil && scopeReader.writer.pendingOptimizedStorage > 0 {
				s.db.markOptimizedStorageActive()
				return true
			}
			return false
		}
	}
	if _, isHist := s.accountKVLatestReader.(historicalLatestView); isHist {
		return true
	}
	if scopeReader, ok := s.accountKVLatestReader.(*commitScopeLatestReader); ok && scopeReader != nil && scopeReader.writer != nil && scopeReader.writer.pendingOptimizedStorage > 0 {
		s.db.markOptimizedStorageActive()
		return true
	}
	indexReader := s.accountKVIndex()
	if indexReader == nil {
		return false
	}
	latest := defaultHotLatest(indexReader)
	sysGen, _, err := latest.KVGeneration(tcommon.SystemAccountAddress)
	if err == nil {
		_, hasChainDP, dpErr := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("maintenance_time_interval"))
		if dpErr == nil && hasChainDP {
			optStorage, _, err1 := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage"))
			optKey, _, err2 := latest.KVLatest(tcommon.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage_key"))
			if err1 == nil && err2 == nil {
				if dpIntFlagEnabled(optStorage) || dpIntFlagEnabled(optKey) {
					s.db.markOptimizedStorageActive()
					return true
				}
				if s.db != nil {
					s.db.optStorageState.CompareAndSwap(optStorageStateUnknown, optStorageStateAbsent)
				}
				return false
			}
		}
	}
	// Minimal fixtures without SystemDynamicProperty: check the underlying store
	// once for any 48-byte ContractStorage key (capped at 4096 rows so large
	// unrooted snapshots conservatively assume true).
	if iteratee, ok := indexReader.(ethdb.Iteratee); ok {
		has48B, capped, scanErr := rawdb.HasOptimizedContractStorageKeyBounded(iteratee, 4096)
		if scanErr != nil || capped || has48B {
			s.db.markOptimizedStorageActive()
			return true
		}
		if s.db != nil {
			s.db.optStorageState.CompareAndSwap(optStorageStateUnknown, optStorageStateAbsent)
		}
		return false
	}
	return false
}

// SetBalanceForOverride sets an account's TRX balance (in sun) on a disposable
// read-only RPC state copy (e.g. debug_traceCall stateOverrides).
func (s *StateDB) SetBalanceForOverride(addr tcommon.Address, amount int64) {
	if amount < 0 {
		return
	}
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	if obj.account.Balance() == amount {
		return
	}
	s.journalAccountScalarField(addr, obj, localAccFieldBalance)
	obj.account.SetBalance(amount)
	obj.markDirty()
}

// SetStateForOverride overrides a single contract storage slot on a disposable
// RPC state copy. When optimizeStorage is active (TRON Proposal 99/102), it
// stages both the 48-byte optimized ContractStorage row and the 32-byte legacy
// row so reads through TVMStorage.Read, GetStateStrict, and GetState (including
// explicit zero overrides shadowing durable legacy rows) observe the overridden value.
func (s *StateDB) SetStateForOverride(addr tcommon.Address, key, value tcommon.Hash, optimizeStorage bool) {
	if optimizeStorage {
		addrHash, prefix, hashSlot := s.resolveStorageLayout(addr)
		var buf [OptimizedStorageRowKeyLength]byte
		newKey := appendOptimizedStorageRowKeyWithAddrHash(buf[:0], addrHash, key)
		_ = s.SetAccountKV(addr, kvdomains.ContractStorage, newKey, value[:])
		if hashSlot {
			legacyKey := storageRowKeyWithLayout(key, prefix, hashSlot)
			_ = s.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], value[:])
		} else if obj := s.stateObjects[addr]; obj != nil && !obj.deleted {
			delete(obj.storage, key)
			obj.releaseLegacyStorageRows()
		}
		return
	}
	s.SetState(addr, key, value)
}

// ReplaceContractStorageForOverride clears all existing storage slots on a
// disposable RPC state copy and installs the supplied slot map for both legacy
// and Proposal-102 optimized storage layouts.
func (s *StateDB) ReplaceContractStorageForOverride(addr tcommon.Address, slots map[tcommon.Hash]tcommon.Hash, optimizeStorage bool) {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	s.journal.append(storageOverrideChange{address: addr, storage: obj.storage, dirtyStorage: obj.dirtyStorage, kvDirty: maps.Clone(obj.kvDirty), live: obj.kvDirtyLiveCount, cleared: obj.overrideClearedStorage, wasDirty: obj.dirty})
	obj.storage = make(map[tcommon.Hash]storageSlot, len(slots))
	obj.releaseLegacyStorageRows()
	s.resetObjectStorageCacheTier(obj)
	obj.storageCacheHits = 0
	obj.dirtyStorage = make(map[tcommon.Hash]storageOrigin, len(slots))
	obj.dirtyStoragePhysIdx = nil
	for mapKey := range obj.kvDirty {
		dirtyDomain, _, ok := splitKVCompositeKeyView(ownedStringBytes(mapKey))
		if ok && dirtyDomain == kvdomains.ContractStorage {
			obj.deleteKVDirty(mapKey)
		}
	}
	obj.overrideClearedStorage = true
	obj.markDirty()
	s.storageOverlayEpoch++
	s.storageTxEpoch++
	for k, v := range slots {
		s.SetStateForOverride(addr, k, v, optimizeStorage)
	}
}

// reconcileOptimizedStorageSlotForSetState ensures no dirty, versioned, or
// durable 48-byte Proposal 99/102 row can shadow a logical SetState write under
// addrHash. Dirty 48-byte rows are always reconciled (even under state overrides
// or repeated SetState writes); durable/versioned probes run only when
// needDurableProbe is true and the account is neither override-cleared nor on a
// fresh generation.
func (s *StateDB) reconcileOptimizedStorageSlotForSetState(obj *stateObject, addr tcommon.Address, key, addrHash tcommon.Hash, needDurableProbe bool) error {
	if obj == nil {
		return nil
	}
	// Reading the legacy before-image after masking an optimized row can
	// populate a clean slot even when the legacy value makes SetState a no-op.
	journalEviction := func() {
		if _, dirty := obj.dirtyStorage[key]; !dirty {
			s.journal.append(optimizedSlotMaskChange{addr, key})
		}
	}
	optRow := appendOptimizedStorageRowKeyWithAddrHash(s.storageOptRowKeyScratch[:0], addrHash, key)
	if len(obj.kvDirty) > 0 {
		if optEntry, optDirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, optRow); optDirty {
			if !optEntry.deleted {
				journalEviction()
				return s.deleteAccountKVForObjectWithPrevOpts(obj, kvdomains.ContractStorage, optRow, nil, false, false, false)
			}
			return nil
		}
	}
	if !needDurableProbe || obj.overrideClearedStorage || hasFreshAccountKVGeneration(obj) {
		return nil
	}
	optRaw, optExists, err := s.readAccountKVLatestBorrowed(addr, obj.accountKVGeneration, kvdomains.ContractStorage, optRow, false)
	if err != nil {
		s.recordStateError("reconcile optimized storage before SetState", err)
		return err
	}
	if !optExists {
		return nil
	}
	journalEviction()
	optPrev := bytes.Clone(optRaw)
	return s.deleteAccountKVForObjectWithPrevOpts(obj, kvdomains.ContractStorage, optRow, optPrev, true, true, false)
}

func (s *StateDB) markDirtyStorageOriginReconciled(obj *stateObject, slot, addrHash tcommon.Hash) {
	if obj == nil {
		return
	}
	origin, ok := obj.dirtyStorage[slot]
	if !ok || (origin.reconciledOpt && origin.reconciledAddrHash == addrHash) {
		return
	}
	s.journal.append(storageOriginReconcileChange{
		address:            obj.address,
		key:                slot,
		prevReconciledOpt:  origin.reconciledOpt,
		prevReconciledHash: origin.reconciledAddrHash,
	})
	origin.reconciledOpt = true
	origin.reconciledAddrHash = addrHash
	obj.dirtyStorage[slot] = origin
}

// reconcileDirtyStorageOnLayoutChange reconciles every pending dirtyStorage
// slot on obj against the new contract metadata layout (journaled so reverts
// restore prior 48-byte rows cleanly).
func (s *StateDB) reconcileDirtyStorageOnLayoutChange(obj *stateObject) error {
	if obj == nil || obj.deleted || len(obj.dirtyStorage) == 0 {
		return nil
	}
	addrHash, _, _, okLayout := s.resolveStorageLayoutForObject(obj)
	if !okLayout {
		if err := s.Error(); err != nil {
			return err
		}
		err := fmt.Errorf("reconcile dirty storage layout for %s: layout resolution failed", obj.address.Hex())
		s.recordStateError("reconcile dirty storage layout", err)
		return err
	}
	slots := make([]tcommon.Hash, 0, len(obj.dirtyStorage))
	for slot := range obj.dirtyStorage {
		slots = append(slots, slot)
	}
	if len(slots) > 1 {
		slices.SortFunc(slots, func(a, b tcommon.Hash) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	for _, slot := range slots {
		origin := obj.dirtyStorage[slot]
		needDurable := !obj.overrideClearedStorage && !hasFreshAccountKVGeneration(obj) && (!origin.reconciledOpt || origin.reconciledAddrHash != addrHash)
		if len(obj.kvDirty) == 0 && !needDurable {
			continue
		}
		if err := s.reconcileOptimizedStorageSlotForSetState(obj, obj.address, slot, addrHash, needDurable); err != nil {
			return err
		}
		s.markDirtyStorageOriginReconciled(obj, slot, addrHash)
	}
	return nil
}

func (s *StateDB) reconcileUnreconciledDirtyStorage() error {
	if s == nil || len(s.dirtyObjects) == 0 {
		return nil
	}
	var addrs []tcommon.Address
	for addr := range s.dirtyObjects {
		obj := s.stateObjects[addr]
		if obj == nil || obj.deleted || obj.selfDestructed || obj.overrideClearedStorage || hasFreshAccountKVGeneration(obj) || len(obj.dirtyStorage) == 0 {
			continue
		}
		for _, origin := range obj.dirtyStorage {
			if !origin.reconciledOpt {
				addrs = append(addrs, addr)
				break
			}
		}
	}
	if len(addrs) > 1 {
		slices.SortFunc(addrs, func(a, b tcommon.Address) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	for _, addr := range addrs {
		if obj := s.stateObjects[addr]; obj != nil {
			if err := s.reconcileDirtyStorageOnLayoutChange(obj); err != nil {
				return err
			}
		}
	}
	return nil
}

// SetState sets a storage value on a contract.
func (s *StateDB) SetState(addr tcommon.Address, key, value tcommon.Hash) {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	prevOrigin, prevDirty := obj.dirtyStorage[key]
	var (
		layoutAddrHash tcommon.Hash
		layoutPrefix   [storageKeyPrefixBytes]byte
		layoutHashSlot bool
		layoutResolved bool
	)
	needDurableOptProbe := !obj.overrideClearedStorage && !hasFreshAccountKVGeneration(obj)
	if len(obj.kvDirty) > 0 || needDurableOptProbe {
		if !layoutResolved {
			layoutAddrHash, layoutPrefix, layoutHashSlot, layoutResolved = s.resolveStorageLayoutForObject(obj)
		}
		if layoutResolved {
			needDurable := needDurableOptProbe && (!prevDirty || !prevOrigin.reconciledOpt || prevOrigin.reconciledAddrHash != layoutAddrHash)
			if len(obj.kvDirty) > 0 || needDurable {
				if err := s.reconcileOptimizedStorageSlotForSetState(obj, addr, key, layoutAddrHash, needDurable); err != nil {
					return
				}
				if prevDirty && (!prevOrigin.reconciledOpt || prevOrigin.reconciledAddrHash != layoutAddrHash) {
					s.markDirtyStorageOriginReconciled(obj, key, layoutAddrHash)
				}
			}
		}
	}
	var (
		prev               tcommon.Hash
		prevExists         bool
		cached             bool
		hasDirtyLegacyKV   bool
		dirtyLegacyKVEntry kvEntry
		resolvedRowKey     tcommon.Hash
		hasResolvedRowKey  bool
	)
	if !prevDirty && len(obj.kvDirty) > 0 {
		if !layoutResolved {
			layoutAddrHash, layoutPrefix, layoutHashSlot, layoutResolved = s.resolveStorageLayoutForObject(obj)
		}
		if layoutResolved {
			resolvedRowKey = storageRowKeyWithLayout(key, layoutPrefix, layoutHashSlot)
			hasResolvedRowKey = true
			dirtyLegacyKVEntry, hasDirtyLegacyKV = lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, resolvedRowKey[:])
		}
	}
	if !hasDirtyLegacyKV {
		prev, prevExists, cached = obj.getStorageWithExistAtTx(key, s.currentStorageHitTxTag(), prevDirty)
	}
	if !cached {
		prev, prevExists = s.GetStateWithExist(addr, key)
	}
	if prevExists && prev == value {
		return
	}
	cachedSlot := obj.storage[key]
	var (
		prevRaw       []byte
		prevRawExists bool
		hasPrevRaw    bool
	)
	if !prevDirty {
		// SetState has already paid for the durable read needed by SSTORE. Keep
		// that pre-image with the dirty slot so commit planning does not issue the
		// same account-KV/Pebble lookup a second time.
		if !hasResolvedRowKey {
			if !layoutResolved {
				layoutAddrHash, layoutPrefix, layoutHashSlot, layoutResolved = s.resolveStorageLayoutForObject(obj)
			}
			if layoutResolved {
				resolvedRowKey = storageRowKeyWithLayout(key, layoutPrefix, layoutHashSlot)
				hasResolvedRowKey = true
			}
		}
		origin := storageOrigin{
			value:              prev,
			exists:             prevExists,
			loaded:             true,
			reconciledOpt:      layoutResolved,
			reconciledAddrHash: layoutAddrHash,
			rowKey:             resolvedRowKey,
			hasRowKey:          hasResolvedRowKey,
		}
		if hasDirtyLegacyKV {
			hasPrevRaw = true
			prevRawExists = !dirtyLegacyKVEntry.deleted
			if prevRawExists {
				prevRaw = dirtyLegacyKVEntry.val
			}
		} else if !prevExists && !hasFreshAccountKVGeneration(obj) {
			// Java storage existence treats durable empty/encoded-zero as absent,
			// whereas the commitment covers physical presence and exact bytes.
			// Resolve that ambiguity before changing the row.
			if cachedSlot.physicalZero != 0 {
				if cachedSlot.physicalZero > 1 {
					rawZero := make([]byte, int(cachedSlot.physicalZero-2))
					origin.physical = &storagePhysicalBefore{value: rawZero, exists: true}
					hasPrevRaw = true
					prevRawExists = true
					prevRaw = rawZero
				}
			} else if obj.overrideClearedStorage {
				origin.physical = &storagePhysicalBefore{exists: false}
			} else if hasResolvedRowKey {
				raw, exists, err := s.readAccountKVLatest(addr, obj.accountKVGeneration, kvdomains.ContractStorage, resolvedRowKey[:])
				if err != nil {
					s.recordStateError("capture physical zero storage before-image", err)
					return
				}
				rawCopy := bytes.Clone(raw)
				origin.physical = &storagePhysicalBefore{value: rawCopy, exists: exists}
				if exists {
					hasPrevRaw = true
					prevRawExists = true
					prevRaw = rawCopy
				}
			}
		} else if prevExists && cachedSlot.physicalNonZeroLen > 0 && cachedSlot.physicalNonZeroLen < tcommon.HashLength {
			// Retain exact 1..31-byte nonzero physical before-image so MuHash
			// removal and tx-boundary history match persisted row bytes.
			rawShort := bytes.Clone(prev[tcommon.HashLength-int(cachedSlot.physicalNonZeroLen):])
			origin.physical = &storagePhysicalBefore{value: rawShort, exists: true}
			hasPrevRaw = true
			prevRawExists = true
			prevRaw = rawShort
		}
		obj.recordDirtyStorageOrigin(key, origin)
	}
	if !hasResolvedRowKey && (s.changeSet.enabled || s.shouldCaptureStoragePreimages()) {
		if !layoutResolved {
			layoutAddrHash, layoutPrefix, layoutHashSlot, layoutResolved = s.resolveStorageLayoutForObject(obj)
		}
		if layoutResolved {
			resolvedRowKey = storageRowKeyWithLayout(key, layoutPrefix, layoutHashSlot)
			hasResolvedRowKey = true
		}
	}
	sc := s.journal.allocStorageChange(addr, key, prev, prevExists, prevDirty)
	sc.wasDirty = obj.dirty
	sc.prevFromKV = hasDirtyLegacyKV
	if !hasDirtyLegacyKV {
		sc.prevPhysicalZero = cachedSlot.physicalZero
		sc.prevPhysicalNonZeroLen = cachedSlot.physicalNonZeroLen
	}
	sc.prevRaw = prevRaw
	sc.prevRawExists = prevRawExists
	sc.hasPrevRaw = hasPrevRaw
	sc.rowKey = resolvedRowKey
	sc.hasRowKey = hasResolvedRowKey
	sc.txFinalizeEpoch = s.txFinalizeEpoch
	s.journal.append(sc)
	obj.setStorageValue(key, value, true)
	s.storageOverlayEpoch++
	if s.shouldCaptureStoragePreimages() {
		if hasResolvedRowKey {
			s.recordStoragePreimage(addr, obj.accountKVGeneration, resolvedRowKey[:], key)
		}
	}
	// A write to zero leaves a present-zero row that FinalizeTransaction must
	// flip to non-existent; track only zero-value writes so FinalizeTransaction
	// stays O(zero writes in tx) rather than scanning block-wide dirtyStorage.
	if value == (tcommon.Hash{}) {
		s.txZeroStorageSlots = append(s.txZeroStorageSlots, txZeroStorageSlot{addr: addr, key: key})
		s.txFinalizeDirty[addr] = struct{}{}
	}
}

func (s *StateDB) clearConflictingDirtyStorageSlot(obj *stateObject, slot tcommon.Hash, rowKey tcommon.Hash) {
	if obj == nil || len(obj.dirtyStorage) == 0 {
		return
	}
	prevOrigin, wasDirty := obj.dirtyStorage[slot]
	if !wasDirty {
		return
	}
	prevSlot, hadSlot := obj.storage[slot]
	obj.deleteDirtyStorageOrigin(slot)
	delete(obj.storage, slot)
	s.storageOverlayEpoch++
	s.journal.append(storageOverlayClearChange{
		address:                obj.address,
		key:                    slot,
		rowKey:                 rowKey,
		prevOrigin:             prevOrigin,
		prevSlot:               prevSlot,
		hadSlot:                hadSlot,
		prevLogical:            prevSlot.value,
		hadLogical:             hadSlot && prevSlot.value != (tcommon.Hash{}),
		clearedAtFinalizeEpoch: s.txFinalizeEpoch,
	})
}

func (s *StateDB) reconcileConflictingDirtyStorageForPhysicalKey(obj *stateObject, domain kvdomains.KVDomain, physicalKey []byte) error {
	if domain != kvdomains.ContractStorage || obj == nil || len(obj.dirtyStorage) == 0 {
		return nil
	}
	addrHash, prefix, hashSlot, okLayout := s.resolveStorageLayoutForObject(obj)
	if !okLayout {
		if err := s.Error(); err != nil {
			return err
		}
		return s.recordStateError("resolve storage layout", fmt.Errorf("resolve storage layout for %s failed", obj.address.Hex()))
	}
	type matchedSlot struct {
		slot   tcommon.Hash
		rowKey tcommon.Hash
	}
	var matches []matchedSlot
	switch len(physicalKey) {
	case tcommon.HashLength:
		if !bytes.Equal(physicalKey[:storageKeyPrefixBytes], prefix[:]) {
			return nil
		}
		var target tcommon.Hash
		copy(target[:], physicalKey)
		idx := obj.dirtyStoragePhysIdx
		if idx == nil || idx.prefix != prefix || idx.hashSlot != hashSlot || idx.legacyByRow == nil {
			if idx == nil || idx.addrHash != addrHash || idx.prefix != prefix || idx.hashSlot != hashSlot {
				idx = &dirtyStoragePhysicalIndex{
					addrHash: addrHash,
					prefix:   prefix,
					hashSlot: hashSlot,
				}
				obj.dirtyStoragePhysIdx = idx
			}
			idx.legacyByRow = make(map[tcommon.Hash]map[tcommon.Hash]struct{}, len(obj.dirtyStorage))
			idx.legacyByRowCap = make(map[tcommon.Hash]int, len(obj.dirtyStorage))
			idx.legacySingleton = nil
			idx.legacyMaxHeap = nil
			for slot := range obj.dirtyStorage {
				s.optConflictSlotVisits++
				resolved := storageRowKeyWithLayout(slot, prefix, hashSlot)
				bucket := idx.legacyByRow[resolved]
				if bucket == nil {
					bucket = make(map[tcommon.Hash]struct{}, 1)
					idx.legacyByRow[resolved] = bucket
				}
				bucket[slot] = struct{}{}
			}
			for resolved, bucket := range idx.legacyByRow {
				idx.legacyByRowCap[resolved] = len(bucket)
				if len(bucket) == 1 {
					if idx.legacySingleton == nil {
						idx.legacySingleton = make(map[tcommon.Hash]tcommon.Hash, len(idx.legacyByRow))
					}
					for sl := range bucket {
						idx.legacySingleton[resolved] = sl
					}
				}
			}
		}
		candidates := idx.legacyByRow[target]
		if len(candidates) > 0 {
			for slot := range candidates {
				s.optConflictSlotVisits++
				if _, stillDirty := obj.dirtyStorage[slot]; stillDirty {
					matches = append(matches, matchedSlot{slot: slot, rowKey: target})
				}
			}
			delete(idx.legacyByRow, target)
			delete(idx.legacyByRowCap, target)
			delete(idx.legacySingleton, target)
			delete(idx.legacyMaxHeap, target)
		}
	case OptimizedStorageRowKeyLength:
		if !bytes.Equal(physicalKey[:storageKeyPrefixBytes], addrHash[:storageKeyPrefixBytes]) {
			return nil
		}
		var slotHash tcommon.Hash
		copy(slotHash[:], physicalKey[storageKeyPrefixBytes:])
		idx := obj.dirtyStoragePhysIdx
		if idx == nil || idx.addrHash != addrHash || idx.optByHash == nil {
			if idx == nil || idx.addrHash != addrHash || idx.prefix != prefix || idx.hashSlot != hashSlot {
				idx = &dirtyStoragePhysicalIndex{
					addrHash: addrHash,
					prefix:   prefix,
					hashSlot: hashSlot,
				}
				obj.dirtyStoragePhysIdx = idx
			}
			idx.optByHash = make(map[tcommon.Hash]tcommon.Hash, len(obj.dirtyStorage))
			for slot := range obj.dirtyStorage {
				s.optConflictSlotVisits++
				idx.optByHash[optimizedStorageSlotHash(addrHash, slot)] = slot
			}
		}
		s.optConflictSlotVisits++
		if slot, ok := idx.optByHash[slotHash]; ok {
			delete(idx.optByHash, slotHash)
			if _, stillDirty := obj.dirtyStorage[slot]; stillDirty {
				resolved := storageRowKeyWithLayout(slot, prefix, hashSlot)
				matches = append(matches, matchedSlot{slot: slot, rowKey: resolved})
			}
		}
	default:
		return nil
	}
	if len(matches) == 0 {
		return nil
	}
	if len(matches) > 1 {
		slices.SortFunc(matches, func(a, b matchedSlot) int {
			return bytes.Compare(a.slot[:], b.slot[:])
		})
	}
	for _, m := range matches {
		s.clearConflictingDirtyStorageSlot(obj, m.slot, m.rowKey)
	}
	return nil
}

func (s *StateDB) storageRowKey(addr tcommon.Address, key tcommon.Hash) tcommon.Hash {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return javaStorageRowKey(addr, key, nil)
	}
	return s.storageRowKeyForObject(obj, key)
}

// storageRowKeyForObject is the SLOAD path after account existence and contract
// metadata dependencies have already been recorded by the caller.
func (s *StateDB) storageRowKeyForObject(obj *stateObject, key tcommon.Hash) tcommon.Hash {
	if rowKey, ok := s.resolveStorageRowKeyForObject(obj, key); ok {
		return rowKey
	}
	return javaStorageRowKey(obj.address, key, nil)
}

func (s *StateDB) resolveStorageLayoutForObject(obj *stateObject) (tcommon.Hash, [storageKeyPrefixBytes]byte, bool, bool) {
	if obj.deleted {
		addrHash := javaStorageAddressHash(obj.address, nil)
		var prefix [storageKeyPrefixBytes]byte
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		return addrHash, prefix, false, true
	}
	if !obj.storageLayoutMatchesMeta() {
		resolved := false
		var (
			addrHash tcommon.Hash
			prefix   [storageKeyPrefixBytes]byte
			hashSlot bool
			fromMeta *contractpb.SmartContract
		)
		if obj.contractMeta == nil && !obj.contractMetaDirty && !obj.contractRuntimeLoaded {
			if view, isHist := s.accountKVLatestReader.(historicalLatestView); isHist && view.reader != nil {
				if info, exists, handled, err := s.contractStorageLayoutHistorical(obj, view); handled {
					if err != nil {
						s.recordStateError(fmt.Sprintf("resolve historical storage layout %s", obj.address.Hex()), err)
						return tcommon.Hash{}, [storageKeyPrefixBytes]byte{}, false, false
					}
					if exists {
						addrHash = info.addrHash
						prefix = info.prefix
						hashSlot = info.hashSlot
					} else {
						addrHash = javaStorageAddressHash(obj.address, nil)
						copy(prefix[:], addrHash[:storageKeyPrefixBytes])
						hashSlot = false
					}
					resolved = true
				}
			}
		}
		if !resolved {
			if obj.contractMeta != nil || obj.contractMetaDirty {
				fromMeta = obj.contractMeta
				info, ok := contractStorageLayoutFromProto(obj.address, obj.contractMeta)
				if ok {
					addrHash = info.addrHash
					prefix = info.prefix
					hashSlot = info.hashSlot
				} else {
					addrHash = javaStorageAddressHash(obj.address, nil)
					copy(prefix[:], addrHash[:storageKeyPrefixBytes])
					hashSlot = false
				}
			} else {
				meta, ok, err := s.contractRuntimeWithErr(obj)
				if err != nil {
					s.recordStateError(fmt.Sprintf("resolve storage layout %s", obj.address.Hex()), err)
					return tcommon.Hash{}, [storageKeyPrefixBytes]byte{}, false, false
				}
				if ok {
					addrHash = meta.storageAddrHash
					prefix = meta.storageKeyPrefix
					hashSlot = meta.storageKeyHashSlot
				} else {
					addrHash = javaStorageAddressHash(obj.address, nil)
					copy(prefix[:], addrHash[:storageKeyPrefixBytes])
					hashSlot = false
				}
			}
		}
		obj.setCachedStorageLayout(addrHash, prefix, hashSlot, fromMeta)
	}
	return obj.storageAddrHash, obj.storageKeyPrefix, obj.storageKeyHashSlot, true
}

func (s *StateDB) resolveStorageRowKeyForObject(obj *stateObject, key tcommon.Hash) (tcommon.Hash, bool) {
	_, prefix, hashSlot, ok := s.resolveStorageLayoutForObject(obj)
	if !ok {
		return tcommon.Hash{}, false
	}
	return storageRowKeyWithLayout(key, prefix, hashSlot), true
}

func (s *StateDB) resolveStorageLayout(addr tcommon.Address) (tcommon.Hash, [storageKeyPrefixBytes]byte, bool) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		addrHash := javaStorageAddressHash(addr, nil)
		var prefix [storageKeyPrefixBytes]byte
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		return addrHash, prefix, false
	}
	addrHash, prefix, hashSlot, ok := s.resolveStorageLayoutForObject(obj)
	if !ok {
		addrHash = javaStorageAddressHash(addr, nil)
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		return addrHash, prefix, false
	}
	return addrHash, prefix, hashSlot
}

func (s *StateDB) storageAddressHash(addr tcommon.Address) tcommon.Hash {
	addrHash, _, _ := s.resolveStorageLayout(addr)
	return addrHash
}

// GetContract returns an isolated copy of the contract metadata at addr so
// caller mutations cannot silently diverge cached storage layout or metadata
// byte views from the authoritative SetContract bytes persisted by Commit.
func (s *StateDB) GetContract(addr tcommon.Address) *contractpb.SmartContract {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	meta := s.loadContract(obj)
	if meta == nil {
		return nil
	}
	return proto.Clone(meta).(*contractpb.SmartContract)
}

func (s *StateDB) loadContract(obj *stateObject) *contractpb.SmartContract {
	if obj.contractMeta == nil && !obj.contractMetaDirty {
		data, ok, err := s.getAccountKVForDecoding(obj.address, kvdomains.ContractMetadata, contractMetaKVKey)
		if err != nil {
			s.recordStateError(fmt.Sprintf("read contract metadata %s", obj.address.Hex()), err)
			return nil
		}
		if ok && len(data) == 0 {
			s.recordStateError(fmt.Sprintf("decode contract metadata %s", obj.address.Hex()), errors.New("empty value"))
			return nil
		}
		if ok {
			var sc contractpb.SmartContract
			if err := statecodec.Unmarshal(data, &sc); err != nil {
				s.recordStateError(fmt.Sprintf("decode contract metadata %s", obj.address.Hex()), err)
				return nil
			}
			obj.contractMeta = &sc
			// Loading metadata changes the derived storage-key layout.
			obj.invalidateStorageKeyLayout()
		}
	}
	return obj.contractMeta
}

// GetContractMetadataBytes returns serialized contract metadata without
// unmarshalling committed data or populating the contract metadata cache.
// Dirty in-memory metadata is marshalled so the result matches GetContract.
func (s *StateDB) GetContractMetadataBytes(addr tcommon.Address) ([]byte, bool, error) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil, false, nil
	}
	if obj.contractMetaDirty {
		if len(obj.contractMetaEncoded) > 0 {
			var meta contractpb.SmartContract
			if err := statecodec.Unmarshal(obj.contractMetaEncoded, &meta); err != nil {
				return nil, true, err
			}
			data, err := proto.Marshal(&meta)
			return data, true, err
		}
		if obj.contractMeta == nil {
			return nil, false, nil
		}
		data, err := proto.Marshal(obj.contractMeta)
		if err != nil {
			return nil, false, err
		}
		return data, true, nil
	}
	data, ok, err := s.getAccountKVForDecodingFromObject(obj, addr, kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil || !ok {
		return nil, ok, err
	}
	var meta contractpb.SmartContract
	if err := statecodec.Unmarshal(data, &meta); err != nil {
		return nil, true, err
	}
	data, err = proto.Marshal(&meta)
	return data, true, err
}

// SetContract stores contract metadata at addr.
func (s *StateDB) SetContract(addr tcommon.Address, contract *contractpb.SmartContract) {
	obj := s.getOrCreateAccount(addr)
	if obj == nil {
		return
	}
	// Preserve the immutable per-object checkpoint (contractMetaEncoded) before
	// staging so rollback restores the exact last typed SetContract value even
	// if a caller mutated GetContract's returned pointer in place (R10-P1-01).
	prevDirty := obj.contractMetaDirty
	var prevEncoded []byte
	if prevDirty && len(obj.contractMetaEncoded) > 0 {
		prevEncoded = bytes.Clone(obj.contractMetaEncoded)
	}
	var prevMeta *contractpb.SmartContract
	if prevDirty && len(prevEncoded) == 0 && obj.contractMeta != nil {
		prevMeta = proto.Clone(obj.contractMeta).(*contractpb.SmartContract)
	}
	var encoded []byte
	if contract != nil {
		var err error
		encoded, err = statecodec.Marshal(contract)
		if err != nil {
			s.recordStateError("marshal contract metadata", err)
			return
		}
	}
	if err := s.stageContractMetadataJournal(obj, kvdomains.ContractMetadata, contractMetaKVKey, encoded, contract == nil, prevDirty, prevEncoded, prevMeta); err != nil {
		s.recordStateError("stage contract metadata", err)
		return
	}
	s.journal.append(contractMetaChange{
		address:       addr,
		prevMeta:      prevMeta,
		prevMetaBytes: prevEncoded,
		prevDirty:     prevDirty,
	})
	obj.contractMeta = nil
	obj.contractMetaEncoded = nil
	if contract != nil {
		// Later caller mutations must not change Commit's value or rollback
		// checkpoints after history has already captured this setter's bytes.
		obj.contractMeta = proto.Clone(contract).(*contractpb.SmartContract)
		obj.contractMetaEncoded = bytes.Clone(encoded)
	}
	obj.contractMetaDirty = true
	s.markContractMetaDirty(addr)
	obj.invalidateStorageKeyLayout()
	s.storageOverlayEpoch++
	delete(s.contractRuntimeCache, addr)
	obj.markDirty()
	if len(obj.dirtyStorage) > 0 {
		if err := s.reconcileDirtyStorageOnLayoutChange(obj); err != nil {
			s.needStorageOptReconcile = true
		}
	}
}

func (s *StateDB) stageContractMetadataJournal(obj *stateObject, domain kvdomains.KVDomain, key, value []byte, deleted, prevMetaDirty bool, prevMetaBytes []byte, prevMeta *contractpb.SmartContract) error {
	return s.stageContractMetadataJournalWithHistoryPrev(obj, domain, key, value, deleted, prevMetaDirty, prevMetaBytes, prevMeta, false, false, nil)
}

func (s *StateDB) stageContractMetadataJournalWithHistoryPrev(obj *stateObject, domain kvdomains.KVDomain, key, value []byte, deleted, prevMetaDirty bool, prevMetaBytes []byte, prevMeta *contractpb.SmartContract, hasHistoryPrev, historyPrevExists bool, historyPrevVal []byte) error {
	mk := s.kvCompositeKeyString(domain, key)
	previous, dirty := obj.kvDirty[mk]
	// Capture rooted bytes before the transaction flush. GetContract's mutable
	// protobuf pointer is not a reliable before-image.
	changed, err := s.stageAccountKVCommit(obj, domain, key, value, deleted)
	if err != nil || !changed {
		return err
	}
	change := kvChange{
		address:           obj.address,
		mapKey:            mk,
		hadEntry:          dirty,
		prevEntry:         previous,
		hasHistoryPrev:    hasHistoryPrev,
		historyPrevExists: historyPrevExists,
		historyPrevVal:    historyPrevVal,
	}
	if domain == kvdomains.ContractMetadata {
		metaChange := contractMetadataKVChange{
			kvChange:        change,
			prevMetaDirty:   prevMetaDirty,
			fromTypedSetter: true,
		}
		if prevMetaDirty && !dirty {
			// R10-P1-01: Use the immutable per-object typed checkpoint instead
			// of global reconciliation flags or mutable protobuf pointers. When
			// both prevMetaBytes and prevMeta are nil, revert restores explicit
			// SetContract(nil) intent cleanly.
			if len(prevMetaBytes) > 0 {
				metaChange.prevMetaBytes = bytes.Clone(prevMetaBytes)
			} else if prevMeta != nil {
				metaChange.prevMetaFallback = proto.Clone(prevMeta).(*contractpb.SmartContract)
			}
		}
		s.journal.append(metaChange)
	} else {
		// ABI is an independent cell with its own speculative post-image.
		s.journal.append(change)
	}
	invalidateAccountKVMaterialization(obj, domain)
	return nil
}

func (s *StateDB) reconcileDirtyContractMetadataForObject(obj *stateObject) error {
	if obj == nil || obj.deleted || obj.selfDestructed || !obj.contractMetaDirty {
		return nil
	}
	if _, dirty := obj.kvDirty[contractMetaCompositeKey]; dirty {
		return nil
	}
	savedEncoded := bytes.Clone(obj.contractMetaEncoded)
	var savedMeta *contractpb.SmartContract
	if len(savedEncoded) > 0 {
		var sc contractpb.SmartContract
		if err := statecodec.Unmarshal(savedEncoded, &sc); err == nil {
			savedMeta = &sc
		}
	}
	if savedMeta == nil && obj.contractMeta != nil {
		savedMeta = proto.Clone(obj.contractMeta).(*contractpb.SmartContract)
	}
	var err error
	if savedMeta == nil {
		if hasFreshAccountKVGeneration(obj) {
			return nil
		}
		err = s.stageContractMetadataJournal(obj, kvdomains.ContractMetadata, contractMetaKVKey, nil, true, true, nil, nil)
	} else {
		if len(savedEncoded) == 0 {
			savedEncoded, err = statecodec.Marshal(savedMeta)
			if err != nil {
				return err
			}
		}
		err = s.stageContractMetadataJournal(obj, kvdomains.ContractMetadata, contractMetaKVKey, savedEncoded, false, true, savedEncoded, savedMeta)
	}
	if err != nil {
		return err
	}
	// R9-P2-02 / R10-P1-01: Reassert typed contractMeta intent (including
	// immutable bytes or explicit nil for deferred ABI deletion in
	// stageFinalContractABIHistory and Commit) after physical KV staging
	// invalidates cached materializations.
	obj.contractMeta = savedMeta
	obj.contractMetaEncoded = savedEncoded
	obj.contractMetaDirty = true
	s.markContractMetaDirty(obj.address)
	return nil
}

func (s *StateDB) reconcileDirtyContractMetadata() error {
	if s == nil || len(s.dirtyContractMeta) == 0 {
		return nil
	}
	addrs := make([]tcommon.Address, 0, len(s.dirtyContractMeta))
	for addr := range s.dirtyContractMeta {
		obj := s.stateObjects[addr]
		if obj == nil || obj.deleted || obj.selfDestructed || !obj.contractMetaDirty {
			continue
		}
		if _, dirty := obj.kvDirty[contractMetaCompositeKey]; dirty {
			continue
		}
		if obj.contractMeta == nil && hasFreshAccountKVGeneration(obj) {
			continue
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) > 1 {
		slices.SortFunc(addrs, func(a, b tcommon.Address) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	for _, addr := range addrs {
		obj := s.stateObjects[addr]
		if err := s.reconcileDirtyContractMetadataForObject(obj); err != nil {
			s.recordStateError(fmt.Sprintf("reconcile contract metadata %s", addr.Hex()), err)
			return err
		}
	}
	return nil
}

func (s *StateDB) journalHasKVChangeSince(mark int, addr tcommon.Address, mapKey string) bool {
	if mark < 0 {
		mark = 0
	}
	for i := mark; i < s.journal.length(); i++ {
		switch ch := s.journal.entries[i].(type) {
		case kvChange:
			if ch.address == addr && ch.mapKey == mapKey {
				return true
			}
		case *kvChange:
			if ch != nil && ch.address == addr && ch.mapKey == mapKey {
				return true
			}
		}
	}
	return false
}

func (s *StateDB) stageFinalContractABIHistory() error {
	return s.stageFinalContractABIHistoryFromMark(s.changeSet.journalMark, nil)
}

func (s *StateDB) stageFinalContractABIHistoryFromMark(mark int, ov *domainChangeCollectedOverlay) error {
	// Preserve the existing deferred ABI cleanup: nil followed by non-nil
	// metadata must leave ABI untouched. Only block-final nil deletes it.
	if len(s.dirtyContractMeta) == 0 {
		return nil
	}
	// R11-P3-03: Sort eligible addresses deterministically before appending
	// ABI history journal entries (matching reconcileDirtyContractMetadata).
	addrs := make([]tcommon.Address, 0, len(s.dirtyContractMeta))
	var durableABIPrev map[tcommon.Address][]byte
	for addr := range s.dirtyContractMeta {
		obj := s.stateObjects[addr]
		if obj == nil || obj.deleted || obj.selfDestructed || !obj.contractMetaDirty || obj.contractMeta != nil {
			continue
		}
		// R22-P2-03 / R23-P2-03 / R24-P2-03 / R25-P2-02: Only skip an already-
		// dirty ABI tombstone when:
		// 1) published/flushed baseline already records ABI absent, OR
		// 2) the deletion is already in the current interval [mark, len), OR
		// 3) no published/flushed ABI exists and either no durable ABI exists
		//    (zero-net insert+delete retry) or an earlier interval in this
		//    capture already staged the ABI kvChange.
		// When a durable-only ABI exists under an inherited dirty tombstone
		// (Copy() after unflushed ABI deletion), preserve the durable bytes as
		// a history-only before-image override while keeping prevEntry intact
		// for snapshot revert.
		if cur, dirty := obj.kvDirty[contractABICompositeKey]; dirty && cur.deleted {
			fk := flushedPhysicalKVKey{
				addr:   addr,
				gen:    obj.accountKVGeneration,
				domain: kvdomains.ContractABI,
				key:    string(contractABIKVKey),
			}
			if flushed, hasFlushed := s.effectiveFlushedPhysicalKV(ov, fk); hasFlushed {
				if !flushed.curExists || s.journalHasKVChangeSince(mark, addr, contractABICompositeKey) {
					continue
				}
			} else {
				if s.journalHasKVChangeSince(mark, addr, contractABICompositeKey) {
					continue
				}
				if hasFreshAccountKVGeneration(obj) {
					continue
				}
				raw, durableOK, err := s.readAccountKVLatestBorrowed(addr, obj.accountKVGeneration, kvdomains.ContractABI, contractABIKVKey, false)
				if err != nil {
					return err
				}
				if !durableOK {
					continue
				}
				if s.changeSet.flushedJournalMark > 0 && s.journalHasKVChangeSince(0, addr, contractABICompositeKey) {
					continue
				}
				if durableABIPrev == nil {
					durableABIPrev = make(map[tcommon.Address][]byte, 1)
				}
				durableABIPrev[addr] = bytes.Clone(raw)
			}
		}
		if hasFreshAccountKVGeneration(obj) {
			if _, dirty := obj.kvDirty[contractABICompositeKey]; !dirty {
				recordFreshAccountKVPreimageReadAvoided()
				continue
			}
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) > 1 {
		slices.SortFunc(addrs, func(a, b tcommon.Address) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	for _, addr := range addrs {
		obj := s.stateObjects[addr]
		prevABI, hasHistPrev := durableABIPrev[addr]
		if err := s.stageContractMetadataJournalWithHistoryPrev(obj, kvdomains.ContractABI, contractABIKVKey, nil, true, obj.contractMetaDirty, nil, nil, hasHistPrev, hasHistPrev, prevABI); err != nil {
			return err
		}
	}
	return nil
}

// ReadContractState loads the per-contract dynamic-energy runtime state.
// java-tron's ContractStateStore is not deleted by SELFDESTRUCT, so when a
// contract is recreated via CREATE2 (bumping accountKVGeneration) without yet
// having a ContractRuntimeState row in the new generation, fall back to the
// most recent prior generation.
func (s *StateDB) ReadContractState(addr tcommon.Address) *types.ContractState {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	data, ok, err := s.getAccountKVForDecoding(addr, kvdomains.ContractRuntimeState, contractStateKVKey)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read contract runtime state %s", addr.Hex()), err)
		return nil
	}
	if !ok && obj.accountKVGeneration > 0 {
		for gen := obj.accountKVGeneration; gen > 0; gen-- {
			prevData, prevOK, prevErr := s.readAccountKVLatest(addr, gen-1, kvdomains.ContractRuntimeState, contractStateKVKey)
			if prevErr != nil {
				s.recordStateError(fmt.Sprintf("read prior contract runtime state %s gen %d", addr.Hex(), gen-1), prevErr)
				return nil
			}
			if prevOK {
				data = prevData
				ok = true
				break
			}
		}
	}
	if !ok {
		return nil
	}
	if len(data) == 0 {
		s.recordStateError(fmt.Sprintf("decode contract runtime state %s", addr.Hex()), errors.New("empty value"))
		return nil
	}
	pb, err := statecodec.UnmarshalContractState(data)
	if err != nil {
		s.recordStateError(fmt.Sprintf("decode contract runtime state %s", addr.Hex()), err)
		return nil
	}
	return types.NewContractStateFromPB(pb)
}

// WriteContractState stores the per-contract dynamic-energy runtime state.
func (s *StateDB) WriteContractState(addr tcommon.Address, cs *types.ContractState) error {
	if cs == nil {
		return nil
	}
	data, err := statecodec.MarshalContractState(cs.Proto())
	if err != nil {
		return err
	}
	return s.SetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey, data)
}

// ReadContractABI loads the dedicated ABI store entry for a contract.
func (s *StateDB) ReadContractABI(addr tcommon.Address) *contractpb.SmartContract_ABI {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return nil
	}
	data, ok, err := s.getAccountKVForDecoding(addr, kvdomains.ContractABI, contractABIKVKey)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read contract ABI %s", addr.Hex()), err)
		return nil
	}
	if !ok {
		return nil
	}
	if len(data) == 0 {
		s.recordStateError(fmt.Sprintf("decode contract ABI %s", addr.Hex()), errors.New("empty value"))
		return nil
	}
	var abi contractpb.SmartContract_ABI
	if err := statecodec.Unmarshal(data, &abi); err != nil {
		s.recordStateError(fmt.Sprintf("decode contract ABI %s", addr.Hex()), err)
		return nil
	}
	return &abi
}

// WriteContractABI stores a dedicated ABI entry for a contract.
func (s *StateDB) WriteContractABI(addr tcommon.Address, abi *contractpb.SmartContract_ABI) error {
	if abi == nil {
		return s.DeleteAccountKV(addr, kvdomains.ContractABI, contractABIKVKey)
	}
	data, err := statecodec.Marshal(abi)
	if err != nil {
		return err
	}
	return s.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, data)
}

// IsContract returns whether the address has contract metadata.
func (s *StateDB) IsContract(addr tcommon.Address) bool {
	_, hasMetadata := s.ContractRuntime(addr)
	return hasMetadata
}

// Exist returns whether an account exists (non-nil and not deleted).
func (s *StateDB) Exist(addr tcommon.Address) bool {
	return s.AccountExists(addr)
}

// Empty returns whether an account is empty (no balance, no code).
func (s *StateDB) Empty(addr tcommon.Address) bool {
	if !s.AccountExists(addr) {
		return true
	}
	return s.GetBalance(addr) == 0 && len(s.GetCode(addr)) == 0
}

// SelfDestruct marks an account as self-destructed.
func (s *StateDB) SelfDestruct(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.journalDeletedAccountGeneration(obj); err != nil {
		s.recordStateError("capture self-destruct generation history", err)
		return
	}
	prevCode := append([]byte(nil), s.GetCode(addr)...)
	var prevMeta *contractpb.SmartContract
	if meta := s.GetContract(addr); meta != nil {
		prevMeta = proto.Clone(meta).(*contractpb.SmartContract)
	}
	prevObjDirty := obj.dirty
	prevCodeDirty := obj.codeDirty
	prevDirty := obj.contractMetaDirty
	var prevMetaBytes []byte
	if prevDirty && len(obj.contractMetaEncoded) > 0 {
		prevMetaBytes = bytes.Clone(obj.contractMetaEncoded)
	}
	s.evictWitnessForMutation(addr)
	s.journalDeleteAccount(addr, obj)
	s.journal.append(codeChange{
		address:       addr,
		prevCode:      prevCode,
		prevHash:      obj.codeHash,
		hasPrevDirty:  true,
		prevDirty:     prevObjDirty,
		prevCodeDirty: prevCodeDirty,
		fromDelete:    true,
	})
	s.journal.append(contractMetaChange{
		address:       addr,
		prevMeta:      prevMeta,
		prevMetaBytes: prevMetaBytes,
		prevDirty:     prevDirty,
	})
	s.journal.append(selfDestructChange{
		address: addr,
		prev:    obj.selfDestructed,
	})
	obj.markSelfDestructed()
	delete(s.contractRuntimeCache, addr)
	s.invalidateDefaultPermissionMissCache(addr)
	if addr == tcommon.SystemAccountAddress {
		s.shieldedBest = shieldedBestCache{}
		s.clearAssetReadCaches()
		s.systemRewardCycleDataDirty = true
		if s.oldRewardVICache != nil {
			s.oldRewardVICache.Reset()
		}
	}
	// FinalizeTransaction deletes self-destructed accounts at the boundary;
	// record the address so the boundary scan can skip untouched objects.
	s.txFinalizeDirty[addr] = struct{}{}
}

// DeleteAccount removes an account from flat account latest on commit.
func (s *StateDB) DeleteAccount(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.journalDeletedAccountGeneration(obj); err != nil {
		s.recordStateError("capture deleted account generation history", err)
		return
	}
	s.balanceTrace.record(addr, -obj.account.Balance(), true)
	prevCode := append([]byte(nil), s.GetCode(addr)...)
	var prevMeta *contractpb.SmartContract
	if meta := s.GetContract(addr); meta != nil {
		prevMeta = proto.Clone(meta).(*contractpb.SmartContract)
	}
	prevObjDirty := obj.dirty
	prevCodeDirty := obj.codeDirty
	prevDirty := obj.contractMetaDirty
	var prevMetaBytes []byte
	if prevDirty && len(obj.contractMetaEncoded) > 0 {
		prevMetaBytes = bytes.Clone(obj.contractMetaEncoded)
	}
	s.evictWitnessForMutation(addr)
	s.journalDeleteAccount(addr, obj)
	s.journal.append(codeChange{
		address:       addr,
		prevCode:      prevCode,
		prevHash:      obj.codeHash,
		hasPrevDirty:  true,
		prevDirty:     prevObjDirty,
		prevCodeDirty: prevCodeDirty,
		fromDelete:    true,
	})
	s.journal.append(contractMetaChange{
		address:       addr,
		prevMeta:      prevMeta,
		prevMetaBytes: prevMetaBytes,
		prevDirty:     prevDirty,
	})
	obj.code = nil
	obj.codeHash = tcommon.Hash{}
	obj.codeDirty = true
	obj.codeReadOnly = nil
	obj.codeReadOnlyHash = tcommon.Hash{}
	obj.contractMeta = nil
	obj.contractMetaEncoded = nil
	obj.contractMetaDirty = true
	obj.contractRuntime = ContractRuntimeMetadata{}
	obj.contractRuntimeLoaded = false
	obj.contractRuntimeExists = false
	obj.invalidateStorageKeyLayout()
	clearTRC10PointCache(obj)
	obj.releaseLegacyStorageRows()
	s.resetObjectStorageCacheTier(obj)
	obj.storageCacheHits = 0
	s.markContractMetaDirty(addr)
	s.storageOverlayEpoch++
	obj.deleted = true
	delete(s.contractRuntimeCache, addr)
	s.invalidateDefaultPermissionMissCache(addr)
	if addr == tcommon.SystemAccountAddress {
		s.shieldedBest = shieldedBestCache{}
		s.clearAssetReadCaches()
		s.systemRewardCycleDataDirty = true
		if s.oldRewardVICache != nil {
			s.oldRewardVICache.Reset()
		}
	}
	obj.markDirty()
}

// HasSelfDestructed returns whether the account has been self-destructed.
func (s *StateDB) HasSelfDestructed(addr tcommon.Address) bool {
	obj := s.getStateObject(addr)
	if obj == nil {
		return false
	}
	return obj.selfDestructed
}

// Copy creates an independently mutable, point-in-time copy of account,
// witness, persistent-storage, transient-storage, and version-overlay state.
//
// NOTE: the journal is NOT copied — `cp.journal` is a fresh empty journal.
// The copied values and materialization caches nevertheless describe the exact
// source state at this boundary. This is required both by read-only RPC calls
// and by the canonical-boundary serial oracle, which executes and reverts on
// the copy without being allowed to rehydrate an older shared latest row.
// DynamicProperties remains a separately-owned execution component; callers
// that execute against a copy must install dynProps.Copy() before mutation.
func (s *StateDB) isPendingOrOverlaySyntheticEvicted(addr tcommon.Address) bool {
	if s == nil || s.captureInvalidatedByRollback() {
		return false
	}
	if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview {
		if item, ok := s.changeSet.pendingSyntheticOwnerMap[addr]; ok {
			return item.remove && item.evictIfNonMaterial
		}
	}
	if ov := s.changeSet.collectedOverlay; ov != nil && len(ov.syntheticOwnersEvict) > 0 {
		_, evict := ov.syntheticOwnersEvict[addr]
		return evict
	}
	return false
}

// shouldOmitNonMaterialDisappearedWrapperForCopy reports whether obj is an
// unbound durable-absent wrapper whose synthetic owner disappeared in a
// collected overlay or pending flush and has not been rematerialized. Omitting
// it when constructing Copy / CopyBlockExecutionBase keeps copied visibility
// and fresh-account write-set validation aligned with the post-fold source
// without mutating the source state (R18-P2-02).
func (s *StateDB) shouldOmitNonMaterialDisappearedWrapperForCopy(addr tcommon.Address, obj *stateObject) bool {
	if s == nil || obj == nil ||
		obj.deleted || obj.selfDestructed ||
		!obj.blockStartLatestLoaded || obj.blockStartLatestExists {
		return false
	}
	if stateObjectHasMaterialLocalState(obj) {
		return false
	}
	return s.isPendingOrOverlaySyntheticEvicted(addr)
}

func (s *StateDB) Copy() (*StateDB, error) {
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return nil, fmt.Errorf("state copy blocked: single-pass domain change stage does not retain copyable checkpoint state")
	}
	if s.domainCaptureRevertedPastAccepted || s.changeSet.revertedPastAccepted {
		return nil, fmt.Errorf("state copy blocked: domain change capture invalidated by snapshot revert to journal mark %d below accepted mark %d; reconstruct capture before copying", s.domainCaptureRevertedToMark, s.domainCaptureRevertedAcceptedMark)
	}
	if s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending {
		return nil, fmt.Errorf("state copy blocked: reconstructed domain change capture still has un-flushed surviving prefix starting at journal mark %d", s.domainCaptureReconstructStartMark)
	}
	if s.domainCaptureHasUnpublishedStage && s.domainCaptureUnpublishedStageEpoch != s.captureEpoch {
		return nil, fmt.Errorf("state copy blocked: abandoned unpublished stage starting at journal mark %d must be reconstructed before copying", s.domainCaptureUnpublishedStageStartMark)
	}
	// CommitScope can retain several committed-but-not-yet-flushed latest-domain
	// batches. A read-only copy must share those read views; falling back to the
	// physical index would silently execute against an older head. Copy callers
	// run while the parent execution view is stable, and all mutations below stay
	// in copy-owned state objects and journals.
	cp := s.newCopyBase(len(s.stateObjects))
	for addr, obj := range s.stateObjects {
		if s.shouldOmitNonMaterialDisappearedWrapperForCopy(addr, obj) {
			continue
		}
		s.copyStateObjectInto(cp, addr, obj, true)
	}
	return cp, nil
}

// CopyBlockExecutionBase creates an independent execution view while omitting
// clean objects from the source's bounded cross-block account cache. Clean
// state is already authoritative in the shared latest-domain/blockbuffer read
// views and is hydrated lazily if the copy actually touches it. Only
// uncommitted dirty objects need an eager private copy.
func (s *StateDB) CopyBlockExecutionBase() (*StateDB, error) {
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return nil, fmt.Errorf("state execution copy blocked: single-pass domain change stage does not retain copyable checkpoint state")
	}
	if s.domainCaptureRevertedPastAccepted || s.changeSet.revertedPastAccepted {
		return nil, fmt.Errorf("state execution copy blocked: domain change capture invalidated by snapshot revert to journal mark %d below accepted mark %d; reconstruct capture before copying", s.domainCaptureRevertedToMark, s.domainCaptureRevertedAcceptedMark)
	}
	if s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending {
		return nil, fmt.Errorf("state execution copy blocked: reconstructed domain change capture still has un-flushed surviving prefix starting at journal mark %d", s.domainCaptureReconstructStartMark)
	}
	if s.domainCaptureHasUnpublishedStage && s.domainCaptureUnpublishedStageEpoch != s.captureEpoch {
		return nil, fmt.Errorf("state execution copy blocked: abandoned unpublished stage starting at journal mark %d must be reconstructed before copying", s.domainCaptureUnpublishedStageStartMark)
	}
	cp := s.newCopyBase(len(s.dirtyObjects))
	copied := 0
	for addr := range s.dirtyObjects {
		obj := s.stateObjects[addr]
		if obj == nil || !obj.dirty {
			continue
		}
		if s.shouldOmitNonMaterialDisappearedWrapperForCopy(addr, obj) {
			continue
		}
		// Clean storage cache entries are already authoritative in the stable
		// latest view shared by the execution copy. Preserve only slots changed
		// by this uncommitted block; untouched slots can hydrate lazily without
		// cloning an account's accumulated cross-block read cache.
		s.copyStateObjectInto(cp, addr, obj, false)
		copied++
	}
	// Contract code is immutable, but it is not guaranteed to remain available
	// from the same hot reader for the full lifetime of the cross-block account
	// cache (for example after its content-addressed row moves to cold history).
	// The canonical StateDB can still execute from obj.code in that interval.
	// Preserve the same cached code in speculative block-start views so a clean
	// contract can never degrade into a successful empty-code call merely because
	// execution copies otherwise omit clean objects.
	cachedCode := 0
	for addr, obj := range s.stateObjects {
		if obj == nil || obj.dirty || obj.deleted || (len(obj.code) == 0 && len(obj.codeReadOnly) == 0) {
			continue
		}
		if _, exists := cp.stateObjects[addr]; exists {
			continue
		}
		copiedCode, err := s.copyCachedCodeStateObjectInto(cp, addr, obj)
		if err != nil {
			return nil, fmt.Errorf("copy cached contract code %s: %w", addr.Hex(), err)
		}
		if !copiedCode {
			continue
		}
		copied++
		cachedCode++
	}
	source := len(s.stateObjects)
	stateExecutionCopySourceCounter.Inc(int64(source))
	stateExecutionCopyDirtyCounter.Inc(int64(copied - cachedCode))
	stateExecutionCopyCachedCodeCounter.Inc(int64(cachedCode))
	stateExecutionCopyOmittedCounter.Inc(int64(source - copied))
	return cp, nil
}

func cloneKVEntryForCopy(e kvEntry) kvEntry {
	e.val = bytes.Clone(e.val)
	e.wrapped = bytes.Clone(e.wrapped)
	e.prev = bytes.Clone(e.prev)
	return e
}

func cloneStalePublishedFastForCopy(src map[uint64]map[kvWriterFastKey]stalePublishedWriterInfo) map[uint64]map[kvWriterFastKey]stalePublishedWriterInfo {
	if len(src) == 0 {
		return nil
	}
	out := make(map[uint64]map[kvWriterFastKey]stalePublishedWriterInfo, len(src))
	for blockNum, perBlock := range src {
		if len(perBlock) == 0 {
			continue
		}
		cpBlock := make(map[kvWriterFastKey]stalePublishedWriterInfo, len(perBlock))
		for k, info := range perBlock {
			// R26-P2-03: Never transfer stage-specific retry authorization across Copy().
			info.retryStageEpoch = 0
			cpBlock[k] = info
		}
		out[blockNum] = cpBlock
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cloneStalePublishedFallbackForCopy(src map[uint64][]stalePublishedWriterInfo) map[uint64][]stalePublishedWriterInfo {
	if len(src) == 0 {
		return nil
	}
	out := make(map[uint64][]stalePublishedWriterInfo, len(src))
	for blockNum, list := range src {
		if len(list) == 0 {
			continue
		}
		cpList := make([]stalePublishedWriterInfo, len(list))
		for i, info := range list {
			info.retryStageEpoch = 0
			cpList[i] = info
		}
		out[blockNum] = cpList
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *StateDB) cloneKVChangeForHistoryCopy(e kvChange, probeDirtyPrev bool) kvChange {
	out := kvChange{
		address:           e.address,
		mapKey:            e.mapKey,
		hadEntry:          e.hadEntry,
		prevEntry:         cloneKVEntryForCopy(e.prevEntry),
		hasHistoryPrev:    e.hasHistoryPrev,
		historyPrevExists: e.historyPrevExists,
		historyPrevVal:    bytes.Clone(e.historyPrevVal),
	}
	// Snapshot the durable before-image recorded on obj.kvDirty when !hadEntry.
	if probeDirtyPrev && !out.hasHistoryPrev && !out.hadEntry && s != nil {
		if obj := s.stateObjects[out.address]; obj != nil {
			if cur, ok := obj.kvDirty[out.mapKey]; ok && cur.prevLoaded {
				out.hasHistoryPrev = true
				out.historyPrevExists = cur.prevExists
				out.historyPrevVal = bytes.Clone(cur.prev)
			}
		}
	}
	return out
}

func (s *StateDB) cloneJournalChangeForHistoryCopy(entry journalChange, probeDirtyPrev bool) (cloned journalChange, keep bool, unreplayable bool) {
	switch e := entry.(type) {
	case accountChange:
		return accountChange{
			address:                e.address,
			prevLatest:             bytes.Clone(e.prevLatest),
			prevDeleted:            e.prevDeleted,
			prevSyntheticCandidate: e.prevSyntheticCandidate,
		}, true, false
	case *accountChange:
		if e == nil {
			return nil, false, false
		}
		return accountChange{
			address:                e.address,
			prevLatest:             bytes.Clone(e.prevLatest),
			prevDeleted:            e.prevDeleted,
			prevSyntheticCandidate: e.prevSyntheticCandidate,
		}, true, false
	case *accountScalarChange:
		return nil, false, true
	case codeChange:
		return codeChange{
			address:                e.address,
			prevLatest:             bytes.Clone(e.prevLatest),
			prevSyntheticCandidate: e.prevSyntheticCandidate,
		}, true, false
	case kvChange:
		return s.cloneKVChangeForHistoryCopy(e, probeDirtyPrev), true, false
	case *kvChange:
		if e == nil {
			return nil, false, false
		}
		return s.cloneKVChangeForHistoryCopy(*e, probeDirtyPrev), true, false
	case contractMetadataKVChange:
		return contractMetadataKVChange{
			kvChange: s.cloneKVChangeForHistoryCopy(e.kvChange, probeDirtyPrev),
		}, true, false
	case contractMetaChange:
		return contractMetaChange{address: e.address}, true, false
	case storageOverlayClearChange:
		cp := storageOverlayClearChange{
			address:                e.address,
			key:                    e.key,
			rowKey:                 e.rowKey,
			prevOrigin:             e.prevOrigin,
			prevSlot:               e.prevSlot,
			hadSlot:                e.hadSlot,
			prevLogical:            e.prevLogical,
			hadLogical:             e.hadLogical,
			clearedAtFinalizeEpoch: e.clearedAtFinalizeEpoch,
		}
		if e.prevOrigin.physical != nil {
			phys := *e.prevOrigin.physical
			phys.value = bytes.Clone(phys.value)
			cp.prevOrigin.physical = &phys
		}
		return cp, true, false
	case *storageChange:
		if e == nil {
			return nil, false, false
		}
		return &storageChange{
			address:         e.address,
			key:             e.key,
			prev:            e.prev,
			prevExists:      e.prevExists,
			prevDirty:       e.prevDirty,
			prevRaw:         bytes.Clone(e.prevRaw),
			prevRawExists:   e.prevRawExists,
			hasPrevRaw:      e.hasPrevRaw,
			rowKey:          e.rowKey,
			hasRowKey:       e.hasRowKey,
			needDurablePrev: e.needDurablePrev,
		}, true, false
	case kvResetChange:
		return kvResetChange{
			address:              e.address,
			prevGeneration:       e.prevGeneration,
			prevGenerationExists: e.prevGenerationExists,
			historyPrevGen:       e.historyPrevGen,
			historyPrevGenExists: e.historyPrevGenExists,
			hasHistoryPrevGen:    e.hasHistoryPrevGen,
		}, true, false
	case kvGenerationHistoryChange:
		return kvGenerationHistoryChange{
			address:    e.address,
			previous:   e.previous,
			prevExists: e.prevExists,
		}, true, false
	default:
		return nil, false, false
	}
}

func (s *StateDB) snapshotCopiedUnpublishedHistory() ([]journalChange, []accountFinalDomainTouch, []kvFinalDomainTouch, bool) {
	if s == nil {
		return nil, nil, nil, false
	}
	unreplayable := s.copiedUnpublishedUnreplayable
	if !s.mustRecordReplayableTemporalHistory() {
		if s.hasDisabledCaptureUnreplayableMark {
			unreplayable = true
		}
		return nil, nil, nil, unreplayable
	}
	pubMark := 0
	if s.domainPublishCheckpoint.valid {
		pubMark = s.domainPublishCheckpoint.publishedMark
	} else if s.changeSet.enabled && !s.changeSet.captureAtCommit {
		pubMark = s.changeSet.flushedJournalMark
	}
	if !s.domainCaptureHasUnpublishedStage && s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview && s.changeSet.pendingCollectEnd > pubMark {
		pubMark = s.changeSet.pendingCollectEnd
	}
	if s.domainCaptureHasUnpublishedStage && s.domainCaptureUnpublishedStageStartMark < pubMark {
		pubMark = s.domainCaptureUnpublishedStageStartMark
	}
	if s.domainCaptureReconstructPending && s.domainCaptureReconstructStartMark < pubMark {
		pubMark = s.domainCaptureReconstructStartMark
	}
	if s.domainCaptureRevertedPastAccepted && s.domainCaptureRevertedToMark < pubMark {
		pubMark = s.domainCaptureRevertedToMark
	}
	if pubMark < 0 {
		pubMark = 0
	}
	if pubMark > s.journal.length() {
		pubMark = s.journal.length()
	}
	if s.hasDisabledCaptureUnreplayableMark && pubMark <= s.disabledCaptureUnreplayableMark {
		unreplayable = true
	}

	parentJournalCount := s.journal.length() - pubMark
	priorJournalCount := len(s.domainStageRetainedCopiedUnpublishedJournal) + len(s.copiedUnpublishedJournal)
	priorAccCount := len(s.domainStageRetainedCopiedUnpublishedAccounts) + len(s.copiedUnpublishedNoJournalAccounts)
	priorKVCount := len(s.domainStageRetainedCopiedUnpublishedKVs) + len(s.copiedUnpublishedNoJournalKVs)
	localAccCount := len(s.domainStageRetainedNoJournalAccounts) + len(s.domainChangeNoJournalAccounts)
	localKVCount := len(s.domainStageRetainedNoJournalKVs) + len(s.domainChangeNoJournalKVs)
	if parentJournalCount == 0 && priorJournalCount == 0 && priorAccCount == 0 && priorKVCount == 0 && localAccCount == 0 && localKVCount == 0 {
		return nil, nil, nil, unreplayable
	}

	var outJournal []journalChange
	if priorJournalCount+parentJournalCount > 0 {
		outJournal = make([]journalChange, 0, priorJournalCount+parentJournalCount)
	}
	var outAccs []accountFinalDomainTouch
	if priorAccCount+localAccCount > 0 {
		outAccs = make([]accountFinalDomainTouch, 0, priorAccCount+localAccCount)
	}
	var outKVs []kvFinalDomainTouch
	if priorKVCount+localKVCount > 0 {
		outKVs = make([]kvFinalDomainTouch, 0, priorKVCount+localKVCount)
	}

	// Phase 1: Preserve any prior copied-unpublished stage-retained then active entries.
	retainedPriorLen := len(s.domainStageRetainedCopiedUnpublishedJournal)
	for _, entry := range s.domainStageRetainedCopiedUnpublishedJournal {
		if cloned, keep, bad := s.cloneJournalChangeForHistoryCopy(entry, false); bad {
			unreplayable = true
		} else if keep {
			outJournal = append(outJournal, cloned)
		}
	}
	for _, a := range s.domainStageRetainedCopiedUnpublishedAccounts {
		a.prevLatest = bytes.Clone(a.prevLatest)
		outAccs = append(outAccs, a)
	}
	for _, k := range s.domainStageRetainedCopiedUnpublishedKVs {
		k.change = s.cloneKVChangeForHistoryCopy(k.change, false)
		outKVs = append(outKVs, k)
	}
	for _, entry := range s.copiedUnpublishedJournal {
		if cloned, keep, bad := s.cloneJournalChangeForHistoryCopy(entry, false); bad {
			unreplayable = true
		} else if keep {
			outJournal = append(outJournal, cloned)
		}
	}
	for _, a := range s.copiedUnpublishedNoJournalAccounts {
		a.journalPos += retainedPriorLen
		a.prevLatest = bytes.Clone(a.prevLatest)
		outAccs = append(outAccs, a)
	}
	for _, k := range s.copiedUnpublishedNoJournalKVs {
		k.journalPos += retainedPriorLen
		k.change = s.cloneKVChangeForHistoryCopy(k.change, false)
		outKVs = append(outKVs, k)
	}

	// Phase 2: Clone parent's unpublished journal suffix [pubMark:] and remap
	// local retained+active no-journal touches to exact interleaved positions.
	baseLen := len(outJournal)
	var posMap []int
	if parentJournalCount > 0 {
		posMap = make([]int, parentJournalCount+1)
		for i := 0; i < parentJournalCount; i++ {
			posMap[i] = len(outJournal)
			if cloned, keep, bad := s.cloneJournalChangeForHistoryCopy(s.journal.entries[pubMark+i], true); bad {
				unreplayable = true
			} else if keep {
				outJournal = append(outJournal, cloned)
			}
		}
		posMap[parentJournalCount] = len(outJournal)
	}
	remapPos := func(oldPos int) int {
		if oldPos <= pubMark || len(posMap) == 0 {
			return baseLen
		}
		off := oldPos - pubMark
		if off >= len(posMap) {
			return len(outJournal)
		}
		return posMap[off]
	}
	appendAcc := func(src []accountFinalDomainTouch) {
		for _, a := range src {
			a.journalPos = remapPos(a.journalPos)
			a.prevLatest = bytes.Clone(a.prevLatest)
			outAccs = append(outAccs, a)
		}
	}
	appendAcc(s.domainStageRetainedNoJournalAccounts)
	appendAcc(s.domainChangeNoJournalAccounts)

	appendKV := func(src []kvFinalDomainTouch) {
		for _, k := range src {
			k.journalPos = remapPos(k.journalPos)
			k.change = s.cloneKVChangeForHistoryCopy(k.change, true)
			outKVs = append(outKVs, k)
		}
	}
	appendKV(s.domainStageRetainedNoJournalKVs)
	appendKV(s.domainChangeNoJournalKVs)

	if len(outAccs) > 1 {
		for i := 1; i < len(outAccs); i++ {
			if outAccs[i].journalPos < outAccs[i-1].journalPos {
				slices.SortStableFunc(outAccs, func(a, b accountFinalDomainTouch) int {
					if a.journalPos < b.journalPos {
						return -1
					}
					if a.journalPos > b.journalPos {
						return 1
					}
					return 0
				})
				break
			}
		}
	}
	if len(outKVs) > 1 {
		for i := 1; i < len(outKVs); i++ {
			if outKVs[i].journalPos < outKVs[i-1].journalPos {
				slices.SortStableFunc(outKVs, func(a, b kvFinalDomainTouch) int {
					if a.journalPos < b.journalPos {
						return -1
					}
					if a.journalPos > b.journalPos {
						return 1
					}
					return 0
				})
				break
			}
		}
	}
	if len(outJournal) == 0 {
		outJournal = nil
	}
	if len(outAccs) == 0 {
		outAccs = nil
	}
	if len(outKVs) == 0 {
		outKVs = nil
	}
	return outJournal, outAccs, outKVs, unreplayable
}

func (s *StateDB) newCopyBase(accountHint int) *StateDB {
	witnesses := make(map[tcommon.Address]*types.Witness, len(s.witnesses))
	for addr, witness := range s.witnesses {
		if witness != nil {
			witnesses[addr] = witness.Copy()
		}
	}
	dirtyWitnesses := make(map[tcommon.Address]struct{}, len(s.dirtyWitnesses))
	for addr := range s.dirtyWitnesses {
		dirtyWitnesses[addr] = struct{}{}
	}
	txFinalizeDirty := make(map[tcommon.Address]struct{}, len(s.txFinalizeDirty))
	for addr := range s.txFinalizeDirty {
		txFinalizeDirty[addr] = struct{}{}
	}
	copiedPub, snapshotWork := s.snapshotCopiedPublishedState()
	copiedUnpubJournal, copiedUnpubAccs, copiedUnpubKVs, copiedUnpubBad := s.snapshotCopiedUnpublishedHistory()
	borrowedAtomic := s.borrowedAtomicBuffer || s.activeAtomicScope != nil
	borrowedCommits := s.borrowedAtomicCommits
	if !s.borrowedAtomicBuffer && s.activeAtomicScope != nil {
		borrowedCommits = s.activeAtomicScope.commits
	}
	copiedUnflushedAtomic := s.hasUnflushedAtomicScopeHeritage() ||
		(s.activeAtomicScope != nil && (s.activeAtomicScope.atomicPending || s.activeAtomicScope.atomicUnflushed))
	cp := &StateDB{
		db:           s.db,
		dbErr:        s.dbErr,
		stateObjects: make(map[tcommon.Address]*stateObject, accountHint),
		// Witness updates are cached outside stateObjects and are flushed only
		// after transaction execution. Copies must therefore retain the exact
		// in-memory witness view instead of rehydrating an older durable capsule.
		witnesses:             witnesses,
		dirtyWitnesses:        dirtyWitnesses,
		standbyWitnessVersion: s.standbyWitnessVersion,
		// A copy may be taken after SetState/SELFDESTRUCT but before the
		// transaction boundary. Preserve the address set so zero-row existence
		// and account deletion semantics remain identical on the copy.
		txFinalizeDirty:                      txFinalizeDirty,
		txZeroStorageSlots:                   slices.Clone(s.txZeroStorageSlots),
		needStorageOptReconcile:              s.needStorageOptReconcile,
		needContractMetaReconcile:            s.needContractMetaReconcile,
		dirtyObjects:                         make(map[tcommon.Address]struct{}, accountHint),
		systemRewardCycleDataDirty:           s.systemRewardCycleDataDirty,
		journal:                              newJournal(),
		transientStorage:                     maps.Clone(s.transientStorage),
		selfDestructMarks:                    maps.Clone(s.selfDestructMarks),
		newContractMarks:                     maps.Clone(s.newContractMarks),
		explicitBlackholeAddr:                s.explicitBlackholeAddr,
		hasExplicitBlackholeAddr:             s.hasExplicitBlackholeAddr,
		dynProps:                             s.dynProps,
		originRoot:                           s.originRoot,
		accountKVIndexStore:                  s.accountKVIndexStore,
		accountKVLatestReader:                s.accountKVLatestReader,
		accountKVLatestIterator:              s.accountKVLatestIterator,
		flatLatestReader:                     s.flatLatestReader,
		codeStore:                            s.codeStore,
		codeColdHistory:                      s.codeColdHistory,
		codeColdTxNum:                        s.codeColdTxNum,
		shortLivedReadView:                   s.shortLivedReadView,
		copiedPublished:                      copiedPub,
		copiedPublishedSnapshotWork:          snapshotWork,
		domainCaptureStaleFast:               cloneStalePublishedFastForCopy(s.domainCaptureStaleFast),
		domainCaptureStaleFallback:           cloneStalePublishedFallbackForCopy(s.domainCaptureStaleFallback),
		copiedUnpublishedJournal:             copiedUnpubJournal,
		copiedUnpublishedNoJournalAccounts:   copiedUnpubAccs,
		copiedUnpublishedNoJournalKVs:        copiedUnpubKVs,
		copiedUnpublishedUnreplayable:        copiedUnpubBad,
		copiedFromTemporalCapture:            s.copiedFromTemporalCapture || s.mustRecordReplayableTemporalHistory(),
		copiedHasUnpublishedStage:            s.copiedHasUnpublishedStage || s.domainCaptureHasUnpublishedStage,
		borrowedAtomicBuffer:                 borrowedAtomic,
		borrowedAtomicCommits:                borrowedCommits,
		copiedFromUnflushedAtomicScope:       copiedUnflushedAtomic,
		disabledCaptureUnreplayableNoJournal: s.disabledCaptureUnreplayableNoJournal,
	}
	// Clone commitScopeLatestReader per copy so concurrent shadow/speculative
	// workers never race on the parent StateDB's stateObjects map (via r.state
	// or r.generation) or on the non-atomic storagePendingResolved counter.
	// R28-P1-03: Also redirect cp.flatLatestReader to the copy-owned reader so
	// independent store rebinding cleanly detaches every borrowed scope reader.
	var srcCSR *commitScopeLatestReader
	if csr, ok := s.accountKVLatestReader.(*commitScopeLatestReader); ok && csr != nil {
		srcCSR = csr
		csrCopy := &commitScopeLatestReader{
			atomicScope:                 csr.atomicScope,
			writer:                      csr.writer,
			state:                       cp,
			disableStoragePendingMetric: true,
		}
		cp.accountKVLatestReader = csrCopy
		if s.accountKVLatestIterator == csr {
			cp.accountKVLatestIterator = csrCopy
		}
		if s.flatLatestReader == csr {
			cp.flatLatestReader = csrCopy
		}
	}
	if flr, ok := s.flatLatestReader.(*commitScopeLatestReader); ok && flr != nil && flr != srcCSR {
		cp.flatLatestReader = &commitScopeLatestReader{
			atomicScope:                 flr.atomicScope,
			writer:                      flr.writer,
			state:                       cp,
			disableStoragePendingMetric: true,
		}
	}
	return cp
}

// snapshotCopiedPublishedState captures the effective published KV-generation,
// live-owner incarnation, synthetic-owner, physical KV, and storage-slot
// baselines in chronological layer order (immutable copied -> flushed ->
// overlay -> non-earlier pending) in O(N + M) time so Copy /
// CopyBlockExecutionBase preserve generation identity and fresh-capture history
// without promoting reader-hydrated, speculative, or unpublished material
// objects into published ownership (R13-P1-01, R14-P1-02, R14-P2-01, R14-P2-02,
// R15-P1-01, R15-P2-01, R15-P3-02, R16-P1-01..03). Returns nil with zero
// allocations when empty.
func (s *StateDB) isLocallyDeletedOrSelfDestructed(addr tcommon.Address) bool {
	if s == nil {
		return false
	}
	obj := s.stateObjects[addr]
	return obj != nil && (obj.deleted || obj.selfDestructed)
}

func (s *StateDB) activeCopiedPublishedPrefix() copiedPublishedPrefix {
	if s == nil {
		return copiedPublishedPrefix{}
	}
	if cp := s.domainPublishCheckpoint; cp.valid && cp.hasWrittenRows {
		incomplete := cp.incompleteCopiedPrefix ||
			(s.copiedPublished != nil && s.copiedPublished.prefix.valid &&
				(!s.domainCaptureAdoptedCopiedPrefix || s.copiedPublished.prefix.incomplete))
		return copiedPublishedPrefix{
			valid:              true,
			blockNum:           cp.blockNum,
			blockHash:          cp.blockHash,
			writer:             cp.writer,
			packedBlock:        cp.packedBlock,
			packedRows:         slices.Clone(cp.packedRows),
			publishedSeq:       cp.publishedSeq,
			publishedNoJournal: cp.publishedNoJournal || s.domainCapturePublishedNoJournal,
			incomplete:         incomplete,
			beginTxNum:         cp.beginTxNum,
			endTxNum:           cp.endTxNum,
			lastTxNum:          cp.lastTxNum,
			hasLastTxNum:       cp.hasLastTxNum,
		}
	}
	if prev := s.copiedPublished; prev != nil && prev.prefix.valid {
		p := prev.prefix
		p.packedRows = slices.Clone(p.packedRows)
		if s.domainCapturePublishedNoJournal {
			p.publishedNoJournal = true
		}
		if s.domainPublishCheckpoint.valid && s.domainPublishCheckpoint.incompleteCopiedPrefix {
			p.incomplete = true
		}
		return p
	}
	return copiedPublishedPrefix{}
}

func (s *StateDB) snapshotCopiedPublishedState() (*copiedPublishedState, uint64) {
	if s == nil {
		return nil, 0
	}
	prefix := s.activeCopiedPublishedPrefix()
	// R20-P2-02(B) / R21-P2-02 / R24-P2-04 / R26-P1-02: Preserve surviving
	// genuinely published checkpoint occupancy and written prefix metadata
	// across writer-disabled intervals AND active unpublished stages without
	// importing buffered unpublished FlushOrdinal baselines.
	if (s.domainPublishCheckpoint.valid && !s.changeSet.enabled) || s.domainCaptureHasUnpublishedStage {
		var base *domainPublishedBaseline
		if s.domainPublishCheckpoint.valid {
			base = s.domainPublishCheckpoint.publishedBaseline
		}
		out, work := base.snapshotToCopiedPublishedState(s.copiedPublished, s.isLocallyDeletedOrSelfDestructed)
		if prefix.valid {
			if out == nil {
				out = &copiedPublishedState{}
			}
			out.prefix = prefix
		}
		return out, work
	}
	var work uint64
	ov := s.changeSet.collectedOverlay
	usePending := s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview
	prev := s.copiedPublished
	hasCopied := prev != nil && (len(prev.gens) > 0 || len(prev.physicalKV) > 0 || len(prev.storageSlots) > 0)
	hasFlushed := len(s.changeSet.flushedKVGenerations) > 0 || len(s.changeSet.flushedSyntheticOwners) > 0 ||
		len(s.changeSet.flushedSyntheticOwnersDel) > 0 || len(s.changeSet.flushedLiveOwners) > 0 ||
		len(s.changeSet.flushedPhysicalKV) > 0 || len(s.changeSet.flushedKVCleared) > 0 ||
		len(s.changeSet.flushedStorageSlots) > 0 || len(s.changeSet.flushedStorageSlotsDel) > 0 ||
		len(s.changeSet.flushedStorageSlotsCleared) > 0
	hasOv := ov != nil && (len(ov.kvGenerations) > 0 || len(ov.syntheticOwners) > 0 || len(ov.syntheticOwnersDel) > 0 ||
		len(ov.liveOwners) > 0 ||
		len(ov.physicalKV) > 0 || len(ov.kvCleared) > 0 ||
		len(ov.storageSlots) > 0 || len(ov.storageSlotsDel) > 0 || len(ov.storageSlotsCleared) > 0)
	hasPendingGen := usePending && len(s.changeSet.pendingFlushedGenMap) > 0
	hasPendingSynth := usePending && len(s.changeSet.pendingSyntheticOwnerMap) > 0
	hasPendingLive := usePending && len(s.changeSet.pendingLiveOwnerMap) > 0
	hasPendingKV := usePending && (len(s.changeSet.pendingFlushedPhysicalKV) > 0 || len(s.changeSet.pendingResetClears) > 0)
	hasPendingSlots := usePending && (len(s.changeSet.pendingFlushedSlots) > 0 || len(s.changeSet.pendingResetClears) > 0)
	if !hasCopied && !hasFlushed && !hasOv && !hasPendingGen && !hasPendingSynth && !hasPendingLive && !hasPendingKV && !hasPendingSlots && !prefix.valid {
		return nil, 0
	}

	out := &copiedPublishedState{}

	// Phase 1: Resolve generation, synthetic-owner, and published live-owner
	// occupancy in strict chronological layer order.
	hasGenInputs := (prev != nil && len(prev.gens) > 0) ||
		len(s.changeSet.flushedKVGenerations) > 0 || len(s.changeSet.flushedSyntheticOwners) > 0 ||
		len(s.changeSet.flushedSyntheticOwnersDel) > 0 || len(s.changeSet.flushedLiveOwners) > 0 ||
		(ov != nil && (len(ov.kvGenerations) > 0 || len(ov.syntheticOwners) > 0 || len(ov.syntheticOwnersDel) > 0 || len(ov.liveOwners) > 0)) ||
		hasPendingGen || hasPendingSynth || hasPendingLive
	if hasGenInputs {
		addrs := make(map[tcommon.Address]struct{},
			len(s.changeSet.flushedKVGenerations)+len(s.changeSet.flushedSyntheticOwners)+len(s.changeSet.flushedLiveOwners)+4)
		if prev != nil {
			for addr := range prev.gens {
				addrs[addr] = struct{}{}
				work++
			}
		}
		for addr := range s.changeSet.flushedKVGenerations {
			addrs[addr] = struct{}{}
			work++
		}
		for addr := range s.changeSet.flushedSyntheticOwners {
			addrs[addr] = struct{}{}
			work++
		}
		for addr := range s.changeSet.flushedSyntheticOwnersDel {
			addrs[addr] = struct{}{}
			work++
		}
		for addr := range s.changeSet.flushedLiveOwners {
			addrs[addr] = struct{}{}
			work++
		}
		if ov != nil {
			for addr := range ov.kvGenerations {
				addrs[addr] = struct{}{}
				work++
			}
			for addr := range ov.syntheticOwners {
				addrs[addr] = struct{}{}
				work++
			}
			for addr := range ov.syntheticOwnersDel {
				addrs[addr] = struct{}{}
				work++
			}
			for addr := range ov.liveOwners {
				addrs[addr] = struct{}{}
				work++
			}
		}
		if hasPendingGen {
			for addr := range s.changeSet.pendingFlushedGenMap {
				addrs[addr] = struct{}{}
				work++
			}
		}
		if hasPendingSynth {
			for addr := range s.changeSet.pendingSyntheticOwnerMap {
				addrs[addr] = struct{}{}
				work++
			}
		}
		if hasPendingLive {
			for addr := range s.changeSet.pendingLiveOwnerMap {
				addrs[addr] = struct{}{}
				work++
			}
		}
		if len(addrs) > 0 {
			out.gens = make(map[tcommon.Address]copiedPublishedGenInfo, len(addrs))
			for addr := range addrs {
				work++
				var (
					hasGen       bool
					gen          uint64
					hasSynthetic bool
					synthetic    flushedSyntheticOwnerState
					liveOwner    bool
					liveOwnerGen uint64
				)
				if prev != nil {
					if cg, ok := prev.gens[addr]; ok {
						if cg.hasGen {
							hasGen = true
							gen = cg.gen
						}
						if cg.hasSynthetic {
							hasSynthetic = true
							synthetic = cloneFlushedSyntheticOwnerState(cg.synthetic)
						}
						liveOwner = cg.liveOwner
						liveOwnerGen = cg.liveOwnerGen
					}
				}
				if fg, ok := s.changeSet.flushedKVGenerations[addr]; ok {
					hasGen = fg.curExists
					gen = fg.curGen
				}
				if _, del := s.changeSet.flushedSyntheticOwnersDel[addr]; del {
					hasSynthetic = false
					synthetic = flushedSyntheticOwnerState{}
				}
				if st, ok := s.changeSet.flushedSyntheticOwners[addr]; ok {
					hasSynthetic = true
					synthetic = cloneFlushedSyntheticOwnerState(st)
				}
				if lo, ok := s.changeSet.flushedLiveOwners[addr]; ok {
					liveOwner = lo.live
					liveOwnerGen = lo.gen
				}
				if ov != nil {
					if fg, ok := ov.kvGenerations[addr]; ok {
						hasGen = fg.curExists
						gen = fg.curGen
					}
					if _, del := ov.syntheticOwnersDel[addr]; del {
						hasSynthetic = false
						synthetic = flushedSyntheticOwnerState{}
					}
					if st, ok := ov.syntheticOwners[addr]; ok {
						hasSynthetic = true
						synthetic = cloneFlushedSyntheticOwnerState(st)
					}
					if lo, ok := ov.liveOwners[addr]; ok {
						liveOwner = lo.live
						liveOwnerGen = lo.gen
					}
				}
				if hasPendingGen {
					if item, ok := s.changeSet.pendingFlushedGenMap[addr]; ok {
						hasGen = item.nextExists
						gen = item.nextGen
					}
				}
				if hasPendingSynth {
					if item, ok := s.changeSet.pendingSyntheticOwnerMap[addr]; ok {
						if item.remove {
							hasSynthetic = false
							synthetic = flushedSyntheticOwnerState{}
							if item.evictIfNonMaterial {
								liveOwner = false
								liveOwnerGen = 0
							}
						} else {
							hasSynthetic = true
							synthetic = cloneFlushedSyntheticOwnerState(item.state)
							liveOwner = true
							liveOwnerGen = item.state.gen
						}
					}
				}
				if hasPendingLive {
					if item, ok := s.changeSet.pendingLiveOwnerMap[addr]; ok {
						liveOwner = item.state.live
						liveOwnerGen = item.state.gen
					}
				}
				// R16-P1-01 / R16-P1-02: Never infer published liveOwner=true from
				// current mutable object materiality (e.g., an unpublished KV write
				// over a deleted counter). Only clear liveOwner when a previously
				// live published owner has been locally deleted/self-destructed.
				if liveOwner && s.isLocallyDeletedOrSelfDestructed(addr) {
					liveOwner = false
					liveOwnerGen = 0
				}
				if !hasGen && !hasSynthetic && !liveOwner {
					continue
				}
				info := copiedPublishedGenInfo{
					hasGen:       hasGen,
					gen:          gen,
					liveOwner:    liveOwner,
					liveOwnerGen: liveOwnerGen,
					hasSynthetic: hasSynthetic,
					synthetic:    synthetic,
				}
				if info.hasSynthetic {
					out.syntheticCount++
				}
				out.gens[addr] = info
			}
			if len(out.gens) == 0 {
				out.gens = nil
			}
		}
	}

	// Phase 2: Resolve physical KV baselines in one linear pass per layer (R15-P2-01, R15-P3-02, R16-P1-03).
	hasKVInputs := (prev != nil && len(prev.physicalKV) > 0) ||
		len(s.changeSet.flushedPhysicalKV) > 0 ||
		(ov != nil && len(ov.physicalKV) > 0) ||
		(usePending && len(s.changeSet.pendingFlushedPhysicalKV) > 0)
	if hasKVInputs {
		putKV := func(fk flushedPhysicalKVKey, st flushedPhysicalKVState) {
			work++
			if out.physicalKV == nil {
				out.physicalKV = make(map[flushedPhysicalKVKey]flushedPhysicalKVState, 8)
				out.kvByAddrGen = make(map[flushedAddrGenKey]map[flushedPhysicalKVKey]struct{}, 4)
			}
			out.physicalKV[fk] = st
			ag := flushedAddrGenKey{addr: fk.addr, gen: fk.gen}
			keys := out.kvByAddrGen[ag]
			if keys == nil {
				keys = make(map[flushedPhysicalKVKey]struct{}, 4)
				out.kvByAddrGen[ag] = keys
			}
			keys[fk] = struct{}{}
		}
		clearKVAddrGen := func(ag flushedAddrGenKey, preserveRT bool) {
			keys := out.kvByAddrGen[ag]
			if len(keys) == 0 {
				return
			}
			for fk := range keys {
				work++
				if preserveRT && fk.domain == kvdomains.ContractRuntimeState && fk.key == string(contractStateKVKey) {
					continue
				}
				delete(out.physicalKV, fk)
				delete(keys, fk)
			}
			if len(keys) == 0 {
				delete(out.kvByAddrGen, ag)
			}
		}
		if prev != nil {
			for fk, st := range prev.physicalKV {
				putKV(fk, cloneFlushedPhysicalKVState(st))
			}
		}
		for ag, keepRT := range s.changeSet.flushedKVCleared {
			clearKVAddrGen(ag, keepRT)
		}
		for fk, st := range s.changeSet.flushedPhysicalKV {
			putKV(cloneFlushedPhysicalKVKey(fk), cloneFlushedPhysicalKVState(st))
		}
		if ov != nil {
			for ag, keepRT := range ov.kvCleared {
				clearKVAddrGen(ag, keepRT)
			}
			for fk, st := range ov.physicalKV {
				putKV(fk, cloneFlushedPhysicalKVState(st))
			}
		}
		if usePending {
			for _, clr := range s.changeSet.pendingResetClears {
				clearKVAddrGen(flushedAddrGenKey{addr: clr.addr, gen: clr.gen}, clr.preserveContractRuntimeState)
			}
			for _, item := range s.changeSet.pendingFlushedPhysicalKV {
				if st, ok := out.physicalKV[item.key]; ok {
					work++
					st.curExists = item.nextExists
					st.curVal = bytes.Clone(item.nextVal)
					out.physicalKV[item.key] = st
				} else {
					putKV(cloneFlushedPhysicalKVKey(item.key), flushedPhysicalKVState{
						origExists: item.prevExists,
						origVal:    bytes.Clone(item.prevVal),
						curExists:  item.nextExists,
						curVal:     bytes.Clone(item.nextVal),
					})
				}
			}
			for _, item := range s.changeSet.pendingSyntheticOwners {
				if item.remove && item.evictIfNonMaterial {
					if item.hasEvictGen {
						clearKVAddrGen(flushedAddrGenKey{addr: item.addr, gen: item.evictGen}, false)
					} else if prevSt, had := s.effectiveFlushedSyntheticOwner(ov, item.addr); had {
						clearKVAddrGen(flushedAddrGenKey{addr: item.addr, gen: prevSt.gen}, false)
					}
				}
			}
		}
		if len(out.physicalKV) == 0 {
			out.physicalKV = nil
			out.kvByAddrGen = nil
		}
	}

	// Phase 3: Resolve flushed storage-slot indexes in one linear pass per layer (R15-P2-01, R16-P1-03).
	hasSlotInputs := (prev != nil && len(prev.storageSlots) > 0) ||
		len(s.changeSet.flushedStorageSlots) > 0 ||
		(ov != nil && len(ov.storageSlots) > 0) ||
		(usePending && len(s.changeSet.pendingFlushedSlots) > 0)
	if hasSlotInputs {
		putSlot := func(sk flushedStorageSlotKey, rowKey tcommon.Hash) {
			work++
			if out.storageSlots == nil {
				out.storageSlots = make(map[flushedStorageSlotKey]tcommon.Hash, 8)
				out.storageSlotsByAddrGen = make(map[flushedAddrGenKey]map[flushedStorageSlotKey]struct{}, 4)
			}
			out.storageSlots[sk] = rowKey
			ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
			slots := out.storageSlotsByAddrGen[ag]
			if slots == nil {
				slots = make(map[flushedStorageSlotKey]struct{}, 4)
				out.storageSlotsByAddrGen[ag] = slots
			}
			slots[sk] = struct{}{}
		}
		delSlot := func(sk flushedStorageSlotKey) {
			work++
			delete(out.storageSlots, sk)
			ag := flushedAddrGenKey{addr: sk.addr, gen: sk.gen}
			if slots := out.storageSlotsByAddrGen[ag]; len(slots) > 0 {
				delete(slots, sk)
				if len(slots) == 0 {
					delete(out.storageSlotsByAddrGen, ag)
				}
			}
		}
		clearSlotsAddrGen := func(ag flushedAddrGenKey) {
			if slots := out.storageSlotsByAddrGen[ag]; len(slots) > 0 {
				for sk := range slots {
					work++
					delete(out.storageSlots, sk)
				}
				delete(out.storageSlotsByAddrGen, ag)
			}
		}
		if prev != nil {
			for sk, rowKey := range prev.storageSlots {
				putSlot(sk, rowKey)
			}
		}
		for ag := range s.changeSet.flushedStorageSlotsCleared {
			clearSlotsAddrGen(ag)
		}
		for sk := range s.changeSet.flushedStorageSlotsDel {
			delSlot(sk)
		}
		for sk, idx := range s.changeSet.flushedStorageSlots {
			putSlot(sk, s.changeSet.flushedStorageSlotNodes[idx].rowKey)
		}
		if ov != nil {
			for ag := range ov.storageSlotsCleared {
				clearSlotsAddrGen(ag)
			}
			for sk := range ov.storageSlotsDel {
				delSlot(sk)
			}
			for sk, rowKey := range ov.storageSlots {
				putSlot(sk, rowKey)
			}
		}
		if usePending {
			for _, clr := range s.changeSet.pendingResetClears {
				clearSlotsAddrGen(flushedAddrGenKey{addr: clr.addr, gen: clr.gen})
			}
			for _, item := range s.changeSet.pendingFlushedSlots {
				if item.remove {
					delSlot(item.key)
				} else {
					putSlot(item.key, item.rowKey)
				}
			}
			for _, item := range s.changeSet.pendingSyntheticOwners {
				if item.remove && item.evictIfNonMaterial {
					if item.hasEvictGen {
						clearSlotsAddrGen(flushedAddrGenKey{addr: item.addr, gen: item.evictGen})
					} else if prevSt, had := s.effectiveFlushedSyntheticOwner(ov, item.addr); had {
						clearSlotsAddrGen(flushedAddrGenKey{addr: item.addr, gen: prevSt.gen})
					}
				}
			}
		}
		if len(out.storageSlots) == 0 {
			out.storageSlots = nil
			out.storageSlotsByAddrGen = nil
		}
	}

	// R24-P2-04: Attach active written publication metadata so a Copy()
	// continuing onto the parent's same writer preserves seq/format/tx-range.
	out.prefix = prefix

	if len(out.gens) == 0 && len(out.physicalKV) == 0 && len(out.storageSlots) == 0 && !out.prefix.valid {
		return nil, work
	}
	return out, work
}

func (s *StateDB) copyStateObjectInto(cp *StateDB, addr tcommon.Address, obj *stateObject, copyCleanStorage bool) {
	newObj := s.cloneStateObjectForCopy(cp, addr, obj, copyCleanStorage)
	if newObj == nil {
		return
	}
	if newObj.dirty {
		cp.dirtyObjects[addr] = struct{}{}
	}
	if newObj.contractMetaDirty {
		cp.markContractMetaDirty(addr)
	}
	cp.stateObjects[addr] = newObj
}

func (s *StateDB) cloneStateObjectForCopy(cp *StateDB, addr tcommon.Address, obj *stateObject, copyCleanStorage bool) *stateObject {
	if cp == nil || obj == nil {
		return nil
	}
	var metaCopy *contractpb.SmartContract
	if obj.contractMeta != nil {
		metaCopy = proto.Clone(obj.contractMeta).(*contractpb.SmartContract)
	}
	var permissionPointCopy *corepb.Permission
	if obj.accountPermissionPoint != nil {
		permissionPointCopy = proto.Clone(obj.accountPermissionPoint).(*corepb.Permission)
	}
	var kvDirtyCopy map[string]kvEntry
	var kvDirtyLiveCount int
	if len(obj.kvDirty) != 0 {
		kvDirtyCopy = make(map[string]kvEntry, len(obj.kvDirty))
	}
	for k, v := range obj.kvDirty {
		if !v.deleted {
			kvDirtyLiveCount++
		}
		ec := kvEntry{
			deleted:    v.deleted,
			prevExists: v.prevExists,
			prevLoaded: v.prevLoaded,
		}
		if v.val != nil {
			ec.val = append([]byte{}, v.val...)
		}
		if v.prev != nil {
			ec.prev = append([]byte{}, v.prev...)
		}
		if v.wrapped != nil {
			ec.wrapped = append([]byte{}, v.wrapped...)
		}
		kvDirtyCopy[k] = ec
	}
	storageEntries := len(obj.storage)
	if !copyCleanStorage {
		storageEntries = len(obj.dirtyStorage)
	}
	var storageCopy map[tcommon.Hash]storageSlot
	if storageEntries != 0 {
		storageCopy = make(map[tcommon.Hash]storageSlot, storageEntries)
	}
	var dirtyStorageCopy map[tcommon.Hash]storageOrigin
	if len(obj.dirtyStorage) != 0 {
		dirtyStorageCopy = make(map[tcommon.Hash]storageOrigin, len(obj.dirtyStorage))
	}
	newObj := acquireStateObject()
	*newObj = stateObject{
		address:                        addr,
		dirty:                          obj.dirty,
		accountDirty:                   obj.accountDirty,
		localAccountFields:             obj.localAccountFields,
		accountMapsLoaded:              obj.accountMapsLoaded,
		accountPermissionsLoaded:       obj.accountPermissionsLoaded,
		overrideClearedStorage:         obj.overrideClearedStorage,
		accountPermissionPoint:         permissionPointCopy,
		accountPermissionPointID:       obj.accountPermissionPointID,
		accountPermissionPointLoaded:   obj.accountPermissionPointLoaded,
		witnessPermissionSigner:        obj.witnessPermissionSigner,
		witnessPermissionSignerLoaded:  obj.witnessPermissionSignerLoaded,
		accountVotesLoaded:             obj.accountVotesLoaded,
		accountStakeV2Loaded:           obj.accountStakeV2Loaded,
		accountFrozenSupplyLoaded:      obj.accountFrozenSupplyLoaded,
		accountResourceLoaded:          obj.accountResourceLoaded,
		accountResourceRaw:             bytes.Clone(obj.accountResourceRaw),
		accountResourceRawExists:       obj.accountResourceRawExists,
		accountResourceRawLoaded:       obj.accountResourceRawLoaded,
		accountFrozenBandwidthLoaded:   obj.accountFrozenBandwidthLoaded,
		accountFrozenBandwidthMode:     obj.accountFrozenBandwidthMode,
		accountFrozenBandwidthMissMask: obj.accountFrozenBandwidthMissMask,
		accountFrozenBandwidthPoints:   cloneAccountFrozenBandwidthPoints(obj.accountFrozenBandwidthPoints),
		accountTronPowerLoaded:         obj.accountTronPowerLoaded,
		trc10PointDomain:               obj.trc10PointDomain,
		trc10PointKey:                  obj.trc10PointKey,
		trc10PointValue:                obj.trc10PointValue,
		trc10PointExists:               obj.trc10PointExists,
		trc10PointLoaded:               obj.trc10PointLoaded,
		accountFrozenV2PointLoaded:     obj.accountFrozenV2PointLoaded,
		accountFrozenV2PointExists:     obj.accountFrozenV2PointExists,
		accountFrozenV2PointAmounts:    obj.accountFrozenV2PointAmounts,
		deleted:                        obj.deleted,
		created:                        obj.created,
		code:                           bytes.Clone(obj.code), // preserve nil for lazy, unchanged bytecode
		codeHash:                       obj.codeHash,
		codeDirty:                      obj.codeDirty,
		contractMeta:                   metaCopy,
		contractMetaEncoded:            bytes.Clone(obj.contractMetaEncoded),
		contractMetaDirty:              obj.contractMetaDirty,
		contractRuntime:                obj.contractRuntime,
		contractRuntimeLoaded:          obj.contractRuntimeLoaded,
		contractRuntimeExists:          obj.contractRuntimeExists,
		storageAddrHash:                obj.storageAddrHash,
		storageKeyPrefix:               obj.storageKeyPrefix,
		storageKeyLayoutCached:         obj.storageKeyLayoutCached,
		storageKeyHashSlot:             obj.storageKeyHashSlot,
		storageLayoutFromMeta:          obj.storageLayoutFromMeta,
		storageLayoutVersion:           obj.storageLayoutVersion,
		storageLayoutTrxHash:           obj.storageLayoutTrxHash,
		storageLayoutTrxHashLen:        obj.storageLayoutTrxHashLen,
		storage:                        storageCopy,
		storageHighWater:               storageEntries,
		dirtyStorage:                   dirtyStorageCopy,
		dirtyStorageHighWater:          len(obj.dirtyStorage),
		selfDestructed:                 obj.selfDestructed,
		accountKVRoot:                  obj.accountKVRoot,
		accountKVGeneration:            obj.accountKVGeneration,
		accountKVGenerationDirty:       obj.accountKVGenerationDirty,
		blockStartLatest:               bytes.Clone(obj.blockStartLatest),
		blockStartLatestExists:         obj.blockStartLatestExists,
		blockStartLatestLoaded:         obj.blockStartLatestLoaded,
		kvDirty:                        kvDirtyCopy,
		kvDirtyHighWater:               len(obj.kvDirty),
		kvDirtyLiveCount:               kvDirtyLiveCount,
	}
	if !obj.codeDirty && len(obj.codeReadOnly) > 0 && obj.codeReadOnlyHash == obj.codeHash {
		newObj.codeReadOnly = obj.codeReadOnly
		newObj.codeReadOnlyHash = obj.codeReadOnlyHash
	}
	if obj.account != nil {
		newObj.account = obj.account.Copy()
		if obj.accountProto != nil && types.IsAccountStorageCoreV4(obj.accountProto) {
			newObj.accountProto = bytes.Clone(obj.accountProto)
		} else {
			newObj.accountProto, _ = newObj.account.MarshalStorageCoreV4(newObj.address)
		}
	}
	if copyCleanStorage {
		for k, v := range obj.storage {
			newObj.storage[k] = v
		}
	} else {
		for k := range obj.dirtyStorage {
			if v, ok := obj.storage[k]; ok {
				newObj.storage[k] = v
			}
		}
	}
	for k, origin := range obj.dirtyStorage {
		if origin.physical != nil {
			origin.physical = &storagePhysicalBefore{
				value:  bytes.Clone(origin.physical.value),
				exists: origin.physical.exists,
			}
		}
		newObj.dirtyStorage[k] = origin
	}
	newObj.dirtySet = cp.dirtyObjects
	return newObj
}

// copyCachedCodeStateObjectInto retains the minimum clean account envelope
// needed to execute already-loaded immutable bytecode. Storage and account-KV
// caches remain lazy; copying those potentially large read caches would undo
// the purpose of CopyBlockExecutionBase.
func (s *StateDB) copyCachedCodeStateObjectInto(cp *StateDB, addr tcommon.Address, obj *stateObject) (bool, error) {
	hasReadOnly := !obj.codeDirty && len(obj.codeReadOnly) > 0 && obj.codeReadOnlyHash == obj.codeHash
	if cp == nil || obj == nil || obj.account == nil || (len(obj.code) == 0 && !hasReadOnly) {
		return false, nil
	}
	var metaCopy *contractpb.SmartContract
	if obj.contractMeta != nil {
		metaCopy = proto.Clone(obj.contractMeta).(*contractpb.SmartContract)
	}
	data, err := obj.account.Marshal()
	if err != nil {
		return false, fmt.Errorf("marshal account: %w", err)
	}
	account, err := types.UnmarshalAccount(data)
	if err != nil {
		return false, fmt.Errorf("unmarshal account: %w", err)
	}
	accountProto, err := account.MarshalStorageCoreV4(addr)
	if err != nil {
		return false, fmt.Errorf("marshal storage-core-v4 account: %w", err)
	}
	newObj := acquireStateObject()
	*newObj = stateObject{
		address:                  addr,
		account:                  account,
		code:                     bytes.Clone(obj.code),
		codeHash:                 obj.codeHash,
		contractMeta:             metaCopy,
		selfDestructed:           obj.selfDestructed,
		accountKVRoot:            obj.accountKVRoot,
		accountKVGeneration:      obj.accountKVGeneration,
		accountKVGenerationDirty: false,
		dirtySet:                 cp.dirtyObjects,
		accountProto:             accountProto,
	}
	if hasReadOnly {
		newObj.codeReadOnly = obj.codeReadOnly
		newObj.codeReadOnlyHash = obj.codeReadOnlyHash
	}
	cp.stateObjects[addr] = newObj
	return true, nil
}

type accountCommitPlan struct {
	addr          tcommon.Address
	obj           *stateObject
	deleteAccount bool
	// Storage staging only needs per-kind totals after preparation. Keeping
	// counters here avoids retaining one result object (and a duplicate value)
	// for every dirty slot until mutation statistics are summarized.
	storagePuts                   int
	storageDeletes                int
	storageNoops                  int
	kvPlan                        *accountKVCommitPlan
	hadKVDirty                    bool
	physicalStorageDirty          bool
	generationDirty               bool
	accountLatestDirty            bool
	committedAccountLatest        []byte
	committedAccountLatestExists  bool
	committedAccountLatestWritten bool
	// accountProtoSize and accountV4Prepared are measured without marshaling
	// during the first commit pass, then reused to append directly into the
	// value arena without rescanning Account presence/unknown fields.
	accountProtoSize     int
	accountV4Prepared    types.AccountStorageV4Prepared
	hasAccountV4Prepared bool
	// R24-P1-02: Undo range inside s.accountCommitPlans.kvUndo for commit-
	// generated obj.kvDirty mutations; replayed on pre-finalization error so
	// failed synchronous commits never strand storage rows across RevertToSnapshot.
	kvUndoStart int
	kvUndoEnd   int
	finalized   bool
}

type commitPlanKVUndo struct {
	mapKey  string
	hadPrev bool
	prev    kvEntry
}

// Keep normal block-sized commit-planning workspaces on the range-reused
// StateDB, but do not pin an anomalously large block forever. A TRON block is
// capped at 2 MB; this bound covers the observed live-sync workload with room
// to spare while limiting retained scratch to well below that size.
const maxRetainedAccountCommitPlans = 4096

type dirtyAccountRef struct {
	addr tcommon.Address
	obj  *stateObject
}

type accountCommitPlanWorkspace struct {
	addrs       []dirtyAccountRef
	planStorage []accountCommitPlan
	plans       []*accountCommitPlan
	kvUndo      []commitPlanKVUndo
}

func (s *StateDB) releaseAccountCommitPlans(plans []*accountCommitPlan) {
	w := &s.accountCommitPlans
	// R24-P1-02: Roll back commit-generated obj.kvDirty mutations whenever
	// Commit exits before finalizeAccountCommitPlan runs, preserving caller-
	// authored dirty entries cleanly.
	for i := len(plans) - 1; i >= 0; i-- {
		plan := plans[i]
		if plan == nil || plan.finalized || plan.obj == nil || plan.kvUndoEnd <= plan.kvUndoStart {
			continue
		}
		obj := plan.obj
		for j := plan.kvUndoEnd - 1; j >= plan.kvUndoStart; j-- {
			u := w.kvUndo[j]
			if u.hadPrev {
				obj.setKVDirty(u.mapKey, u.prev)
			} else if obj.kvDirty != nil {
				obj.deleteKVDirty(u.mapKey)
			}
		}
	}
	releaseAccountKVCommitPlans(plans)

	clear(w.addrs)
	clear(w.planStorage)
	clear(w.plans)
	clear(w.kvUndo)
	if cap(w.addrs) > maxRetainedAccountCommitPlans {
		w.addrs = nil
	} else {
		w.addrs = w.addrs[:0]
	}
	if cap(w.planStorage) > maxRetainedAccountCommitPlans {
		w.planStorage = nil
	} else {
		w.planStorage = w.planStorage[:0]
	}
	if cap(w.plans) > maxRetainedAccountCommitPlans {
		w.plans = nil
	} else {
		w.plans = w.plans[:0]
	}
	if cap(w.kvUndo) > maxRetainedAccountCommitPlans {
		w.kvUndo = nil
	} else {
		w.kvUndo = w.kvUndo[:0]
	}
}

func (s *StateDB) dirtyAccountCommitPlans() ([]*accountCommitPlan, error) {
	// Iterate the incrementally-maintained dirty-address set instead of scanning
	// the whole stateObjects map (which accumulates the range's read-only working
	// set on the reused-StateDB sync path). The set is a complete superset of the
	// dirty objects; the obj == nil / !obj.dirty guards filter stale entries (a
	// created-then-reverted address, or one re-dirtied to its original value),
	// reproducing the old `for addr, obj := range s.stateObjects` filter exactly.
	// The sort keeps the commit order address-deterministic, byte-identical to
	// the full scan.
	w := &s.accountCommitPlans
	if cap(w.addrs) < len(s.dirtyObjects) {
		w.addrs = make([]dirtyAccountRef, 0, len(s.dirtyObjects))
	} else {
		w.addrs = w.addrs[:0]
	}
	for addr := range s.dirtyObjects {
		obj := s.stateObjects[addr]
		if obj == nil || !obj.dirty {
			continue
		}
		w.addrs = append(w.addrs, dirtyAccountRef{addr: addr, obj: obj})
	}
	slices.SortFunc(w.addrs, func(a, b dirtyAccountRef) int {
		return bytes.Compare(a.addr[:], b.addr[:])
	})

	// Downstream phases keep pointer-based plans, but every plan lives only for
	// this commit. Allocate their stable addresses from one commit-sized arena
	// instead of creating one heap object per dirty account.
	storageCompositeBytes := 0
	for _, ref := range w.addrs {
		storageCompositeBytes += len(ref.obj.dirtyStorage) * (2 + tcommon.HashLength)
	}
	// Map keys and OwnedWriter calls may lend slices backed by this arena to the
	// unsolidified blockbuffer. Allocate one immutable arena per commit; retaining
	// and overwriting it on the next block would corrupt those borrowed keys.
	storageKeyArena := make([]byte, 0, storageCompositeBytes)
	if cap(w.planStorage) < len(w.addrs) {
		w.planStorage = make([]accountCommitPlan, len(w.addrs))
	} else {
		w.planStorage = w.planStorage[:len(w.addrs)]
		clear(w.planStorage)
	}
	if cap(w.plans) < len(w.addrs) {
		w.plans = make([]*accountCommitPlan, len(w.addrs))
	} else {
		w.plans = w.plans[:len(w.addrs)]
		clear(w.plans)
	}
	for i, ref := range w.addrs {
		plan := &w.planStorage[i]
		w.plans[i] = plan
		if err := s.prepareAccountCommitPlanWithArena(ref.addr, ref.obj, plan, &storageKeyArena); err != nil {
			s.releaseAccountCommitPlans(w.plans[:i+1])
			return nil, err
		}
	}
	return w.plans, nil
}

func (s *StateDB) prepareAccountCommitPlan(addr tcommon.Address, obj *stateObject, plan *accountCommitPlan) error {
	storageKeyArena := make([]byte, 0, len(obj.dirtyStorage)*(2+tcommon.HashLength))
	return s.prepareAccountCommitPlanWithArena(addr, obj, plan, &storageKeyArena)
}

func (s *StateDB) stagePlanAccountKVCommit(plan *accountCommitPlan, obj *stateObject, domain kvdomains.KVDomain, key, value []byte, deleted bool, prev []byte, prevExists, prevLoaded bool) (bool, error) {
	var mk string
	switch {
	case domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey):
		mk = contractMetaCompositeKey
	case domain == kvdomains.ContractABI && bytes.Equal(key, contractABIKVKey):
		mk = contractABICompositeKey
	default:
		mk = s.kvCompositeKeyString(domain, key)
	}
	prevDirty, hadPrev := obj.kvDirty[mk]
	staged, err := s.stageAccountKVCommitWithPrev(obj, domain, key, value, deleted, prev, prevExists, prevLoaded)
	if err != nil || !staged {
		return staged, err
	}
	s.accountCommitPlans.kvUndo = append(s.accountCommitPlans.kvUndo, commitPlanKVUndo{
		mapKey:  mk,
		hadPrev: hadPrev,
		prev:    prevDirty,
	})
	plan.kvUndoEnd = len(s.accountCommitPlans.kvUndo)
	return true, nil
}

func (s *StateDB) prepareAccountCommitPlanWithArena(addr tcommon.Address, obj *stateObject, plan *accountCommitPlan, storageKeyArena *[]byte) error {
	undoStart := len(s.accountCommitPlans.kvUndo)
	*plan = accountCommitPlan{
		addr:               addr,
		obj:                obj,
		deleteAccount:      obj.deleted || obj.selfDestructed,
		generationDirty:    obj.accountKVGenerationDirty || needsDurableOwnerGeneration(obj),
		accountLatestDirty: obj.accountDirty || obj.created || obj.codeDirty || obj.accountKVGenerationDirty || needsDurableOwnerEnvelope(obj),
		kvUndoStart:        undoStart,
		kvUndoEnd:          undoStart,
	}
	if plan.deleteAccount {
		// Mirror java-tron RepositoryImpl.deleteContract: ContractStateStore
		// (TIP-1327 dynamic energy usage/factor) survives SELFDESTRUCT. Persist
		// any dirty ContractRuntimeState row from the destruction block so a
		// later CREATE2 recreation observes the final block's energy usage.
		if len(obj.kvDirty) > 0 {
			if e, ok := obj.kvDirty[contractStateCompositeKey]; ok && persistsDirtyKVOnAccountDelete(kvdomains.ContractRuntimeState, string(contractStateKVKey), e) {
				if noop, known := e.latestNoop(); !(known && noop) {
					items, pooledItems := borrowAccountKVCommitItems(1)
					kvPlan := accountKVCommitPlanPool.Get().(*accountKVCommitPlan)
					*kvPlan = accountKVCommitPlan{
						items: append(items, kvCommitItem{
							logicalKey: contractStateKVKey,
							entry:      e,
							domain:     kvdomains.ContractRuntimeState,
						}),
						pooledItems: pooledItems,
						pooledPlan:  true,
					}
					plan.hadKVDirty = true
					plan.kvPlan = kvPlan
				}
			}
		}
		return nil
	}
	if obj.contractMetaDirty {
		if obj.contractMeta == nil {
			freshGen := hasFreshAccountKVGeneration(obj)
			if freshGen {
				if _, dirty := obj.kvDirty[contractMetaCompositeKey]; !dirty {
					recordFreshAccountKVPreimageReadAvoided()
				} else if _, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractMetadata, contractMetaKVKey, nil, true, nil, false, false); err != nil {
					return err
				}
				if _, dirty := obj.kvDirty[contractABICompositeKey]; !dirty {
					recordFreshAccountKVPreimageReadAvoided()
				} else if _, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractABI, contractABIKVKey, nil, true, nil, false, false); err != nil {
					return err
				}
			} else {
				if _, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractMetadata, contractMetaKVKey, nil, true, nil, false, false); err != nil {
					return err
				}
				if _, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractABI, contractABIKVKey, nil, true, nil, false, false); err != nil {
					return err
				}
			}
		} else {
			var metaBytes []byte
			if len(obj.contractMetaEncoded) > 0 {
				metaBytes = obj.contractMetaEncoded
			} else {
				var err error
				metaBytes, err = statecodec.Marshal(obj.contractMeta)
				if err != nil {
					return fmt.Errorf("marshal contractMeta for %s: %w", addr.Hex(), err)
				}
			}
			if _, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractMetadata, contractMetaKVKey, metaBytes, false, nil, false, false); err != nil {
				return err
			}
		}
	}

	// Physical legacy rows may update one or more logical cache entries.
	// Record their presence before staging typed storage below, then discard
	// any now-stale typed observation when this commit succeeds.
	if len(obj.storage) > 0 {
		for composite := range obj.kvDirty {
			domain, key, ok := splitKVCompositeKeyView(ownedStringBytes(composite))
			if ok && domain == kvdomains.ContractStorage && (len(key) == tcommon.HashLength || len(key) == OptimizedStorageRowKeyLength) {
				plan.physicalStorageDirty = true
				break
			}
		}
	}
	if len(obj.dirtyStorage) > 0 {
		storageKeys := make([]tcommon.Hash, 0, len(obj.dirtyStorage))
		for key := range obj.dirtyStorage {
			storageKeys = append(storageKeys, key)
		}
		slices.SortFunc(storageKeys, func(a, b tcommon.Hash) int {
			return bytes.Compare(a[:], b[:])
		})
		addrHash, prefix, hashSlot, okLayout := s.resolveStorageLayoutForObject(obj)
		if !okLayout {
			if err := s.Error(); err != nil {
				return err
			}
			return fmt.Errorf("resolve storage layout for %s during commit planning failed", addr.Hex())
		}
		if !hashSlot && len(obj.storage) > 1 {
			// Under V0 storage (hashSlot == false), distinct logical slots sharing
			// their low 16 bytes map to the same physical 32-byte row. Clear clean
			// logical storage observations after commit so a retained StateDB never
			// serves a pre-collision value or feeds a wrong MuHash before-image.
			plan.physicalStorageDirty = true
		}
		for _, key := range storageKeys {
			value := obj.storage[key].value
			origin := obj.dirtyStorage[key]
			var rowKey tcommon.Hash
			if okLayout {
				rowKey = storageRowKeyWithLayout(key, prefix, hashSlot)
			} else {
				rowKey = s.storageRowKey(addr, key)
			}
			// Final-layout safety guard: only probes disk if a pending logical
			// slot was not already reconciled against the final layout's addrHash
			// (zero extra reads on normal paths).
			if okLayout && (!origin.reconciledOpt || origin.reconciledAddrHash != addrHash) && !obj.overrideClearedStorage && !hasFreshAccountKVGeneration(obj) {
				optRow := appendOptimizedStorageRowKeyWithAddrHash(s.storageOptRowKeyScratch[:0], addrHash, key)
				if _, optDirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, optRow); !optDirty {
					if _, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractStorage, optRow, nil, true, nil, false, false); err != nil {
						return err
					}
				}
			}
			if s.shouldCaptureStoragePreimages() {
				s.recordStoragePreimageForCommit(addr, obj.accountKVGeneration, rowKey[:], key)
			}
			if origin.loaded && (!origin.hasRowKey || origin.rowKey == rowKey) {
				staged := s.stageStorageCommitWithPrevArenaUndo(obj, rowKey, value, value == (tcommon.Hash{}), origin, storageKeyArena, &s.accountCommitPlans.kvUndo)
				plan.kvUndoEnd = len(s.accountCommitPlans.kvUndo)
				if staged {
					if value == (tcommon.Hash{}) {
						plan.storageDeletes++
					} else {
						plan.storagePuts++
					}
				} else {
					plan.storageNoops++
				}
				continue
			}
			if value == (tcommon.Hash{}) {
				staged, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractStorage, rowKey.Bytes(), nil, true, nil, origin.exists, false)
				if err != nil {
					return err
				}
				if staged {
					plan.storageDeletes++
				} else {
					plan.storageNoops++
				}
				continue
			}
			staged, err := s.stagePlanAccountKVCommit(plan, obj, kvdomains.ContractStorage, rowKey.Bytes(), value.Bytes(), false, nil, origin.exists, false)
			if err != nil {
				return err
			}
			if staged {
				plan.storagePuts++
			} else {
				plan.storageNoops++
			}
		}
	}

	plan.hadKVDirty = len(obj.kvDirty) > 0
	if plan.hadKVDirty {
		kvPlan, err := s.prepareAccountKVCommitPlan(obj)
		if err != nil {
			return err
		}
		plan.kvPlan = kvPlan
	}
	return nil
}

func (s *StateDB) applyAccountPlanFlat(plan *accountCommitPlan, accountKVIndex accountKVIndexStore, accountKVLatestWriter statedomains.Writer) error {
	obj := plan.obj
	if plan.deleteAccount {
		if plan.hadKVDirty && plan.kvPlan != nil {
			if _, err := s.commitAccountKVLatest(obj, plan.kvPlan, accountKVLatestWriter); err != nil {
				return err
			}
		}
		return nil
	}

	if obj.codeDirty {
		if len(obj.code) != 0 && obj.codeHash != (tcommon.Hash{}) {
			if err := s.writeStateCode(obj.codeHash, obj.code); err != nil {
				return err
			}
		}
	}
	if plan.hadKVDirty {
		if _, err := s.commitAccountKVLatest(obj, plan.kvPlan, accountKVLatestWriter); err != nil {
			return err
		}
	}
	return nil
}

// accountCommitPlanGenerationResolver searches the already address-sorted
// commit plans produced by dirtyAccountCommitPlans. Keeping the resolver on
// that immutable slice avoids rebuilding an address->generation map for every
// block while retaining logarithmic lookups and the same missing-owner check.
// A single-entry last-owner cache eliminates repeated binary searches across
// sequential mutations belonging to the same contract/account during commit.
func accountCommitPlanGenerationResolver(plans []*accountCommitPlan) statedomains.GenerationResolver {
	var (
		lastAddr tcommon.Address
		lastGen  uint64
		hasLast  bool
	)
	return func(owner tcommon.Address) (uint64, error) {
		if hasLast && owner == lastAddr {
			return lastGen, nil
		}
		low, high := 0, len(plans)
		for low < high {
			mid := int(uint(low+high) >> 1)
			plan := plans[mid]
			if plan == nil || plan.obj == nil {
				return 0, errors.New("account kv generation resolver: invalid commit plan")
			}
			switch bytes.Compare(plan.addr[:], owner[:]) {
			case -1:
				low = mid + 1
			case 1:
				high = mid
			default:
				gen := plan.obj.accountKVGeneration
				lastAddr = owner
				lastGen = gen
				hasLast = true
				return gen, nil
			}
		}
		return 0, fmt.Errorf("account kv generation for %s not in commit plan", owner.Hex())
	}
}

func encodeAccountLatestObject(obj *stateObject, flatRoot bool) ([]byte, bool, error) {
	return appendAccountLatestObject(nil, obj, flatRoot)
}

func accountLatestObjectEncodedSize(obj *stateObject, flatRoot bool) (encodedSize, accountProtoSize int, prepared types.AccountStorageV4Prepared, hasPrepared, exists bool, err error) {
	if obj == nil || obj.deleted || obj.selfDestructed || obj.account == nil {
		return 0, 0, types.AccountStorageV4Prepared{}, false, false, nil
	}
	accountKVRoot := obj.accountKVRoot
	if flatRoot {
		accountKVRoot = EmptyKVRoot
	}
	if obj.accountProto != nil && types.IsAccountStorageCoreV4(obj.accountProto) {
		return stateAccountV5EncodedSize(obj.accountProto, accountKVRoot, obj.accountKVGeneration, obj.codeHash), len(obj.accountProto), types.AccountStorageV4Prepared{}, false, true, nil
	}
	// A cached non-native core is an internal invariant violation. Re-encode the
	// authoritative in-memory account rather than copying it into rooted state.
	obj.accountProto = nil
	obj.accountProtoLoaded = false
	prepared, err = obj.account.PrepareStorageCoreV4(obj.address)
	if err != nil {
		return 0, 0, types.AccountStorageV4Prepared{}, false, false, err
	}
	accountProtoSize = prepared.Size()
	if accountProtoSize == 1 {
		// RLP encodes a one-byte string differently when the byte is below 0x80.
		// Structured Account protobufs do not normally reach this case; retain the
		// authoritative byte-aware path for synthetic unknown-field values.
		accBytes, marshalErr := obj.deterministicAccountProto()
		if marshalErr != nil {
			return 0, 0, types.AccountStorageV4Prepared{}, false, false, marshalErr
		}
		return stateAccountV5EncodedSize(accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash), len(accBytes), types.AccountStorageV4Prepared{}, false, true, nil
	}
	reference := obj.codeHash != (tcommon.Hash{}) && bytes.Equal(obj.account.Proto().CodeHash, obj.codeHash[:])
	return stateAccountV5EncodedSizeFromCoreSize(accountProtoSize, accountKVRoot, obj.accountKVGeneration, obj.codeHash, reference), accountProtoSize, prepared, true, true, nil
}

func appendAccountLatestObject(dst []byte, obj *stateObject, flatRoot bool) ([]byte, bool, error) {
	if obj == nil || obj.deleted || obj.selfDestructed || obj.account == nil {
		return dst, false, nil
	}
	accBytes, err := obj.deterministicAccountProto()
	if err != nil {
		return dst, false, err
	}
	return appendAccountLatestObjectFromProto(dst, obj, accBytes, flatRoot), true, nil
}

// encodeAccountLatestObjectFromProto wraps an already-serialized account in its
// flat latest-domain envelope. Callers that also need the raw account bytes can
// reuse the same deterministic protobuf encoding instead of marshaling maps a
// second time.
func encodeAccountLatestObjectFromProto(obj *stateObject, accBytes []byte, flatRoot bool) ([]byte, error) {
	return appendAccountLatestObjectFromProto(nil, obj, accBytes, flatRoot), nil
}

func appendAccountLatestObjectFromProto(dst []byte, obj *stateObject, accBytes []byte, flatRoot bool) []byte {
	accountKVRoot := obj.accountKVRoot
	if flatRoot {
		accountKVRoot = EmptyKVRoot
	}
	return appendStateAccountV3Fields(dst, StateAccountVersion, accBytes, accountKVRoot, obj.accountKVGeneration, obj.codeHash)
}

// appendAccountLatestObjectPrepared encodes an uncached storage-core directly
// into the final commit-wide value arena. The encoded sub-slice also becomes
// the state object's post-image cache, avoiding a second owned copy.
// freshEncoded is true ONLY when the storage-core was freshly encoded from live
// obj.account in this call (false on cached-proto and error paths).
func appendAccountLatestObjectPrepared(dst []byte, obj *stateObject, flatRoot bool, accountProtoSize int, prepared types.AccountStorageV4Prepared, hasPrepared bool) (out []byte, exists bool, freshEncoded bool, err error) {
	if obj == nil || obj.deleted || obj.selfDestructed || obj.account == nil {
		return dst, false, false, nil
	}
	if obj.accountProto != nil && types.IsAccountStorageCoreV4(obj.accountProto) {
		return appendAccountLatestObjectFromProto(dst, obj, obj.accountProto, flatRoot), true, false, nil
	}
	obj.accountProto = nil
	obj.accountProtoLoaded = false
	if accountProtoSize == 1 {
		// accountLatestObjectEncodedSize materializes and caches this exceptional
		// value so the byte-aware ordinary path above handles its RLP encoding.
		return dst, false, false, errors.New("one-byte account proto missing prepared cache")
	}
	accountKVRoot := obj.accountKVRoot
	if flatRoot {
		accountKVRoot = EmptyKVRoot
	}
	reference := obj.codeHash != (tcommon.Hash{}) && bytes.Equal(obj.account.Proto().CodeHash, obj.codeHash[:])
	dst = appendStateAccountV5Prefix(dst, accountProtoSize, accountKVRoot, obj.accountKVGeneration, obj.codeHash, reference)
	protoStart := len(dst)
	if hasPrepared {
		dst, err = obj.account.AppendPreparedStorageCoreV4(dst, prepared)
	} else {
		dst, err = obj.account.AppendStorageCoreV4(dst, obj.address)
	}
	if err != nil {
		return dst, false, false, err
	}
	protoEnd := len(dst)
	if protoEnd-protoStart != accountProtoSize {
		return dst, false, false, fmt.Errorf("account storage core size changed during commit: encoded %d, want %d", protoEnd-protoStart, accountProtoSize)
	}
	dst = appendStateAccountV5Trailer(dst, accountKVRoot, obj.accountKVGeneration, obj.codeHash, reference)
	obj.accountProto = dst[protoStart:protoEnd:protoEnd]
	obj.accountProtoLoaded = false
	return dst, true, true, nil
}

func (s *StateDB) writeFlatAccountLatestWithPlan(plan *accountCommitPlan, commitment *DomainCommitmentState, latestWriter *accountKVLatestBatch, physicalKey, accountLatestData []byte, accountLatestExists bool) error {
	if plan == nil || plan.obj == nil {
		return nil
	}
	obj := plan.obj
	addr := plan.addr
	if plan.deleteAccount {
		if obj.blockStartLatestLoaded && commitment != nil && !commitment.hasAccountLatestBefore(addr) {
			commitment.recordAccountLatestBefore(addr, obj.blockStartLatest, obj.blockStartLatestExists, true)
		}
		if len(physicalKey) == 0 {
			physicalKey = rawdb.StateAccountLatestCommitmentKey(addr)
		}
		if err := s.writeAccountLatestChange(addr, false, nil, commitment); err != nil {
			return err
		}
		if latestWriter == nil {
			return fmt.Errorf("account latest writer unavailable")
		}
		if err := latestWriter.deleteAccountLatestByKey(addr, physicalKey); err != nil {
			return err
		}
		commitment.recordAccountLatestValue(addr, nil, false)
		if err := s.writeAccountKVGeneration(obj, commitment, latestWriter); err != nil {
			return err
		}
		return nil
	}
	generationDirty := plan.generationDirty
	// Flat latest-domain layout keeps accountKVRoot fixed at EmptyKVRoot.
	// Pure account-KV mutations are represented by KV latest rows, so they do
	// not need to rewrite the account envelope or touch account commitment keys.
	needsAccountLatestUpdate := plan.accountLatestDirty
	if generationDirty {
		if err := s.writeAccountKVGeneration(obj, commitment, latestWriter); err != nil {
			return err
		}
	}
	if !needsAccountLatestUpdate {
		return nil
	}
	if !accountLatestExists {
		return nil
	}
	if obj.blockStartLatestLoaded && commitment != nil && !commitment.hasAccountLatestBefore(addr) {
		commitment.recordAccountLatestBefore(addr, obj.blockStartLatest, obj.blockStartLatestExists, true)
	}
	if len(physicalKey) == 0 {
		physicalKey = rawdb.StateAccountLatestCommitmentKey(addr)
	}
	if err := s.writeAccountLatestChange(addr, true, accountLatestData, commitment); err != nil {
		return err
	}
	if latestWriter == nil {
		return fmt.Errorf("account latest writer unavailable")
	}
	if err := latestWriter.writeAccountLatestOwnedByKey(addr, physicalKey, accountLatestData); err != nil {
		return err
	}
	plan.committedAccountLatest = accountLatestData
	plan.committedAccountLatestExists = true
	plan.committedAccountLatestWritten = true
	commitment.recordAccountLatestValue(addr, accountLatestData, true)
	return nil
}

func (s *StateDB) writeAccountLatestChange(addr tcommon.Address, nextExists bool, next []byte, commitment *DomainCommitmentState) error {
	if s == nil || !s.changeSet.enabled || !s.changeSet.captureAtCommit {
		return nil
	}
	if prev, prevExists, err := s.readStateAccountLatest(addr); err != nil {
		return err
	} else {
		commitment.recordAccountLatestBefore(addr, prev, prevExists, true)
		if prevExists == nextExists && (!nextExists || bytes.Equal(prev, next)) {
			return nil
		}
		return s.changeSet.publishCommitDomainChange(&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      addr,
			PrevExists: prevExists,
			Prev:       prev,
			NextExists: nextExists,
			Next:       next,
		})
	}
}

func (s *StateDB) writeFlatAccountLatestPlans(plans []*accountCommitPlan, flatRoot bool, commitment *DomainCommitmentState, latestWriter *accountKVLatestBatch) error {
	// dirtyAccountCommitPlans already emits address-sorted plans. Reuse that
	// immutable ordering instead of allocating and sorting a second pointer
	// slice during every block commit.
	orderedPlans := plans
	accountLatestWrites := 0
	accountLatestValueBytes := 0
	for _, plan := range orderedPlans {
		if plan != nil && (plan.deleteAccount || plan.accountLatestDirty) {
			accountLatestWrites++
		}
		if plan == nil || plan.deleteAccount || !plan.accountLatestDirty {
			continue
		}
		size, protoSize, prepared, hasPrepared, exists, err := accountLatestObjectEncodedSize(plan.obj, flatRoot)
		if err != nil {
			return err
		}
		if exists {
			accountLatestValueBytes += size
			plan.accountProtoSize = protoSize
			plan.accountV4Prepared = prepared
			plan.hasAccountV4Prepared = hasPrepared
		}
	}
	keyArena := make([]byte, 0, accountLatestWrites*rawdb.StateAccountLatestCommitmentKeySize())
	// The first pass measured every uncached protobuf without materializing it;
	// the append pass writes both envelope and protobuf into this final arena.
	valueArena := make([]byte, 0, accountLatestValueBytes)
	for _, plan := range orderedPlans {
		var physicalKey []byte
		var accountLatestData []byte
		var accountLatestExists bool
		var accountLatestFreshEncoded bool
		if plan != nil && (plan.deleteAccount || plan.accountLatestDirty) {
			start := len(keyArena)
			keyArena = rawdb.AppendStateAccountLatestCommitmentKey(keyArena, plan.addr)
			physicalKey = keyArena[start:len(keyArena):len(keyArena)]
		}
		if plan != nil && !plan.deleteAccount && plan.accountLatestDirty {
			start := len(valueArena)
			var err error
			valueArena, accountLatestExists, accountLatestFreshEncoded, err = appendAccountLatestObjectPrepared(valueArena, plan.obj, flatRoot, plan.accountProtoSize, plan.accountV4Prepared, plan.hasAccountV4Prepared)
			if err != nil {
				return err
			}
			if accountLatestExists {
				accountLatestData = valueArena[start:len(valueArena):len(valueArena)]
			}
		}
		if (s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly) && plan != nil && (plan.deleteAccount || plan.accountLatestDirty) {
			st, ok := s.changeSet.flushedSinglePassAccountHashes[plan.addr]
			if !ok {
				return fmt.Errorf("state commit blocked: account %s was dirty at commit without finalized single-pass domain history", plan.addr.Hex())
			}
			if plan.deleteAccount {
				if st.exists {
					return fmt.Errorf("state commit blocked: account %s deletion state changed after single-pass domain change finalization", plan.addr.Hex())
				}
			} else {
				if !accountLatestFreshEncoded && plan.obj != nil && plan.obj.account != nil && plan.obj.accountProto != nil {
					var coreScratch [256]byte
					liveCore, err := plan.obj.account.AppendStorageCoreV4(coreScratch[:0], plan.obj.address)
					if err != nil {
						return fmt.Errorf("state commit blocked: verify live account %s encoding: %w", plan.addr.Hex(), err)
					}
					if !bytes.Equal(liveCore, plan.obj.accountProto) {
						return fmt.Errorf("state commit blocked: account %s live account diverged from cached encoding after single-pass domain change finalization", plan.addr.Hex())
					}
				}
				got := singlePassAccountLatestHash(accountLatestExists, accountLatestData)
				if got != st {
					return fmt.Errorf("state commit blocked: account %s post-image changed after single-pass domain change finalization", plan.addr.Hex())
				}
			}
		}
		if err := s.writeFlatAccountLatestWithPlan(plan, commitment, latestWriter, physicalKey, accountLatestData, accountLatestExists); err != nil {
			return err
		}
	}
	return nil
}

func (s *StateDB) finalizeAccountCommitPlan(plan *accountCommitPlan) {
	plan.finalized = true
	obj := plan.obj
	if plan.deleteAccount {
		// The account incarnation is ending; sampled keys from an earlier
		// oversized-cache release can no longer be reloaded by this object.
		s.settleOversizedStorageSample(obj.address)
		obj.releaseKVDirty()
		obj.account = types.NewAccount(obj.address, corepb.AccountType_Normal)
		obj.accountProto = nil
		obj.accountProtoLoaded = false
		clearCleanSplitDomainCaches(obj)
		obj.deleted = true
		obj.created = false
		obj.selfDestructed = false
		obj.code = nil
		obj.codeHash = tcommon.Hash{}
		obj.codeDirty = false
		obj.codeReadOnly = nil
		obj.codeReadOnlyHash = tcommon.Hash{}
		obj.accountDirty = false
		obj.accountKVGenerationDirty = false
		obj.localAccountFields = 0
		obj.contractMeta = nil
		obj.contractMetaEncoded = nil
		obj.contractMetaDirty = false
		obj.contractRuntime = ContractRuntimeMetadata{}
		obj.contractRuntimeLoaded = false
		obj.contractRuntimeExists = false
		obj.releaseStorage()
		obj.releaseLegacyStorageRows()
		s.resetObjectStorageCacheTier(obj)
		obj.storageCacheHits = 0
		obj.releaseDirtyStorage()
		delete(s.contractRuntimeCache, obj.address)
		s.invalidateDefaultPermissionMissCache(obj.address)
		if obj.address == tcommon.SystemAccountAddress {
			s.shieldedBest = shieldedBestCache{}
			s.clearAssetReadCaches()
			if s.oldRewardVICache != nil {
				s.oldRewardVICache.Reset()
			}
		}
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = false
		obj.dirty = false
		return
	}
	if plan.generationDirty || obj.created {
		obj.releaseLegacyStorageRows()
		s.resetObjectStorageCacheTier(obj)
		obj.storageCacheHits = 0
		delete(s.contractRuntimeCache, obj.address)
		s.invalidateDefaultPermissionMissCache(obj.address)
		if obj.address == tcommon.SystemAccountAddress {
			s.shieldedBest = shieldedBestCache{}
			s.clearAssetReadCaches()
			if s.oldRewardVICache != nil {
				s.oldRewardVICache.Reset()
			}
		}
	} else if plan.kvPlan != nil {
		updateCommittedLegacyStorageRowsForState(s, obj, plan.kvPlan.items)
	}
	if plan.hadKVDirty {
		obj.releaseKVDirty()
	}
	if plan.physicalStorageDirty {
		obj.releaseStorage()
	}
	if obj.codeDirty {
		obj.codeDirty = false
		obj.codeReadOnly = nil
		obj.codeReadOnlyHash = tcommon.Hash{}
	}
	if obj.contractMetaDirty {
		obj.contractMetaDirty = false
		obj.contractRuntime = ContractRuntimeMetadata{}
		obj.contractRuntimeLoaded = false
		obj.contractRuntimeExists = false
		delete(s.contractRuntimeCache, obj.address)
	}
	// Drop clean materialized SmartContract protobuf after commit so a one-off
	// GetContract() / SetContract() never permanently forces hot contracts off
	// the lightweight obj.contractRuntime / contractRuntimeCache fast path.
	obj.contractMeta = nil
	obj.contractMetaEncoded = nil
	if plan.committedAccountLatestWritten {
		obj.blockStartLatest = plan.committedAccountLatest
		obj.blockStartLatestExists = plan.committedAccountLatestExists
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = true
	}
	obj.accountDirty = false
	obj.accountKVGenerationDirty = false
	obj.localAccountFields = 0
	// Origins are only needed between the first SSTORE and this commit. Detach
	// the map afterward so non-contract accounts stay allocation-free; bounded
	// cleared buckets are available to a later storage-writing account.
	obj.releaseDirtyStorage()
	obj.created = false
	obj.dirty = false
	// R9-P2-04: A durable-absent synthetic wrapper whose Commit omitted any
	// AccountLatest write does not exist on disk; evict it so retained
	// AccountExists matches newly reopened state.
	if !plan.accountLatestDirty && !plan.committedAccountLatestWritten && obj.blockStartLatestLoaded && !obj.blockStartLatestExists {
		delete(s.stateObjects, obj.address)
		if s.lastStateObject == obj {
			s.lastStateObject = nil
		}
	}
}

// Commit writes all dirty latest-domain rows and returns the new CommitmentDomain root.
func (s *StateDB) Commit() (tcommon.Hash, error) {
	root, _, err := s.CommitWithStats()
	return root, err
}

// CommitWithStats writes all dirty latest-domain rows and returns the new
// CommitmentDomain root plus a phase breakdown for sync/profile diagnostics.
func (s *StateDB) CommitWithStats() (tcommon.Hash, CommitStats, error) {
	return s.CommitWithStatsOptions(CommitOptions{})
}

// CommitWithStatsOptions writes dirty latest-domain rows and updates the
// CommitmentDomain root. The options parameter is retained for API stability;
// there is no longer a rooted trie commit mode.
func (s *StateDB) CommitWithStatsOptions(opts CommitOptions) (tcommon.Hash, CommitStats, error) {
	return s.commitWithStatsOptions(opts, nil)
}

func (s *StateDB) commitWithStatsOptions(opts CommitOptions, scope *CommitScope) (hashRet tcommon.Hash, statsRet CommitStats, retErr error) {
	// deferFold is SINGLE-SHOT: consume it unconditionally at commit entry so an
	// early commit error can never leak deferred-fold mode into a later retry.
	deferFold := s.deferFold
	s.deferFold = false
	if s.hasUnflushedAtomicScopeHeritage() {
		return tcommon.Hash{}, CommitStats{}, errors.New("state commit blocked: copy was taken from an unflushed, pending, or mutated standalone atomic commit scope; reopen StateDB from durable parent")
	}
	if s.borrowedAtomicBuffer {
		return tcommon.Hash{}, CommitStats{}, errors.New("state commit blocked: copy borrows parent standalone commit scope buffer; install an independent index store before committing")
	}
	if scope != nil && scope.borrowedAtomic {
		return tcommon.Hash{}, CommitStats{}, errors.New("state commit blocked: commit scope was created over a borrowed standalone atomic buffer")
	}
	if s.activeAtomicScope != nil && scope != s.activeAtomicScope {
		return tcommon.Hash{}, CommitStats{}, errors.New("state commit blocked: active standalone commit scope owns private index buffer; commit through that scope or close/discard it first")
	}
	if scope != nil && scope.atomicBuffer != nil {
		buf, ok := s.accountKVIndexStore.(*blockbuffer.Buffer)
		if s.activeAtomicScope != scope || !ok || buf != scope.atomicBuffer {
			return tcommon.Hash{}, CommitStats{}, errors.New("state commit blocked: standalone commit scope does not own active index buffer")
		}
	}
	if err := scope.checkAtomicParent(); err != nil {
		return tcommon.Hash{}, CommitStats{}, err
	}
	if scope != nil && scope.atomicBuffer != nil && (scope.atomicPending || scope.atomicClosed) {
		return tcommon.Hash{}, CommitStats{}, errors.New("standalone scope must finish captured fold before another commit")
	}
	if scope == nil {
		if _, layered := s.accountKVIndex().(*blockbuffer.Buffer); !layered {
			if deferFold {
				return tcommon.Hash{}, CommitStats{}, errors.New("standalone deferred fold requires an explicit commit scope")
			}
			outerHistoryEnabled := s.changeSet.enabled
			outerHistoryBlockNum := s.changeSet.blockNum
			outerHistoryWriter := s.changeSet.writer
			owned := s.NewCommitScope()
			root, stats, err := s.commitWithStatsOptions(opts, owned)
			if err != nil {
				owned.Discard()
				return root, stats, err
			}
			if err = owned.Close(); err != nil {
				// R22-P1-04(A): Inner commit already wrote external history and
				// reset s.changeSet before owned.Close() failed; discard the
				// failed standalone scope and mark the external history writer
				// stale so later retries cannot reuse it.
				owned.Discard()
				if outerHistoryEnabled && outerHistoryWriter != nil {
					s.recordStalePublishedWriter(outerHistoryBlockNum, outerHistoryWriter)
				}
				return tcommon.Hash{}, stats, err
			}
			return root, stats, nil
		}
	}

	var stats CommitStats
	if err := s.Error(); err != nil {
		return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked by prior read failure: %w", err)
	}
	if s.domainCaptureRevertedPastAccepted || (s.changeSet.enabled && s.changeSet.revertedPastAccepted) {
		return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: domain change capture invalidated by snapshot revert to journal mark %d below accepted mark %d; reconstruct capture before commit", s.domainCaptureRevertedToMark, s.domainCaptureRevertedAcceptedMark)
	}
	if s.domainCaptureReconstructPending || (s.changeSet.enabled && s.changeSet.reconstructPrefixPending) {
		return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: reconstructed domain change capture still has un-flushed surviving prefix starting at journal mark %d", s.domainCaptureReconstructStartMark)
	}
	if s.domainCaptureHasUnpublishedStage {
		return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: domain change stage still has unpublished buffered changes starting at journal mark %d; publish via FlushFinal/CollectFinal or reconstruct before commit", s.domainCaptureUnpublishedStageStartMark)
	}
	if s.copiedHasUnpublishedStage {
		return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: copy inherited buffered unpublished stage work; resolve parent stage before committing")
	}
	if s.domainCapturePendingPackedTransfer {
		return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: packed history prefix has not been transferred to the new writer yet; call FlushFinal or CollectFinal before commit")
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		if !s.changeSet.enabled || s.changeSet.captureAtCommit || s.changeSet.writer == nil {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: single-pass domain change capture was disabled or lost before commit")
		}
		cp := s.domainPublishCheckpoint
		if !cp.valid || !cp.singlePassOnly || s.domainCaptureActiveStage != nil {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: single-pass domain change stage has not been finalized via FlushFinal or CollectFinal")
		}
		if cp.blockNum != s.changeSet.blockNum || cp.blockHash != s.changeSet.blockHash ||
			cp.beginTxNum != s.changeSet.beginTxNum || cp.endTxNum != s.changeSet.endTxNum ||
			cp.writer == nil || compareKVWriters(s.changeSet.writer, cp.writer) != kvWriterSame {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: single-pass domain change capture identity does not match finalized checkpoint for block %d", cp.blockNum)
		}
		if s.hasStalePublishedWriter(cp.blockNum, cp.writer) {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: single-pass checkpoint writer contains stale published history for block %d", cp.blockNum)
		}
		if s.journal.length() != cp.publishedMark || s.changeSet.flushedJournalMark != cp.publishedMark ||
			len(s.domainChangeNoJournalAccounts) != 0 || len(s.domainChangeNoJournalKVs) != 0 ||
			len(s.domainStageRetainedNoJournalAccounts) != 0 || len(s.domainStageRetainedNoJournalKVs) != 0 ||
			s.hasAnyCopiedUnpublishedHistory() || s.changeSet.hasPendingCollected || s.changeSet.collectedOverlay != nil {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: unpublished state mutations exist after single-pass domain change stage finalization (journal=%d publishedMark=%d)", s.journal.length(), cp.publishedMark)
		}
	}
	if s.changeSet.enabled {
		if s.changeSet.implicitInitErr != nil {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: %w", s.changeSet.implicitInitErr)
		}
		if s.copiedUnpublishedUnreplayable {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: cannot commit temporal capture across unreplayable pre-copy disabled-capture or detached versioned-reader mutation")
		}
		if s.changeSet.invalidTxNumErr != nil {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: %w", s.changeSet.invalidTxNumErr)
		}
		if !s.changeSet.captureAtCommit && s.hasAnyCopiedUnpublishedHistory() {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: inherited pre-copy unpublished history has not been flushed yet; flush capture before commit")
		}
		if s.copiedPublished != nil && s.copiedPublished.prefix.valid &&
			(!s.domainCaptureAdoptedCopiedPrefix || s.copiedPublished.prefix.incomplete) {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: copied published history prefix for block %d was not adopted or transferred onto the active capture writer; commit would persist incomplete block history", s.copiedPublished.prefix.blockNum)
		}
		if s.domainPublishCheckpoint.valid && s.domainPublishCheckpoint.incompleteCopiedPrefix {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: active capture checkpoint for block %d reflects incomplete copied block history without parent's published prefix", s.domainPublishCheckpoint.blockNum)
		}
		if s.hasStalePublishedWriter(s.changeSet.blockNum, s.changeSet.writer) {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: writer contains stale published history for block %d; reconstruct onto a fresh writer", s.changeSet.blockNum)
		}
		if s.changeSet.captureAtCommit && s.domainPublishCheckpoint.hasAcceptedState() &&
			s.domainPublishCheckpoint.blockNum == s.changeSet.blockNum && s.domainPublishCheckpoint.blockHash == s.changeSet.blockHash {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: compatibility commit capture cannot run over an already-published journal checkpoint for block %d; use BeginDomainChangeJournalCaptureFromMark or BeginDomainChangeStageFromMark", s.changeSet.blockNum)
		}
	}
	last := time.Now()
	mark := func(phase *time.Duration) {
		now := time.Now()
		*phase += now.Sub(last)
		last = now
	}
	if scope != nil && scope.state != s {
		return tcommon.Hash{}, stats, errors.New("state commit scope belongs to a different StateDB")
	}

	var (
		deferHistoryBlockNum uint64
		deferHistoryWriter   ethdb.KeyValueWriter
		deferHistoryWritten  bool
	)
	if s.changeSet.enabled {
		commitBlockNum := s.changeSet.blockNum
		commitWriter := s.changeSet.writer
		// R22-P2-01: Validate tx range BEFORE touching commitWriter so an
		// invalid pre-write range [end < begin] never marks a clean writer stale.
		if s.changeSet.endTxNum < s.changeSet.beginTxNum {
			return tcommon.Hash{}, stats, fmt.Errorf("state commit blocked: invalid tx range for block %d: [%d,%d]", commitBlockNum, s.changeSet.beginTxNum, s.changeSet.endTxNum)
		}
		if err := defaultStateDomainChangeRunner(commitWriter).PublishStateTxRange(commitBlockNum, s.changeSet.blockHash, s.changeSet.beginTxNum, s.changeSet.endTxNum); err != nil {
			if commitWriter != nil {
				s.recordStalePublishedWriter(commitBlockNum, commitWriter)
			}
			return tcommon.Hash{}, stats, err
		}
		// R22-P1-04(B): Keep commit-local attempted-write ownership independent
		// of mutable s.changeSet so a failing FlushLatestDomain callback that
		// resets s.changeSet cannot suppress stale-writer marking on retErr != nil.
		commitAttemptedWrite := true
		s.changeSet.attemptedCommitWrite = true
		deferHistoryBlockNum = commitBlockNum
		deferHistoryWriter = commitWriter
		deferHistoryWritten = true
		defer func() {
			// R21-P1-05 / R22-P1-04(B): If Commit fails after writing TxRange or
			// any compatibility history row to commitWriter, record commitWriter
			// stale before clearing s.changeSet so later reconstruction cannot
			// mix new packed history with stale positive-seq rows.
			if retErr != nil && (commitAttemptedWrite || s.changeSet.attemptedCommitWrite) && commitWriter != nil {
				s.recordStalePublishedWriter(commitBlockNum, commitWriter)
			}
			s.captureEpoch++
			s.domainCaptureActiveStage = nil
			s.domainCaptureActiveStageRev = 0
			s.changeSet = s.changeSet.resetForReuse()
		}()
	}
	preCommitPreimageLen := len(s.storagePreimages)
	defer func() {
		if retErr != nil && len(s.storagePreimages) > preCommitPreimageLen {
			clear(s.storagePreimages[preCommitPreimageLen:])
			s.storagePreimages = s.storagePreimages[:preCommitPreimageLen]
		}
	}()
	plans, err := s.dirtyAccountCommitPlans()
	if err != nil {
		return tcommon.Hash{}, stats, err
	}
	defer s.releaseAccountCommitPlans(plans)
	stats.Accounts = len(plans)
	stats.Mutations = summarizeCommitMutations(plans)
	commitmentTouchCapacity := 0
	beforeBytes := 0
	for _, plan := range plans {
		if plan == nil || plan.obj == nil {
			continue
		}
		if plan.deleteAccount {
			// Account deletion writes both the account-latest tombstone and
			// its generation row.
			commitmentTouchCapacity += 2
		} else {
			if plan.accountLatestDirty {
				commitmentTouchCapacity++
			}
			if plan.generationDirty {
				commitmentTouchCapacity++
			}
		}
		if plan.kvPlan != nil && len(plan.kvPlan.items) > 0 {
			stats.KVAccounts++
			stats.KVItems += len(plan.kvPlan.items)
			commitmentTouchCapacity += len(plan.kvPlan.items)
			for i := range plan.kvPlan.items {
				entry := &plan.kvPlan.items[i].entry
				if entry.prevLoaded && entry.prevExists {
					beforeBytes += rawdb.StateKVLatestValueSize(entry.prev)
				}
			}
		}
	}
	mark(&stats.Prepare)

	// Register beforeArena cleanup BEFORE commitmentState.finishCommit() so
	// LIFO defer execution always clears touchValues[].before prior to
	// returning any un-transferred buffer to commitmentBeforeArenaPool.
	var beforeArenaPtr *[]byte
	defer func() {
		if beforeArenaPtr != nil {
			releaseCommitmentBeforeArena(beforeArenaPtr)
		}
	}()

	accountKVIndex := s.accountKVIndex()
	generationResolver := accountCommitPlanGenerationResolver(plans)
	var commitmentState *DomainCommitmentState
	if scope != nil {
		commitmentState = scope.commitmentState
		if commitmentState == nil {
			commitmentState = NewDomainCommitmentState(s)
			scope.commitmentState = commitmentState
		}
		commitmentState.resetForCommit(s, generationResolver)
		defer commitmentState.finishCommit()
	} else {
		commitmentState = NewDomainCommitmentStateWithGenerationResolver(s, generationResolver)
		defer commitmentState.finishCommit()
	}
	// The commit plans expose the exact maximum number of distinct commitment
	// touches before any writes begin. Reserve it once instead of growing the
	// per-block mutation map and captured-value slice through multiple sizes.
	commitmentState.reserveTouches(commitmentTouchCapacity)
	var accountKVLatestWriter *accountKVLatestBatch
	var accountKVTemporalTx statedomains.TemporalTx
	if scope != nil {
		if err := scope.prepare(generationResolver, commitmentState, s.changeSet.endTxNum); err != nil {
			return tcommon.Hash{}, stats, err
		}
		accountKVLatestWriter = scope.latestWriter
		accountKVTemporalTx = scope.tx
		defer func() {
			scope.generationResolver = nil
			scope.latestReader.generation = nil
			scope.commitment.current = nil
			commitmentState.latestReader = nil
		}()
	} else {
		accountKVLatestWriter = newAccountKVLatestDomainBatch(accountKVIndex, generationResolver, &s.changeSet, nil)
		tx := statedomains.NewSharedDomainTx(statedomains.SharedDomainTxConfig{
			Latest:          statedomains.NewFlatStoreWithGenerationResolver(accountKVIndex, 0, generationResolver),
			Writer:          accountKVLatestWriter,
			History:         NewDomainHistoryState(s, s.changeSet.endTxNum),
			Commitment:      commitmentState,
			UnindexedWrites: true,
		})
		tx.SetTxNum(s.changeSet.endTxNum)
		defer tx.Close()
		accountKVTemporalTx = tx
	}
	if stats.KVItems > 0 {
		if stx, ok := accountKVTemporalTx.(*statedomains.SharedDomainTx); ok {
			stx.ReserveMutations(stats.KVItems)
		}
	}
	// Tag this block's overlay puts with its number so a later partial flush can
	// prune the entries whose puts become durable, instead of accumulating the
	// whole staged range (the deep async-commit overlay leak). On the fresh-writer
	// path this is harmless: that writer is fully flushed (overlay cleared) below.
	accountKVLatestWriter.commitment = commitmentState
	defer func() { accountKVLatestWriter.commitment = nil }()
	accountKVLatestWriter.commitBlock = opts.BlockNumber
	accountKVLatestWriter.deepAsync = opts.DeepAsync
	var beforeBuf []byte
	if beforeBytes > 0 {
		beforeArenaPtr = borrowCommitmentBeforeArena(beforeBytes)
		beforeBuf = (*beforeArenaPtr)[:0]
	}
	for _, plan := range plans {
		if plan.kvPlan != nil {
			for i := range plan.kvPlan.items {
				item := &plan.kvPlan.items[i]
				if item.entry.prevLoaded {
					var before []byte
					if item.entry.prevExists {
						start := len(beforeBuf)
						beforeBuf = rawdb.AppendStateKVLatestValue(beforeBuf, item.entry.prev)
						before = beforeBuf[start:len(beforeBuf):len(beforeBuf)]
					}
					commitmentState.recordKVLatestBefore(plan.addr, plan.obj.accountKVGeneration, item.domain, item.logicalKey, before, item.entry.prevExists, true, true)
				}
			}
		}
	}
	if beforeArenaPtr != nil {
		*beforeArenaPtr = beforeBuf
	}
	for _, plan := range plans {
		if err := s.applyAccountPlanFlat(plan, accountKVIndex, accountKVTemporalTx); err != nil {
			if scope != nil {
				scope.discard()
			} else {
				s.clearLegacyStorageRowCache()
			}
			return tcommon.Hash{}, stats, err
		}
	}
	mark(&stats.FlatWrite)

	if err := accountKVTemporalTx.Flush(context.Background()); err != nil {
		if scope != nil {
			scope.discard()
		} else {
			s.clearLegacyStorageRowCache()
		}
		return tcommon.Hash{}, stats, err
	}
	if err := s.writeFlatAccountLatestPlans(plans, true, commitmentState, accountKVLatestWriter); err != nil {
		if scope != nil {
			scope.discard()
		} else {
			s.clearLegacyStorageRowCache()
		}
		return tcommon.Hash{}, stats, err
	}
	mark(&stats.AccountTrieUpdate)

	flushedLatest := false
	if opts.FlushLatestDomain != nil && scope != nil {
		if err := opts.FlushLatestDomain(); err != nil {
			scope.discard()
			return tcommon.Hash{}, stats, err
		}
	} else {
		if err := accountKVLatestWriter.flush(); err != nil {
			if scope != nil {
				scope.discard()
			} else {
				s.clearLegacyStorageRowCache()
			}
			return tcommon.Hash{}, stats, err
		}
		flushedLatest = true
	}
	mark(&stats.FlatFlush)

	finalizePlans := func() {
		for _, plan := range plans {
			s.finalizeAccountCommitPlan(plan)
		}
		// Finalize any present-zero storage slots if Commit ran without an
		// intervening FinalizeTransaction call so cached slot.exists matches
		// the deleted physical row on disk.
		s.finalizeTxZeroStorageSlots()
		// Every dirty object has now been finalized (obj.dirty cleared); drop the
		// per-block dirty-address set in one shot, mirroring dirtyWitnesses /
		// txFinalizeDirty. clear() (not reassignment) keeps every cached object's
		// dirtySet back-pointer valid for the next block. No object is marked dirty
		// between dirtyAccountCommitPlans and here, so nothing is lost.
		clear(s.dirtyObjects)
		if len(s.dirtyContractMeta) > 0 {
			clear(s.dirtyContractMeta)
		}
		s.needStorageOptReconcile = false
		s.needContractMetaReconcile = false
		s.systemRewardCycleDataDirty = false
		mark(&stats.Finalize)
	}

	touchBatch, err := commitmentState.latestUpdateBatchFromTouchesSorted(false)
	if err != nil {
		if scope != nil {
			scope.discard()
		} else {
			s.clearLegacyStorageRowCache()
		}
		return tcommon.Hash{}, stats, err
	}
	// Clear d.touchValues[].before BEFORE touchBatch.release() can return
	// beforeArenaPtr to commitmentBeforeArenaPool (both on synchronous fold
	// below and on async CapturedCommit.Release).
	commitmentState.finishCommit()
	if touchBatch != nil {
		touchBatch.beforeArena = beforeArenaPtr
		beforeArenaPtr = nil
		stats.CommitmentUpdates = len(touchBatch.updates)
	}
	preMaterialized := flushedLatest && sameLatestStore(accountKVLatestWriter.index, accountKVIndex)
	if deferFold {
		finalizePlans()
		// Async commit: capture the fold inputs and hand the fold to the commit
		// worker. Reset the journal/snapshots now (the fold reads neither, so
		// this is byte-identical to resetting after the fold) so the reused
		// StateDB can begin the next block. The captured slot is read
		// synchronously by the same goroutine (TakeCapturedFold) before the next
		// block runs, so no cross-block race. originRoot is left unchanged — it
		// is write-only (no read path consumes it), and the worker computes the
		// real root in its own bound layer.
		//
		// deferFold is SINGLE-SHOT: cleared here so it must be re-armed (by
		// CommitStateCapture) for each deferred commit. This is a safety guard —
		// if a block on the reused StateDB ever falls back to the synchronous
		// commit path (e.g. a non-range single-block insert), a leftover sticky
		// deferFold would otherwise make it return a zero root instead of
		// folding. Re-arming per block keeps the async path correct while making
		// any accidental sync commit fold normally.
		var capturedPreimages []StoragePreimageRecord
		var capturedPreimagesPoolPtr *[]StoragePreimageRecord
		var preimageCache *storagePreimageCache
		var canonicalDisk ethdb.KeyValueWriter
		if s.db != nil && s.db.storagePreimages != nil && len(s.storagePreimages) > 0 {
			capturedPreimages, capturedPreimagesPoolPtr = s.takeDeferredCommitStoragePreimages()
			if len(capturedPreimages) > 0 {
				preimageCache = s.db.storagePreimages
				canonicalDisk = s.db.DiskDB()
			}
		}
		captured := &CapturedCommit{
			batch:                   touchBatch,
			identity:                statedomains.CommitmentIdentity{BlockNum: opts.BlockNumber, BlockHash: opts.BlockHash, ParentHash: opts.ParentHash, TxNum: opts.CommitmentTxNum},
			storagePreimages:        capturedPreimages,
			storagePreimagesPoolPtr: capturedPreimagesPoolPtr,
			preimageCache:           preimageCache,
			canonicalDisk:           canonicalDisk,
		}
		if preMaterialized {
			if buf, ok := accountKVIndex.(*blockbuffer.Buffer); ok {
				if layer, active := buf.NewestInflight(); active {
					captured.preMaterialized = true
					captured.preMaterializedBuffer = buf
					captured.preMaterializedLayer = layer
				}
			} else {
				captured.preMaterialized = true
				captured.preMaterializedTarget = accountKVIndex
			}
		}
		s.capturedFold = captured
		if scope != nil && scope.atomicBuffer != nil {
			scope.atomicPending = true
			scope.atomicUnflushed = true
			s.capturedFold.privateScope = scope
			s.capturedFold.privateLayer, _ = scope.atomicBuffer.NewestInflight()
			if deferHistoryWritten && deferHistoryWriter != nil {
				scope.pendingHistory = append(scope.pendingHistory, pendingScopeHistory{
					blockNum: deferHistoryBlockNum,
					writer:   deferHistoryWriter,
				})
			}
		}
		s.resetJournal()
		s.releaseUnusedLoadedAccountProtos()
		s.rotateStateObjectWorkingSet()
		s.kvEntryArena.reset()
		mark(&stats.AccountTrieCommit)
		s.flushStorageObservability()
		return tcommon.Hash{}, stats, nil
	}
	var touchUpdates []rawdb.StateCommitmentUpdate
	if touchBatch != nil {
		touchUpdates = touchBatch.updates
	}
	commitTarget := s.accountKVIndex()
	commitID := statedomains.CommitmentIdentity{BlockNum: opts.BlockNumber, BlockHash: opts.BlockHash, ParentHash: opts.ParentHash, TxNum: opts.CommitmentTxNum}
	var root tcommon.Hash
	if preMaterialized && sameLatestStore(commitTarget, accountKVIndex) {
		root, err = statedomains.ApplyMuHashCommitmentPreMaterialized(commitTarget, touchUpdates, commitID)
	} else {
		root, err = statedomains.ApplyMuHashCommitment(commitTarget, touchUpdates, commitID)
	}
	touchBatch.release()
	if err != nil {
		if scope != nil {
			scope.discard()
		} else {
			s.clearLegacyStorageRowCache()
		}
		return tcommon.Hash{}, stats, err
	}
	var preimageToWrite []pendingStoragePreimageWrite
	var preimageDedupHits int
	var preimageCoord *storagePreimageDiskCoordinator
	var preimageSeq uint64
	var preimageWriteBegun bool
	defer func() {
		if preimageWriteBegun && s.db != nil && s.db.storagePreimages != nil {
			s.db.storagePreimages.abortWrite(preimageCoord, preimageToWrite)
		}
	}()
	usePreimageCache := false
	commitPreimages := s.effectiveCommitStoragePreimages()
	hasPreimages := s.db != nil && s.db.storagePreimages != nil && len(commitPreimages) > 0
	if hasPreimages {
		immediateFlushToCanonicalDisk := scope != nil && scope.atomicBuffer != nil &&
			(opts.FlushLatestDomain == nil || scope.flushRequested) &&
			sameLatestStore(scope.atomicBase, s.db.DiskDB())
		directCanonicalDisk := (scope == nil || scope.atomicBuffer == nil) &&
			sameLatestStore(commitTarget, s.db.DiskDB())
		usePreimageCache = immediateFlushToCanonicalDisk || directCanonicalDisk
		preimageToWrite, preimageDedupHits, preimageCoord, preimageSeq = s.db.storagePreimages.prepareFlush(commitPreimages, usePreimageCache)
		if len(preimageToWrite) == 0 {
			s.db.storagePreimages.abortWrite(preimageCoord, nil)
		} else {
			preimageWriteBegun = true
			if err = writeStoragePreimageRecords(commitTarget, commitPreimages, preimageToWrite); err != nil {
				if scope != nil {
					scope.discard()
				} else {
					s.clearLegacyStorageRowCache()
				}
				return tcommon.Hash{}, stats, err
			}
		}
	}
	if scope != nil && scope.atomicBuffer != nil {
		if deferHistoryWritten && deferHistoryWriter != nil {
			scope.pendingHistory = append(scope.pendingHistory, pendingScopeHistory{
				blockNum: deferHistoryBlockNum,
				writer:   deferHistoryWriter,
			})
		}
		scope.atomicReady = true
		if opts.FlushLatestDomain == nil || scope.flushRequested {
			if err = scope.FlushLatest(); err != nil {
				scope.discard()
				return tcommon.Hash{}, stats, err
			}
		} else {
			// R23-P1-02: Finalized account objects below will outlive this
			// commit while latest rows remain buffered in scope.atomicBuffer.
			scope.atomicUnflushed = true
		}
	}
	finalizePlans()
	if hasPreimages {
		preimageWriteBegun = false
		s.db.storagePreimages.recordFlushed(preimageToWrite, preimageDedupHits, usePreimageCache, preimageCoord, preimageSeq)
	}
	s.originRoot = ethcommon.Hash(root)
	s.resetJournal()
	s.releaseUnusedLoadedAccountProtos()
	s.rotateStateObjectWorkingSet()
	s.kvEntryArena.reset()
	mark(&stats.AccountTrieCommit)
	s.flushStorageObservability()

	return root, stats, nil
}

// CapturedCommit holds the self-contained inputs to a deferred commitment fold:
// the latest-domain updates produced by a block's commit (packed owned keys and
// immutable owned values). It is severable from StateDB and reproduces the
// exact synchronous root, so the async commit
// worker can fold it against a buffer LayerView while the foreground proceeds.
type CapturedCommit struct {
	identity statedomains.CommitmentIdentity
	batch    *commitmentUpdateBatch
	// Only bare-store captures retain a scope. Their owner must join Fold
	// before another Commit/Flush/Close; canonical captures are fully severed.
	privateScope            *CommitScope
	privateLayer            blockbuffer.InflightHandle
	preMaterialized         bool
	preMaterializedTarget   statedomains.CommitmentDB
	preMaterializedBuffer   *blockbuffer.Buffer
	preMaterializedLayer    blockbuffer.InflightHandle
	storagePreimages        []StoragePreimageRecord
	storagePreimagesPoolPtr *[]StoragePreimageRecord
	preimageCache           *storagePreimageCache
	canonicalDisk           ethdb.KeyValueWriter
}

// Fold runs the captured commitment fold against index and returns the root.
// A CapturedCommit is single-use; Fold releases its transient update/key
// storage on both success and failure.
func (c *CapturedCommit) Fold(index statedomains.CommitmentDB) (tcommon.Hash, error) {
	// Every unconsumed capture owns a batch, even for zero touches. A nil
	// batch means Release already ran, so there's no cleanup to defer.
	if c == nil || c.batch == nil {
		return tcommon.Hash{}, errors.New("state: captured commitment already consumed")
	}
	defer c.Release()
	if scope := c.privateScope; scope != nil {
		if err := scope.checkAtomicParent(); err != nil {
			return tcommon.Hash{}, err
		}
		owner, ok := index.(*blockbuffer.Buffer)
		layer, active := scope.atomicBuffer.NewestInflight()
		if !ok || owner != scope.atomicBuffer || scope.atomicClosed || !scope.atomicPending || !active || layer != c.privateLayer {
			return tcommon.Hash{}, errors.New("captured standalone fold has a closed or wrong owner")
		}
	}
	usePreMaterialized := false
	if c.preMaterialized {
		if c.preMaterializedBuffer != nil {
			switch target := index.(type) {
			case *blockbuffer.LayerView:
				if target != nil {
					var want blockbuffer.LayerView
					c.preMaterializedBuffer.ViewLayerInto(c.preMaterializedLayer, &want)
					usePreMaterialized = (*target == want)
				}
			case *blockbuffer.Buffer:
				if target == c.preMaterializedBuffer {
					if activeLayer, active := target.NewestInflight(); active && activeLayer == c.preMaterializedLayer {
						usePreMaterialized = true
					}
				}
			}
		} else if c.preMaterializedTarget != nil && sameLatestStore(index, c.preMaterializedTarget) {
			usePreMaterialized = true
		}
	}
	var (
		root tcommon.Hash
		err  error
	)
	if usePreMaterialized {
		root, err = statedomains.ApplyMuHashCommitmentPreMaterialized(index, c.batch.updates, c.identity)
	} else {
		root, err = statedomains.ApplyMuHashCommitment(index, c.batch.updates, c.identity)
	}
	if err == nil && len(c.storagePreimages) > 0 && c.preimageCache != nil {
		useCache := c.canonicalDisk != nil && sameLatestStore(index, c.canonicalDisk)
		err = c.preimageCache.flushRecords(index, c.storagePreimages, useCache)
	}
	if err == nil && c.privateScope != nil {
		c.privateScope.atomicPending = false
		c.privateScope.atomicReady = true
		c.privateScope.state.originRoot = ethcommon.Hash(root)
		c.privateScope = nil
	}
	return root, err
}

func sameLatestStore(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	return va.Kind() == reflect.Ptr && vb.Kind() == reflect.Ptr && va.Type() == vb.Type() && va.Pointer() == vb.Pointer()
}

// Release drops a captured fold without running it. It is idempotent so the
// worker can defer it across early-failure paths while Fold also releases its
// storage immediately after consumption.
func (c *CapturedCommit) Release() {
	if c == nil {
		return
	}
	// Recycle storagePreimagesPoolPtr independently of c.batch == nil so zero-
	// touch commits, synthetic tests, and double-Release calls stay leak-free
	// and strictly idempotent.
	if c.storagePreimagesPoolPtr != nil {
		releaseStoragePreimageSlice(c.storagePreimagesPoolPtr)
		c.storagePreimagesPoolPtr = nil
	}
	c.storagePreimages = nil
	c.preimageCache = nil
	c.canonicalDisk = nil
	if c.batch != nil {
		c.batch.release()
		c.batch = nil
	}
	c.preMaterialized = false
	c.preMaterializedTarget = nil
	c.preMaterializedBuffer = nil
	c.preMaterializedLayer = blockbuffer.InflightHandle{}
	if c.privateScope != nil {
		c.privateScope.discard()
		c.privateScope = nil
	}
}

// SetDeferFold toggles deferred-fold mode (async commit). When set, the next
// commit captures its fold inputs instead of folding inline; the caller must
// consume them with TakeCapturedFold and run the fold itself (the commit
// worker). The default (false) is the synchronous, byte-identical path.
func (s *StateDB) SetDeferFold(defer_ bool) { s.deferFold = defer_ }

// TakeCapturedFold returns and clears the fold inputs captured by the most
// recent deferred commit, or nil if none. Must be called synchronously by the
// committing goroutine before the next block reuses this StateDB.
func (s *StateDB) TakeCapturedFold() *CapturedCommit {
	c := s.capturedFold
	s.capturedFold = nil
	return c
}

// SetAccountName sets the account name.
func (s *StateDB) SetAccountName(addr tcommon.Address, name string) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldAccountName)
	obj.account.SetAccountName(name)
	obj.markDirty()
}

// GetAccountName returns the account name.
func (s *StateDB) GetAccountName(addr tcommon.Address) string {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return ""
	}
	return obj.account.AccountName()
}

// SetAccountId sets the account ID.
func (s *StateDB) SetAccountId(addr tcommon.Address, id string) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.journalAccountWithMask(addr, obj, localAccFieldAccountId)
	obj.account.SetAccountId(id)
	obj.markDirty()
}

// GetAccountId returns the account ID.
func (s *StateDB) GetAccountId(addr tcommon.Address) string {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return ""
	}
	return obj.account.AccountId()
}

// SetPermissions sets all permissions on the account.
func (s *StateDB) SetPermissions(addr tcommon.Address, owner, witness *corepb.Permission, actives []*corepb.Permission) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	s.recordStateError("writeAccountPermissions", s.writeAccountPermissions(obj, owner, witness, actives))
}

// ApplyDefaultAccountPermissions installs the default Owner permission and a
// default Active[0] permission whose operations bitmap is loaded from
// dp.ActiveDefaultOperations(). Mirrors java-tron AccountCapsule's
// `withDefaultPermission=true` constructor branch (createDefaultOwnerPermission
// + createDefaultActivePermission). The caller is responsible for the
// AllowMultiSign gate. No-op if the account does not exist.
//
// Note: this OVERWRITES any existing Owner / Active permissions; intended use
// is immediately after StateDB.CreateAccount on a freshly-minted account.
func (s *StateDB) ApplyDefaultAccountPermissions(addr tcommon.Address, dp *DynamicProperties) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	owner := types.MakeDefaultOwnerPermission(addr)
	active := types.MakeDefaultActivePermission(addr, dp.ActiveDefaultOperations())
	s.recordStateError("writeAccountPermissions", s.writeAccountPermissions(obj, owner, nil, []*corepb.Permission{active}))
}

// ApplyWitnessPermissions installs the witness permission on addr and
// back-fills default Owner / Active[0] only if they are missing. Mirrors
// java-tron AccountCapsule.setDefaultWitnessPermission. The caller is
// responsible for the AllowMultiSign gate. No-op if the account does not
// exist.
//
// Conditional semantics (java-tron parity):
//   - Witness permission is ALWAYS set/overwritten (default shape).
//   - Owner permission is only set if account.OwnerPermission() == nil.
//   - Active[0] is only appended if len(account.ActivePermission()) == 0.
//
// This preserves any custom Owner/Active permissions the account installed
// via AccountPermissionUpdate before being upgraded to a witness.
func (s *StateDB) ApplyWitnessPermissions(addr tcommon.Address, dp *DynamicProperties) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if err := s.materializeAccountPermissions(obj); err != nil {
		return
	}
	owner := obj.account.OwnerPermission()
	actives := obj.account.ActivePermission()
	witness := types.MakeDefaultWitnessPermission(addr)
	// Owner: only fill if missing.
	if owner == nil {
		owner = types.MakeDefaultOwnerPermission(addr)
	}
	// Active: only fill if list is empty.
	if len(actives) == 0 {
		active := types.MakeDefaultActivePermission(addr, dp.ActiveDefaultOperations())
		actives = []*corepb.Permission{active}
	}
	s.recordStateError("writeAccountPermissions", s.writeAccountPermissions(obj, owner, witness, actives))
}

// GetDelegatedFrozenV2 returns the delegated (outgoing) frozen balance for a resource type.
func (s *StateDB) GetDelegatedFrozenV2(addr tcommon.Address, resourceType corepb.ResourceCode) int64 {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return 0
	}
	if resourceType == corepb.ResourceCode_BANDWIDTH {
		return obj.account.DelegatedFrozenV2BalanceForBandwidth()
	}
	if err := s.materializeAccountResource(obj); err != nil {
		return 0
	}
	return obj.account.DelegatedFrozenV2BalanceForEnergy()
}

// AddDelegatedFrozenV2 adds to the delegated (outgoing) frozen balance for a resource.
func (s *StateDB) AddDelegatedFrozenV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if resourceType == corepb.ResourceCode_BANDWIDTH {
		s.journalAccountWithMask(addr, obj, localAccFieldDelegatedV2Bandwidth)
		obj.account.SetDelegatedFrozenV2BalanceForBandwidth(obj.account.DelegatedFrozenV2BalanceForBandwidth() + amount)
		obj.markDirty()
	} else {
		_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
			obj.account.SetDelegatedFrozenV2BalanceForEnergy(obj.account.DelegatedFrozenV2BalanceForEnergy() + amount)
		})
	}
}

// SubDelegatedFrozenV2 subtracts from the delegated (outgoing) frozen balance
// using Java long arithmetic. Do not clamp: both java-tron undelegation paths
// call AccountCapsule.addDelegatedFrozenV2BalanceFor*(-amount). The per-pair
// record can survive a contract suicide/re-create while the account aggregate
// is reset, in which case Java deliberately persists a negative aggregate.
func (s *StateDB) SubDelegatedFrozenV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if resourceType == corepb.ResourceCode_BANDWIDTH {
		s.journalAccountWithMask(addr, obj, localAccFieldDelegatedV2Bandwidth)
		obj.account.SetDelegatedFrozenV2BalanceForBandwidth(obj.account.DelegatedFrozenV2BalanceForBandwidth() - amount)
		obj.markDirty()
	} else {
		_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
			obj.account.SetDelegatedFrozenV2BalanceForEnergy(obj.account.DelegatedFrozenV2BalanceForEnergy() - amount)
		})
	}
}

// AddAcquiredDelegatedFrozenV2 adds to the acquired (incoming) delegated frozen balance.
func (s *StateDB) AddAcquiredDelegatedFrozenV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if resourceType == corepb.ResourceCode_BANDWIDTH {
		s.journalAccountWithMask(addr, obj, localAccFieldAcquiredDelegatedV2Bandwidth)
		obj.account.SetAcquiredDelegatedFrozenV2BalanceForBandwidth(obj.account.AcquiredDelegatedFrozenV2BalanceForBandwidth() + amount)
		obj.markDirty()
	} else {
		_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
			obj.account.SetAcquiredDelegatedFrozenV2BalanceForEnergy(obj.account.AcquiredDelegatedFrozenV2BalanceForEnergy() + amount)
		})
	}
}

// SubAcquiredDelegatedFrozenV2 subtracts from the acquired (incoming) delegated frozen balance.
func (s *StateDB) SubAcquiredDelegatedFrozenV2(addr tcommon.Address, resourceType corepb.ResourceCode, amount int64) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	if resourceType == corepb.ResourceCode_BANDWIDTH {
		s.journalAccountWithMask(addr, obj, localAccFieldAcquiredDelegatedV2Bandwidth)
		v := obj.account.AcquiredDelegatedFrozenV2BalanceForBandwidth() - amount
		if v < 0 {
			v = 0
		}
		obj.account.SetAcquiredDelegatedFrozenV2BalanceForBandwidth(v)
		obj.markDirty()
	} else {
		_ = s.mutateAccountResource(obj, func(_ *corepb.Account_AccountResource) {
			v := obj.account.AcquiredDelegatedFrozenV2BalanceForEnergy() - amount
			if v < 0 {
				v = 0
			}
			obj.account.SetAcquiredDelegatedFrozenV2BalanceForEnergy(v)
		})
	}
}

// ClearUnfrozenV2 removes all pending unfreeze entries.
func (s *StateDB) ClearUnfrozenV2(addr tcommon.Address) {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted {
		return
	}
	_ = s.clearAccountUnfrozenV2(obj)
}

// getStateObject returns the state object for addr, loading from the flat
// account latest domain.
func (s *StateDB) getStateObject(addr tcommon.Address) *stateObject {
	return s.getStateObjectWithoutAccess(addr)
}

func (s *StateDB) getStateObjectWithoutAccess(addr tcommon.Address) *stateObject {
	// Address byte 20 is uniformly distributed for normal TRON addresses. Check
	// it before the full 21-byte equality so alternating-account workloads pay
	// one byte comparison rather than comparing the common 0x41 prefix first.
	if obj := s.lastStateObject; obj != nil && obj.address[20] == addr[20] && obj.address == addr {
		s.touchRetainedStateObject(obj)
		return obj
	}
	if obj, ok := s.stateObjects[addr]; ok {
		// Heal objects that entered the cache without a back-pointer (Load*
		// hydration, journal-revert re-creation) so their next markDirty records.
		if obj.dirtySet == nil {
			obj.dirtySet = s.dirtyObjects
		}
		s.lastStateObject = obj
		s.touchRetainedStateObject(obj)
		return obj
	}
	if promoted := s.promoteCleanAccount(addr); promoted != nil {
		promoted.dirtySet = s.dirtyObjects
		s.stateObjects[addr] = promoted
		s.lastStateObject = promoted
		s.touchStateObject(promoted)
		stateObjectCacheCleanPromoteCounter.Inc(1)
		return promoted
	}
	if s.Error() != nil {
		return nil
	}
	data, ok, err := s.readStateAccountLatestForHydration(addr)
	var obj *stateObject
	if err != nil {
		s.setError(fmt.Errorf("read rooted account %s: %w", addr.Hex(), err))
		return nil
	}
	if ok {
		ownedData := bytes.Clone(data)
		var accountKVRoot, codeHash tcommon.Hash
		fields, decodeErr := splitStateAccountV3(ownedData)
		if decodeErr != nil {
			s.setError(fmt.Errorf("decode rooted account envelope %s: %w", addr.Hex(), decodeErr))
			return nil
		}
		copy(accountKVRoot[:], fields.accountKVRoot)
		copy(codeHash[:], fields.codeHash)
		acc, decodeErr := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
		if decodeErr != nil {
			s.setError(fmt.Errorf("decode rooted account core %s: %w", addr.Hex(), decodeErr))
			return nil
		}
		if acc.Address() != addr {
			s.setError(fmt.Errorf("rooted account address mismatch: key %s, value %s", addr.Hex(), acc.Address().Hex()))
			return nil
		}
		stateObjectCacheHydrationCounter.Inc(1)
		obj = s.newStateObject(addr, acc)
		// ownedData owns the immutable durable envelope bytes, so slicing
		// fields.accountProto avoids a second heap copy for hot hydration.
		obj.accountProto = fields.accountProto[:len(fields.accountProto):len(fields.accountProto)]
		obj.accountProtoLoaded = true
		obj.blockStartLatest = ownedData
		obj.blockStartLatestExists = true
		obj.blockStartLatestLoaded = true
		obj.accountKVRoot = accountKVRoot
		obj.accountKVGeneration = fields.accountKVGeneration
		obj.accountKVGenerationDirty = false
		obj.codeHash = codeHash
		obj.dirtySet = s.dirtyObjects
	}
	if s.Error() != nil {
		return nil
	}
	if obj == nil {
		return nil
	}
	s.stateObjects[addr] = obj
	s.lastStateObject = obj
	s.loadedAccountProtoObjects = append(s.loadedAccountProtoObjects, obj)
	s.touchStateObject(obj)
	return obj
}

// touchStateObject records obj once in the current block's account working set.
// The common repeated-account path pays only the already-true branch.
func (s *StateDB) touchStateObject(obj *stateObject) {
	if obj == nil || obj.cacheTouched {
		return
	}
	obj.cacheTouched = true
	obj.cacheGeneration = s.stateObjectWorkingGeneration
	s.touchedStateObjects = append(s.touchedStateObjects, obj.address)
	s.touchedStateObjectPtrs = append(s.touchedStateObjectPtrs, obj)
}

// touchRetainedStateObject records the first cross-block reuse before moving
// obj into the current generation. Calls after the first current-block touch
// take the existing cacheTouched fast path and do not update global metrics.
func (s *StateDB) touchRetainedStateObject(obj *stateObject) {
	if obj != nil && !obj.cacheTouched && s.stateObjectWorkingGeneration > obj.cacheGeneration {
		switch s.stateObjectWorkingGeneration - obj.cacheGeneration {
		case 1:
			stateObjectCachePreviousReuseCounter.Inc(1)
		case 2:
			stateObjectCacheOlderReuseCounter.Inc(1)
		case 3:
			stateObjectCacheOldestReuseCounter.Inc(1)
		case 4:
			stateObjectCacheAncientReuseCounter.Inc(1)
		}
	}
	s.touchStateObject(obj)
}

// rotateStateObjectWorkingSet evicts clean accounts whose most recent access
// was four successful blocks ago. All dirty objects have normally been finalized
// before this call. The defensive dirty branch retains an object if a synthetic
// caller violates that lifecycle rather than risking loss of uncommitted state.
func (s *StateDB) rotateStateObjectWorkingSet() {
	expired := s.ancientRetainedStateObjects
	ancient := s.oldestRetainedStateObjects
	oldest := s.olderRetainedStateObjects
	previous := s.retainedStateObjects
	current := s.touchedStateObjects
	currentPtrs := s.touchedStateObjectPtrs
	usePtrs := len(currentPtrs) == len(current)
	expiredGeneration := uint64(0)
	if s.stateObjectWorkingGeneration >= 4 {
		expiredGeneration = s.stateObjectWorkingGeneration - 4
	}
	evictions := int64(0)
	for _, addr := range expired {
		obj := s.stateObjects[addr]
		if obj == nil || obj.cacheGeneration != expiredGeneration {
			continue
		}
		if obj.dirty {
			obj.cacheTouched = true
			obj.cacheGeneration = s.stateObjectWorkingGeneration
			current = append(current, addr)
			if usePtrs {
				currentPtrs = append(currentPtrs, obj)
			}
			continue
		}
		s.settleOversizedStorageSample(addr)
		delete(s.stateObjects, addr)
		if s.lastStateObject == obj {
			s.lastStateObject = nil
		}
		if !s.demoteCleanAccount(addr, obj) {
			clearAccountFrozenBandwidthCache(obj)
			s.releaseStateObject(obj)
		}
		evictions++
	}
	if usePtrs {
		for _, obj := range currentPtrs {
			if obj == nil {
				continue
			}
			// Tier 0 is the smallest cap. Nonzero tiers still need the
			// identity check because effectiveObjectStorageLimits can
			// reset stale promotions even when neither map needs trimming.
			if !obj.dirty && (obj.storageCacheTier != 0 || obj.storageCacheHits >= storageCacheTier1MinHits ||
				len(obj.storage) > storageCacheTier0Cap || len(obj.legacyStorageRows) > storageCacheTier0Cap) &&
				s.stateObjects[obj.address] == obj {
				if obj.storageCacheHits >= storageCacheTier1MinHits {
					s.maybePromoteStorageCacheTier(obj)
				}
				tierCap, keepCap := s.effectiveObjectStorageLimits(obj)
				if len(obj.storage) > tierCap {
					s.trimAndRecordOversizedStorageWithLimits(obj, tierCap, keepCap)
				}
				if len(obj.legacyStorageRows) > tierCap {
					obj.trimLegacyStorageRowsWithKeepCap(tierCap, keepCap)
				}
			}
			obj.cacheTouched = false
		}
	} else {
		for _, addr := range current {
			if obj := s.stateObjects[addr]; obj != nil {
				if !obj.dirty {
					if obj.storageCacheHits >= storageCacheTier1MinHits {
						s.maybePromoteStorageCacheTier(obj)
					}
					tierCap, keepCap := s.effectiveObjectStorageLimits(obj)
					if len(obj.storage) > tierCap {
						s.trimAndRecordOversizedStorageWithLimits(obj, tierCap, keepCap)
					}
					if len(obj.legacyStorageRows) > tierCap {
						obj.trimLegacyStorageRowsWithKeepCap(tierCap, keepCap)
					}
				}
				obj.cacheTouched = false
			}
		}
	}
	if s.stateObjectWorkingGeneration&63 == 63 {
		s.decayPromotedStorageCacheHits()
	}
	s.enforceCachedStorageBudget()
	clear(currentPtrs)
	s.touchedStateObjectPtrs = currentPtrs[:0]
	// Give every sampled key a full four-block window, then settle remaining
	// keys. This also catches object replacements performed indirectly by journal
	// replay without adding work to the hot RevertToSnapshot path.
	s.expireOversizedStorageSamples()
	s.ancientRetainedStateObjects = ancient
	s.oldestRetainedStateObjects = oldest
	s.olderRetainedStateObjects = previous
	s.retainedStateObjects = current
	s.touchedStateObjects = expired[:0]
	s.stateObjectWorkingGeneration++
	stateObjectCacheEvictionCounter.Inc(evictions)
}

// releaseUnusedLoadedAccountProtos drops envelope bytes retained only to avoid
// a same-block pre-image marshal. Mutated accounts clear accountProtoLoaded as
// they journal/invalidate and retain their newly encoded post-image normally.
func (s *StateDB) releaseUnusedLoadedAccountProtos() {
	for _, obj := range s.loadedAccountProtoObjects {
		if obj != nil && obj.accountProtoLoaded {
			obj.accountProto = nil
			obj.accountProtoLoaded = false
		}
	}
	clear(s.loadedAccountProtoObjects)
	s.loadedAccountProtoObjects = s.loadedAccountProtoObjects[:0]
}

// journalAccount records the current state of an account for revert.
// An undo image for AccountStore.delete is not a trie put. If a put
// already owns this snapshot's pre-image, retain that earlier callback.
func (s *StateDB) journalDeleteAccount(addr tcommon.Address, obj *stateObject) {
	pos := s.journal.length()
	s.journalAccount(addr, obj)
	if s.journal.length() > pos {
		if change, ok := s.journal.entries[pos].(*accountChange); ok {
			change.deleteOnly = true
		}
	}
}

func (s *StateDB) journalAccount(addr tcommon.Address, obj *stateObject) {
	s.journalAccountPreimageWithMask(addr, obj, localAccFieldFull)
}

func (s *StateDB) journalAccountWithMask(addr tcommon.Address, obj *stateObject, fieldMask uint32) {
	s.journalAccountPreimageWithMask(addr, obj, fieldMask)
}

// journalAccountPreimage performs the canonical undo/history work without
// classifying the mutation as a full-account access. Scalar setters use this
// path when temporal history requires accountChange bytes but their exact
// transaction field writes have already been recorded inline.
func (s *StateDB) journalAccountPreimage(addr tcommon.Address, obj *stateObject) {
	s.journalAccountPreimageWithMask(addr, obj, localAccFieldFull)
}

func (s *StateDB) journalAccountPreimageWithMask(addr tcommon.Address, obj *stateObject, fieldMask uint32) {
	prevSynthCand := isSyntheticOwnerAccountCandidate(obj)
	unpublishedSynth := s.isUnpublishedSyntheticOwner(addr, obj)
	prevDirty := false
	prevAccountDirty := false
	prevCodeDirty := false
	prevGenDirty := false
	var prevLocalAccountFields uint32
	if obj != nil {
		prevDirty = obj.dirty
		prevAccountDirty = obj.accountDirty
		prevCodeDirty = obj.codeDirty
		prevGenDirty = obj.accountKVGenerationDirty
		prevLocalAccountFields = obj.localAccountFields
	}
	if obj != nil && obj.account != nil {
		obj.accountDirty = true
		obj.localAccountFields |= fieldMask
	}
	if boundary, ok := s.accountJournalBoundary(); ok {
		if pos, exists := s.accountJournalPos[addr]; exists && pos >= boundary && pos < s.journal.length() {
			switch change := s.journal.entries[pos].(type) {
			case accountChange:
				if change.address == addr {
					if obj != nil {
						change.newLocalAccountFields = obj.localAccountFields
					} else {
						change.newLocalAccountFields |= fieldMask
					}
					s.journal.entries[pos] = change
					obj.invalidateAccountProto()
					return
				}
			case *accountChange:
				if change != nil && change.address == addr {
					if obj != nil {
						change.newLocalAccountFields = obj.localAccountFields
					} else {
						change.newLocalAccountFields |= fieldMask
					}
					obj.invalidateAccountProto()
					return
				}
			}
		}
	}
	var prev []byte
	var prevLatest []byte
	var prevProtoLoaded bool
	var prevArena bool
	if obj != nil && obj.account != nil {
		prevProtoLoaded = obj.accountProtoLoaded
		var err error
		if obj.accountProto != nil && types.IsAccountStorageCoreV4(obj.accountProto) {
			prev = obj.accountProto
		} else {
			var scratch [256]byte
			encoded, encErr := obj.account.AppendStorageCoreV4(scratch[:0], addr)
			err = encErr
			if err == nil && len(encoded) > 0 {
				buf := s.journalLatestArena.alloc(len(encoded))
				copy(buf, encoded)
				prev = buf[:len(encoded):len(encoded)]
				prevArena = true
			}
		}
		if err == nil && !obj.deleted && !obj.selfDestructed && !unpublishedSynth {
			size := stateAccountV5EncodedSize(prev, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
			buf := s.journalLatestArena.alloc(size)
			prevLatest = appendStateAccountV3Fields(buf[:0], StateAccountVersion, prev, EmptyKVRoot, obj.accountKVGeneration, obj.codeHash)
			prevLatest = prevLatest[:len(prevLatest):len(prevLatest)]
		}
		obj.invalidateAccountProto()
	}
	pos := s.journal.length()
	entry := s.journal.allocAccountChange(
		addr,
		prev,
		prevLatest,
		prevProtoLoaded,
		obj != nil && obj.deleted,
		obj != nil && obj.created,
		obj != nil && obj.selfDestructed,
	)
	entry.prevArena = prevArena
	entry.hasPrevDirty = true
	entry.prevDirty = prevDirty
	entry.prevAccountDirty = prevAccountDirty
	entry.prevCodeDirty = prevCodeDirty
	entry.prevGenDirty = prevGenDirty
	entry.prevLocalAccountFields = prevLocalAccountFields
	entry.prevSyntheticCandidate = prevSynthCand
	if obj != nil {
		entry.newLocalAccountFields = obj.localAccountFields
	} else {
		entry.newLocalAccountFields = fieldMask
	}
	s.journal.append(entry)
	if len(s.snapshots) > 0 {
		if s.accountJournalPos == nil {
			s.accountJournalPos = make(map[tcommon.Address]int)
		}
		s.accountJournalPos[addr] = pos
	}
}

// journalAccountScalars records a structured pre-image for balance/resource
// fields when temporal history is disabled. History capture must retain the
// complete deterministic Account and flat-envelope bytes for every tx, so it
// intentionally falls back to journalAccount unchanged.
func (s *StateDB) journalAccountScalars(addr tcommon.Address, obj *stateObject) {
	s.journalAccountScalarField(addr, obj, localAccFieldFull)
}

func (s *StateDB) journalAccountScalarField(addr tcommon.Address, obj *stateObject, fieldMask uint32) {
	if s.changeSet.enabled || s.mustRecordReplayableTemporalHistory() {
		s.journalAccountPreimageWithMask(addr, obj, fieldMask)
		return
	}
	if obj == nil || obj.account == nil {
		return
	}
	prevDirty := obj.dirty
	prevAccountDirty := obj.accountDirty
	prevLocalAccountFields := obj.localAccountFields
	obj.accountDirty = true
	obj.localAccountFields |= fieldMask
	if boundary, ok := s.accountJournalBoundary(); ok {
		if pos, exists := s.accountJournalPos[addr]; exists && pos >= boundary && pos < s.journal.length() {
			switch change := s.journal.entries[pos].(type) {
			case accountChange:
				if change.address == addr {
					change.newLocalAccountFields = obj.localAccountFields
					s.journal.entries[pos] = change
					obj.invalidateAccountProto()
					return
				}
			case *accountChange:
				if change != nil && change.address == addr {
					change.newLocalAccountFields = obj.localAccountFields
					obj.invalidateAccountProto()
					return
				}
			case *accountScalarChange:
				if change.address == addr {
					change.newLocalAccountFields = obj.localAccountFields
					obj.invalidateAccountProto()
					return
				}
			}
		}
	}
	pb := obj.account.Proto()
	change := s.journal.allocAccountScalarChange()
	change.address = addr
	change.prevProto = obj.accountProto
	change.prevProtoLoaded = obj.accountProtoLoaded
	change.accountType = pb.Type
	change.balance = pb.Balance
	change.allowance = pb.Allowance
	change.latestWithdrawTime = pb.LatestWithdrawTime
	change.netUsage = pb.NetUsage
	change.latestOperationTime = pb.LatestOprationTime
	change.latestConsumeTime = pb.LatestConsumeTime
	change.freeNetUsage = pb.FreeNetUsage
	change.latestConsumeFreeTime = pb.LatestConsumeFreeTime
	change.netWindowSize = pb.NetWindowSize
	change.netWindowOptimized = pb.NetWindowOptimized
	change.hasPrevDirty = true
	change.prevDirty = prevDirty
	change.prevAccountDirty = prevAccountDirty
	change.prevLocalAccountFields = prevLocalAccountFields
	change.newLocalAccountFields = obj.localAccountFields
	pos := s.journal.length()
	s.journal.append(change)
	if len(s.snapshots) > 0 {
		if s.accountJournalPos == nil {
			s.accountJournalPos = make(map[tcommon.Address]int)
		}
		s.accountJournalPos[addr] = pos
	}
	obj.invalidateAccountProto()
}

func (s *StateDB) effectiveCollectedWatermark() int {
	mark := s.changeSet.flushedJournalMark
	if s.changeSet.collectedOverlay != nil && s.changeSet.collectedOverlay.validAtMark > mark {
		mark = s.changeSet.collectedOverlay.validAtMark
	}
	if s.changeSet.hasPendingCollected && !s.changeSet.pendingIsEarlierPreview && s.changeSet.pendingCollectEnd > mark {
		mark = s.changeSet.pendingCollectEnd
	}
	return mark
}

// accountJournalBoundary returns the earliest journal position whose account
// pre-images still belong to the current rollback/history interval. Snapshot
// boundaries protect nested TVM calls. The temporal-history mark (including
// independent collection boundaries, R12-P2-04) advances after each transaction
// is collected or published, so a later mutation must append a new accountChange
// even if an older live snapshot still covers the address.
func (s *StateDB) accountJournalBoundary() (int, bool) {
	if len(s.snapshots) == 0 {
		return 0, false
	}
	boundary := s.snapshots[len(s.snapshots)-1]
	if s.changeSet.enabled && !s.changeSet.captureAtCommit {
		if s.changeSet.journalMark > boundary {
			boundary = s.changeSet.journalMark
		}
		if watermark := s.effectiveCollectedWatermark(); watermark > boundary {
			boundary = watermark
		}
	}
	// R18-P2-05: Enforce published, reverted, reconstructed, and unpublished
	// stage boundaries even while the replaceable writer is temporarily nil.
	if s.domainPublishCheckpoint.valid && s.domainPublishCheckpoint.publishedMark > boundary {
		boundary = s.domainPublishCheckpoint.publishedMark
	}
	if s.domainCaptureRevertedPastAccepted && s.domainCaptureRevertedToMark > boundary {
		boundary = s.domainCaptureRevertedToMark
	}
	if s.domainCaptureReconstructPending && s.domainCaptureReconstructStartMark > boundary {
		boundary = s.domainCaptureReconstructStartMark
	}
	if s.domainCaptureHasUnpublishedStage && s.domainCaptureUnpublishedStageStartMark > boundary {
		boundary = s.domainCaptureUnpublishedStageStartMark
	}
	return boundary, true
}

// hasJournaledAccount reports whether addr already has a live (un-reverted)
// Account journal entry in the current block journal. No-op scalar/energy
// setters use this to skip redundant journaling while still guaranteeing that
// JavaAccountStateRoot observes every touched account, even on synthetic
// zero-timestamp chains or after an earlier reverted transaction.
func (s *StateDB) hasJournaledAccount(addr tcommon.Address) bool {
	if s == nil || len(s.accountJournalPos) == 0 {
		return false
	}
	pos, exists := s.accountJournalPos[addr]
	if !exists || pos < 0 || pos >= s.journal.length() {
		return false
	}
	switch change := s.journal.entries[pos].(type) {
	case accountChange:
		return change.address == addr
	case *accountChange:
		return change != nil && change.address == addr
	case *accountScalarChange:
		return change != nil && change.address == addr
	default:
		return false
	}
}

// effectiveCommitStoragePreimages filters out rollback-only terminal-delete
// preimages whose specific deletion was never reverted (R15-P3-01, R16-P3-01,
// R16-P3-02), while returning s.storagePreimages directly with zero
// allocations in the common path.
func (s *StateDB) effectiveCommitStoragePreimages() []StoragePreimageRecord {
	if s == nil || len(s.storagePreimages) == 0 {
		return nil
	}
	hasDrop := false
	for i := range s.storagePreimages {
		if s.storagePreimages[i].terminalDeleteRollbackOnly {
			hasDrop = true
			break
		}
	}
	if !hasDrop {
		return s.storagePreimages
	}
	out := make([]StoragePreimageRecord, 0, len(s.storagePreimages))
	for i := range s.storagePreimages {
		rec := s.storagePreimages[i]
		if rec.terminalDeleteRollbackOnly {
			continue
		}
		out = append(out, rec)
	}
	return out
}

func (s *StateDB) resetJournal() {
	s.PrepareForNextBlock()
	s.journal.reset()
	s.journalLatestArena.reset()
	s.copiedPublished = nil
	s.domainCaptureRevertedPastAccepted = false
	s.domainCaptureRevertedAcceptedMark = 0
	s.domainCaptureRevertedToMark = 0
	s.domainCaptureReconstructPending = false
	s.domainCaptureReconstructStartMark = 0
	s.domainCaptureHasUnpublishedStage = false
	s.domainCaptureUnpublishedStageStartMark = 0
	s.domainCaptureUnpublishedStageEpoch = 0
	s.domainCaptureActiveStage = nil
	s.domainCaptureActiveStageRev = 0
	s.domainCaptureSinglePassActive = false
	s.domainCapturePendingPackedTransfer = false
	s.domainPublishCheckpoint = domainCapturePublishCheckpoint{}
	s.domainCaptureStaleFast = nil
	s.domainCaptureStaleFallback = nil
	s.domainCaptureStaleWorkVisits = 0
	s.domainCapturePublishedNoJournal = false
	s.domainCaptureAdoptedCopiedPrefix = false
	s.hasDisabledCaptureUnreplayableMark = false
	s.disabledCaptureUnreplayableMark = 0
	s.disabledCaptureUnreplayableNoJournal = false
	s.copiedUnpublishedUnreplayable = false
	s.copiedFromTemporalCapture = false
	s.copiedHasUnpublishedStage = false
	s.copiedFromUnflushedAtomicScope = false
	if len(s.copiedUnpublishedJournal) > 0 {
		clear(s.copiedUnpublishedJournal)
		s.copiedUnpublishedJournal = s.copiedUnpublishedJournal[:0]
	}
	if len(s.copiedUnpublishedNoJournalAccounts) > 0 {
		clear(s.copiedUnpublishedNoJournalAccounts)
		s.copiedUnpublishedNoJournalAccounts = s.copiedUnpublishedNoJournalAccounts[:0]
	}
	if len(s.copiedUnpublishedNoJournalKVs) > 0 {
		clear(s.copiedUnpublishedNoJournalKVs)
		s.copiedUnpublishedNoJournalKVs = s.copiedUnpublishedNoJournalKVs[:0]
	}
	if len(s.domainChangeNoJournalAccounts) > 0 {
		clear(s.domainChangeNoJournalAccounts)
		s.domainChangeNoJournalAccounts = s.domainChangeNoJournalAccounts[:0]
	}
	if len(s.domainChangeNoJournalKVs) > 0 {
		clear(s.domainChangeNoJournalKVs)
		s.domainChangeNoJournalKVs = s.domainChangeNoJournalKVs[:0]
	}
	s.clearStageRetainedNoJournalTouches()
	s.snapshots = s.snapshots[:0]
	clear(s.balanceTraceSnapshots)
	s.balanceTraceSnapshots = s.balanceTraceSnapshots[:0]
	clear(s.accountJournalPos)
	s.resetStoragePreimages()
}

// journalWitness records the current witness state for revert.
func (s *StateDB) journalWitness(addr tcommon.Address) {
	existing := s.witnesses[addr]
	var prev *types.Witness
	if existing != nil {
		prev = existing.Copy()
	}
	_, wasDirty := s.dirtyWitnesses[addr]
	s.journal.append(witnessChange{
		wasDirty: wasDirty,
		address:  addr,
		prev:     prev,
	})
}

// LoadedContractAddresses returns a deterministically sorted slice of distinct
// non-system contract addresses currently loaded in this StateDB's working set,
// omitting any addresses listed in exclude. It is intended for post-execution
// call-graph learning on disposable RPC constant-call / trace copies and has
// zero cost on block execution paths.
func (s *StateDB) LoadedContractAddresses(exclude ...tcommon.Address) []tcommon.Address {
	if s == nil || len(s.stateObjects) == 0 {
		return nil
	}
	var out []tcommon.Address
	for addr, obj := range s.stateObjects {
		if addr == (tcommon.Address{}) || addr == tcommon.SystemAccountAddress {
			continue
		}
		if obj == nil || obj.deleted {
			continue
		}
		isContract := obj.contractMeta != nil ||
			(obj.contractRuntimeLoaded && obj.contractRuntimeExists) ||
			len(obj.code) > 0 ||
			len(obj.codeReadOnly) > 0 ||
			(obj.codeHash != (tcommon.Hash{}) && obj.codeHash != emptyCodeHash) ||
			(obj.account != nil && obj.account.Type() == corepb.AccountType_Contract)
		if !isContract {
			continue
		}
		excluded := false
		for _, ex := range exclude {
			if addr == ex {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}
		out = append(out, addr)
	}
	if len(out) > 1 {
		slices.SortFunc(out, func(a, b tcommon.Address) int {
			return bytes.Compare(a[:], b[:])
		})
	}
	return out
}
