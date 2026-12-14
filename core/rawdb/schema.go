package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// PhysicalKeyFamily is a low-cardinality classification of persisted rawdb
// keys. It is intentionally schema-owned: diagnostics outside rawdb must not
// duplicate physical prefixes merely to attribute write amplification.
type PhysicalKeyFamily uint8

const (
	PhysicalKeyFamilyOther PhysicalKeyFamily = iota
	PhysicalKeyFamilyCommitment
	PhysicalKeyFamilyAccountLatest
	PhysicalKeyFamilyKVLatest
	PhysicalKeyFamilyKVGeneration
	PhysicalKeyFamilyStateCode
	PhysicalKeyFamilyStoragePreimage
	PhysicalKeyFamilyStateTxRange
	PhysicalKeyFamilyStateChangeSet
	PhysicalKeyFamilyStateChangeIndex
	PhysicalKeyFamilyStagedBody
	PhysicalKeyFamilyBlockBody
	PhysicalKeyFamilyTransactionIndex
	PhysicalKeyFamilyTransactionHistory
	PhysicalKeyFamilyChainMetadata
	PhysicalKeyFamilyCount
)

// PhysicalKeyFamilyName returns the stable metric suffix for a key family.
func PhysicalKeyFamilyName(family PhysicalKeyFamily) string {
	switch family {
	case PhysicalKeyFamilyCommitment:
		return "commitment"
	case PhysicalKeyFamilyAccountLatest:
		return "account_latest"
	case PhysicalKeyFamilyKVLatest:
		return "kv_latest"
	case PhysicalKeyFamilyKVGeneration:
		return "kv_generation"
	case PhysicalKeyFamilyStateCode:
		return "state_code"
	case PhysicalKeyFamilyStoragePreimage:
		return "storage_preimage"
	case PhysicalKeyFamilyStateTxRange:
		return "state_tx_range"
	case PhysicalKeyFamilyStateChangeSet:
		return "state_changeset"
	case PhysicalKeyFamilyStateChangeIndex:
		return "state_change_index"
	case PhysicalKeyFamilyStagedBody:
		return "staged_body"
	case PhysicalKeyFamilyBlockBody:
		return "block_body"
	case PhysicalKeyFamilyTransactionIndex:
		return "transaction_index"
	case PhysicalKeyFamilyTransactionHistory:
		return "transaction_history"
	case PhysicalKeyFamilyChainMetadata:
		return "chain_metadata"
	default:
		return "other"
	}
}

// PhysicalSpaceRange describes one fixed key range selected for SST space
// observation. Start and End delimit a half-open logical family range. Pebble's
// EstimateDiskUsage treats End as inclusive and counts overlapping data blocks,
// so the resulting byte estimates are conservative and not strictly additive.
// These selected families do not cover every rawdb or legacy keyspace.
type PhysicalSpaceRange struct {
	Name       string
	Start, End []byte
}

// DirectHistoryRanges defines the fixed physical partition of historical state
// rows. The stage progress row is an exact singleton; other stage metadata stays
// in the hot database. Returned bounds are independently owned and half-open.
func DirectHistoryRanges() []PhysicalSpaceRange {
	groups := [...]struct {
		name   string
		prefix []byte
	}{
		{"state_changeset", stateChangeSetPrefix},
		{"state_tx_range", stateTxRangePrefix},
		{"state_history_chunk", stateHistorySharedChunkPrefix},
		{"state_history_chunk_bucket", stateHistorySharedBucketPrefix},
		{"state_change_posting", stateChangePostingPrefix},
		{"state_change_posting_v4", stateChangePostingV4Prefix},
		{"state_change_directory", stateChangeKeyDirectoryPrefix},
		{"state_change_owner_spans", stateChangeOwnerSpansPrefix},
		{"state_history_index_meta", stateHistoryIndexMetaPrefix},
	}
	ranges := make([]PhysicalSpaceRange, 0, len(groups)+1)
	for _, group := range groups {
		ranges = append(ranges, PhysicalSpaceRange{Name: group.name, Start: bytes.Clone(group.prefix), End: prefixUpperBound(group.prefix)})
	}
	key := stageProgressKey(StageStateHistoryIndex)
	ranges = append(ranges, PhysicalSpaceRange{Name: "state_history_index_progress", Start: key, End: append(bytes.Clone(key), 0)})
	return ranges
}

// IsDirectHistoryKey reports the schema-owned location of one physical key.
func IsDirectHistoryKey(key []byte) bool {
	// Keep byte-key reads borrowed: converting a complete physical key to an
	// owned string here allocates for every long SLOAD/commitment point read.
	return bytes.HasPrefix(key, stateChangeSetPrefix) ||
		bytes.HasPrefix(key, stateTxRangePrefix) ||
		bytes.HasPrefix(key, stateHistorySharedChunkPrefix) ||
		bytes.HasPrefix(key, stateHistorySharedBucketPrefix) ||
		bytes.HasPrefix(key, stateChangePostingPrefix) ||
		bytes.HasPrefix(key, stateChangePostingV4Prefix) ||
		bytes.HasPrefix(key, stateChangeKeyDirectoryPrefix) ||
		bytes.HasPrefix(key, stateChangeOwnerSpansPrefix) ||
		bytes.HasPrefix(key, stateHistoryIndexMetaPrefix) ||
		bytes.Equal(key, []byte(stageProgressPrefixString+string(StageStateHistoryIndex)))
}

// directHistoryPrefixPartition proves whether the entire cursor prefix range
// belongs to one engine. A prefix containing the exact history stage singleton
// can also contain hot extensions, so it must keep both cursors.
func directHistoryPrefixPartition(prefix []byte) (history, exclusive bool) {
	for _, family := range [...][]byte{
		stateChangeSetPrefix, stateTxRangePrefix, stateHistorySharedChunkPrefix,
		stateHistorySharedBucketPrefix, stateChangePostingPrefix, stateChangePostingV4Prefix, stateChangeKeyDirectoryPrefix, stateChangeOwnerSpansPrefix, stateHistoryIndexMetaPrefix,
	} {
		if bytes.HasPrefix(prefix, family) {
			return true, true
		}
		if bytes.HasPrefix(family, prefix) {
			return false, false
		}
	}
	if bytes.HasPrefix([]byte(stageProgressPrefixString+string(StageStateHistoryIndex)), prefix) {
		return false, false
	}
	return false, true
}

func isDirectHistoryKeyString(key string) bool {
	return strings.HasPrefix(key, string(stateChangeSetPrefix)) ||
		strings.HasPrefix(key, string(stateTxRangePrefix)) ||
		strings.HasPrefix(key, string(stateHistorySharedChunkPrefix)) ||
		strings.HasPrefix(key, string(stateHistorySharedBucketPrefix)) ||
		strings.HasPrefix(key, string(stateChangePostingPrefix)) ||
		strings.HasPrefix(key, string(stateChangePostingV4Prefix)) ||
		strings.HasPrefix(key, string(stateChangeKeyDirectoryPrefix)) ||
		strings.HasPrefix(key, string(stateChangeOwnerSpansPrefix)) ||
		strings.HasPrefix(key, string(stateHistoryIndexMetaPrefix)) ||
		key == stageProgressPrefixString+string(StageStateHistoryIndex)
}

// DirectHistoryLegacyStagingMetadataRange selects the obsolete routing and
// staging namespace for offline conversion only.
func DirectHistoryLegacyStagingMetadataRange() PhysicalSpaceRange {
	return PhysicalSpaceRange{Name: "legacy_history_staging", Start: bytes.Clone(historyStagingMetadataPrefix), End: prefixUpperBound(historyStagingMetadataPrefix)}
}

// DirectHistoryLayoutInitialized checks the fixed-format offline conversion
// marker. It does not inspect or certify history contents.
func DirectHistoryLayoutInitialized(db ethdb.KeyValueReader) (bool, error) {
	value, present, err := readPresentValue(db, directHistoryLayoutKey, "direct history layout")
	if err != nil || !present {
		return false, err
	}
	if !bytes.Equal(value, []byte{1}) {
		return false, errors.New("rawdb: unsupported direct history layout marker")
	}
	return true, nil
}

func MarkDirectHistoryLayout(db ethdb.KeyValueWriter) error {
	return db.Put(directHistoryLayoutKey, []byte{1})
}

// LegacyHistoryPayloadPrefix selects one old epoch for the offline converter.
func LegacyHistoryPayloadPrefix(epoch uint64) []byte {
	return historyStagingPayloadEpochPrefix(epoch)
}

// DecodeLegacyHistoryPayloadKey removes an old epoch namespace and returns an
// independently owned direct-history key.
func DecodeLegacyHistoryPayloadKey(epoch uint64, key []byte) ([]byte, error) {
	prefix := historyStagingPayloadEpochPrefix(epoch)
	if !bytes.HasPrefix(key, prefix) || !IsDirectHistoryKey(key[len(prefix):]) {
		return nil, errors.New("rawdb: invalid legacy history payload key")
	}
	return bytes.Clone(key[len(prefix):]), nil
}

// DiskSpaceObservationRanges returns independently owned bounds for the thirteen
// primary hot database families. Keeping the prefixes here makes the physical
// layout a schema concern; collectors must not reconstruct it themselves.
func DiskSpaceObservationRanges() []PhysicalSpaceRange {
	groups := [...]struct {
		name   string
		prefix []byte
	}{
		{"account_latest", stateAccountLatestPrefix},
		{"account_kv_latest", stateKVLatestPrefix},
		{"kv_generation", stateKVGenerationPrefix},
		{"state_code", stateCodePrefix},
		{"storage_preimage", stateStoragePreimagePrefix},
		// Includes legacy branches, generation-specific deltas, commitment
		// domain rows, and the base/rotation/engine singleton markers.
		{"commitment", []byte("state-commitment-")},
		{"state_changeset", stateChangeSetPrefix},
		// Includes posting and key-directory rows, but not "state-changeset-".
		{"state_change_index", []byte("state-change-")},
		{"state_tx_range", stateTxRangePrefix},
		{"staged_body", syncStagedBlockPrefix},
		{"block_body", blockPrefix},
		{"transaction_index", txPrefix},
		// The existing "ti-" and "tib-" receipt families share [ti, tj).
		{"transaction_receipts", []byte("ti")},
	}
	ranges := make([]PhysicalSpaceRange, len(groups))
	for i, group := range groups {
		ranges[i] = PhysicalSpaceRange{
			Name:  group.name,
			Start: append([]byte(nil), group.prefix...),
			End:   prefixUpperBound(group.prefix),
		}
	}
	return ranges
}

// HotMaintenanceRanges is the schema-owned allowlist for offline physical-only
// compaction. A range name never grants permission to delete logical keys.
// Callers must keep unknown/unclassified keys and staging metadata intact.
func HotMaintenanceRanges() []PhysicalSpaceRange {
	groups := [...]struct {
		name   string
		prefix []byte
	}{
		{"state_changeset", stateChangeSetPrefix},
		{"state_history_chunk", stateHistorySharedChunkPrefix},
		{"state_history_chunk_bucket", stateHistorySharedBucketPrefix},
		{"state_change_posting", stateChangePostingPrefix},
		{"state_change_posting_v4", stateChangePostingV4Prefix},
		{"state_change_directory", stateChangeKeyDirectoryPrefix},
		{"state_change_owner_spans", stateChangeOwnerSpansPrefix},
		{"state_kv_latest", stateKVLatestPrefix},
		{"state_kv_generation", stateKVGenerationPrefix},
		{"state_account_latest", stateAccountLatestPrefix},
		{"state_storage_preimage", stateStoragePreimagePrefix},
		{"commitment_branch", stateCommitmentBranchPrefix},
		{"commitment_branch_delta", stateCommitmentBranchDeltaPrefix},
		{"commitment_domain", stateCommitmentDomainPrefix},
		{"commitment_head", stateMuHashCommitmentHeadKey},
		{"transaction_info", txInfoPrefix},
		{"transaction_info_block", txInfoBlockPrefix},
		{"transaction_index", txPrefix},
		{"block_body", blockPrefix},
	}
	ranges := make([]PhysicalSpaceRange, len(groups))
	for i, group := range groups {
		ranges[i] = PhysicalSpaceRange{Name: group.name, Start: append([]byte(nil), group.prefix...), End: prefixUpperBound(group.prefix)}
	}
	return ranges
}

// HotMaintenanceDiagnosticRanges grants read-only bounded inventory over the
// large history payload families and metadata. These names never grant a
// logical delete or compaction permission.
func HotMaintenanceDiagnosticRanges() []PhysicalSpaceRange {
	groups := [...]struct {
		name   string
		prefix []byte
	}{
		{"state_history_chunk", stateHistorySharedChunkPrefix},
		{"state_history_chunk_bucket", stateHistorySharedBucketPrefix},
		{"history_staging_metadata", historyStagingMetadataPrefix},
	}
	ranges := make([]PhysicalSpaceRange, len(groups))
	for i, group := range groups {
		ranges[i] = PhysicalSpaceRange{Name: group.name, Start: append([]byte(nil), group.prefix...), End: prefixUpperBound(group.prefix)}
	}
	return ranges
}

// HotMaintenanceCanaryRanges selects current-state prefixes for bounded
// read-only value sampling before and after a physical maintenance rewrite.
func HotMaintenanceCanaryRanges() []PhysicalSpaceRange {
	return []PhysicalSpaceRange{
		{Name: "state_account_latest", Start: append([]byte(nil), stateAccountLatestPrefix...), End: prefixUpperBound(stateAccountLatestPrefix)},
		{Name: "state_kv_latest", Start: append([]byte(nil), stateKVLatestPrefix...), End: prefixUpperBound(stateKVLatestPrefix)},
	}
}

// ClassifyPhysicalKeyString assigns a rawdb key to one stable storage family.
// String input lets blockbuffer classify its already-owned immutable map keys
// without allocating []byte wrappers on the flush path.
func ClassifyPhysicalKeyString(key string) PhysicalKeyFamily {
	switch {
	case key == string(stateGenesisRecipeKey), key == string(stateMuHashCommitmentHeadKey),
		key == string(stateCommitmentRestoreMarkerKey), key == string(stateCommitmentUnwindCleanupKey),
		strings.HasPrefix(key, CommitmentBranchKeyPrefix),
		strings.HasPrefix(key, CommitmentBranchDeltaKeyPrefix),
		key == CommitmentBranchBaseKey,
		key == CommitmentBranchRotationKey,
		strings.HasPrefix(key, "state-commitment-domain-v1-"):
		return PhysicalKeyFamilyCommitment
	case strings.HasPrefix(key, "state-account-latest-v1-"):
		return PhysicalKeyFamilyAccountLatest
	case len(key) != common.HashLength && strings.HasPrefix(key, string(stateKVLatestPrefix)):
		return PhysicalKeyFamilyKVLatest
	case strings.HasPrefix(key, "state-kv-generation-v2-"):
		return PhysicalKeyFamilyKVGeneration
	case strings.HasPrefix(key, "state-code-v1-"):
		return PhysicalKeyFamilyStateCode
	case strings.HasPrefix(key, "sp1-"):
		return PhysicalKeyFamilyStoragePreimage
	case strings.HasPrefix(key, "state-tx-range-v1-"):
		return PhysicalKeyFamilyStateTxRange
	case strings.HasPrefix(key, "state-changeset-v2-"):
		return PhysicalKeyFamilyStateChangeSet
	case strings.HasPrefix(key, "state-change-posting-v3-"),
		strings.HasPrefix(key, "state-change-posting-v4-"),
		strings.HasPrefix(key, "state-change-keys-v3-"),
		strings.HasPrefix(key, string(stateChangeOwnerSpansPrefix)),
		strings.HasPrefix(key, string(stateHistoryIndexMetaPrefix)):
		return PhysicalKeyFamilyStateChangeIndex
	case strings.HasPrefix(key, "sync-staged-block-v1-"):
		return PhysicalKeyFamilyStagedBody
	case strings.HasPrefix(key, "b-"):
		return PhysicalKeyFamilyBlockBody
	case strings.HasPrefix(key, "tx-"):
		return PhysicalKeyFamilyTransactionIndex
	case strings.HasPrefix(key, "ti-"), strings.HasPrefix(key, "tib-"):
		return PhysicalKeyFamilyTransactionHistory
	case key == "LastBlock", key == "LastSolidBlock", key == "total-tx-count",
		key == "execution-safety-incident-v1", key == "execution-safety-qualified-v1",
		strings.HasPrefix(key, "bh-"), strings.HasPrefix(key, "bnh-"),
		strings.HasPrefix(key, "bsr-"), strings.HasPrefix(key, "tps-"),
		strings.HasPrefix(key, stageProgressPrefixString):
		return PhysicalKeyFamilyChainMetadata
	default:
		return PhysicalKeyFamilyOther
	}
}

// Commitment branch prefixes are exported for blockbuffer's physical-family
// classifier and parent cache. The legacy v1 keyspace remains the default until
// a hash-bound base marker activates a generation-specific hot delta.
const (
	CommitmentBranchKeyPrefix      = "state-commitment-branch-v1-"
	CommitmentBranchDeltaKeyPrefix = "state-commitment-branch-delta-v1-"
	CommitmentBranchBaseKey        = "state-commitment-branch-base-v1"
	CommitmentBranchRotationKey    = "state-commitment-branch-rotation-v1"
	stageProgressPrefixString      = "stage-progress-v1-"
	cycleRewardPendingKeyString    = "cycle-reward-pending-v1"
)

var (
	headBlockKey                = []byte("LastBlock")
	directHistoryLayoutKey      = []byte("direct-history-layout-v1")
	directHistoryPairKey        = []byte("direct-history-pair-v1")
	headSolidBlockKey           = []byte("LastSolidBlock")
	totalTransactionCountKey    = []byte("total-tx-count")
	historyPruneModeKey         = []byte("history-prune-mode-v1")
	executionSafetyIncidentKey  = []byte("execution-safety-incident-v1")
	executionSafetyQualifiedKey = []byte("execution-safety-qualified-v1")

	// genesisStateRootKey holds the post-genesis state root. java-tron does
	// not put account_state_root on the genesis block header (we mirror that
	// for cross-impl genesis-hash parity), so we persist it here for
	// applyBlock to bootstrap block #1's StateDB. See core.SetupGenesisBlock.
	genesisStateRootKey = []byte("genesis-state-root")

	// blockStateRootPrefix maps block hash → post-apply state root. Stored
	// alongside the block (out-of-band) so we never have to mutate the
	// block proto's `account_state_root` field — which would break wire-
	// format parity with java-tron blocks that arrived with that field
	// empty.
	blockStateRootPrefix = []byte("bsr-")

	blockPrefix     = []byte("b-")
	blockHashPrefix = []byte("bh-")
	// blockNumberHashPrefix is a bounded recent BlockID ring. A TRON BlockID
	// embeds its height in the first eight bytes, so readers can reject an
	// overwritten slot without a second metadata row.
	blockNumberHashPrefix    = []byte("bnh-")
	txPrefix                 = []byte("tx-")
	txInfoPrefix             = []byte("ti-")
	txInfoBlockPrefix        = []byte("tib-")
	accountPrefix            = []byte("a-")
	witnessPrefix            = []byte("w-")
	witnessLatestBlockPrefix = []byte("wlb-") // per-witness latest produced block number
	codePrefix               = []byte("c-")
	contractPrefix           = []byte("ct-")
	storagePrefix            = []byte("s-")
	dynPropPrefix            = []byte("dp-")

	// witnessScheduleKey is the head sentinel for witness-schedule state.
	// Kept for backwards compatibility with pre-M2 data; not written today.
	witnessScheduleKey = []byte("ws")

	// shuffledWitnessesKey maps to java-tron WitnessScheduleStore's
	// `current_shuffled_witnesses` key — the per-cycle shuffled block-
	// production order. go-tron doesn't wire this into block scheduling
	// yet (M3/M6 work) but the store is here for parity so capture and
	// future behaviour ports don't have to coin a prefix.
	// Value: 21*N bytes (concatenated addresses in shuffled order).
	shuffledWitnessesKey = []byte("ws-shuffled")

	// previousShuffledWitnessesKey stores the previous maintenance cycle's
	// shuffled witness list. Written at each maintenance boundary (before
	// overwriting shuffledWitnessesKey with the new list). Used by the PBFT
	// message handler to accept signatures from the prior epoch's SRs.
	// Value: 21*N bytes (same encoding as shuffledWitnessesKey).
	previousShuffledWitnessesKey = []byte("ws-prev-shuffled")

	// genesisWitnessesKey holds the immutable {address, initial_vote_count}
	// list from the chain's Genesis config. Required to faithfully port
	// java-tron's tryRemoveThePowerOfTheGr, which subtracts each GR's
	// *initial* vote count (not the current count after voting activity)
	// when REMOVE_THE_POWER_OF_THE_GR fires. Written once at genesis setup
	// and never mutated thereafter.
	// Value: 4-byte big-endian count || N * (21B address || 8B BE vote count)
	genesisWitnessesKey = []byte("GenesisWitnesses")

	delegationPrefix         = []byte("dr-")
	delegationIndexPrefix    = []byte("dri-")
	drAccIdxPagePrefix       = []byte("drap-")
	pagedDelegationLayoutKey = []byte("paged-delegation-layout-v1")
	brokeragePrefix          = []byte("wb-")

	// TRC10 asset stores (formerly ast-/astl-/astn-/asto-/asti-) are rooted into
	// the reserved system account's SystemAsset KV; see core/state/asset_store.go.

	// Market (DEX) records (mo-, mao-, mop-, mptop-, mpl-) are no longer flat:
	// they are rooted into the reserved system account's SystemMarket KV (see
	// core/state/market_store.go) so the whole order book rewinds with the full
	// state root. The PriceKey helper below stays here because it is pure price
	// normalization shared by the market actuators and the rooted store.

	nullifierPrefix        = []byte("nf-")
	noteCommitmentPrefix   = []byte("nc-")
	noteCommitmentCountKey = []byte("nccount")

	// zkProofPrefix (zkp-) maps to java-tron's ZKProofStore (db "zkProof").
	// Stores the cached proof-verification result for each shielded transaction.
	// Key:   zkp- || transaction raw-data hash
	// Value: 0x01 (proof accepted) or 0x00 (proof rejected)
	// Gated on allow_shielded_transaction.
	zkProofPrefix = []byte("zkp-")

	// incrMerkleTreePrefix (imt-) maps to java-tron's
	// IncrementalMerkleTreeStore (db "IncrementalMerkleTree"). Stores the
	// full IncrementalMerkleTree proto for a given commitment-tree root
	// (anchor). The key is the 32-byte root hash; the value is the serialised
	// IncrementalMerkleTree proto. Used by shielded-transaction verification
	// to look up the tree state at any past anchor.
	// Key:   imt- || 32-byte commitment tree root
	// Value: proto-encoded shield_contract.IncrementalMerkleTree
	incrMerkleTreePrefix = []byte("imt-")

	// incrMerkleLastTreeKey / incrMerkleCurrentTreeKey mirror java-tron's
	// MerkleContainer "LAST_TREE" / "CURRENT_TREE" sentinels. They live in
	// the imt- namespace; the 13/16-byte sentinel keys cannot collide with
	// the 36-byte (imt- || 32-byte root) entries above.
	// - last:    best snapshot after the most recent block (anchor source)
	// - current: mutable working copy reset at block start, advanced per
	//            shielded receive, promoted to last on block success
	incrMerkleLastTreeKey    = []byte("imt-LAST_TREE")
	incrMerkleCurrentTreeKey = []byte("imt-CURRENT_TREE")

	// merkleTreeIndexPrefix maps block number → 32-byte merkle root.
	// Mirrors java-tron's MerkleTreeIndexStore. Used by wallet APIs to
	// reconstruct historical trees; not consulted on the spend-validation
	// hot path (that lookup is keyed by root via incrMerkleTreePrefix).
	// Key:   mti- || big-endian uint64 block number
	// Value: 32-byte commitment tree root
	merkleTreeIndexPrefix = []byte("mti-")

	// shieldedRootChangePrefix is the fresh-format sparse height index in
	// SystemShielded. Each row starts a run ending at the next change or at
	// the canonical state height. Root-keyed trees remain unchanged.
	shieldedRootChangePrefix = []byte("mrc-")

	// forkStatsPrefix stores per-block-version SR vote bitmaps.
	// Key:   forkStatsPrefix || big-endian int32 version
	// Value: byte slice of length == active witness count; index = slot,
	//        value == 0x01 (VERSION_UPGRADE) or 0x00 (VERSION_DOWNGRADE).
	// Mirrors java-tron DynamicPropertiesStore's FORK_VERSION_<v> keys.
	forkStatsPrefix = []byte("fv-")

	// delegRewardPrefix (dl-) maps to java-tron's DelegationStore (db name
	// "delegation"). Distinct from delegationPrefix ("dr-") which stores
	// Freeze-V2 resource delegation records. Holds per-cycle voter reward
	// pools, vote snapshots, brokerage rates, accumulated witness VI, and
	// voter beginCycle/endCycle cursors used by the reward v2 algorithm.
	delegRewardPrefix = []byte("dl-")

	// cycleRewardPendingKey stores the non-rooted current-cycle voter reward
	// pool accumulator. It is a replay/runtime mirror used to avoid rooting
	// dl-<cycle>-<witness>-reward on every historical block; maintenance flushes
	// the accumulated values back to SystemReward before VI is computed.
	cycleRewardPendingKey = []byte(cycleRewardPendingKeyString)

	// abiPrefix (abi-) maps to java-tron's AbiStore (db "abi"). When
	// allow_account_asset_optimization is active, contract ABIs are moved
	// OUT of the inline SmartContract proto and stored here so the main
	// contract store no longer carries ABI bytes on every read.
	// Key:   abi- || contract address 21B
	// Value: proto-encoded SmartContract_ABI
	// Note: go-tron currently stores ABI inline in SmartContract (via
	// contractPrefix "ct-"). This store exists for forward-compatibility
	// when the ABI extraction feature activates.
	abiPrefix = []byte("abi-")

	// contractStatePrefix (cs-) maps to java-tron's ContractStateStore
	// (db name "contract-state"). Per-contract dynamic-energy state:
	// rolling energy usage, energy factor, and last-update cycle.
	contractStatePrefix = []byte("cs-")

	// accountAssetPrefix (aa-) maps to java-tron's AccountAssetStore
	// (db name "account-asset"). Per-(owner,tokenID) asset balance,
	// populated when allow_account_asset_optimization is active so the
	// main Account proto doesn't carry the whole asset map. Key:
	//   aa- || owner (21B) || tokenID (varint-style uint64 big-endian 8B)
	// Value: big-endian int64 balance (matches Java's Longs.toByteArray).
	accountAssetPrefix = []byte("aa-")

	// The account name index (java-tron AccountIndexStore) and account-id index
	// (AccountIdIndexStore) are no longer flat keys: they are rooted into the
	// system account's SystemAccountIndex KV (see core/state/account_index_store.go),
	// so they rewind with the full state root.

	// accountTracePrefix (at-) maps to java-tron's AccountTraceStore
	// (db name "account-trace"). Per-account historical balance
	// records, one per block height where the account changed. Gated
	// on CommonParameter.isHistoryBalanceLookup — dormant on mainnet
	// today, but ports live for parity + future opt-in auditing.
	// Key:   at- || owner (21B) || (blockNum XOR Long.MAX_VALUE) BE 8B
	// Value: proto-encoded AccountTrace ({balance: int64}).
	// XOR trick makes newer blocks sort first under lex ordering, so
	// a prefix iterator hands the latest trace back on first hit.
	accountTracePrefix = []byte("at-")

	// stateKVLatestPrefix is the Erigon-style physical latest-state table for
	// generic account KV. CommitmentDomain folds these rows into the internal
	// full-state root; StateAccountV2 only carries the current generation and
	// the retained EmptyKVRoot compatibility field. The table is prefix-iterable
	// for domain iteration and prefix deletion.
	//
	// Key:   kv3- || owner AccountID20 || generation u64
	//        || domain u16 || logical key
	// Value: canonical tag 1 bytes or tag 2 compact 32-byte word. Logical keys
	// remain exact, including both halves of Java's storage row identity.
	stateKVLatestPrefix = []byte("kv3-")
	// Used only to reject residual incompatible state before initialization.
	legacyStateKVLatestPrefix = []byte("state-kv-latest-v2-")

	// stateAccountLatestPrefix is the Erigon-style flat account latest
	// domain. Values are opaque to rawdb; state.StateDB stores its internal
	// StateAccountV2 envelope here so account reads no longer require
	// resolving the account MPT in latest-mode sync.
	//
	// Key:   state-account-latest-v1- || owner AccountID20
	// Value: state.StateAccountV2 RLP bytes
	stateAccountLatestPrefix = []byte("state-account-latest-v1-")

	// stateCodePrefix is the content-addressed TVM bytecode domain.
	// Account envelopes commit only the code hash; code bytes are immutable
	// payloads keyed by that hash.
	//
	// Key:   state-code-v1- || code_hash32
	// Value: contract bytecode
	stateCodePrefix = []byte("state-code-v1-")

	// stateStoragePreimagePrefix stores opt-in reverse mappings from physical
	// ContractStorage row keys (32-byte legacy or 48-byte Proposal 99/102
	// optimized keys) back to their original 32-byte TVM storage slots.
	//
	// Key:   sp1- || owner AccountID20 || generation u64 BE || physicalRowKey (32B or 48B)
	// Value: rawSlot (32B)
	//
	// Derived side-table: never enters MuHash3072, never enters state changesets
	// or cold history snapshots, and never affects java-tron consensus parity.
	stateStoragePreimagePrefix = []byte("sp1-")

	// stageProgressPrefix stores Erigon-style staged-sync progress. Stages are
	// monotonic per canonical execution pipeline and are rewindable metadata on
	// fresh databases.
	//
	// Key:   stage-progress-v1- || stage name
	// Value: block number u64
	stageProgressPrefix = []byte(stageProgressPrefixString)

	// syncStagedBlockPrefix stores block bodies accepted by the live sync
	// downloader but not yet executed. It is a transient Erigon-style body stage:
	// rows are deleted once the matching block imports successfully.
	//
	// Key:   sync-staged-block-v1- || block number u64
	// Value: marshalled corepb.Block
	syncStagedBlockPrefix = []byte("sync-staged-block-v1-")

	// stateTxRangePrefix maps block numbers to the compact global txNum range
	// used by flat temporal history. Each block consumes one txNum per
	// transaction plus one block-final txNum for maintenance and derived
	// stores.
	//
	// Key:   state-tx-range-v1- || blockNum u64
	// Value: RLP(StateTxRange)
	stateTxRangePrefix = []byte("state-tx-range-v1-")

	// stateChangeSetPrefix records pre-values for flat latest-domain writes.
	// New canonical execution stores one block-packed value at sequence zero;
	// its rows remain sequence-ordered in commit order so unwind code can replay
	// them backwards. Positive sequence keys are the read-compatible legacy and
	// single-row form used by transition/repair tools. Each row identifies the
	// concrete flat domain: account latest, account-KV latest, or account-KV
	// generation.
	//
	// Key:   state-changeset-v2- || blockNum u64 || seq u64 (0 = block pack)
	// Value: RLP(block pack) or RLP(StateDomainChange)
	stateChangeSetPrefix = []byte("state-changeset-v2-")

	// Optional, complete same-owner RLP row spans bound to a canonical pack's
	// exact encoded SHA256. Derived keys do not enter MuHash or history exports.
	// Key: state-change-owner-spans-v1- || blockNum BE64
	stateChangeOwnerSpansPrefix = []byte("state-change-owner-spans-v1-")

	// stateHistoryIndexMetaPrefix stores derived history-index metadata in the
	// direct history DB so it commits atomically in the same Pebble batch as
	// StageStateHistoryIndex.
	// stateHistoryIndexSkippedThroughKey records the highest canonical block
	// fast-forwarded past without posting/directory ETL (finite non-cold modes).
	// Any historical reader whose range overlaps <= skippedThrough bypasses the
	// posting/directory index and scans authoritative changesets directly.
	stateHistoryIndexMetaPrefix        = []byte("state-history-index-meta-v1-")
	stateHistoryIndexSkippedThroughKey = []byte("state-history-index-meta-v1-skipped-through")

	// stateChangePostingPrefix is the compact exact-key history index (v3). The
	// SHA-256 digest narrows a lookup to candidate blocks; readers must still
	// compare the original latest key reconstructed from the authoritative
	// changeset before reporting a match.
	//
	// Key:   state-change-posting-v3- || sha256(latest_row_key) || firstBlock u64
	// Value: version byte || count uvarint || ascending block deltas uvarint
	stateChangePostingPrefix = []byte("state-change-posting-v3-")

	// stateChangePostingV4Prefix is the epoch-prefixed exact-key history index.
	// Grouping posting frames by big-endian epoch (blockNum / 65536) allows
	// wholly expired epochs to be dropped in O(1) via a single DeleteRange
	// instead of scanning and tombstoning the full SHA-256 keyspace. Frames
	// never cross an epoch boundary. Legacy v3 rows remain readable and
	// drainable seamlessly alongside v4.
	//
	// Key:   state-change-posting-v4- || epoch u64 BE || sha256(latest_row_key) || firstBlock u64 BE
	// Value: version byte || count uvarint || ascending block deltas uvarint
	stateChangePostingV4Prefix = []byte("state-change-posting-v4-")

	// stateChangeKeyDirectoryPrefix retains logical-prefix history queries
	// without repeating the original latest key once per changed block.
	//
	// Key:   state-change-keys-v3- || latest_row_key
	// Value: empty
	stateChangeKeyDirectoryPrefix = []byte("state-change-keys-v3-")

	// stateCommitmentDomainPrefix is the independent physical commitment
	// domain, modelled after Erigon's CommitmentDomain. Rows are opaque to
	// rawdb; callers own the logical key layout and value encoding.
	//
	// Key:   state-commitment-domain-v1- || logical key
	// Value: opaque bytes, including empty-but-present values.
	stateCommitmentDomainPrefix = []byte("state-commitment-domain-v1-")

	// stateMuHashCommitmentHeadKey is the sole current complete accumulator.
	// Fresh-genesis MuHash databases never recover it from legacy branches.
	stateMuHashCommitmentHeadKey = []byte("state-muhash3072-head-v1")

	// stateCommitmentBranchPrefix stores prefix-keyed branch node rows for the
	// Erigon-style staged commitment engine. Each row maps a hex-trie prefix
	// (variable length) to an encoded BranchData value. This is a dedicated
	// top-level keyspace, kept separate from the legacy incremental engine's
	// "tree/node/" rows under stateCommitmentDomainPrefix so that retiring the
	// legacy engine is a single-prefix sweep.
	//
	// Key:   state-commitment-branch-v1- || hex-trie prefix bytes
	// Value: BranchData.Encode() bytes
	stateCommitmentBranchPrefix      = []byte(CommitmentBranchKeyPrefix)
	stateCommitmentBranchDeltaPrefix = []byte(CommitmentBranchDeltaKeyPrefix)
	stateCommitmentBranchBaseKey     = []byte(CommitmentBranchBaseKey)
	stateCommitmentBranchRotationKey = []byte(CommitmentBranchRotationKey)

	// stateCommitmentEngineStateKey is the singleton row that persists the
	// rewindable staged-engine state (opaque bytes; the engine defines the
	// structure when wired in a later task).
	//
	// Key:   state-commitment-engine-state-v1 (no suffix — one row)
	// Value: opaque bytes
	stateCommitmentEngineStateKey = []byte("state-commitment-engine-state-v1")

	// stateKVGenerationPrefix stores the latest physical generation observed
	// for an account. It lets a later recreate pick generation+1 without
	// scanning or deleting old latest rows from prior incarnations.
	//
	// Key:   state-kv-generation-v2- || owner AccountID20
	// Value: generation u64
	stateKVGenerationPrefix = []byte("state-kv-generation-v2-")

	// sectionBloomPrefix (sb-) maps to java-tron's SectionBloomStore
	// (db name "section-bloom"). Bloom filter per (section, bitIndex)
	// for eth_getLogs / log-filter acceleration. Dormant on mainnet
	// today (writer wired but not called); store is here for parity
	// and future M5.2 filter support.
	// Key:   sb- || (section * 1_000_000 + bitIndex) decimal ASCII
	// Value: opaque bytes (java side stores zlib-compressed BitSet).
	sectionBloomPrefix = []byte("sb-")

	// treeBlockIndexPrefix (tbi-) maps to java-tron's
	// TreeBlockIndexStore (db name "tree-block-index"). blockNum →
	// merkle root bytes, used for shielded-transaction proof
	// acceleration. Dormant on mainnet (zksnark feature flag).
	// Key:   tbi- || blockNum big-endian int64
	// Value: opaque bytes (merkle root identifier).
	treeBlockIndexPrefix = []byte("tbi-")

	// pbftSignDataPrefix (psd-) maps to java-tron's PbftSignDataStore
	// (db name "pbft-sign-data"). Holds PBFT quorum signatures for
	// committed blocks and election-cycle SR lists. Live on mainnet
	// once PBFT (proposal #50 ALLOW_PBFT) is active; essential for
	// validators and for RPC proof-of-finality lookups.
	// Key variants (mirroring DataType.BLOCK / DataType.SRL):
	//   psd- || "BLOCK" || blockNum decimal ASCII  → PBFTCommitResult
	//   psd- || "SRL"   || epoch    decimal ASCII  → PBFTCommitResult
	// Value: proto-encoded corepb.PBFTCommitResult { data, signature[] }.
	pbftSignDataPrefix = []byte("psd-")

	// txHistoryPrefix (ti-) maps to java-tron's TransactionHistoryStore
	// (db name "transactionHistoryStore"). Stores TransactionInfo protos
	// keyed by tx hash; gated on the transactionHistorySwitch config option.
	// NOTE: go-tron uses "ti-" as the prefix; the java-tron DB name
	// "transactionHistoryStore" maps to this prefix for parity purposes.
	// (txInfoPrefix above — same variable, documented here for completeness.)

	// txRetPrefix (tib-) maps to java-tron's TransactionRetStore
	// (db name "transactionRetStore"). Stores TransactionRet (list of
	// TransactionInfo) keyed by block number; also gated on the history
	// switch. NOTE: go-tron uses "tib-" as the prefix; java-tron's
	// "transactionRetStore" maps to this prefix for parity purposes.
	// (txInfoBlockPrefix above — same variable, documented here.)

	// balanceTracePrefix (btrace-) maps to java-tron's BalanceTraceStore
	// (db name "balance-trace"). Stores BlockBalanceTrace protos keyed by
	// block number (big-endian int64). Gated on isHistoryBalanceLookup;
	// dormant on mainnet today but live when balance-history audit is on.
	// Key:   btrace- || blockNum big-endian int64
	// Value: proto-encoded contract.BlockBalanceTrace.
	balanceTracePrefix = []byte("btrace-")

	// checkPointV2Prefix (cpv2-) maps to java-tron's CheckPointV2Store
	// (db path "check-point-v2"). A crash-recovery WAL: before committing
	// a batch of chainbase writes, java-tron writes the same rows here
	// with sync=true so they can be replayed on restart. In go-tron,
	// Pebble's native WAL provides equivalent crash safety; this prefix
	// is dormant (never written) and exists solely for schema completeness.
	checkPointV2Prefix = []byte("cpv2-")

	// rewardViPrefix (rvi-) maps to java-tron's RewardViStore (db name
	// "reward-vi"). Caches per-(cycle,witness) cumulative VI values for
	// the new reward algorithm; computed once by RewardViCalService and
	// then used for fast voter-reward lookups without re-scanning history.
	// Key: rvi- || cycle big-endian int64 || '-' || addr 21B || '-' || "vi"
	// Sentinel: rvi- || 0x00 → 0x01 (IS_DONE flag after initial migration)
	// Value: BigInteger bytes (two's-complement big-endian, minimum bytes).
	rewardViPrefix = []byte("rvi-")

	// taposPrefix (tps-) maps to java-tron's RecentBlockStore (db name
	// "recent-block"). Holds the recent 8-byte block-hash tails used for
	// TAPOS (TransactionUtil.validateTapos). The key is the low 2 bytes of
	// a block number — a 65536-slot ring is naturally bounded because each
	// new block at the same lower-half number overwrites the previous
	// occupant. java-tron's RecentBlockStore stores exactly this layout.
	// Key:   tps- || refBlockBytes (2B = blockNum[6..7] big-endian)
	// Value: 8-byte hash tail (block.Hash()[8..16], matching
	//        TransactionCapsule.getRefBlockHash()).
	taposPrefix = []byte("tps-")

	// drAccIdxPrefix (drax-) maps to java-tron's
	// DelegatedResourceAccountIndexStore (db name
	// "DelegatedResourceAccountIndex"). Holds forward and reverse
	// bindings for both Freeze-V1 and Freeze-V2 delegation pairs, one
	// record per (direction, anchor, counterparty) tuple — lets a
	// wallet answer "who delegated TO me" or "who have I delegated to"
	// via prefix scans without walking the primary DelegatedResource
	// store. The direction byte distinguishes V1/V2 × from/to:
	//   0x00 legacy V1 aggregate (pre allow_delegate_optimization)
	//   0x01 V1 from-anchor   (anchor=from, counterparty=to)
	//   0x02 V1 to-anchor     (anchor=to,   counterparty=from)
	//   0x03 V2 from-anchor   "
	//   0x04 V2 to-anchor     "
	// Key:   aggregate: drax- || 0x00 || account
	//        directional: drax- || direction || anchor || counterparty
	// Value: aggregate stores Account + FromAccounts/ToAccounts;
	//        directional stores Account=counterparty + Timestamp.
	drAccIdxPrefix = []byte("drax-")

	// Shared hot-history chunks are immutable within one fixed block bucket.
	// Buckets have an explicit retirement marker so a rewind/repair cannot
	// publish new external references after their chunks have been reclaimed.
	stateHistorySharedChunkPrefix  = []byte("state-history-chunk-v1-")
	stateHistorySharedBucketPrefix = []byte("state-history-chunk-bucket-v1-")

	// Independent history-staging metadata. Payload keys in the staging DB
	// retain their original changeset/chunk/tx-range encoding; these prefixes
	// are metadata only and never overlap canonical state or shared chunks.
	historyStagingMetadataPrefix        = []byte("history-staging-")
	historyStagingIdentityKey           = []byte("history-staging-identity-v1")
	historyStagingRoutePrefix           = []byte("history-staging-route-v1-")
	historyStagingClaimPrefix           = []byte("history-staging-claim-v1-")
	historyStagingReceiptPrefix         = []byte("history-staging-receipt-v1-")
	historyStagingPayloadPrefix         = []byte("history-staging-payload-v1-")
	historyStagingEpochKey              = []byte("history-staging-epoch-v1")
	historyStagingColdBindingPrefix     = []byte("history-staging-cold-binding-v1-")
	historyStagingColdRefPrefix         = []byte("history-staging-cold-ref-v1-")
	historyStagingClaimColdRefPrefix    = []byte("history-staging-claim-cold-ref-v1-")
	historyStagingResetIntentKey        = []byte("history-staging-reset-intent-v1")
	historyStagingRouteBarrierKey       = []byte("history-staging-route-barrier-v1")
	historyStagingBlockCompletePrefix   = []byte("history-staging-block-complete-v1-")
	historyStagingOldTargetGCPrefix     = []byte("history-staging-old-target-gc-v1-")
	historyStagingOldColdRefGCPrefix    = []byte("history-staging-old-cold-ref-gc-v1-")
	historyStagingOldColdRefsDonePrefix = []byte("history-staging-old-cold-refs-done-v1-")
	historyStagingOldHotGCPrefix        = []byte("history-staging-old-hot-gc-v1-")
)

func historyStagingBucketKey(prefix []byte, bucket uint64) []byte {
	k := make([]byte, len(prefix), len(prefix)+8)
	copy(k, prefix)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func historyStagingColdRefKey(contentID [32]byte, epoch, bucket uint64) []byte {
	k := make([]byte, len(historyStagingColdRefPrefix), len(historyStagingColdRefPrefix)+48)
	copy(k, historyStagingColdRefPrefix)
	k = append(k, contentID[:]...)
	k = binary.BigEndian.AppendUint64(k, epoch)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func historyStagingClaimColdRefKey(contentID [32]byte, epoch, bucket uint64) []byte {
	k := make([]byte, len(historyStagingClaimColdRefPrefix), len(historyStagingClaimColdRefPrefix)+48)
	copy(k, historyStagingClaimColdRefPrefix)
	k = append(k, contentID[:]...)
	k = binary.BigEndian.AppendUint64(k, epoch)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func historyStagingColdBindingKey(epoch, bucket uint64) []byte {
	k := make([]byte, len(historyStagingColdBindingPrefix), len(historyStagingColdBindingPrefix)+16)
	copy(k, historyStagingColdBindingPrefix)
	k = binary.BigEndian.AppendUint64(k, epoch)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func historyStagingReceiptKey(epoch, bucket uint64) []byte {
	k := make([]byte, len(historyStagingReceiptPrefix), len(historyStagingReceiptPrefix)+16)
	copy(k, historyStagingReceiptPrefix)
	k = binary.BigEndian.AppendUint64(k, epoch)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func historyStagingReceiptEpochPrefix(epoch uint64) []byte {
	k := make([]byte, len(historyStagingReceiptPrefix), len(historyStagingReceiptPrefix)+8)
	copy(k, historyStagingReceiptPrefix)
	return binary.BigEndian.AppendUint64(k, epoch)
}

func historyStagingPayloadKey(epoch uint64, original []byte) []byte {
	k := make([]byte, len(historyStagingPayloadPrefix), len(historyStagingPayloadPrefix)+8+len(original))
	copy(k, historyStagingPayloadPrefix)
	k = binary.BigEndian.AppendUint64(k, epoch)
	return append(k, original...)
}

func historyStagingPayloadEpochPrefix(epoch uint64) []byte {
	k := make([]byte, len(historyStagingPayloadPrefix), len(historyStagingPayloadPrefix)+8)
	copy(k, historyStagingPayloadPrefix)
	return binary.BigEndian.AppendUint64(k, epoch)
}

func historyStagingOldTargetGCKey(epoch uint64) []byte {
	k := make([]byte, len(historyStagingOldTargetGCPrefix), len(historyStagingOldTargetGCPrefix)+8)
	copy(k, historyStagingOldTargetGCPrefix)
	return binary.BigEndian.AppendUint64(k, epoch)
}

func historyStagingOldColdRefGCKey(epoch uint64) []byte {
	return historyStagingBucketKey(historyStagingOldColdRefGCPrefix, epoch)
}

func historyStagingOldColdRefsDoneKey(epoch uint64) []byte {
	return historyStagingBucketKey(historyStagingOldColdRefsDonePrefix, epoch)
}

func historyStagingOldHotGCKey(epoch uint64) []byte {
	return historyStagingBucketKey(historyStagingOldHotGCPrefix, epoch)
}

func historyStagingBlockCompleteKey(epoch, block uint64) []byte {
	k := make([]byte, len(historyStagingBlockCompletePrefix), len(historyStagingBlockCompletePrefix)+16)
	copy(k, historyStagingBlockCompletePrefix)
	k = binary.BigEndian.AppendUint64(k, epoch)
	return binary.BigEndian.AppendUint64(k, block)
}

// StateHistoryChunkBucketBlocks is part of the shared history v3 format. A
// different width requires a new format, never a runtime tuning change.
const StateHistoryChunkBucketBlocks = uint64(1024)

func stateHistoryChunkBucket(blockNum uint64) uint64 { return blockNum / StateHistoryChunkBucketBlocks }

func stateHistoryChunkBucketPrefix(bucket uint64) []byte {
	k := append([]byte(nil), stateHistorySharedChunkPrefix...)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func stateHistoryChunkKey(bucket uint64, digest [32]byte) []byte {
	return append(stateHistoryChunkBucketPrefix(bucket), digest[:]...)
}

func stateHistoryChunkBucketKey(bucket uint64) []byte {
	k := append([]byte(nil), stateHistorySharedBucketPrefix...)
	return binary.BigEndian.AppendUint64(k, bucket)
}

func stateHistoryChunkBucketMetaPrefix() []byte {
	return append([]byte(nil), stateHistorySharedBucketPrefix...)
}

// DrAccIdxDirection enumerates the four sub-indices of
// DelegatedResourceAccountIndexStore, matching java-tron's 0x01..0x04
// prefix bytes for V1/V2 × from/to-anchored lookups.
type DrAccIdxDirection byte

const (
	DrAccIdxLegacy DrAccIdxDirection = 0x00 // V1 aggregate record before proposal #69
	DrAccIdxV1From DrAccIdxDirection = 0x01 // V1: from-anchored  (anchor=from, counterparty=to)
	DrAccIdxV1To   DrAccIdxDirection = 0x02 // V1: to-anchored    (anchor=to,   counterparty=from)
	DrAccIdxV2From DrAccIdxDirection = 0x03 // V2: from-anchored
	DrAccIdxV2To   DrAccIdxDirection = 0x04 // V2: to-anchored
)

func blockKey(number uint64) []byte {
	k := make([]byte, len(blockPrefix)+8)
	copy(k, blockPrefix)
	binary.BigEndian.PutUint64(k[len(blockPrefix):], number)
	return k
}

func blockHashKey(hash []byte) []byte {
	return append(append([]byte{}, blockHashPrefix...), hash...)
}

const blockNumberHashSlots = uint64(4096)

func blockNumberHashKey(number uint64) []byte {
	k := make([]byte, len(blockNumberHashPrefix)+8)
	copy(k, blockNumberHashPrefix)
	binary.BigEndian.PutUint64(k[len(blockNumberHashPrefix):], number%blockNumberHashSlots)
	return k
}

func blockStateRootKey(hash []byte) []byte {
	k := make([]byte, len(blockStateRootPrefix)+len(hash))
	copy(k, blockStateRootPrefix)
	copy(k[len(blockStateRootPrefix):], hash)
	return k
}

// TransactionIndexPrefix returns a copy of the hot `tx-` key prefix for
// snapshot-scoped point-read cursors.
func TransactionIndexPrefix() []byte {
	return append([]byte(nil), txPrefix...)
}

func txKey(hash []byte) []byte {
	k := make([]byte, len(txPrefix)+len(hash))
	copy(k, txPrefix)
	copy(k[len(txPrefix):], hash)
	return k
}

func txInfoKey(hash []byte) []byte {
	k := make([]byte, len(txInfoPrefix)+len(hash))
	copy(k, txInfoPrefix)
	copy(k[len(txInfoPrefix):], hash)
	return k
}

func txInfoBlockKey(number uint64) []byte {
	k := make([]byte, len(txInfoBlockPrefix)+8)
	copy(k, txInfoBlockPrefix)
	binary.BigEndian.PutUint64(k[len(txInfoBlockPrefix):], number)
	return k
}

func accountKey(addr []byte) []byte {
	return append(append([]byte{}, accountPrefix...), addr...)
}

func witnessKey(addr []byte) []byte {
	return append(append([]byte{}, witnessPrefix...), addr...)
}

func witnessLatestBlockKey(addr []byte) []byte {
	return append(append([]byte{}, witnessLatestBlockPrefix...), addr...)
}

func dynPropKey(name string) []byte {
	return append(append([]byte{}, dynPropPrefix...), []byte(name)...)
}

func dynPropKeyString(name string) string {
	return string(dynPropPrefix) + name
}

func forkStatsKey(version int32) []byte {
	k := make([]byte, len(forkStatsPrefix)+4)
	copy(k, forkStatsPrefix)
	binary.BigEndian.PutUint32(k[len(forkStatsPrefix):], uint32(version))
	return k
}

func delegationKey(from, to []byte) []byte {
	k := make([]byte, len(delegationPrefix)+len(from)+len(to))
	copy(k, delegationPrefix)
	copy(k[len(delegationPrefix):], from)
	copy(k[len(delegationPrefix)+len(from):], to)
	return k
}

func delegationKeyV2(from, to []byte, locked bool) []byte {
	k := make([]byte, 0, len(delegationPrefix)+1+len(from)+len(to))
	return appendDelegationKeyV2(k, from, to, locked)
}

func appendDelegationKeyV2(dst, from, to []byte, locked bool) []byte {
	dst = append(dst, delegationPrefix...)
	if locked {
		dst = append(dst, 0x02)
	} else {
		dst = append(dst, 0x01)
	}
	dst = append(dst, from...)
	return append(dst, to...)
}

func delegationIndexKey(from []byte) []byte {
	return append(append([]byte{}, delegationIndexPrefix...), from...)
}

func brokerageKey(addr []byte) []byte {
	return append(append([]byte{}, brokeragePrefix...), addr...)
}

// delegRewardKey builds a per-cycle-per-witness key with the given suffix.
// Layout: dl- || big-endian int64 cycle || 0x2d '-' || addr || 0x2d '-' || suffix
// Matches java-tron DelegationStore's "{cycle}-{hex(address)}-{suffix}"
// string keys semantically (we use raw bytes rather than hex, but the
// cycle/address/suffix separation is preserved).
func delegRewardKey(cycle int64, addr []byte, suffix string) []byte {
	k := make([]byte, 0, len(delegRewardPrefix)+8+1+len(addr)+1+len(suffix))
	return appendDelegRewardKey(k, cycle, addr, suffix)
}

func appendDelegRewardKey(k []byte, cycle int64, addr []byte, suffix string) []byte {
	k = append(k, delegRewardPrefix...)
	var cb [8]byte
	binary.BigEndian.PutUint64(cb[:], uint64(cycle))
	k = append(k, cb[:]...)
	k = append(k, '-')
	k = append(k, addr...)
	k = append(k, '-')
	k = append(k, []byte(suffix)...)
	return k
}

// delegBeginCycleKey stores a voter's beginCycle cursor: dl- || addr.
// Mirrors java-tron DelegationStore.setBeginCycle(address, number).
func delegBeginCycleKey(addr []byte) []byte {
	k := make([]byte, 0, len(delegRewardPrefix)+len(addr))
	k = append(k, delegRewardPrefix...)
	return append(k, addr...)
}

// delegEndCycleKey stores a voter's endCycle cursor: dl- || "end-" || addr.
func delegEndCycleKey(addr []byte) []byte {
	k := make([]byte, 0, len(delegRewardPrefix)+4+len(addr))
	k = append(k, delegRewardPrefix...)
	k = append(k, []byte("end-")...)
	return append(k, addr...)
}

// abiKey builds the per-contract ABI key.
func abiKey(contractAddr []byte) []byte {
	return append(append([]byte{}, abiPrefix...), contractAddr...)
}

// contractStateKey builds the per-contract dynamic-energy state key.
func contractStateKey(addr []byte) []byte {
	return append(append([]byte{}, contractStatePrefix...), addr...)
}

// accountAssetKey builds an account-asset lookup key. Mirrors java-tron's
// AccountAssetStore key layout: owner address (21B) concatenated with the
// asset's tokenID, big-endian 8-byte. Value is the int64 balance.
func accountAssetKey(owner []byte, tokenID int64) []byte {
	k := make([]byte, 0, len(accountAssetPrefix)+len(owner)+8)
	k = append(k, accountAssetPrefix...)
	k = append(k, owner...)
	var tb [8]byte
	binary.BigEndian.PutUint64(tb[:], uint64(tokenID))
	return append(k, tb[:]...)
}

// accountTraceKey builds an account-trace key: prefix || owner (21B) ||
// (blockNum XOR Long.MAX_VALUE) big-endian 8B. The XOR inverts numeric
// ordering so a lexicographic iterator walks newest-first, matching
// java-tron's AccountTraceStore key layout for recordBalanceWithBlock.
func accountTraceKey(owner []byte, blockNum int64) []byte {
	k := make([]byte, 0, len(accountTracePrefix)+len(owner)+8)
	k = append(k, accountTracePrefix...)
	k = append(k, owner...)
	return append(k, accountTraceBlockSuffix(blockNum)...)
}

func stateKVLatestKey(owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) []byte {
	k := make([]byte, 0, len(stateKVLatestPrefix)+common.AccountIDLength+8+2+len(logicalKey))
	return appendStateKVLatestKey(k, owner, generation, domain, logicalKey)
}

func appendStateKVLatestKey(k []byte, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) []byte {
	k = appendStateKVLatestKeyHeader(k, owner, generation, domain)
	return append(k, logicalKey...)
}

func appendStateKVLatestKeyHeader(k []byte, owner common.Address, generation uint64, domain kvdomains.KVDomain) []byte {
	accountID := owner.AccountID()
	k = append(k, stateKVLatestPrefix...)
	k = append(k, accountID[:]...)
	var buf [10]byte
	binary.BigEndian.PutUint64(buf[:8], generation)
	binary.BigEndian.PutUint16(buf[8:], uint16(domain))
	return append(k, buf[:]...)
}

func stateKVLatestDomainPrefix(owner common.Address, generation uint64, domain kvdomains.KVDomain) []byte {
	k := make([]byte, 0, len(stateKVLatestPrefix)+common.AccountIDLength+8+2)
	return appendStateKVLatestKeyHeader(k, owner, generation, domain)
}

func stateKVLatestDomainGroupPrefix(owner common.Address, generation uint64, domainHighByte byte) []byte {
	accountID := owner.AccountID()
	k := make([]byte, 0, len(stateKVLatestPrefix)+common.AccountIDLength+8+1)
	k = append(k, stateKVLatestPrefix...)
	k = append(k, accountID[:]...)
	k = binary.BigEndian.AppendUint64(k, generation)
	return append(k, domainHighByte)
}

func stateKVLatestLogicalPrefix(owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalPrefix []byte) []byte {
	return append(stateKVLatestDomainPrefix(owner, generation, domain), logicalPrefix...)
}

func stateKVLatestOwnerPrefix(owner common.Address) []byte {
	accountID := owner.AccountID()
	k := make([]byte, 0, len(stateKVLatestPrefix)+common.AccountIDLength)
	k = append(k, stateKVLatestPrefix...)
	return append(k, accountID[:]...)
}

func stateKVGenerationKey(owner common.Address) []byte {
	k := make([]byte, 0, len(stateKVGenerationPrefix)+common.AccountIDLength)
	return appendStateKVGenerationKey(k, owner)
}

func appendStateKVGenerationKey(k []byte, owner common.Address) []byte {
	accountID := owner.AccountID()
	k = append(k, stateKVGenerationPrefix...)
	return append(k, accountID[:]...)
}

func stateAccountLatestKey(owner common.Address) []byte {
	k := make([]byte, 0, len(stateAccountLatestPrefix)+common.AccountIDLength)
	return appendStateAccountLatestKey(k, owner)
}

func appendStateAccountLatestKey(k []byte, owner common.Address) []byte {
	accountID := owner.AccountID()
	k = append(k, stateAccountLatestPrefix...)
	return append(k, accountID[:]...)
}

func stateAccountLatestLogicalPrefix(ownerPrefix []byte) []byte {
	k := make([]byte, 0, len(stateAccountLatestPrefix)+len(ownerPrefix))
	k = append(k, stateAccountLatestPrefix...)
	return append(k, ownerPrefix...)
}

// StateCodeKey returns the physical key for a content-addressed contract bytecode row.
func StateCodeKey(hash common.Hash) []byte {
	return stateCodeKey(hash)
}

func stateCodeKey(hash common.Hash) []byte {
	k := make([]byte, 0, len(stateCodePrefix)+common.HashLength)
	return appendStateCodeKey(k, hash)
}

func appendStateCodeKey(k []byte, hash common.Hash) []byte {
	k = append(k, stateCodePrefix...)
	return append(k, hash.Bytes()...)
}

func stageProgressKey(stage StageID) []byte {
	return append(append([]byte{}, stageProgressPrefix...), []byte(stage)...)
}

func stageProgressKeyString(stage StageID) string {
	return stageProgressPrefixString + string(stage)
}

func syncStagedBlockKey(number uint64) []byte {
	k := make([]byte, len(syncStagedBlockPrefix)+8)
	copy(k, syncStagedBlockPrefix)
	binary.BigEndian.PutUint64(k[len(syncStagedBlockPrefix):], number)
	return k
}

func stateTxRangeKey(blockNum uint64) []byte {
	k := make([]byte, len(stateTxRangePrefix)+8)
	copy(k, stateTxRangePrefix)
	binary.BigEndian.PutUint64(k[len(stateTxRangePrefix):], blockNum)
	return k
}

// stateTxRangeDeleteBounds returns the half-open key interval [start, end)
// covering all state-tx-range-v1- rows in the inclusive block range
// [firstBlock, lastBlock]. Appending 0x00 to lastBlock's key forms its exact
// lexicographic successor without overflowing at math.MaxUint64.
func stateTxRangeDeleteBounds(firstBlock, lastBlock uint64) (start, end []byte) {
	return stateTxRangeKey(firstBlock), append(stateTxRangeKey(lastBlock), 0)
}

func stateChangeSetKey(blockNum, seq uint64) []byte {
	k := make([]byte, len(stateChangeSetPrefix)+16)
	copy(k, stateChangeSetPrefix)
	binary.BigEndian.PutUint64(k[len(stateChangeSetPrefix):], blockNum)
	binary.BigEndian.PutUint64(k[len(stateChangeSetPrefix)+8:], seq)
	return k
}

func stateChangeOwnerSpansKey(blockNum uint64) []byte {
	k := make([]byte, len(stateChangeOwnerSpansPrefix)+8)
	copy(k, stateChangeOwnerSpansPrefix)
	binary.BigEndian.PutUint64(k[len(stateChangeOwnerSpansPrefix):], blockNum)
	return k
}

// StateHistoryOwnerSpansBounds selects only the derived block index family.
func StateHistoryOwnerSpansBounds() ([]byte, []byte) {
	return bytes.Clone(stateChangeOwnerSpansPrefix), prefixUpperBound(stateChangeOwnerSpansPrefix)
}

func stateChangeSetBlockPrefix(blockNum uint64) []byte {
	k := make([]byte, len(stateChangeSetPrefix)+8)
	copy(k, stateChangeSetPrefix)
	binary.BigEndian.PutUint64(k[len(stateChangeSetPrefix):], blockNum)
	return k
}

// stateChangeSetPackedDeleteRange encloses the exact seq=0 keys at both ends.
// Appending zero is the immediate lexicographic successor of the final exact
// key. Unlike using lastBlock+1, this neither overflows nor includes repair rows
// or malformed extensions of the final key. The caller must have scanned every
// intervening physical key and rejected ranges containing any such rows.
func stateChangeSetPackedDeleteRange(firstBlock, lastBlock uint64) (start, end []byte) {
	return stateChangeSetKey(firstBlock, 0), append(stateChangeSetKey(lastBlock, 0), 0)
}

func stateCommitmentDomainKey(logicalKey []byte) []byte {
	return append(append([]byte{}, stateCommitmentDomainPrefix...), logicalKey...)
}

func stateCommitmentDomainLogicalPrefix(logicalPrefix []byte) []byte {
	return append(append([]byte{}, stateCommitmentDomainPrefix...), logicalPrefix...)
}

// sectionBloomKey builds the section-bloom key: java-tron encodes the
// (section, bitIndex) composite as section*1_000_000 + bitIndex, formats it
// with Long.toHexString, then takes its ASCII bytes.
func sectionBloomKey(section, bitIndex uint64) []byte {
	composite := section*1_000_000 + bitIndex
	return append(append([]byte{}, sectionBloomPrefix...), []byte(strconv.FormatUint(composite, 16))...)
}

// treeBlockIndexKey builds the tree-block-index key: blockNum big-endian.
func treeBlockIndexKey(blockNum int64) []byte {
	k := make([]byte, len(treeBlockIndexPrefix)+8)
	copy(k, treeBlockIndexPrefix)
	binary.BigEndian.PutUint64(k[len(treeBlockIndexPrefix):], uint64(blockNum))
	return k
}

// pbftBlockSignKey builds the per-block PBFT sign-data key, matching
// java-tron: "BLOCK" + Long.toString(blockNum).
func pbftBlockSignKey(blockNum int64) []byte {
	return append(append([]byte{}, pbftSignDataPrefix...), []byte("BLOCK"+strconv.FormatInt(blockNum, 10))...)
}

// pbftSrSignKey builds the per-epoch SR list PBFT sign-data key, matching
// java-tron: "SRL" + Long.toString(epoch).
func pbftSrSignKey(epoch int64) []byte {
	return append(append([]byte{}, pbftSignDataPrefix...), []byte("SRL"+strconv.FormatInt(epoch, 10))...)
}

// balanceTraceKey builds the per-block balance-trace key: blockNum big-endian.
// Mirrors java-tron BalanceTraceStore.putBlockBalanceTrace (ByteArray.fromLong).
func balanceTraceKey(blockNum int64) []byte {
	k := make([]byte, len(balanceTracePrefix)+8)
	copy(k, balanceTracePrefix)
	binary.BigEndian.PutUint64(k[len(balanceTracePrefix):], uint64(blockNum))
	return k
}

// rewardViKey builds the per-(cycle, witness) VI key. Format:
//
//	rvi- || cycle big-endian 8B || '-' || addr
//
// The "-vi" suffix is omitted — all non-sentinel keys in this store are VI
// values, so the suffix adds no disambiguation value in go-tron's layout.
func rewardViKey(cycle int64, addr []byte) []byte {
	k := make([]byte, 0, len(rewardViPrefix)+8+1+len(addr))
	k = append(k, rewardViPrefix...)
	var cb [8]byte
	binary.BigEndian.PutUint64(cb[:], uint64(cycle))
	k = append(k, cb[:]...)
	k = append(k, '-')
	return append(k, addr...)
}

// rewardViIsDoneKey is the IS_DONE sentinel key.
func rewardViIsDoneKey() []byte {
	return append(append([]byte{}, rewardViPrefix...), 0x00)
}

// drAccIdxKey builds a DelegatedResourceAccountIndex key. Mirrors
// java-tron's Bytes.concat(PREFIX, anchor, counterparty) layout with
// the prefix byte selecting V1/V2 × from/to.
func drAccIdxKey(dir DrAccIdxDirection, anchor, counterparty []byte) []byte {
	k := make([]byte, 0, len(drAccIdxPrefix)+1+len(anchor)+len(counterparty))
	return appendDrAccIdxKey(k, dir, anchor, counterparty)
}

func appendDrAccIdxKey(dst []byte, dir DrAccIdxDirection, anchor, counterparty []byte) []byte {
	dst = append(dst, drAccIdxPrefix...)
	dst = append(dst, byte(dir))
	dst = append(dst, anchor...)
	return append(dst, counterparty...)
}

func drAccIdxLegacyKey(account []byte) []byte {
	return drAccIdxKey(DrAccIdxLegacy, account, nil)
}

// drAccIdxAnchorPrefix returns the byte prefix that iterates every
// (counterparty, value) under a given direction+anchor — drax- ||
// direction || anchor.
func drAccIdxAnchorPrefix(dir DrAccIdxDirection, anchor []byte) []byte {
	k := make([]byte, 0, len(drAccIdxPrefix)+1+len(anchor))
	k = append(k, drAccIdxPrefix...)
	k = append(k, byte(dir))
	return append(k, anchor...)
}

// taposKey builds a RecentBlockStore key from the 2-byte refBlockBytes
// (low 16 bits of block number, big-endian).
func taposKey(refBlockBytes []byte) []byte {
	return append(append([]byte{}, taposPrefix...), refBlockBytes...)
}

func gcdInt64(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// PriceKey normalizes a {sellQty, buyQty} pair by GCD and encodes as 16 bytes.
func PriceKey(sellQty, buyQty int64) [16]byte {
	g := gcdInt64(sellQty, buyQty)
	var k [16]byte
	binary.BigEndian.PutUint64(k[:8], uint64(sellQty/g))
	binary.BigEndian.PutUint64(k[8:], uint64(buyQty/g))
	return k
}

func nullifierKey(nullifier []byte) []byte {
	return append(append([]byte{}, nullifierPrefix...), nullifier...)
}

func zkProofKey(proof []byte) []byte {
	return append(append([]byte{}, zkProofPrefix...), proof...)
}

func incrMerkleTreeKey(root []byte) []byte {
	return append(append([]byte{}, incrMerkleTreePrefix...), root...)
}

func noteCommitmentKey(index int64) []byte {
	k := make([]byte, len(noteCommitmentPrefix)+8)
	copy(k, noteCommitmentPrefix)
	binary.BigEndian.PutUint64(k[len(noteCommitmentPrefix):], uint64(index))
	return k
}

func merkleTreeIndexKey(blockNum int64) []byte {
	k := make([]byte, len(merkleTreeIndexPrefix)+8)
	copy(k, merkleTreeIndexPrefix)
	binary.BigEndian.PutUint64(k[len(merkleTreeIndexPrefix):], uint64(blockNum))
	return k
}

// DrAccountIndexLegacyPageStateKey addresses an ordered aggregate delegation
// page. Length framing keeps arbitrary account bytes unambiguous.
func DrAccountIndexLegacyPageStateKey(account []byte, incoming bool, page uint64) []byte {
	k := append([]byte{}, drAccIdxPagePrefix...)
	k = binary.BigEndian.AppendUint32(k, uint32(len(account)))
	k = append(k, account...)
	if incoming {
		k = append(k, 1)
	} else {
		k = append(k, 0)
	}
	return binary.BigEndian.AppendUint64(k, page)
}

// DrAccountIndexLegacyPageAccount identifies page keys for cache invalidation.
func DrAccountIndexLegacyPageAccount(key []byte) ([]byte, bool) {
	if !bytes.HasPrefix(key, drAccIdxPagePrefix) || len(key) < len(drAccIdxPagePrefix)+13 {
		return nil, false
	}
	offset := len(drAccIdxPagePrefix)
	n := uint64(binary.BigEndian.Uint32(key[offset:]))
	if n != uint64(len(key)-offset-13) {
		return nil, false
	}
	end := offset + 4 + int(n)
	if key[end] > 1 {
		return nil, false
	}
	return key[offset+4 : end], true
}

// ClassifyStateKVLatestReadDomain identifies the two flat-latest key shapes
// measured by pooled foreground base-read counters. It does not establish key
// existence, owner generation, value validity, or a storage-engine read policy.
func ClassifyStateKVLatestReadDomain(key []byte) (kvdomains.KVDomain, bool) {
	const headerBytes = common.AccountIDLength + 8 + 2
	if len(key) < len(stateKVLatestPrefix)+headerBytes || !bytes.HasPrefix(key, stateKVLatestPrefix) {
		return 0, false
	}
	off := len(stateKVLatestPrefix) + common.AccountIDLength + 8
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(key[off : off+2]))
	logical := key[off+2:]
	switch domain {
	case kvdomains.ContractStorage:
		if len(logical) == 32 {
			return domain, true
		}
	case kvdomains.AccountAssetV2:
		// Only canonical positive decimal int64 asset IDs are measured.
		if len(logical) == 0 || len(logical) > 19 || logical[0] < '1' || logical[0] > '9' {
			return 0, false
		}
		var id uint64
		const maxID = uint64(1<<63 - 1)
		for _, ch := range logical {
			if ch < '0' || ch > '9' {
				return 0, false
			}
			digit := uint64(ch - '0')
			if id > (maxID-digit)/10 {
				return 0, false
			}
			id = id*10 + digit
		}
		return domain, true
	}
	return 0, false
}

// StateCommitmentSourcePrefixes returns owned bounds for the entire physical set.
func StateCommitmentSourcePrefixes() [][]byte {
	return [][]byte{bytes.Clone(stateAccountLatestPrefix), bytes.Clone(stateKVGenerationPrefix), bytes.Clone(stateKVLatestPrefix)}
}

// Non-published restore marker is required before any bulk snapshot payload.
var stateCommitmentRestoreMarkerKey = []byte("state-muhash3072-restore-in-progress-v1")

var stateCommitmentUnwindCleanupKey = []byte("state-muhash3072-unwind-cleanup-v1")

// Immutable fresh-genesis replay recipe; never one accumulator per block.
var stateGenesisRecipeKey = []byte("state-muhash3072-genesis-recipe-v1")

// VotesIndex keys are logical keys in WitnessVoteState, not physical DB keys.
func VotesIndexMetaStateKey() []byte      { return []byte("vi3-count") }
func VotesIndexPageStatePrefix() []byte   { return []byte("vi3-page-") }
func VotesIndexMemberStatePrefix() []byte { return []byte("vi3-member-") }
func VotesIndexPageStateKey(page uint64) []byte {
	return binary.BigEndian.AppendUint64(VotesIndexPageStatePrefix(), page)
}
func VotesIndexMemberStateKey(owner common.Address) []byte {
	return append(VotesIndexMemberStatePrefix(), owner[:]...)
}

// LegacyVotesIndexStateKey is reserved for isolated predecessor comparisons.
// Production enumeration uses the rooted v3 count/pages/membership accessors.
func LegacyVotesIndexStateKey() []byte { return []byte("VotesIndex") }
