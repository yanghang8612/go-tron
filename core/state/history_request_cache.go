package state

import (
	"context"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// Account copied payload/key bytes plus an estimated 256-byte entry overhead.
// The separate entry cap bounds map/row bookkeeping; this is not an RSS limit.
const historyFirstMemoBytes = 8 << 20
const historyFirstMemoEntries = 8192
const maxBlockTracePrefetchQueries = 2048

type historyFirstKey struct {
	target, head uint64
	flat         rawdb.StateFlatDomain
	owner        common.Address
	generation   uint64
	domain       kvdomains.KVDomain
	key          string
}

func firstMemoKey(target, head uint64, q snapshots.StateHistoryQuery) historyFirstKey {
	return historyFirstKey{target, head, q.FlatDomain, q.Owner, q.Generation, q.Domain, string(q.Key)}
}

func (r *PersistentHistoryReader) memoFirst(target, head uint64, q snapshots.StateHistoryQuery) (*rawdb.StateDomainChange, bool) {
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded {
		return nil, false
	}
	change, ok := r.firstMemo[firstMemoKey(target, head, q)]
	return cloneHistoryDomainChange(change), ok
}

// The reader is request-owned, like its existing high-level caches. Account,
// generation, empty KV and absent first-change entries have separate identities.
func (r *PersistentHistoryReader) rememberFirst(target, head uint64, q snapshots.StateHistoryQuery, change *rawdb.StateDomainChange) {
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded || target >= head || r.contextError() != nil {
		return
	}
	k := firstMemoKey(target, head, q)
	if _, ok := r.firstMemo[k]; ok {
		return
	}
	size := 256 + len(q.Key)
	if change != nil {
		size += len(change.Key) + len(change.Prev) + len(change.Next)
	}
	if len(r.firstMemo) >= historyFirstMemoEntries || size > historyFirstMemoBytes-r.firstMemoBytes {
		return
	}
	if r.firstMemo == nil {
		r.firstMemo = make(map[historyFirstKey]*rawdb.StateDomainChange)
	}
	r.firstMemo[k] = cloneHistoryDomainChange(change)
	r.firstMemoBytes += size
}

type stateDomainChangeColdMixedHistory interface {
	FirstStateDomainChangesContext(context.Context, uint64, uint64, []snapshots.StateHistoryQuery) ([]*rawdb.StateDomainChange, error)
}

// prefetchFirst merges only fully resolved cold/hot batches into this request's
// memo. A failed speculative batch has no effect on later authoritative reads.
func (r *PersistentHistoryReader) prefetchFirst(target, head uint64, queries []snapshots.StateHistoryQuery) error {
	return r.prefetchFirstWithLimit(target, head, queries, 256)
}

func (r *PersistentHistoryReader) prefetchFirstWithLimit(target, head uint64, queries []snapshots.StateHistoryQuery, maxPending int) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if !r.firstMemoPinned || !r.hotHistoryBounded || target >= head {
		return nil
	}
	cold, ok := r.coldHistory.(stateDomainChangeColdMixedHistory)
	if !ok {
		return nil
	}
	pending := make([]snapshots.StateHistoryQuery, 0, len(queries))
	seen := make(map[historyFirstKey]bool, len(queries))
	for _, q := range queries {
		k := firstMemoKey(target, head, q)
		if _, ok := r.memoFirst(target, head, q); !ok && !seen[k] {
			pending = append(pending, q)
			seen[k] = true
		}
	}
	if len(pending) == 0 {
		return nil
	}
	// Do not allocate/retain an unbounded plan.
	if maxPending > 0 && len(pending) > maxPending {
		pending = pending[:maxPending]
	}
	changes, err := cold.FirstStateDomainChangesContext(r.coldHistoryContext(), target+1, head, pending)
	if err != nil {
		return err
	}
	if len(changes) != len(pending) {
		return ErrStateDomainHistoryUnavailable
	}
	type hotBatchKey struct {
		owner             common.Address
		generation        uint64
		domain            kvdomains.KVDomain
		headTx, headBlock uint64
	}
	groups := make(map[hotBatchKey][]int)
	for i, q := range pending {
		if err := r.contextError(); err != nil {
			return err
		}
		first := changes[i]
		if first != nil && (first.TxNum <= target || first.TxNum > head || first.FlatDomain != q.FlatDomain || first.Owner != q.Owner || q.FlatDomain == rawdb.StateFlatDomainKVLatest && (first.Generation != q.Generation || first.Domain != q.Domain || string(first.Key) != string(q.Key))) {
			return ErrStateDomainHistoryUnavailable
		}
		hotMinTx := r.hotHistoryMinTx()
		if first != nil && hotMinTx > 0 && first.TxNum < hotMinTx {
			continue
		}
		hotHead, hotBlock := head, r.hotHistoryToBlock
		if first != nil {
			hotHead = first.TxNum
			if first.BlockNum > 0 {
				hotBlock = min(hotBlock, first.BlockNum)
			}
		}
		if q.FlatDomain == rawdb.StateFlatDomainKVLatest {
			group := hotBatchKey{q.Owner, q.Generation, q.Domain, hotHead, hotBlock}
			groups[group] = append(groups[group], i)
			continue
		}
		hot, err := r.readFirstHotStateDomainChangeByKeyThroughBlock(target, hotHead, hotBlock, q.FlatDomain, q.Owner, q.Generation, q.Domain, q.Key)
		if err != nil {
			return err
		}
		if hot != nil && (first == nil || stateDomainChangeLess(hot, first)) {
			changes[i] = hot
		}
	}
	// Preserve the ordinary KV batch's single unindexed-tail pass. Scalar hot
	// lookups for every speculative property would decode the same owner tail
	// repeatedly, even when the requested height needs no cold segment reads.
	// Separate cold first-match bounds remain inclusive for same-tx ordering.
	for group, indices := range groups {
		keys := make([][]byte, len(indices))
		for j, i := range indices {
			keys[j] = pending[i].Key
		}
		hot, err := rawdb.ReadFirstStateKVChangesByKeysBlockRangeContext(r.ctx, r.db, r.hotHistoryFromBlock, group.headBlock, target, group.headTx, group.owner, group.generation, group.domain, keys)
		if err != nil {
			return err
		}
		for _, i := range indices {
			if row := hot[string(pending[i].Key)]; row != nil && (changes[i] == nil || stateDomainChangeLess(row, changes[i])) {
				changes[i] = row
			}
		}
	}
	if err := r.contextError(); err != nil {
		return err
	}
	for i, q := range pending {
		r.rememberFirst(target, head, q, changes[i])
	}
	return nil
}

// PrefetchExecutionAt batches the known read-only constant-call inputs. It is
// advisory: non-cancellation errors are retried by ordinary demand reads, so an
// unused speculative key cannot make an otherwise valid call fail. No errors
// or incomplete batches enter the memo. Account envelopes determine generations
// before planning metadata/system-domain keys; storage slots remain on demand.
func (r *PersistentHistoryReader) PrefetchExecutionAt(block uint64, caller, contract common.Address, versions []int32) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded || block >= r.headNum {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	target, err := r.stateTxNumAtBlockEnd(block)
	if err != nil {
		return r.contextError()
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}
	accounts := []common.Address{common.SystemAccountAddress, contract}
	// An omitted eth_call sender is the empty address. Its optional prefetch
	// cannot supply the system/contract generations needed below and can walk
	// every AccountID-zero candidate without an exact owner match. Leave that
	// address to ordinary demand reads, including any actual caller-state use.
	if caller != (common.Address{}) {
		accounts = append(accounts, caller)
	}
	// Plan hot-tail batching even when no cold segment overlaps [target, head],
	// because hot-history eth_call still reads SystemAccountAddress + contract.
	rawdb.PlanStateHistoryQueryTailOwners(r.db, accounts)

	// Planning pays for itself only if this span can visit a cold segment.
	// A manifest is merely a cost hint here: skipping optional prefetch does
	// not skip, memoize, or prove any authoritative demand-read result.
	if view, ok := r.coldHistory.(interface{ Manifest() *snapshots.Manifest }); ok {
		overlap := false
		if manifest := view.Manifest(); manifest != nil {
			for _, ref := range manifest.Segments {
				if ref.Dataset == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory && ref.ToTxNum > target && ref.FromTxNum <= head {
					overlap = true
					break
				}
			}
		}
		if !overlap {
			return nil
		}
	}
	queries := make([]snapshots.StateHistoryQuery, 0, 3)
	for _, owner := range accounts {
		queries = append(queries, snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner})
	}
	if err := r.prefetchFirst(target, head, queries); err != nil {
		return r.contextError()
	}
	queries = nil
	for _, owner := range []common.Address{common.SystemAccountAddress, contract} {
		raw, exists, err := r.readStateAccountLatestAsOf(owner, block, r.headNum)
		if err != nil {
			return r.contextError()
		}
		if !exists {
			continue
		}
		envelope, err := DecodeStateAccountV2(raw)
		if err != nil {
			continue
		}
		add := func(domain kvdomains.KVDomain, key []byte) {
			queries = append(queries, snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: envelope.AccountKVGeneration, Domain: domain, Key: key})
		}
		if owner == common.SystemAccountAddress {
			for _, key := range tvmExecutionDPKeys {
				if !isDerivedDPKey(key) {
					add(kvdomains.SystemDynamicProperty, []byte(key))
				}
			}
			for _, version := range versions {
				add(kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
			}
		} else {
			if latest, err := r.latestAtHead(); err == nil && latest != nil {
				if headGen, _, genErr := latest.KVGeneration(owner); genErr == nil && headGen == envelope.AccountKVGeneration {
					if _, headMetaOK, metaErr := latest.KVLatest(owner, envelope.AccountKVGeneration, kvdomains.ContractMetadata, contractMetaKVKey); metaErr == nil && !headMetaOK {
						continue
					}
				}
			}
			add(kvdomains.ContractMetadata, contractMetaKVKey)
		}
	}
	if err := r.prefetchFirst(target, head, queries); err != nil {
		return r.contextError()
	}
	return r.contextError()
}

// PrefetchBlockTraceAt batches the deterministic account, contract metadata,
// resource/permission, reward, dynamic-property, and SystemDelegation cold
// lookups for transactions [0, maxTxs) of block before replaying from
// parentBlock. Like PrefetchExecutionAt, it is strictly advisory: non-ctx
// errors fall back cleanly to ordinary demand reads.
func (r *PersistentHistoryReader) PrefetchBlockTraceAt(parentBlock uint64, block *types.Block, maxTxs int, versions []int32) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || block == nil || !r.firstMemoPinned || !r.hotHistoryBounded || parentBlock >= r.headNum {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	txs := block.Transactions()
	if maxTxs > 0 && maxTxs < len(txs) {
		txs = txs[:maxTxs]
	}
	plan := stateReadAheadTargetsForTxs(block.WitnessAddress(), txs)
	targets, delegations, rewardOwners := plan.targets, plan.delegations, plan.rewardOwners
	if len(targets) == 0 && len(delegations) == 0 && len(rewardOwners) == 0 {
		return nil
	}

	target, err := r.stateTxNumAtBlockEnd(parentBlock)
	if err != nil {
		return r.contextError()
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}

	accounts := make([]common.Address, 0, len(targets)+1)
	seenAccounts := make(map[common.Address]struct{}, len(targets)+1)
	addAccount := func(addr common.Address) {
		if addr == (common.Address{}) {
			return
		}
		if _, ok := seenAccounts[addr]; ok {
			return
		}
		seenAccounts[addr] = struct{}{}
		accounts = append(accounts, addr)
	}
	addAccount(common.SystemAccountAddress)
	for _, t := range targets {
		addAccount(t.address)
	}
	rawdb.PlanStateHistoryQueryTailOwners(r.db, accounts)

	// Only run cold multi-key prefetch when a cold history segment overlaps.
	if view, ok := r.coldHistory.(interface{ Manifest() *snapshots.Manifest }); ok {
		overlap := false
		if manifest := view.Manifest(); manifest != nil {
			for _, ref := range manifest.Segments {
				if ref.Dataset == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory && ref.ToTxNum > target && ref.FromTxNum <= head {
					overlap = true
					break
				}
			}
		}
		if !overlap {
			return nil
		}
	}

	// Stage 1: batch all unique account envelopes in one cold pass.
	acctQueries := make([]snapshots.StateHistoryQuery, 0, len(accounts))
	for _, owner := range accounts {
		acctQueries = append(acctQueries, snapshots.StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
		})
	}
	if err := r.prefetchFirstWithLimit(target, head, acctQueries, maxBlockTracePrefetchQueries); err != nil {
		return r.contextError()
	}

	// Stage 2: resolve generations from the warmed account memo and batch
	// deterministic KV reads (especially SystemDelegation, DP, contracts, and
	// account resource/permission aux rows) into a single cold pass.
	kvQueries := make([]snapshots.StateHistoryQuery, 0, min(maxBlockTracePrefetchQueries, len(targets)*3+len(delegations)*6+len(tvmExecutionDPKeys)+len(versions)))
	addKV := func(owner common.Address, gen uint64, domain kvdomains.KVDomain, key []byte) {
		if len(kvQueries) >= maxBlockTracePrefetchQueries {
			return
		}
		kvQueries = append(kvQueries, snapshots.StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: gen,
			Domain:     domain,
			Key:        key,
		})
	}

	if sysRaw, sysExists, err := r.readStateAccountLatestAsOf(common.SystemAccountAddress, parentBlock, r.headNum); err == nil && sysExists {
		if sysEnv, err := DecodeStateAccountV2(sysRaw); err == nil {
			sysGen := sysEnv.AccountKVGeneration
			for _, key := range tvmExecutionDPKeys {
				if !isDerivedDPKey(key) {
					addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte(key))
				}
			}
			for _, version := range versions {
				addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
			}
			if len(delegations) > 0 {
				seenPairs := make(map[[common.AddressLength * 2]byte]struct{}, len(delegations))
				seenLegacy := make(map[common.Address]struct{}, len(delegations)*2)
				for _, d := range delegations {
					var pair [common.AddressLength * 2]byte
					copy(pair[:common.AddressLength], d.owner[:])
					copy(pair[common.AddressLength:], d.receiver[:])
					if _, dup := seenPairs[pair]; !dup {
						seenPairs[pair] = struct{}{}
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(d.owner, d.receiver, false))
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(d.owner, d.receiver, true))
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2From, d.owner[:], d.receiver[:]))
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2To, d.receiver[:], d.owner[:]))
					}
					if _, dup := seenLegacy[d.owner]; !dup {
						seenLegacy[d.owner] = struct{}{}
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.owner[:]))
					}
					if _, dup := seenLegacy[d.receiver]; !dup {
						seenLegacy[d.receiver] = struct{}{}
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.receiver[:]))
					}
				}
			}
			if len(rewardOwners) > 0 {
				seenReward := make(map[common.Address]struct{}, len(rewardOwners))
				for _, ro := range rewardOwners {
					if _, dup := seenReward[ro.owner]; dup {
						continue
					}
					seenReward[ro.owner] = struct{}{}
					addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.BeginCycleStateKey(ro.owner[:]))
					addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.EndCycleStateKey(ro.owner[:]))
				}
			}
		}
	}

	latest, _ := r.latestAtHead()
	for _, t := range targets {
		if len(kvQueries) >= maxBlockTracePrefetchQueries {
			break
		}
		if t.address == common.SystemAccountAddress {
			continue
		}
		raw, exists, err := r.readStateAccountLatestAsOf(t.address, parentBlock, r.headNum)
		if err != nil || !exists {
			continue
		}
		env, err := DecodeStateAccountV2(raw)
		if err != nil {
			continue
		}
		gen := env.AccountKVGeneration
		if t.contract {
			skipMeta := false
			if latest != nil {
				if headGen, _, genErr := latest.KVGeneration(t.address); genErr == nil && headGen == gen {
					if _, headMetaOK, metaErr := latest.KVLatest(t.address, gen, kvdomains.ContractMetadata, contractMetaKVKey); metaErr == nil && !headMetaOK {
						skipMeta = true
					}
				}
			}
			if !skipMeta {
				addKV(t.address, gen, kvdomains.ContractMetadata, contractMetaKVKey)
			}
			addKV(t.address, gen, kvdomains.ContractRuntimeState, contractStateKVKey)
		}
		if t.owner || t.delegationReceiver {
			addKV(t.address, gen, kvdomains.AccountResourceAux, accountResourceKey)
			if t.needsBandwidthV2 {
				addKV(t.address, gen, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH))
			}
			if t.needsEnergyV2 {
				addKV(t.address, gen, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY))
			}
		}
		for _, perm := range t.permissions {
			switch perm {
			case 0:
				addKV(t.address, gen, kvdomains.AccountPermissionAux, accountOwnerPermissionKey)
			case 1:
				addKV(t.address, gen, kvdomains.AccountPermissionAux, accountWitnessPermissionKey)
			default:
				if perm >= 2 {
					addKV(t.address, gen, kvdomains.AccountPermissionAux, accountActivePermissionKey(perm))
				}
			}
		}
	}

	if len(kvQueries) > 0 {
		if err := r.prefetchFirstWithLimit(target, head, kvQueries, maxBlockTracePrefetchQueries); err != nil {
			return r.contextError()
		}
	}
	return r.contextError()
}
