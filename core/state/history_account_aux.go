package state

import (
	"sort"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// StateKVColdAsOf exposes an exact historical prefix view when a cold backend
// can materialize it directly.
type StateKVColdAsOf interface {
	IterateKVAsOfPrefix(domain kvdomains.KVDomain, owner tcommon.Address, generation uint64, logicalPrefix []byte, txNum uint64, fn func(logicalKey, value []byte) (bool, error)) error
}

// StateKVColdBoundary enumerates keys from an immutable latest snapshot. The
// values seed historical reconstruction; changesets still select the as-of values.
type StateKVColdBoundary interface {
	IterateKVLatestPrefix(domain kvdomains.KVDomain, owner tcommon.Address, generation uint64, logicalPrefix []byte, txNum uint64, fn func(logicalKey, value []byte) (bool, error)) error
}

func accountSplitFixedKeys(domain kvdomains.KVDomain) [][]byte {
	switch domain {
	case kvdomains.AccountResourceAux:
		return [][]byte{accountResourceKey}
	case kvdomains.AccountTronPowerAux:
		return [][]byte{accountTronPowerKey}
	case kvdomains.AccountFrozenV2Aux:
		return [][]byte{
			accountFrozenV2BandwidthKey,
			accountFrozenV2EnergyKey,
			accountFrozenV2TronPowerKey,
		}
	default:
		return nil
	}
}

// readAccountSplitFixedKVAsOf resolves one fixed-key split account aux row at
// targetTxNum. If no mutation occurred in (targetTxNum, headTxNum] and the row
// is absent from head latest (e.g. hot latest was pruned while a cold latest
// snapshot covers targetTxNum but not headTxNum), it falls back to the cold
// latest snapshot at targetTxNum.
func (r *PersistentHistoryReader) readAccountSplitFixedKVAsOf(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, targetTxNum, headTxNum uint64) ([]byte, bool, error) {
	if targetTxNum < headTxNum {
		change, err := r.firstStateDomainChangeByKey(targetTxNum, headTxNum, rawdb.StateFlatDomainKVLatest, owner, generation, domain, key)
		if err != nil {
			return nil, false, err
		}
		if change != nil {
			value, exists := previousStateDomainValue(change)
			return value, exists, nil
		}
	}
	value, exists, err := r.latestAtTxNum(headTxNum).KVLatest(owner, generation, domain, key)
	if err != nil {
		return nil, false, err
	}
	if exists {
		return append([]byte(nil), value...), true, nil
	}
	if targetTxNum != headTxNum {
		if coldLatest, ok := r.coldHistory.(coldStateLatestReader); ok {
			coldVal, coldExists, err := coldLatest.GetKVLatest(domain, owner, generation, key, targetTxNum)
			if err != nil {
				return nil, false, err
			}
			if coldExists {
				return append([]byte(nil), coldVal...), true, nil
			}
		}
	}
	return nil, false, nil
}

func (r *PersistentHistoryReader) materializeHistoricalAccountAux(pb *corepb.Account, owner tcommon.Address, generation, blockNum uint64) error {
	return r.materializeHistoricalAccountAuxDomains(pb, owner, generation, blockNum, accountSplitDomains[:])
}

func (r *PersistentHistoryReader) materializeHistoricalAccountAuxDomains(pb *corepb.Account, owner tcommon.Address, generation, blockNum uint64, domains []kvdomains.KVDomain) error {
	if pb == nil {
		return nil
	}
	if len(domains) == 0 {
		clearAccountAuxProto(pb)
		return nil
	}
	wantDomain := make(map[kvdomains.KVDomain]struct{}, len(domains))
	for _, d := range domains {
		wantDomain[d] = struct{}{}
	}
	clearAccountAuxProto(pb)
	targetTxNum, err := r.stateTxNumAtBlockEnd(blockNum)
	if err != nil {
		return err
	}
	headTxNum, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return err
	}
	_, hasColdAsOf := r.coldHistory.(StateKVColdAsOf)
	firstCold, hasColdFirstPrefix := r.coldHistory.(StateDomainChangeColdFirstPrefixHistory)

	// Fast path for production cold Manager (StateDomainChangeColdFirstPrefixHistory)
	// and bounded hot-only Pebble:
	// 1. Fixed/singleton domains (AccountResourceAux, AccountTronPowerAux,
	//    AccountFrozenV2Aux) resolve via routed point lookups (auxKVHistoryRoutingSet
	//    + HistoryColdRangeCache + ImmutableReadCache) with zero prefix scans.
	// 2. Variable-key domains seed from latest at headTxNum and apply the earliest
	//    change per (domain, key) from a single cached cold multi-domain pass plus
	//    a frontier-clamped, earliest-per-key hot pass — eliminating both redundant
	//    segment opens and per-key follow-up readStateKVAsOf calls.
	useFastPath := !hasColdAsOf && (hasColdFirstPrefix || (r.coldHistory == nil && (r.hotHistoryBounded || r.hotHistory != nil) && (r.db != nil || r.hotHistory != nil)))
	var fastVarEntries map[kvdomains.KVDomain]map[string][]byte
	if useFastPath {
		varDomains := make([]kvdomains.KVDomain, 0, len(domains))
		for _, d := range domains {
			if len(accountSplitFixedKeys(d)) == 0 {
				varDomains = append(varDomains, d)
			}
		}
		if len(varDomains) > 0 {
			fastVarEntries = make(map[kvdomains.KVDomain]map[string][]byte, len(varDomains))
			for _, d := range varDomains {
				entries := make(map[string][]byte)
				if err := r.readStateKVLatestPrefixInto(owner, generation, d, nil, headTxNum, entries); err != nil {
					return err
				}
				fastVarEntries[d] = entries
			}
			if targetTxNum < headTxNum {
				var earliest map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange
				recordEarliest := func(change *rawdb.StateDomainChange, clone bool) {
					if change == nil || change.TxNum <= targetTxNum || change.TxNum > headTxNum ||
						change.FlatDomain != rawdb.StateFlatDomainKVLatest ||
						change.Owner != owner || change.Generation != generation {
						return
					}
					if _, wanted := fastVarEntries[change.Domain]; !wanted {
						return
					}
					if earliest == nil {
						earliest = make(map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, len(varDomains))
					}
					byKey := earliest[change.Domain]
					if byKey == nil {
						byKey = make(map[string]*rawdb.StateDomainChange)
						earliest[change.Domain] = byKey
					}
					k := string(change.Key)
					if existing, ok := byKey[k]; ok && !stateDomainChangeLess(change, existing) {
						return
					}
					if clone {
						byKey[k] = cloneHistoryDomainChange(change)
					} else {
						byKey[k] = change
					}
				}
				if hasColdFirstPrefix && targetTxNum != ^uint64(0) {
					coldFirst, err := firstCold.FindFirstStateDomainChangesByDomains(r.coldHistoryContext(), targetTxNum+1, headTxNum, owner, generation, varDomains)
					if err != nil {
						return err
					}
					for _, byKey := range coldFirst {
						for _, ch := range byKey {
							recordEarliest(ch, false)
						}
					}
				}
				if r.hotHistory != nil {
					if r.hotHistoryBounded {
						hotFrom, hotTo, hotMinTx, needHot, err := r.hotHistoryRangeAfterCold(targetTxNum, headTxNum)
						if err != nil {
							return err
						}
						if needHot {
							hotFirst, err := r.hotHistory.FirstChangesByDomains(
								r.ctx, hotFrom, hotTo, targetTxNum, headTxNum, owner, generation, varDomains,
								func(d kvdomains.KVDomain, key []byte) bool {
									if hotMinTx == 0 || earliest == nil {
										return false
									}
									byKey := earliest[d]
									if byKey == nil {
										return false
									}
									cur, ok := byKey[string(key)]
									return ok && cur.TxNum < hotMinTx
								},
							)
							if err != nil {
								return err
							}
							for _, byKey := range hotFirst {
								for _, ch := range byKey {
									recordEarliest(ch, false)
								}
							}
						}
					} else {
						toBlock := r.headNum
						if _, hbTo, ok := r.hotHistory.Bounds(); ok && hbTo > toBlock {
							toBlock = hbTo
						}
						hotFirst, err := r.hotHistory.FirstChangesByDomains(r.ctx, 0, toBlock, targetTxNum, headTxNum, owner, generation, varDomains, nil)
						if err != nil {
							return err
						}
						for _, byKey := range hotFirst {
							for _, ch := range byKey {
								recordEarliest(ch, false)
							}
						}
					}
				} else if r.db != nil {
					if r.hotHistoryBounded {
						hotFrom, hotTo, hotMinTx, needHot, err := r.hotHistoryRangeAfterCold(targetTxNum, headTxNum)
						if err != nil {
							return err
						}
						if needHot {
							hotFirst, err := rawdb.ReadFirstStateDomainChangesByDomainsBlockRangeContext(
								r.ctx, r.db, hotFrom, hotTo, targetTxNum, headTxNum, owner, generation, varDomains,
								func(d kvdomains.KVDomain, key []byte) bool {
									if hotMinTx == 0 || earliest == nil {
										return false
									}
									byKey := earliest[d]
									if byKey == nil {
										return false
									}
									cur, ok := byKey[string(key)]
									return ok && cur.TxNum < hotMinTx
								},
							)
							if err != nil {
								return err
							}
							for _, byKey := range hotFirst {
								for _, ch := range byKey {
									recordEarliest(ch, false)
								}
							}
						}
					} else {
						for _, d := range varDomains {
							if err := r.iterateHotStateDomainChangesByPrefix(targetTxNum, headTxNum, owner, generation, d, nil, func(ch *rawdb.StateDomainChange) (bool, error) {
								recordEarliest(ch, true)
								return true, nil
							}); err != nil {
								return err
							}
						}
					}
				}
				for d, byKey := range earliest {
					entries := fastVarEntries[d]
					for k, ch := range byKey {
						if ch.PrevExists {
							entries[k] = append([]byte(nil), ch.Prev...)
						} else {
							delete(entries, k)
						}
					}
				}
				// Preserve unchanged cold-only values when hot latest was pruned
				// and a cold latest snapshot covers targetTxNum but not headTxNum.
				if boundary, ok := r.coldHistory.(StateKVColdBoundary); ok {
					for _, d := range varDomains {
						entries := fastVarEntries[d]
						changed := earliest[d]
						if err := boundary.IterateKVLatestPrefix(d, owner, generation, nil, targetTxNum, func(key, val []byte) (bool, error) {
							k := string(key)
							if _, exists := entries[k]; exists {
								return true, nil
							}
							if _, wasChanged := changed[k]; wasChanged {
								return true, nil
							}
							entries[k] = append([]byte(nil), val...)
							return true, nil
						}); err != nil {
							return err
						}
					}
				}
			}
		}
	}

	var (
		candidates         map[kvdomains.KVDomain]map[string]struct{}
		changedKeys        map[kvdomains.KVDomain]map[string]struct{}
		targetBoundaryVals map[kvdomains.KVDomain]map[string][]byte
		headBoundaryVals   map[kvdomains.KVDomain]map[string][]byte
	)
	useCandidatePath := !useFastPath && r.coldHistory != nil && !hasColdAsOf
	if useCandidatePath {
		candidates = make(map[kvdomains.KVDomain]map[string]struct{}, len(domains))
		changedKeys = make(map[kvdomains.KVDomain]map[string]struct{}, len(domains))
		for _, domain := range domains {
			candidates[domain] = make(map[string]struct{})
			changedKeys[domain] = make(map[string]struct{})
		}
		if targetTxNum < headTxNum {
			if r.coldHistory != nil {
				if keyed, ok := r.coldHistory.(StateDomainChangeColdPrefixHistory); ok {
					// Production cold history is key-oriented. Enumerate only this
					// account/generation/domain prefix instead of decoding every state
					// mutation between the requested block and head.
					for _, domain := range domains {
						if err := keyed.IterateStateDomainChangesByPrefix(targetTxNum+1, headTxNum, owner, generation, domain, nil, func(change *rawdb.StateDomainChange) (bool, error) {
							if change != nil && change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == owner && change.Generation == generation && change.Domain == domain {
								k := string(change.Key)
								candidates[domain][k] = struct{}{}
								changedKeys[domain][k] = struct{}{}
							}
							return true, nil
						}); err != nil {
							return err
						}
					}
				} else {
					// Preserve the generic compatibility path for test or external cold
					// readers that have not implemented owner-prefix history seeks.
					if err := r.coldHistory.IterateStateDomainChanges(targetTxNum+1, headTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
						if change != nil && change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == owner && change.Generation == generation {
							if _, ok := wantDomain[change.Domain]; ok {
								k := string(change.Key)
								candidates[change.Domain][k] = struct{}{}
								changedKeys[change.Domain][k] = struct{}{}
							}
						}
						return true, nil
					}); err != nil {
						return err
					}
				}
			}
			// Include hot StateDomainChange entries in (targetTxNum, headTxNum] so
			// split-domain keys mutated or deleted above the cold frontier are not
			// missed when reconstructing historical account state.
			if r.hotHistory != nil {
				for _, domain := range domains {
					if err := r.iterateHotStateDomainChangesByPrefix(targetTxNum, headTxNum, owner, generation, domain, nil, func(change *rawdb.StateDomainChange) (bool, error) {
						if change != nil && change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == owner && change.Generation == generation && change.Domain == domain {
							k := string(change.Key)
							candidates[domain][k] = struct{}{}
							changedKeys[domain][k] = struct{}{}
						}
						return true, nil
					}); err != nil {
						return err
					}
				}
			} else if r.db != nil {
				if r.hotHistoryBounded {
					if err := rawdb.IterateStateDomainChangesByDomainsBlockRange(r.db, r.hotHistoryFromBlock, r.hotHistoryToBlock, targetTxNum, headTxNum, owner, generation, domains, func(change *rawdb.StateDomainChange) (bool, error) {
						if change != nil && change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == owner && change.Generation == generation {
							if _, ok := wantDomain[change.Domain]; ok {
								k := string(change.Key)
								candidates[change.Domain][k] = struct{}{}
								changedKeys[change.Domain][k] = struct{}{}
							}
						}
						return true, nil
					}); err != nil {
						return err
					}
				} else {
					for _, domain := range domains {
						if err := r.iterateHotStateDomainChangesByPrefix(targetTxNum, headTxNum, owner, generation, domain, nil, func(change *rawdb.StateDomainChange) (bool, error) {
							if change != nil && change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == owner && change.Generation == generation && change.Domain == domain {
								k := string(change.Key)
								candidates[domain][k] = struct{}{}
								changedKeys[domain][k] = struct{}{}
							}
							return true, nil
						}); err != nil {
							return err
						}
					}
				}
			}
		}
		if r.db != nil {
			// Generation-0 accounts have no physical KVGeneration row; always scan
			// hot StateKVLatest directly for the requested historical generation.
			for _, domain := range domains {
				if err := rawdb.IterateStateKVLatest(r.db, owner, generation, domain, nil, func(key, _ []byte) (bool, error) {
					candidates[domain][string(key)] = struct{}{}
					return true, nil
				}); err != nil {
					return err
				}
			}
		}
		if boundary, ok := r.coldHistory.(StateKVColdBoundary); ok {
			targetBoundaryVals = make(map[kvdomains.KVDomain]map[string][]byte, len(domains))
			if headTxNum != targetTxNum {
				headBoundaryVals = make(map[kvdomains.KVDomain]map[string][]byte, len(domains))
			}
			for _, domain := range domains {
				if err := boundary.IterateKVLatestPrefix(domain, owner, generation, nil, targetTxNum, func(key, val []byte) (bool, error) {
					k := string(key)
					candidates[domain][k] = struct{}{}
					if targetBoundaryVals[domain] == nil {
						targetBoundaryVals[domain] = make(map[string][]byte)
					}
					targetBoundaryVals[domain][k] = append([]byte(nil), val...)
					return true, nil
				}); err != nil {
					return err
				}
				if headTxNum != targetTxNum {
					if err := boundary.IterateKVLatestPrefix(domain, owner, generation, nil, headTxNum, func(key, val []byte) (bool, error) {
						k := string(key)
						candidates[domain][k] = struct{}{}
						if headBoundaryVals[domain] == nil {
							headBoundaryVals[domain] = make(map[string][]byte)
						}
						headBoundaryVals[domain][k] = append([]byte(nil), val...)
						return true, nil
					}); err != nil {
						return err
					}
				}
			}
		}
	}
	loadDomain := func(domain kvdomains.KVDomain, load func(key, value []byte) (bool, error)) error {
		if _, wanted := wantDomain[domain]; !wanted {
			return nil
		}
		if cold, ok := r.coldHistory.(StateKVColdAsOf); ok {
			return cold.IterateKVAsOfPrefix(domain, owner, generation, nil, targetTxNum, load)
		}
		if useFastPath {
			if fixedKeys := accountSplitFixedKeys(domain); len(fixedKeys) > 0 {
				for _, fk := range fixedKeys {
					value, exists, err := r.readAccountSplitFixedKVAsOf(owner, generation, domain, fk, targetTxNum, headTxNum)
					if err != nil {
						return err
					}
					if exists {
						cont, err := load(fk, value)
						if err != nil || !cont {
							return err
						}
					}
				}
				return nil
			}
			for key, value := range fastVarEntries[domain] {
				cont, err := load([]byte(key), value)
				if err != nil || !cont {
					return err
				}
			}
			return nil
		}
		if useCandidatePath {
			for key := range candidates[domain] {
				value, exists, err := r.readStateKVAsOf(owner, generation, domain, []byte(key), blockNum, r.headNum)
				if err != nil {
					return err
				}
				if !exists {
					// If no change occurred in (targetTxNum, headTxNum] and the
					// hot DB/point-reader had no row (e.g. cold backend only
					// exposes StateKVColdBoundary without coldStateLatestReader),
					// fall back to the owned boundary seed captured above.
					if _, changed := changedKeys[domain][key]; !changed {
						if seed, ok := targetBoundaryVals[domain][key]; ok {
							value, exists = seed, true
						} else if seed, ok := headBoundaryVals[domain][key]; ok {
							value, exists = seed, true
						}
					}
				}
				if exists {
					if _, err := load([]byte(key), value); err != nil {
						return err
					}
				}
			}
			return nil
		}
		cfg, ok := snapshots.DefaultDomainRegistry().Dataset(snapshots.SegmentDatasetStateDomainChange)
		if !ok || cfg.IterateHotAccountKVPrefixAsOf == nil {
			return ErrStateDomainHistoryUnavailable
		}
		return cfg.IterateHotAccountKVPrefixAsOf(r.db, owner, domain, nil, targetTxNum, headTxNum, load)
	}

	return materializeAccountAuxRows(pb, wantDomain, loadDomain)
}

// Head snapshots can provide latest rows without retaining block tx ranges.
func (r *PersistentHistoryReader) materializeHeadAccountAuxFromLatest(latest hotStateLatestReader, pb *corepb.Account, owner tcommon.Address, generation uint64, domains []kvdomains.KVDomain) error {
	want := make(map[kvdomains.KVDomain]struct{}, len(domains))
	for _, d := range domains {
		want[d] = struct{}{}
	}
	clearAccountAuxProto(pb)
	return materializeAccountAuxRows(pb, want, func(domain kvdomains.KVDomain, load func([]byte, []byte) (bool, error)) error {
		if _, ok := want[domain]; !ok {
			return nil
		}
		keys := accountSplitFixedKeys(domain)
		if len(keys) == 0 {
			return r.readStateKVLatestPrefixWithReader(latest, owner, generation, domain, nil, load)
		}
		for _, key := range keys {
			value, ok, err := latest.KVLatest(owner, generation, domain, key)
			if err != nil {
				return err
			}
			if ok {
				if cont, err := load(key, value); err != nil || !cont {
					return err
				}
			}
		}
		return nil
	})
}

func materializeAccountAuxRows(pb *corepb.Account, wantDomain map[kvdomains.KVDomain]struct{}, loadDomain func(kvdomains.KVDomain, func([]byte, []byte) (bool, error)) error) error {
	for _, domain := range accountAuxDomains {
		if _, wanted := wantDomain[domain]; !wanted {
			continue
		}
		values := accountAuxMap(pb, domain, true)
		load := func(key, value []byte) (bool, error) {
			decoded, err := decodeAccountAuxInt64(value)
			if err != nil {
				return false, err
			}
			values[string(key)] = decoded
			return true, nil
		}
		if err := loadDomain(domain, load); err != nil {
			return err
		}
	}

	clearAccountPermissionProto(pb)
	loadPermission := func(key, value []byte) (bool, error) {
		permission, kind, err := decodeAccountPermissionRow(key, value)
		if err != nil {
			return false, err
		}
		switch kind {
		case accountOwnerPermissionKey[0]:
			pb.OwnerPermission = permission
		case accountWitnessPermissionKey[0]:
			pb.WitnessPermission = permission
		case accountActivePermissionRoot[0]:
			pb.ActivePermission = append(pb.ActivePermission, permission)
		}
		return true, nil
	}
	if err := loadDomain(kvdomains.AccountPermissionAux, loadPermission); err != nil {
		return err
	}
	sort.Slice(pb.ActivePermission, func(i, j int) bool {
		return pb.ActivePermission[i].GetId() < pb.ActivePermission[j].GetId()
	})

	type indexedVote struct {
		index uint32
		vote  *corepb.Vote
	}
	votes := make([]indexedVote, 0)
	loadVote := func(key, value []byte) (bool, error) {
		index, vote, err := decodeAccountVoteRow(key, value)
		if err != nil {
			return false, err
		}
		votes = append(votes, indexedVote{index: index, vote: vote})
		return true, nil
	}
	if err := loadDomain(kvdomains.AccountVotesAux, loadVote); err != nil {
		return err
	}
	sort.Slice(votes, func(i, j int) bool { return votes[i].index < votes[j].index })
	clearAccountVotesProto(pb)
	for _, row := range votes {
		pb.Votes = append(pb.Votes, row.vote)
	}

	frozenBandwidth := make([]accountFrozenBandwidthRow, 0, 2)
	if err := loadDomain(kvdomains.AccountFrozenBandwidthAux, func(key, value []byte) (bool, error) {
		row, err := decodeAccountFrozenBandwidthRow(key, value)
		if err != nil {
			return false, err
		}
		frozenBandwidth = append(frozenBandwidth, row)
		return true, nil
	}); err != nil {
		return err
	}
	sort.Slice(frozenBandwidth, func(i, j int) bool { return frozenBandwidth[i].index < frozenBandwidth[j].index })
	clearAccountStakeV1Proto(pb)
	for _, row := range frozenBandwidth {
		pb.Frozen = append(pb.Frozen, row.entry)
	}
	if err := loadDomain(kvdomains.AccountTronPowerAux, func(key, value []byte) (bool, error) {
		tronPower, err := decodeAccountTronPower(key, value)
		if err != nil {
			return false, err
		}
		pb.TronPower = tronPower
		return true, nil
	}); err != nil {
		return err
	}

	frozen := make([]accountFrozenV2Row, 0, 3)
	if err := loadDomain(kvdomains.AccountFrozenV2Aux, func(key, value []byte) (bool, error) {
		row, err := decodeAccountFrozenV2Row(key, value)
		if err != nil {
			return false, err
		}
		frozen = append(frozen, row)
		return true, nil
	}); err != nil {
		return err
	}
	unfrozen := make([]accountUnfrozenV2Row, 0, 32)
	if err := loadDomain(kvdomains.AccountUnfrozenV2Aux, func(key, value []byte) (bool, error) {
		row, err := decodeAccountUnfrozenV2Row(key, value)
		if err != nil {
			return false, err
		}
		unfrozen = append(unfrozen, row)
		return true, nil
	}); err != nil {
		return err
	}
	sort.Slice(frozen, func(i, j int) bool { return frozen[i].ordinal < frozen[j].ordinal })
	sort.Slice(unfrozen, func(i, j int) bool { return unfrozen[i].seq < unfrozen[j].seq })
	clearAccountStakeV2Proto(pb)
	for _, row := range frozen {
		pb.FrozenV2 = append(pb.FrozenV2, &corepb.Account_FreezeV2{Type: row.resource, Amount: row.amount})
	}
	for _, row := range unfrozen {
		pb.UnfrozenV2 = append(pb.UnfrozenV2, row.entry)
	}

	frozenSupply := make([]accountFrozenSupplyRow, 0, 10)
	if err := loadDomain(kvdomains.AccountFrozenSupplyAux, func(key, value []byte) (bool, error) {
		row, err := decodeAccountFrozenSupplyRow(key, value)
		if err != nil {
			return false, err
		}
		frozenSupply = append(frozenSupply, row)
		return true, nil
	}); err != nil {
		return err
	}
	sort.Slice(frozenSupply, func(i, j int) bool { return frozenSupply[i].index < frozenSupply[j].index })
	clearAccountFrozenSupplyProto(pb)
	for _, row := range frozenSupply {
		pb.FrozenSupply = append(pb.FrozenSupply, row.entry)
	}
	clearAccountResourceProto(pb)
	if err := loadDomain(kvdomains.AccountResourceAux, func(key, value []byte) (bool, error) {
		resource, err := decodeHistoricalAccountResource(key, value)
		if err != nil {
			return false, err
		}
		pb.AccountResource = resource
		return true, nil
	}); err != nil {
		return err
	}
	return nil
}
