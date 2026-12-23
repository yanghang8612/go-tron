package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type transactionVersionedStorageKey struct {
	address tcommon.Address
	key     tcommon.Hash
}

type rebasedGenIncarnation struct {
	startJournalIdx            int
	isCreated                  bool
	implicitOnly               bool
	hasPrefixImplicit          bool
	terminalDeleteRollbackOnly bool
	delta                      uint64
	fromGen                    uint64
	toGen                      uint64
	prevGen                    uint64
	prevExists                 bool
}

type unbindGenBoundary struct {
	firstKind              uint8 // 1 = accountChange(prev==nil), 2 = kvResetChange
	firstAnchorIdx         int
	firstResetPrevGen      uint64
	firstResetPrevGenDirty bool
	hasFirstReset          bool
	firstIncarnation       uint64
	hasFirstIncarnation    bool
}

// SetTransactionVersionedValueReader binds a speculative StateDB to one
// immutable transaction boundary. Local writes made after binding still win:
// account objects and account-KV dirty rows are consulted before this reader.
func (s *StateDB) SetTransactionVersionedValueReader(reader TransactionVersionedValueReader, txIndex int) {
	if s == nil {
		return
	}
	s.clearLegacyDelegationCache()
	s.clearLegacyStorageRowCache()
	var (
		reconcileAddrs     []tcommon.Address
		reconcileMetaAddrs []tcommon.Address
		rebasedGens        map[tcommon.Address]rebasedGenIncarnation
	)
	if reader != nil || s.transactionVersionedReader != nil {
		leavingVersioned := s.transactionVersionedReader != nil
		// R8-P2-03: Restore any objects hidden by the previous versioned
		// reader's account tombstone before running unbind/rebind reconciliation
		// so pending local KV deletions / zero-storage writes on durable
		// accounts are never lost merely because a read observed the tombstone.
		if len(s.transactionVersionedHidden) > 0 {
			for addr, hidden := range s.transactionVersionedHidden {
				if hidden == nil {
					continue
				}
				if s.stateObjects[addr] == nil {
					if hidden.dirtySet == nil {
						hidden.dirtySet = s.dirtyObjects
					}
					s.stateObjects[addr] = hidden
					if stateObjectHasLocalState(hidden) || hidden.dirty {
						s.dirtyObjects[addr] = struct{}{}
					}
					if s.transactionVersionedHydrated != nil {
						s.transactionVersionedHydrated[addr] = struct{}{}
					}
				}
			}
			s.transactionVersionedHidden = nil
		}
		var (
			postMarkBoundaries      map[tcommon.Address]unbindGenBoundary
			postMarkBoundariesBuilt bool
		)
		ensurePostMarkBoundaries := func() map[tcommon.Address]unbindGenBoundary {
			if !postMarkBoundariesBuilt {
				postMarkBoundaries = s.buildPostMarkGenBoundaries()
				postMarkBoundariesBuilt = true
			}
			return postMarkBoundaries
		}
		for addr, obj := range s.stateObjects {
			if obj == nil {
				continue
			}
			// Evict unmutated objects that were hydrated from a speculative
			// versioned reader so speculative account fields / KV generation
			// cannot survive unbinding or rebinding (ignoring stale obj.dirty
			// left behind after reverting a KV or storage write). Also recheck
			// retained durable-absent wrappers (e.g. KV-only tombstones kept
			// across a direct rebind with no intervening read before unbind).
			hydrated := false
			if s.transactionVersionedHydrated != nil {
				_, hydrated = s.transactionVersionedHydrated[addr]
			}
			hasSpecOrigin := obj.speculativeGenOrigin != speculativeGenOriginNone
			retainedDurableAbsent := obj.blockStartLatestLoaded && !obj.blockStartLatestExists
			if !hydrated && !hasSpecOrigin && leavingVersioned && retainedDurableAbsent {
				// R10-P1-03 / R11-P1-03 / R12-P1-02: Re-evaluate unhydrated
				// durable-absent wrappers on EVERY reader transition (both
				// direct rebind R2 -> R3 and final detach). Evict non-material
				// wrappers unless the incoming reader supplies a live account
				// that needs local KV tombstones / zero-storage writes preserved;
				// recompute the effective durable or previously published
				// namespace for surviving material wrappers without an explicit
				// generation transition. Already-published synthetic owners
				// match st.gen in O(1) without extra DB reads or dirtying.
				if !stateObjectHasMaterialLocalState(obj) {
					preserveForRebind := (len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 || obj.contractMetaDirty) &&
						readerHasLiveAccount(reader, txIndex, addr)
					if !preserveForRebind {
						s.markFlushedSyntheticOwnerDirty(addr)
						delete(s.stateObjects, addr)
						delete(s.dirtyObjects, addr)
						delete(s.dirtyContractMeta, addr)
						continue
					}
				}
				if !obj.deleted && !obj.selfDestructed && !obj.accountKVGenerationDirty && stateObjectHasMaterialLocalState(obj) {
					prevGen := obj.accountKVGeneration
					if wantGen, ok := s.recomputeDurableAbsentGeneration(addr); ok && prevGen != wantGen {
						obj.accountKVGeneration = wantGen
						obj.invalidateAccountProto()
						s.markFlushedSyntheticOwnerDirty(addr)
						if rebasedGens == nil {
							rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
						}
						rebasedGens[addr] = rebasedGenIncarnation{
							startJournalIdx: -1,
							implicitOnly:    true,
							fromGen:         prevGen,
							toGen:           wantGen,
						}
					}
				}
			} else if hydrated || hasSpecOrigin {
				s.markFlushedSyntheticOwnerDirty(addr)
				if !stateObjectHasLocalState(obj) {
					delete(s.stateObjects, addr)
					delete(s.dirtyObjects, addr)
					delete(s.dirtyContractMeta, addr)
					continue
				}
				if leavingVersioned && (obj.deleted || obj.selfDestructed) {
					// R8-P2-04 / R9-P1-03 / R9-P2-01 / R10-P1-02 / R10-P2-01:
					// Reload durable generation, KV root, and block-start envelope
					// on deleted/self-destructed objects, and rebase any created
					// or reset incarnation (including repeated recreations and
					// copies) so rollback cannot expose durable namespaces.
					prevGen := obj.accountKVGeneration
					deferGen := obj.created || obj.accountKVGenerationDirty || hasSpecOrigin
					s.reloadDurableDeletedObjectForUnbind(addr, obj, deferGen)
					if stateObjectIsCleanCommittedTombstone(obj) {
						obj.dirty = false
						delete(s.dirtyObjects, addr)
						delete(s.dirtyContractMeta, addr)
					}
					explicitBumped := false
					if deferGen {
						if rb, bumped := s.reconcileGenerationForUnbind(addr, obj, ensurePostMarkBoundaries(), false); bumped {
							if rebasedGens == nil {
								rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
							}
							rebasedGens[addr] = rb
							explicitBumped = true
						}
					}
					if !explicitBumped {
						// R14-P2-03: For a durable-absent account, terminal
						// deletion reloads the durable counter onto
						// obj.accountKVGeneration, while any surviving
						// pre-delete buffered storage preimages belong to the
						// live material incarnation that RevertToSnapshot would
						// restore.
						targetPreimageGen := obj.accountKVGeneration
						terminalDeleteRollbackOnly := false
						if !obj.blockStartLatestExists && !obj.created && !obj.accountKVGenerationDirty {
							// R17-P3-01: Resolve the pre-delete live material
							// incarnation (honoring promoted live owners even
							// while obj.deleted/obj.selfDestructed is true) so
							// rollback restores the preimage at its exact live
							// generation instead of advancing by +1.
							if matGen, ok := s.recomputeDurableAbsentGenerationWithOptions(addr, true); ok {
								targetPreimageGen = matGen
								_, hasSynth := s.effectiveCurrentSyntheticOwner(addr)
								_, hasLive := s.effectiveLivePublishedOwner(addr)
								fg, hasFG := s.effectiveCurrentKVGeneration(addr)
								hasPublishedGen := hasFG && fg.curExists
								terminalDeleteRollbackOnly = targetPreimageGen > obj.accountKVGeneration || (!hasSynth && !hasLive && !hasPublishedGen)
							}
						}
						if targetPreimageGen != prevGen || terminalDeleteRollbackOnly {
							if rebasedGens == nil {
								rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
							}
							rebasedGens[addr] = rebasedGenIncarnation{
								startJournalIdx:            -1,
								implicitOnly:               true,
								terminalDeleteRollbackOnly: terminalDeleteRollbackOnly,
								fromGen:                    prevGen,
								toGen:                      targetPreimageGen,
							}
						}
					}
				} else if leavingVersioned && obj.created {
					// R8-P1-03 / R9-P1-03 / R10-P1-02 / R10-P2-01: A created
					// replacement over a speculative tombstone must never reuse a
					// populated durable generation (including across nested resets,
					// repeated DeleteAccount+CreateAccount, and copies).
					if rb, bumped := s.reconcileGenerationForUnbind(addr, obj, ensurePostMarkBoundaries(), true); bumped {
						if rebasedGens == nil {
							rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
						}
						rebasedGens[addr] = rb
					}
				} else {
					prevGen := obj.accountKVGeneration
					if !obj.created && !obj.deleted && (!hasFullLocalAccount(obj) || !obj.codeDirty || !obj.accountKVGenerationDirty) {
						if s.reloadDurableAccountFieldsForUnbind(addr, obj, reader, txIndex) {
							if leavingVersioned && !obj.accountKVGenerationDirty && len(s.storagePreimages) > s.versionedBindPreimageMark {
								if wantGen, ok := s.recomputeDurableAbsentGeneration(addr); ok && wantGen != prevGen {
									if rebasedGens == nil {
										rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
									}
									rebasedGens[addr] = rebasedGenIncarnation{
										startJournalIdx: -1,
										implicitOnly:    true,
										fromGen:         prevGen,
										toGen:           wantGen,
									}
								}
							}
							delete(s.stateObjects, addr)
							delete(s.dirtyObjects, addr)
							delete(s.dirtyContractMeta, addr)
							continue
						}
					}
					explicitBumped := false
					if leavingVersioned && (obj.accountKVGenerationDirty || hasSpecOrigin) {
						// R9-P2-01 / R10-P2-01: Ensure an explicit ResetAccountKV
						// (including on a copied state) allocates a namespace
						// strictly newer than durable/published incarnations.
						if rb, bumped := s.reconcileGenerationForUnbind(addr, obj, ensurePostMarkBoundaries(), false); bumped {
							if rebasedGens == nil {
								rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
							}
							rebasedGens[addr] = rb
							explicitBumped = true
						}
					}
					if leavingVersioned && !explicitBumped && obj.accountKVGeneration != prevGen {
						// R11-P2-03: Reconcile buffered storage preimages when
						// durable live/absent reload implicitly corrects the
						// surviving object's generation (up or down).
						if rebasedGens == nil {
							rebasedGens = make(map[tcommon.Address]rebasedGenIncarnation, 2)
						}
						rebasedGens[addr] = rebasedGenIncarnation{
							startJournalIdx: -1,
							implicitOnly:    true,
							fromGen:         prevGen,
							toGen:           obj.accountKVGeneration,
						}
					}
				}
			}
			if leavingVersioned && reader == nil {
				obj.speculativeGenOrigin = speculativeGenOriginNone
				obj.speculativeFirstGen = 0
				obj.hasSpeculativeFirstGen = false
			}
			// Any surviving local dirtyStorage/kvDirty writes staged while bound
			// to a versioned reader may carry speculative pre-images or
			// reconciledOpt markers from that reader. Reset them on unbind/rebind
			// so a subsequent direct Commit() reloads exact durable pre-images.
			if leavingVersioned {
				for slot, origin := range obj.dirtyStorage {
					origin.loaded = false
					origin.physical = nil
					origin.reconciledOpt = false
					origin.reconciledAddrHash = tcommon.Hash{}
					obj.dirtyStorage[slot] = origin
				}
				if len(obj.dirtyStorage) > 0 && !obj.deleted && !obj.selfDestructed {
					reconcileAddrs = append(reconcileAddrs, addr)
				}
				if obj.contractMetaDirty && !obj.deleted && !obj.selfDestructed {
					reconcileMetaAddrs = append(reconcileMetaAddrs, addr)
				}
				for mk, entry := range obj.kvDirty {
					if entry.prevLoaded {
						entry.prevLoaded = false
						entry.prev = nil
						entry.prevExists = false
						obj.kvDirty[mk] = entry
					}
				}
			}
			// Drop clean (non-dirty) storage cache entries that may hold
			// speculative versioned values or stale pre-binding values.
			if len(obj.storage) > 0 {
				if len(obj.dirtyStorage) == 0 {
					clear(obj.storage)
				} else {
					for slot := range obj.storage {
						if _, dirty := obj.dirtyStorage[slot]; !dirty {
							delete(obj.storage, slot)
						}
					}
				}
			}
			clearCleanSplitDomainCaches(obj)
			if !obj.contractMetaDirty {
				if _, dirty := obj.kvDirty[contractMetaCompositeKey]; !dirty {
					invalidateAccountKVMaterialization(obj, kvdomains.ContractMetadata)
				}
			}
		}
		// Scrub and rebase journal-owned speculative before-images captured while
		// bound to a versioned reader so subsequent Snapshot/Revert or temporal
		// history collection never resurrects speculative pre-images after unbind.
		if leavingVersioned && s.journal != nil {
			s.scrubJournalForVersionedUnbind(rebasedGens, reader, txIndex)
		}
		// R27-P1-02 / R28-P1-02: Scrub copied-unpublished and local no-journal
		// speculative preimages and block authoritative history publication
		// whenever a bound copy or local no-journal write detaches/rebinds or
		// generation rebasing invalidates inherited unpublished entries.
		if leavingVersioned {
			hasLocalNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 ||
				len(s.domainStageRetainedNoJournalAccounts) > 0 || len(s.domainStageRetainedNoJournalKVs) > 0
			if s.copiedUnpublishedFromVersioned || (s.localNoJournalFromVersioned && hasLocalNoJournal) || (len(rebasedGens) > 0 && s.hasAnyCopiedUnpublishedHistory()) {
				s.scrubCopiedUnpublishedForVersionedUnbind()
			} else if s.localNoJournalFromVersioned {
				s.localNoJournalFromVersioned = false
			}
		}
	}
	wasBound := s.transactionVersionedReader != nil
	s.transactionVersionedReader = reader
	s.transactionVersionedTxIndex = txIndex
	s.lastStateObject = nil
	if reader == nil {
		s.transactionVersionedHydrated = nil
		s.transactionVersionedMissing = nil
		s.transactionVersionedHidden = nil
		s.transactionVersionedStorageChecked = nil
		s.versionedBindJournalMark = 0
		s.versionedBindPreimageMark = 0
		s.versionedSessionJournalMark = 0
		s.versionedSessionPreimageMark = 0
	} else {
		s.transactionVersionedHydrated = make(map[tcommon.Address]struct{}, 16)
		s.transactionVersionedMissing = make(map[tcommon.Address]struct{}, 4)
		s.transactionVersionedHidden = nil
		s.transactionVersionedStorageChecked = make(map[transactionVersionedStorageKey]struct{}, 16)
		if !wasBound {
			s.versionedSessionJournalMark = s.journal.length()
			s.versionedSessionPreimageMark = len(s.storagePreimages)
		}
		s.versionedBindJournalMark = s.journal.length()
		s.versionedBindPreimageMark = len(s.storagePreimages)
	}
	// R8-P1-04: Re-stage retained typed SetContract intent against the newly
	// active durable/rebound state before storage opt-reconciliation or history
	// flush so speculative no-op SetContract(M) / SetContract(nil) emits exact
	// ContractMetadata history and never leaves an unjournaled Commit mutation.
	if len(reconcileMetaAddrs) > 0 {
		if len(reconcileMetaAddrs) > 1 {
			slices.SortFunc(reconcileMetaAddrs, func(a, b tcommon.Address) int {
				return bytes.Compare(a[:], b[:])
			})
		}
		for _, addr := range reconcileMetaAddrs {
			if reader != nil {
				s.getStateObjectWithoutAccess(addr)
			}
			obj := s.stateObjects[addr]
			if obj == nil || !obj.contractMetaDirty || obj.deleted || obj.selfDestructed {
				continue
			}
			if err := s.reconcileDirtyContractMetadataForObject(obj); err != nil {
				s.recordStateError(fmt.Sprintf("reconcile contract metadata %s", addr.Hex()), err)
				s.needContractMetaReconcile = true
				continue
			}
			if reader != nil {
				s.needContractMetaReconcile = true
			} else if obj.contractMeta == nil && obj.blockStartLatestLoaded && !obj.blockStartLatestExists && !stateObjectHasMaterialLocalState(obj) {
				s.markFlushedSyntheticOwnerDirty(addr)
				delete(s.stateObjects, addr)
				delete(s.dirtyObjects, addr)
				delete(s.dirtyContractMeta, addr)
			}
		}
	}
	if len(reconcileAddrs) > 0 {
		if len(reconcileAddrs) > 1 {
			slices.SortFunc(reconcileAddrs, func(a, b tcommon.Address) int {
				return bytes.Compare(a[:], b[:])
			})
		}
		for _, addr := range reconcileAddrs {
			if reader != nil {
				s.getStateObjectWithoutAccess(addr)
			}
			if obj := s.stateObjects[addr]; obj != nil && !obj.deleted && !obj.selfDestructed && len(obj.dirtyStorage) > 0 {
				if err := s.reconcileDirtyStorageOnLayoutChange(obj); err != nil {
					s.needStorageOptReconcile = true
				}
			}
		}
	}
}

func (s *StateDB) reloadDurableDeletedObjectForUnbind(addr tcommon.Address, obj *stateObject, deferCreatedGen bool) {
	if s == nil || obj == nil {
		return
	}
	raw, exists, err := s.readStateAccountLatestForHydration(addr)
	if err != nil {
		s.setError(fmt.Errorf("reload durable deleted account %s on versioned reader unbind: %w", addr.Hex(), err))
		return
	}
	if exists && len(raw) > 0 {
		ownedData := bytes.Clone(raw)
		fields, decodeErr := splitStateAccountV3(ownedData)
		if decodeErr != nil {
			s.setError(fmt.Errorf("decode durable deleted account %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
			return
		}
		obj.blockStartLatest = ownedData
		obj.blockStartLatestExists = true
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = false
		copy(obj.accountKVRoot[:], fields.accountKVRoot)
		if !obj.created && !obj.accountKVGenerationDirty {
			obj.accountKVGeneration = fields.accountKVGeneration
		} else if obj.created && !deferCreatedGen {
			maxDurable := fields.accountKVGeneration
			if durableGen, genExists, genErr := s.readDurableStateKVGeneration(addr); genErr != nil {
				s.setError(fmt.Errorf("reload durable deleted kv generation %s on versioned reader unbind: %w", addr.Hex(), genErr))
				return
			} else if genExists && durableGen > maxDurable {
				maxDurable = durableGen
			}
			if obj.accountKVGeneration <= maxDurable {
				obj.accountKVGeneration = maxDurable + 1
				obj.accountKVGenerationDirty = true
			}
		}
		return
	}
	obj.blockStartLatest = nil
	obj.blockStartLatestExists = false
	obj.blockStartLatestLoaded = true
	obj.blockStartLatestAliased = false
	obj.accountKVRoot = EmptyKVRoot
	if !obj.accountKVGenerationDirty && !deferCreatedGen {
		if !obj.created {
			// R12-P1-01 / R13-P1-01 / R15-P1-03 / R17-P1-01 / R17-P1-02: Preserve
			// settled published synthetic/flushed (or copy-inherited) generation
			// on terminal deletion without letting an unaccepted provisional
			// preview or rollback-invalidated local layer contaminate
			// obj.accountKVGeneration.
			if st, hasSynth := s.settledSyntheticOwner(addr); hasSynth {
				obj.accountKVGeneration = st.gen
				return
			}
			if fg, hasFG := s.settledKVGeneration(addr); hasFG && fg.curExists {
				obj.accountKVGeneration = fg.curGen
				return
			}
		}
		durableGen, genExists, genErr := s.readDurableStateKVGeneration(addr)
		if genErr != nil {
			s.setError(fmt.Errorf("reload durable deleted kv generation %s on versioned reader unbind: %w", addr.Hex(), genErr))
			return
		}
		if genExists {
			if !obj.created {
				obj.accountKVGeneration = durableGen
			} else if obj.accountKVGeneration <= durableGen {
				obj.accountKVGeneration = durableGen + 1
				obj.accountKVGenerationDirty = true
			}
		} else if !obj.created {
			obj.accountKVGeneration = 0
		}
	}
}

func (s *StateDB) readMaxExistingIncarnationForUnbind(addr tcommon.Address, obj *stateObject, updateBlockStart bool) (hasExisting bool, maxGen uint64, envExists bool, envGen uint64, durableGenRow uint64, genRowExists bool, ok bool) {
	raw, exists, err := s.readStateAccountLatestForHydration(addr)
	if err != nil {
		s.setError(fmt.Errorf("reload durable account %s for generation unbind: %w", addr.Hex(), err))
		return false, 0, false, 0, 0, false, false
	}
	if exists && len(raw) > 0 {
		ownedData := bytes.Clone(raw)
		fields, decodeErr := splitStateAccountV3(ownedData)
		if decodeErr != nil {
			s.setError(fmt.Errorf("decode durable account %s for generation unbind: %w", addr.Hex(), decodeErr))
			return false, 0, false, 0, 0, false, false
		}
		envExists = true
		envGen = fields.accountKVGeneration
		if updateBlockStart {
			obj.blockStartLatest = ownedData
			obj.blockStartLatestExists = true
			obj.blockStartLatestLoaded = true
			obj.blockStartLatestAliased = false
		}
	} else if updateBlockStart {
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = false
	}
	durableGenRow, genRowExists, genErr := s.readDurableStateKVGeneration(addr)
	if genErr != nil {
		s.setError(fmt.Errorf("reload durable kv generation %s for generation unbind: %w", addr.Hex(), genErr))
		return false, 0, false, 0, 0, false, false
	}
	hasExisting = envExists || genRowExists
	maxGen = envGen
	if genRowExists && durableGenRow > maxGen {
		maxGen = durableGenRow
	}
	if fg, okFG := s.effectiveCurrentKVGeneration(addr); okFG && fg.curExists {
		if !hasExisting || fg.curGen > maxGen {
			maxGen = fg.curGen
		}
		hasExisting = true
	}
	if fg, okFG := s.settledKVGeneration(addr); okFG && fg.curExists {
		if !hasExisting || fg.curGen > maxGen {
			maxGen = fg.curGen
		}
		hasExisting = true
	}
	if st, okSynth := s.effectiveCurrentSyntheticOwner(addr); okSynth {
		// R11-P1-04 / R12-P2-04: A previously published or independently
		// collected generation-0 synthetic owner occupies generation 0 even when
		// no KVGeneration row was written yet.
		if !hasExisting || st.gen > maxGen {
			maxGen = st.gen
		}
		hasExisting = true
	}
	if st, okSynth := s.settledSyntheticOwner(addr); okSynth {
		if !hasExisting || st.gen > maxGen {
			maxGen = st.gen
		}
		hasExisting = true
	}
	return hasExisting, maxGen, envExists, envGen, durableGenRow, genRowExists, true
}

func (s *StateDB) recomputeDurableAbsentGeneration(addr tcommon.Address) (uint64, bool) {
	return s.recomputeDurableAbsentGenerationWithOptions(addr, false)
}

func (s *StateDB) recomputeDurableAbsentGenerationWithOptions(addr tcommon.Address, allowDeletedLiveOwner bool) (uint64, bool) {
	// R17-P1-01: effectiveCurrentSyntheticOwner, effectiveLivePublishedOwner,
	// and effectiveCurrentKVGeneration uniformly skip rollback-invalidated local
	// layers and fall back to immutable mark-0 copiedPublished.
	if st, ok := s.effectiveCurrentSyntheticOwner(addr); ok {
		return st.gen, true
	}
	// R14-P1-02 / R15-P1-01 / R16-P1-01 / R16-P1-02 / R17-P3-01: Preserve an
	// actively live published owner incarnation without advancing it (both on
	// the publishing StateDB and across nested copies), while deleted/absent
	// published counters advance by +1. For pre-delete rollback preimages
	// (allowDeletedLiveOwner=true), honor the pre-delete published live owner
	// incarnation even while the current wrapper is deleted.
	if liveGen, isLive := s.effectiveLivePublishedOwner(addr); isLive {
		if allowDeletedLiveOwner {
			return liveGen, true
		}
		if obj := s.stateObjects[addr]; obj == nil || (!obj.deleted && !obj.selfDestructed) {
			return liveGen, true
		}
	}
	durableGen, genExists, genErr := s.readDurableStateKVGeneration(addr)
	if genErr != nil {
		s.setError(fmt.Errorf("reload durable kv generation %s on versioned reader unbind: %w", addr.Hex(), genErr))
		return 0, false
	}
	if fg, okFG := s.effectiveCurrentKVGeneration(addr); okFG && fg.curExists {
		if !genExists || fg.curGen > durableGen {
			durableGen = fg.curGen
			genExists = true
		}
	}
	if genExists {
		return durableGen + 1, true
	}
	return 0, true
}

func (s *StateDB) buildPostMarkGenBoundaries() map[tcommon.Address]unbindGenBoundary {
	if s == nil || s.journal == nil {
		return nil
	}
	// R13-P2-07 / R14-P1-05: Scan speculative generation boundaries starting
	// from the authoritative flushedJournalMark / active binding mark (never an
	// unaccepted preview watermark or capture-init journalMark) so neither
	// previews nor mid-block capture setup can suppress detach rebasing.
	scanStart := s.changeSet.flushedJournalMark
	if s.versionedBindJournalMark > scanStart {
		scanStart = s.versionedBindJournalMark
	}
	if scanStart < 0 {
		scanStart = 0
	}
	if scanStart >= len(s.journal.entries) {
		return nil
	}
	s.versionedUnbindJournalScans++
	var boundaries map[tcommon.Address]unbindGenBoundary
	for i := scanStart; i < len(s.journal.entries); i++ {
		switch e := s.journal.entries[i].(type) {
		case accountChange:
			if e.prev == nil {
				if boundaries == nil {
					boundaries = make(map[tcommon.Address]unbindGenBoundary, 4)
				}
				if _, exists := boundaries[e.address]; !exists {
					boundaries[e.address] = unbindGenBoundary{
						firstKind:      1,
						firstAnchorIdx: i,
					}
				}
			}
		case *accountChange:
			if e != nil && e.prev == nil {
				if boundaries == nil {
					boundaries = make(map[tcommon.Address]unbindGenBoundary, 4)
				}
				if _, exists := boundaries[e.address]; !exists {
					boundaries[e.address] = unbindGenBoundary{
						firstKind:      1,
						firstAnchorIdx: i,
					}
				}
			}
		case kvResetChange:
			if boundaries == nil {
				boundaries = make(map[tcommon.Address]unbindGenBoundary, 4)
			}
			b, exists := boundaries[e.address]
			if !exists {
				boundaries[e.address] = unbindGenBoundary{
					firstKind:              2,
					firstAnchorIdx:         i,
					firstResetPrevGen:      e.prevGeneration,
					firstResetPrevGenDirty: e.prevGenerationDirty,
					hasFirstReset:          true,
				}
			} else {
				if !b.hasFirstReset {
					b.firstResetPrevGen = e.prevGeneration
					b.firstResetPrevGenDirty = e.prevGenerationDirty
					b.hasFirstReset = true
				}
				if b.firstKind == 1 && e.fromAccountCreate && i == b.firstAnchorIdx+1 {
					b.firstKind = 2
					b.firstAnchorIdx = i
				} else if !b.hasFirstIncarnation && i > b.firstAnchorIdx {
					b.firstIncarnation = e.prevGeneration
					b.hasFirstIncarnation = true
				}
				boundaries[e.address] = b
			}
		}
	}
	return boundaries
}

func (s *StateDB) reconcileGenerationForUnbind(addr tcommon.Address, obj *stateObject, boundaries map[tcommon.Address]unbindGenBoundary, updateBlockStart bool) (rebasedGenIncarnation, bool) {
	if s == nil || obj == nil {
		return rebasedGenIncarnation{}, false
	}
	b, hasBoundary := boundaries[addr]
	copiedOrigin := obj.speculativeGenOrigin == speculativeGenOriginCopied
	if !hasBoundary && !copiedOrigin && !updateBlockStart {
		return rebasedGenIncarnation{}, false
	}
	hasExisting, maxExistingGen, envExists, envGen, durableGenRow, genRowExists, ok := s.readMaxExistingIncarnationForUnbind(addr, obj, updateBlockStart)
	if !ok {
		return rebasedGenIncarnation{}, false
	}
	if !hasBoundary && !copiedOrigin {
		return rebasedGenIncarnation{}, false
	}
	var (
		startJournalIdx  int
		isCreated        bool
		firstIncarnation uint64
	)
	if copiedOrigin {
		startJournalIdx = -1
		isCreated = false
		// R12-P1-03: Prefer the preserved earliest speculative incarnation
		// across multiple pre-copy resets/recreations so copies and originals
		// reconcile identically on detach and direct rebind.
		if obj.hasSpeculativeFirstGen {
			firstIncarnation = obj.speculativeFirstGen
		} else if hasBoundary && b.hasFirstReset {
			firstIncarnation = b.firstResetPrevGen
		} else {
			firstIncarnation = obj.accountKVGeneration
		}
	} else {
		startJournalIdx = b.firstAnchorIdx
		isCreated = b.firstKind == 1
		if b.hasFirstIncarnation {
			firstIncarnation = b.firstIncarnation
		} else {
			firstIncarnation = obj.accountKVGeneration
		}
	}
	var delta uint64
	if hasExisting && firstIncarnation <= maxExistingGen {
		delta = (maxExistingGen + 1) - firstIncarnation
		obj.accountKVGeneration += delta
		if obj.hasSpeculativeFirstGen {
			obj.speculativeFirstGen += delta
		}
		obj.accountKVGenerationDirty = true
		obj.invalidateAccountProto()
	}
	// R12-P2-02(B): If an explicit reset anchor (not from CreateAccount) had a
	// clean speculative prevGeneration that differs from the restored durable /
	// published prior generation, record an implicit prefix transition so
	// post-bind, pre-reset storage preimages move to the restored generation
	// alongside any explicit post-reset descendant shift.
	var (
		hasPrefixImplicit bool
		prefixFromGen     uint64
		prefixToGen       uint64
	)
	if !copiedOrigin && hasBoundary && b.firstKind == 2 && !b.firstResetPrevGenDirty && b.firstAnchorIdx >= s.versionedBindJournalMark {
		var restoredPrev uint64
		if fg, okFG := s.effectiveCurrentKVGeneration(addr); okFG && b.firstAnchorIdx >= s.effectiveCollectedWatermark() {
			restoredPrev = fg.curGen
		} else if envExists {
			restoredPrev = envGen
		} else if genRowExists {
			restoredPrev = durableGenRow + 1
		}
		if b.firstResetPrevGen != restoredPrev {
			hasPrefixImplicit = true
			prefixFromGen = b.firstResetPrevGen
			prefixToGen = restoredPrev
		}
	}
	if delta == 0 && !hasPrefixImplicit {
		return rebasedGenIncarnation{}, false
	}
	return rebasedGenIncarnation{
		startJournalIdx:   startJournalIdx,
		isCreated:         isCreated,
		hasPrefixImplicit: hasPrefixImplicit,
		delta:             delta,
		fromGen:           prefixFromGen,
		toGen:             prefixToGen,
		prevGen:           durableGenRow,
		prevExists:        genRowExists,
	}, true
}

func (s *StateDB) scrubDisplacedHiddenObjectForUnbind(addr tcommon.Address, hidden *stateObject, reader TransactionVersionedValueReader, txIndex int) bool {
	if s == nil || hidden == nil {
		return false
	}
	if hidden.deleted || hidden.selfDestructed {
		s.reloadDurableDeletedObjectForUnbind(addr, hidden, hidden.speculativeGenOrigin == speculativeGenOriginCopied)
	} else if !hidden.created && (!hasFullLocalAccount(hidden) || !hidden.codeDirty || !hidden.accountKVGenerationDirty) {
		if s.reloadDurableAccountFieldsForUnbind(addr, hidden, reader, txIndex) {
			return true
		}
	}
	if hidden.speculativeGenOrigin == speculativeGenOriginCopied {
		_, _ = s.reconcileGenerationForUnbind(addr, hidden, nil, false)
	}
	if reader == nil {
		hidden.speculativeGenOrigin = speculativeGenOriginNone
		hidden.speculativeFirstGen = 0
		hidden.hasSpeculativeFirstGen = false
	}
	for slot, origin := range hidden.dirtyStorage {
		origin.loaded = false
		origin.physical = nil
		origin.reconciledOpt = false
		origin.reconciledAddrHash = tcommon.Hash{}
		hidden.dirtyStorage[slot] = origin
	}
	for mk, entry := range hidden.kvDirty {
		if entry.prevLoaded {
			entry.prevLoaded = false
			entry.prev = nil
			entry.prevExists = false
			hidden.kvDirty[mk] = entry
		}
	}
	if len(hidden.storage) > 0 {
		if len(hidden.dirtyStorage) == 0 {
			clear(hidden.storage)
		} else {
			for slot := range hidden.storage {
				if _, dirty := hidden.dirtyStorage[slot]; !dirty {
					delete(hidden.storage, slot)
				}
			}
		}
	}
	clearCleanSplitDomainCaches(hidden)
	if !hidden.contractMetaDirty {
		if _, dirty := hidden.kvDirty[contractMetaCompositeKey]; !dirty {
			invalidateAccountKVMaterialization(hidden, kvdomains.ContractMetadata)
		}
	}
	return false
}

type durableAccountRebaseInfo struct {
	exists       bool
	accProto     []byte
	acc          *types.Account
	kvRoot       tcommon.Hash
	gen          uint64
	genRowVal    uint64
	genRowExists bool
	genRowLoaded bool
	codeHash     tcommon.Hash
	code         []byte
	codeLoaded   bool
}

func (s *StateDB) scrubJournalForVersionedUnbind(rebasedGens map[tcommon.Address]rebasedGenIncarnation, reader TransactionVersionedValueReader, txIndex int) {
	var (
		durableCache  map[tcommon.Address]*durableAccountRebaseInfo
		curAccMask    map[tcommon.Address]uint32
		curCodeDirty  map[tcommon.Address]bool
		curGenDirty   map[tcommon.Address]bool
		hydratedAddrs = s.transactionVersionedHydrated
	)
	markCurGenDirty := func(addr tcommon.Address) {
		if curGenDirty == nil {
			curGenDirty = make(map[tcommon.Address]bool, 4)
		}
		curGenDirty[addr] = true
	}
	loadDurable := func(addr tcommon.Address) (*durableAccountRebaseInfo, bool) {
		if durableCache != nil {
			if info, ok := durableCache[addr]; ok {
				return info, true
			}
		} else {
			durableCache = make(map[tcommon.Address]*durableAccountRebaseInfo, 4)
		}
		raw, exists, err := s.readStateAccountLatestForHydration(addr)
		if err != nil {
			s.setError(fmt.Errorf("reload durable account %s on versioned journal rebase: %w", addr.Hex(), err))
			return nil, false
		}
		info := &durableAccountRebaseInfo{kvRoot: EmptyKVRoot}
		if exists && len(raw) > 0 {
			ownedData := bytes.Clone(raw)
			fields, decodeErr := splitStateAccountV3(ownedData)
			if decodeErr != nil {
				s.setError(fmt.Errorf("decode durable account %s on versioned journal rebase: %w", addr.Hex(), decodeErr))
				return nil, false
			}
			acc, decodeErr := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
			if decodeErr != nil {
				s.setError(fmt.Errorf("decode durable account core %s on versioned journal rebase: %w", addr.Hex(), decodeErr))
				return nil, false
			}
			info.exists = true
			info.accProto = fields.accountProto[:len(fields.accountProto):len(fields.accountProto)]
			info.acc = acc
			copy(info.kvRoot[:], fields.accountKVRoot)
			info.gen = fields.accountKVGeneration
			copy(info.codeHash[:], fields.codeHash)
		}
		durableCache[addr] = info
		return info, true
	}
	loadDurableCode := func(addr tcommon.Address, info *durableAccountRebaseInfo) []byte {
		if info == nil || !info.exists {
			return nil
		}
		if info.codeLoaded {
			return info.code
		}
		info.codeLoaded = true
		if info.codeHash == (tcommon.Hash{}) || info.codeHash == emptyCodeHash {
			return nil
		}
		if code := s.readStateCodeWithContext(info.codeHash, stateCodeDiagnosticContext{state: s, address: addr, addressKnown: true, source: "versioned_journal_rebase"}); len(code) > 0 {
			info.code = code
		} else if s.codeColdHistory != nil {
			if code, ok, err := s.codeColdHistory.GetCodeAtOrBefore(info.codeHash, s.codeColdTxNum); err == nil && ok && len(code) > 0 {
				info.code = bytes.Clone(code)
			}
		}
		return info.code
	}
	loadDurableGen := func(addr tcommon.Address, info *durableAccountRebaseInfo) (uint64, bool, bool) {
		if info != nil && info.genRowLoaded {
			return info.genRowVal, info.genRowExists, true
		}
		gen, exists, err := s.readDurableStateKVGeneration(addr)
		if err != nil {
			s.setError(fmt.Errorf("reload durable kv generation %s on versioned journal rebase: %w", addr.Hex(), err))
			return 0, false, false
		}
		if info != nil {
			info.genRowVal = gen
			info.genRowExists = exists
			info.genRowLoaded = true
		}
		return gen, exists, true
	}
	encodeAccountLatestEnvelope := func(accProto []byte, gen uint64, codeHash tcommon.Hash) []byte {
		size := stateAccountV5EncodedSize(accProto, EmptyKVRoot, gen, codeHash)
		buf := make([]byte, 0, size)
		buf = appendStateAccountV3Fields(buf, StateAccountVersion, accProto, EmptyKVRoot, gen, codeHash)
		return buf[:len(buf):len(buf)]
	}
	collectedWatermark := s.effectiveCollectedWatermark()
	bindJournalMark := s.versionedBindJournalMark
	bindPreimageMark := s.versionedBindPreimageMark
	sessionJournalMark := s.versionedSessionJournalMark
	if sessionJournalMark < s.changeSet.flushedJournalMark {
		sessionJournalMark = s.changeSet.flushedJournalMark
	}
	if sessionJournalMark > bindJournalMark {
		sessionJournalMark = bindJournalMark
	}
	sessionPreimageMark := s.versionedSessionPreimageMark
	if sessionPreimageMark > bindPreimageMark {
		sessionPreimageMark = bindPreimageMark
	}
	effectivePriorGen := func(addr tcommon.Address, info *durableAccountRebaseInfo, priorGenDirty, hasOld bool, oldGen uint64, journalIdx int) uint64 {
		if (curGenDirty[addr] || priorGenDirty) && hasOld {
			return oldGen
		}
		if journalIdx >= collectedWatermark {
			if fg, ok := s.effectiveCurrentKVGeneration(addr); ok && fg.curExists {
				return fg.curGen
			}
		}
		if !info.exists {
			if prevGen, genExists, okGen := loadDurableGen(addr, info); okGen && genExists {
				return prevGen + 1
			}
			return 0
		}
		return info.gen
	}
	flushedSynthForEntry := func(addr tcommon.Address, journalIdx int) (flushedSyntheticOwnerState, bool) {
		if journalIdx < collectedWatermark {
			return flushedSyntheticOwnerState{}, false
		}
		if st, ok := s.effectiveCurrentSyntheticOwner(addr); ok {
			return st, true
		}
		// R16-P2-01 / R17-P1-02: Preserve settled (overlay -> flushed -> copied)
		// synthetic occupancy for bound nil-prev replacements when an unaccepted
		// disappearance preview temporarily hid the owner in pending*, while
		// keeping prevSyntheticCandidate dynamic so promoted disappearances
		// still resolve to absent.
		settledMark := s.changeSet.flushedJournalMark
		if ov := s.changeSet.collectedOverlay; ov != nil && ov.validAtMark > settledMark {
			settledMark = ov.validAtMark
		}
		if journalIdx >= settledMark {
			return s.settledSyntheticOwner(addr)
		}
		return flushedSyntheticOwnerState{}, false
	}
	rebaseAccountChangeEntry := func(e *accountChange, journalIdx int) {
		if e == nil {
			return
		}
		addr := e.address
		defer func() {
			if curAccMask == nil {
				curAccMask = make(map[tcommon.Address]uint32, 4)
			}
			if e.hasPrevDirty && e.newLocalAccountFields != 0 {
				curAccMask[addr] = e.newLocalAccountFields
			} else {
				curAccMask[addr] = localAccFieldFull
			}
		}()
		if e.rebasedGenHistory {
			markCurGenDirty(addr)
		}
		// R13-P2-03: Never scrub authoritative pre-binding account before-images
		// (entries recorded before this versioned reader bound); they only
		// advance local dirty-mask tracking above.
		if journalIdx < bindJournalMark {
			return
		}
		if _, hydrated := hydratedAddrs[addr]; !hydrated {
			return
		}
		info, ok := loadDurable(addr)
		if !ok {
			return
		}
		rb, hasRB := rebasedGens[addr]
		hasExplicitRB := hasRB && !rb.implicitOnly && rb.delta > 0
		if e.prev == nil {
			if !e.prevDeleted {
				if !info.exists {
					if flushedSynth, hasFlushedSynth := flushedSynthForEntry(addr, journalIdx); hasFlushedSynth && len(flushedSynth.envelope) > 0 {
						// R11-P1-04 / R14-P2-06: Keep e.prev == nil for rollback
						// while rebasing e.prevLatest to the published synthetic
						// owner envelope and marking prevSyntheticCandidate so
						// discarded previews still resolve to absent.
						e.prevLatest = bytes.Clone(flushedSynth.envelope)
						e.prevSyntheticCandidate = true
					}
				} else {
					// R7-P2-03: Keep e.prev == nil so RevertToSnapshot evicts the
					// created replacement object and allows clean canonical
					// rehydration of the full durable contract (type, balance, code,
					// codeHash, metadata, generation), while rebasing e.prevLatest
					// so non-reverted history emits the exact durable->created row.
					e.prevLatest = encodeAccountLatestEnvelope(info.accProto, info.gen, info.codeHash)
				}
			}
			if hasExplicitRB && rb.isCreated && rb.startJournalIdx == journalIdx {
				e.rebasedGenHistory = true
				e.rebasedGenPrev = rb.prevGen
				e.rebasedGenPrevExists = rb.prevExists
				markCurGenDirty(addr)
			}
			return
		}
		prevFullLocal := e.hasPrevDirty && e.prevAccountDirty && (e.prevLocalAccountFields == 0 || e.prevLocalAccountFields&localAccFieldFull != 0)
		prevHasPartialLocal := e.hasPrevDirty && e.prevAccountDirty && e.prevLocalAccountFields != 0 && e.prevLocalAccountFields&localAccFieldFull == 0
		var (
			oldGen      uint64
			oldCodeHash tcommon.Hash
			hasOldEnv   bool
		)
		if len(e.prevLatest) > 0 {
			if oldFields, err := splitStateAccountV3(e.prevLatest); err == nil {
				oldGen = oldFields.accountKVGeneration
				copy(oldCodeHash[:], oldFields.codeHash)
				hasOldEnv = true
			}
		}
		shiftedOldGen := false
		if hasOldEnv && hasExplicitRB && journalIdx > rb.startJournalIdx {
			oldGen += rb.delta
			shiftedOldGen = true
		}
		priorCodeDirty := curCodeDirty[addr] || (e.hasPrevDirty && e.prevCodeDirty)
		priorGenDirty := curGenDirty[addr] || (e.hasPrevDirty && e.prevGenDirty)
		gen := effectivePriorGen(addr, info, priorGenDirty, hasOldEnv, oldGen, journalIdx)
		codeHash := info.codeHash
		if priorCodeDirty && hasOldEnv {
			codeHash = oldCodeHash
		}
		if !prevFullLocal {
			if !info.exists {
				flushedSynth, hasFlushedSynth := flushedSynthForEntry(addr, journalIdx)
				if !e.prevDirty && !e.prevAccountDirty && !e.prevCreated && !e.prevDeleted && !e.prevSelfDestruct && !priorCodeDirty && !priorGenDirty && !hasFlushedSynth {
					e.prev = nil
					e.prevLatest = nil
					e.prevProtoLoaded = false
					e.prevArena = false
					return
				}
				baseAcc := types.NewAccount(addr, corepb.AccountType_Normal)
				if prevHasPartialLocal {
					if prevAcc, err := types.UnmarshalAccount(e.prev, addr); err == nil {
						mergeLocalAccountFields(baseAcc, prevAcc, e.prevLocalAccountFields)
					}
				}
				enc, err := baseAcc.AppendStorageCoreV4(nil, addr)
				if err == nil {
					e.prev = enc
					e.prevProtoLoaded = false
					e.prevArena = false
				}
				hadPriorExplicitEnvelope := e.prevAccountDirty || e.prevCreated || priorCodeDirty || priorGenDirty
				if !e.prevDeleted && !e.prevSelfDestruct && !hadPriorExplicitEnvelope {
					e.prevSyntheticCandidate = true
				}
				hadPriorLocalEnvelope := hadPriorExplicitEnvelope || hasFlushedSynth
				if hadPriorLocalEnvelope && !e.prevDeleted && !e.prevSelfDestruct {
					if hasFlushedSynth && !hadPriorExplicitEnvelope && len(flushedSynth.envelope) > 0 {
						e.prevLatest = bytes.Clone(flushedSynth.envelope)
					} else {
						e.prevLatest = encodeAccountLatestEnvelope(e.prev, gen, codeHash)
					}
				} else {
					e.prevLatest = nil
				}
				return
			}
			if prevHasPartialLocal {
				baseAcc := info.acc.Copy()
				if prevAcc, err := types.UnmarshalAccount(e.prev, addr); err == nil {
					mergeLocalAccountFields(baseAcc, prevAcc, e.prevLocalAccountFields)
				}
				if enc, err := baseAcc.AppendStorageCoreV4(nil, addr); err == nil {
					e.prev = enc
					e.prevProtoLoaded = false
					e.prevArena = false
				}
			} else {
				e.prev = bytes.Clone(info.accProto)
				e.prevProtoLoaded = true
				e.prevArena = false
			}
			if !e.prevDeleted && !e.prevSelfDestruct {
				e.prevLatest = encodeAccountLatestEnvelope(e.prev, gen, codeHash)
			} else {
				e.prevLatest = nil
			}
		} else if len(e.prevLatest) > 0 && (!priorGenDirty || !priorCodeDirty || shiftedOldGen) {
			if !e.prevDeleted && !e.prevSelfDestruct {
				e.prevLatest = encodeAccountLatestEnvelope(e.prev, gen, codeHash)
			}
		}
	}

	type pendingRollbackPreimage struct {
		idx                 int
		shiftedByExplicitRB bool
		hadExplicitBefore   bool
	}
	var (
		rollbackTaggedPreimages  map[tcommon.Address][]pendingRollbackPreimage
		sawExplicitCreateOrReset map[tcommon.Address]bool
		firstPreJournalExplicit  map[tcommon.Address]bool
	)
	recordFirstPreJournalExplicit := func(addr tcommon.Address, explicit bool) {
		if firstPreJournalExplicit == nil {
			firstPreJournalExplicit = make(map[tcommon.Address]bool, 4)
		}
		if _, exists := firstPreJournalExplicit[addr]; !exists {
			firstPreJournalExplicit[addr] = explicit
		}
	}
	markExplicitIncarnation := func(addr tcommon.Address) {
		if sawExplicitCreateOrReset == nil {
			sawExplicitCreateOrReset = make(map[tcommon.Address]bool, 4)
		}
		sawExplicitCreateOrReset[addr] = true
	}
	bindRollbackPreimagesToDeletion := func(addr tcommon.Address, dst *[]int) bool {
		items := rollbackTaggedPreimages[addr]
		if len(items) == 0 {
			return false
		}
		rb, hasRB := rebasedGens[addr]
		preJournalExplicit := false
		if known, hasKnown := firstPreJournalExplicit[addr]; hasKnown {
			preJournalExplicit = known
		} else if obj := s.stateObjects[addr]; obj != nil {
			// R19-P3-02: Only an explicit dirty generation (not a fresh
			// pre-session gen-0 creation) guarantees a resolved incarnation.
			preJournalExplicit = obj.accountKVGenerationDirty
		}
		matGenLoaded := false
		var matGen uint64
		hasMatGen := false
		for _, item := range items {
			s.storagePreimages[item.idx].terminalDeleteRollbackOnly = true
			// R18-P3-02: Preserve the resolved generation of preimages belonging
			// to an explicit CreateAccount or ResetAccountKV incarnation (even
			// when no durable collision required a nonzero rebase delta); only
			// unresolved implicit incarnations recompute against the address
			// durable-absent baseline.
			isExplicit := item.shiftedByExplicitRB || item.hadExplicitBefore || preJournalExplicit
			if !isExplicit && !(hasRB && rb.implicitOnly) {
				if !matGenLoaded {
					matGenLoaded = true
					matGen, hasMatGen = s.recomputeDurableAbsentGenerationWithOptions(addr, true)
				}
				if hasMatGen {
					s.storagePreimages[item.idx].Generation = matGen
				}
			}
			*dst = append(*dst, item.idx)
		}
		delete(rollbackTaggedPreimages, addr)
		return true
	}
	for i, entry := range s.journal.entries {
		switch e := entry.(type) {
		case accountChange:
			recordFirstPreJournalExplicit(e.address, e.prevGenDirty)
			if i >= bindJournalMark && (e.prev == nil || e.prevDeleted || e.prevSelfDestruct) {
				markExplicitIncarnation(e.address)
			}
			rebaseAccountChangeEntry(&e, i)
			s.journal.entries[i] = e
		case *accountChange:
			if e != nil {
				recordFirstPreJournalExplicit(e.address, e.prevGenDirty)
				if i >= bindJournalMark && (e.prev == nil || e.prevDeleted || e.prevSelfDestruct) {
					markExplicitIncarnation(e.address)
				}
			}
			rebaseAccountChangeEntry(e, i)
		case *accountScalarChange:
			if e == nil {
				continue
			}
			addr := e.address
			if curAccMask == nil {
				curAccMask = make(map[tcommon.Address]uint32, 4)
			}
			if e.hasPrevDirty && e.newLocalAccountFields != 0 {
				curAccMask[addr] = e.newLocalAccountFields
			} else {
				curAccMask[addr] = localAccFieldFull
			}
			if i < bindJournalMark {
				continue
			}
			if _, hydrated := hydratedAddrs[addr]; !hydrated {
				continue
			}
			prevFullLocal := e.hasPrevDirty && e.prevAccountDirty && (e.prevLocalAccountFields == 0 || e.prevLocalAccountFields&localAccFieldFull != 0)
			if prevFullLocal {
				continue
			}
			info, ok := loadDurable(addr)
			if !ok {
				continue
			}
			if !info.exists && (!e.hasPrevDirty || (!e.prevDirty && !e.prevAccountDirty)) {
				s.journal.entries[i] = accountChange{address: addr}
				continue
			}
			var localMask uint32
			if e.hasPrevDirty && e.prevAccountDirty {
				localMask = e.prevLocalAccountFields
			}
			var durablePB *corepb.Account
			if info.exists && info.acc != nil {
				durablePB = info.acc.Proto()
			} else {
				durablePB = &corepb.Account{}
			}
			if localMask&localAccFieldAccountType == 0 {
				e.accountType = durablePB.Type
			}
			if localMask&localAccFieldBalance == 0 {
				e.balance = durablePB.Balance
			}
			if localMask&localAccFieldAllowance == 0 {
				e.allowance = durablePB.Allowance
			}
			if localMask&localAccFieldLatestWithdrawTime == 0 {
				e.latestWithdrawTime = durablePB.LatestWithdrawTime
			}
			if localMask&localAccFieldNetUsage == 0 {
				e.netUsage = durablePB.NetUsage
			}
			if localMask&localAccFieldLatestOperationTime == 0 {
				e.latestOperationTime = durablePB.LatestOprationTime
			}
			if localMask&localAccFieldLatestConsumeTime == 0 {
				e.latestConsumeTime = durablePB.LatestConsumeTime
			}
			if localMask&localAccFieldFreeNetUsage == 0 {
				e.freeNetUsage = durablePB.FreeNetUsage
			}
			if localMask&localAccFieldLatestConsumeFreeTime == 0 {
				e.latestConsumeFreeTime = durablePB.LatestConsumeFreeTime
			}
			if localMask&localAccFieldNetWindow == 0 {
				e.netWindowSize = durablePB.NetWindowSize
				e.netWindowOptimized = durablePB.NetWindowOptimized
			}
			if localMask == 0 && info.exists {
				e.prevProto = bytes.Clone(info.accProto)
				e.prevProtoLoaded = true
			} else {
				e.prevProto = nil
				e.prevProtoLoaded = false
			}
		case codeChange:
			addr := e.address
			if i >= bindJournalMark {
				if _, hydrated := hydratedAddrs[addr]; hydrated {
					if info, ok := loadDurable(addr); ok {
						if !e.hasPrevDirty || !e.prevCodeDirty {
							if info.exists {
								e.prevHash = info.codeHash
								e.prevCode = bytes.Clone(loadDurableCode(addr, info))
							} else {
								e.prevHash = tcommon.Hash{}
								e.prevCode = nil
							}
						}
						if len(e.prevLatest) > 0 {
							mask := curAccMask[addr]
							if e.hasPrevDirty && e.prevAccountDirty {
								if e.prevLocalAccountFields == 0 {
									mask |= localAccFieldFull
								} else {
									mask |= e.prevLocalAccountFields
								}
							}
							fullLocal := mask&localAccFieldFull != 0
							var oldFields borrowedStateAccountV3Fields
							hasOld := false
							if f, err := splitStateAccountV3(e.prevLatest); err == nil {
								oldFields = f
								hasOld = true
							}
							oldGen := oldFields.accountKVGeneration
							if rb, hasRB := rebasedGens[addr]; hasRB && !rb.implicitOnly && rb.delta > 0 && hasOld && i > rb.startJournalIdx {
								oldGen += rb.delta
							}
							priorGenDirty := curGenDirty[addr] || (e.hasPrevDirty && e.prevGenDirty)
							gen := effectivePriorGen(addr, info, priorGenDirty, hasOld, oldGen, i)
							if !fullLocal {
								if !info.exists {
									flushedSynth, hasFlushedSynth := flushedSynthForEntry(addr, i)
									hadPriorExplicitEnvelope := mask != 0 ||
										(e.hasPrevDirty && (e.prevCodeDirty || e.prevAccountDirty || e.prevCreated || e.prevGenDirty)) ||
										curCodeDirty[addr] || curGenDirty[addr]
									if !hadPriorExplicitEnvelope {
										e.prevSyntheticCandidate = true
									}
									hadPriorLocalEnvelope := hadPriorExplicitEnvelope || hasFlushedSynth
									if hadPriorLocalEnvelope {
										if hasFlushedSynth && !hadPriorExplicitEnvelope && len(flushedSynth.envelope) > 0 {
											e.prevLatest = bytes.Clone(flushedSynth.envelope)
										} else {
											baseAcc := types.NewAccount(addr, corepb.AccountType_Normal)
											if mask != 0 && hasOld {
												if prevAcc, err := types.UnmarshalAccountStorageCoreV4(oldFields.accountProto, addr); err == nil {
													mergeLocalAccountFields(baseAcc, prevAcc, mask)
												}
											}
											if enc, err := baseAcc.AppendStorageCoreV4(nil, addr); err == nil {
												e.prevLatest = encodeAccountLatestEnvelope(enc, gen, e.prevHash)
											}
										}
									} else {
										e.prevLatest = nil
									}
								} else if mask != 0 {
									baseAcc := info.acc.Copy()
									if hasOld {
										if prevAcc, err := types.UnmarshalAccountStorageCoreV4(oldFields.accountProto, addr); err == nil {
											mergeLocalAccountFields(baseAcc, prevAcc, mask)
										}
									}
									if enc, err := baseAcc.AppendStorageCoreV4(nil, addr); err == nil {
										e.prevLatest = encodeAccountLatestEnvelope(enc, gen, e.prevHash)
									}
								} else {
									e.prevLatest = encodeAccountLatestEnvelope(info.accProto, gen, e.prevHash)
								}
							} else if hasOld {
								e.prevLatest = encodeAccountLatestEnvelope(oldFields.accountProto, gen, e.prevHash)
							}
						}
						s.journal.entries[i] = e
					}
				}
			}
			if e.fromDelete {
				if i >= sessionJournalMark && len(rollbackTaggedPreimages) > 0 {
					if bindRollbackPreimagesToDeletion(addr, &e.promoteRollbackPreimages) {
						// R16-P3-02 / R17-P3-02: Bind unpublished session preimages
						// to the exact following deletion entry in O(J) single pass.
						s.journal.entries[i] = e
					}
				}
				delete(sawExplicitCreateOrReset, addr)
			}
			if curCodeDirty == nil {
				curCodeDirty = make(map[tcommon.Address]bool, 4)
			}
			curCodeDirty[addr] = true
		case selfDestructChange:
			if !e.prev {
				if i >= sessionJournalMark && len(rollbackTaggedPreimages) > 0 {
					if bindRollbackPreimagesToDeletion(e.address, &e.promoteRollbackPreimages) {
						s.journal.entries[i] = e
					}
				}
				delete(sawExplicitCreateOrReset, e.address)
			}
		case contractMetaChange:
			if i < bindJournalMark {
				continue
			}
			if !e.prevDirty {
				if _, hydrated := hydratedAddrs[e.address]; hydrated {
					e.prevMeta = nil
					e.prevMetaBytes = nil
					s.journal.entries[i] = e
				}
			}
		case kvGenerationHistoryChange:
			if rb, hasRB := rebasedGens[e.address]; hasRB && !rb.implicitOnly && rb.delta > 0 && i > rb.startJournalIdx {
				e.previous += rb.delta
				e.prevExists = true
				s.journal.entries[i] = e
			} else if i >= bindJournalMark && !curGenDirty[e.address] {
				if _, hydrated := hydratedAddrs[e.address]; hydrated {
					// R15-P1-03: Preserve durable generation fallback here so a
					// discarded provisional preview never contaminates history;
					// generationJournalDomainChange overlays any accepted or
					// promoted generation at the collection starting boundary ov.
					if info, ok := loadDurable(e.address); ok {
						if prev, present, okGen := loadDurableGen(e.address, info); okGen {
							e.previous = prev
							e.prevExists = present
							s.journal.entries[i] = e
						}
					}
				}
			}
		case *storageChange:
			if i < bindJournalMark {
				continue
			}
			if e != nil {
				// R9-P2-09: Only entries whose before-image came from a clean
				// or speculative read must reload durable storage; prior-dirty
				// entries carry authoritative local tx-entry values.
				e.needDurablePrev = !e.prevDirty
				e.prevRaw = nil
				e.prevRawExists = false
				e.hasPrevRaw = false
			}
		case storagePreimageChange:
			if e.prevLen >= 0 && e.count > 0 {
				end := e.prevLen + e.count
				if end > len(s.storagePreimages) {
					end = len(s.storagePreimages)
				}
				for k := e.prevLen; k < end; k++ {
					s.versionedUnbindPreimageVisits++
					owner := s.storagePreimages[k].Owner
					shiftedExplicit := false
					rb, hasRB := rebasedGens[owner]
					if hasRB {
						if !rb.implicitOnly && rb.startJournalIdx >= 0 && rb.delta > 0 && i > rb.startJournalIdx {
							s.storagePreimages[k].Generation += rb.delta
							shiftedExplicit = true
						} else if i >= bindJournalMark && k >= bindPreimageMark {
							if rb.hasPrefixImplicit && rb.startJournalIdx >= 0 && i < rb.startJournalIdx && s.storagePreimages[k].Generation == rb.fromGen {
								s.storagePreimages[k].Generation = rb.toGen
							} else if rb.implicitOnly && s.storagePreimages[k].Generation == rb.fromGen {
								s.storagePreimages[k].Generation = rb.toGen
							}
						} else if rb.implicitOnly && rb.terminalDeleteRollbackOnly && i >= sessionJournalMark && k >= sessionPreimageMark && s.storagePreimages[k].Generation == rb.fromGen {
							s.storagePreimages[k].Generation = rb.toGen
						}
					}
					// R16-P3-02 / R17-P3-02 / R18-P3-02: Track every unpublished
					// durable-absent preimage recorded within the active non-detached
					// versioned session (across direct R1->R2 rebinds and
					// Delete+CreateAccount cycles) so any subsequent deletion entry
					// in the same session tags it terminalDeleteRollbackOnly and
					// binds its promotion to that exact deletion's rollback.
					if i >= sessionJournalMark && k >= sessionPreimageMark && !s.storagePreimages[k].terminalDeleteRollbackOnly {
						if info, ok := loadDurable(owner); ok && !info.exists {
							if rollbackTaggedPreimages == nil {
								rollbackTaggedPreimages = make(map[tcommon.Address][]pendingRollbackPreimage, 2)
							}
							rollbackTaggedPreimages[owner] = append(rollbackTaggedPreimages[owner], pendingRollbackPreimage{
								idx:                 k,
								shiftedByExplicitRB: shiftedExplicit,
								hadExplicitBefore:   sawExplicitCreateOrReset[owner],
							})
						}
					}
				}
			}
		case hiddenObjectDisplaceChange:
			if e.prevHidden != nil {
				if i < bindJournalMark {
					if reader == nil {
						e.prevHidden.speculativeGenOrigin = speculativeGenOriginNone
						e.prevHidden.speculativeFirstGen = 0
						e.prevHidden.hasSpeculativeFirstGen = false
					}
					continue
				}
				if s.scrubDisplacedHiddenObjectForUnbind(e.address, e.prevHidden, reader, txIndex) {
					if st, ok := s.effectiveCurrentSyntheticOwner(e.address); ok {
						e.prevGen = st.gen
						e.hasPrevGen = true
					} else if fg, ok := s.effectiveCurrentKVGeneration(e.address); ok && fg.curExists {
						e.prevGen = fg.curGen
						e.hasPrevGen = true
					}
					e.prevHidden = nil
					s.journal.entries[i] = e
				} else {
					e.prevGen = e.prevHidden.accountKVGeneration
					e.hasPrevGen = true
					s.journal.entries[i] = e
				}
			}
		case storageOverlayClearChange:
			if i < bindJournalMark {
				continue
			}
			e.prevOrigin.loaded = false
			e.prevOrigin.physical = nil
			e.prevOrigin.reconciledOpt = false
			e.prevOrigin.reconciledAddrHash = tcommon.Hash{}
			s.journal.entries[i] = e
		case storageOriginReconcileChange:
			if i < bindJournalMark {
				continue
			}
			e.prevReconciledOpt = false
			e.prevReconciledHash = tcommon.Hash{}
			s.journal.entries[i] = e
		case kvChange:
			if i < bindJournalMark {
				continue
			}
			if e.hadEntry && e.prevEntry.prevLoaded {
				e.prevEntry.prevLoaded = false
				e.prevEntry.prev = nil
				e.prevEntry.prevExists = false
				s.journal.entries[i] = e
			}
		case *kvChange:
			if i < bindJournalMark {
				continue
			}
			if e != nil && e.hadEntry && e.prevEntry.prevLoaded {
				e.prevEntry.prevLoaded = false
				e.prevEntry.prev = nil
				e.prevEntry.prevExists = false
			}
		case contractMetadataKVChange:
			if i < bindJournalMark {
				continue
			}
			if e.hadEntry && e.prevEntry.prevLoaded {
				e.prevEntry.prevLoaded = false
				e.prevEntry.prev = nil
				e.prevEntry.prevExists = false
				s.journal.entries[i] = e
			}
		case kvResetChange:
			recordFirstPreJournalExplicit(e.address, e.prevGenerationDirty)
			markExplicitIncarnation(e.address)
			if i < bindJournalMark {
				// R13-P1-03: Final detach must still clear any saved speculative
				// provenance on earlier-window kvResetChange checkpoints (e.g.
				// copied reset checkpoints shifted across a prior direct rebind)
				// without scrubbing authoritative pre-binding values.
				if reader == nil && (e.prevSpeculativeGenOrigin != speculativeGenOriginNone || e.prevHasSpeculativeFirstGen || e.prevSpeculativeFirstGen != 0) {
					e.prevSpeculativeGenOrigin = speculativeGenOriginNone
					e.prevSpeculativeFirstGen = 0
					e.prevHasSpeculativeFirstGen = false
					s.journal.entries[i] = e
				}
				markCurGenDirty(e.address)
				continue
			}
			for slot := range e.prevStorage {
				if _, dirty := e.prevDirtyStorage[slot]; !dirty {
					delete(e.prevStorage, slot)
				}
			}
			for slot, origin := range e.prevDirtyStorage {
				origin.loaded = false
				origin.physical = nil
				origin.reconciledOpt = false
				origin.reconciledAddrHash = tcommon.Hash{}
				e.prevDirtyStorage[slot] = origin
			}
			for mk, kv := range e.prevDirty {
				if kv.prevLoaded {
					kv.prevLoaded = false
					kv.prev = nil
					kv.prevExists = false
					e.prevDirty[mk] = kv
				}
			}
			if rb, hasRB := rebasedGens[e.address]; hasRB && !rb.implicitOnly && rb.delta > 0 && i > rb.startJournalIdx {
				// R9-P1-03 / R9-P2-01 / R10-P1-02 / R12-P1-03: Shift nested
				// resets (and subsequent recreations) inside a rebased creation
				// or reset incarnation so rolling back never restores an old
				// generation, and shift prevSpeculativeFirstGen on direct rebind.
				if !e.prevContractMetaDirty {
					e.prevContractMeta = nil
					e.prevContractMetaEncoded = nil
				}
				e.prevGeneration += rb.delta
				e.prevGenerationDirty = true
				e.prevGenerationExists = true
				e.hasHistoryPrevGen = false
				if reader == nil {
					e.prevSpeculativeGenOrigin = speculativeGenOriginNone
					e.prevSpeculativeFirstGen = 0
					e.prevHasSpeculativeFirstGen = false
				} else if e.prevHasSpeculativeFirstGen {
					e.prevSpeculativeFirstGen += rb.delta
				}
				s.journal.entries[i] = e
			} else if _, hydrated := hydratedAddrs[e.address]; hydrated {
				if !e.prevContractMetaDirty {
					e.prevContractMeta = nil
					e.prevContractMetaEncoded = nil
				}
				if reader == nil {
					e.prevSpeculativeGenOrigin = speculativeGenOriginNone
					e.prevSpeculativeFirstGen = 0
					e.prevHasSpeculativeFirstGen = false
				}
				if !e.prevGenerationDirty {
					if info, ok := loadDurable(e.address); ok {
						e.prevRoot = info.kvRoot
						// R15-P1-03: Preserve durable historyPrevGen fallback
						// independently of rollback prevGeneration so a discarded
						// provisional preview never contaminates KVGeneration
						// history or whole-block unwind; accepted/promoted
						// generations are overlaid dynamically at collection time.
						if prevGen, exists, okGen := loadDurableGen(e.address, info); okGen {
							e.historyPrevGen = prevGen
							e.historyPrevGenExists = exists
							e.hasHistoryPrevGen = true
							if fg, okFG := s.effectiveCurrentKVGeneration(e.address); okFG && i >= collectedWatermark {
								e.prevGeneration = fg.curGen
								e.prevGenerationExists = fg.curExists
							} else if info.exists {
								e.prevGeneration = info.gen
								e.prevGenerationExists = exists
							} else if exists {
								e.prevGeneration = prevGen + 1
								e.prevGenerationExists = true
							} else {
								e.prevGeneration = 0
								e.prevGenerationExists = false
							}
						}
					}
				}
				s.journal.entries[i] = e
			} else if reader == nil && (e.prevSpeculativeGenOrigin != speculativeGenOriginNone || e.prevHasSpeculativeFirstGen || e.prevSpeculativeFirstGen != 0) {
				// R13-P1-03: Final detach must unconditionally clear saved
				// speculative provenance on kvResetChange checkpoints even when
				// delta == 0 and hydratedAddrs is empty.
				e.prevSpeculativeGenOrigin = speculativeGenOriginNone
				e.prevSpeculativeFirstGen = 0
				e.prevHasSpeculativeFirstGen = false
				s.journal.entries[i] = e
			}
			markCurGenDirty(e.address)
		}
	}
	// R11-P2-03 / R11-P3-02 / R12-P2-02: Reconcile copied-incarnation preimages
	// (startJournalIdx < 0, explicit delta > 0) in ONE single linear pass
	// bounded at bindPreimageMark; implicit and prefix-implicit records within
	// the binding window were already reconciled linearly in storagePreimageChange.
	if len(rebasedGens) > 0 && bindPreimageMark < len(s.storagePreimages) {
		needBulkPass := false
		for _, rb := range rebasedGens {
			if !rb.implicitOnly && rb.startJournalIdx < 0 && rb.delta > 0 {
				needBulkPass = true
				break
			}
		}
		if needBulkPass {
			for idx := bindPreimageMark; idx < len(s.storagePreimages); idx++ {
				s.versionedUnbindPreimageVisits++
				rb, hasRB := rebasedGens[s.storagePreimages[idx].Owner]
				if hasRB && !rb.implicitOnly && rb.startJournalIdx < 0 && rb.delta > 0 {
					s.storagePreimages[idx].Generation += rb.delta
				}
			}
		}
	}
}

func hasFullLocalAccount(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	return obj.accountDirty && (obj.localAccountFields == 0 || obj.localAccountFields&localAccFieldFull != 0)
}

func localAccountFieldBit(field TransactionAccountField) uint32 {
	switch field {
	case TransactionAccountFieldAccountType:
		return localAccFieldAccountType
	case TransactionAccountFieldBalance:
		return localAccFieldBalance
	case TransactionAccountFieldAllowance:
		return localAccFieldAllowance
	case TransactionAccountFieldLatestWithdrawTime:
		return localAccFieldLatestWithdrawTime
	case TransactionAccountFieldNetUsage:
		return localAccFieldNetUsage
	case TransactionAccountFieldLatestOperationTime:
		return localAccFieldLatestOperationTime
	case TransactionAccountFieldLatestConsumeTime:
		return localAccFieldLatestConsumeTime
	case TransactionAccountFieldFreeNetUsage:
		return localAccFieldFreeNetUsage
	case TransactionAccountFieldLatestConsumeFreeTime:
		return localAccFieldLatestConsumeFreeTime
	case TransactionAccountFieldNetWindow:
		return localAccFieldNetWindow
	default:
		return 0
	}
}

func mergeLocalAccountFields(dst, local *types.Account, mask uint32) {
	if dst == nil || local == nil || mask == 0 {
		return
	}
	if mask&localAccFieldAccountType != 0 {
		dst.SetAccountType(local.Proto().GetType())
	}
	if mask&localAccFieldBalance != 0 {
		dst.SetBalance(local.Balance())
	}
	if mask&localAccFieldAllowance != 0 {
		dst.SetAllowance(local.Allowance())
	}
	if mask&localAccFieldLatestWithdrawTime != 0 {
		dst.SetLatestWithdrawTime(local.LatestWithdrawTime())
	}
	if mask&localAccFieldNetUsage != 0 {
		dst.SetNetUsage(local.NetUsage())
	}
	if mask&localAccFieldLatestOperationTime != 0 {
		dst.SetLatestOperationTime(local.LatestOperationTime())
	}
	if mask&localAccFieldLatestConsumeTime != 0 {
		dst.SetLatestConsumeTime(local.LatestConsumeTime())
	}
	if mask&localAccFieldFreeNetUsage != 0 {
		dst.SetFreeNetUsage(local.FreeNetUsage())
	}
	if mask&localAccFieldLatestConsumeFreeTime != 0 {
		dst.SetLatestConsumeFreeTime(local.LatestConsumeFreeTime())
	}
	if mask&localAccFieldNetWindow != 0 {
		dst.SetNetWindow(local.RawNetWindowSize(), local.NetWindowOptimized())
	}
	if mask&localAccFieldIsWitness != 0 {
		dst.SetIsWitness(local.IsWitness())
	}
	if mask&localAccFieldOldTronPower != 0 {
		dst.SetOldTronPower(local.Proto().GetOldTronPower())
	}
	if mask&localAccFieldAccountName != 0 {
		dst.SetAccountName(local.AccountName())
	}
	if mask&localAccFieldAccountId != 0 {
		dst.SetAccountId(local.AccountId())
	}
	if mask&localAccFieldCreateTime != 0 {
		dst.SetCreateTime(local.Proto().GetCreateTime())
	}
	if mask&localAccFieldAssetIssued != 0 {
		dstPB := dst.Proto()
		srcPB := local.Proto()
		dstPB.AssetIssuedName = bytes.Clone(srcPB.GetAssetIssuedName())
		dstPB.AssetIssued_ID = bytes.Clone(srcPB.GetAssetIssued_ID())
	}
	if mask&localAccFieldDelegatedV1Bandwidth != 0 {
		dst.SetDelegatedFrozenBandwidth(local.DelegatedFrozenBandwidth())
	}
	if mask&localAccFieldAcquiredDelegatedV1Bandwidth != 0 {
		dst.SetAcquiredDelegatedFrozenBandwidth(local.AcquiredDelegatedFrozenBandwidth())
	}
	if mask&localAccFieldDelegatedV2Bandwidth != 0 {
		dst.SetDelegatedFrozenV2BalanceForBandwidth(local.DelegatedFrozenV2BalanceForBandwidth())
	}
	if mask&localAccFieldAcquiredDelegatedV2Bandwidth != 0 {
		dst.SetAcquiredDelegatedFrozenV2BalanceForBandwidth(local.AcquiredDelegatedFrozenV2BalanceForBandwidth())
	}
}

func hasLiveKVDirtyEntry(kv map[string]kvEntry) bool {
	for _, entry := range kv {
		if !entry.deleted {
			return true
		}
	}
	return false
}

func hasLiveDirtyStorage(obj *stateObject) bool {
	if obj == nil {
		return false
	}
	for slot := range obj.dirtyStorage {
		if obj.storage[slot].value != (tcommon.Hash{}) {
			return true
		}
	}
	return false
}

func clearCleanCodeCacheIfHashChanged(obj *stateObject, newCodeHash tcommon.Hash) {
	if obj == nil || obj.codeDirty {
		return
	}
	if obj.codeHash != newCodeHash {
		obj.code = nil
		obj.codeReadOnly = nil
		obj.codeReadOnlyHash = tcommon.Hash{}
	}
	obj.codeHash = newCodeHash
}

func readerHasLiveAccount(reader TransactionVersionedValueReader, txIndex int, addr tcommon.Address) bool {
	if reader == nil {
		return false
	}
	accVal, accWriter, accOK := reader.ReadTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccount, Address: addr,
	}, txIndex)
	if !accOK || !accVal.Exists {
		return false
	}
	if exVal, exWriter, exOK := reader.ReadTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence,
	}, txIndex); exOK && exWriter > accWriter && !exVal.Exists {
		return false
	}
	return true
}

// reloadDurableAccountFieldsForUnbind reloads durable base account fields onto
// a hydrated stateObject when unbinding or rebinding a versioned reader. It
// returns true when the durable account is absent and no material local writes
// remain (and any replacement reader does not supply a live account that needs
// local KV tombstones / zero-storage writes preserved), signaling the caller to
// evict the object instead of fabricating an empty live account.
func (s *StateDB) reloadDurableAccountFieldsForUnbind(addr tcommon.Address, obj *stateObject, newReader TransactionVersionedValueReader, newTxIndex int) bool {
	if s == nil || obj == nil {
		return false
	}
	raw, exists, err := s.readStateAccountLatestForHydration(addr)
	if err != nil {
		s.setError(fmt.Errorf("reload durable account %s on versioned reader unbind: %w", addr.Hex(), err))
		return false
	}
	fullLocal := hasFullLocalAccount(obj)
	if !exists || len(raw) == 0 {
		// Tombstone-only kvDirty or zero-only dirtyStorage on an absent durable
		// account are physical no-ops on unbind to durable storage, EXCEPT when
		// rebinding to another versioned reader that supplies a live account
		// where those local deletions/zero writes must keep precedence.
		hasMaterialLocal := stateObjectHasMaterialLocalState(obj)
		preserveForRebind := !hasMaterialLocal &&
			(len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 || obj.contractMetaDirty) &&
			readerHasLiveAccount(newReader, newTxIndex, addr)
		if !hasMaterialLocal && !preserveForRebind {
			return true
		}
		if !fullLocal {
			baseAcc := types.NewAccount(addr, corepb.AccountType_Normal)
			if obj.accountDirty && obj.localAccountFields != 0 {
				mergeLocalAccountFields(baseAcc, obj.account, obj.localAccountFields)
			}
			obj.account = baseAcc
			obj.accountProto = nil
			obj.accountProtoLoaded = false
		}
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = true
		obj.blockStartLatestAliased = false
		if !obj.accountKVGenerationDirty {
			// R11-P1-03 / R13-P2-01: Always recompute the effective
			// durable-absent generation (for BOTH material wrappers AND
			// temporary non-material preserveForRebind placeholders) instead
			// of assigning a dummy 0 that can trigger a bogus implicit
			// preimage rewrite away from the material rollback incarnation.
			if wantGen, ok := s.recomputeDurableAbsentGeneration(addr); ok {
				obj.accountKVGeneration = wantGen
			}
		}
		clearCleanCodeCacheIfHashChanged(obj, tcommon.Hash{})
		obj.accountKVRoot = EmptyKVRoot
		return false
	}
	ownedData := bytes.Clone(raw)
	fields, decodeErr := splitStateAccountV3(ownedData)
	if decodeErr != nil {
		s.setError(fmt.Errorf("decode durable account %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
		return false
	}
	var kvRoot, codeHash tcommon.Hash
	copy(kvRoot[:], fields.accountKVRoot)
	copy(codeHash[:], fields.codeHash)
	if !fullLocal {
		acc, decodeErr := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
		if decodeErr != nil {
			s.setError(fmt.Errorf("decode durable account core %s on versioned reader unbind: %w", addr.Hex(), decodeErr))
			return false
		}
		if obj.accountDirty && obj.localAccountFields != 0 {
			mergeLocalAccountFields(acc, obj.account, obj.localAccountFields)
			obj.account = acc
			obj.accountProto = nil
			obj.accountProtoLoaded = false
		} else {
			obj.account = acc
			obj.accountProto = fields.accountProto[:len(fields.accountProto):len(fields.accountProto)]
			obj.accountProtoLoaded = true
		}
	}
	obj.blockStartLatest = ownedData
	obj.blockStartLatestExists = true
	obj.blockStartLatestLoaded = true
	obj.blockStartLatestAliased = false
	obj.accountKVRoot = kvRoot
	if !obj.accountKVGenerationDirty {
		obj.accountKVGeneration = fields.accountKVGeneration
	}
	clearCleanCodeCacheIfHashChanged(obj, codeHash)
	return false
}

func (s *StateDB) readTransactionVersionedValue(key TransactionAccessKey) (TransactionWriteValue, int, bool) {
	if s == nil || s.transactionVersionedReader == nil {
		return TransactionWriteValue{}, 0, false
	}
	return s.transactionVersionedReader.ReadTransactionVersionedValue(key, s.transactionVersionedTxIndex)
}

// hydrateTransactionVersionedAccount overlays exact typed post-images on a
// block-start object. The returned object is execution-local and can therefore
// be journaled and mutated normally by the speculative task.
func (s *StateDB) hydrateTransactionVersionedAccount(addr tcommon.Address, obj *stateObject) *stateObject {
	if s == nil || s.transactionVersionedReader == nil {
		return obj
	}
	if stateObjectIsCleanCommittedTombstone(obj) {
		// Clean committed tombstones are negative-cache entries from prior
		// blocks, not uncommitted current-block deletions; let a live account
		// supplied by the versioned reader replace them cleanly.
		obj = nil
	}
	fullWriter := -1
	fullValue, fullW, hasFull := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccount, Address: addr,
	})
	if hasFull {
		fullWriter = fullW
	}
	// A later existence tombstone dominates both the durable base and a prior
	// full-account version. Resolve existence ordering BEFORE mutating obj so a
	// superseded full-account envelope never leaks fields into a local object.
	exValue, exWriter, hasEx := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence,
	})
	hasMaterialLocal := stateObjectHasMaterialLocalState(obj)
	if (hasFull && !fullValue.Exists) || (hasEx && exWriter > fullWriter && !exValue.Exists) {
		if hasMaterialLocal {
			return obj
		}
		return nil
	}
	if hasFull {
		var envelope StateAccountV3
		if err := decodeStateAccountV3Into(fullValue.Value, &envelope); err != nil {
			s.setError(fmt.Errorf("decode transaction-versioned account envelope %s from writer %d: %w", addr.Hex(), fullWriter, err))
			return nil
		}
		account, err := types.UnmarshalAccountStorageCoreV4(envelope.AccountProto, addr)
		if err != nil {
			s.setError(fmt.Errorf("decode transaction-versioned account core %s from writer %d: %w", addr.Hex(), fullWriter, err))
			return nil
		}
		if account.Address() != addr {
			s.setError(fmt.Errorf("transaction-versioned account address mismatch: key %s, value %s, writer %d", addr.Hex(), account.Address().Hex(), fullWriter))
			return nil
		}
		if obj != nil && (obj.dirty || obj.accountDirty || obj.created || obj.deleted || len(obj.kvDirty) > 0 || len(obj.dirtyStorage) > 0 || obj.contractMetaDirty || obj.codeDirty || obj.accountKVGenerationDirty) {
			if !hasFullLocalAccount(obj) {
				if obj.accountDirty && obj.localAccountFields != 0 {
					mergeLocalAccountFields(account, obj.account, obj.localAccountFields)
					obj.account = account
					obj.invalidateAccountProto()
				} else {
					obj.account = account
					obj.accountProto = envelope.AccountProto
					obj.accountProtoLoaded = true
				}
			}
			if !obj.created {
				obj.accountKVRoot = envelope.AccountKVRoot
				if !obj.accountKVGenerationDirty {
					obj.accountKVGeneration = envelope.AccountKVGeneration
				}
				clearCleanCodeCacheIfHashChanged(obj, envelope.CodeHash)
			}
		} else {
			obj = s.newStateObject(addr, account)
			obj.accountProto = envelope.AccountProto
			obj.accountProtoLoaded = true
			obj.accountKVRoot = envelope.AccountKVRoot
			obj.accountKVGeneration = envelope.AccountKVGeneration
			obj.codeHash = envelope.CodeHash
			obj.dirtySet = s.dirtyObjects
		}
	}
	if obj == nil || obj.account == nil {
		return obj
	}
	if !obj.contractMetaDirty {
		if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, contractMetaKVKey); !dirty {
			// Clean materializations may come from a prewarmed older boundary.
			// Local dirty metadata keeps precedence over the versioned prefix.
			invalidateAccountKVMaterialization(obj, kvdomains.ContractMetadata)
		}
	}
	clearCleanSplitDomainCaches(obj)

	overlaid := false
	if !hasFullLocalAccount(obj) {
		for _, field := range [...]TransactionAccountField{
			TransactionAccountFieldAccountType,
			TransactionAccountFieldBalance,
			TransactionAccountFieldAllowance,
			TransactionAccountFieldLatestWithdrawTime,
			TransactionAccountFieldNetUsage,
			TransactionAccountFieldLatestOperationTime,
			TransactionAccountFieldLatestConsumeTime,
			TransactionAccountFieldFreeNetUsage,
			TransactionAccountFieldLatestConsumeFreeTime,
			TransactionAccountFieldNetWindow,
		} {
			if obj.accountDirty && obj.localAccountFields&localAccountFieldBit(field) != 0 {
				continue
			}
			value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
				Kind: TransactionAccessAccountField, Address: addr, AccountField: field,
			})
			if !ok || writer <= fullWriter || !value.Exists || len(value.Value) < 8 {
				continue
			}
			amount := int64(binary.BigEndian.Uint64(value.Value[:8]))
			switch field {
			case TransactionAccountFieldAccountType:
				obj.account.SetAccountType(corepb.AccountType(amount))
			case TransactionAccountFieldBalance:
				obj.account.SetBalance(amount)
			case TransactionAccountFieldAllowance:
				obj.account.SetAllowance(amount)
			case TransactionAccountFieldLatestWithdrawTime:
				obj.account.SetLatestWithdrawTime(amount)
			case TransactionAccountFieldNetUsage:
				obj.account.SetNetUsage(amount)
			case TransactionAccountFieldLatestOperationTime:
				obj.account.SetLatestOperationTime(amount)
			case TransactionAccountFieldLatestConsumeTime:
				obj.account.SetLatestConsumeTime(amount)
			case TransactionAccountFieldFreeNetUsage:
				obj.account.SetFreeNetUsage(amount)
			case TransactionAccountFieldLatestConsumeFreeTime:
				obj.account.SetLatestConsumeFreeTime(amount)
			case TransactionAccountFieldNetWindow:
				if len(value.Value) != 9 {
					continue
				}
				obj.account.SetNetWindow(amount, value.Value[8] == 1)
			}
			overlaid = true
		}
	}
	if !obj.created && !obj.accountKVGenerationDirty {
		if value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
			Kind: TransactionAccessAccountKVGeneration, Address: addr,
		}); ok && writer > fullWriter && value.Exists && len(value.Value) == 8 {
			obj.accountKVGeneration = binary.BigEndian.Uint64(value.Value)
			overlaid = true
		}
	}
	if overlaid {
		obj.invalidateAccountProto()
		obj.blockStartLatest = nil
		obj.blockStartLatestExists = false
		obj.blockStartLatestLoaded = false
		obj.blockStartLatestAliased = false
	}
	return obj
}

func (s *StateDB) readTransactionVersionedAccountKV(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, bool) {
	// Constructing an owned logical key is only necessary for an active retry
	// reader. Canonical reads otherwise allocated a string before the lower
	// helper could reject the absent reader.
	if s == nil || s.transactionVersionedReader == nil {
		return nil, false, false
	}
	value, writer, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountKV, Address: owner, KVDomain: domain, LogicalKey: string(key),
	})
	if domain == kvdomains.ContractMetadata && bytes.Equal(key, contractMetaKVKey) {
		// Both aliases affect the selected value, including an absent typed
		// version. Direct rooted-KV callers must carry that OCC dependency too.
		s.recordContractMetadataRead(owner)
		// Speculative metadata is published under its typed cell as protobuf,
		// while rooted KV/cache/history consumers require native state bytes.
		typed, typedWriter, typedOK := s.readTransactionVersionedValue(TransactionAccessKey{Kind: TransactionAccessContractMetadata, Address: owner})
		if typedOK && ok && typedWriter == writer {
			s.setError(fmt.Errorf("conflicting transaction-versioned contract metadata aliases %s from writer %d", owner.Hex(), writer))
			return nil, false, true
		}
		if typedOK && (!ok || typedWriter > writer) {
			if !typed.Exists {
				return nil, false, true
			}
			var metadata contractpb.SmartContract
			if err := proto.Unmarshal(typed.Value, &metadata); err != nil {
				s.setError(fmt.Errorf("decode transaction-versioned contract metadata %s: %w", owner.Hex(), err))
				return nil, false, true
			}
			encoded, err := statecodec.Marshal(&metadata)
			if err != nil {
				s.setError(fmt.Errorf("encode transaction-versioned contract metadata %s: %w", owner.Hex(), err))
				return nil, false, true
			}
			return encoded, true, true
		}
	}
	if !ok {
		return nil, false, false
	}
	return value.Value, value.Exists, true
}

func (s *StateDB) readTransactionVersionedKVGeneration(owner tcommon.Address) (uint64, bool, bool) {
	value, _, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessAccountKVGeneration, Address: owner,
	})
	if !ok {
		return 0, false, false
	}
	if !value.Exists || len(value.Value) != 8 {
		return 0, false, true
	}
	return binary.BigEndian.Uint64(value.Value), true, true
}

func (s *StateDB) readTransactionVersionedStorage(owner tcommon.Address, key tcommon.Hash) (tcommon.Hash, bool, bool) {
	value, _, ok := s.readTransactionVersionedValue(TransactionAccessKey{
		Kind: TransactionAccessStorage, Address: owner, StorageKey: key,
	})
	if !ok {
		return tcommon.Hash{}, false, false
	}
	if !value.Exists {
		return tcommon.Hash{}, false, true
	}
	return tcommon.BytesToHash(value.Value), true, true
}

// overlayTransactionVersionedAccountKVEntries applies point values and
// tombstones from an active transactionVersionedReader onto durable/pending
// prefix-iteration entries before local obj.kvDirty is overlaid. For small
// dense-index / fixed-key split domains it also probes index keys so newly
// created versioned entries become visible without changing the
// TransactionVersionedValueReader interface.
func (s *StateDB) overlayTransactionVersionedAccountKVEntries(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, entries map[string]kvIterEntry) {
	if s == nil || s.transactionVersionedReader == nil {
		return
	}
	var (
		maxExisting32 uint32
		hasExisting32 bool
		existingSeqs  []uint64
	)
	if len(entries) > 0 {
		existing := make([]string, 0, len(entries))
		collectSeqs := domain == kvdomains.AccountUnfrozenV2Aux && len(prefix) == 0
		if collectSeqs {
			existingSeqs = make([]uint64, 0, len(entries))
		}
		for k := range entries {
			existing = append(existing, k)
			if len(k) == 4 {
				idx := binary.BigEndian.Uint32([]byte(k))
				if !hasExisting32 || idx > maxExisting32 {
					maxExisting32 = idx
					hasExisting32 = true
				}
			} else if collectSeqs && len(k) == 8 {
				existingSeqs = append(existingSeqs, binary.BigEndian.Uint64([]byte(k)))
			}
		}
		for _, k := range existing {
			val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, []byte(k))
			if !ok {
				continue
			}
			if !exists {
				delete(entries, k)
				continue
			}
			entries[k] = kvIterEntry{value: val, owned: false}
		}
	}
	switch domain {
	case kvdomains.AccountFrozenSupplyAux,
		kvdomains.AccountVotesAux,
		kvdomains.AccountFrozenBandwidthAux:
		if len(prefix) != 0 {
			return
		}
		var keyBuf [4]byte
		for idx := uint32(0); idx < 256; idx++ {
			binary.BigEndian.PutUint32(keyBuf[:], idx)
			kStr := string(keyBuf[:])
			if _, already := entries[kStr]; already {
				continue
			}
			val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, keyBuf[:])
			if ok {
				if exists {
					entries[kStr] = kvIterEntry{value: val, owned: false}
				}
				continue
			}
			if !hasExisting32 || idx > maxExisting32 {
				break
			}
		}
	case kvdomains.AccountUnfrozenV2Aux:
		if len(prefix) != 0 {
			return
		}
		// Multi-stage sparse delete+append sequences (e.g. durable {5,9,13} ->
		// del 13 -> append 10 -> del 9) can append at seq+1 of any durable
		// entry that was highest at an intermediate step, or at 0 when empty.
		// Probe from 0 and every durable seq+1 (bounded by TRON's 32-entry
		// UnfrozenV2 cap), deduplicating starts and skipping already-covered runs.
		starts := make([]uint64, 0, len(existingSeqs)+1)
		starts = append(starts, 0)
		for _, seq := range existingSeqs {
			if seq < math.MaxUint64 {
				starts = append(starts, seq+1)
			}
		}
		slices.Sort(starts)
		starts = slices.Compact(starts)
		var (
			coveredValid bool
			coveredUntil uint64
		)
		for _, start := range starts {
			if coveredValid && start <= coveredUntil {
				continue
			}
			for seq := start; ; seq++ {
				coveredValid = true
				coveredUntil = seq
				key := accountUnfrozenV2Key(seq)
				kStr := string(key)
				if _, already := entries[kStr]; !already {
					val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key)
					if !ok {
						break
					}
					if exists {
						entries[kStr] = kvIterEntry{value: val, owned: false}
					}
				}
				if seq == math.MaxUint64 {
					break
				}
			}
		}
	case kvdomains.AccountFrozenV2Aux:
		if len(prefix) != 0 {
			return
		}
		for _, code := range []corepb.ResourceCode{
			corepb.ResourceCode_BANDWIDTH,
			corepb.ResourceCode_ENERGY,
			corepb.ResourceCode_TRON_POWER,
		} {
			key := accountFrozenV2Key(code)
			if val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key); ok {
				if exists {
					entries[string(key)] = kvIterEntry{value: val, owned: false}
				} else {
					delete(entries, string(key))
				}
			}
		}
	case kvdomains.AccountPermissionAux:
		if len(prefix) == 0 {
			for _, key := range [][]byte{accountOwnerPermissionKey, accountWitnessPermissionKey} {
				if val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key); ok {
					if exists {
						entries[string(key)] = kvIterEntry{value: val, owned: false}
					} else {
						delete(entries, string(key))
					}
				}
			}
		}
		if len(prefix) == 0 || bytes.Equal(prefix, accountActivePermissionRoot) {
			for id := int32(2); id <= 9; id++ {
				key := accountActivePermissionKey(id)
				if val, exists, ok := s.readTransactionVersionedAccountKV(owner, domain, key); ok {
					if exists {
						entries[string(key)] = kvIterEntry{value: val, owned: false}
					} else {
						delete(entries, string(key))
					}
				}
			}
		}
	}
}
