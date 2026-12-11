package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type accountVoteIndexedRow struct {
	index uint32
	vote  *corepb.Vote
}

func (s *StateDB) iterateAccountKVLatestDomainGroup(owner tcommon.Address, generation uint64, domainHighByte byte, fn func(domain kvdomains.KVDomain, key, value []byte) (bool, error)) error {
	if s != nil && s.accountKVLatestIterator != nil {
		if iterator, ok := s.accountKVLatestIterator.(accountKVLatestDomainGroupIterator); ok {
			return iterator.KVLatestDomainGroup(owner, generation, domainHighByte, fn)
		}
		return errDomainGroupIterUnsupported
	}
	store, ok := s.accountKVPhysicalLatestStore().(accountKVPhysicalDomainGroupIterStore)
	if !ok {
		return errDomainGroupIterUnsupported
	}
	return store.IterateKVLatestDomainGroup(owner, generation, domainHighByte, fn)
}

func (s *StateDB) materializeAccountAllSplitDomainsFallback(obj *stateObject) error {
	if err := s.materializeAccountAux(obj); err != nil {
		return err
	}
	if err := s.materializeAccountPermissions(obj); err != nil {
		return err
	}
	if err := s.materializeAccountVotes(obj); err != nil {
		return err
	}
	if err := s.materializeAccountStakeV1(obj); err != nil {
		return err
	}
	if err := s.materializeAccountStakeV2(obj); err != nil {
		return err
	}
	if err := s.materializeAccountFrozenSupply(obj); err != nil {
		return err
	}
	return s.materializeAccountResource(obj)
}

// materializeAccountAllSplitDomains populates every unloaded split-account
// domain (0x0201..0x020e) for obj in a single 0x02 physical-prefix iterator
// pass instead of opening 11 separate prefix iterators and 3 point reads.
// Falls back seamlessly to the per-domain materializers for speculative
// transaction-versioned readers or custom iterators that do not expose
// domain-group scans.
func (s *StateDB) materializeAccountAllSplitDomains(obj *stateObject) (err error) {
	if obj == nil || obj.account == nil {
		return nil
	}
	needAux := !obj.accountMapsLoaded
	needPerms := !obj.accountPermissionsLoaded
	needVotes := !obj.accountVotesLoaded
	needFrozenBW := !(obj.accountFrozenBandwidthLoaded && obj.accountFrozenBandwidthMode == accountFrozenBandwidthComplete)
	needTronPower := !obj.accountTronPowerLoaded
	needStakeV2 := !obj.accountStakeV2Loaded
	needFrozenSupply := !obj.accountFrozenSupplyLoaded
	needResource := !obj.accountResourceLoaded

	if !needAux && !needPerms && !needVotes && !needFrozenBW && !needTronPower && !needStakeV2 && !needFrozenSupply && !needResource {
		s.recordAccountKVPrefixRead(obj.address)
		if s.transactionAccess != nil {
			s.recordAccountFieldRead(obj.address, TransactionAccountFieldExistence)
			s.recordAccountKVRead(obj.address, kvdomains.AccountResourceAux, accountResourceKey)
			s.recordAccountKVRead(obj.address, kvdomains.AccountTronPowerAux, accountTronPowerKey)
			for index := uint32(0); index < uint32(params.MaxVoteNumber); index++ {
				s.recordAccountKVRead(obj.address, kvdomains.AccountVotesAux, s.accountUint32Key(index))
			}
		}
		return nil
	}

	if s.transactionVersionedReader != nil {
		return s.materializeAccountAllSplitDomainsFallback(obj)
	}
	if s.accountKVLatestReader != nil {
		csrR, okR := s.accountKVLatestReader.(*commitScopeLatestReader)
		csrI, okI := s.accountKVLatestIterator.(*commitScopeLatestReader)
		if !okR || !okI || csrR != csrI {
			return s.materializeAccountAllSplitDomainsFallback(obj)
		}
	} else if s.accountKVLatestIterator != nil {
		if _, ok := s.accountKVLatestIterator.(accountKVLatestDomainGroupIterator); !ok {
			return s.materializeAccountAllSplitDomainsFallback(obj)
		}
	}

	s.recordAccountKVPrefixRead(obj.address)
	if s.transactionAccess != nil {
		s.recordAccountFieldRead(obj.address, TransactionAccountFieldExistence)
		s.recordAccountKVRead(obj.address, kvdomains.AccountResourceAux, accountResourceKey)
		s.recordAccountKVRead(obj.address, kvdomains.AccountTronPowerAux, accountTronPowerKey)
		for index := uint32(0); index < uint32(params.MaxVoteNumber); index++ {
			s.recordAccountKVRead(obj.address, kvdomains.AccountVotesAux, s.accountUint32Key(index))
		}
	}

	var (
		auxMaps       [6]map[string]int64
		ownerPerm     *corepb.Permission
		witnessPerm   *corepb.Permission
		activePerms   []*corepb.Permission
		voteRows      []accountVoteIndexedRow
		frozenBW      []accountFrozenBandwidthRow
		tronPower     *corepb.Account_Frozen
		frozenV2      []accountFrozenV2Row
		unfrozenV2    []accountUnfrozenV2Row
		frozenSupply  []accountFrozenSupplyRow
		resource      *corepb.Account_AccountResource
		resourceRaw   []byte
		resourceExist bool
	)

	consumeRow := func(domain kvdomains.KVDomain, key, value []byte, fromDirty bool) error {
		switch domain {
		case kvdomains.AccountPermissionAux:
			if !needPerms {
				return nil
			}
			permission, kind, err := decodeAccountPermissionRow(key, value)
			if err != nil {
				return err
			}
			switch kind {
			case accountOwnerPermissionKey[0]:
				ownerPerm = permission
			case accountWitnessPermissionKey[0]:
				witnessPerm = permission
			case accountActivePermissionRoot[0]:
				activePerms = append(activePerms, permission)
			default:
				return fmt.Errorf("unknown account permission key %x", key)
			}
		case kvdomains.AccountAsset,
			kvdomains.AccountAssetV2,
			kvdomains.AccountFreeAssetNetUsage,
			kvdomains.AccountFreeAssetNetUsageV2,
			kvdomains.AccountAssetOperationTime,
			kvdomains.AccountAssetOperationTimeV2:
			if !needAux {
				return nil
			}
			decoded, err := decodeAccountAuxInt64(value)
			if err != nil {
				return err
			}
			slot := int(domain - kvdomains.AccountAsset)
			if auxMaps[slot] == nil {
				auxMaps[slot] = make(map[string]int64)
			}
			auxMaps[slot][string(key)] = decoded
		case kvdomains.AccountVotesAux:
			if !needVotes || len(key) != 4 {
				return nil
			}
			idx := binary.BigEndian.Uint32(key)
			if idx >= uint32(params.MaxVoteNumber) {
				return nil
			}
			decodedIdx, vote, err := decodeAccountVoteRow(key, value)
			if err != nil {
				return err
			}
			voteRows = append(voteRows, accountVoteIndexedRow{index: decodedIdx, vote: vote})
		case kvdomains.AccountFrozenV2Aux:
			if !needStakeV2 {
				return nil
			}
			row, err := decodeAccountFrozenV2Row(key, value)
			if err != nil {
				return err
			}
			frozenV2 = append(frozenV2, row)
		case kvdomains.AccountUnfrozenV2Aux:
			if !needStakeV2 {
				return nil
			}
			row, err := decodeAccountUnfrozenV2Row(key, value)
			if err != nil {
				return err
			}
			unfrozenV2 = append(unfrozenV2, row)
		case kvdomains.AccountFrozenSupplyAux:
			if !needFrozenSupply {
				return nil
			}
			row, err := decodeAccountFrozenSupplyRow(key, value)
			if err != nil {
				return err
			}
			frozenSupply = append(frozenSupply, row)
		case kvdomains.AccountResourceAux:
			if !needResource || len(key) != 1 || key[0] != accountResourceKey[0] {
				return nil
			}
			res, err := decodeAccountResource(value)
			if err != nil {
				return fmt.Errorf("decode account resource: %w", err)
			}
			resource = res
			resourceExist = true
			if !fromDirty {
				resourceRaw = bytes.Clone(value)
			}
		case kvdomains.AccountFrozenBandwidthAux:
			if !needFrozenBW {
				return nil
			}
			row, err := decodeAccountFrozenBandwidthRow(key, value)
			if err != nil {
				return err
			}
			frozenBW = append(frozenBW, row)
		case kvdomains.AccountTronPowerAux:
			if !needTronPower || len(key) != 1 || key[0] != accountTronPowerKey[0] {
				return nil
			}
			tp, err := decodeAccountTronPower(key, value)
			if err != nil {
				return err
			}
			tronPower = tp
		}
		return nil
	}

	clearUnloadedOnError := func() {
		pb := obj.account.Proto()
		if needAux {
			clearAccountAuxProto(pb)
		}
		if needPerms {
			clearAccountPermissionProto(pb)
			clearAccountPermissionCaches(obj)
		}
		if needVotes {
			clearAccountVotesProto(pb)
		}
		if needFrozenBW {
			clearAccountFrozenBandwidthCache(obj)
		}
		if needTronPower {
			pb.TronPower = nil
		}
		if needStakeV2 {
			clearAccountStakeV2Proto(pb)
			clearAccountFrozenV2PointCache(obj)
		}
		if needFrozenSupply {
			clearAccountFrozenSupplyProto(pb)
		}
		if needResource {
			clearAccountResourceProto(pb)
			clearAccountResourceRawCache(obj)
		}
	}

	if hasFreshAccountKVGeneration(obj) {
		recordFreshAccountKVPrefixIteratorAvoided()
	} else {
		iterErr := s.iterateAccountKVLatestDomainGroup(obj.address, obj.accountKVGeneration, 0x02, func(domain kvdomains.KVDomain, key, value []byte) (bool, error) {
			if domain < kvdomains.AccountPermissionAux || domain > kvdomains.AccountTronPowerAux {
				return true, nil
			}
			if len(obj.kvDirty) > 0 {
				if _, shadowed := lookupKVEntry(obj.kvDirty, domain, key); shadowed {
					return true, nil
				}
			}
			if err := consumeRow(domain, key, value, false); err != nil {
				return false, err
			}
			return true, nil
		})
		if errors.Is(iterErr, errDomainGroupIterUnsupported) {
			return s.materializeAccountAllSplitDomainsFallback(obj)
		}
		if iterErr != nil {
			clearUnloadedOnError()
			return s.recordStateError(fmt.Sprintf("materialize account split state %s", obj.address.Hex()), iterErr)
		}
	}

	for mapKey, entry := range obj.kvDirty {
		if entry.deleted {
			continue
		}
		domain, logicalKey, ok := splitKVCompositeKeyView(ownedStringBytes(mapKey))
		if !ok || domain < kvdomains.AccountPermissionAux || domain > kvdomains.AccountTronPowerAux {
			continue
		}
		if err := consumeRow(domain, logicalKey, entry.val, true); err != nil {
			clearUnloadedOnError()
			return s.recordStateError(fmt.Sprintf("materialize account split state %s", obj.address.Hex()), err)
		}
	}

	pb := obj.account.Proto()
	if needAux {
		clearAccountAuxProto(pb)
		pb.Asset = auxMaps[0]
		pb.AssetV2 = auxMaps[1]
		pb.FreeAssetNetUsage = auxMaps[2]
		pb.FreeAssetNetUsageV2 = auxMaps[3]
		pb.LatestAssetOperationTime = auxMaps[4]
		pb.LatestAssetOperationTimeV2 = auxMaps[5]
		obj.accountMapsLoaded = true
	}
	if needPerms {
		clearAccountPermissionProto(pb)
		pb.OwnerPermission = ownerPerm
		pb.WitnessPermission = witnessPerm
		if len(activePerms) > 1 {
			sort.Slice(activePerms, func(i, j int) bool {
				return activePerms[i].GetId() < activePerms[j].GetId()
			})
		}
		pb.ActivePermission = activePerms
		obj.accountPermissionsLoaded = true
		obj.accountPermissionPoint = nil
		obj.accountPermissionPointID = 0
		obj.accountPermissionPointLoaded = false
	}
	if needVotes {
		clearAccountVotesProto(pb)
		if len(voteRows) > 1 {
			sort.Slice(voteRows, func(i, j int) bool {
				return voteRows[i].index < voteRows[j].index
			})
		}
		if len(voteRows) > 0 {
			votes := make([]*corepb.Vote, len(voteRows))
			for i, row := range voteRows {
				votes[i] = row.vote
			}
			pb.Votes = votes
		}
		obj.accountVotesLoaded = true
	}
	if needFrozenBW {
		if len(frozenBW) > 1 {
			sort.Slice(frozenBW, func(i, j int) bool {
				return frozenBW[i].index < frozenBW[j].index
			})
		}
		var entries []*corepb.Account_Frozen
		if len(frozenBW) > 0 {
			entries = make([]*corepb.Account_Frozen, len(frozenBW))
			for i, row := range frozenBW {
				entries[i] = row.entry
			}
		}
		cacheAccountFrozenBandwidthOwned(obj, entries)
		obj.accountFrozenBandwidthMode = accountFrozenBandwidthComplete
	}
	if needTronPower {
		cacheAccountTronPowerOwned(obj, tronPower)
	}
	if needStakeV2 {
		clearAccountStakeV2Proto(pb)
		if len(frozenV2) > 1 {
			sort.Slice(frozenV2, func(i, j int) bool {
				return frozenV2[i].ordinal < frozenV2[j].ordinal
			})
		}
		if len(frozenV2) > 0 {
			pb.FrozenV2 = make([]*corepb.Account_FreezeV2, len(frozenV2))
			for i, row := range frozenV2 {
				pb.FrozenV2[i] = &corepb.Account_FreezeV2{Type: row.resource, Amount: row.amount}
			}
		}
		if len(unfrozenV2) > 1 {
			sort.Slice(unfrozenV2, func(i, j int) bool {
				return unfrozenV2[i].seq < unfrozenV2[j].seq
			})
		}
		if len(unfrozenV2) > 0 {
			pb.UnfrozenV2 = make([]*corepb.Account_UnFreezeV2, len(unfrozenV2))
			for i, row := range unfrozenV2 {
				pb.UnfrozenV2[i] = row.entry
			}
		}
		clearAccountFrozenV2PointCache(obj)
		obj.accountFrozenV2PointLoaded = accountFrozenV2PointCacheMask
		for _, row := range frozenV2 {
			cacheAccountFrozenV2Point(obj, row.resource, row.amount, true)
		}
		obj.accountStakeV2Loaded = true
	}
	if needFrozenSupply {
		clearAccountFrozenSupplyProto(pb)
		if len(frozenSupply) > 1 {
			sort.Slice(frozenSupply, func(i, j int) bool {
				return frozenSupply[i].index < frozenSupply[j].index
			})
		}
		if len(frozenSupply) > 0 {
			pb.FrozenSupply = make([]*corepb.Account_Frozen, len(frozenSupply))
			for i, row := range frozenSupply {
				pb.FrozenSupply[i] = row.entry
			}
		}
		obj.accountFrozenSupplyLoaded = true
	}
	if needResource {
		clearAccountResourceProto(pb)
		pb.AccountResource = resource
		if !obj.accountResourceRawLoaded && s.transactionVersionedReader == nil {
			if _, dirty := lookupKVEntry(obj.kvDirty, kvdomains.AccountResourceAux, accountResourceKey); !dirty {
				obj.accountResourceRaw = resourceRaw
				obj.accountResourceRawExists = resourceExist
				obj.accountResourceRawLoaded = true
			}
		}
		obj.accountResourceLoaded = true
	}
	return nil
}
