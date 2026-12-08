package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// StreamAccountKVRow is one unwrapped latest-state account-local KV row
// belonging to an account's active KV generation.
type StreamAccountKVRow struct {
	Domain kvdomains.KVDomain
	Key    []byte
	Value  []byte
}

// DecodeStateAccountCore decodes the core protobuf account and active KV
// generation from a physical state-account-latest-v1 envelope without opening a
// StateDB or reading any split domains.
func DecodeStateAccountCore(addr tcommon.Address, rawEnvelope []byte) (*corepb.Account, uint64, error) {
	owned := bytes.Clone(rawEnvelope)
	fields, err := splitStateAccountV3(owned)
	if err != nil {
		return nil, 0, fmt.Errorf("decode rooted account envelope %s: %w", addr.Hex(), err)
	}
	acc, err := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
	if err != nil {
		return nil, 0, fmt.Errorf("decode rooted account core %s: %w", addr.Hex(), err)
	}
	if acc.Address() != addr {
		return nil, 0, fmt.Errorf("rooted account address mismatch: key %s, value %s", addr.Hex(), acc.Address().Hex())
	}
	return acc.Proto(), fields.accountKVGeneration, nil
}

// ApplyStateAccountSplitDomains materializes the 14 split account domains
// (0x0201..0x020e) onto pb using the exact same decoders and ordering rules as
// StateDB.GetAccount. When skipAssets is true, AccountAsset (0x0202) and
// AccountAssetV2 (0x0203) rows are skipped because AssetOptimized accounts
// compare TRC10 balances in the dedicated account-asset store.
func ApplyStateAccountSplitDomains(pb *corepb.Account, rows []StreamAccountKVRow, skipAssets bool) error {
	if pb == nil {
		return nil
	}
	clearAccountAuxProto(pb)
	clearAccountPermissionProto(pb)
	clearAccountVotesProto(pb)
	clearAccountStakeV1Proto(pb)
	clearAccountStakeV2Proto(pb)
	clearAccountFrozenSupplyProto(pb)
	clearAccountResourceProto(pb)

	type indexedVote struct {
		index uint32
		vote  *corepb.Vote
	}
	var (
		votes       []indexedVote
		frozenV2    []accountFrozenV2Row
		unfrozenV2  []accountUnfrozenV2Row
		frozenSup   []accountFrozenSupplyRow
		frozenBW    []accountFrozenBandwidthRow
		votesSorted = true
		fBWsorted   = true
		fSupSorted  = true
		unfV2Sorted = true
	)

	for _, row := range rows {
		switch row.Domain {
		case kvdomains.AccountPermissionAux:
			permission, kind, err := decodeAccountPermissionRow(row.Key, row.Value)
			if err != nil {
				return err
			}
			switch kind {
			case accountOwnerPermissionKey[0]:
				pb.OwnerPermission = permission
			case accountWitnessPermissionKey[0]:
				pb.WitnessPermission = permission
			case accountActivePermissionRoot[0]:
				pb.ActivePermission = append(pb.ActivePermission, permission)
			default:
				return fmt.Errorf("unknown account permission key %x", row.Key)
			}

		case kvdomains.AccountAsset, kvdomains.AccountAssetV2:
			if skipAssets {
				continue
			}
			decoded, err := decodeAccountAuxInt64(row.Value)
			if err != nil {
				return err
			}
			values := accountAuxMap(pb, row.Domain, true)
			values[string(row.Key)] = decoded

		case kvdomains.AccountFreeAssetNetUsage,
			kvdomains.AccountFreeAssetNetUsageV2,
			kvdomains.AccountAssetOperationTime,
			kvdomains.AccountAssetOperationTimeV2:
			decoded, err := decodeAccountAuxInt64(row.Value)
			if err != nil {
				return err
			}
			values := accountAuxMap(pb, row.Domain, true)
			values[string(row.Key)] = decoded

		case kvdomains.AccountVotesAux:
			if len(row.Key) != 4 {
				continue
			}
			idx := binary.BigEndian.Uint32(row.Key)
			if idx >= uint32(params.MaxVoteNumber) {
				continue
			}
			_, vote, err := decodeAccountVoteRow(row.Key, row.Value)
			if err != nil {
				return err
			}
			if len(votes) > 0 && idx < votes[len(votes)-1].index {
				votesSorted = false
			}
			votes = append(votes, indexedVote{index: idx, vote: vote})

		case kvdomains.AccountFrozenV2Aux:
			decoded, err := decodeAccountFrozenV2Row(row.Key, row.Value)
			if err != nil {
				return err
			}
			frozenV2 = append(frozenV2, decoded)

		case kvdomains.AccountUnfrozenV2Aux:
			decoded, err := decodeAccountUnfrozenV2Row(row.Key, row.Value)
			if err != nil {
				return err
			}
			if len(unfrozenV2) > 0 && decoded.seq < unfrozenV2[len(unfrozenV2)-1].seq {
				unfV2Sorted = false
			}
			unfrozenV2 = append(unfrozenV2, decoded)

		case kvdomains.AccountFrozenSupplyAux:
			decoded, err := decodeAccountFrozenSupplyRow(row.Key, row.Value)
			if err != nil {
				return err
			}
			if len(frozenSup) > 0 && decoded.index < frozenSup[len(frozenSup)-1].index {
				fSupSorted = false
			}
			frozenSup = append(frozenSup, decoded)

		case kvdomains.AccountResourceAux:
			if !bytes.Equal(row.Key, accountResourceKey) {
				continue
			}
			resource, err := decodeAccountResource(row.Value)
			if err != nil {
				return fmt.Errorf("decode account resource: %w", err)
			}
			pb.AccountResource = resource

		case kvdomains.AccountFrozenBandwidthAux:
			decoded, err := decodeAccountFrozenBandwidthRow(row.Key, row.Value)
			if err != nil {
				return err
			}
			if len(frozenBW) > 0 && decoded.index < frozenBW[len(frozenBW)-1].index {
				fBWsorted = false
			}
			frozenBW = append(frozenBW, decoded)

		case kvdomains.AccountTronPowerAux:
			if !bytes.Equal(row.Key, accountTronPowerKey) {
				continue
			}
			entry, err := decodeAccountTronPower(row.Key, row.Value)
			if err != nil {
				return err
			}
			pb.TronPower = entry
		}
	}

	if len(pb.ActivePermission) > 1 {
		sort.Slice(pb.ActivePermission, func(i, j int) bool {
			return pb.ActivePermission[i].GetId() < pb.ActivePermission[j].GetId()
		})
	}
	if len(votes) > 0 {
		if !votesSorted {
			sort.Slice(votes, func(i, j int) bool { return votes[i].index < votes[j].index })
		}
		pb.Votes = make([]*corepb.Vote, len(votes))
		for i, v := range votes {
			pb.Votes[i] = v.vote
		}
	}
	if len(frozenV2) > 0 {
		if len(frozenV2) > 1 {
			sort.Slice(frozenV2, func(i, j int) bool { return frozenV2[i].ordinal < frozenV2[j].ordinal })
		}
		pb.FrozenV2 = make([]*corepb.Account_FreezeV2, len(frozenV2))
		for i, row := range frozenV2 {
			pb.FrozenV2[i] = &corepb.Account_FreezeV2{Type: row.resource, Amount: row.amount}
		}
	}
	if len(unfrozenV2) > 0 {
		if !unfV2Sorted {
			sort.Slice(unfrozenV2, func(i, j int) bool { return unfrozenV2[i].seq < unfrozenV2[j].seq })
		}
		pb.UnfrozenV2 = make([]*corepb.Account_UnFreezeV2, len(unfrozenV2))
		for i, row := range unfrozenV2 {
			pb.UnfrozenV2[i] = row.entry
		}
	}
	if len(frozenSup) > 0 {
		if !fSupSorted {
			sort.Slice(frozenSup, func(i, j int) bool { return frozenSup[i].index < frozenSup[j].index })
		}
		pb.FrozenSupply = make([]*corepb.Account_Frozen, len(frozenSup))
		for i, row := range frozenSup {
			pb.FrozenSupply[i] = row.entry
		}
	}
	if len(frozenBW) > 0 {
		if !fBWsorted {
			sort.Slice(frozenBW, func(i, j int) bool { return frozenBW[i].index < frozenBW[j].index })
		}
		pb.Frozen = make([]*corepb.Account_Frozen, len(frozenBW))
		for i, row := range frozenBW {
			pb.Frozen[i] = row.entry
		}
	}
	return nil
}
