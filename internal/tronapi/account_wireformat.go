package tronapi

import (
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// WireFormatAccount returns a clone of acc normalized for TRON API responses:
//   - FrozenV2 has one entry per ResourceCode (BANDWIDTH, ENERGY, TRON_POWER) in enum order.
//   - LatestConsumeTime, LatestConsumeFreeTime, and AccountResource.LatestConsumeTimeForEnergy
//     are converted from internal 3-second slots to milliseconds (* 3000) when in slot units.
//
// The actual on-disk account is unchanged.
func WireFormatAccount(acc *corepb.Account) *corepb.Account {
	if acc == nil {
		return nil
	}
	out := proto.Clone(acc).(*corepb.Account)
	old := out.FrozenV2
	resources := []corepb.ResourceCode{
		corepb.ResourceCode_BANDWIDTH,
		corepb.ResourceCode_ENERGY,
		corepb.ResourceCode_TRON_POWER,
	}
	out.FrozenV2 = make([]*corepb.Account_FreezeV2, 0, len(resources))
	for _, code := range resources {
		entry := &corepb.Account_FreezeV2{Type: code}
		for _, prev := range old {
			if prev.GetType() == code {
				entry = prev
				break
			}
		}
		out.FrozenV2 = append(out.FrozenV2, entry)
	}
	out.LatestConsumeTime = slotToMilliseconds(out.LatestConsumeTime)
	out.LatestConsumeFreeTime = slotToMilliseconds(out.LatestConsumeFreeTime)
	if out.AccountResource != nil {
		out.AccountResource.LatestConsumeTimeForEnergy = slotToMilliseconds(out.AccountResource.LatestConsumeTimeForEnergy)
	}
	return out
}

func slotToMilliseconds(v int64) int64 {
	if v > 0 && v < 1_000_000_000_000 {
		return v * 3000
	}
	return v
}

func wireSortFrozenV2(acc *corepb.Account) *corepb.Account {
	return WireFormatAccount(acc)
}
