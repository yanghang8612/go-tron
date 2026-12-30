package dpos

import (
	"time"

	"github.com/tronprotocol/go-tron/params"
)

func AbsoluteSlot(timestamp, genesisTime int64) int64 {
	return (timestamp - genesisTime) / params.BlockProducedInterval
}

// SlotTime follows DposSlot.getTime. Slot zero requests wall time and must
// never be used to derive a consensus timestamp. Java networks skip two slots
// after maintenance. Custom networks may override MaintenanceSkipSlots in DP.
func SlotTime(slot int64, headTimestamp, genesisTime int64, isMaintenance bool, maintenanceSkipSlots int64) int64 {
	if slot == 0 {
		return time.Now().UnixMilli()
	}
	interval := int64(params.BlockProducedInterval)

	if headTimestamp == genesisTime {
		return genesisTime + slot*interval
	}

	if isMaintenance {
		slot += maintenanceSkipSlots
	}

	aligned := headTimestamp - ((headTimestamp - genesisTime) % interval)
	return aligned + interval*slot
}

func SlotForTime(timestamp, headTimestamp, genesisTime int64, isMaintenance bool, maintenanceSkipSlots int64) int64 {
	firstSlotTime := SlotTime(1, headTimestamp, genesisTime, isMaintenance, maintenanceSkipSlots)
	if timestamp < firstSlotTime {
		return 0
	}
	return (timestamp-firstSlotTime)/int64(params.BlockProducedInterval) + 1
}

func WitnessIndex(absoluteSlot int64, witnessCount int) int {
	if witnessCount <= 0 || params.SingleRepeat <= 0 {
		return 0
	}
	mod := int64(witnessCount) * int64(params.SingleRepeat)
	if mod <= 0 {
		return 0
	}
	idx := absoluteSlot % mod
	if idx < 0 {
		idx += mod
	}
	return int(idx / int64(params.SingleRepeat))
}
