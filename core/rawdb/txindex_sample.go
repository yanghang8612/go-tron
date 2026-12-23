package rawdb

const (
	transactionLocationMarker      = uint64(1) << 63
	transactionLocationOrdinalBits = 16
	transactionLocationOrdinalMask = (uint64(1) << transactionLocationOrdinalBits) - 1
	transactionLocationMaxBlock    = (uint64(1) << (63 - transactionLocationOrdinalBits)) - 1
)

func transactionIndexLocationBlock(location uint64) uint64 {
	if location&transactionLocationMarker == 0 {
		return location
	}
	return (location &^ transactionLocationMarker) >> transactionLocationOrdinalBits
}

// TransactionIndexLocationBlock returns the block component of either a
// legacy block-only value or a packed block/ordinal value.
func TransactionIndexLocationBlock(location uint64) uint64 {
	return transactionIndexLocationBlock(location)
}

func transactionIndexLocationOrdinal(location uint64) (int, bool) {
	if location&transactionLocationMarker == 0 {
		return 0, false
	}
	return int(location & transactionLocationOrdinalMask), true
}

// TransactionIndexLocationOrdinal returns the block-local transaction ordinal
// when location uses the packed block/ordinal encoding. Legacy block-only
// locations return (0, false).
func TransactionIndexLocationOrdinal(location uint64) (int, bool) {
	return transactionIndexLocationOrdinal(location)
}
