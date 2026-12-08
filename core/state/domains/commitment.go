package domains

import (
	"github.com/ethereum/go-ethereum/ethdb"
)

// CommitmentReader is the read-only subset of CommitmentDB used by offline
// MuHash3072 verification tools.
type CommitmentReader interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

type CommitmentDB interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}
