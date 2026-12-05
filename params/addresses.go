package params

import (
	"encoding/hex"

	"github.com/tronprotocol/go-tron/common"
)

// BlackholeAddress is the TRON genesis "Blackhole" account (address
// TLsV52sRDL79HXGGm9yzwKibb6BeruhUzy, hex 4177944d...). Before proposal #49
// (AllowBlackholeOptimization) is activated, protocol fees are credited to
// this account rather than being burned. Source: java-tron genesis config.
var BlackholeAddress = func() common.Address {
	b, _ := hex.DecodeString("4177944d19c052b73ee2286823aa83f8138cb7032f")
	return common.BytesToAddress(b)
}()
