package params

import "github.com/tronprotocol/go-tron/common"

// BlackholeAddress is Mainnet's genesis fee recipient before proposal #49.
var BlackholeAddress = hexToAddress("4177944d19c052b73ee2286823aa83f8138cb7032f")

// NileBlackholeAddress is the distinct Blackhole allocation in config-nile.conf.
var NileBlackholeAddress = hexToAddress("412576ed42ef309f840211bae07c859ef1f2c2dabd")

// BlackholeAddressForGenesisHash returns the network default by value. Unknown
// networks retain the historical Mainnet fallback.
func BlackholeAddressForGenesisHash(genesisHash common.Hash) common.Address {
	if genesisHash == NileGenesisHash {
		return NileBlackholeAddress
	}
	return BlackholeAddress
}
