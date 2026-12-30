package params

import "github.com/tronprotocol/go-tron/common"

// GenesisAccount defines a genesis account allocation.
type GenesisAccount struct {
	Address     common.Address
	Balance     int64
	AccountType int32 // 0=Normal, 1=AssetIssue, 2=Contract
	AccountName string
}

// GenesisWitness defines a genesis super representative.
type GenesisWitness struct {
	Address   common.Address
	VoteCount int64
	URL       string
}

// Genesis defines the initial state of the blockchain.
type Genesis struct {
	Config            *ChainConfig
	Timestamp         int64
	ParentHash        common.Hash
	ParentHashBytes   []byte // optional raw header parent_hash bytes when non-32B (e.g. java-tron "0x00")
	Accounts          []GenesisAccount
	Witnesses         []GenesisWitness
	DynamicProperties map[string]int64
}

// BlackholeAddress resolves the named genesis allocation as AccountStore does.
// Note MainnetParentHash == NileParentHash, so ParentHash cannot disambiguate
// networks when Accounts has no explicit "Blackhole" allocation; consult Config.
func (g *Genesis) BlackholeAddress() common.Address {
	if g == nil {
		return BlackholeAddress
	}
	for _, account := range g.Accounts {
		if account.AccountName == "Blackhole" && account.Address != (common.Address{}) {
			return account.Address
		}
	}
	if g.Config != nil {
		if g.Config.GenesisHash == NileGenesisHash || g.Config.P2PVersion == NileNetworkID {
			return NileBlackholeAddress
		}
		return BlackholeAddressForGenesisHash(g.Config.GenesisHash)
	}
	return BlackholeAddress
}
