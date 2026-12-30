package state_test

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
)

func TestBlackholeAddressGenesisBlock(t *testing.T) {
	for _, g := range []*params.Genesis{params.DefaultMainnetGenesis(), params.DefaultNileGenesis()} {
		db := ethrawdb.NewMemoryDatabase()
		defer db.Close()
		b, err := core.GenesisWireBlock(g)
		if err != nil {
			t.Fatal(err)
		}
		if err = rawdb.WriteBlock(db, b); err != nil {
			t.Fatal(err)
		}
		s, err := state.New(common.Hash{}, state.NewDatabase(db))
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range g.Accounts {
			if a.AccountName == "Blackhole" && (s.BlackholeAddress() != a.Address || s.Error() != nil) {
				t.Fatal(b.Hash(), s.BlackholeAddress(), a.Address, s.Error())
			}
		}
	}
}
