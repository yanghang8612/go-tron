package params

import (
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestGenesisBlackholeAddress(t *testing.T) {
	main := hexToAddress("4177944d19c052b73ee2286823aa83f8138cb7032f")
	nile := hexToAddress("412576ed42ef309f840211bae07c859ef1f2c2dabd")
	custom := common.Address{0x41, 9}
	for _, tc := range []struct {
		name string
		g    *Genesis
		want common.Address
	}{
		{"mainnet", DefaultMainnetGenesis(), main},
		{"nile", DefaultNileGenesis(), nile},
		{"nil", nil, main},
		{"empty", &Genesis{}, main},
		{"mainnet_config_shared_parent", &Genesis{Config: MainnetChainConfig, ParentHash: MainnetParentHash}, main},
		{"nile_config_shared_parent", &Genesis{Config: NileChainConfig, ParentHash: NileParentHash}, nile},
		{"nile_p2p_version", &Genesis{Config: &ChainConfig{P2PVersion: NileNetworkID}}, nile},
		{"config", &Genesis{Config: NileChainConfig}, nile},
		{"custom", &Genesis{Config: NileChainConfig, Accounts: []GenesisAccount{
			{AccountName: "Blackhole"}, {AccountName: "blackhole", Address: main}, {AccountName: "Blackhole", Address: custom},
		}}, custom},
	} {
		if got := tc.g.BlackholeAddress(); got != tc.want {
			t.Errorf("%s got %x, want %x", tc.name, got, tc.want)
		}
	}
	if BlackholeAddressForGenesisHash(MainnetGenesisHash) != main || BlackholeAddressForGenesisHash(NileGenesisHash) != nile || BlackholeAddressForGenesisHash(common.Hash{}) != main {
		t.Fatal("genesis hash lookup mismatch")
	}
}
