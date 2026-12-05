package main

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

// TestWave3_BlackholeAddressParity verifies P2-12: params.BlackholeAddress
// matches Base58Check TLsV52sRDL79HXGGm9yzwKibb6BeruhUzy and mainnet genesis.
func TestWave3_BlackholeAddressParity(t *testing.T) {
	const wantBase58 = "TLsV52sRDL79HXGGm9yzwKibb6BeruhUzy"
	if got := crypto.AddressToBase58(params.BlackholeAddress); got != wantBase58 {
		t.Fatalf("params.BlackholeAddress Base58 = %s, want %s", got, wantBase58)
	}
	mainnet := params.DefaultMainnetGenesis()
	found := false
	for _, acc := range mainnet.Accounts {
		if acc.AccountName == "Blackhole" {
			found = true
			if acc.Address != params.BlackholeAddress {
				t.Fatalf("mainnet Blackhole %s != params.BlackholeAddress %s", acc.Address.Hex(), params.BlackholeAddress.Hex())
			}
		}
	}
	if !found {
		t.Fatal("Blackhole account not found in DefaultMainnetGenesis")
	}
}

// TestWave3_GenesisFilePrivateTimestampAndShortParentHash verifies P0-F1 and
// variable-length parent_hash ("0x00") in loadGenesisFile.
func TestWave3_GenesisFilePrivateTimestampAndShortParentHash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private-genesis.json")
	if err := os.WriteFile(path, []byte(`{
  "chain_id": 9999,
  "p2p_version": 20260101,
  "timestamp_ms": 1700000000000,
  "parent_hash": "0x00",
  "accounts": [],
  "witnesses": [],
  "dynamic_properties": {
    "maintenance_time_interval": 300000
  }
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	g, err := loadGenesisFile(path)
	if err != nil {
		t.Fatalf("loadGenesisFile: %v", err)
	}
	if got := g.DynamicProperties["next_maintenance_time"]; got != 1_700_000_000_000 {
		t.Fatalf("next_maintenance_time = %d, want 1700000000000", got)
	}
	if !bytes.Equal(g.ParentHashBytes, []byte{0x00}) {
		t.Fatalf("ParentHashBytes = %x, want 00", g.ParentHashBytes)
	}
	block, err := core.GenesisWireBlock(g)
	if err != nil {
		t.Fatalf("GenesisWireBlock: %v", err)
	}
	if got := block.Proto().GetBlockHeader().GetRawData().GetParentHash(); !bytes.Equal(got, []byte{0x00}) {
		t.Fatalf("genesis header ParentHash = %x, want 00", got)
	}
}

// TestWave3_ProducerTuningFlagsAndStandaloneKeysFile verifies P0-F3, P1-12,
// and P1-13 CLI flags, GTRON_WITNESS_KEY env var, and standalone
// --witness.keys-file support.
func TestWave3_ProducerTuningFlagsAndStandaloneKeysFile(t *testing.T) {
	runFlags := func(t *testing.T, args []string, fn func(ctx *cli.Context) error) error {
		t.Helper()
		testApp := &cli.App{
			Name: "gtron-test",
			Flags: []cli.Flag{
				devFlag,
				witnessKeyFlag,
				witnessKeysFileFlag,
				blockNeedSyncCheckFlag,
				witnessMinParticipationRateFlag,
				witnessProduceTimeoutPercentFlag,
				backupLocalIPFlag,
			},
			Action: fn,
		}
		return testApp.Run(append([]string{"gtron-test"}, args...))
	}

	t.Run("non-dev defaults", func(t *testing.T) {
		var got producerTuning
		if err := runFlags(t, nil, func(ctx *cli.Context) error {
			var err error
			got, err = resolveProducerTuning(ctx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if !got.NeedSyncCheck || got.MinParticipationRate != params.MinParticipationRate || got.ProduceTimeoutPercent != params.BlockProduceTimeoutPercent {
			t.Fatalf("unexpected non-dev defaults: %+v", got)
		}
	})

	t.Run("explicit private-cluster overrides", func(t *testing.T) {
		var got producerTuning
		if err := runFlags(t, []string{
			"--block.need-sync-check=false",
			"--witness.min-participation-rate=0",
			"--witness.produce-timeout-percent=75",
		}, func(ctx *cli.Context) error {
			var err error
			got, err = resolveProducerTuning(ctx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if got.NeedSyncCheck || got.MinParticipationRate != 0 || got.ProduceTimeoutPercent != 75 {
			t.Fatalf("unexpected overrides: %+v", got)
		}
	})

	t.Run("dev defaults and explicit override", func(t *testing.T) {
		var got producerTuning
		if err := runFlags(t, []string{"--dev"}, func(ctx *cli.Context) error {
			var err error
			got, err = resolveProducerTuning(ctx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if got.NeedSyncCheck || got.MinParticipationRate != 0 {
			t.Fatalf("unexpected dev defaults: %+v", got)
		}
		if err := runFlags(t, []string{"--dev", "--block.need-sync-check=true", "--witness.min-participation-rate=20"}, func(ctx *cli.Context) error {
			var err error
			got, err = resolveProducerTuning(ctx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if !got.NeedSyncCheck || got.MinParticipationRate != 20 {
			t.Fatalf("explicit flags should override dev defaults: %+v", got)
		}
	})

	t.Run("out-of-range tuning rejected or clamped", func(t *testing.T) {
		if err := runFlags(t, []string{"--witness.min-participation-rate=101"}, func(ctx *cli.Context) error {
			_, err := resolveProducerTuning(ctx)
			return err
		}); err == nil {
			t.Fatal("expected error for min-participation-rate=101")
		}
		var clampedLow, clampedHigh producerTuning
		if err := runFlags(t, []string{"--witness.produce-timeout-percent=10"}, func(ctx *cli.Context) error {
			var err error
			clampedLow, err = resolveProducerTuning(ctx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if clampedLow.ProduceTimeoutPercent != 30 {
			t.Fatalf("produce-timeout-percent=10 clamped to %d, want 30", clampedLow.ProduceTimeoutPercent)
		}
		if err := runFlags(t, []string{"--witness.produce-timeout-percent=150"}, func(ctx *cli.Context) error {
			var err error
			clampedHigh, err = resolveProducerTuning(ctx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if clampedHigh.ProduceTimeoutPercent != 100 {
			t.Fatalf("produce-timeout-percent=150 clamped to %d, want 100", clampedHigh.ProduceTimeoutPercent)
		}
	})

	t.Run("standalone witness.keys-file and GTRON_WITNESS_KEY env var", func(t *testing.T) {
		k1, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		k2, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		k1Hex := hex.EncodeToString(crypto.PrivateKeyToBytes(k1))
		k2Hex := hex.EncodeToString(crypto.PrivateKeyToBytes(k2))
		keysPath := filepath.Join(t.TempDir(), "sr.keys")
		if err := os.WriteFile(keysPath, []byte("# SR keys\n"+k1Hex+"\n"+k2Hex+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Standalone --witness.keys-file resolves keys[0] without --witness.key.
		t.Setenv("GTRON_WITNESS_KEY", "")
		if err := runFlags(t, []string{"--witness.keys-file", keysPath}, func(ctx *cli.Context) error {
			gotKey, err := parseWitnessKey(ctx)
			if err != nil {
				return err
			}
			if crypto.PubkeyToAddress(&gotKey.PublicKey) != crypto.PubkeyToAddress(&k1.PublicKey) {
				t.Fatalf("standalone keys-file resolved wrong primary address")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		// GTRON_WITNESS_KEY env var with 0x prefix works without --witness.key flag.
		t.Setenv("GTRON_WITNESS_KEY", "0x"+k2Hex)
		if err := runFlags(t, nil, func(ctx *cli.Context) error {
			gotKey, err := parseWitnessKey(ctx)
			if err != nil {
				return err
			}
			if crypto.PubkeyToAddress(&gotKey.PublicKey) != crypto.PubkeyToAddress(&k2.PublicKey) {
				t.Fatalf("GTRON_WITNESS_KEY resolved wrong address")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}
