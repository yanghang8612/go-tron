package core

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

var errGenesisNoConfig = errors.New("genesis has no chain configuration")

// genesisWitnessAddress is the literal byte string java-tron's
// `BlockUtil.newGenesisBlockCapsule` writes into `block_header.raw_data
// .witness_address` for the genesis block. It is the ASCII bytes of the
// famous Tim Berners-Lee quote, *not* a 21-byte TRON address.
//
// Source: chainbase/.../capsule/utils/BlockUtil.java#newGenesisBlockCapsule
// (`blockCapsule.setWitness("A new system must allow ...")`).
var genesisWitnessAddress = []byte("A new system must allow existing systems to be linked together without requiring any central control or coordination")

// genesisOwnerAddress is the literal byte string java-tron's
// `TransactionUtil.newGenesisTransaction` writes into
// `TransferContract.owner_address` for every genesis allocation tx.
//
// It is the ASCII bytes of the 21-character string
// "0x000000000000000000000", *not* a zeroed 21-byte address. Required
// for byte-for-byte parity of the genesis block hash.
//
// Source: chainbase/.../capsule/utils/TransactionUtil.java#newGenesisTransaction
var genesisOwnerAddress = []byte("0x000000000000000000000")

// SetupGenesisBlock writes the genesis block and chain config to the database
// if they don't exist. Returns the chain config and genesis hash.
func SetupGenesisBlock(db ethdb.KeyValueStore, genesis *params.Genesis) (*params.ChainConfig, tcommon.Hash, error) {
	return SetupGenesisBlockWithAncient(db, rawdb.NoopAncient{}, genesis)
}

// SetupGenesisBlockWithAncient is SetupGenesisBlock with an explicit ancient
// reader. Runtime startup uses it so a datadir whose genesis block has already
// been moved into the freezer still validates idempotently on restart.
func SetupGenesisBlockWithAncient(db ethdb.KeyValueStore, ancient rawdb.AncientReader, genesis *params.Genesis) (*params.ChainConfig, tcommon.Hash, error) {
	if genesis == nil {
		return nil, tcommon.Hash{}, errors.New("genesis is nil")
	}
	if genesis.Config == nil {
		return nil, tcommon.Hash{}, errGenesisNoConfig
	}
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(db); err != nil {
		return nil, tcommon.Hash{}, err
	} else if pending {
		return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
	}
	if pending, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil {
		return nil, tcommon.Hash{}, err
	} else if pending {
		return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
	}
	if ancient == nil {
		ancient = rawdb.NoopAncient{}
	}

	// Check if genesis already exists. Runtime startup may find it in
	// ancient after the freezer has run, so use the supplied ChainDB view.
	// SetupGenesisBlock intentionally takes `ethdb.KeyValueStore` rather
	// than `*rawdb.ChainDB` because it runs before NewBlockChain
	// constructs bc.chaindb; the local wrap is the cleanest bridge.
	storedBlock, stored, err := rawdb.ReadBlockStrict(rawdb.NewChainDB(db, ancient), 0)
	if err != nil {
		return nil, tcommon.Hash{}, fmt.Errorf("read existing genesis block: %w", err)
	}
	if stored {
		storedHash := storedBlock.Hash()

		expectedBlock, err := genesisWireBlock(genesis)
		if err != nil {
			return nil, tcommon.Hash{}, err
		}
		if pending, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil {
			return nil, tcommon.Hash{}, err
		} else if pending {
			return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
		}
		if _, present, err := rawdb.ReadStateCommitmentHead(db); err != nil {
			return nil, tcommon.Hash{}, err
		} else if !present {
			return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
		}

		if storedHash != expectedBlock.Hash() {
			return genesis.Config, storedHash, errors.New("genesis hash mismatch: database contains incompatible genesis")
		}
		return genesis.Config, storedHash, nil
	}

	if _, present, err := rawdb.ReadStateCommitmentHead(db); err != nil {
		return nil, tcommon.Hash{}, err
	} else if present {
		return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
	}
	if _, present, err := rawdb.ReadLatestDomainCommitmentRoot(db); err != nil {
		return nil, tcommon.Hash{}, err
	} else if present {
		return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
	}
	if _, present, err := rawdb.ReadHeadBlockHashStrict(db); err != nil {
		return nil, tcommon.Hash{}, err
	} else if present {
		return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
	}
	if err := rawdb.CheckEmptyStateCommitmentSources(db); err != nil {
		return nil, tcommon.Hash{}, err
	}
	// Construct off-store; publish source, full HEAD and identity in one batch.
	scratch := rawdb.NewMemoryDatabase()
	defer scratch.Close()
	sdb := state.NewDatabase(rawdb.WrapKeyValueStore(scratch))
	block, stateRoot, dp, err := genesisBlockAndStateRoot(genesis, sdb)
	if err != nil {
		return nil, tcommon.Hash{}, err
	}

	if err := writeGenesisMaterializedState(scratch, genesis, block, stateRoot, dp); err != nil {
		return nil, tcommon.Hash{}, err
	}

	head, present, err := rawdb.ReadStateCommitmentHead(scratch)
	if err != nil {
		return nil, tcommon.Hash{}, err
	}
	if !present {
		return nil, tcommon.Hash{}, rawdb.ErrStateCommitmentHead
	}
	head.BlockHash = block.Hash()
	head.ParentHash = block.ParentHash()
	if err = rawdb.WriteStateCommitmentHead(scratch, head); err != nil {
		return nil, tcommon.Hash{}, err
	}
	if err = rawdb.WriteCanonicalStageProgressWithHash(scratch, 0, block.Hash()); err != nil {
		return nil, tcommon.Hash{}, err
	}
	batch := db.NewBatch()
	defer batch.Close()
	it := scratch.NewIterator(nil, nil)
	for it.Next() {
		if err = batch.Put(it.Key(), it.Value()); err != nil {
			it.Release()
			return nil, tcommon.Hash{}, err
		}
	}
	err = it.Error()
	it.Release()
	if err != nil {
		return nil, tcommon.Hash{}, err
	}
	if err = batch.Write(); err != nil {
		return nil, tcommon.Hash{}, err
	}
	return genesis.Config, block.Hash(), nil
}

func writeGenesisMaterializedState(db ethdb.KeyValueStore, genesis *params.Genesis, block *types.Block, stateRoot tcommon.Hash, dp *state.DynamicProperties) error {
	head, present, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return err
	}
	if !present || head.Root != stateRoot {
		return rawdb.ErrStateCommitmentHead
	}
	head.BlockNum = 0
	head.TxNum = 0
	head.BlockHash = block.Hash()
	head.ParentHash = block.ParentHash()
	if err = rawdb.WriteStateCommitmentHead(db, head); err != nil {
		return err
	}
	payload, err := json.Marshal(genesis)
	if err != nil {
		return err
	}
	if err = rawdb.WriteStateGenesisRecipe(db, block.Hash(), payload); err != nil {
		return err
	}
	if err := rawdb.WriteGenesisBlackholeAddress(db, genesis.BlackholeAddress()); err != nil {
		return fmt.Errorf("write genesis blackhole address: %w", err)
	}

	if err := rawdb.WriteBlock(db, block); err != nil {
		return fmt.Errorf("write genesis block: %w", err)
	}
	rawdb.WriteHeadBlockHash(db, block.Hash())
	// Persist post-genesis state root separately. The genesis block header
	// itself omits account_state_root for java-tron parity, so block #1's
	// applyBlock falls back to this when current.Number()==0.
	rawdb.WriteGenesisStateRoot(db, stateRoot)
	// Seed the TAPOS recent-block ring with genesis so txs in block #1 that
	// reference the genesis hash (the only legal target for the first tx wave)
	// pass validation. java-tron Manager.initGenesis writes this slot alongside
	// the genesis block itself.
	if err := rawdb.WriteTaposRef(db, 0, block.Hash()); err != nil {
		return fmt.Errorf("write genesis tapos ref: %w", err)
	}
	// The account name index for named genesis accounts is rooted into the
	// genesis state root by genesisBlockAndStateRoot; no flat `ani-` write here.

	// Dynamic properties are already rooted into the genesis state root by
	// genesisBlockAndStateRoot. Keep only the derived/runtime flat dp- keys for
	// startup tools that do not have a state root in hand.
	if dp != nil {
		dp.SetLatestBlockHeaderNumber(0)
		dp.SetLatestBlockHeaderTimestamp(genesis.Timestamp)
		dp.SetLatestBlockHeaderHash(block.Hash())
		dp.Flush(db)
	}

	initialWitnesses := make([]rawdb.GenesisWitness, 0, len(genesis.Witnesses))
	for _, gw := range genesis.Witnesses {
		w := types.NewWitness(gw.Address, gw.URL)
		w.SetVoteCount(gw.VoteCount)
		// java-tron Manager.initWitness flips is_jobs=true on every genesis
		// witness; the maintenance-cycle rotation maintains it thereafter.
		w.SetIsJobs(true)
		initialWitnesses = append(initialWitnesses, rawdb.GenesisWitness{
			Address:   gw.Address,
			VoteCount: gw.VoteCount,
		})
	}
	rawdb.WriteGenesisWitnesses(db, initialWitnesses)
	return nil
}

// GenesisToBlock builds the genesis block from the Genesis config.
//
// The block layout matches java-tron's `BlockUtil.newGenesisBlockCapsule`
// byte-for-byte so that gtron's genesis hash equals java-tron's for the
// same `genesis.block` config:
//
//   - One TransferContract transaction per `g.Accounts` entry, in slice
//     order. The TransferContract sets `owner_address` to the literal
//     bytes "0x000000000000000000000" (java-tron quirk; not a zeroed
//     address) and `to_address` to the account's TRON address.
//   - `tx_trie_root` is the binary Merkle root of `SHA256(tx.proto bytes)`
//     leaves (see `core/types.MerkleRoot`).
//   - `witness_address` is the famous-quote ASCII bytes, not an address.
//   - `account_state_root`, `witness_signature`, and `version` are left
//     unset (java-tron does not set them for genesis).
//   - In-memory account state is still committed so that block #1 onwards
//     has account balances available, but the resulting state root is
//     deliberately NOT placed on the genesis block header. Use
//     `genesisBlockAndStateRoot` (or `rawdb.ReadGenesisStateRoot` after
//     `SetupGenesisBlock`) when the post-genesis state root is needed.
func GenesisToBlock(g *params.Genesis, db *state.Database) (*types.Block, error) {
	block, _, _, err := genesisBlockAndStateRoot(g, db)
	return block, err
}

func genesisBlockAndStateRoot(g *params.Genesis, db *state.Database) (*types.Block, tcommon.Hash, *state.DynamicProperties, error) {
	statedb, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), db)
	if err != nil {
		return nil, tcommon.Hash{}, nil, err
	}

	if err := validateGenesisAccounts(g); err != nil {
		return nil, tcommon.Hash{}, nil, err
	}
	if setter, ok := any(statedb).(interface{ SetBlackholeAddress(tcommon.Address) }); ok {
		setter.SetBlackholeAddress(g.BlackholeAddress())
	}

	// Populate accounts (so block #1 onwards finds them) and build genesis txs.
	// Named genesis accounts (Zion/Sun/Blackhole) are collected here and seeded
	// into the rooted name index below, once the system account exists.
	txs := make([]*corepb.Transaction, 0, len(g.Accounts))
	type namedGenesisAccount struct {
		name  []byte
		owner tcommon.Address
	}
	namedAccounts := make([]namedGenesisAccount, 0, len(g.Accounts))
	for _, ga := range g.Accounts {
		obj := statedb.GetOrCreateAccount(ga.Address)
		if ga.AccountName != "" {
			obj.Account().SetAccountName(ga.AccountName)
			namedAccounts = append(namedAccounts, namedGenesisAccount{name: []byte(ga.AccountName), owner: ga.Address})
		}
		if ga.AccountName == "Blackhole" {
			// java-tron Manager.resetBlackholeAccountPermission runs during
			// startup and installs an Owner permission whose key is the chain's
			// zero address (not the Blackhole account itself). Apply the same
			// one-time migration while materializing genesis so Nile's distinct
			// Blackhole address is handled without a mainnet constant.
			zeroAddress := tcommon.Address{0x41}
			statedb.SetPermissions(ga.Address, types.MakeDefaultOwnerPermission(zeroAddress), nil, nil)
		}
		if ga.Balance != 0 {
			obj.Account().SetBalance(ga.Balance)
		}
		tx, err := buildGenesisTransferTx(ga.Address, ga.Balance)
		if err != nil {
			return nil, tcommon.Hash{}, nil, fmt.Errorf("genesis tx for %s: %w", ga.Address.Hex(), err)
		}
		txs = append(txs, tx)
	}

	// Mirror java-tron `Manager.initWitness`: every genesis witness gets an
	// Account record (created with type=AssetIssue/balance=0 if absent) and
	// `is_witness=true` flipped on that account. Without the account,
	// statedb.AddAllowance silently no-ops on GR addresses
	// (statedb.go: `if obj == nil { return }`), killing payBlockReward and
	// distributeLegacyStandby for every GR witness. The account-state-root
	// is not on the genesis header (java-tron parity), so this does not
	// move the genesis block hash; it only changes the persisted post-
	// genesis state root, which is the correct starting state for block #1.
	witnessIndex := make([]tcommon.Address, 0, len(g.Witnesses))
	witnessVotes := make([]dpos.WitnessVote, 0, len(g.Witnesses))
	for _, gw := range g.Witnesses {
		if !statedb.AccountExists(gw.Address) {
			statedb.CreateAccount(gw.Address, corepb.AccountType_AssetIssue)
		}
		statedb.SetIsWitness(gw.Address, true)
		w := types.NewWitness(gw.Address, gw.URL)
		w.SetVoteCount(gw.VoteCount)
		w.SetIsJobs(true)
		if err := statedb.SetWitnessCapsule(w); err != nil {
			return nil, tcommon.Hash{}, nil, fmt.Errorf("seed genesis witness capsule: %w", err)
		}
		witnessIndex = append(witnessIndex, gw.Address)
		witnessVotes = append(witnessVotes, dpos.WitnessVote{Address: gw.Address, Votes: gw.VoteCount})
	}

	// Reserved system account: owner of chain-global rooted state (dynamic
	// properties, witness schedule, etc. in later phases). Created here so it
	// exists to own KV; it carries no balance and is never a user address.
	statedb.GetOrCreateAccount(tcommon.SystemAccountAddress)

	// Build the rooted dynamic properties (governance/economic params) and
	// stage them into the system account's KV BEFORE Commit, so they enter the
	// genesis state root. The 4 derived head-pointer keys stay outside the
	// state root and are flushed to flat dp- by the caller after the genesis
	// block hash is known. Mirrors java-tron Manager.initGenesis ordering.
	dp := state.NewDynamicProperties()
	for k, v := range g.DynamicProperties {
		dp.Set(k, v)
	}
	if energyFee, ok := g.DynamicProperties["energy_fee"]; ok {
		dp.SetEnergyPriceHistory(fmt.Sprintf("0:%d", energyFee))
	}
	// Mirror java-tron DynamicPropertiesStore constructor derivations for
	// committee-configured genesis parameters when not explicitly overridden.
	// Mainnet/Nile default genesis maps omit these keys so their genesis
	// state roots remain unchanged.
	if _, ok := g.DynamicProperties["total_energy_limit"]; ok {
		if _, set := g.DynamicProperties["total_energy_current_limit"]; !set {
			dp.SetTotalEnergyCurrentLimit(dp.TotalEnergyLimit())
		}
		if _, set := g.DynamicProperties["total_energy_target_limit"]; !set {
			dp.SetTotalEnergyTargetLimit(dp.TotalEnergyLimit() / 14400)
		}
	}
	if _, set := g.DynamicProperties["new_reward_algorithm_effective_cycle"]; !set {
		if dp.AllowTvmVote() || dp.AllowNewReward() || g.DynamicProperties["allow_new_reward_algorithm"] == 1 {
			dp.SetNewRewardAlgorithmEffectiveCycle(dp.CurrentCycleNumber())
		}
	}
	if memoFee, ok := g.DynamicProperties["memo_fee"]; ok {
		dp.SetMemoFeeHistory(fmt.Sprintf("0:%d", memoFee))
	}
	// Config-level Constantinople activation immediately makes ClearABI
	// available in account permission operations.
	if dp.AllowTvmConstantinople() {
		dp.AddSystemContractAndSetPermission(int(corepb.Transaction_Contract_ClearABIContract))
	}
	// When next_maintenance_time isn't explicitly seeded:
	// - For custom/private chains with T0 > 0, mirror java-tron's
	//   DynamicPropertiesStore constructor (`saveNextMaintenanceTime(T0)`)
	//   so Block #1 triggers maintenance and sets state_flag=1 identically
	//   to java-tron (preventing a deterministic Block #2 slot fork).
	// - For Mainnet/Nile (T0 == 0), Block #1 timestamp (~1.5e12) is far past
	//   the first interval so seeding `interval` yields identical Block #1
	//   maintenance transitions while preserving the Mainnet/Nile genesis
	//   state root and T0==0 maintenance tests.
	if _, explicit := g.DynamicProperties["next_maintenance_time"]; !explicit {
		if g.Timestamp > 0 {
			dp.SetNextMaintenanceTime(g.Timestamp)
		} else {
			dp.SetNextMaintenanceTime(dp.MaintenanceTimeInterval())
		}
	}
	if err := dp.FlushRooted(statedb); err != nil {
		return nil, tcommon.Hash{}, nil, fmt.Errorf("flush rooted genesis dynamic properties: %w", err)
	}

	// Seed the global witness schedule into the system account's KV so the
	// witness index and the initial active witness list live in the genesis
	// state root (and rewind with it). Mirrors java-tron Manager.initWitness +
	// WitnessScheduleStore init: the active set is selected from the genesis
	// witnesses' configured vote counts in memory, while witness capsules were
	// already staged into each witness account's KV domain above and mirrored
	// flat for legacy reads.
	if len(witnessIndex) > 0 {
		if err := statedb.WriteWitnessIndex(witnessIndex); err != nil {
			return nil, tcommon.Hash{}, nil, fmt.Errorf("seed genesis witness index: %w", err)
		}
		active := dpos.SelectActiveWitnessesWithOptimization(witnessVotes, dp.ConsensusLogicOptimization())
		if err := statedb.WriteActiveWitnesses(active); err != nil {
			return nil, tcommon.Hash{}, nil, fmt.Errorf("seed genesis active witnesses: %w", err)
		}
	}

	// Seed the rooted account name index for named genesis accounts
	// (Zion/Sun/Blackhole) into the system account's KV BEFORE Commit, so the
	// name->owner reverse lookup lives in the genesis state root and rewinds with
	// it. Mirrors java-tron Manager.initAccount writing AccountIndexStore at
	// genesis. The account-id index has no genesis seed (no genesis account sets
	// an account_id). Previously written flat (`ani-`) post-Commit.
	for _, na := range namedAccounts {
		if err := statedb.WriteAccountNameIndex(na.name, na.owner); err != nil {
			return nil, tcommon.Hash{}, nil, fmt.Errorf("seed genesis account name index: %w", err)
		}
	}

	// Persist account state. The returned root does NOT go on the block
	// header (java-tron parity), but it is needed by block #1's applyBlock
	// to open the StateDB on the correct trie. Caller persists via
	// `rawdb.WriteGenesisStateRoot`.
	stateRoot, err := statedb.Commit()
	if err != nil {
		return nil, tcommon.Hash{}, nil, err
	}

	block, err := genesisWireBlockFromTransactions(g, txs)
	return block, stateRoot, dp, err
}

// Each genesis transfer must correspond to exactly one initial balance.
func validateGenesisAccounts(g *params.Genesis) error {
	seen := make(map[tcommon.Address]struct{}, len(g.Accounts))
	for _, account := range g.Accounts {
		if _, ok := seen[account.Address]; ok {
			return fmt.Errorf("duplicate genesis account address %s", account.Address.Hex())
		}
		seen[account.Address] = struct{}{}
	}
	return nil
}

// GenesisWireBlock creates only consensus wire bytes; it performs no state I/O.
func GenesisWireBlock(g *params.Genesis) (*types.Block, error) { return genesisWireBlock(g) }

func genesisWireBlock(g *params.Genesis) (*types.Block, error) {
	if err := validateGenesisAccounts(g); err != nil {
		return nil, err
	}
	txs := make([]*corepb.Transaction, 0, len(g.Accounts))
	for _, ga := range g.Accounts {
		tx, err := buildGenesisTransferTx(ga.Address, ga.Balance)
		if err != nil {
			return nil, err
		}
		txs = append(txs, tx)
	}
	return genesisWireBlockFromTransactions(g, txs)
}
func genesisWireBlockFromTransactions(g *params.Genesis, txs []*corepb.Transaction) (*types.Block, error) {
	// Compute tx_trie_root: SHA256 over each tx's full proto bytes, fed
	// into the java-tron Merkle algorithm.
	leaves := make([]tcommon.Hash, len(txs))
	for i, tx := range txs {
		data, err := proto.Marshal(tx)
		if err != nil {
			return nil, fmt.Errorf("marshal genesis tx %d: %w", i, err)
		}
		leaves[i] = tcommon.Hash(sha256Sum(data))
	}
	txTrieRoot := types.MerkleRoot(leaves)

	parentHashBytes := g.ParentHash.Bytes()
	if len(g.ParentHashBytes) > 0 {
		parentHashBytes = g.ParentHashBytes
	}
	header := &corepb.BlockHeaderRaw{
		Number:         0,
		Timestamp:      g.Timestamp,
		ParentHash:     parentHashBytes,
		TxTrieRoot:     txTrieRootBytes(txTrieRoot, len(txs)),
		WitnessAddress: genesisWitnessAddress,
	}

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: header},
		Transactions: txs,
	})

	return block, nil
}

func buildGenesisTransferTx(toAddr tcommon.Address, amount int64) (*corepb.Transaction, error) {
	tc := &contractpb.TransferContract{
		Amount:       amount,
		OwnerAddress: genesisOwnerAddress,
		ToAddress:    toAddr.Bytes(),
	}
	param, err := anypb.New(tc)
	if err != nil {
		return nil, fmt.Errorf("pack TransferContract: %w", err)
	}
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				},
			},
		},
	}, nil
}

// BlockCapsule.setMerkleRoot writes Sha256Hash.ZERO_HASH for an empty block.
func txTrieRootBytes(root tcommon.Hash, _ int) []byte {
	return root.Bytes()
}

func sha256Sum(b []byte) [32]byte {
	return sha256.Sum256(b)
}
