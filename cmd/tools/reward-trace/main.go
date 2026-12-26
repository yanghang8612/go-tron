// reward-trace dumps the per-cycle voter-reward store (cycleReward, cycleVote,
// witnessVI) for a set of witnesses, plus a voter's per-cycle account-vote
// snapshots, and replays ComputeVoterReward over explicit cycle ranges. It is a
// one-shot diagnostic for "why did this voter's withdraw_amount diverge from
// java-tron by N SUN?".
//
// The reward store (cycleReward / cycleVote / witnessVI) is append-only — each
// cycle's value is written once at maintenance and never overwritten — so the
// values for historical cycles are still readable from the HEAD state. The
// voter's account-vote snapshots (WriteCycleAccountVote at each settlement)
// reconstruct the settlement-period boundaries and the vote config per period
// WITHOUT needing historical flat state.
//
// First user: Nile block 21,210,788 stall — owner TMChEDeYhvxY3sAqjYRYpPviHA5mwUDVze
// withdrew 27 SUN less than java at the WithdrawBalance in block 19,800,778,
// across a transient 1→2→1-witness vote change (w2 413b173c…eeb63202 voted 10k
// only in [19,773,986, 19,792,240]).
//
// Usage:
//
//	reward-trace --datadir=/path/to/gtron \
//	  --witnesses=417e1cbcf4e01ab995bf554e80ff553c690721c5cb,413b173c6048a84b0bd1f2ef13a0bcb7b4eeb63202 \
//	  --owner=417b365a8f5656136efbb12680d91244835ce64315 \
//	  --from-cycle=96240 --to-cycle=96360 \
//	  --replay=96320:96352:120000:10000   (begin:end:w1count:w2count, repeatable via comma)
package main

import (
	"encoding/hex"
	"flag"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/common/log"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/reward"
	"github.com/tronprotocol/go-tron/core/state"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

func mustAddr(h string) tcommon.Address {
	b, err := hex.DecodeString(h)
	if err != nil || len(b) != 21 {
		log.Crit("bad 41-hex address", "addr", h, "err", err)
	}
	return tcommon.BytesToAddress(b)
}

func main() {
	log.SetupCLI()
	datadir := flag.String("datadir", "/tmp/gtron-nile", "gtron datadir (contains gtron/chaindata)")
	witnessesCSV := flag.String("witnesses", "", "comma-separated 41-hex witness addresses to dump")
	ownerHex := flag.String("owner", "", "41-hex voter address to dump snapshots/replay for")
	fromCycle := flag.Int64("from-cycle", 96000, "first cycle to dump (inclusive)")
	toCycle := flag.Int64("to-cycle", 96600, "last cycle to dump (inclusive)")
	replaySpec := flag.String("replay", "", "comma list of begin:end:w1count:w2count ranges to replay ComputeVoterReward over")
	analyzeCycle := flag.Int64("analyze-cycle", -1, "dump ALL witnesses' cycleVote/cycleReward/cycleBrokerage for this cycle and flag per-vote-rate outliers (consistency check, no java needed)")
	dumpVotes := flag.String("dump-votes", "", "comma-separated cycles: dump EVERY witness's cycleVote sorted (vote DESC, hexaddr DESC) — diff-friendly vs the java DelegationStore reference dump")
	blockTs := flag.String("block-ts", "", "comma block numbers: print each block's timestamp (no state) + head cycle/interval/nextMaint")
	cycleBlock := flag.String("cycle-block", "", "cycle number: print the [start,end) block range of that cycle, derived from head nextMaint/interval via in-block timestamps (no state)")
	scanCycle := flag.String("scan-cycle", "", "C:witnesshex — dump EVERY VoteWitness (owner+full vote list, flag if it lists the witness) and Unfreeze tx in cycle C's blocks; votes cast in cycle C are folded into cycleVote[C+1]")
	witnessVoters := flag.String("witness-voters", "", "witnesshex — enumerate ALL head accounts that vote for the witness (addr, count, isContract); a contract voter necessarily voted via the TVM VOTEWITNESS opcode")
	accountVotes := flag.String("account-votes", "", "hexaddr — print this account's head vote list (validates that account vote reads work at all in this tool)")
	tallyAudit := flag.Bool("tally-audit", false, "audit the invariant 'witness vote tally == sum of its voters' votes' across ALL witnesses at head; lists every witness where they differ")
	withdrawPrestateBlock := flag.Uint64("withdraw-prestate-block", 0, "export historical reward inputs at end of this parent block (requires --owner, --withdraw-txid, --export-output, --expect-balance)")
	withdrawTxID := flag.String("withdraw-txid", "", "expected WithdrawBalance transaction ID in --withdraw-prestate-block+1")
	exportOutput := flag.String("export-output", "", "JSON output path for --withdraw-prestate-block")
	expectBalance := flag.Int64("expect-balance", -1, "required historical owner balance assertion for --withdraw-prestate-block")
	exportTimeout := flag.Duration("export-timeout", 15*time.Minute, "historical export timeout (maximum 15m)")
	flag.Parse()

	var witnesses []tcommon.Address
	for _, h := range strings.Split(*witnessesCSV, ",") {
		h = strings.TrimSpace(h)
		if h != "" {
			witnesses = append(witnesses, mustAddr(h))
		}
	}
	if len(witnesses) == 0 && *analyzeCycle < 0 && *dumpVotes == "" && *blockTs == "" && *cycleBlock == "" && *scanCycle == "" && *witnessVoters == "" && *accountVotes == "" && !*tallyAudit && *withdrawPrestateBlock == 0 {
		log.Crit("--witnesses is required (or use --analyze-cycle / --dump-votes / --block-ts / --cycle-block / --scan-cycle / --witness-voters / --account-votes / --tally-audit)")
	}

	dbPath := filepath.Join(*datadir, "gtron", "chaindata")
	if _, err := os.Stat(dbPath); err != nil {
		log.Crit("datadir not accessible", "path", dbPath, "err", err)
	}
	// All storage handles are opened read-only. Operational use of the historical
	// export mode still stops gtron first: snapshot manifests and referenced files
	// can otherwise change between separate cold reads.
	hotPebble, err := pebbledb.New(dbPath, 256, 500, "", true, pebbledb.DefaultOptions())
	if err != nil {
		log.Crit("open pebble (read-only)", "err", err)
	}
	var db ethdb.KeyValueStore = hotPebble
	histPath := filepath.Join(*datadir, "gtron", "history")
	if info, statErr := os.Stat(histPath); statErr == nil && info.IsDir() {
		histPebble, hErr := rawdb.NewDirectHistoryPebbleDB(histPath, 128, 256, true)
		if hErr != nil {
			_ = hotPebble.Close()
			log.Crit("open history pebble (read-only)", "path", histPath, "err", hErr)
		}
		db = rawdb.NewDirectHistoryStore(hotPebble, histPebble)
	}
	defer db.Close()
	var ancient rawdb.AncientReader = rawdb.NoopAncient{}
	ancientPath := filepath.Join(*datadir, "gtron", "ancient")
	if info, err := os.Stat(ancientPath); err == nil && info.IsDir() {
		fz, err := rawdbfreezer.NewFreezer(ancientPath, "", true, rawdbfreezer.FreezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			log.Crit("open ancient", "path", ancientPath, "err", err)
		}
		defer fz.Close()
		ancient = rawdb.NewFreezerReader(fz)
	}
	snapshotPath := filepath.Join(*datadir, "gtron", "state-snapshots")
	var snapshotManager *statesnapshots.Manager
	if *withdrawPrestateBlock != 0 {
		// The exporter must not mutate the production verification-cache directory.
		// An empty cache dir is the cache's documented memory-only mode.
		snapshotManager, err = statesnapshots.OpenManagerWithChainVerificationCache(
			snapshotPath, statesnapshots.NewChainFreezerVerificationCache(""))
	} else {
		snapshotManager, err = statesnapshots.OpenManager(snapshotPath)
	}
	if err != nil {
		log.Crit("open state snapshots", "path", snapshotPath, "err", err)
	}
	defer func() { _ = snapshotManager.Close() }()
	ancient = rawdb.NewFallbackAncientReader(ancient, snapshotManager)
	chaindb := rawdb.NewChainDB(db, ancient)
	attachRewardTraceColdReaders(chaindb, snapshotManager)

	headHash, hasHead, err := rawdb.ReadHeadBlockHashStrict(db)
	if err != nil {
		log.Crit("read head block hash", "path", dbPath, "err", err)
	}
	if !hasHead || headHash == (tcommon.Hash{}) {
		log.Crit("no head block", "path", dbPath)
	}
	headRoot, ok, err := readRewardTraceBlockStateRoot(chaindb, headHash)
	if err != nil {
		log.Crit("read head state root", "hash", fmt.Sprintf("%x", headHash[:]), "err", err)
	}
	if !ok {
		headRoot, ok, err = rawdb.ReadGenesisStateRootStrict(db)
		if err != nil {
			log.Crit("read genesis state root", "err", err)
		}
		if !ok || headRoot == (tcommon.Hash{}) {
			log.Crit("head block has no state root and genesis state root is missing", "hash", fmt.Sprintf("%x", headHash[:]))
		}
	}
	stateDB := state.NewDatabase(rawdb.WrapKeyValueStore(db))
	statedb, err := state.New(headRoot, stateDB)
	if err != nil {
		log.Crit("open statedb", "root", fmt.Sprintf("%x", headRoot[:]), "err", err)
	}
	dp := state.LoadDynamicProperties(db, statedb)
	var headNumber uint64
	if hn, ok, err := readRewardTraceBlockNumber(chaindb, headHash); err != nil {
		log.Crit("read head block number", "hash", fmt.Sprintf("%x", headHash[:]), "err", err)
	} else if ok {
		headNumber = hn
		fmt.Printf("head block=%d currentCycle=%d newRewardAlgoEffectiveCycle=%d allowOldRewardOpt=%v changeDelegation=%v\n",
			hn, dp.CurrentCycleNumber(), dp.NewRewardAlgorithmEffectiveCycle(), dp.AllowOldRewardOpt(), dp.ChangeDelegation())
	} else {
		log.Crit("head block number missing", "hash", fmt.Sprintf("%x", headHash[:]))
	}

	if *withdrawPrestateBlock != 0 {
		if *ownerHex == "" || *withdrawTxID == "" || *exportOutput == "" || *expectBalance < 0 {
			log.Crit("historical withdraw export requires --owner, --withdraw-txid, --export-output, and --expect-balance")
		}
		if err := exportHistoricalWithdrawInputs(historicalWithdrawExportOptions{
			DB:              db,
			ChainDB:         chaindb,
			ColdHistory:     snapshotManager,
			LiveState:       statedb,
			DataDir:         *datadir,
			SnapshotDir:     snapshotPath,
			HeadNumber:      headNumber,
			Owner:           mustAddr(*ownerHex),
			PrestateBlock:   *withdrawPrestateBlock,
			WithdrawTxID:    *withdrawTxID,
			ExpectedBalance: *expectBalance,
			OutputPath:      *exportOutput,
			Timeout:         *exportTimeout,
			MaxCycles:       historicalWithdrawMaxCycles,
			MaxKeys:         historicalWithdrawMaxKeys,
			MaxOutputBytes:  historicalWithdrawMaxOutputBytes,
		}); err != nil {
			log.Crit("export historical withdraw inputs", "err", err)
		}
		fmt.Printf("historical withdraw reward inputs written to %s\n", *exportOutput)
		return
	}

	dec := reward.DecimalOfViReward

	// ---- analyze-cycle: dump ALL witnesses for one cycle (consistency check) ----
	if *analyzeCycle >= 0 {
		c := *analyzeCycle
		type wrow struct {
			hx     string
			vote   int64
			reward int64
			brok   int
		}
		addrs := statedb.ReadWitnessIndex()
		rows := make([]wrow, 0, len(addrs))
		for _, a := range addrs {
			rows = append(rows, wrow{
				hx:     fmt.Sprintf("%x", a.Bytes()),
				vote:   statedb.ReadCycleVote(c, a.Bytes()),
				reward: statedb.ReadCycleReward(c, a.Bytes()),
				brok:   statedb.ReadCycleBrokerage(c, a.Bytes()),
			})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].vote > rows[j].vote })
		var voteSum int64
		top := len(rows)
		if top > 127 {
			top = 127
		}
		for i := 0; i < top; i++ {
			if rows[i].vote >= 1 {
				voteSum += rows[i].vote
			}
		}
		w127 := dp.Witness127PayPerBlock()
		wpb := dp.WitnessPayPerBlock()
		fmt.Printf("=== analyze cycle %d ===\n", c)
		fmt.Printf("witnessCount=%d  top127VoteSum=%d  Witness127PayPerBlock=%d  WitnessPayPerBlock=%d\n",
			len(rows), voteSum, w127, wpb)
		if voteSum > 0 {
			fmt.Printf("eachVotePay = %d/%d = %.12f\n", w127, voteSum, float64(w127)/float64(voteSum))
		}
		// rate metric: reward/(vote*(100-brok)) ~ blocks*eachVotePay/100 (CONSTANT for pure standby;
		// higher for active SRs that also earn block reward). w2 should sit in the standby cluster.
		fmt.Printf("%-4s %-44s %14s %16s %5s %22s %16s\n",
			"rank", "witness", "cycleVote", "cycleReward", "brok", "reward/(vote*(100-brok))", "perBlockPay(floor)")
		for i, r := range rows {
			mark := ""
			if strings.HasSuffix(r.hx, "0721c5cb") {
				mark = "  <<< w1"
			}
			if strings.HasSuffix(r.hx, "eeb63202") {
				mark = "  <<< w2"
			}
			rate := 0.0
			if d := r.vote * int64(100-r.brok); d != 0 {
				rate = float64(r.reward) / float64(d)
			}
			perBlock := int64(0)
			if voteSum > 0 {
				perBlock = int64(float64(r.vote) * (float64(w127) / float64(voteSum)))
			}
			if i < 135 || mark != "" {
				fmt.Printf("%-4d %-44s %14d %16d %5d %22.12f %16d%s\n",
					i+1, r.hx, r.vote, r.reward, r.brok, rate, perBlock, mark)
			}
		}
		return
	}

	// ---- dump-votes: every witness's cycleVote for given cycles (diff-friendly) ----
	// Output matches the java DelegationStore reference dump line-for-line:
	//   "<rank> <hexaddr> <vote>[ [TOP]]" then "voteSum(top127)=N nWitness=M".
	// Sort is (vote DESC, hexaddr DESC); voteSum sums the top-127 with vote>=1,
	// exactly like java WitnessStore.getWitnessStandby + MortgageService voteSum.
	if *dumpVotes != "" {
		for _, cs := range strings.Split(*dumpVotes, ",") {
			cs = strings.TrimSpace(cs)
			if cs == "" {
				continue
			}
			var c int64
			if _, err := fmt.Sscanf(cs, "%d", &c); err != nil {
				fmt.Printf("bad cycle %q: %v\n", cs, err)
				continue
			}
			type wv struct {
				hx string
				v  int64
			}
			addrs := statedb.ReadWitnessIndex()
			arr := make([]wv, 0, len(addrs))
			for _, a := range addrs {
				arr = append(arr, wv{fmt.Sprintf("%x", a.Bytes()), statedb.ReadCycleVote(c, a.Bytes())})
			}
			sort.Slice(arr, func(i, j int) bool {
				if arr[i].v != arr[j].v {
					return arr[i].v > arr[j].v
				}
				return arr[i].hx > arr[j].hx
			})
			fmt.Printf("=== dump-votes cycle %d ===\n", c)
			var voteSum int64
			for i, e := range arr {
				inTop := i < 127 && e.v >= 1
				tag := ""
				if inTop {
					voteSum += e.v
					tag = " [TOP]"
				}
				fmt.Printf("%3d %s %d%s\n", i, e.hx, e.v, tag)
			}
			fmt.Printf("voteSum(top127)=%d nWitness=%d\n", voteSum, len(arr))
		}
		return
	}

	// ---- block-ts / scan-range (timestamp-based; NO historical state) ----
	// This node's witness store + currentCycle are FLAT head pointers (state.New
	// at an old root returns head values), so cycle<->block can't use rooted state.
	// Block timestamps ARE in the block body, so we locate the era by timestamp and
	// scan the raw block range for the vote/unfreeze tx that mis-folded the witness.
	var headNum uint64
	if hn, ok, err := readRewardTraceBlockNumber(chaindb, headHash); err != nil {
		log.Crit("read head block number", "hash", fmt.Sprintf("%x", headHash[:]), "err", err)
	} else if ok {
		headNum = hn
	}

	if *blockTs != "" {
		for _, s := range strings.Split(*blockTs, ",") {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			var n uint64
			if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
				continue
			}
			ts := int64(0)
			b, err := readRewardTraceBlock(chaindb, n)
			if err != nil {
				log.Crit("read block timestamp", "block", n, "err", err)
			}
			if b != nil {
				ts = b.Timestamp()
			}
			fmt.Printf("block %d: ts=%d\n", n, ts)
		}
		fmt.Printf("head: block=%d cycle=%d maintInterval=%d nextMaint=%d\n",
			headNum, dp.CurrentCycleNumber(), dp.MaintenanceTimeInterval(), dp.NextMaintenanceTime())
		return
	}

	// ts-based cycle<->block. interval is constant in this era (verified 600000 at
	// head), so maintTime(C) extrapolates linearly from head's nextMaint; block
	// timestamps are in the block body (no state needed) and monotone, so the
	// cycle's [start,end) block range is an exact timestamp binary search.
	headCycle := dp.CurrentCycleNumber()
	interval := dp.MaintenanceTimeInterval()
	nextMaint := dp.NextMaintenanceTime()
	maintTimeOf := func(C int64) int64 { return nextMaint - (headCycle+1-C)*interval }
	tsOf := func(n uint64) int64 {
		b, err := readRewardTraceBlock(chaindb, n)
		if err != nil {
			log.Crit("read block timestamp", "block", n, "err", err)
		}
		if b != nil {
			return b.Timestamp()
		}
		return 0
	}
	firstBlockAtTs := func(target int64) uint64 {
		lo, hi := uint64(1), headNum
		for lo < hi {
			mid := (lo + hi) / 2
			if tsOf(mid) >= target {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		return lo
	}

	if *cycleBlock != "" {
		var C int64
		fmt.Sscanf(*cycleBlock, "%d", &C)
		s := firstBlockAtTs(maintTimeOf(C))
		e := firstBlockAtTs(maintTimeOf(C + 1))
		fmt.Printf("cycle %d: maintTime=%d block range [%d, %d) (%d blocks); ts[%d]=%d ts[%d]=%d\n",
			C, maintTimeOf(C), s, e, e-s, s, tsOf(s), e, tsOf(e))
		return
	}

	if *scanCycle != "" {
		parts := strings.SplitN(*scanCycle, ":", 2)
		if len(parts) != 2 {
			log.Crit("--scan-cycle format is C:witnesshex")
		}
		var C int64
		fmt.Sscanf(parts[0], "%d", &C)
		w := mustAddr(strings.TrimSpace(parts[1]))
		s := firstBlockAtTs(maintTimeOf(C))
		e := firstBlockAtTs(maintTimeOf(C + 1))
		fmt.Printf("=== scan-cycle %d (blocks [%d, %d)) witness=%x — votes here fold into cycleVote[%d] ===\n", C, s, e, w.Bytes(), C+1)
		votes, unfreezes, triggers := 0, 0, 0
		for n := s; n < e; n++ {
			blk, err := readRewardTraceBlock(chaindb, n)
			if err != nil {
				log.Crit("read block", "block", n, "err", err)
			}
			if blk == nil {
				continue
			}
			for _, tx := range blk.Transactions() {
				c := tx.Contract()
				if c == nil || c.Parameter == nil {
					continue
				}
				switch tx.ContractType() {
				case corepb.Transaction_Contract_VoteWitnessContract:
					votes++
					vc := &contractpb.VoteWitnessContract{}
					if c.Parameter.UnmarshalTo(vc) != nil {
						continue
					}
					hit := ""
					vs := make([]string, 0, len(vc.Votes))
					for _, v := range vc.Votes {
						vs = append(vs, fmt.Sprintf("%x:%d", v.VoteAddress, v.VoteCount))
						if tcommon.BytesToAddress(v.VoteAddress) == w {
							hit = "  <<< LISTS WITNESS"
						}
					}
					fmt.Printf("blk %d VOTE owner=%x votes=[%s]%s\n", n, vc.OwnerAddress, strings.Join(vs, " "), hit)
				case corepb.Transaction_Contract_UnfreezeBalanceContract:
					unfreezes++
					uc := &contractpb.UnfreezeBalanceContract{}
					if c.Parameter.UnmarshalTo(uc) != nil {
						continue
					}
					fmt.Printf("blk %d UnfreezeV1 owner=%x resource=%d  headVotesWitness=%q\n", n, uc.OwnerAddress, int(uc.Resource), headVoteFor(statedb, uc.OwnerAddress, w))
				case corepb.Transaction_Contract_UnfreezeBalanceV2Contract:
					unfreezes++
					uc := &contractpb.UnfreezeBalanceV2Contract{}
					if c.Parameter.UnmarshalTo(uc) != nil {
						continue
					}
					fmt.Printf("blk %d UnfreezeV2 owner=%x resource=%d  headVotesWitness=%q\n", n, uc.OwnerAddress, int(uc.Resource), headVoteFor(statedb, uc.OwnerAddress, w))
				case corepb.Transaction_Contract_TriggerSmartContract:
					triggers++
					tc := &contractpb.TriggerSmartContract{}
					if c.Parameter.UnmarshalTo(tc) != nil {
						continue
					}
					// A contract votes via the TVM VOTEWITNESS opcode; the voter is
					// the contract itself, so a contract that voted for the witness
					// still lists it at head (unless changed since).
					if hv := headVoteFor(statedb, tc.ContractAddress, w); hv != "" {
						fmt.Printf("blk %d TRIGGER owner=%x contract=%x  contractVotesWitness=%s  <<< CONTRACT VOTES WITNESS\n", n, tc.OwnerAddress, tc.ContractAddress, hv)
					}
				}
			}
		}
		fmt.Printf("--- cycle %d: %d VoteWitness + %d Unfreeze + %d TriggerSmartContract ---\n", C, votes, unfreezes, triggers)
		return
	}

	if *accountVotes != "" {
		addr := mustAddr(strings.TrimSpace(*accountVotes))
		acct := statedb.GetAccount(addr)
		fmt.Printf("account %x: exists=%v\n", addr.Bytes(), acct != nil)
		if acct != nil {
			fmt.Printf("  balance=%d type=%v allowance=%d\n", acct.Balance(), acct.Type(), statedb.GetAllowance(addr))
			vs := statedb.GetVotes(addr)
			fmt.Printf("  GetVotes -> %d entries\n", len(vs))
			for _, v := range vs {
				fmt.Printf("    %x : %d\n", v.VoteAddress, v.VoteCount)
			}
		}
		return
	}

	if *witnessVoters != "" {
		w := mustAddr(strings.TrimSpace(*witnessVoters))
		voters, contractVoters := 0, 0
		var total int64
		err := stateDB.IterateAccountLatest(nil, func(owner tcommon.Address, value []byte) (bool, error) {
			env, derr := state.DecodeStateAccountV3(value)
			if derr != nil {
				return true, nil
			}
			acct, aerr := types.UnmarshalAccountStorageCoreV4(env.AccountProto, owner)
			if aerr != nil || acct == nil {
				return true, nil
			}
			for _, v := range acct.Votes() {
				if tcommon.BytesToAddress(v.VoteAddress) == w {
					voters++
					total += v.VoteCount
					mark := ""
					if acct.Type() == corepb.AccountType_Contract {
						contractVoters++
						mark = "  <<< CONTRACT"
					}
					fmt.Printf("voter %x count=%d%s\n", owner.Bytes(), v.VoteCount, mark)
					break
				}
			}
			return true, nil
		})
		if err != nil {
			log.Crit("iterate accounts", "err", err)
		}
		fmt.Printf("--- %d voters for %x (vote total=%d); %d are CONTRACTS ---\n", voters, w.Bytes(), total, contractVoters)
		return
	}

	if *tallyAudit {
		sum := make(map[tcommon.Address]int64)
		err := stateDB.IterateAccountLatest(nil, func(owner tcommon.Address, value []byte) (bool, error) {
			env, derr := state.DecodeStateAccountV3(value)
			if derr != nil {
				return true, nil
			}
			acct, aerr := types.UnmarshalAccountStorageCoreV4(env.AccountProto, owner)
			if aerr != nil || acct == nil {
				return true, nil
			}
			for _, v := range acct.Votes() {
				sum[tcommon.BytesToAddress(v.VoteAddress)] += v.VoteCount
			}
			return true, nil
		})
		if err != nil {
			log.Crit("iterate accounts", "err", err)
		}
		mismatch := 0
		for _, wAddr := range statedb.ReadWitnessIndex() {
			wit := statedb.GetWitness(wAddr)
			if wit == nil {
				continue
			}
			tally := wit.VoteCount()
			vs := sum[wAddr]
			if tally != vs {
				mismatch++
				fmt.Printf("witness %x: tally=%d votersum=%d diff=%+d\n", wAddr.Bytes(), tally, vs, tally-vs)
			}
		}
		fmt.Printf("--- %d witnesses where tally != votersum (invariant violations) ---\n", mismatch)
		return
	}

	// ---- per-witness per-cycle reward store dump ----
	for _, w := range witnesses {
		fmt.Printf("\n=== witness %x  (in witnessIndex=%v) ===\n", w.Bytes(), statedb.IsWitness(w))
		fmt.Printf("%-8s %16s %16s %26s %22s %14s\n", "cycle", "cycleReward", "cycleVote", "storedVI", "VIdelta", "expectVIdelta")
		var prevVI = big.NewInt(0)
		havePrev := false
		for c := *fromCycle; c <= *toCycle; c++ {
			cr := statedb.ReadCycleReward(c, w.Bytes())
			cv := statedb.ReadCycleVote(c, w.Bytes())
			vi := statedb.ReadWitnessVI(c, w.Bytes())
			if vi == nil {
				vi = big.NewInt(0)
			}
			delta := new(big.Int)
			if havePrev {
				delta.Sub(vi, prevVI)
			}
			// expected per-cycle VI delta = floor(cycleReward * 1e18 / cycleVote)
			expect := big.NewInt(0)
			if cr != 0 && cv != 0 && cv != rawdb.RewardRemark {
				expect = new(big.Int).Quo(new(big.Int).Mul(big.NewInt(cr), dec), big.NewInt(cv))
			}
			mark := ""
			if havePrev && delta.Cmp(expect) != 0 {
				mark = "  <<< VIdelta != expect"
			}
			// only print cycles with any activity or near the window
			if cr != 0 || cv != 0 || vi.Sign() != 0 {
				fmt.Printf("%-8d %16d %16d %26s %22s %14s%s\n", c, cr, cv, vi.String(), delta.String(), expect.String(), mark)
			}
			prevVI = vi
			havePrev = true
		}
	}

	// ---- owner per-cycle account-vote snapshots ----
	if *ownerHex != "" {
		owner := mustAddr(*ownerHex)
		fmt.Printf("\n=== owner %x snapshots / cursors ===\n", owner.Bytes())
		fmt.Printf("current: beginCycle=%d endCycle=%d allowance=%d balance=%d\n",
			statedb.ReadBeginCycle(owner.Bytes()), statedb.ReadEndCycle(owner.Bytes()),
			statedb.GetAllowance(owner), statedb.GetBalance(owner))
		fmt.Printf("current votes: %s\n", votesStr(statedb.GetVotes(owner)))
		fmt.Printf("%-8s %s\n", "cycle", "snapshotVotes (ReadCycleAccountVote)")
		for c := *fromCycle; c <= *toCycle; c++ {
			raw := statedb.ReadCycleAccountVote(c, owner.Bytes())
			if len(raw) == 0 {
				continue
			}
			snap := &corepb.Account{}
			if err := proto.Unmarshal(raw, snap); err != nil {
				fmt.Printf("%-8d <decode error: %v>\n", c, err)
				continue
			}
			fmt.Printf("%-8d %s  allowance=%d\n", c, votesStr(snap.Votes), snap.GetAllowance())
		}

		// ---- replay ComputeVoterReward over explicit ranges ----
		if *replaySpec != "" {
			fmt.Printf("\n=== replay ComputeVoterReward ===\n")
			for _, spec := range strings.Split(*replaySpec, ",") {
				var begin, end, c1, c2 int64
				if _, err := fmt.Sscanf(spec, "%d:%d:%d:%d", &begin, &end, &c1, &c2); err != nil {
					fmt.Printf("bad replay spec %q: %v\n", spec, err)
					continue
				}
				var votes []reward.VoteEntry
				if c1 != 0 {
					votes = append(votes, reward.VoteEntry{Witness: witnesses[0], Count: c1})
				}
				if c2 != 0 && len(witnesses) > 1 {
					votes = append(votes, reward.VoteEntry{Witness: witnesses[1], Count: c2})
				}
				total := reward.ComputeVoterReward(statedb, dp, votes, begin, end)
				fmt.Printf("range [%d,%d) votes=%s => reward=%d\n", begin, end, votesEntryStr(votes), total)
				// per-witness breakdown via VI (new-algo path)
				for _, v := range votes {
					bvi := statedb.ReadWitnessVI(begin-1, v.Witness.Bytes())
					evi := statedb.ReadWitnessVI(end-1, v.Witness.Bytes())
					if bvi == nil {
						bvi = big.NewInt(0)
					}
					if evi == nil {
						evi = big.NewInt(0)
					}
					d := new(big.Int).Sub(evi, bvi)
					share := new(big.Int).Quo(new(big.Int).Mul(d, big.NewInt(v.Count)), dec)
					fmt.Printf("    witness %x: VI[%d]-VI[%d]=%s  x%d/1e18 = %s\n",
						v.Witness.Bytes(), end-1, begin-1, d.String(), v.Count, share.String())
				}
				// THREE-WAY path comparison on the SAME data:
				//   A = new-VI (what gtron uses for cycles >= newAlgoCycle) == `total` above
				//   B = old per-cycle FLOAT (oldRewardSum): sum_cycle sum_witness floor(count/cycleVote * cycleReward)
				//   C = old opt TELESCOPING (oldRewardSumOpt): per-witness floor(sum_cycle floor(cr*1e18/cv) * count / 1e18)
				var oldFloat int64
				var optTotal int64
				for _, v := range votes {
					viSum := new(big.Int)
					for c := begin; c < end; c++ {
						cr := statedb.ReadCycleReward(c, v.Witness.Bytes())
						cv := statedb.ReadCycleVote(c, v.Witness.Bytes())
						if cr > 0 && cv != rawdb.RewardRemark && cv != 0 {
							voteRate := float64(v.Count) / float64(cv)
							oldFloat += int64(voteRate * float64(cr))
						}
						if cr != 0 && cv != 0 {
							viSum.Add(viSum, new(big.Int).Quo(new(big.Int).Mul(big.NewInt(cr), dec), big.NewInt(cv)))
						}
					}
					if viSum.Sign() > 0 {
						optTotal += new(big.Int).Quo(new(big.Int).Mul(viSum, big.NewInt(v.Count)), dec).Int64()
					}
				}
				fmt.Printf("    PATHS: [A new-VI]=%d  [B old-per-cycle-float]=%d  [C old-opt-telescoping]=%d\n",
					total, oldFloat, optTotal)
			}
		}
	}
}

func readRewardTraceBlockNumber(chaindb *rawdb.ChainDB, hash tcommon.Hash) (uint64, bool, error) {
	return rawdb.ReadBlockNumberStrict(chaindb, hash)
}

func readRewardTraceBlockStateRoot(chaindb *rawdb.ChainDB, hash tcommon.Hash) (tcommon.Hash, bool, error) {
	return rawdb.ReadBlockStateRootStrict(chaindb, hash)
}

func readRewardTraceBlock(chaindb *rawdb.ChainDB, number uint64) (*types.Block, error) {
	block, ok, err := rawdb.ReadBlockStrict(chaindb, number)
	if err != nil || !ok {
		return nil, err
	}
	return block, nil
}

type rewardTraceColdReader interface {
	rawdb.ChainIndexReader
	rawdb.BalanceTraceReader
	rawdb.SectionBloomReader
	rawdb.EventLogReader
}

func attachRewardTraceColdReaders(chaindb *rawdb.ChainDB, reader rewardTraceColdReader) {
	if chaindb == nil || reader == nil {
		return
	}
	chaindb.SetChainIndexReader(reader)
	chaindb.SetBalanceTraceReader(reader)
	chaindb.SetSectionBloomReader(reader)
	if setter, ok := reader.(interface {
		SetEventLogTxHashResolver(statesnapshots.EventLogTxHashResolver)
	}); ok {
		setter.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(chaindb))
	}
	chaindb.SetEventLogReader(reader)
}

func votesStr(vs []*corepb.Vote) string {
	parts := make([]string, 0, len(vs))
	for _, v := range vs {
		parts = append(parts, fmt.Sprintf("%x:%d", v.VoteAddress, v.VoteCount))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// headVoteFor returns the owner's current (HEAD) vote count for `want` as a
// string, or "" if the owner does not vote for it at head — a hint that an
// unfreeze by this owner could be the source of the witness's tally divergence.
func headVoteFor(statedb *state.StateDB, owner []byte, want tcommon.Address) string {
	for _, v := range statedb.GetVotes(tcommon.BytesToAddress(owner)) {
		if tcommon.BytesToAddress(v.VoteAddress) == want {
			return fmt.Sprintf("%d", v.VoteCount)
		}
	}
	return ""
}

func votesEntryStr(vs []reward.VoteEntry) string {
	parts := make([]string, 0, len(vs))
	for _, v := range vs {
		parts = append(parts, fmt.Sprintf("%x:%d", v.Witness.Bytes(), v.Count))
	}
	return "[" + strings.Join(parts, " ") + "]"
}
