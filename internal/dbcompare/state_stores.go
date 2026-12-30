package dbcompare

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/google/go-cmp/cmp"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

type byteLookup func(key []byte) (value []byte, present bool, err error)
type byteLookupFactory func(worker int) (byteLookup, error)
type protoLookup func(key []byte, java proto.Message) (gtron proto.Message, present bool, err error)
type byteValueComparator func(key, java, gtron []byte) (equal bool, detail string, err error)
type byteRowClassifier func(key []byte) string

type byteComparisonJob struct {
	slot  int
	key   []byte
	value []byte
}

type byteComparisonResult struct {
	slot    int
	key     []byte
	want    []byte
	got     []byte
	present bool
	err     error
}

func (c *comparer) compareByteStore(name, scope string, java ethdb.KeyValueStore, lookup byteLookup) error {
	r := StoreResult{Name: name, Scope: scope, Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	progress := c.newProgressCounter(&r, "comparing java rows")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		key := append([]byte(nil), it.Key()...)
		got, ok, err := lookup(key)
		if err != nil {
			r.Invalid++
			c.addDiff(name, printableKey(key), "invalid_java_key", err.Error())
			continue
		}
		if !ok {
			r.MissingGtron++
			c.addDiff(name, printableKey(key), "missing_gtron", "corresponding gtron state row not found")
			continue
		}
		r.Compared++
		if bytes.Equal(it.Value(), got) {
			r.Equal++
		} else {
			r.Different++
			c.addByteDiff(name, printableKey(key), it.Value(), got)
		}
	}
	return it.Error()
}

// compareByteStoreParallel retains Java iterator order while running the
// independent gtron point lookups concurrently. This is intended for very
// large byte stores such as java-tron's delegation/reward history, where tens
// of millions of serial Pebble Gets otherwise dominate the audit.
func (c *comparer) compareByteStoreParallel(name, scope string, java ethdb.KeyValueStore, lookup byteLookup) error {
	return c.compareByteStoreParallelDetailed(name, scope, java, lookup, nil, nil)
}

func (c *comparer) compareByteStoreParallelDetailed(
	name, scope string,
	java ethdb.KeyValueStore,
	lookup byteLookup,
	compare byteValueComparator,
	classify byteRowClassifier,
) error {
	return c.compareByteStoreParallelDetailedWithLookupFactory(name, scope, java, func(int) (byteLookup, error) {
		return lookup, nil
	}, compare, classify)
}

func (c *comparer) compareByteStoreParallelDetailedWithLookupFactory(
	name, scope string,
	java ethdb.KeyValueStore,
	newLookup byteLookupFactory,
	compare byteValueComparator,
	classify byteRowClassifier,
) error {
	r := StoreResult{Name: name, Scope: scope, Present: java != nil}
	defer c.trackStore(&r)()
	if classify != nil {
		r.Breakdown = make(map[string]*StoreBreakdown)
	}
	if java == nil {
		return nil
	}
	categoryResult := func(key []byte) (string, *StoreBreakdown) {
		if classify == nil {
			return "", nil
		}
		category := classify(key)
		result := r.Breakdown[category]
		if result == nil {
			result = new(StoreBreakdown)
			r.Breakdown[category] = result
		}
		return category, result
	}

	workers := c.workerCount()
	workerLookups := make([]byteLookup, workers)
	for worker := range workers {
		lookup, err := newLookup(worker)
		if err != nil {
			return fmt.Errorf("create %s comparison worker %d: %w", name, worker, err)
		}
		if lookup == nil {
			return fmt.Errorf("create %s comparison worker %d: nil lookup", name, worker)
		}
		workerLookups[worker] = lookup
	}
	batchSize := workers * 256
	stage := fmt.Sprintf("comparing java rows (workers=%d)", workers)
	c.emitProgress(ProgressEvent{Phase: "info", Store: name, Detail: fmt.Sprintf("byte-store parallel workers=%d batch_size=%d", workers, batchSize)})
	progress := c.newProgressCounter(&r, stage)

	jobs := make(chan byteComparisonJob, batchSize)
	results := make(chan byteComparisonResult, batchSize)
	var workersWG sync.WaitGroup
	workersWG.Add(workers)
	for worker := range workers {
		lookup := workerLookups[worker]
		go func() {
			defer workersWG.Done()
			for job := range jobs {
				got, present, err := lookup(job.key)
				results <- byteComparisonResult{
					slot: job.slot, key: job.key, want: job.value,
					got: got, present: present, err: err,
				}
			}
		}()
	}

	processBatch := func(batch []byteComparisonJob) {
		for _, job := range batch {
			jobs <- job
		}
		ordered := make([]byteComparisonResult, len(batch))
		for range batch {
			result := <-results
			ordered[result.slot] = result
		}
		for _, result := range ordered {
			progress.Add(1)
			key := printableKey(result.key)
			category, categoryStats := categoryResult(result.key)
			if result.err != nil {
				r.Invalid++
				if categoryStats != nil {
					categoryStats.Invalid++
				}
				c.addCategorizedDiff(name, key, "invalid_java_key", category, result.err.Error())
				continue
			}
			if !result.present {
				r.MissingGtron++
				if categoryStats != nil {
					categoryStats.MissingGtron++
				}
				c.addCategorizedDiff(name, key, "missing_gtron", category, "corresponding gtron state row not found")
				continue
			}
			r.Compared++
			if categoryStats != nil {
				categoryStats.Compared++
			}
			equal := bytes.Equal(result.want, result.got)
			detail := ""
			var err error
			if !equal && compare != nil {
				equal, detail, err = compare(result.key, result.want, result.got)
			}
			if err != nil {
				r.Invalid++
				r.Compared--
				if categoryStats != nil {
					categoryStats.Invalid++
					categoryStats.Compared--
				}
				c.addCategorizedDiff(name, key, "invalid_value", category, err.Error())
				continue
			}
			if equal {
				r.Equal++
				if categoryStats != nil {
					categoryStats.Equal++
				}
			} else {
				r.Different++
				if categoryStats != nil {
					categoryStats.Different++
				}
				if detail != "" {
					c.addCategorizedDiff(name, key, "different", category, truncate(detail, maxDetailLen))
				} else if category == "" {
					c.addByteDiff(name, key, result.want, result.got)
				} else if !c.differenceLimitReached(name, "different", category) {
					c.addCategorizedDiff(name, key, "different", category, byteDiffDetail(result.want, result.got))
				}
			}
		}
	}

	it := java.NewIterator(nil, nil)
	defer it.Release()
	batch := make([]byteComparisonJob, 0, batchSize)
	for it.Next() {
		batch = append(batch, byteComparisonJob{
			slot: len(batch), key: append([]byte(nil), it.Key()...), value: append([]byte(nil), it.Value()...),
		})
		if len(batch) == batchSize {
			processBatch(batch)
			batch = batch[:0]
		}
	}
	processBatch(batch)
	close(jobs)
	workersWG.Wait()
	return it.Error()
}

func (c *comparer) compareProtoStore(name, scope string, java ethdb.KeyValueStore, newMessage func() proto.Message, lookup protoLookup) error {
	r := StoreResult{Name: name, Scope: scope, Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	progress := c.newProgressCounter(&r, "comparing java rows")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		key := append([]byte(nil), it.Key()...)
		want := newMessage()
		if err := proto.Unmarshal(it.Value(), want); err != nil {
			r.Invalid++
			c.addDiff(name, printableKey(key), "invalid_java", err.Error())
			continue
		}
		got, ok, err := lookup(key, want)
		if err != nil {
			r.Invalid++
			c.addDiff(name, printableKey(key), "invalid_java_key", err.Error())
			continue
		}
		if !ok || got == nil {
			r.MissingGtron++
			c.addDiff(name, printableKey(key), "missing_gtron", "corresponding gtron state row not found")
			continue
		}
		r.Compared++
		if proto.Equal(want, got) {
			r.Equal++
		} else {
			r.Different++
			c.addProtoDiff(name, printableKey(key), want, got)
		}
	}
	return it.Error()
}

func (c *comparer) compareAdditionalStateStores(gtron ethdb.KeyValueStore, sdb *state.StateDB, dp *state.DynamicProperties, java *JavaStores) error {
	steps := []struct {
		name string
		fn   func() error
	}{
		{"account-index", func() error { return c.compareAccountIndex(gtron, sdb, java.Store("account-index"), false) }},
		{"accountid-index", func() error { return c.compareAccountIndex(gtron, sdb, java.Store("accountid-index"), true) }},
		{"account-asset", func() error { return c.compareAccountAssets(gtron, java.Store("account-asset"), java.Account) }},
		{"account-asset-issue", func() error {
			return c.compareJavaOnlyCompatibilityStore("account-asset-issue", "state-index", java.Store("account-asset-issue"))
		}},
		{"accountTrie", func() error {
			return c.compareJavaOnlyCompatibilityStore("accountTrie", "state-derived", java.Store("accountTrie"))
		}},
		{"asset-issue", func() error { return c.compareAssetIssues(sdb, java.Store("asset-issue"), false) }},
		{"asset-issue-v2", func() error { return c.compareAssetIssues(sdb, java.Store("asset-issue-v2"), true) }},
		{"contract-state", func() error {
			return c.compareContractStates(gtron, java.Store("contract-state"), java.Store("contract"))
		}},
		{"DelegatedResource", func() error { return c.compareDelegatedResources(gtron, java.Store("DelegatedResource")) }},
		{"DelegatedResourceAccountIndex", func() error {
			return c.compareDelegatedResourceIndexes(gtron, java.Store("DelegatedResourceAccountIndex"))
		}},
		{"delegation", func() error { return c.compareDelegation(gtron, sdb, java.Store("delegation")) }},
		{"exchange", func() error { return c.compareExchanges(sdb, java.Store("exchange"), false) }},
		{"exchange-v2", func() error { return c.compareExchanges(sdb, java.Store("exchange-v2"), true) }},
		{"market_order", func() error { return c.compareMarketOrder(sdb, java.Store("market_order")) }},
		{"market_account", func() error { return c.compareMarketAccount(sdb, java.Store("market_account")) }},
		{"market_pair_to_price", func() error { return c.compareMarketPairToPrice(sdb, java.Store("market_pair_to_price")) }},
		{"market_pair_price_to_order", func() error {
			return c.compareMarketPairPriceToOrder(sdb, java.Store("market_pair_price_to_order"))
		}},
		{"nullifier", func() error { return c.compareNullifiers(sdb, java.Store("nullifier")) }},
		{"IncrementalMerkleTree", func() error { return c.compareMerkleTrees(sdb, java.Store("IncrementalMerkleTree")) }},
		{"IncrementalMerkleVoucher", func() error {
			return c.compareJavaOnlyCompatibilityStore("IncrementalMerkleVoucher", "state-cache", java.Store("IncrementalMerkleVoucher"))
		}},
		{"proposal", func() error { return c.compareProposals(sdb, java.Store("proposal")) }},
		{"recent-block", func() error { return c.compareRecentBlocks(gtron, java.Store("recent-block")) }},
		{"reward-vi", func() error { return c.compareRewardVI(gtron, dp, java.Store("reward-vi")) }},
		{"storage-row", func() error { return c.compareStorageRows(gtron, java.Store("storage-row"), java.Store("contract")) }},
		{"tree-block-index", func() error { return c.compareTreeBlockIndex(sdb, dp, java.Store("tree-block-index")) }},
		{"utxo", func() error {
			return c.compareJavaOnlyCompatibilityStore("utxo", "state-legacy", java.Store("utxo"))
		}},
		{"votes", func() error { return c.compareVotes(sdb, java.Store("votes")) }},
		{"witness_schedule", func() error { return c.compareWitnessSchedule(gtron, sdb, java.Store("witness_schedule")) }},
		{"zkProof", func() error { return c.compareZKProofs(sdb, java.Store("zkProof")) }},
	}
	for _, step := range steps {
		if err := c.runStore(step.name, step.fn); err != nil {
			return err
		}
	}
	return nil
}

// compareJavaOnlyCompatibilityStore closes the coverage gap for java-tron
// stores that are empty on the audited Nile lite database and for which gtron
// has no physical equivalent. Presence alone is supported; any future Java row
// is retained as an explicit missing_gtron mismatch instead of being skipped or
// silently declared equal.
func (c *comparer) compareJavaOnlyCompatibilityStore(name, scope string, java ethdb.KeyValueStore) error {
	return c.compareByteStore(name, scope, java, func([]byte) ([]byte, bool, error) {
		return nil, false, nil
	})
}

func (c *comparer) compareAccountIndex(gtron ethdb.KeyValueStore, sdb *state.StateDB, java ethdb.KeyValueStore, id bool) error {
	if !id {
		return c.compareByteStore("account-index", "state", java, func(key []byte) ([]byte, bool, error) {
			value := sdb.ReadAccountNameIndex(key)
			return value, len(value) != 0, nil
		})
	}
	const name = "accountid-index"
	r := StoreResult{Name: name, Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	emptyKeyOwner, hasEmptyKeyOwner, err := expectedJavaGenesisEmptyAccountIDOwner(gtron)
	if err != nil {
		return err
	}
	progress := c.newProgressCounter(&r, "comparing java rows")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		key := append([]byte(nil), it.Key()...)
		got := sdb.ReadAccountIdIndex(key)
		if len(got) == 0 {
			// Fresh from-genesis java-tron nodes run Manager.initAccount() over all
			// genesis assets and call AccountIdIndexStore.put(accountCapsule) even
			// though every genesis account has an empty account_id, leaving "" ->
			// lastGenesisAccount.address in accountid-index. SetAccountIdContract
			// requires 8..32 ASCII bytes, so "" is never reachable on-chain.
			if len(key) == 0 && hasEmptyKeyOwner && bytes.Equal(it.Value(), emptyKeyOwner.Bytes()) {
				r.Skipped++
				continue
			}
			r.MissingGtron++
			c.addDiff(name, printableKey(key), "missing_gtron", "corresponding gtron state row not found")
			continue
		}
		r.Compared++
		if bytes.Equal(it.Value(), got) {
			r.Equal++
		} else {
			r.Different++
			c.addByteDiff(name, printableKey(key), it.Value(), got)
		}
	}
	return it.Error()
}

func (c *comparer) compareAccountAssets(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore, javaAccounts ...ethdb.KeyValueStore) error {
	var javaAccountStore ethdb.KeyValueStore
	if len(javaAccounts) > 0 {
		javaAccountStore = javaAccounts[0]
	}
	// Stateless direct KV lookup avoids hydrating full Account protobufs and all
	// 14 split auxiliary domains for hundreds of millions of TRC10 rows on mainnet.
	if err := c.compareByteStoreParallel("account-asset", "state", java, func(key []byte) ([]byte, bool, error) {
		if len(key) <= tcommon.AddressLength {
			return nil, false, fmt.Errorf("key is %d bytes; want address(21)+token-id", len(key))
		}
		owner := tcommon.BytesToAddress(key[:tcommon.AddressLength])
		token := key[tcommon.AddressLength:]
		// Verify the account exists (deleted accounts may retain old-generation KV rows).
		_, accountExists, err := rawdb.ReadStateAccountLatest(gtron, owner)
		if err != nil || !accountExists {
			return nil, false, err
		}
		gen, genOK, err := rawdb.ReadStateKVGeneration(gtron, owner)
		if err != nil {
			return nil, false, err
		}
		if !genOK {
			gen = 0
		}
		raw, ok, err := rawdb.ReadStateKVLatest(gtron, owner, gen, kvdomains.AccountAssetV2, token)
		if err != nil || !ok {
			return nil, ok, err
		}
		if len(raw) != 8 {
			return nil, false, fmt.Errorf("gtron AccountAssetV2 value len=%d, want 8", len(raw))
		}
		return raw, true, nil
	}); err != nil {
		return err
	}
	if !c.opts.ReverseStores || java == nil || len(c.report.Stores) == 0 {
		return nil
	}
	r := &c.report.Stores[len(c.report.Stores)-1]
	if r.Name != "account-asset" {
		return nil
	}
	var (
		lastOwner         tcommon.Address
		lastGen           uint64
		lastOptimizedLive bool
		haveOwner         bool
		javaKeyBuf        []byte
	)
	return state.IterateKVLatestDomainRows(gtron, kvdomains.AccountAssetV2, func(row rawdb.StateKVLatestRow) (bool, error) {
		if !haveOwner || row.Owner != lastOwner {
			lastOwner, haveOwner = row.Owner, true
			lastOptimizedLive = false
			rawAcc, exists, err := rawdb.ReadStateAccountLatest(gtron, row.Owner)
			if err != nil {
				return false, err
			}
			if exists {
				acc, gen, err := state.DecodeStateAccountCore(row.Owner, rawAcc)
				if err != nil {
					return false, err
				}
				lastGen = gen
				if javaAccountStore != nil {
					hasJavaAcc, err := javaAccountStore.Has(row.Owner[:])
					if err != nil {
						return false, err
					}
					if hasJavaAcc {
						rawJavaAcc, err := javaAccountStore.Get(row.Owner[:])
						if err != nil {
							return false, err
						}
						var javaAcc corepb.Account
						if err := proto.Unmarshal(rawJavaAcc, &javaAcc); err != nil {
							return false, fmt.Errorf("unmarshal java account %x: %w", row.Owner[:], err)
						}
						lastOptimizedLive = javaAcc.GetAssetOptimized()
					}
				} else {
					lastOptimizedLive = acc.GetAssetOptimized()
				}
			}
		}
		if !lastOptimizedLive || row.Generation != lastGen {
			return true, nil
		}
		javaKeyBuf = append(javaKeyBuf[:0], row.Owner[:]...)
		javaKeyBuf = append(javaKeyBuf, row.Key...)
		has, err := java.Has(javaKeyBuf)
		if err != nil {
			return false, err
		}
		if !has {
			r.MissingJava++
			c.addDiff("account-asset", printableKey(javaKeyBuf), "missing_java",
				fmt.Sprintf("gtron(%s) java(missing); AccountAssetV2 row on AssetOptimized account absent in java account-asset", byteSideDetail(row.Value)))
		}
		return true, nil
	})
}

func (c *comparer) compareAssetIssues(sdb *state.StateDB, java ethdb.KeyValueStore, v2 bool) error {
	name := "asset-issue"
	if v2 {
		name = "asset-issue-v2"
	}
	return c.compareProtoStore(name, "state", java,
		func() proto.Message { return new(contractpb.AssetIssueContract) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			if !v2 {
				got := sdb.ReadAssetIssueByName(key)
				return got, got != nil, nil
			}
			id, err := strconv.ParseInt(string(key), 10, 64)
			if err != nil {
				return nil, false, fmt.Errorf("token id %q is not decimal: %w", key, err)
			}
			got := sdb.ReadAssetIssue(id)
			return got, got != nil, nil
		})
}

func (c *comparer) compareContractStates(gtron ethdb.KeyValueStore, java, javaContracts ethdb.KeyValueStore) error {
	r := StoreResult{Name: "contract-state", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	type csJob struct {
		slot  int
		key   []byte
		value []byte
	}
	type csResult struct {
		slot   int
		key    string
		kind   accountComparisonKind
		detail string
		want   *contractpb.ContractState
		got    *contractpb.ContractState
	}
	workers := c.workerCount()
	batchSize := workers * 128
	progress := c.newProgressCounter(&r, fmt.Sprintf("comparing java contract states (workers=%d)", workers))
	jobs := make(chan csJob, batchSize)
	results := make(chan csResult, batchSize)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			const resetEvery = 4096
			sdb, err := c.newStateDB(gtron)
			processed := 0
			for job := range jobs {
				if err != nil {
					results <- csResult{slot: job.slot, kind: accountInvalidGtron, key: printableKey(job.key), detail: err.Error()}
					continue
				}
				if len(job.key) != tcommon.AddressLength {
					results <- csResult{slot: job.slot, kind: accountInvalidJava, key: printableKey(job.key), detail: fmt.Sprintf("contract address is %d bytes, want 21", len(job.key))}
					continue
				}
				var want contractpb.ContractState
				if uErr := proto.Unmarshal(job.value, &want); uErr != nil {
					results <- csResult{slot: job.slot, kind: accountInvalidJava, key: printableKey(job.key), detail: uErr.Error()}
					continue
				}
				if processed >= resetEvery {
					sdb, err = c.newStateDB(gtron)
					processed = 0
					if err != nil {
						results <- csResult{slot: job.slot, kind: accountInvalidGtron, key: printableKey(job.key), detail: err.Error()}
						continue
					}
				}
				processed++
				keyStr := printableKey(job.key)
				got := sdb.ReadContractState(tcommon.BytesToAddress(job.key))
				if got == nil {
					// Java-tron does not delete contract-state rows on SELFDESTRUCT;
					// skip orphaned rows whose contract no longer exists in Java either.
					if javaContracts != nil {
						if hasContract, hErr := javaContracts.Has(job.key); hErr == nil && !hasContract {
							results <- csResult{slot: job.slot, kind: accountSkipped, key: keyStr}
							continue
						}
					}
					results <- csResult{slot: job.slot, kind: accountMissingGtron, key: keyStr, detail: "corresponding gtron state row not found"}
					continue
				}
				gotPB := got.Proto()
				if proto.Equal(&want, gotPB) {
					results <- csResult{slot: job.slot, kind: accountEqual, key: keyStr}
				} else {
					results <- csResult{slot: job.slot, kind: accountDifferent, key: keyStr, want: &want, got: gotPB}
				}
			}
		}()
	}

	processBatch := func(batch []csJob) {
		for _, job := range batch {
			jobs <- job
		}
		ordered := make([]csResult, len(batch))
		for range batch {
			res := <-results
			ordered[res.slot] = res
		}
		for _, res := range ordered {
			progress.Add(1)
			switch res.kind {
			case accountEqual:
				r.Compared++
				r.Equal++
			case accountDifferent:
				r.Compared++
				r.Different++
				c.addProtoDiff("contract-state", res.key, res.want, res.got)
			case accountMissingGtron:
				r.MissingGtron++
				c.addDiff("contract-state", res.key, "missing_gtron", res.detail)
			case accountInvalidJava:
				r.Invalid++
				c.addDiff("contract-state", res.key, "invalid_java", res.detail)
			case accountInvalidGtron:
				r.Invalid++
				c.addDiff("contract-state", res.key, "invalid_gtron", res.detail)
			case accountSkipped:
				r.Skipped++
			}
		}
	}

	it := java.NewIterator(nil, nil)
	batch := make([]csJob, 0, batchSize)
	for it.Next() {
		batch = append(batch, csJob{slot: len(batch), key: append([]byte(nil), it.Key()...), value: append([]byte(nil), it.Value()...)})
		if len(batch) == batchSize {
			processBatch(batch)
			batch = batch[:0]
		}
	}
	processBatch(batch)
	iterErr := it.Error()
	it.Release()
	close(jobs)
	wg.Wait()
	return iterErr
}

func (c *comparer) compareDelegatedResources(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore) error {
	sdb, err := c.newStateDB(gtron)
	if err != nil {
		return err
	}
	processed := 0
	return c.compareProtoStore("DelegatedResource", "state", java,
		func() proto.Message { return new(corepb.DelegatedResource) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			processed++
			if processed >= 8192 {
				sdb, err = c.newStateDB(gtron)
				if err != nil {
					return nil, false, err
				}
				processed = 0
			}
			var fromBytes, toBytes []byte
			var locked, v2 bool
			switch len(key) {
			case 2 * tcommon.AddressLength:
				fromBytes, toBytes = key[:tcommon.AddressLength], key[tcommon.AddressLength:]
			case 1 + 2*tcommon.AddressLength:
				v2 = true
				locked = key[0] == 0x02
				if key[0] != 0x01 && key[0] != 0x02 {
					return nil, false, fmt.Errorf("unknown V2 key prefix %#x", key[0])
				}
				fromBytes, toBytes = key[1:1+tcommon.AddressLength], key[1+tcommon.AddressLength:]
			default:
				return nil, false, fmt.Errorf("key is %d bytes, want 42 or 43", len(key))
			}
			from, to := tcommon.BytesToAddress(fromBytes), tcommon.BytesToAddress(toBytes)
			var row *rawdb.DelegatedResource
			if v2 {
				row = sdb.ReadDelegatedResourceV2(from, to, locked)
			} else {
				row = sdb.ReadDelegatedResourceLegacy(from, to)
			}
			if row == nil {
				return nil, false, nil
			}
			return &corepb.DelegatedResource{
				From: row.From.Bytes(), To: row.To.Bytes(),
				FrozenBalanceForBandwidth: row.FrozenBalanceForBandwidth,
				FrozenBalanceForEnergy:    row.FrozenBalanceForEnergy,
				ExpireTimeForBandwidth:    row.ExpireTimeForBandwidth,
				ExpireTimeForEnergy:       row.ExpireTimeForEnergy,
			}, true, nil
		})
}

func (c *comparer) compareDelegatedResourceIndexes(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "DelegatedResourceAccountIndex", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	type driJob struct {
		slot  int
		key   []byte
		value []byte
	}
	type driResult struct {
		slot   int
		key    string
		kind   accountComparisonKind
		detail string
		want   *corepb.DelegatedResourceAccountIndex
		got    *corepb.DelegatedResourceAccountIndex
	}
	workers := c.workerCount()
	batchSize := workers * 128
	progress := c.newProgressCounter(&r, fmt.Sprintf("comparing java delegated resource indexes (workers=%d)", workers))
	jobs := make(chan driJob, batchSize)
	results := make(chan driResult, batchSize)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			const resetEvery = 8192
			sdb, err := c.newStateDB(gtron)
			processed := 0
			for job := range jobs {
				keyStr := printableKey(job.key)
				if err != nil {
					results <- driResult{slot: job.slot, kind: accountInvalidGtron, key: keyStr, detail: err.Error()}
					continue
				}
				var want corepb.DelegatedResourceAccountIndex
				if uErr := proto.Unmarshal(job.value, &want); uErr != nil {
					results <- driResult{slot: job.slot, kind: accountInvalidJava, key: keyStr, detail: uErr.Error()}
					continue
				}
				if processed >= resetEvery {
					sdb, err = c.newStateDB(gtron)
					processed = 0
					if err != nil {
						results <- driResult{slot: job.slot, kind: accountInvalidGtron, key: keyStr, detail: err.Error()}
						continue
					}
				}
				processed++
				var got *corepb.DelegatedResourceAccountIndex
				if len(job.key) == tcommon.AddressLength {
					got = sdb.ReadDrAccountIndexLegacy(job.key)
				} else if len(job.key) == 1+2*tcommon.AddressLength && job.key[0] >= 1 && job.key[0] <= 4 {
					got = sdb.ReadDrAccountIndexEntry(rawdb.DrAccIdxDirection(job.key[0]), job.key[1:1+tcommon.AddressLength], job.key[1+tcommon.AddressLength:])
				} else {
					results <- driResult{slot: job.slot, kind: accountInvalidJava, key: keyStr, detail: "key is not legacy address or direction+anchor+counterparty"}
					continue
				}
				if got == nil {
					results <- driResult{slot: job.slot, kind: accountMissingGtron, key: keyStr, detail: "corresponding gtron state row not found"}
					continue
				}
				if proto.Equal(&want, got) {
					results <- driResult{slot: job.slot, kind: accountEqual, key: keyStr}
				} else {
					results <- driResult{slot: job.slot, kind: accountDifferent, key: keyStr, want: &want, got: got}
				}
			}
		}()
	}

	processBatch := func(batch []driJob) {
		for _, job := range batch {
			jobs <- job
		}
		ordered := make([]driResult, len(batch))
		for range batch {
			res := <-results
			ordered[res.slot] = res
		}
		for _, res := range ordered {
			progress.Add(1)
			switch res.kind {
			case accountEqual:
				r.Compared++
				r.Equal++
			case accountDifferent:
				r.Compared++
				r.Different++
				c.addProtoDiff("DelegatedResourceAccountIndex", res.key, res.want, res.got)
			case accountMissingGtron:
				r.MissingGtron++
				c.addDiff("DelegatedResourceAccountIndex", res.key, "missing_gtron", res.detail)
			case accountInvalidJava:
				r.Invalid++
				c.addDiff("DelegatedResourceAccountIndex", res.key, "invalid_java", res.detail)
			case accountInvalidGtron:
				r.Invalid++
				c.addDiff("DelegatedResourceAccountIndex", res.key, "invalid_gtron", res.detail)
			}
		}
	}

	it := java.NewIterator(nil, nil)
	batch := make([]driJob, 0, batchSize)
	for it.Next() {
		batch = append(batch, driJob{slot: len(batch), key: append([]byte(nil), it.Key()...), value: append([]byte(nil), it.Value()...)})
		if len(batch) == batchSize {
			processBatch(batch)
			batch = batch[:0]
		}
	}
	processBatch(batch)
	iterErr := it.Error()
	it.Release()
	close(jobs)
	wg.Wait()
	return iterErr
}

func (c *comparer) compareDelegation(gtron ethdb.KeyValueStore, sdb *state.StateDB, java ethdb.KeyValueStore) error {
	pendingCycle, pendingRewards, pendingPresent, err := rawdb.ReadCycleRewardPending(gtron)
	if err != nil {
		return fmt.Errorf("read pending cycle rewards: %w", err)
	}
	currentBrokerage, err := preloadCurrentBrokerage(sdb, java)
	if err != nil {
		return err
	}
	newDelegationLookup := func(workerState *state.StateDB) byteLookup {
		return func(key []byte) ([]byte, bool, error) {
			category := delegationRowCategory(key)
			var cycle int64
			var addr []byte
			if category == "reward" || category == "brokerage" || category == "account-vote" {
				var suffix string
				var err error
				cycle, addr, suffix, err = parseDelegationCycleKey(key)
				if err != nil {
					return nil, false, err
				}
				if suffix != category {
					return nil, false, fmt.Errorf("delegation category %q does not match suffix %q", category, suffix)
				}
			}
			if category == "account-vote" {
				return workerState.ReadCycleAccountVoteStrict(cycle, addr)
			}
			if category == "brokerage" && cycle == -1 {
				brokerage, ok := currentBrokerage[tcommon.BytesToAddress(addr)]
				if !ok {
					return nil, false, fmt.Errorf("current brokerage row was not preloaded")
				}
				var encoded [4]byte
				binary.BigEndian.PutUint32(encoded[:], uint32(int32(brokerage)))
				return encoded[:], true, nil
			}
			logical, err := delegationLogicalKey(key)
			if err != nil {
				return nil, false, err
			}
			value, present, err := workerState.GetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemReward, logical)
			if err != nil {
				return value, present, err
			}
			if category == "reward" && pendingPresent && cycle == pendingCycle {
				if present && len(value) != 8 {
					return value, true, nil
				}
				base := decodeBigEndianInt64(value, present)
				pending := pendingRewards[tcommon.BytesToAddress(addr)]
				if present || pending != 0 {
					var encoded [8]byte
					binary.BigEndian.PutUint64(encoded[:], uint64(base+pending))
					return encoded[:], true, nil
				}
			}
			if present {
				return value, present, err
			}
			// java-tron may materialize getter defaults while go-tron leaves the
			// equivalent state row absent. Return the encoded defaults so the normal
			// byte comparison still reports non-default Java values as differences.
			switch delegationRowCategory(key) {
			case "reward":
				return make([]byte, 8), true, nil
			case "brokerage":
				var encoded [4]byte
				binary.BigEndian.PutUint32(encoded[:], uint32(rawdb.DefaultBrokerage))
				return encoded[:], true, nil
			default:
				return nil, false, nil
			}
		}
	}
	return c.compareByteStoreParallelDetailedWithLookupFactory("delegation", "state", java, func(int) (byteLookup, error) {
		// StateDB intentionally has execution-goroutine-confined lazy caches. Give
		// each comparison worker an independent view while sharing the concurrent
		// durable store underneath it.
		workerState, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			return nil, err
		}
		return newDelegationLookup(workerState), nil
	}, compareDelegationValue, delegationRowCategory)
}

func preloadCurrentBrokerage(sdb *state.StateDB, java ethdb.KeyValueStore) (map[tcommon.Address]int64, error) {
	const currentBrokeragePrefix = "-1-"
	values := make(map[tcommon.Address]int64)
	if java == nil {
		return values, nil
	}
	it := java.NewIterator([]byte(currentBrokeragePrefix), nil)
	defer it.Release()
	for it.Next() {
		cycle, addr, suffix, err := parseDelegationCycleKey(it.Key())
		if err != nil {
			return nil, err
		}
		if cycle != -1 || suffix != "brokerage" {
			continue
		}
		address := tcommon.BytesToAddress(addr)
		values[address] = sdb.ReadWitnessBrokerage(address)
	}
	if err := it.Error(); err != nil {
		return nil, fmt.Errorf("scan current brokerage rows: %w", err)
	}
	return values, nil
}

func decodeBigEndianInt64(value []byte, present bool) int64 {
	if !present || len(value) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(value))
}

func compareDelegationValue(key, java, gtron []byte) (bool, string, error) {
	switch delegationRowCategory(key) {
	case "vi":
		// Java BigInteger.toByteArray() prepends a 0x00 sign byte whenever MSB
		// bit 7 is set (so signed two's-complement decoding stays positive),
		// whereas Go big.Int.Bytes() emits unsigned big-endian without leading 0x00.
		if len(java) > 1 && java[0] == 0x00 && java[1]&0x80 != 0 && bytes.Equal(java[1:], gtron) {
			return true, "", nil
		}
		if len(gtron) > 1 && gtron[0] == 0x00 && gtron[1]&0x80 != 0 && bytes.Equal(gtron[1:], java) {
			return true, "", nil
		}
		return false, "", nil
	case "account-vote":
		var want corepb.Account
		if err := proto.Unmarshal(java, &want); err != nil {
			return false, "", fmt.Errorf("decode java account-vote: %w", err)
		}
		var got corepb.Account
		if err := proto.Unmarshal(gtron, &got); err != nil {
			return false, "", fmt.Errorf("decode gtron account-vote: %w", err)
		}
		javaAcc, gtronAcc := normalizeAccountPairForStoreComparison(&want, &got)
		if proto.Equal(javaAcc, gtronAcc) {
			return true, "", nil
		}
		return false, cmp.Diff(javaAcc, gtronAcc, protocmp.Transform()), nil
	default:
		return false, "", nil
	}
}

func delegationRowCategory(key []byte) string {
	if len(key) == tcommon.AddressLength && key[0] == tcommon.AddressPrefixMainnet {
		return "begin-cycle"
	}
	text := string(key)
	if strings.HasPrefix(text, "end-") {
		return "end-cycle"
	}
	for _, category := range []string{"account-vote", "brokerage", "reward", "vote", "vi"} {
		if strings.HasSuffix(text, "-"+category) {
			return category
		}
	}
	return "unknown"
}

func delegationLogicalKey(key []byte) ([]byte, error) {
	if len(key) == tcommon.AddressLength && key[0] == tcommon.AddressPrefixMainnet {
		return rawdb.BeginCycleStateKey(key), nil
	}
	text := string(key)
	if strings.HasPrefix(text, "end-") {
		addr, err := hex.DecodeString(strings.TrimPrefix(text, "end-"))
		if err != nil || len(addr) != tcommon.AddressLength {
			return nil, fmt.Errorf("invalid end-cycle address in %q", text)
		}
		return rawdb.EndCycleStateKey(addr), nil
	}
	cycle, addr, suffix, err := parseDelegationCycleKey(key)
	if err != nil {
		return nil, err
	}
	switch suffix {
	case "reward":
		return rawdb.CycleRewardStateKey(cycle, addr), nil
	case "vote":
		return rawdb.CycleVoteStateKey(cycle, addr), nil
	case "account-vote":
		return rawdb.CycleAccountVoteStateKey(cycle, addr), nil
	case "brokerage":
		return rawdb.CycleBrokerageStateKey(cycle, addr), nil
	case "vi":
		return rawdb.WitnessVIStateKey(cycle, addr), nil
	default:
		return nil, fmt.Errorf("unknown delegation suffix %q", suffix)
	}
}

func parseDelegationCycleKey(key []byte) (int64, []byte, string, error) {
	text := string(key)
	var suffix, prefix string
	for _, candidate := range []string{"account-vote", "brokerage", "reward", "vote", "vi"} {
		marker := "-" + candidate
		if strings.HasSuffix(text, marker) {
			suffix = candidate
			prefix = strings.TrimSuffix(text, marker)
			break
		}
	}
	if suffix == "" {
		return 0, nil, "", fmt.Errorf("unknown delegation key %q", text)
	}
	separator := strings.LastIndexByte(prefix, '-')
	if separator < 0 {
		return 0, nil, "", fmt.Errorf("unknown delegation key %q", text)
	}
	cycleText, addressText := prefix[:separator], prefix[separator+1:]
	cycle, err := strconv.ParseInt(cycleText, 10, 64)
	if err != nil {
		return 0, nil, "", fmt.Errorf("invalid delegation cycle: %w", err)
	}
	addr, err := hex.DecodeString(addressText)
	if err != nil || len(addr) != tcommon.AddressLength {
		return 0, nil, "", fmt.Errorf("invalid delegation address %q", addressText)
	}
	return cycle, addr, suffix, nil
}

func (c *comparer) compareExchanges(sdb *state.StateDB, java ethdb.KeyValueStore, v2 bool) error {
	name := "exchange"
	if v2 {
		name = "exchange-v2"
	}
	return c.compareProtoStore(name, "state", java,
		func() proto.Message { return new(corepb.Exchange) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			if len(key) != 8 {
				return nil, false, fmt.Errorf("exchange id key is %d bytes, want 8", len(key))
			}
			id := int64(binary.BigEndian.Uint64(key))
			var got *corepb.Exchange
			if v2 {
				got = sdb.ReadExchangeV2(id)
			} else {
				got = sdb.ReadExchange(id)
			}
			return got, got != nil, nil
		})
}

func (c *comparer) compareMarketOrder(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	return c.compareProtoStore("market_order", "state", java,
		func() proto.Message { return new(corepb.MarketOrder) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			got := sdb.ReadMarketOrder(key)
			return got, got != nil, nil
		})
}

func (c *comparer) compareMarketAccount(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	return c.compareProtoStore("market_account", "state", java,
		func() proto.Message { return new(corepb.MarketAccountOrder) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			got := sdb.ReadMarketAccountOrder(key)
			return got, got != nil, nil
		})
}

func (c *comparer) compareMarketPairToPrice(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	return c.compareByteStore("market_pair_to_price", "state", java, func(key []byte) ([]byte, bool, error) {
		sell, buy, _, err := decodeJavaMarketKey(key, false)
		if err != nil {
			return nil, false, err
		}
		count := sdb.ReadMarketPairPriceCount(sell, buy)
		var out [8]byte
		binary.BigEndian.PutUint64(out[:], uint64(count))
		return out[:], true, nil
	})
}

func (c *comparer) compareMarketPairPriceToOrder(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	type marketPairKey struct {
		sell string
		buy  string
	}
	var (
		pricesMu   sync.Mutex
		javaPrices = make(map[marketPairKey]map[[16]byte]struct{})
	)
	if err := c.compareProtoStore("market_pair_price_to_order", "state", java,
		func() proto.Message { return new(corepb.MarketOrderIdList) },
		func(key []byte, javaValue proto.Message) (proto.Message, bool, error) {
			sell, buy, price, err := decodeJavaMarketKey(key, true)
			if err != nil {
				return nil, false, err
			}
			isSentinel := isJavaMarketHeadSentinel(price, javaValue)
			if !isSentinel {
				pk := marketPairKey{sell: string(sell), buy: string(buy)}
				pricesMu.Lock()
				m := javaPrices[pk]
				if m == nil {
					m = make(map[[16]byte]struct{})
					javaPrices[pk] = m
				}
				m[price] = struct{}{}
				pricesMu.Unlock()
			}
			got := sdb.ReadMarketOrderBook(sell, buy, price)
			if got == nil && isSentinel {
				// java-tron persists one empty zero-price row as the linked-list
				// sentinel for every pair it has ever created. go-tron keeps the
				// same logical ordering in a materialized MarketPriceList instead,
				// so the empty Java-only sentinel is representation metadata, not
				// missing consensus state.
				return javaValue, true, nil
			}
			return got, got != nil, nil
		}); err != nil {
		return err
	}
	if len(c.report.Stores) == 0 {
		return nil
	}
	r := &c.report.Stores[len(c.report.Stores)-1]
	if r.Name != "market_pair_price_to_order" {
		return nil
	}
	pairKeys := make([]marketPairKey, 0, len(javaPrices))
	for pk := range javaPrices {
		pairKeys = append(pairKeys, pk)
	}
	sort.Slice(pairKeys, func(i, j int) bool {
		if pairKeys[i].sell != pairKeys[j].sell {
			return pairKeys[i].sell < pairKeys[j].sell
		}
		return pairKeys[i].buy < pairKeys[j].buy
	})
	for _, pk := range pairKeys {
		wantSet := javaPrices[pk]
		pl, _, err := sdb.ReadMarketPriceListStrict([]byte(pk.sell), []byte(pk.buy))
		if err != nil {
			return err
		}
		gotSet := make(map[[16]byte]struct{}, len(pl.GetPrices()))
		dupFound := false
		for _, p := range pl.GetPrices() {
			k := rawdb.PriceKey(p.GetSellTokenQuantity(), p.GetBuyTokenQuantity())
			if _, dup := gotSet[k]; dup {
				dupFound = true
			}
			gotSet[k] = struct{}{}
		}
		mismatch := dupFound || len(gotSet) != len(wantSet)
		if !mismatch {
			for k := range wantSet {
				if _, ok := gotSet[k]; !ok {
					mismatch = true
					break
				}
			}
		}
		if mismatch {
			r.Different++
			c.addDiff("market_pair_price_to_order", fmt.Sprintf("price-list:%s/%s", printableKey([]byte(pk.sell)), printableKey([]byte(pk.buy))),
				"different", fmt.Sprintf("MarketPriceList has %d unique prices (%d total, dup=%t), java active orderbooks=%d", len(gotSet), len(pl.GetPrices()), dupFound, len(wantSet)))
		}
	}
	return nil
}

func isJavaMarketHeadSentinel(price [16]byte, value proto.Message) bool {
	if price != [16]byte{} {
		return false
	}
	list, ok := value.(*corepb.MarketOrderIdList)
	return ok && len(list.Head) == 0 && len(list.Tail) == 0
}

func decodeJavaMarketKey(key []byte, withPrice bool) ([]byte, []byte, [16]byte, error) {
	const tokenLen = 19
	want := 2 * tokenLen
	if withPrice {
		want += 16
	}
	if len(key) != want {
		return nil, nil, [16]byte{}, fmt.Errorf("market key is %d bytes, want %d", len(key), want)
	}
	trim := func(v []byte) []byte { return bytes.TrimRight(v, "\x00") }
	sell := append([]byte(nil), trim(key[:tokenLen])...)
	buy := append([]byte(nil), trim(key[tokenLen:2*tokenLen])...)
	var price [16]byte
	if withPrice {
		copy(price[:], key[2*tokenLen:])
	}
	return sell, buy, price, nil
}

func (c *comparer) compareNullifiers(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "nullifier", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	progress := c.newProgressCounter(&r, "comparing java nullifiers")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		if !sdb.HasNullifier(it.Key()) {
			r.MissingGtron++
			c.addDiff("nullifier", printableKey(it.Key()), "missing_gtron", "spent nullifier not found")
			continue
		}
		r.Compared++
		r.Equal++ // Java stores the nullifier as its value; gtron stores a marker.
	}
	return it.Error()
}

func (c *comparer) compareMerkleTrees(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "IncrementalMerkleTree", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	progress := c.newProgressCounter(&r, "comparing java rows")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		key := append([]byte(nil), it.Key()...)
		var want contractpb.IncrementalMerkleTree
		if err := proto.Unmarshal(it.Value(), &want); err != nil {
			r.Invalid++
			c.addDiff("IncrementalMerkleTree", printableKey(key), "invalid_java", err.Error())
			continue
		}
		var (
			got *contractpb.IncrementalMerkleTree
			ok  bool
			err error
		)
		switch string(key) {
		case "LAST_TREE":
			got, ok, err = sdb.ReadLastMerkleTreeStrict()
		case "CURRENT_TREE":
			got, ok, err = sdb.ReadCurrentMerkleTreeStrict()
			if err == nil && !ok {
				// go-tron's MerkleContainer.ResetCurrent intentionally omits a
				// redundant empty CURRENT_TREE sentinel when LAST_TREE is empty
				// (GetCurrent falls back to GetBest identically to java-tron's
				// MerkleContainer.getCurrentMerkle). Only fall back when
				// LAST_TREE is persisted and empty so missing non-empty state
				// fails closed.
				last, lastOK, lastErr := sdb.ReadLastMerkleTreeStrict()
				if lastErr != nil {
					return fmt.Errorf("read gtron IncrementalMerkleTree LAST_TREE fallback: %w", lastErr)
				}
				if lastOK && last != nil && proto.Equal(last, new(contractpb.IncrementalMerkleTree)) {
					got, ok = last, true
				}
			}
		default:
			got, ok, err = sdb.ReadIncrMerkleTreeStrict(key)
		}
		if err != nil {
			return fmt.Errorf("read gtron IncrementalMerkleTree %s: %w", printableKey(key), err)
		}
		if !ok || got == nil {
			r.MissingGtron++
			c.addDiff("IncrementalMerkleTree", printableKey(key), "missing_gtron", "corresponding gtron state row not found")
			continue
		}
		r.Compared++
		if proto.Equal(&want, got) {
			r.Equal++
		} else {
			r.Different++
			c.addProtoDiff("IncrementalMerkleTree", printableKey(key), &want, got)
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	if err := sdb.Error(); err != nil {
		return fmt.Errorf("compare gtron IncrementalMerkleTree state: %w", err)
	}
	return nil
}

func (c *comparer) compareProposals(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	return c.compareProtoStore("proposal", "state", java,
		func() proto.Message { return new(corepb.Proposal) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			if len(key) != 8 {
				return nil, false, fmt.Errorf("proposal id key is %d bytes, want 8", len(key))
			}
			row := sdb.ReadProposal(int64(binary.BigEndian.Uint64(key)))
			if row == nil {
				return nil, false, nil
			}
			stateValue := corepb.Proposal_PENDING
			switch row.State {
			case rawdb.ProposalStateApproved:
				stateValue = corepb.Proposal_APPROVED
			case rawdb.ProposalStateDisapproved:
				stateValue = corepb.Proposal_DISAPPROVED
			case rawdb.ProposalStateCanceled:
				stateValue = corepb.Proposal_CANCELED
			}
			approvals := make([][]byte, len(row.Approvals))
			for i := range row.Approvals {
				approvals[i] = row.Approvals[i].Bytes()
			}
			return &corepb.Proposal{
				ProposalId: row.ID, ProposerAddress: row.Proposer.Bytes(), Parameters: row.Parameters,
				ExpirationTime: row.ExpirationTime, CreateTime: row.CreateTime,
				Approvals: approvals, State: stateValue,
			}, true, nil
		})
}

func (c *comparer) compareRecentBlocks(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore) error {
	if err := c.compareByteStore("recent-block", "state-index", java, func(key []byte) ([]byte, bool, error) {
		got := rawdb.ReadTaposRef(gtron, key)
		return got, len(got) != 0, nil
	}); err != nil {
		return err
	}
	if !c.opts.ReverseStores || java == nil || len(c.report.Stores) == 0 {
		return nil
	}
	r := &c.report.Stores[len(c.report.Stores)-1]
	if r.Name != "recent-block" {
		return nil
	}
	taposPrefix := rawdb.TaposPrefixBytes()
	it := gtron.NewIterator(taposPrefix[:], nil)
	defer it.Release()
	for it.Next() {
		refKey := it.Key()[len(taposPrefix):]
		has, err := java.Has(refKey)
		if err != nil {
			return err
		}
		if !has {
			r.MissingJava++
			c.addDiff("recent-block", printableKey(refKey), "missing_java", "gtron TAPOS slot has no java recent-block row")
		}
	}
	return it.Error()
}

func (c *comparer) compareRewardVI(gtron ethdb.KeyValueStore, _ *state.DynamicProperties, java ethdb.KeyValueStore) error {
	return c.compareByteStoreParallel("reward-vi", "state-cache", java, func(key []byte) ([]byte, bool, error) {
		if len(key) == 1 && key[0] == 0 {
			if !rawdb.IsRewardViDone(gtron) {
				return nil, false, nil
			}
			return []byte{0x01}, true, nil
		}
		parts := strings.Split(string(key), "-")
		if len(parts) != 3 || parts[2] != "vi" {
			return nil, false, fmt.Errorf("invalid reward-vi key %q", key)
		}
		cycle, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return nil, false, err
		}
		addr, err := hex.DecodeString(parts[1])
		if err != nil || len(addr) != tcommon.AddressLength {
			return nil, false, fmt.Errorf("invalid reward-vi address %q", parts[1])
		}
		value := rawdb.ReadRewardVi(gtron, cycle, addr)
		if value.Sign() == 0 {
			return nil, false, nil
		}
		raw := value.Bytes()
		// Java BigInteger.toByteArray adds a leading sign byte when needed;
		// normalize positive values before byte comparison.
		if len(raw) > 0 && raw[0]&0x80 != 0 {
			raw = append([]byte{0}, raw...)
		}
		return raw, true, nil
	})
}

const storageRowOwnerPrefixBytes = 16

type storagePrefix [storageRowOwnerPrefixBytes]byte

type storageOwner struct {
	addr   tcommon.Address
	detail string
}

type storageOwners map[storagePrefix][]storageOwner

// Both legacy and optimized layouts use the same address prefix. Let state
// select the exact deployment salt (including non-standard trx_hash lengths).
func contractStoragePrefix(addr tcommon.Address, meta *contractpb.SmartContract) storagePrefix {
	key := state.LegacyStorageRowKey(addr, tcommon.Hash{}, meta)
	return storagePrefix(key[:storageRowOwnerPrefixBytes])
}

func buildJavaStorageRowOwnerMap(contracts ethdb.KeyValueStore, progress *progressCounter) (storageOwners, error) {
	owners := make(storageOwners)
	if contracts == nil {
		return owners, nil
	}
	it := contracts.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		var meta contractpb.SmartContract
		if err := proto.Unmarshal(it.Value(), &meta); err != nil {
			continue
		}
		addressBytes := it.Key()
		if len(addressBytes) != tcommon.AddressLength {
			addressBytes = meta.GetContractAddress()
		}
		if len(addressBytes) != tcommon.AddressLength {
			continue
		}
		addr := tcommon.BytesToAddress(addressBytes)
		pfx := contractStoragePrefix(addr, &meta)
		detail := fmt.Sprintf("owner=%x version=%d", addressBytes, meta.GetVersion())
		if len(meta.TrxHash) != 0 {
			detail += fmt.Sprintf(" trx_hash=%x", meta.TrxHash)
		}
		owners[pfx] = append(owners[pfx], storageOwner{addr, detail})
	}
	return owners, it.Error()
}

func (owners storageOwners) live(key []byte) bool {
	return len(owners) == 0 || len(key) < storageRowOwnerPrefixBytes || len(owners[storagePrefix(key)]) != 0
}

func (owners storageOwners) detail(key []byte, fallback tcommon.Address) string {
	prefix := fmt.Sprintf("key_len=%d ", len(key))
	if len(key) >= storageRowOwnerPrefixBytes {
		if allowed := owners[storagePrefix(key)]; len(allowed) > 0 {
			return allowed[0].detail + " " + prefix
		}
	}
	if !fallback.IsEmpty() {
		return fmt.Sprintf("owner=%s %s", fallback.Hex(), prefix)
	}
	return prefix
}

type storageDeployment struct {
	generation      uint64
	alive, contract bool
	prefix          storagePrefix
}

func readStorageDeployment(db ethdb.KeyValueReader, owner tcommon.Address) (storageDeployment, error) {
	var d storageDeployment
	generation, _, err := state.ReadKVGenerationLatest(db, owner)
	if err != nil {
		return d, err
	}
	d.generation = generation
	raw, alive, err := rawdb.ReadStateAccountLatestNoCopy(db, owner)
	if err != nil || !alive {
		return d, err
	}
	d.alive = true
	account, active, err := state.DecodeStateAccountCore(owner, raw)
	if err != nil || active != generation || account.Type != corepb.AccountType_Contract {
		return d, err
	}
	data, ok, err := state.ReadCommittedContractMetadataBytes(db, owner)
	if err != nil || !ok {
		return d, err
	}
	var meta contractpb.SmartContract
	if err := proto.Unmarshal(data, &meta); err != nil {
		return d, err
	}
	d.contract = bytes.Equal(meta.ContractAddress, owner[:])
	d.prefix = contractStoragePrefix(owner, &meta)
	return d, nil
}

func (owners storageOwners) valid(row rawdb.StateKVLatestRow, deployment storageDeployment) bool {
	if len(row.Key) != state.OptimizedStorageRowKeyLength && len(row.Key) != tcommon.HashLength {
		return false
	}
	prefix := storagePrefix(row.Key)
	if !deployment.contract || prefix != deployment.prefix {
		return false
	}
	allowed := owners[prefix]
	for _, owner := range allowed {
		if owner.addr == row.Owner {
			return true
		}
	}
	// With no Java contract store the gtron deployment is still checked.
	return len(allowed) == 0
}

// KVLatest is ordered by owner. Verify the gtron deployment once per owner
// against the live prefix table, without keeping a second copy of every key.
func (owners storageOwners) iterate(gtron ethdb.KeyValueStore, visit func(row rawdb.StateKVLatestRow, invalid bool) error) (uint64, error) {
	var last tcommon.Address
	var deployment storageDeployment
	var skipped uint64
	haveOwner := false
	err := state.IterateKVLatestDomainRows(gtron, kvdomains.ContractStorage, func(row rawdb.StateKVLatestRow) (bool, error) {
		if !haveOwner || row.Owner != last {
			last, haveOwner = row.Owner, true
			var err error
			deployment, err = readStorageDeployment(gtron, last)
			if err != nil {
				return false, err
			}
		}
		if row.Generation != deployment.generation {
			return true, nil
		}
		if !deployment.alive && !owners.live(row.Key) {
			skipped++
			return true, nil
		}
		return true, visit(row, !owners.valid(row, deployment))
	})
	return skipped, err
}

type storageRow struct {
	owner tcommon.Address
	value []byte
	issue string
}

func newStorageRow(row rawdb.StateKVLatestRow, invalid bool) storageRow {
	r := storageRow{owner: row.Owner, value: bytes.Clone(row.Value)}
	if invalid {
		r.issue = fmt.Sprintf("owner mismatch: gtron owner=%s has no matching live contract prefix for key=%x", row.Owner.Hex(), row.Key)
	}
	return r
}

func (r storageRow) duplicate(other tcommon.Address) storageRow {
	r.issue = fmt.Sprintf("duplicate physical key across gtron owners %s and %s", r.owner.Hex(), other.Hex())
	return r
}

func (c *comparer) compareStorageValue(r *StoreResult, owners storageOwners, key, java []byte, row storageRow) {
	r.Compared++
	if row.issue == "" && bytes.Equal(java, row.value) {
		r.Equal++
		return
	}
	r.Different++
	if !c.differenceLimitReached("storage-row", "different") {
		detail := row.issue
		if detail == "" {
			detail = byteDiffDetail(java, row.value)
		}
		c.addDiff("storage-row", printableKey(key), "different", owners.detail(key, row.owner)+detail)
	}
}

func (c *comparer) storageMissingJava(r *StoreResult, owners storageOwners, key []byte, row storageRow) {
	r.MissingJava++
	if !c.differenceLimitReached("storage-row", "missing_java") {
		detail := owners.detail(key, row.owner) + fmt.Sprintf("java(missing) gtron(%s); current ContractStorage row has no java storage-row entry", byteSideDetail(row.value))
		if row.issue != "" {
			detail += "; " + row.issue
		}
		c.addDiff("storage-row", printableKey(key), "missing_java", detail)
	}
}

func (c *comparer) compareStorageRows(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore, contracts ethdb.KeyValueStore) error {
	if normalizeStorageMode(c.opts.StorageMode) == "full-index" {
		return c.compareStorageRowsFullIndex(gtron, java, contracts)
	}
	return c.compareStorageRowsBucketed(gtron, java, contracts)
}

// compareStorageRowsBucketed performs zero-temp-disk bidirectional verification
// of both 32-byte legacy and 48-byte optimized (proposal 99/102 & TIP-2935)
// contract storage rows via a 4,096-bucket order-independent 256-bit set hash.
// Only buckets whose digest or row count differ are drilled down to emit exact
// key/owner/value diffs.
func (c *comparer) compareStorageRowsBucketed(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore, contracts ethdb.KeyValueStore) error {
	r := StoreResult{Name: "storage-row", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}

	// Build live contract owner prefix map up front so dead SELFDESTRUCT /
	// prior-deployment orphan storage rows left behind by java-tron (which never
	// deletes storage-row on SELFDESTRUCT) are symmetrically excluded and counted
	// in r.Skipped instead of triggering false-positive bucket mismatches.
	owners, err := buildJavaStorageRowOwnerMap(contracts, c.newProgressCounter(&r, "indexing java contract owners"))
	if err != nil {
		return fmt.Errorf("build contract owner map: %w", err)
	}
	var invalidBuckets [numHashBuckets]bool
	gtronHash := newBucketSetHash("storage-row-v1")
	javaHash := newBucketSetHash("storage-row-v1")

	var (
		gtronErr, javaErr  error
		javaOrphanSkipped  uint64
		gtronOrphanSkipped uint64
		wg                 sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		gtronOrphanSkipped, gtronErr = owners.iterate(gtron, func(row rawdb.StateKVLatestRow, invalid bool) error {
			// Count every physical row. Java keys are unique, so duplicates
			// cannot cancel in the additive digest. Force drill-down even
			// for equal bytes when the deployment does not own the key.
			bucket := gtronHash.addKV(row.Key, row.Value)
			if invalid || (len(row.Key) >= storageRowOwnerPrefixBytes && len(owners[storagePrefix(row.Key)]) > 1) {
				invalidBuckets[bucket] = true
			}
			return nil
		})
	}()
	go func() {
		defer wg.Done()
		progress := c.newProgressCounter(&r, "hashing storage-row buckets (4096-way, zero-disk)")
		it := java.NewIterator(nil, nil)
		defer it.Release()
		for it.Next() {
			progress.Add(1)
			k := it.Key()
			if !owners.live(k) {
				javaOrphanSkipped++
				continue
			}
			javaHash.addKV(k, it.Value())
		}
		javaErr = it.Error()
	}()
	wg.Wait()
	if gtronErr != nil {
		return fmt.Errorf("hash gtron storage-row buckets: %w", gtronErr)
	}
	if javaErr != nil {
		return fmt.Errorf("hash java storage-row buckets: %w", javaErr)
	}
	r.Skipped = javaOrphanSkipped

	var mismatchedBuckets []int
	for b := range numHashBuckets {
		if invalidBuckets[b] || javaHash.buckets[b] != gtronHash.buckets[b] {
			mismatchedBuckets = append(mismatchedBuckets, b)
		}
	}
	c.emitProgress(ProgressEvent{
		Phase: "info", Store: "storage-row",
		Detail: fmt.Sprintf("storage-row bucket hash complete java_rows=%d gtron_rows=%d java_orphans_skipped=%d gtron_orphans_skipped=%d mismatched_buckets=%d/%d",
			javaHash.totalCount(), gtronHash.totalCount(), javaOrphanSkipped, gtronOrphanSkipped, len(mismatchedBuckets), numHashBuckets),
	})

	if len(mismatchedBuckets) == 0 {
		total := javaHash.totalCount()
		r.Compared = total
		r.Equal = total
		return nil
	}

	// Account for all buckets that already matched identically.
	mismatchedSet := make([]bool, numHashBuckets)
	for _, b := range mismatchedBuckets {
		mismatchedSet[b] = true
	}
	for b := range numHashBuckets {
		if !mismatchedSet[b] {
			cnt := javaHash.buckets[b].count
			r.Compared += cnt
			r.Equal += cnt
		}
	}

	// Drill down ONLY into mismatched buckets in bounded chunks so memory stays
	// small even if many buckets differ.
	const bucketsPerChunk = 128
	for start := 0; start < len(mismatchedBuckets); start += bucketsPerChunk {
		end := start + bucketsPerChunk
		if end > len(mismatchedBuckets) {
			end = len(mismatchedBuckets)
		}
		chunkSet := make([]bool, numHashBuckets)
		for _, b := range mismatchedBuckets[start:end] {
			chunkSet[b] = true
		}

		gtronRows := make(map[string]storageRow)
		drillStage := fmt.Sprintf("drilling down mismatched storage-row buckets %d..%d/%d", start+1, end, len(mismatchedBuckets))
		gtronDrillProgress := c.newProgressCounter(&r, drillStage+" (gtron)")
		if _, err := owners.iterate(gtron, func(row rawdb.StateKVLatestRow, invalid bool) error {
			if !chunkSet[bucketIndexForKey(row.Key)] {
				return nil
			}
			gtronDrillProgress.Add(1)
			key := string(row.Key)
			if prev, exists := gtronRows[key]; exists {
				gtronRows[key] = prev.duplicate(row.Owner)
			} else {
				gtronRows[key] = newStorageRow(row, invalid)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("drill down gtron storage-row: %w", err)
		}

		javaDrillProgress := c.newProgressCounter(&r, drillStage+" (java)")
		it := java.NewIterator(nil, nil)
		for it.Next() {
			k := it.Key()
			if !owners.live(k) {
				continue
			}
			if !chunkSet[bucketIndexForKey(k)] {
				continue
			}
			javaDrillProgress.Add(1)
			kStr := string(k)
			gRow, ok := gtronRows[kStr]
			if !ok {
				r.MissingGtron++
				if !c.differenceLimitReached("storage-row", "missing_gtron") {
					detail := owners.detail(k, tcommon.Address{}) +
						fmt.Sprintf("java(%s) gtron(missing); row key not found in current ContractStorage generation", byteSideDetail(it.Value()))
					c.addDiff("storage-row", printableKey(k), "missing_gtron", detail)
				}
				continue
			}
			delete(gtronRows, kStr)
			c.compareStorageValue(&r, owners, k, it.Value(), gRow)
		}
		iterErr := it.Error()
		it.Release()
		if iterErr != nil {
			return fmt.Errorf("drill down java storage-row: %w", iterErr)
		}

		for kStr, gRow := range gtronRows {
			c.storageMissingJava(&r, owners, []byte(kStr), gRow)
		}
	}
	return nil
}

func (c *comparer) compareStorageRowsFullIndex(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore, contracts ethdb.KeyValueStore) error {
	r := StoreResult{Name: "storage-row", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	tmpRoot, err := os.MkdirTemp(c.opts.TmpDir, "gtron-db-compare-storage-")
	if err != nil {
		return fmt.Errorf("create storage-row comparison index: %w", err)
	}
	defer os.RemoveAll(tmpRoot)
	index, err := rawdb.NewPebbleDB(filepath.Join(tmpRoot, "rows"), 128, 128)
	if err != nil {
		return fmt.Errorf("open storage-row comparison index: %w", err)
	}
	defer index.Close()
	owners, err := buildJavaStorageRowOwnerMap(contracts, c.newProgressCounter(&r, "indexing java contract owner prefixes"))
	if err != nil {
		return fmt.Errorf("build contract owner map: %w", err)
	}

	// Pebble batches do not expose pending writes. Check both the current
	// batch and the flushed index before inserting another physical key.
	pending := make(map[string]storageRow)
	pendingBytes := 0
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		batch := index.NewBatchWithSize(pendingBytes)
		defer batch.Close()
		for key, row := range pending {
			if err := batch.Put([]byte(key), row.encode()); err != nil {
				return err
			}
		}
		if err := batch.Write(); err != nil {
			return err
		}
		clear(pending)
		pendingBytes = 0
		return nil
	}
	indexProgress := c.newProgressCounter(&r, "building gtron storage index")
	_, err = owners.iterate(gtron, func(row rawdb.StateKVLatestRow, invalid bool) error {
		indexProgress.Add(1)
		key := string(row.Key)
		prev, exists := pending[key]
		if !exists {
			data, found, err := readOptionalKey(index, row.Key)
			if err != nil {
				return err
			}
			if found {
				prev, err = decodeStorageRow(data)
				if err != nil {
					return err
				}
				exists = true
			}
		}
		if exists {
			pending[key] = prev.duplicate(row.Owner)
		} else {
			pending[key] = newStorageRow(row, invalid)
		}
		pendingBytes += len(key) + len(row.Value) + len(pending[key].issue) + 64
		if pendingBytes >= 16<<20 {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return fmt.Errorf("build gtron storage-row index: %w", err)
	}

	// Both sides are now sorted by physical key. Merge without mutating the
	// index or performing another round of random lookups.
	javaProgress := c.newProgressCounter(&r, "comparing java storage rows")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	rows := index.NewIterator(nil, nil)
	defer rows.Release()
	haveRow := rows.Next()
	for ok := it.Next(); ok || haveRow; {
		if ok && !owners.live(it.Key()) {
			r.Skipped++
			ok = it.Next()
			continue
		}
		if !haveRow || (ok && bytes.Compare(it.Key(), rows.Key()) < 0) {
			r.MissingGtron++
			if !c.differenceLimitReached("storage-row", "missing_gtron") {
				detail := owners.detail(it.Key(), tcommon.Address{}) +
					fmt.Sprintf("java(%s) gtron(missing); row key not found in current ContractStorage generation", byteSideDetail(it.Value()))
				c.addDiff("storage-row", printableKey(it.Key()), "missing_gtron", detail)
			}
			ok = it.Next()
			continue
		}
		javaProgress.Add(1)
		row, err := decodeStorageRow(rows.Value())
		if err != nil {
			return err
		}
		if ok && bytes.Equal(it.Key(), rows.Key()) {
			c.compareStorageValue(&r, owners, it.Key(), it.Value(), row)
			ok = it.Next()
		} else {
			c.storageMissingJava(&r, owners, rows.Key(), row)
		}
		haveRow = rows.Next()
	}
	if err := it.Error(); err != nil {
		return err
	}
	return rows.Error()
}

// The temporary index retains the first owner and any detected ownership
// conflict, including conflicts found across separate batch flushes.
func (r storageRow) encode() []byte {
	data := append([]byte(nil), r.owner[:]...)
	data = binary.BigEndian.AppendUint32(data, uint32(len(r.issue)))
	data = append(data, r.issue...)
	return append(data, r.value...)
}

func decodeStorageRow(data []byte) (storageRow, error) {
	const header = tcommon.AddressLength + 4
	if len(data) < header || uint64(binary.BigEndian.Uint32(data[tcommon.AddressLength:])) > uint64(len(data)-header) {
		return storageRow{}, fmt.Errorf("invalid storage-row index entry of %d bytes", len(data))
	}
	end := header + int(binary.BigEndian.Uint32(data[tcommon.AddressLength:]))
	return storageRow{owner: tcommon.BytesToAddress(data[:tcommon.AddressLength]), issue: string(data[header:end]), value: data[end:]}, nil
}

func (c *comparer) compareTreeBlockIndex(sdb *state.StateDB, dp *state.DynamicProperties, java ethdb.KeyValueStore) error {
	type shieldedRootRun struct {
		height uint64
		root   []byte
	}
	var runs []shieldedRootRun
	if java != nil {
		if err := sdb.IterateAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemShielded, rawdb.ShieldedRootChangePrefix(),
			func(key, value []byte) (bool, error) {
				height, err := rawdb.DecodeShieldedRootChangeStateKey(key)
				if err != nil {
					return false, err
				}
				runs = append(runs, shieldedRootRun{height: height, root: append([]byte(nil), value...)})
				return true, nil
			}); err != nil {
			return fmt.Errorf("preload shielded root runs: %w", err)
		}
		sort.Slice(runs, func(i, j int) bool { return runs[i].height < runs[j].height })
	}
	cutHeight := c.opts.Height
	if cutHeight == 0 && dp != nil && dp.LatestBlockHeaderNumber() > 0 {
		cutHeight = uint64(dp.LatestBlockHeaderNumber())
	}
	return c.compareByteStore("tree-block-index", "state-index", java, func(key []byte) ([]byte, bool, error) {
		if len(key) != 8 {
			return nil, false, fmt.Errorf("block number key is %d bytes, want 8", len(key))
		}
		blockNum := binary.BigEndian.Uint64(key)
		if blockNum == 0 || (cutHeight > 0 && blockNum > cutHeight) || len(runs) == 0 {
			return nil, false, nil
		}
		// Find the last run with runs[idx].height <= blockNum.
		idx := sort.Search(len(runs), func(i int) bool { return runs[i].height > blockNum }) - 1
		if idx < 0 {
			return nil, false, nil
		}
		got := runs[idx].root
		return got, len(got) != 0, nil
	})
}

func (c *comparer) compareVotes(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	if err := c.compareProtoStore("votes", "state", java,
		func() proto.Message { return new(corepb.Votes) },
		func(key []byte, _ proto.Message) (proto.Message, bool, error) {
			if len(key) != tcommon.AddressLength {
				return nil, false, fmt.Errorf("voter address is %d bytes, want 21", len(key))
			}
			got := sdb.ReadVotes(tcommon.BytesToAddress(key))
			return got, got != nil, nil
		}); err != nil {
		return err
	}
	if !c.opts.ReverseStores || java == nil || len(c.report.Stores) == 0 {
		return nil
	}
	r := &c.report.Stores[len(c.report.Stores)-1]
	if r.Name != "votes" {
		return nil
	}
	for _, voter := range sdb.ReadVotesIndex() {
		if sdb.ReadVotes(voter) == nil {
			continue
		}
		has, err := java.Has(voter.Bytes())
		if err != nil {
			return err
		}
		if !has {
			r.MissingJava++
			c.addDiff("votes", hex.EncodeToString(voter.Bytes()), "missing_java", "gtron pending votes row has no java votes row")
		}
	}
	return nil
}

func (c *comparer) compareWitnessSchedule(gtron ethdb.KeyValueStore, sdb *state.StateDB, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "witness_schedule", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	encodeAddresses := func(addresses []tcommon.Address) []byte {
		out := make([]byte, 0, len(addresses)*tcommon.AddressLength)
		for _, addr := range addresses {
			out = append(out, addr.Bytes()...)
		}
		return out
	}
	progress := c.newProgressCounter(&r, "comparing java rows")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		key := append([]byte(nil), it.Key()...)
		val := append([]byte(nil), it.Value()...)
		var addresses []tcommon.Address
		switch string(key) {
		case "active_witnesses":
			var err error
			addresses, _, err = sdb.ReadActiveWitnessesStrict()
			if err != nil {
				return fmt.Errorf("read gtron active_witnesses: %w", err)
			}
		case "current_shuffled_witnesses":
			// Removed from java-tron in commit fb5dc23552 (2019-09-30, deleting
			// WitnessController.java). Modern java-tron v3.7..v4.8.3 and go-tron
			// never write this key; in-place-upgraded 2018 mainnet snapshots
			// still retain the frozen genesis witness list.
			if len(val) == 0 || len(val)%tcommon.AddressLength != 0 {
				r.Invalid++
				c.addDiff("witness_schedule", printableKey(key), "invalid_java",
					fmt.Sprintf("witness_schedule value has %d bytes, want positive multiple of %d", len(val), tcommon.AddressLength))
				continue
			}
			addresses = rawdb.ReadShuffledWitnesses(gtron)
			if len(addresses) == 0 {
				r.Skipped++
				continue
			}
		case "previous_shuffled_witnesses":
			addresses = rawdb.ReadPreviousShuffledWitnesses(gtron)
			if _, overlay := gtron.(*OverlayKV); overlay && len(addresses) == 0 {
				// The flat maintenance record is unavailable after a rewind.
				r.Skipped++
				continue
			}
		default:
			r.Invalid++
			c.addDiff("witness_schedule", printableKey(key), "invalid_java_key",
				fmt.Sprintf("unknown witness schedule key %q", key))
			continue
		}
		if len(addresses) == 0 {
			r.MissingGtron++
			c.addDiff("witness_schedule", printableKey(key), "missing_gtron", "corresponding gtron state row not found")
			continue
		}
		got := encodeAddresses(addresses)
		r.Compared++
		if bytes.Equal(val, got) {
			r.Equal++
		} else {
			r.Different++
			c.addByteDiff("witness_schedule", printableKey(key), val, got)
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	if err := sdb.Error(); err != nil {
		return fmt.Errorf("compare gtron witness_schedule state: %w", err)
	}
	return nil
}

func (c *comparer) compareZKProofs(sdb *state.StateDB, java ethdb.KeyValueStore) error {
	return c.compareByteStore("zkProof", "state-cache", java, func(key []byte) ([]byte, bool, error) {
		value, ok := sdb.ReadZKProofResult(key)
		if !ok {
			return nil, false, nil
		}
		if value {
			return []byte{1}, true, nil
		}
		return []byte{0}, true, nil
	})
}
