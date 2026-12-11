package state

import (
	"bytes"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type legacyDelegationPages struct{ from, to [][][]byte }

// ReadPagedDelegationIndex reconstructs an aggregate index from a consistent
// generic KV view. The same helper serves current and historical state.
func ReadPagedDelegationIndex(account []byte, get func([]byte) ([]byte, bool, error)) (*corepb.DelegatedResourceAccountIndex, bool, error) {
	record, _, exists, err := readPagedDelegationIndex(account, get)
	return record, exists, err
}

func readPagedDelegationPages(account []byte, get func([]byte) ([]byte, bool, error)) (*corepb.DelegatedResourceAccountIndex, legacyDelegationPages, int, bool, error) {
	var pages legacyDelegationPages
	data, exists, err := get(rawdb.DrAccountIndexLegacyStateKey(account))
	if err != nil || !exists {
		return nil, pages, 0, exists, err
	}
	record, fromCount, toCount, err := statecodec.UnmarshalDelegationDescriptor(data)
	if err != nil {
		return nil, pages, 0, true, fmt.Errorf("decode dr account index legacy: %w", err)
	}
	totalEntries := 0
	for _, dir := range []struct {
		incoming bool
		count    uint64
		pages    *[][][]byte
	}{{true, fromCount, &pages.from}, {false, toCount, &pages.to}} {
		entries := 0
		for i := uint64(0); i < dir.count; i++ {
			data, ok, err := get(rawdb.DrAccountIndexLegacyPageStateKey(account, dir.incoming, i))
			if err != nil {
				return nil, pages, 0, true, err
			}
			if !ok {
				return nil, pages, 0, true, fmt.Errorf("delegation page missing (account=%x incoming=%v page=%d)", account, dir.incoming, i)
			}
			list, err := statecodec.UnmarshalDelegationPage(data)
			if err != nil {
				return nil, pages, 0, true, fmt.Errorf("decode delegation page %d: %w", i, err)
			}
			// Include one spare header and reject arithmetic overflow before
			// accumulating counts or computing the aggregate allocation size.
			maxEntries := int(^uint(0)>>1)/24 - 1
			if len(list) > maxEntries-entries {
				return nil, pages, 0, true, fmt.Errorf("delegation index entry count overflows addressable memory")
			}
			*dir.pages = append(*dir.pages, list)
			entries += len(list)
		}
		totalEntries += entries
	}
	return record, pages, totalEntries, true, nil
}

func readPagedDelegationIndex(account []byte, get func([]byte) ([]byte, bool, error)) (*corepb.DelegatedResourceAccountIndex, legacyDelegationPages, bool, error) {
	record, pages, _, exists, err := readPagedDelegationPages(account, get)
	if err != nil || !exists {
		return nil, pages, exists, err
	}
	for _, dir := range []struct {
		pages [][][]byte
		list  *[][]byte
	}{{pages.from, &record.FromAccounts}, {pages.to, &record.ToAccounts}} {
		entries := 0
		for _, page := range dir.pages {
			entries += len(page)
		}
		if entries != 0 {
			// Count actual decoded entries, including interior empty pages. Do
			// not reserve from the untrusted descriptor's page count.
			*dir.list = make([][]byte, entries, entries+1)
			offset := 0
			for _, page := range dir.pages {
				offset += copy((*dir.list)[offset:], page)
			}
		}
	}
	return record, pages, true, nil
}

func splitLegacyDelegationPages(record *corepb.DelegatedResourceAccountIndex) legacyDelegationPages {
	split := func(list [][]byte) [][][]byte {
		var out [][][]byte
		for len(list) != 0 {
			count := min(len(list), statecodec.DelegationPageEntries)
			// Own page headers: removals must never mutate the materialized list headers.
			out = append(out, append([][]byte(nil), list[:count]...))
			list = list[count:]
		}
		return out
	}
	return legacyDelegationPages{from: split(record.FromAccounts), to: split(record.ToAccounts)}
}

func (s *StateDB) writeLegacyDelegationDescriptor(e *legacyDelegationEntry) error {
	data, err := statecodec.MarshalDelegationDescriptor(e.record, uint64(len(e.pages.from)), uint64(len(e.pages.to)))
	if err != nil {
		return err
	}
	return s.writeSystemDelegation([]byte(e.key), data)
}

func (s *StateDB) deleteDrAccountIndexLegacy(account []byte) error {
	// Read only the small descriptor to obtain page counts instead of loading
	// and decoding every page into legacyDelegationCache right before deleting
	// them (which otherwise causes transient CPU/heap spikes during post-Proposal-69
	// ConvertDrAccountIndexLegacy bursts at #50M-#88M+).
	descKey := rawdb.DrAccountIndexLegacyStateKey(account)
	data, exists, err := s.readSystemDelegationWithError(descKey)
	if err != nil || !exists {
		return err
	}
	_, fromCount, toCount, err := statecodec.UnmarshalDelegationDescriptor(data)
	if err != nil {
		return fmt.Errorf("decode dr account index legacy: %w", err)
	}
	for _, dir := range []struct {
		incoming bool
		count    uint64
	}{{true, fromCount}, {false, toCount}} {
		for i := uint64(0); i < dir.count; i++ {
			if err := s.deleteSystemDelegation(rawdb.DrAccountIndexLegacyPageStateKey(account, dir.incoming, i)); err != nil {
				return err
			}
		}
	}
	return s.deleteSystemDelegation(descKey)
}

func (s *StateDB) writeLegacyDelegationPage(e *legacyDelegationEntry, incoming bool, page int, list [][]byte) error {
	encoded, err := statecodec.MarshalDelegationPage(list)
	if err != nil {
		return err
	}
	account := []byte(e.key)[len(rawdb.DrAccountIndexLegacyStateKey(nil)):]
	return s.writeSystemDelegation(rawdb.DrAccountIndexLegacyPageStateKey(account, incoming, uint64(page)), encoded)
}

// Page reads participate in optimistic transaction dependencies even on cache
// hits; generic page mutation invalidates the complete decoded anchor.
func (s *StateDB) recordLegacyDelegationPageReads(e *legacyDelegationEntry) {
	if s.transactionAccess == nil {
		return
	}
	account := []byte(e.key)[len(rawdb.DrAccountIndexLegacyStateKey(nil)):]
	for _, dir := range []struct {
		incoming bool
		pages    [][][]byte
	}{{true, e.pages.from}, {false, e.pages.to}} {
		for i := range dir.pages {
			s.recordAccountKVRead(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyPageStateKey(account, dir.incoming, uint64(i)))
		}
	}
}

func removeDelegationAccountSinglePass(list [][]byte, target []byte) ([][]byte, int) {
	for i, addr := range list {
		if !bytes.Equal(addr, target) {
			continue
		}
		out := list[:i]
		removed := 1
		for _, rest := range list[i+1:] {
			if bytes.Equal(rest, target) {
				removed++
				continue
			}
			out = append(out, rest)
		}
		return out, removed
	}
	return list, 0
}

// Keep append/remove semantics local to the touched pages. When pageHint >= 0
// identifies the unique page containing peer (from the O(1) page-indexed
// membership set), removal visits only that single page instead of scanning
// every page in the index. Duplicates across multiple pages (pageHint < 0)
// rewrite each page that actually contained the peer and preserve all others.
func (s *StateDB) changeLegacyDelegationPages(e *legacyDelegationEntry, peer []byte, incoming, remove bool, pageHint int32) (writtenPage int, removedTotal int, err error) {
	pages := &e.pages.to
	if incoming {
		pages = &e.pages.from
	}
	if remove {
		var changedBuf [1]int
		changed := changedBuf[:0]
		if pageHint >= 0 && int(pageHint) < len(*pages) {
			i := int(pageHint)
			page := (*pages)[i]
			next, removed := removeDelegationAccountSinglePass(page, peer)
			if removed > 0 {
				clear(page[len(next):])
				(*pages)[i] = next
				changed = append(changed, i)
				removedTotal = removed
			}
		}
		if removedTotal == 0 {
			for i, page := range *pages {
				if pageHint >= 0 && i == int(pageHint) {
					continue
				}
				next, removed := removeDelegationAccountSinglePass(page, peer)
				if removed == 0 {
					continue
				}
				clear(page[len(next):])
				(*pages)[i] = next
				changed = append(changed, i)
				removedTotal += removed
			}
		}
		// Trailing empties have no order significance. Reclaim them immediately;
		// interior empty pages keep their IDs so unrelated pages never move.
		for len(*pages) > 0 && len((*pages)[len(*pages)-1]) == 0 {
			i := len(*pages) - 1
			account := []byte(e.key)[len(rawdb.DrAccountIndexLegacyStateKey(nil)):]
			if err := s.deleteSystemDelegation(rawdb.DrAccountIndexLegacyPageStateKey(account, incoming, uint64(i))); err != nil {
				return -1, removedTotal, err
			}
			(*pages)[i] = nil
			*pages = (*pages)[:i]
		}
		for _, i := range changed {
			if i < len(*pages) {
				if err := s.writeLegacyDelegationPage(e, incoming, i, (*pages)[i]); err != nil {
					return -1, removedTotal, err
				}
			}
		}
		return -1, removedTotal, nil
	}

	if len(*pages) == 0 || len((*pages)[len(*pages)-1]) == statecodec.DelegationPageEntries {
		oldCap := cap(*pages)
		*pages = append(*pages, nil)
		e.charge += (cap(*pages)-oldCap)*24 + 15
	}
	i := len(*pages) - 1
	oldCap := cap((*pages)[i])
	ownedPeer := bytes.Clone(peer)
	(*pages)[i] = append((*pages)[i], ownedPeer)
	e.charge += cap(ownedPeer) + 10 + (cap((*pages)[i])-oldCap)*24
	return i, 0, s.writeLegacyDelegationPage(e, incoming, i, (*pages)[i])
}
