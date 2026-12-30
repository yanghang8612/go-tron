package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"sort"
	"strconv"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// inclusiveIDs stops before incrementing MaxInt64, including on continue.
func inclusiveIDs(first, last int64) iter.Seq[int64] {
	return func(yield func(int64) bool) {
		for id := first; id <= last; id++ {
			if !yield(id) || id == last {
				return
			}
		}
	}
}
func sortLegacyAssets(assets []*contractpb.AssetIssueContract) {
	sort.SliceStable(assets, func(i, j int) bool { return bytes.Compare(assets[i].Name, assets[j].Name) < 0 })
}

// ErrNonUniqueAsset mirrors java-tron Wallet.getAssetIssueByName throwing
// NonUniqueObjectException when multiple TRC-10 assets match the requested
// name or canonical numeric ID under AllowSameTokenName.
var ErrNonUniqueAsset = errors.New("To get more than one asset, please use getAssetIssueById syntax")

// ParseCanonicalAssetID parses name as a canonical positive decimal TRC-10
// asset ID, matching java-tron's exact byte-key lookup against
// String.valueOf(id) in AssetIssueV2Store (rejecting leading zeros such as
// "01000001", leading '+', signs, or whitespace).
func ParseCanonicalAssetID(name []byte) (int64, bool) {
	if len(name) == 0 || name[0] < '1' || name[0] > '9' {
		return 0, false
	}
	id, err := strconv.ParseInt(string(name), 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	if strconv.FormatInt(id, 10) != string(name) {
		return 0, false
	}
	return id, true
}

// Strict and historical asset accessors are kept separate from asset_store.go
// so the sync hot path can retain its specialized low-allocation decoder while
// API/archive paths surface malformed rows instead of folding them into misses.
func (s *StateDB) readAssetMetaStrict(key []byte, context string) (*contractpb.AssetIssueContract, bool, error) {
	raw, ok, err := s.systemKVGetForDecoding(kvdomains.SystemAsset, key)
	if err != nil || !ok {
		return nil, ok, err
	}
	c, err := decodeAssetIssue(raw)
	if err != nil {
		return nil, true, fmt.Errorf("decode %s: %w", context, err)
	}
	if hotKey := s.assetBandwidthKey(key); hotKey != nil {
		hotRaw, hotOK, hotErr := s.systemKVGetForDecoding(kvdomains.SystemAsset, hotKey)
		if hotErr != nil {
			return nil, true, hotErr
		}
		if hotOK {
			usage, latest, err := decodeAssetBandwidth(hotRaw)
			if err != nil {
				return nil, true, fmt.Errorf("decode %s bandwidth: %w", context, err)
			}
			c.PublicFreeAssetNetUsage, c.PublicLatestFreeNetTime = usage, latest
		}
	}
	return c, true, nil
}

func (s *StateDB) ReadAssetIssueStrict(tokenID int64) (*contractpb.AssetIssueContract, bool, error) {
	return s.readAssetMetaStrict(assetIDKey(assetV2Tag, tokenID), fmt.Sprintf("asset issue id %d", tokenID))
}

func (s *StateDB) ReadAssetIssueByNameStrict(name []byte) (*contractpb.AssetIssueContract, bool, error) {
	return s.readAssetMetaStrict(s.assetBytesKey(assetLegacyTag, name), fmt.Sprintf("legacy asset issue name %q", string(name)))
}

func (s *StateDB) readAssetScalarStrict(key []byte, context string) (int64, bool, error) {
	raw, ok, err := s.systemKVGetForDecoding(kvdomains.SystemAsset, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	if len(raw) != 8 {
		return 0, true, fmt.Errorf("decode %s: value length %d, want 8", context, len(raw))
	}
	return int64(binary.BigEndian.Uint64(raw)), true, nil
}

func (s *StateDB) ReadAssetNameIndexStrict(name []byte) (int64, bool, error) {
	return s.readAssetScalarStrict(s.assetBytesKey(assetNameIndexTag, name), fmt.Sprintf("asset name index %q", string(name)))
}

func (s *StateDB) ReadAssetOwnerIndexStrict(ownerAddr []byte) (int64, bool, error) {
	return s.readAssetScalarStrict(s.assetBytesKey(assetOwnerIndexTag, ownerAddr), fmt.Sprintf("asset owner index %x", ownerAddr))
}

func (s *StateDB) ReadAssetIssueTimeStrict(tokenID int64) (int64, bool, error) {
	return s.readAssetScalarStrict(assetIDKey(assetIssueTimeTag, tokenID), fmt.Sprintf("asset issue time %d", tokenID))
}

func (s *StateDB) ListAssetsV2Strict(firstTokenID, latestTokenID int64) ([]*contractpb.AssetIssueContract, error) {
	var out []*contractpb.AssetIssueContract
	for id := range inclusiveIDs(firstTokenID, latestTokenID) {
		asset, ok, err := s.ReadAssetIssueStrict(id)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, asset)
		}
	}
	return out, nil
}

// ListAssetsV2ByNameStrict scans V2 TRC-10 assets [firstTokenID, latestTokenID]
// for exact name matches, validating each metadata row before filtering.
func (s *StateDB) ListAssetsV2ByNameStrict(firstTokenID, latestTokenID int64, name []byte) ([]*contractpb.AssetIssueContract, error) {
	var out []*contractpb.AssetIssueContract
	for id := range inclusiveIDs(firstTokenID, latestTokenID) {
		key := assetIDKey(assetV2Tag, id)
		raw, ok, err := s.systemKVGetForDecoding(kvdomains.SystemAsset, key)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		c, err := decodeAssetIssue(raw)
		if err != nil {
			return nil, fmt.Errorf("decode asset issue id %d: %w", id, err)
		}
		if !bytes.Equal(c.Name, name) {
			continue
		}
		if hotKey := s.assetBandwidthKey(key); hotKey != nil {
			hotRaw, hotOK, hotErr := s.systemKVGetForDecoding(kvdomains.SystemAsset, hotKey)
			if hotErr != nil {
				return nil, hotErr
			}
			if hotOK {
				usage, latest, err := decodeAssetBandwidth(hotRaw)
				if err != nil {
					return nil, fmt.Errorf("decode asset issue id %d bandwidth: %w", id, err)
				}
				c.PublicFreeAssetNetUsage, c.PublicLatestFreeNetTime = usage, latest
			}
		}
		out = append(out, c)
	}
	return out, nil
}

// FindAssetIssueV2ByNameStrict resolves a unique V2 TRC-10 asset by exact Name
// or canonical numeric ID at head, mirroring java-tron Wallet.getAssetIssueByName
// (returning ErrNonUniqueAsset when >1 distinct assets match).
func (s *StateDB) FindAssetIssueV2ByNameStrict(firstTokenID, latestTokenID int64, name []byte) (*contractpb.AssetIssueContract, error) {
	var (
		match   *contractpb.AssetIssueContract
		matchID int64
	)
	for id := range inclusiveIDs(firstTokenID, latestTokenID) {
		asset, ok, err := s.ReadAssetIssueStrict(id)
		if err != nil {
			return nil, err
		}
		if !ok || !bytes.Equal(asset.Name, name) {
			continue
		}
		if match != nil {
			return nil, ErrNonUniqueAsset
		}
		match = asset
		matchID = id
	}
	if id, ok := ParseCanonicalAssetID(name); ok {
		asset, found, err := s.ReadAssetIssueStrict(id)
		if err != nil {
			return nil, err
		}
		if found && asset != nil {
			if match != nil && matchID != id {
				return nil, ErrNonUniqueAsset
			}
			match = asset
		}
	}
	return match, nil
}

func (s *StateDB) ListAssetsLegacyStrict(firstTokenID, latestTokenID int64) ([]*contractpb.AssetIssueContract, error) {
	var out []*contractpb.AssetIssueContract
	for id := range inclusiveIDs(firstTokenID, latestTokenID) {
		v2, ok, err := s.ReadAssetIssueStrict(id)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		legacy, ok, err := s.ReadAssetIssueByNameStrict(v2.Name)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, legacy)
		}
	}
	sortLegacyAssets(out)
	return out, nil
}

func (r *PersistentHistoryReader) readAssetMetaAt(key []byte, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, key, blockNum)
	if err != nil || !ok {
		return nil, err
	}
	c, err := decodeAssetIssue(raw)
	if err != nil {
		return nil, fmt.Errorf("decode asset metadata at block %d: %w", blockNum, err)
	}
	if hotKey := assetBandwidthKey(key); hotKey != nil {
		hotRaw, hotOK, hotErr := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, hotKey, blockNum)
		if hotErr != nil {
			return nil, hotErr
		}
		if hotOK {
			usage, latest, err := decodeAssetBandwidth(hotRaw)
			if err != nil {
				return nil, fmt.Errorf("decode asset bandwidth at block %d: %w", blockNum, err)
			}
			c.PublicFreeAssetNetUsage, c.PublicLatestFreeNetTime = usage, latest
		}
	}
	return c, nil
}

func (r *PersistentHistoryReader) AssetIssueAt(tokenID int64, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	return r.readAssetMetaAt(assetIDKey(assetV2Tag, tokenID), blockNum)
}

func (r *PersistentHistoryReader) AssetIssueByNameAt(name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	return r.readAssetMetaAt(assetBytesKey(assetLegacyTag, name), blockNum)
}

func (r *PersistentHistoryReader) AssetOwnerIndexAt(ownerAddr []byte, blockNum uint64) (int64, bool, error) {
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetBytesKey(assetOwnerIndexTag, ownerAddr), blockNum)
	if err != nil || !ok {
		return 0, false, err
	}
	if len(raw) != 8 {
		return 0, false, fmt.Errorf("decode asset owner index at block %d: value length %d, want 8", blockNum, len(raw))
	}
	return int64(binary.BigEndian.Uint64(raw[:8])), true, nil
}

// HistoricalAssetMeta pairs a decoded historical AssetIssueContract metadata
// row with its canonical token ID so callers can sort/paginate before fetching
// per-asset bandwidth rows only for the returned slice.
type HistoricalAssetMeta struct {
	TokenID int64
	Asset   *contractpb.AssetIssueContract
}

func assetChunkEnd(chunkStart, latestTokenID int64) int64 {
	if chunkStart >= latestTokenID || uint64(latestTokenID)-uint64(chunkStart) < historyKVBatchChunkSize-1 {
		return latestTokenID
	}
	return chunkStart + historyKVBatchChunkSize - 1
}

func (r *PersistentHistoryReader) readAssetsV2ChunkAt(fromID, toID int64, includeBandwidth bool, blockNum uint64) ([]HistoricalAssetMeta, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	count := int(toID - fromID + 1)
	metaKeys := make([][]byte, count)
	for i := 0; i < count; i++ {
		metaKeys[i] = assetIDKey(assetV2Tag, fromID+int64(i))
	}
	metaVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, metaKeys, blockNum)
	if err != nil {
		return nil, err
	}
	entries := make([]HistoricalAssetMeta, 0, len(metaVals))
	var hotKeys [][]byte
	if includeBandwidth {
		hotKeys = make([][]byte, 0, len(metaVals))
	}
	for i := 0; i < count; i++ {
		raw, ok := metaVals[string(metaKeys[i])]
		if !ok {
			continue
		}
		c, err := decodeAssetIssue(raw)
		if err != nil {
			return nil, fmt.Errorf("decode asset metadata at block %d: %w", blockNum, err)
		}
		id := fromID + int64(i)
		entries = append(entries, HistoricalAssetMeta{TokenID: id, Asset: c})
		if includeBandwidth {
			hotKeys = append(hotKeys, assetIDKey(assetV2BandwidthTag, id))
		}
	}
	if includeBandwidth && len(hotKeys) > 0 {
		hotVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, hotKeys, blockNum)
		if err != nil {
			return nil, err
		}
		for i, hotKey := range hotKeys {
			hotRaw, hotOK := hotVals[string(hotKey)]
			if !hotOK {
				continue
			}
			usage, latest, err := decodeAssetBandwidth(hotRaw)
			if err != nil {
				return nil, fmt.Errorf("decode asset bandwidth at block %d: %w", blockNum, err)
			}
			entries[i].Asset.PublicFreeAssetNetUsage, entries[i].Asset.PublicLatestFreeNetTime = usage, latest
		}
	}
	return entries, nil
}

func (r *PersistentHistoryReader) listAssetsV2MetaEntriesAt(firstTokenID, latestTokenID int64, includeBandwidth bool, blockNum uint64) ([]HistoricalAssetMeta, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	var out []HistoricalAssetMeta
	for chunkStart := firstTokenID; chunkStart <= latestTokenID; {
		chunkEnd := assetChunkEnd(chunkStart, latestTokenID)
		chunk, err := r.readAssetsV2ChunkAt(chunkStart, chunkEnd, includeBandwidth, blockNum)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk...)
		if chunkEnd == latestTokenID {
			break
		}
		chunkStart = chunkEnd + 1
	}
	return out, nil
}

func (r *PersistentHistoryReader) ListAssetsV2At(firstTokenID, latestTokenID int64, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	entries, err := r.listAssetsV2MetaEntriesAt(firstTokenID, latestTokenID, true, blockNum)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]*contractpb.AssetIssueContract, len(entries))
	for i, e := range entries {
		out[i] = e.Asset
	}
	return out, nil
}

// ListAssetsV2ByNameAt scans historical V2 TRC-10 assets [firstTokenID, latestTokenID]
// at blockNum, decoding bandwidth only for matched assets.
func (r *PersistentHistoryReader) ListAssetsV2ByNameAt(firstTokenID, latestTokenID int64, name []byte, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	var out []*contractpb.AssetIssueContract
	for chunkStart := firstTokenID; chunkStart <= latestTokenID; {
		if err := r.contextError(); err != nil {
			return nil, err
		}
		chunkEnd := assetChunkEnd(chunkStart, latestTokenID)
		count := int(chunkEnd - chunkStart + 1)
		metaKeys := make([][]byte, count)
		for i := 0; i < count; i++ {
			metaKeys[i] = assetIDKey(assetV2Tag, chunkStart+int64(i))
		}
		metaVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, metaKeys, blockNum)
		if err != nil {
			return nil, err
		}
		var (
			matchedAssets []*contractpb.AssetIssueContract
			hotKeys       [][]byte
		)
		for i := 0; i < count; i++ {
			raw, ok := metaVals[string(metaKeys[i])]
			if !ok {
				continue
			}
			c, err := decodeAssetIssue(raw)
			if err != nil {
				return nil, fmt.Errorf("decode asset metadata at block %d: %w", blockNum, err)
			}
			if !bytes.Equal(c.Name, name) {
				continue
			}
			id := chunkStart + int64(i)
			matchedAssets = append(matchedAssets, c)
			hotKeys = append(hotKeys, assetIDKey(assetV2BandwidthTag, id))
		}
		if len(hotKeys) > 0 {
			hotVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, hotKeys, blockNum)
			if err != nil {
				return nil, err
			}
			for i, hotKey := range hotKeys {
				hotRaw, hotOK := hotVals[string(hotKey)]
				if !hotOK {
					continue
				}
				usage, latest, err := decodeAssetBandwidth(hotRaw)
				if err != nil {
					return nil, fmt.Errorf("decode asset bandwidth at block %d: %w", blockNum, err)
				}
				matchedAssets[i].PublicFreeAssetNetUsage, matchedAssets[i].PublicLatestFreeNetTime = usage, latest
			}
		}
		out = append(out, matchedAssets...)
		if chunkEnd == latestTokenID {
			break
		}
		chunkStart = chunkEnd + 1
	}
	return out, nil
}

func (r *PersistentHistoryReader) ListAssetsV2MetaAt(firstTokenID, latestTokenID int64, blockNum uint64) ([]HistoricalAssetMeta, error) {
	return r.listAssetsV2MetaEntriesAt(firstTokenID, latestTokenID, false, blockNum)
}

func (r *PersistentHistoryReader) listAssetsLegacyEntriesAt(firstTokenID, latestTokenID int64, includeBandwidth bool, blockNum uint64) ([]HistoricalAssetMeta, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	var out []HistoricalAssetMeta
	for chunkStart := firstTokenID; chunkStart <= latestTokenID; {
		chunkEnd := assetChunkEnd(chunkStart, latestTokenID)
		v2Chunk, err := r.readAssetsV2ChunkAt(chunkStart, chunkEnd, includeBandwidth, blockNum)
		if err != nil {
			return nil, err
		}
		if len(v2Chunk) > 0 {
			legacyKeys := make([][]byte, len(v2Chunk))
			for i, e := range v2Chunk {
				legacyKeys[i] = assetBytesKey(assetLegacyTag, e.Asset.Name)
			}
			legacyVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, legacyKeys, blockNum)
			if err != nil {
				return nil, err
			}
			legacyEntries := make([]HistoricalAssetMeta, 0, len(legacyVals))
			var hotKeys [][]byte
			if includeBandwidth {
				hotKeys = make([][]byte, 0, len(legacyVals))
			}
			for i, e := range v2Chunk {
				raw, ok := legacyVals[string(legacyKeys[i])]
				if !ok {
					continue
				}
				c, err := decodeAssetIssue(raw)
				if err != nil {
					return nil, fmt.Errorf("decode asset metadata at block %d: %w", blockNum, err)
				}
				legacyEntries = append(legacyEntries, HistoricalAssetMeta{TokenID: e.TokenID, Asset: c})
				if includeBandwidth {
					hotKeys = append(hotKeys, assetBytesKey(assetLegacyBandwidthTag, e.Asset.Name))
				}
			}
			if includeBandwidth && len(hotKeys) > 0 {
				hotVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, hotKeys, blockNum)
				if err != nil {
					return nil, err
				}
				for i, hotKey := range hotKeys {
					hotRaw, hotOK := hotVals[string(hotKey)]
					if !hotOK {
						continue
					}
					usage, latest, err := decodeAssetBandwidth(hotRaw)
					if err != nil {
						return nil, fmt.Errorf("decode asset bandwidth at block %d: %w", blockNum, err)
					}
					legacyEntries[i].Asset.PublicFreeAssetNetUsage, legacyEntries[i].Asset.PublicLatestFreeNetTime = usage, latest
				}
			}
			out = append(out, legacyEntries...)
		}
		if chunkEnd == latestTokenID {
			break
		}
		chunkStart = chunkEnd + 1
	}
	return out, nil
}

func (r *PersistentHistoryReader) ListAssetsLegacyAt(firstTokenID, latestTokenID int64, blockNum uint64) ([]*contractpb.AssetIssueContract, error) {
	entries, err := r.listAssetsLegacyEntriesAt(firstTokenID, latestTokenID, true, blockNum)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]*contractpb.AssetIssueContract, len(entries))
	for i, e := range entries {
		out[i] = e.Asset
	}
	sortLegacyAssets(out)
	return out, nil
}

func (r *PersistentHistoryReader) ListAssetsLegacyMetaAt(firstTokenID, latestTokenID int64, blockNum uint64) ([]HistoricalAssetMeta, error) {
	return r.listAssetsLegacyEntriesAt(firstTokenID, latestTokenID, false, blockNum)
}

// PopulateAssetsBandwidthAt batch-loads PublicFreeAssetNetUsage and
// PublicLatestFreeNetTime for the given historical asset entries in chunks.
func (r *PersistentHistoryReader) PopulateAssetsBandwidthAt(entries []HistoricalAssetMeta, v2 bool, blockNum uint64) error {
	if err := r.contextError(); err != nil {
		return err
	}
	for start := 0; start < len(entries); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return err
		}
		end := min(len(entries), start+historyKVBatchChunkSize)
		chunk := entries[start:end]
		hotKeys := make([][]byte, len(chunk))
		for i, e := range chunk {
			if v2 {
				hotKeys[i] = assetIDKey(assetV2BandwidthTag, e.TokenID)
			} else {
				hotKeys[i] = assetBytesKey(assetLegacyBandwidthTag, e.Asset.Name)
			}
		}
		hotVals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, hotKeys, blockNum)
		if err != nil {
			return err
		}
		for i, hotKey := range hotKeys {
			hotRaw, hotOK := hotVals[string(hotKey)]
			if !hotOK {
				continue
			}
			usage, latest, err := decodeAssetBandwidth(hotRaw)
			if err != nil {
				return fmt.Errorf("decode asset bandwidth at block %d: %w", blockNum, err)
			}
			chunk[i].Asset.PublicFreeAssetNetUsage, chunk[i].Asset.PublicLatestFreeNetTime = usage, latest
		}
	}
	return nil
}

// FindAssetIssueV2ByNameAt resolves a unique V2 TRC-10 asset by exact Name (or
// canonical numeric ID fallback) at blockNum in bounded metadata-only chunks.
// Mirrors java-tron Wallet.getAssetIssueByName: if two distinct assets match
// name (or name and canonical ID resolve to different assets), returns
// ErrNonUniqueAsset immediately without scanning remaining chunks, and fetches
// the hot bandwidth row only for the unique surviving match.
func (r *PersistentHistoryReader) FindAssetIssueV2ByNameAt(firstTokenID, latestTokenID int64, name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	var (
		match      *contractpb.AssetIssueContract
		matchID    int64
		hasMatchBW bool
	)
	for chunkStart := firstTokenID; chunkStart <= latestTokenID; {
		chunkEnd := assetChunkEnd(chunkStart, latestTokenID)
		chunk, err := r.readAssetsV2ChunkAt(chunkStart, chunkEnd, false, blockNum)
		if err != nil {
			return nil, err
		}
		for _, e := range chunk {
			if !bytes.Equal(e.Asset.Name, name) {
				continue
			}
			if match != nil {
				return nil, ErrNonUniqueAsset
			}
			match = e.Asset
			matchID = e.TokenID
		}
		if chunkEnd == latestTokenID {
			break
		}
		chunkStart = chunkEnd + 1
	}
	if id, ok := ParseCanonicalAssetID(name); ok {
		asset, err := r.AssetIssueAt(id, blockNum)
		if err != nil {
			return nil, fmt.Errorf("read asset issue id %d at block %d: %w", id, blockNum, err)
		}
		if asset != nil {
			if match != nil && matchID != id {
				return nil, ErrNonUniqueAsset
			}
			match = asset
			hasMatchBW = true
		}
	}
	if match != nil && !hasMatchBW {
		hotRaw, hotOK, hotErr := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetIDKey(assetV2BandwidthTag, matchID), blockNum)
		if hotErr != nil {
			return nil, hotErr
		}
		if hotOK {
			usage, latest, err := decodeAssetBandwidth(hotRaw)
			if err != nil {
				return nil, fmt.Errorf("decode asset bandwidth at block %d: %w", blockNum, err)
			}
			match.PublicFreeAssetNetUsage, match.PublicLatestFreeNetTime = usage, latest
		}
	}
	return match, nil
}

// AssetFreeNetLimitsAt batch-reads FreeAssetNetLimit for many TRC-10 asset
// keys at blockNum in chunks, skipping mutable public-bandwidth rows because
// FreeAssetNetLimit lives solely in immutable issuance metadata.
func (r *PersistentHistoryReader) AssetFreeNetLimitsAt(keys []string, v2 bool, blockNum uint64) (map[string]int64, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	limits := make(map[string]int64, len(keys))
	if r == nil || len(keys) == 0 {
		return limits, nil
	}
	type reqKey struct {
		logical string
		kvKey   []byte
	}
	reqs := make([]reqKey, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		if v2 {
			id, err := strconv.ParseInt(k, 10, 64)
			if err != nil {
				limits[k] = 0
				continue
			}
			reqs = append(reqs, reqKey{logical: k, kvKey: assetIDKey(assetV2Tag, id)})
		} else {
			reqs = append(reqs, reqKey{logical: k, kvKey: assetBytesKey(assetLegacyTag, []byte(k))})
		}
	}
	for start := 0; start < len(reqs); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return nil, err
		}
		end := min(len(reqs), start+historyKVBatchChunkSize)
		chunk := reqs[start:end]
		kvKeys := make([][]byte, len(chunk))
		for i, req := range chunk {
			kvKeys[i] = req.kvKey
		}
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemAsset, kvKeys, blockNum)
		if err != nil {
			return nil, err
		}
		for _, req := range chunk {
			raw, ok := vals[string(req.kvKey)]
			if !ok || len(raw) == 0 {
				limits[req.logical] = 0
				continue
			}
			c, err := decodeAssetIssue(raw)
			if err != nil {
				return nil, fmt.Errorf("decode asset metadata at block %d: %w", blockNum, err)
			}
			limits[req.logical] = c.GetFreeAssetNetLimit()
		}
	}
	return limits, nil
}
