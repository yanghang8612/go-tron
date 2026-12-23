package snapshots

import (
	"crypto/sha256"
	"hash"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	maxHistoryCompressionWorkers     = 4
	maxIdleHistoryCompressionWorkers = 8
	cbCacheBlocks                    = 32
)

// Shared zstd encoder/decoder. klauspost's EncodeAll/DecodeAll are documented
// safe for concurrent use; the decoder is built with concurrency 0 so DecodeAll
// stays single-allocation per call and goroutine-safe.
var (
	cbEnc           *zstd.Encoder
	cbDec           *zstd.Decoder
	cbInit          sync.Once
	cbInitErr       error
	cbBetterEnc     *zstd.Encoder
	cbBetterInit    sync.Once
	cbBetterInitErr error
)

func cbCodec() (*zstd.Encoder, *zstd.Decoder, error) {
	cbInit.Do(func() {
		cbEnc, cbInitErr = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
		if cbInitErr != nil {
			return
		}
		cbDec, cbInitErr = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecodeAllCapLimit(true))
	})
	return cbEnc, cbDec, cbInitErr
}

// cbBetterCodec returns a lazily initialized Zstd SpeedBetterCompression encoder
// paired with the shared bounded decoder for cold segments/sidecars where higher
// compression ratio pays off on immutable files.
func cbBetterCodec() (*zstd.Encoder, *zstd.Decoder, error) {
	_, dec, err := cbCodec()
	if err != nil {
		return nil, nil, err
	}
	cbBetterInit.Do(func() {
		cbBetterEnc, cbBetterInitErr = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	})
	if cbBetterInitErr != nil {
		return nil, nil, cbBetterInitErr
	}
	return cbBetterEnc, dec, nil
}

type snapshotFileMetadata struct {
	size     uint64
	checksum [sha256.Size]byte
}

type snapshotMetadataWriter struct {
	dst    io.Writer
	digest hash.Hash
	size   uint64
}

func newSnapshotMetadataWriter(dst io.Writer) *snapshotMetadataWriter {
	return &snapshotMetadataWriter{dst: dst, digest: sha256.New()}
}

func (w *snapshotMetadataWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if n > 0 {
		_, _ = w.digest.Write(p[:n])
		w.size += uint64(n)
	}
	return n, err
}

func (w *snapshotMetadataWriter) Metadata() snapshotFileMetadata {
	var metadata snapshotFileMetadata
	if w == nil || w.digest == nil {
		return metadata
	}
	metadata.size = w.size
	copy(metadata.checksum[:], w.digest.Sum(nil))
	return metadata
}

// historyCompressionConcurrency follows Erigon's ordered page-compression
// worker model while reserving CPU for block execution and Pebble compaction.
func historyCompressionConcurrency(procs int) int {
	if procs < 1 {
		return 1
	}
	if procs > maxHistoryCompressionWorkers {
		return maxHistoryCompressionWorkers
	}
	return procs
}
