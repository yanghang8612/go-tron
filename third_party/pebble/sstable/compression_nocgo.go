// Copyright 2021 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build !cgo
// +build !cgo

package sstable

import (
	"runtime"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var (
	zstdCodecOnce  sync.Once
	zstdEnc        *zstd.Encoder
	zstdDec        *zstd.Decoder
	zstdBetterOnce sync.Once
	zstdBetterEnc  *zstd.Encoder
)

func sharedZstdCodec() (*zstd.Encoder, *zstd.Decoder) {
	zstdCodecOnce.Do(func() {
		var err error
		zstdEnc, err = zstd.NewWriter(
			nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithWindowSize(zstdEncoderWindowBytes),
			zstd.WithLowerEncoderMem(true),
			zstd.WithEncoderConcurrency(zstdEncoderConcurrency(runtime.GOMAXPROCS(0))),
		)
		if err != nil {
			panic(err)
		}
		zstdDec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
		if err != nil {
			panic(err)
		}
	})
	return zstdEnc, zstdDec
}

func sharedZstdBetterEncoder() *zstd.Encoder {
	zstdBetterOnce.Do(func() {
		var err error
		zstdBetterEnc, err = zstd.NewWriter(
			nil,
			zstd.WithEncoderLevel(zstd.SpeedBetterCompression),
			zstd.WithWindowSize(zstdEncoderWindowBytes),
			zstd.WithLowerEncoderMem(true),
			zstd.WithEncoderConcurrency(zstdEncoderConcurrency(runtime.GOMAXPROCS(0))),
		)
		if err != nil {
			panic(err)
		}
	})
	return zstdBetterEnc
}

// decodeZstd decompresses b with the Zstandard algorithm.
// It reuses the preallocated capacity of decodedBuf if it is sufficient.
// On success, it returns the decoded byte slice.
func decodeZstd(decodedBuf, b []byte) ([]byte, error) {
	_, dec := sharedZstdCodec()
	return dec.DecodeAll(b, decodedBuf[:0])
}

// encodeZstd compresses b with the Zstandard algorithm at default compression
// level (level 3). It reuses the preallocated capacity of compressedBuf if it
// is sufficient. The subslice `compressedBuf[:varIntLen]` should already encode
// the length of `b` before calling encodeZstd. It returns the encoded byte
// slice, including the `compressedBuf[:varIntLen]` prefix.
func encodeZstd(compressedBuf []byte, varIntLen int, b []byte) []byte {
	enc, _ := sharedZstdCodec()
	return enc.EncodeAll(b, compressedBuf[:varIntLen])
}

// encodeZstdBetter compresses b with Zstandard at SpeedBetterCompression (~level 6-7),
// emitting the standard wire-compatible Zstd block format.
func encodeZstdBetter(compressedBuf []byte, varIntLen int, b []byte) []byte {
	return sharedZstdBetterEncoder().EncodeAll(b, compressedBuf[:varIntLen])
}
