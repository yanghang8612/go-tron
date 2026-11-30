package types

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/tronprotocol/go-tron/common"
	"google.golang.org/protobuf/encoding/protowire"
)

func canonicalBlockWire(ctx context.Context, data []byte) (context.Context, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ctx, false, err
	}
	if !blockDecodeReserveLayoutOK {
		return ctx, false, nil
	}
	canonical, err := transactionHashBlockWire.canonical(ctx, data, 0)
	if err != nil {
		return ctx, false, err
	}
	return ctx, canonical, nil
}

func parseCanonicalBlockHeaderBytes(headerBytes []byte) (uint64, common.Hash, error) {
	rawData, hasRaw, err := protobufBytesField(headerBytes, 1)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if !hasRaw {
		return 0, common.Hash{}, nil
	}
	number, err := protobufInt64Field(rawData, 7)
	if err != nil {
		return 0, common.Hash{}, err
	}
	hash := sha256.Sum256(rawData)
	binary.BigEndian.PutUint64(hash[:8], uint64(number))
	return uint64(number), common.Hash(hash), nil
}

func scanCanonicalBlockHeader(data []byte) (uint64, common.Hash, error) {
	headerBytes, hasHeader, err := protobufBytesField(data, 2)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if !hasHeader {
		return 0, common.Hash{}, nil
	}
	return parseCanonicalBlockHeaderBytes(headerBytes)
}

func transactionHashFromCanonicalWire(txBytes []byte) (common.Hash, error) {
	raw, hasRaw, err := protobufBytesField(txBytes, 1)
	if err != nil {
		return common.Hash{}, err
	}
	if !hasRaw {
		return common.Hash{}, nil
	}
	return common.Hash(sha256.Sum256(raw)), nil
}

// ExtractBlockWireHeader returns a block's number and canonical BlockID hash
// directly from wire bytes without allocating a protobuf Block tree on
// canonical inputs.
func ExtractBlockWireHeader(ctx context.Context, data []byte) (uint64, common.Hash, error) {
	_, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if canonical {
		return scanCanonicalBlockHeader(data)
	}
	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, common.Hash{}, err
	}
	return block.Number(), block.Hash(), nil
}

// ExtractBlockWireIdentity returns a block's number, canonical BlockID hash, and
// ordered transaction hashes into dst[:0] without allocating a protobuf Block
// tree on canonical inputs.
func ExtractBlockWireIdentity(ctx context.Context, data []byte, dst []common.Hash) (uint64, common.Hash, []common.Hash, error) {
	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, common.Hash{}, nil, err
	}
	dst = dst[:0]
	if canonical {
		var headerBytes []byte
		var hasHeader bool
		rest := data
		for len(rest) > 0 {
			field, wireType, n := protowire.ConsumeTag(rest)
			if n < 0 {
				return 0, common.Hash{}, nil, protowire.ParseError(n)
			}
			rest = rest[n:]
			if wireType == protowire.BytesType && (field == 1 || field == 2) {
				value, m := protowire.ConsumeBytes(rest)
				if m < 0 {
					return 0, common.Hash{}, nil, protowire.ParseError(m)
				}
				rest = rest[m:]
				if field == 1 {
					if err := ctx.Err(); err != nil {
						return 0, common.Hash{}, nil, err
					}
					hash, err := transactionHashFromCanonicalWire(value)
					if err != nil {
						return 0, common.Hash{}, nil, err
					}
					dst = append(dst, hash)
				} else {
					headerBytes = value
					hasHeader = true
				}
				continue
			}
			m := protowire.ConsumeFieldValue(field, wireType, rest)
			if m < 0 {
				return 0, common.Hash{}, nil, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
		var number uint64
		var blockHash common.Hash
		if hasHeader {
			number, blockHash, err = parseCanonicalBlockHeaderBytes(headerBytes)
			if err != nil {
				return 0, common.Hash{}, nil, err
			}
		}
		return number, blockHash, dst, nil
	}

	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, common.Hash{}, nil, err
	}
	txs := block.Transactions()
	for _, tx := range txs {
		if tx == nil {
			dst = append(dst, common.Hash{})
			continue
		}
		dst = append(dst, tx.Hash())
	}
	return block.Number(), block.Hash(), dst, nil
}

// IterateBlockWireIdentity resolves the block's number and hash, then yields
// each transaction hash in order.
func IterateBlockWireIdentity(ctx context.Context, data []byte, yield func(int, common.Hash) error) (uint64, common.Hash, error) {
	if yield == nil {
		return 0, common.Hash{}, errors.New("nil block wire identity iterator")
	}
	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if canonical {
		number, blockHash, err := scanCanonicalBlockHeader(data)
		if err != nil {
			return 0, common.Hash{}, err
		}
		ordinal := 0
		rest := data
		for len(rest) > 0 {
			field, wireType, n := protowire.ConsumeTag(rest)
			if n < 0 {
				return 0, common.Hash{}, protowire.ParseError(n)
			}
			rest = rest[n:]
			if field == 1 && wireType == protowire.BytesType {
				value, m := protowire.ConsumeBytes(rest)
				if m < 0 {
					return 0, common.Hash{}, protowire.ParseError(m)
				}
				rest = rest[m:]
				if err := ctx.Err(); err != nil {
					return 0, common.Hash{}, err
				}
				hash, err := transactionHashFromCanonicalWire(value)
				if err != nil {
					return 0, common.Hash{}, err
				}
				if err := yield(ordinal, hash); err != nil {
					return 0, common.Hash{}, err
				}
				ordinal++
				continue
			}
			m := protowire.ConsumeFieldValue(field, wireType, rest)
			if m < 0 {
				return 0, common.Hash{}, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
		return number, blockHash, nil
	}

	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, common.Hash{}, err
	}
	number, blockHash := block.Number(), block.Hash()
	for i, tx := range block.Transactions() {
		var txHash common.Hash
		if tx != nil {
			txHash = tx.Hash()
		}
		if err := yield(i, txHash); err != nil {
			return 0, common.Hash{}, err
		}
	}
	return number, blockHash, nil
}
