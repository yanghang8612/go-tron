package dbcompare

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
)

const numHashBuckets = 4096

// bucketDigest is an order-independent, collision-resistant accumulator for a
// subset of key/value (or key-only) rows. Addition mod 2^256 avoids XOR's
// duplicate-cancellation hazard while staying associative and commutative.
type bucketDigest struct {
	count    uint64
	keyBytes uint64
	valBytes uint64
	sum      [4]uint64
}

func (b *bucketDigest) addHash(h [32]byte, keyLen, valLen uint64) {
	b.count++
	b.keyBytes += keyLen
	b.valBytes += valLen

	var carry uint64
	for i := range 4 {
		word := binary.LittleEndian.Uint64(h[i*8 : (i+1)*8])
		b.sum[i], carry = bits.Add64(b.sum[i], word, carry)
	}
}

func (b *bucketDigest) merge(other bucketDigest) {
	b.count += other.count
	b.keyBytes += other.keyBytes
	b.valBytes += other.valBytes

	var carry uint64
	for i := range 4 {
		b.sum[i], carry = bits.Add64(b.sum[i], other.sum[i], carry)
	}
}

type bucketSetHash struct {
	tag     string
	buckets [numHashBuckets]bucketDigest
}

func newBucketSetHash(tag string) *bucketSetHash {
	return &bucketSetHash{tag: tag}
}

// bucketIndexForKey hashes the key with SHA-256 and uses the top 12 bits so
// keys with shared prefixes (e.g., 0x41 TRON addresses or cycle prefixes) still
// distribute uniformly across all 4,096 buckets.
func bucketIndexForKey(key []byte) int {
	sum := sha256.Sum256(key)
	return (int(sum[0]) << 4) | int(sum[1]>>4)
}

func (s *bucketSetHash) addKV(key, value []byte) int {
	bucket := bucketIndexForKey(key)
	h := sha256.New()
	_, _ = h.Write([]byte(s.tag))
	var lenBuf [8]byte
	binary.BigEndian.PutUint32(lenBuf[0:4], uint32(len(key)))
	binary.BigEndian.PutUint32(lenBuf[4:8], uint32(len(value)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(key)
	_, _ = h.Write(value)
	var digest [32]byte
	h.Sum(digest[:0])
	s.buckets[bucket].addHash(digest, uint64(len(key)), uint64(len(value)))
	return bucket
}

func (s *bucketSetHash) addKey(key []byte) int {
	return s.addKV(key, nil)
}

func (s *bucketSetHash) merge(other *bucketSetHash) {
	if other == nil {
		return
	}
	for i := range numHashBuckets {
		s.buckets[i].merge(other.buckets[i])
	}
}

func (s *bucketSetHash) totalCount() uint64 {
	var total uint64
	for i := range numHashBuckets {
		total += s.buckets[i].count
	}
	return total
}

func (s *bucketSetHash) diffBuckets(other *bucketSetHash) []int {
	var mismatched []int
	for i := range numHashBuckets {
		if s.buckets[i] != other.buckets[i] {
			mismatched = append(mismatched, i)
		}
	}
	return mismatched
}
