//go:build sapling && cgo

package zksnark

/*
#cgo CFLAGS: -I${SRCDIR}

#include <stddef.h>
#include <stdlib.h>
#include "zksnark_capi.h"
*/
import "C"

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"golang.org/x/crypto/blake2b"
	"google.golang.org/protobuf/proto"
)

const (
	saplingSpendParamHash  = "25fd9a0d1c1be0526c14662947ae95b758fe9f3d7fb7f55e9b4437830dcc6215a7ce3ea465914b157715b7a4d681389ea4aa84438190e185d5e4c93574d3a19a"
	saplingOutputParamHash = "a1cb23b93256adce5bce2cb09cefbc96a1d16572675ceb691e9a3626ec15b5b546926ff1c536cfe3a9df07d796b32fdfc3e5d99d65567257bf286cd2858d71a6"

	saplingSpendSize           = 48_013_340
	saplingOutputSize          = 3_647_804
	maxProofVerifyCacheEntries = 4096
)

var (
	initProofParamsMu   sync.Mutex
	initProofParamsDone bool

	proofVerifyCacheMu sync.RWMutex
	proofVerifyCache   = make(map[[32]byte]bool, 256)
)

func computeProofVerifyCacheKey(c *contractpb.ShieldedTransferContract, valueBalance int64, sighash []byte) ([32]byte, bool) {
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(c)
	if err != nil {
		return [32]byte{}, false
	}
	h := sha256.New()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(valueBalance))
	_, _ = h.Write(buf[:])
	binary.BigEndian.PutUint64(buf[:], uint64(len(sighash)))
	_, _ = h.Write(buf[:])
	_, _ = h.Write(sighash)
	_, _ = h.Write(encoded)
	var key [32]byte
	copy(key[:], h.Sum(nil))
	return key, true
}

func recordProofVerifyCache(key [32]byte, valid bool) {
	proofVerifyCacheMu.Lock()
	if len(proofVerifyCache) >= maxProofVerifyCacheEntries {
		clear(proofVerifyCache)
	}
	proofVerifyCache[key] = valid
	proofVerifyCacheMu.Unlock()
}

func verifyShieldedTransfer(c *contractpb.ShieldedTransferContract, valueBalance int64, sighash []byte) error {
	if err := ensureProofParams(); err != nil {
		return err
	}
	if err := validateShieldedTransferProofInputs(c, sighash); err != nil {
		return err
	}
	cacheKey, cacheOK := computeProofVerifyCacheKey(c, valueBalance, sighash)
	if cacheOK {
		proofVerifyCacheMu.RLock()
		cachedValid, exists := proofVerifyCache[cacheKey]
		proofVerifyCacheMu.RUnlock()
		if exists {
			if cachedValid {
				return nil
			}
			return errors.New("cached invalid shielded proof")
		}
	}

	ctx := C.librustzcash_sapling_verification_ctx_init()
	if ctx == nil {
		return errors.New("librustzcashSaplingVerificationCtxInit error")
	}
	defer C.librustzcash_sapling_verification_ctx_free(ctx)

	for _, spend := range c.SpendDescription {
		ok := C.librustzcash_sapling_check_spend(
			ctx,
			cuchar(spend.ValueCommitment),
			cuchar(spend.Anchor),
			cuchar(spend.Nullifier),
			cuchar(spend.Rk),
			cuchar(spend.Zkproof),
			cuchar(spend.SpendAuthoritySignature),
			cuchar(sighash),
		)
		if !bool(ok) {
			if cacheOK {
				recordProofVerifyCache(cacheKey, false)
			}
			return errors.New("librustzcashSaplingCheckSpend error")
		}
	}

	for _, recv := range c.ReceiveDescription {
		ok := C.librustzcash_sapling_check_output(
			ctx,
			cuchar(recv.ValueCommitment),
			cuchar(recv.NoteCommitment),
			cuchar(recv.Epk),
			cuchar(recv.Zkproof),
		)
		if !bool(ok) {
			if cacheOK {
				recordProofVerifyCache(cacheKey, false)
			}
			return errors.New("librustzcashSaplingCheckOutput error")
		}
	}

	ok := C.librustzcash_sapling_final_check(
		ctx,
		C.int64_t(valueBalance),
		cuchar(c.BindingSignature),
		cuchar(sighash),
	)
	if !bool(ok) {
		if cacheOK {
			recordProofVerifyCache(cacheKey, false)
		}
		return errors.New("librustzcashSaplingFinalCheck error")
	}
	if cacheOK {
		recordProofVerifyCache(cacheKey, true)
	}
	return nil
}

func verifyShieldedTRC20Mint(cm, cv, epk, proof, bindingSig, sighash []byte, value int64) error {
	if err := ensureProofParams(); err != nil {
		return err
	}
	if err := validateShieldedTRC20Receive(ShieldedTRC20Receive{
		NoteCommitment:  cm,
		ValueCommitment: cv,
		Epk:             epk,
		Proof:           proof,
	}); err != nil {
		return err
	}
	if err := fixedLen(bindingSig, 64, "binding signature"); err != nil {
		return err
	}
	if err := fixedLen(sighash, 32, "sighash"); err != nil {
		return err
	}
	if value == math.MinInt64 {
		return errors.New("value balance overflow")
	}

	ctx := C.librustzcash_sapling_verification_ctx_init()
	if ctx == nil {
		return errors.New("librustzcashSaplingVerificationCtxInit error")
	}
	defer C.librustzcash_sapling_verification_ctx_free(ctx)

	ok := C.librustzcash_sapling_check_output(
		ctx,
		cuchar(cv),
		cuchar(cm),
		cuchar(epk),
		cuchar(proof),
	)
	if !bool(ok) {
		return errors.New("librustzcashSaplingCheckOutput error")
	}
	ok = C.librustzcash_sapling_final_check(
		ctx,
		C.int64_t(-value),
		cuchar(bindingSig),
		cuchar(sighash),
	)
	if !bool(ok) {
		return errors.New("librustzcashSaplingFinalCheck error")
	}
	return nil
}

func verifyShieldedTRC20Transfer(spends []ShieldedTRC20Spend, receives []ShieldedTRC20Receive, bindingSig, sighash []byte, valueBalance int64) error {
	if err := ensureProofParams(); err != nil {
		return err
	}
	if len(spends) == 0 {
		return errors.New("spend descriptions missing")
	}
	if len(receives) == 0 {
		return errors.New("receive descriptions missing")
	}
	if err := fixedLen(bindingSig, 64, "binding signature"); err != nil {
		return err
	}
	if err := fixedLen(sighash, 32, "sighash"); err != nil {
		return err
	}

	spendCVs := make([]byte, 0, len(spends)*32)
	for _, spend := range spends {
		if err := validateShieldedTRC20Spend(spend); err != nil {
			return err
		}
		ok := C.librustzcash_sapling_check_spend_new(
			cuchar(spend.ValueCommitment),
			cuchar(spend.Anchor),
			cuchar(spend.Nullifier),
			cuchar(spend.Rk),
			cuchar(spend.Proof),
			cuchar(spend.SpendAuthoritySignature),
			cuchar(sighash),
		)
		if !bool(ok) {
			return errors.New("librustzcashSaplingCheckSpend error")
		}
		spendCVs = append(spendCVs, spend.ValueCommitment...)
	}

	receiveCVs := make([]byte, 0, len(receives)*32)
	for _, recv := range receives {
		if err := validateShieldedTRC20Receive(recv); err != nil {
			return err
		}
		ok := C.librustzcash_sapling_check_output_new(
			cuchar(recv.ValueCommitment),
			cuchar(recv.NoteCommitment),
			cuchar(recv.Epk),
			cuchar(recv.Proof),
		)
		if !bool(ok) {
			return errors.New("librustzcashSaplingCheckOutput error")
		}
		receiveCVs = append(receiveCVs, recv.ValueCommitment...)
	}

	return checkTRC20Binding(valueBalance, bindingSig, sighash, spendCVs, receiveCVs)
}

func checkTRC20Binding(valueBalance int64, bindingSig, sighash, spendCVs, receiveCVs []byte) error {
	ok := C.librustzcash_sapling_final_check_new(
		C.int64_t(valueBalance),
		cuchar(bindingSig),
		cuchar(sighash),
		cuchar(spendCVs),
		C.size_t(len(spendCVs)),
		cuchar(receiveCVs),
		C.size_t(len(receiveCVs)),
	)
	if !bool(ok) {
		return errors.New("librustzcashSaplingFinalCheck error")
	}
	return nil
}

func verifyShieldedTRC20Burn(spend ShieldedTRC20Spend, bindingSig, sighash []byte, value int64) error {
	if err := ensureProofParams(); err != nil {
		return err
	}
	if err := validateShieldedTRC20Spend(spend); err != nil {
		return err
	}
	if err := fixedLen(bindingSig, 64, "binding signature"); err != nil {
		return err
	}
	if err := fixedLen(sighash, 32, "sighash"); err != nil {
		return err
	}

	ctx := C.librustzcash_sapling_verification_ctx_init()
	if ctx == nil {
		return errors.New("librustzcashSaplingVerificationCtxInit error")
	}
	defer C.librustzcash_sapling_verification_ctx_free(ctx)

	ok := C.librustzcash_sapling_check_spend(
		ctx,
		cuchar(spend.ValueCommitment),
		cuchar(spend.Anchor),
		cuchar(spend.Nullifier),
		cuchar(spend.Rk),
		cuchar(spend.Proof),
		cuchar(spend.SpendAuthoritySignature),
		cuchar(sighash),
	)
	if !bool(ok) {
		return errors.New("librustzcashSaplingCheckSpend error")
	}
	ok = C.librustzcash_sapling_final_check(
		ctx,
		C.int64_t(value),
		cuchar(bindingSig),
		cuchar(sighash),
	)
	if !bool(ok) {
		return errors.New("librustzcashSaplingFinalCheck error")
	}
	return nil
}

func checkProofParams() error {
	return ensureProofParams()
}

func ensureProofParams() error {
	initProofParamsMu.Lock()
	defer initProofParamsMu.Unlock()
	if initProofParamsDone {
		return nil
	}
	spend, output, ok := findVerifiedProofParams()
	if !ok {
		return ErrProofParamsUnavailable
	}
	// Rust reopens both paths and panics on malformed parameters. Only
	// expose private copies of the exact bytes checked above.
	dir, err := stageProofParams(spend, output)
	if err != nil {
		return fmt.Errorf("%w: staging: %v", ErrProofParamsUnavailable, err)
	}
	defer os.RemoveAll(dir)
	spendPath := proofPathUnits(filepath.Join(dir, "sapling-spend.params"))
	outputPath := proofPathUnits(filepath.Join(dir, "sapling-output.params"))
	spendHash := C.CString(saplingSpendParamHash)
	outputHash := C.CString(saplingOutputParamHash)
	defer C.free(unsafe.Pointer(spendHash))
	defer C.free(unsafe.Pointer(outputHash))
	C.librustzcash_init_zksnark_params(
		&spendPath[0], C.size_t(len(spendPath)), spendHash,
		&outputPath[0], C.size_t(len(outputPath)), outputHash,
	)
	initProofParamsDone = true
	return nil
}

func validProofPath(path string) bool {
	return path != "" && utf8.ValidString(path) && !strings.ContainsRune(path, 0)
}

func proofPathUnits(path string) []C.zksnark_path_unit {
	if runtime.GOOS == "windows" {
		wide := utf16.Encode([]rune(path))
		units := make([]C.zksnark_path_unit, len(wide))
		for i, v := range wide {
			units[i] = C.zksnark_path_unit(v)
		}
		return units
	}
	units := make([]C.zksnark_path_unit, len(path))
	for i := 0; i < len(path); i++ {
		units[i] = C.zksnark_path_unit(path[i])
	}
	return units
}

func stageProofParams(spend, output []byte) (string, error) {
	dir, err := os.MkdirTemp("", "gtron-sapling-*")
	if err != nil {
		return "", err
	}
	if !validProofPath(dir) {
		os.RemoveAll(dir)
		return "", errors.New("invalid temporary path")
	}
	for name, data := range map[string][]byte{"sapling-spend.params": spend, "sapling-output.params": output} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0400); err != nil {
			os.RemoveAll(dir)
			return "", err
		}
	}
	return dir, nil
}

func findVerifiedProofParams() ([]byte, []byte, bool) {
	dirs := []string{
		os.Getenv("GTRON_ZKSNARK_PARAMS"),
		os.Getenv("ZCASH_PARAMS_DIR"),
	}
	if home, err := os.UserHomeDir(); err == nil {
		dirs = append(dirs, filepath.Join(home, ".zcash-params"))
	}
	dirs = append(dirs,
		"params",
		filepath.Join("build", "params"),
		filepath.Join("..", "java-tron", "framework", "src", "main", "resources", "params"),
		filepath.Join("..", "..", "java-tron", "framework", "src", "main", "resources", "params"),
		filepath.Join("..", "..", "..", "tron", "java-tron", "framework", "src", "main", "resources", "params"),
	)

	for _, dir := range dirs {
		if !validProofPath(dir) {
			continue
		}
		spend := readProofParam(filepath.Join(dir, "sapling-spend.params"), saplingSpendSize, saplingSpendParamHash, 8)
		if spend == nil {
			continue
		}
		output := readProofParam(filepath.Join(dir, "sapling-output.params"), saplingOutputSize, saplingOutputParamHash, 6)
		if output != nil {
			return spend, output, true
		}
	}
	return nil, nil, false
}

func readProofParam(path string, size int, digest string, icCount int) []byte {
	if !validProofPath(path) {
		return nil
	}
	// Check before opening (in particular, never block on a named pipe),
	// then recheck the open file and bound the read even if the file grows.
	st, err := os.Stat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() != int64(size) {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	st, err = f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() != int64(size) {
		return nil
	}
	data := make([]byte, size)
	if _, err = io.ReadFull(f, data); err != nil {
		return nil
	}
	var extra [1]byte
	if n, err := f.Read(extra[:]); n != 0 || err != io.EOF {
		return nil
	}
	sum := blake2b.Sum512(data)
	if hex.EncodeToString(sum[:]) != digest || parseSaplingVK(data, icCount) == nil {
		return nil
	}
	return data
}

func validateShieldedTRC20Spend(spend ShieldedTRC20Spend) error {
	if err := fixedLen(spend.Nullifier, 32, "nullifier"); err != nil {
		return err
	}
	if err := fixedLen(spend.Anchor, 32, "anchor"); err != nil {
		return err
	}
	if err := fixedLen(spend.ValueCommitment, 32, "value commitment"); err != nil {
		return err
	}
	if err := fixedLen(spend.Rk, 32, "rk"); err != nil {
		return err
	}
	if err := fixedLen(spend.Proof, 192, "proof"); err != nil {
		return err
	}
	return fixedLen(spend.SpendAuthoritySignature, 64, "spend authority signature")
}

func validateShieldedTRC20Receive(recv ShieldedTRC20Receive) error {
	if err := fixedLen(recv.NoteCommitment, 32, "note commitment"); err != nil {
		return err
	}
	if err := fixedLen(recv.ValueCommitment, 32, "value commitment"); err != nil {
		return err
	}
	if err := fixedLen(recv.Epk, 32, "epk"); err != nil {
		return err
	}
	return fixedLen(recv.Proof, 192, "proof")
}

func cuchar(b []byte) *C.uchar {
	if len(b) == 0 {
		return nil
	}
	return (*C.uchar)(unsafe.Pointer(&b[0]))
}
