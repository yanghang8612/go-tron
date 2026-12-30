// SPDX-License-Identifier: MIT
//
// C-compatible subset of librustzcash.h for Pedersen tree operations,
// Sapling parameter initialization, context-based spend/output/binding
// verification and the stateless TRC20 verification functions (_new).
// Points, commitments and hashes are 32 bytes, signatures are 64 bytes,
// and compressed Groth16 proofs are 192 bytes. The _new final check
// takes concatenated commitment arrays with lengths in bytes.

#ifndef GTRON_ZKSNARK_CAPI_H
#define GTRON_ZKSNARK_CAPI_H

#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// librustzcash_merkle_hash computes the Sapling MerkleCRH:
//   result := MerkleCRH^Sapling(depth, a, b)
// `a` and `b` point to the 32-byte left/right node contents (must be valid
// scalars of BLS12-381). `result` must point to a writable 32-byte buffer.
// Upstream returns void — does not signal validation failure.
void librustzcash_merkle_hash(size_t depth,
                              const unsigned char *a,
                              const unsigned char *b,
                              unsigned char *result);

// librustzcash_tree_uncommitted writes the 32-byte Uncommitted^Sapling
// constant to `result`. The Sapling spec defines this as repr_J(1).
void librustzcash_tree_uncommitted(unsigned char *result);

// Path lengths count native code units, excluding a terminator.
#ifdef _WIN32
typedef uint16_t zksnark_path_unit;
#else
typedef unsigned char zksnark_path_unit;
#endif
void librustzcash_init_zksnark_params(const zksnark_path_unit *spend_path,
                                      size_t spend_path_len,
                                      const char *spend_hash,
                                      const zksnark_path_unit *output_path,
                                      size_t output_path_len,
                                      const char *output_hash);

void *librustzcash_sapling_verification_ctx_init(void);

bool librustzcash_sapling_check_spend(void *ctx,
                                      const unsigned char *cv,
                                      const unsigned char *anchor,
                                      const unsigned char *nullifier,
                                      const unsigned char *rk,
                                      const unsigned char *zkproof,
                                      const unsigned char *spendAuthSig,
                                      const unsigned char *sighashValue);

bool librustzcash_sapling_check_output(void *ctx,
                                       const unsigned char *cv,
                                       const unsigned char *cm,
                                       const unsigned char *ephemeralKey,
                                       const unsigned char *zkproof);

bool librustzcash_sapling_final_check(void *ctx,
                                      int64_t valueBalance,
                                      const unsigned char *bindingSig,
                                      const unsigned char *sighashValue);

bool librustzcash_sapling_check_spend_new(const unsigned char *cv,
                                          const unsigned char *anchor,
                                          const unsigned char *nullifier,
                                          const unsigned char *rk,
                                          const unsigned char *zkproof,
                                          const unsigned char *spendAuthSig,
                                          const unsigned char *sighashValue);

bool librustzcash_sapling_check_output_new(const unsigned char *cv,
                                           const unsigned char *cm,
                                           const unsigned char *ephemeralKey,
                                           const unsigned char *zkproof);

bool librustzcash_sapling_final_check_new(int64_t valueBalance,
                                          const unsigned char *bindingSig,
                                          const unsigned char *sighashValue,
                                          const unsigned char *spendCv,
                                          size_t spendCvLen,
                                          const unsigned char *outputCv,
                                          size_t outputCvLen);

void librustzcash_sapling_verification_ctx_free(void *ctx);

#ifdef __cplusplus
}
#endif

#endif // GTRON_ZKSNARK_CAPI_H
