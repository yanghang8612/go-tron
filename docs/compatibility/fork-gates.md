# Fork Gate Reference

Every governance `AllowFlag` in go-tron, the DP key it reads at execution time,
the governance proposal parameter ID that toggles it, and the SR software-version
quorum required to **create** that proposal (`ProposalUtil.java`).

> **Runtime vs Proposal-Creation Gating**: In `java-tron`, runtime feature
> execution reads `DynamicProperties` directly (`forks.IsActive(flag, blockNum, dp)`),
> without consulting `ForkController`. SR software-version quorums gate
> **proposal creation** (`core/forks/required_versions.go::ProposalCreationVersion`
> and `actuator/proposal_validation.go`) plus explicit `PassVersion` checks
> (such as `ProposalService` #21 maintenance side effects under `VERSION_3_6_5`).

Maintenance: edit this table whenever you add, alias, or retire a flag.
The machinery behind each column:

- **AllowFlag**: `core/forks/forks.go`
- **DP key**: `core/state/dynamic_properties.go` defaults + getters
- **Proposal ID**: `core/forks/forks.go::proposalParamKey` (java source:
  `actuator/src/main/java/org/tron/core/utils/ProposalUtil.java`
  `ProposalType` enum)
- **Proposal wire version**: `core/forks/required_versions.go::ProposalCreationVersion`
  & `actuator/proposal_validation.go`
- **Historical audits**: `docs/archive/dev-logs/fork-audit-*.md`

## Active gates

| AllowFlag | DP key | Proposal ID | Proposal wire version (Mainnet / Nile) | Notes |
|---|---|---|---|---|
| `AllowSameTokenName` | `allow_same_token_name` | 15 | — | |
| `AllowDelegateResource` | `allow_delegate_resource` | 16 | — | |
| `AllowAdaptiveEnergy` | `allow_adaptive_energy` | 21 | `VERSION_3_5` (7) | `VERSION_3_6_5` (9) only gates maintenance ratio/multiplier side effect & energy-bill overflow accounting |
| `AllowMultiSign` | `allow_multi_sign` | 20 | `VERSION_3_5` (7) | |
| `AllowChangeDelegation` | `change_delegation` | 30 | `VERSION_3_6_5` (9) | |
| `AllowTvmTransferTrc10` | `allow_tvm_transfer_trc10` | 18 | — | |
| `AllowTvmConstantinople` | `allow_tvm_constantinople` | 26 | `VERSION_3_6` (8) | |
| `AllowTvmSolidity059` | `allow_tvm_solidity059` | 32 | `VERSION_3_6_5` (9) | |
| `AllowTvmShieldedToken` | `allow_shielded_trc20_transaction` | 39 | `VERSION_4_0_1` (17) | Alias flag; see Historical Replay Exceptions for Nile block `6,360,101` |
| `AllowTvmIstanbul` | `allow_tvm_istanbul` | 41 | `VERSION_4_1` (19) | |
| `AllowMarketTransaction` | `allow_market_transaction` | 44 | `19` (`< 34` Mainnet; `33` to disable on Nile) | Sunset after `VERSION_4_8_1` (`34` Mainnet / `33` Nile) |
| `AllowTvmFreeze` | `allow_tvm_freeze` | 52 | `VERSION_4_2` (21) | |
| `AllowTvmVote` | `allow_tvm_vote` | 59 | `VERSION_4_3` (22) | |
| `AllowPbft` | `allow_pbft` | 40 | `VERSION_4_1` (19) | |
| `AllowStakingV2` | `allow_new_resource_model` | 51 | `VERSION_4_2` (21) | Alias of `AllowNewResourceModel` |
| `AllowTvmLondon` | `allow_tvm_london` | 63 | `VERSION_4_4` (23) | |
| `AllowTvmCompatibleEvm` | `allow_tvm_compatible_evm` | 60 | `VERSION_4_4` (23) | |
| `AllowDynamicEnergy` | `allow_dynamic_energy` | 72 | `VERSION_4_7` (26) | |
| `AllowNewResourceModel` | `allow_new_resource_model` | 51 | `VERSION_4_2` (21) | Freeze V2 + V1 rejection gate |
| `AllowEnergyAdjustment` | `allow_energy_adjustment` | 81 | `VERSION_4_7_5` (30) | |
| `AllowTvmBlob` | `allow_tvm_blob` | 89 | `VERSION_4_8_0` (32) | 0x02000a precompile mapping is Nile-only; mainnet keeps an ordinary address |
| `AllowTvmCancun` | `allow_tvm_cancun` | 83 | `VERSION_4_8_0` (32) | |
| `AllowBlackholeOptimization` | `allow_blackhole_optimization` | 49 | `VERSION_4_1_2` (20) | |
| `AllowTvmShanghai` | `allow_tvm_shanghai` | 76 | `VERSION_4_7_2` (28) | |
| `AllowTvmSelfdestructRestriction` | `allow_tvm_selfdestruct_restriction` | 94 | `VERSION_4_8_1` (34 / 33) | Wire version `34` on Mainnet, `33` on Nile |
| `AllowTvmPrague` | `allow_tvm_prague` | 95 | `VERSION_4_8_2` (36) | Deploys TIP-2935 BlockHashHistory contract |
| `AllowTvmOsaka` | `allow_tvm_osaka` | 96 | `VERSION_4_8_2` (36) | CLZ, MODEXP/P-256 & CREATE2 Osaka rules |

The TVM and protocol layer read these v4.8.2.4 / v4.8.3 / Nile PQ1 switches directly from dynamic properties (wire versions gate proposal creation):

| Dynamic property | Parameter ID | Mainnet wire version | Nile wire version | Effect |
|---|---|---|---|---|
| `allow_optimize_tvm_storage` | 99 | 38 | 39 | Enables the optimized storage key and legacy-row migration. |
| `allow_strict_ecdsa_validation` | 100 | 40 | 41 | Enforces strict ECDSA `r, s in [1, N)` and non-infinity recovery. |
| `close_exchange` | 101 | 40 | 41 | Disables Bancor exchange creation/injection/trading (`1`) or withdraw (`2`). |
| `allow_optimize_tvm_storage_key` | 102 | 39 | 40 | Independently enables the optimized key, protects read-only access to old rows, and changes empty-code metadata handling. |
| `allow_tvm_vote_power_optimization` | 103 | 40 | 41 | Optimizes TVM Stake 2.0 vote power state handling. |
| `allow_tvm_resource_optimization` | 104 | 40 | 41 | Caps `VOTEWITNESS` at 30 entries, refreshes 0-energy `AccountStateRoot` leaves, and refines constructor `0xEF` revert handling. |
| `allow_fn_dsa_512` | 1000 | — | 37 | Enables Falcon-512 (`FN_DSA_512`) post-quantum signatures & precompiles on Nile. |
| `allow_ml_dsa_44` | 1001 | — | 37 | Enables ML-DSA-44 post-quantum signatures & precompiles on Nile. |

## Aliases — one proposal flips multiple flags

| Alias AllowFlag | Canonical DP key | Reason |
|---|---|---|
| `AllowStakingV2` → `AllowNewResourceModel` | `allow_new_resource_model` | Proposal #51 gates both state-layer V2 and VM V2 precompiles in java-tron; go-tron historically had two separate flags. Fixed in M1.3 Task 5. |
| `AllowTvmShieldedToken` → `AllowShieldedTrc20Transaction` | `allow_shielded_trc20_transaction` | Proposal #39 gates shielded-TRC20 precompiles in java-tron; go-tron's historical naming was VM-centric. |

## Historical Replay Exceptions

| Proposal ID | DP key | Scope | Reason |
|---|---|---|---|
| 27 | `allow_shielded_transaction` | Nile block 1,628,391 only | Nile java-tron temporarily accepted `ALLOW_SHIELDED_TRANSACTION` at that exact height, then later commented the enum out again. go-tron keeps a height-locked validation path so replay matches Nile without reopening the retired proposal generally. |
| 39 | `allow_shielded_trc20_transaction` | Nile block 6,360,101 only | Nile accepted `ALLOW_SHIELDED_TRC20_TRANSACTION=1` while producers were still writing block version 16, before current java-tron's `VERSION_4_0_1` proposal gate. go-tron keeps an exact-height replay exception and still requires the historical value `1`. |

## go-tron specific (no java-tron proposal)

(none — the flags previously listed here were verified against
java-tron and removed; see Retired.)

## Retired

| AllowFlag | DP key | Removed | Reason |
|---|---|---|---|
| `AllowTvmBigInteger` | `allow_tvm_big_integer` | 2026-04-15 | No `ProposalType`, no `DynamicPropertiesStore` getter, no `VMConfig` method in java-tron. Full-tree grep found only `java.math.BigInteger` standard-class usages. The go-tron flag was invented in 6f3decd and never read by the TVM interpreter. |
| `AllowTvmSolidity058` | `allow_tvm_solidity058` | 2026-04-15 | java-tron `ProposalType` has `ALLOW_TVM_SOLIDITY_059` (ID 32) only — 058 was never proposed and is not even commented out. go-tron already had `AllowTvmSolidity059` correctly mapped to proposal #32; 058 was a duplicate typo. |

## Audit workflow

When adding a new flag, run `scripts/dev/fork_audit.sh` to generate a callsite
inventory against `java-tron` and diff it against the previous archived audit
under `docs/archive/dev-logs/` to confirm no existing gate moved, broke, or
orphaned (do not commit raw multi-megabyte evidence dumps under `docs/dev/`).
