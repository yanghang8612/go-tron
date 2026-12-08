# TRON 主网近 90 天 BN128 预编译合约（`0x06` / `0x07` / `0x08`）调用全量审计报告

- **审计日期**：2026-12-07（本地数据拉取与文档整理于 2026-12-08）
- **数据源**：`java-tron-statistics` 主网只读硬链接副本（`gtron` 同步库 + `java-tron` ABI/合约元信息校验，全程只读零停机）
- **审计窗口**：近 90 天共 **`2,592,000`** 个主网区块
  - 起始高度：`86,053,328`（`2026-09-08T01:42:54Z`）
  - 截止高度：`88,645,327`（`2026-12-07T02:28:18Z`）
- **本地原始证据文件**：
  - 结构化命中清单（CSV）：[`bn128_90d_hits.csv`](evidence/20261207-bn128-90d/bn128_90d_hits.csv)
  - 结构化命中清单（JSON，含每笔 `bn128_calls` 细粒度 trace）：[`bn128_90d_hits.json`](evidence/20261207-bn128-90d/bn128_90d_hits.json)
  - 完整 140 笔 trace 与字节码反汇编原始输出：[`resolved_fast.json`](evidence/20261207-bn128-90d/resolved_fast.json)
  - 目标合约资产与权限快照（2026-12-08 高度 `88,679,426`）：[`target_contract_assets_20261208.json`](evidence/20261207-bn128-90d/target_contract_assets_20261208.json)

---

## 1. 核心结论

| 指标 | 实证结果 |
| :--- | :--- |
| 命中 BN128 预编译调用的交易总数 | **`94` 笔**（分布在 `46` 个自然日、全部 `SUCCESS`） |
| `0x06`（`ecAdd` / 椭圆曲线点加）总调用次数 | **`95` 次**（每次 `STATICCALL`，`inLen=128 B`，`gas=0x96` = 150） |
| `0x07`（`ecMul` / 椭圆曲线标量乘）总调用次数 | **`190` 次**（每次 `STATICCALL`，`inLen=96 B`，`gas=0x1770` = 6,000） |
| `0x08`（`ecPairing` / 双线性配对检查）总调用次数 | **`0` 次**（近 90 天无任何调用；仅有 1 笔未曾被调用过的部署） |
| 涉及独立发起账户（EOA）数 | **`3` 个**（其中 `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` 独占 91 笔 / 96.8%） |
| 涉及独立 BN128 实际执行合约数 | **`3` 个**（Wanchain `Bn128SchnorrVerifier` + 2 个 `SchnorrExampleTron*` 合约） |
| 最近一次调用高度 / UTC 时间 | **`88,539,528`**（`2026-12-03T10:16:51Z`，Wanchain `CrossProxy.smgRelease`） |
| 窗口内最早一次调用高度 / UTC 时间 | **`86,145,992`**（`2026-09-11T07:00:12Z`，Wanchain `GroupApprove.approveAndExecute`） |

### 按月交易分布

| 月份（UTC） | 命中交易数 | `0x06` 调用数 | `0x07` 调用数 | `0x08` 调用数 | 说明 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `2026-09` | 32 | 32 | 64 | 0 | Wanchain `CrossProxy` 29 笔 + `GroupApprove` 1 笔 + `SchnorrExampleTron` 2 笔 |
| `2026-10` | 45 | 45 | 90 | 0 | 全部为 Wanchain `CrossProxy.smgRelease` |
| `2026-11` | 16 | 17 | 34 | 0 | Wanchain `CrossProxy` 15 笔 + `SchnorrExampleTronV3.withdrawBatch` 1 笔（双验签） |
| `2026-12` | 1 | 1 | 2 | 0 | 截至 12-07 02:28 UTC，Wanchain `CrossProxy` 1 笔（12-03） |
| **合计** | **94** | **95** | **190** | **0** | — |

---

## 2. 全部 4 条确认调用路径与合约元信息

| 入口合约（Top Contract） | 入口函数（ABI 解码） | 实际执行 BN128 合约 | 调用方式 | 发起 EOA | 命中笔数 | 预编译调用模式（每笔） | 高度区间 |
| :--- | :--- | :--- | :---: | :--- | :---: | :--- | :--- |
| `TZ9grqg3LwBKiddGra3WGHPdddJz3tow8N`<br>(`CrossProxy`)<br>impl: `TGSXhQjxDgmSKFbrgcUFKQ3QyafgFGQHHD` (`CrossDelegateV7`) | `smgRelease` (`0x73fa58f5`) | `TCf4ky4vGAXsVQzBwjdf9hoMhWmonpaYKB`<br>(`Bn128SchnorrVerifier`) | 间接 `STATICCALL` | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | **90** | `2×0x07 + 1×0x06` | `86,287,078` ～ `88,539,528` |
| `THU31hPDxeNV7L4s6wb215Ab8LmzV7ZWK1`<br>(`SchnorrExampleTron`) | `withdraw` (`0xf6502896`) | 同入口合约 | 直接调用 | `TSqQQDnd9KraaGdBDB1kkrPZbLCtyFiPG8` | **2** | `2×0x07 + 1×0x06` | `86,413,080` ～ `86,413,337` |
| `TARx7hxW773xYfvSSwffXA9va6P7HDYBH2`<br>(`SchnorrExampleTronV3`) | `withdrawBatch` (`0x3009d714`) | 同入口合约 | 直接调用 | `TQ6pXbw1vyPoWFG4vKPNUsY1QPnH6wYfpQ` | **1** | `4×0x07 + 2×0x06` | `88,411,471` ～ `88,411,471` |
| `TQEzFttNHD5CKXPkQvLQ8sUp8qso3fcfhg`<br>(`GroupApprove`) | `approveAndExecute` (`0x413df8aa`) | `TCf4ky4vGAXsVQzBwjdf9hoMhWmonpaYKB`<br>(`Bn128SchnorrVerifier`) | 间接 `STATICCALL` | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | **1** | `2×0x07 + 1×0x06` | `86,145,992` ～ `86,145,992` |

**完整解码函数签名**：
- `0x73fa58f5`：`CrossDelegateV7.smgRelease(bytes32,bytes32,uint256,uint256,uint256,address,address,bytes,bytes32)`（由 `CrossProxy` 代理委托，Wanchain Storeman 跨链资产释放时调用 `Bn128SchnorrVerifier` 验证门限 Schnorr 签名）
- `0x413df8aa`：`GroupApprove.approveAndExecute(uint256,bytes32,bytes,bytes32)`（Wanchain Storeman 治理审批执行，同样调用 `Bn128SchnorrVerifier`）
- `0xf6502896`：`SchnorrExampleTron.withdraw(bytes,uint256,uint256,uint256)`（单次 Schnorr 验签）
- `0x3009d714`：`SchnorrExampleTronV3.withdrawBatch(tuple,tuple,tuple)`（经 `WithdrawalBatchExecuted` / `WithdrawalAttempted` 日志实证，同时校验 `signature` 与 `guardianSignature`，因此单笔触发 `4×0x07 + 2×0x06`）

**核心合约部署者（Origin Address）**：
- `TZ9grqg3LwBKiddGra3WGHPdddJz3tow8N`（`CrossProxy`）与 `TCf4ky4vGAXsVQzBwjdf9hoMhWmonpaYKB`（`Bn128SchnorrVerifier`）：同部署者 `TMubbnHu1YaCbssBoGZwT9P2GfX9jzZUN8`（逻辑合约 `CrossDelegateV7` 部署者为 `TAVqXgnSyLQ91TLdibHSMFS6YE2SYC1eUd`）
- `TQEzFttNHD5CKXPkQvLQ8sUp8qso3fcfhg`（`GroupApprove`）：`TGz2erXEKKNftbCK7woom8tyMMGiQg3nnk`
- `TARx7hxW773xYfvSSwffXA9va6P7HDYBH2`（`SchnorrExampleTronV3`）：`TQ6pXbw1vyPoWFG4vKPNUsY1QPnH6wYfpQ`
- `THU31hPDxeNV7L4s6wb215Ab8LmzV7ZWK1`（`SchnorrExampleTron`）：`TSqQQDnd9KraaGdBDB1kkrPZbLCtyFiPG8`

---

## 3. 目标合约资产与安全影响评估

> **链上资产采样快照**：区块高度 `88,679,426`（`2026-12-08T06:54:00Z`）；TRX 折算参考价取同刻链上 SunSwap V2 `WTRX/USDT` 池（`TFGDbUyP8xez44C76fin3bn3Ss6jugoUwJ`，池内 TVL 约 8,400 万美元）现价 **`0.266351 USDT/TRX`**。

### 3.1 直接托管资产汇总（TVL）

所有近 90 天触发过 BN128 的目标合约（及关联桥合约、未调用部署合约）的链上直接持仓合计约 **`$160,889`（约 16.09 万美元）**，其中 **99.96% 集中在 Wanchain `CrossProxy` 单一合约**，非 Wanchain 合约均为余额近零的测试合约：

| 合约地址 | 名称 / 角色 | 90 天 BN128 笔数 | 原生 TRX | TRC20 USDT | 其他 TRC20 / TRC10 | 折合美元估算 |
| :--- | :--- | :---: | --: | --: | :--- | --: |
| `TZ9grqg3LwBKiddGra3WGHPdddJz3tow8N` | `CrossProxy`（Wanchain 跨链桥托管金库） | 90 | `6,873.500677` | `158,997.260865` | `0 USDC`；其余主流 TRC20 均为 0；33 种垃圾/粉尘 TRC10 空投（估值约 0） | **`~$160,828.02`** |
| `TQ6xRSRQ4KwSLugMEWuoR5mHib685h72yC` | `smgFeeProxy`（`CrossProxy.partners[2]` 手续费收集器） | — | `0.000002` | `61.278015` | 无 | `~$61.28` |
| `TQEzFttNHD5CKXPkQvLQ8sUp8qso3fcfhg` | `GroupApprove`（Wanchain 治理合约，为 `CrossProxy` 等 4 合约 `owner`） | 1 | `0` | `0` | 无直接持仓（**但掌握 `CrossProxy` 升级权与 `TokenManagerProxy` 管理权**） | `$0`（间接控制 `$160.8K`） |
| `TGSXhQjxDgmSKFbrgcUFKQ3QyafgFGQHHD` | `CrossDelegateV7`（`CrossProxy` 逻辑实现） | — | `0` | `0` | 无 | `$0` |
| `TCf4ky4vGAXsVQzBwjdf9hoMhWmonpaYKB` | `Bn128SchnorrVerifier`（无状态验签库） | 91（间接） | `0` | `0` | 无 | `$0` |
| `TQgd23LHoj1EkUdnZ5CCFKjt1QddwtiaXL` | `TokenManagerProxy`（Wanchain 币对注册与跨链铸币器） | — | `0` | `0` | 无直接持仓（持有 2 个包装币的 `owner` 铸币权，见 3.3） | `$0` |
| `TARx7hxW773xYfvSSwffXA9va6P7HDYBH2` | `SchnorrExampleTronV3`（示例/测试合约） | 1 | `0.100090` | `0.100090` | 无 | `~$0.13` |
| `THU31hPDxeNV7L4s6wb215Ab8LmzV7ZWK1` | `SchnorrExampleTron`（示例/测试合约） | 2 | `0` | `0` | 2 种垃圾 TRC10 空投 | `$0` |
| `TTBTvpWx1gUXAvNkzidHGHqQdKaUiaBusb` | `SchnorrExampleTronV3`（仅部署/非验签调用） | 0 | `1.000000` | `0` | 无 | `~$0.27` |
| 其余 4 个 90 天仅部署合约（含唯一 `0x08` 合约 `TSMEe8Uai2R1Cjai1WoUprXS6N41NJMCch`） | `TMCBNd3...`、`TYbmKyx...`、`TYgUNXG...`、`TSMEe8U...` | 0 | 合计 `0` | 合计 `0` | 无 | `$0` |
| **合约托管资产合计** | — | **94** | **`6,874.600769`** | **`159,058.638970`** | — | **`~$160,889.70`** |

> 补充：Wanchain 中继/Storeman 发起 EOA `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu`（负责 91 笔发起）自身持有 `10,933.961877 TRX`（约 `$2,912`）用于 Gas/运维，不属于合约托管资产。

### 3.2 近 90 天经 BN128 释放的真实资金流水

统计全部 94 笔命中交易链上 `Transfer` 日志与内部转账：

- **`CrossProxy`（90 笔 `smgRelease`）**：全部为 TRC20 `USDT` 释放，90 天累计流出 **`522,265.986177 USDT`**（约 **52.23 万美元**，笔均约 `$5,803`），无任何其他代币或 TRX 流出。
- **`SchnorrExampleTronV3`（1 笔 `withdrawBatch`）**：流出 **`0.899910 USDT`**（约 `$0.90`）。
- **`SchnorrExampleTron`（2 笔 `withdraw`）**：累计流出 **`0.060000 USDT`**（约 `$0.06`）。

### 3.3 Wanchain `TokenManagerProxy` 全部 43 个注册币对与铸币权限面

枚举 `TokenManagerProxy`（`TQgd23LHoj1EkUdnZ5CCFKjt1QddwtiaXL`，实现 `TokenManagerDelegateV2` `TR17iFnDYPePRmPQxeMK2zqvWm7PjnoK8t`）全部 `43` 个已注册跨链币对，映射到 TRON 侧仅涉及 **5 种资产**：

| TRON 侧资产 | 合约地址 | 跨链模式 | `CrossProxy` 现存余额 | 链上总供应量（`totalSupply`） | 注册币对数 | 备注 |
| :--- | :--- | :--- | --: | --: | :-: | :--- |
| `TRX` | 原生 | Lock / Release | `6,873.500677 TRX` | — | 2 | 当前约 `$1,831` |
| `USDT` | `TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t` | Lock / Release | `158,997.260865 USDT` | 94.18B | 20 | 90 天实际释放 `522,265.99 USDT` |
| `USDC` | `TEkxiTehnzSmSe2XqrBj4w32RUN966rdz8` | Lock / Release | `0 USDC` | 27.93M | 12 | 余额为 0，90 天无流水 |
| `GZX` (`GZX@tron`) | `TPo1d87TRoEQcp6NejffgcodA37YfeBtN6` | Mint / Burn（`WrappedToken`，`owner = TokenManagerProxy`） | `0` | `12,215,660 GZX`（15 位精度） | 2 | 90 天无铸造/释放流水 |
| `MNT` (`MNT@trx`) | `TQ67j5ywRTWRSee3TUMkVJvYuoCk7BgNyJ` | Mint / Burn（`WrappedToken`，`owner = TokenManagerProxy`） | `0` | `11.234567 MNT`（6 位精度） | 7 | 极小测试级供应量，90 天无流水 |

### 3.4 治理权限、缓解机制与影响定性

1. **全网受影响面极小且高度单一**：近 90 天全网唯一有真实资金与生产业务的 BN128 使用方就是 **Wanchain 跨链桥**（当前直接托管约 **`$16.09 万`**，90 天跨链释放流水约 **`$52.23 万`**）；其余所有 BN128 活跃合约均为 `< $1` 的开发示例。
2. **治理权限放大面需关注**：`GroupApprove`（`TQEzFttNHD5CKXPkQvLQ8sUp8qso3fcfhg`）同时是 `CrossProxy`、`TokenManagerProxy`、`OracleProxy`（`TAf6m9w3Q6F9mRmRi3MXXJyRePSnaMd7Mu`）和 `SignatureVerifier`（`TTTPRyPdC2ykSYGDF2A86vwxufuP651FMP`）4 个核心代理合约的 `owner()`；且 `86,145,992` 交易证实其确实通过 BN128 验签执行过 `CrossProxy.upgradeTo(...)`（`0x3659cfe6`）。
3. **现有链上访问控制缓解措施**：
   - `CrossDelegateV7.smgRelease` 配置了调用者白名单（`getSmgAuthorizedCallerCount() = 1`，仅 `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu`），外部未授权地址不能直接提交伪造签名调用 `smgRelease`。
   - `GroupApprove` 的治理执行依赖预先提交的 `proposal`（受 `foundation = TPM7MaApxYUwVs63JpUo9o7mFFZpghKehJ` 管控），并非任意外部地址可直接发起任意升级提案。
4. **与 BN254 安全预警的密码学对应关系**：
   - 2026-12-06 以太坊基金会关于 BN254 的安全预警主要针对**配对目标群离散对数（tower-NFS 导致 `0x08` `ecPairing` / Groth16 / KZG / PLONK 的安全强度下探至约 100 bit）**。
   - **TRON 主网近 90 天 `0x08` 调用严格为 0**；Wanchain 跨链桥与 `SchnorrExampleTron*` 仅在 `G1` 群上使用 `0x06`/`0x07` 做 Schnorr 签名验证（依赖 `G1` ECDLP 约 128 bit 安全性，不涉及配对）。
   - **结论**：当前 TRON 主网**不存在活跃的 `0x08` 配对风险资金敞口**；若未来出于长期规划推动 BN128（`0x06`/`0x07`/`0x08`）弃用或引导迁移至 BLS12-381（TIP-2537）/ secp256k1，**唯一需协同沟通迁移的存量生产业务为 Wanchain 跨链桥**（涉及约 `$16.1 万` 托管资金与 90 天约 `$52.2 万` 释放流水）。

---

## 4. 全部 94 笔确认 BN128 调用交易完整清单

> 按区块高度降序排列（最新 → 最早）；每笔均已通过 `debug_traceCall`（`callTracer`）逐笔实证，且与链上 `SUCCESS` 回执完全一致。

| # | 区块高度 | UTC 时间 | TxIdx | 交易哈希（TxHash） | 发起地址（Sender） | 入口合约 / 函数 | BN128 执行合约 | `0x06`/`0x07`/`0x08` | Energy |
| :-: | --: | :--- | --: | :--- | :--- | :--- | :--- | :---: | --: |
| 1 | `88,539,528` | `2026-12-03T10:16:51Z` | 304 | [`2136034785944be956967ffa02bc4d47aef33b4738a5c677ee079e0d4677c957`](https://tronscan.org/#/transaction/2136034785944be956967ffa02bc4d47aef33b4738a5c677ee079e0d4677c957) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 2 | `88,447,878` | `2026-11-30T05:53:00Z` | 52 | [`1b25299b1bbbb84c82214587ed2f6dec1a4fe5ce34810178a1332a401a54d101`](https://tronscan.org/#/transaction/1b25299b1bbbb84c82214587ed2f6dec1a4fe5ce34810178a1332a401a54d101) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 3 | `88,411,471` | `2026-11-28T23:32:09Z` | 200 | [`0f7bbc3db6a0cada478a56772731a272bd9e930add011c012d9fcd43632a08e9`](https://tronscan.org/#/transaction/0f7bbc3db6a0cada478a56772731a272bd9e930add011c012d9fcd43632a08e9) | `TQ6pXbw1vyPoWFG4vKPNUsY1QPnH6wYfpQ` | `SchnorrExampleTronV3`<br>`withdrawBatch` (`0x3009d714`) | `SchnorrExampleTronV3` | `2` / `4` / `0` | 265,916 |
| 4 | `88,149,742` | `2026-11-19T21:21:45Z` | 188 | [`68d03ef9a867e46fc037c2ce129b578c7714dbc382ddac8e5644775d00ec4d73`](https://tronscan.org/#/transaction/68d03ef9a867e46fc037c2ce129b578c7714dbc382ddac8e5644775d00ec4d73) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 5 | `88,149,657` | `2026-11-19T21:17:30Z` | 151 | [`322f1906e6247c3885921baee80f0f3d6335a5398217c5edf2c2131378cefd32`](https://tronscan.org/#/transaction/322f1906e6247c3885921baee80f0f3d6335a5398217c5edf2c2131378cefd32) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 6 | `88,080,553` | `2026-11-17T11:40:51Z` | 185 | [`81a73154e06a605f17550cde9a728fb0e1a0b51b3be3687c0f4591971ab1f8ff`](https://tronscan.org/#/transaction/81a73154e06a605f17550cde9a728fb0e1a0b51b3be3687c0f4591971ab1f8ff) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 7 | `87,957,115` | `2026-11-13T04:46:42Z` | 401 | [`7f17da2a7495c2ae43dda703e4067275f518e7af23c33ede135798037de1f1cc`](https://tronscan.org/#/transaction/7f17da2a7495c2ae43dda703e4067275f518e7af23c33ede135798037de1f1cc) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 8 | `87,934,890` | `2026-11-12T10:15:09Z` | 154 | [`4d7a77357ab5db188ca5fa67adc4e350a54f8158abfcc53a7b7c15c472f3b3a7`](https://tronscan.org/#/transaction/4d7a77357ab5db188ca5fa67adc4e350a54f8158abfcc53a7b7c15c472f3b3a7) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 9 | `87,930,319` | `2026-11-12T06:26:36Z` | 28 | [`8e6d8c574d460066bc37033e8c95baac1c17fbbe2fd48e144a31c07f95a0aa63`](https://tronscan.org/#/transaction/8e6d8c574d460066bc37033e8c95baac1c17fbbe2fd48e144a31c07f95a0aa63) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 10 | `87,906,688` | `2026-11-11T10:44:39Z` | 19 | [`230e0c05c2aa443c234731577a845772525d247c0df958a4d60220ee96fdc961`](https://tronscan.org/#/transaction/230e0c05c2aa443c234731577a845772525d247c0df958a4d60220ee96fdc961) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 11 | `87,827,019` | `2026-11-08T16:19:54Z` | 264 | [`431b8e804e2c7024ef319ac127d84e6b9506e6fe1ab2c04fe98b37ad0e4728ab`](https://tronscan.org/#/transaction/431b8e804e2c7024ef319ac127d84e6b9506e6fe1ab2c04fe98b37ad0e4728ab) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 12 | `87,820,146` | `2026-11-08T10:36:09Z` | 104 | [`4be1af91e6b38d1354b91f518a657849ebdc60cfba0844e0777044b05213ff04`](https://tronscan.org/#/transaction/4be1af91e6b38d1354b91f518a657849ebdc60cfba0844e0777044b05213ff04) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 13 | `87,773,829` | `2026-11-06T19:59:42Z` | 271 | [`79ae994273bba7531f809225117915d1d44780f96f460ba9d5e3fd039cb306b4`](https://tronscan.org/#/transaction/79ae994273bba7531f809225117915d1d44780f96f460ba9d5e3fd039cb306b4) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 14 | `87,773,180` | `2026-11-06T19:27:15Z` | 51 | [`11728eae95ba5c72339e10ab5b62a6012c419eef479a27628ce5d8f42e45d9a4`](https://tronscan.org/#/transaction/11728eae95ba5c72339e10ab5b62a6012c419eef479a27628ce5d8f42e45d9a4) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 15 | `87,649,374` | `2026-11-02T12:13:45Z` | 403 | [`bcf742ab192260edca5b9ce0675260071813d6cf8230d8218d53529ce7d4acad`](https://tronscan.org/#/transaction/bcf742ab192260edca5b9ce0675260071813d6cf8230d8218d53529ce7d4acad) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 16 | `87,643,353` | `2026-11-02T07:12:36Z` | 296 | [`893b040c0d0dd7e4fcad7805820176f13f8973e64049e3163ec861f506061d1d`](https://tronscan.org/#/transaction/893b040c0d0dd7e4fcad7805820176f13f8973e64049e3163ec861f506061d1d) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 17 | `87,606,553` | `2026-11-01T00:31:36Z` | 193 | [`39e252711f4093adcd5efca60ae3f5966c1ffc1fb2cd8ad03a782593d931fca0`](https://tronscan.org/#/transaction/39e252711f4093adcd5efca60ae3f5966c1ffc1fb2cd8ad03a782593d931fca0) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 18 | `87,527,089` | `2026-10-29T06:16:15Z` | 220 | [`160725849acf3df4162d7ce79c033b30fe51497d7278ef8997f8bd16d7b2ab97`](https://tronscan.org/#/transaction/160725849acf3df4162d7ce79c033b30fe51497d7278ef8997f8bd16d7b2ab97) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 19 | `87,422,586` | `2026-10-25T15:09:36Z` | 409 | [`bd06fc40d20b0c833b4c40bebd28054a39627089b9f71dbd6df247a0934f05a2`](https://tronscan.org/#/transaction/bd06fc40d20b0c833b4c40bebd28054a39627089b9f71dbd6df247a0934f05a2) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 20 | `87,421,764` | `2026-10-25T14:28:30Z` | 441 | [`b8030bfd06e5def1ab49aa25c6b835a5934d310ce07ce1e764938af9d3b6fc74`](https://tronscan.org/#/transaction/b8030bfd06e5def1ab49aa25c6b835a5934d310ce07ce1e764938af9d3b6fc74) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 21 | `87,331,545` | `2026-10-22T11:15:39Z` | 160 | [`c4c26c1ceffe4813e12ee8f03f72c1f137f3e966b031630c18c7c5327a467bac`](https://tronscan.org/#/transaction/c4c26c1ceffe4813e12ee8f03f72c1f137f3e966b031630c18c7c5327a467bac) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 22 | `87,318,278` | `2026-10-22T00:12:12Z` | 227 | [`6923f5a94235e88eafecb8bd43d40aa9a28cb7ba50c54e8d9b223c5cc1990428`](https://tronscan.org/#/transaction/6923f5a94235e88eafecb8bd43d40aa9a28cb7ba50c54e8d9b223c5cc1990428) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 23 | `87,303,377` | `2026-10-21T11:46:51Z` | 197 | [`18f1d23db1efdef56018f4c47e1f92ca67f5f546399a229f2555ee54d531d8f4`](https://tronscan.org/#/transaction/18f1d23db1efdef56018f4c47e1f92ca67f5f546399a229f2555ee54d531d8f4) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 24 | `87,282,390` | `2026-10-20T18:17:18Z` | 218 | [`6c5f905175ec6e4e34ba32136c1e54be1e057311c7bee9a28d11e01da136642c`](https://tronscan.org/#/transaction/6c5f905175ec6e4e34ba32136c1e54be1e057311c7bee9a28d11e01da136642c) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 25 | `87,246,256` | `2026-10-19T12:10:00Z` | 322 | [`2290ea93a3535e9b5ab638e9de11a127b7406db34d842fd2321483e2cfb6d000`](https://tronscan.org/#/transaction/2290ea93a3535e9b5ab638e9de11a127b7406db34d842fd2321483e2cfb6d000) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 26 | `87,243,225` | `2026-10-19T09:38:21Z` | 188 | [`0271652d62dcc70d1094a01f54d23bcbfaf310885faf9467efc3960909dfe88b`](https://tronscan.org/#/transaction/0271652d62dcc70d1094a01f54d23bcbfaf310885faf9467efc3960909dfe88b) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 27 | `87,194,863` | `2026-10-17T17:19:33Z` | 186 | [`7b7522e2c9c37758cac06fd709d46db1617d714f86ec73aaab130f02629c0a4d`](https://tronscan.org/#/transaction/7b7522e2c9c37758cac06fd709d46db1617d714f86ec73aaab130f02629c0a4d) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 28 | `87,183,885` | `2026-10-17T08:10:33Z` | 47 | [`51a56958683beb17cd3e1e1c0b12f7b455dcc23ed137eceae6bbd908daabd0a3`](https://tronscan.org/#/transaction/51a56958683beb17cd3e1e1c0b12f7b455dcc23ed137eceae6bbd908daabd0a3) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 29 | `87,150,829` | `2026-10-16T04:37:15Z` | 95 | [`8588a3165260cfdcce6e1cb287e042577f5d495b6ef366a014d25a506d038547`](https://tronscan.org/#/transaction/8588a3165260cfdcce6e1cb287e042577f5d495b6ef366a014d25a506d038547) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 30 | `87,149,726` | `2026-10-16T03:42:06Z` | 609 | [`1fecf97b623cdb672ebd3b572d127bbd0668bfaff0427c3ffd8ff4472e185dca`](https://tronscan.org/#/transaction/1fecf97b623cdb672ebd3b572d127bbd0668bfaff0427c3ffd8ff4472e185dca) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 31 | `87,123,317` | `2026-10-15T05:41:15Z` | 150 | [`e9adf13eb15b1381f41094873053a2b73fac481d6b49b0c60c8082a5448ac710`](https://tronscan.org/#/transaction/e9adf13eb15b1381f41094873053a2b73fac481d6b49b0c60c8082a5448ac710) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 32 | `87,123,078` | `2026-10-15T05:29:18Z` | 183 | [`ba85c00195437ea80fefa39433122b654dc68c67b7f5dc6c9b17aa9966ddc67a`](https://tronscan.org/#/transaction/ba85c00195437ea80fefa39433122b654dc68c67b7f5dc6c9b17aa9966ddc67a) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 33 | `87,120,768` | `2026-10-15T03:33:48Z` | 11 | [`b37e85c8888c8f9808f011a83d1818b32c5a63cb614bbbac718ceddd940c405e`](https://tronscan.org/#/transaction/b37e85c8888c8f9808f011a83d1818b32c5a63cb614bbbac718ceddd940c405e) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 34 | `87,106,325` | `2026-10-14T15:31:27Z` | 86 | [`dea0078c42f7acbeec82f59b73e01625b6f80d3c060301fe0606f09907c4fa49`](https://tronscan.org/#/transaction/dea0078c42f7acbeec82f59b73e01625b6f80d3c060301fe0606f09907c4fa49) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 35 | `87,074,332` | `2026-10-13T12:51:24Z` | 426 | [`4bd6591bf0ed951807d9b78ea78b410f656485f8160e35c2a6f2b79e52238362`](https://tronscan.org/#/transaction/4bd6591bf0ed951807d9b78ea78b410f656485f8160e35c2a6f2b79e52238362) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 210,880 |
| 36 | `87,074,195` | `2026-10-13T12:44:33Z` | 77 | [`c4f5aa7a79cfa0e26369cc2d8f6f7928208bf9d2bb7ea8f932defb578ee63dbe`](https://tronscan.org/#/transaction/c4f5aa7a79cfa0e26369cc2d8f6f7928208bf9d2bb7ea8f932defb578ee63dbe) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 210,880 |
| 37 | `87,062,739` | `2026-10-13T03:11:33Z` | 306 | [`e1f7a3459caf877bdb1427112a67b0c819b594967aa3d2fd983d6006fb8a2711`](https://tronscan.org/#/transaction/e1f7a3459caf877bdb1427112a67b0c819b594967aa3d2fd983d6006fb8a2711) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 38 | `87,062,262` | `2026-10-13T02:47:42Z` | 251 | [`c4b32b4468b8064afac0fda1193653ab197c62283de207a5db0418727a62cddf`](https://tronscan.org/#/transaction/c4b32b4468b8064afac0fda1193653ab197c62283de207a5db0418727a62cddf) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 39 | `87,006,934` | `2026-10-11T04:40:30Z` | 95 | [`d273f82af3a5a49fde6fcc1ebd1bb62e76cd3d03f58848eddc71a89e19dfd2fa`](https://tronscan.org/#/transaction/d273f82af3a5a49fde6fcc1ebd1bb62e76cd3d03f58848eddc71a89e19dfd2fa) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 40 | `87,006,429` | `2026-10-11T04:15:15Z` | 43 | [`1455122422330f56835f33ffb9f917f4898929a1888539db028c6dd85a3cd859`](https://tronscan.org/#/transaction/1455122422330f56835f33ffb9f917f4898929a1888539db028c6dd85a3cd859) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 41 | `86,984,111` | `2026-10-10T09:39:03Z` | 471 | [`937fe8008f91dd0f538d12930fe41f0d30313a3b363e9cca5c506a4fd43aab47`](https://tronscan.org/#/transaction/937fe8008f91dd0f538d12930fe41f0d30313a3b363e9cca5c506a4fd43aab47) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 42 | `86,977,168` | `2026-10-10T03:51:48Z` | 207 | [`1a17cf007249f4b1fc47cf7d601ab9c62f5fa5edebb35023e2c4bb0aa57bf530`](https://tronscan.org/#/transaction/1a17cf007249f4b1fc47cf7d601ab9c62f5fa5edebb35023e2c4bb0aa57bf530) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 43 | `86,972,479` | `2026-10-09T23:57:15Z` | 157 | [`d9ab6c4ccef34acc5deb281fcaa32615536b7196231b3e6463cd2ea0fa2cd732`](https://tronscan.org/#/transaction/d9ab6c4ccef34acc5deb281fcaa32615536b7196231b3e6463cd2ea0fa2cd732) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 44 | `86,960,007` | `2026-10-09T13:33:33Z` | 536 | [`56a2b0a849e7ab6618b28d56d77d275bbf517a361a1d7d590ffd61403594689d`](https://tronscan.org/#/transaction/56a2b0a849e7ab6618b28d56d77d275bbf517a361a1d7d590ffd61403594689d) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 45 | `86,932,711` | `2026-10-08T14:48:21Z` | 291 | [`fed71203d87f36246daa467912713a5b868f068bef784e57f4ec55f3ee077f64`](https://tronscan.org/#/transaction/fed71203d87f36246daa467912713a5b868f068bef784e57f4ec55f3ee077f64) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 46 | `86,921,705` | `2026-10-08T05:37:51Z` | 264 | [`3d6633d088f14475301526a0d4a8ffabcb42588c3d34d0297182227b6ac6ce40`](https://tronscan.org/#/transaction/3d6633d088f14475301526a0d4a8ffabcb42588c3d34d0297182227b6ac6ce40) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 47 | `86,916,270` | `2026-10-08T01:06:06Z` | 399 | [`74f29ef2cfe8843e2f5308ae509c26ac170733ffbd139d0cfcac835fa65ac364`](https://tronscan.org/#/transaction/74f29ef2cfe8843e2f5308ae509c26ac170733ffbd139d0cfcac835fa65ac364) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 48 | `86,903,379` | `2026-10-07T14:21:21Z` | 4 | [`9a8fe3220dd6d7ca581ce3f8444ccf944e892ada1c2163727d4b54f80d908f86`](https://tronscan.org/#/transaction/9a8fe3220dd6d7ca581ce3f8444ccf944e892ada1c2163727d4b54f80d908f86) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 49 | `86,897,052` | `2026-10-07T09:04:54Z` | 187 | [`c5bfdd9b86cce0f19620984ab44c264f39c79f537c9649b5983e0c5994f2576f`](https://tronscan.org/#/transaction/c5bfdd9b86cce0f19620984ab44c264f39c79f537c9649b5983e0c5994f2576f) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 50 | `86,895,745` | `2026-10-07T07:59:33Z` | 316 | [`d4b838ef0f37e8fe5462d213f11ee58f79e1db96aa6391e405a3e92a87acf3e8`](https://tronscan.org/#/transaction/d4b838ef0f37e8fe5462d213f11ee58f79e1db96aa6391e405a3e92a87acf3e8) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 51 | `86,892,454` | `2026-10-07T05:14:54Z` | 151 | [`ffd06394704e6021f2e3a94350c77770e5254179d01df5247aff0311fd38db46`](https://tronscan.org/#/transaction/ffd06394704e6021f2e3a94350c77770e5254179d01df5247aff0311fd38db46) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 52 | `86,892,225` | `2026-10-07T05:03:27Z` | 16 | [`8bdd5535177af690da5f1f54d6c57208ca2945e2da76d25c948c818697eba6d6`](https://tronscan.org/#/transaction/8bdd5535177af690da5f1f54d6c57208ca2945e2da76d25c948c818697eba6d6) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 53 | `86,858,914` | `2026-10-06T01:17:30Z` | 66 | [`48c5043175311d308781dfbc96b03952fa59a6ebbc795f1064e676a66ad2099f`](https://tronscan.org/#/transaction/48c5043175311d308781dfbc96b03952fa59a6ebbc795f1064e676a66ad2099f) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 54 | `86,844,848` | `2026-10-05T13:34:00Z` | 592 | [`45cf5d42efff2c3b6ca447d419062adc0921be886afced5e0a2be2ac9d0e20e8`](https://tronscan.org/#/transaction/45cf5d42efff2c3b6ca447d419062adc0921be886afced5e0a2be2ac9d0e20e8) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 55 | `86,844,455` | `2026-10-05T13:14:21Z` | 383 | [`edf149862325469e08e47503bcd537fd7a8af745bfee27a947c5900aba68073f`](https://tronscan.org/#/transaction/edf149862325469e08e47503bcd537fd7a8af745bfee27a947c5900aba68073f) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 56 | `86,838,729` | `2026-10-05T08:27:57Z` | 469 | [`b232a85b2bca56e8178600a6548498dbb04ded86071aa65e16aeaa6f2bdfa10b`](https://tronscan.org/#/transaction/b232a85b2bca56e8178600a6548498dbb04ded86071aa65e16aeaa6f2bdfa10b) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 57 | `86,792,358` | `2026-10-03T17:48:42Z` | 218 | [`8d0da3745fdc3f1d0d952d1bb9194d51cb0ae31a87f15abf7a7e7c14bf5abbff`](https://tronscan.org/#/transaction/8d0da3745fdc3f1d0d952d1bb9194d51cb0ae31a87f15abf7a7e7c14bf5abbff) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 58 | `86,772,911` | `2026-10-03T01:36:09Z` | 99 | [`4dea797931754570c4babe1054a1784ff38bc9259fcd01883e045d7744ed98a0`](https://tronscan.org/#/transaction/4dea797931754570c4babe1054a1784ff38bc9259fcd01883e045d7744ed98a0) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 59 | `86,750,532` | `2026-10-02T06:56:54Z` | 22 | [`2dc9cb0d7e52d8125f693d1569a81c5f9edc27e91cabe2c887e430347615229a`](https://tronscan.org/#/transaction/2dc9cb0d7e52d8125f693d1569a81c5f9edc27e91cabe2c887e430347615229a) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 60 | `86,718,291` | `2026-10-01T04:04:21Z` | 267 | [`baa0b5d320a218f8d5a491e7a41011e82c5e42d81a492bffb4315779b9923a2a`](https://tronscan.org/#/transaction/baa0b5d320a218f8d5a491e7a41011e82c5e42d81a492bffb4315779b9923a2a) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 61 | `86,717,863` | `2026-10-01T03:42:57Z` | 238 | [`7aa7e87820a446c856a6420299377c9a0a62c5e4f732dba1b697aba8d542b34c`](https://tronscan.org/#/transaction/7aa7e87820a446c856a6420299377c9a0a62c5e4f732dba1b697aba8d542b34c) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 62 | `86,717,845` | `2026-10-01T03:42:03Z` | 112 | [`af41262f1fdc4b9cc5f61b4720ec414054832578c54ff0fa65af2ee548c5e929`](https://tronscan.org/#/transaction/af41262f1fdc4b9cc5f61b4720ec414054832578c54ff0fa65af2ee548c5e929) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 63 | `86,686,175` | `2026-09-30T01:17:00Z` | 230 | [`ba0646b4ccac1f0874ce185b790adc517bdd3c87858ed6abd90c93eef776d1ab`](https://tronscan.org/#/transaction/ba0646b4ccac1f0874ce185b790adc517bdd3c87858ed6abd90c93eef776d1ab) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 64 | `86,669,634` | `2026-09-29T11:29:39Z` | 16 | [`19b2f032cb4ea9d5c943f90152a7498854d1886efefaa456796e364b0895e0e4`](https://tronscan.org/#/transaction/19b2f032cb4ea9d5c943f90152a7498854d1886efefaa456796e364b0895e0e4) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 65 | `86,664,918` | `2026-09-29T07:33:45Z` | 143 | [`9ba4cc7be26cb9fc1b3fa51a9fad40f536f31c811cf4ef24228e088f1a762b77`](https://tronscan.org/#/transaction/9ba4cc7be26cb9fc1b3fa51a9fad40f536f31c811cf4ef24228e088f1a762b77) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 66 | `86,664,461` | `2026-09-29T07:10:54Z` | 187 | [`112170cb9faf33c55cd77d5315167956e47034d51a472966b7c5ba35091a691a`](https://tronscan.org/#/transaction/112170cb9faf33c55cd77d5315167956e47034d51a472966b7c5ba35091a691a) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 67 | `86,643,714` | `2026-09-28T13:53:15Z` | 324 | [`aaceed7cd30893093fb2af2b45fb3024f430cf925ec907c4770ce0a3e7fc74e9`](https://tronscan.org/#/transaction/aaceed7cd30893093fb2af2b45fb3024f430cf925ec907c4770ce0a3e7fc74e9) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 68 | `86,610,743` | `2026-09-27T10:24:12Z` | 295 | [`fceb0119ff266a8535175538dceaeab0152886f1b014fe6373f0863891702237`](https://tronscan.org/#/transaction/fceb0119ff266a8535175538dceaeab0152886f1b014fe6373f0863891702237) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 69 | `86,608,175` | `2026-09-27T08:15:48Z` | 140 | [`eeadd68b11ea545ef5a2e169573c820b7fb20db23cf35a51ada3472743b87675`](https://tronscan.org/#/transaction/eeadd68b11ea545ef5a2e169573c820b7fb20db23cf35a51ada3472743b87675) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 70 | `86,563,833` | `2026-09-25T19:18:06Z` | 1 | [`121cb30e03dc94a0457083ca4c883d1d5b4419eb781b7e4364bd19655691bd78`](https://tronscan.org/#/transaction/121cb30e03dc94a0457083ca4c883d1d5b4419eb781b7e4364bd19655691bd78) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 71 | `86,563,749` | `2026-09-25T19:13:54Z` | 171 | [`b25c38984435f01c0683bec2133015ac61bea68a64e4ce745efc482f1d85525a`](https://tronscan.org/#/transaction/b25c38984435f01c0683bec2133015ac61bea68a64e4ce745efc482f1d85525a) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 72 | `86,558,292` | `2026-09-25T14:40:57Z` | 98 | [`aa7f97697fdba3e28159b8485fcb6c802d86309ecef30218ccfd0e448779c01c`](https://tronscan.org/#/transaction/aa7f97697fdba3e28159b8485fcb6c802d86309ecef30218ccfd0e448779c01c) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 73 | `86,552,010` | `2026-09-25T09:26:45Z` | 224 | [`b3b0f53f1b78a68b23dd25702694e411aa3618659b9eb314acc0a0089076828b`](https://tronscan.org/#/transaction/b3b0f53f1b78a68b23dd25702694e411aa3618659b9eb314acc0a0089076828b) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 74 | `86,542,074` | `2026-09-25T01:09:51Z` | 42 | [`9255dcb0bcb03169859da3511d2098771f64362adc092aa40048c218b40f526f`](https://tronscan.org/#/transaction/9255dcb0bcb03169859da3511d2098771f64362adc092aa40048c218b40f526f) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 75 | `86,489,362` | `2026-09-23T05:13:27Z` | 106 | [`c7f707ac41d379283c9661f377d921ba690d0eb8238f707d23b0f85a99cacd48`](https://tronscan.org/#/transaction/c7f707ac41d379283c9661f377d921ba690d0eb8238f707d23b0f85a99cacd48) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 76 | `86,449,374` | `2026-09-21T19:53:33Z` | 227 | [`e2df5fe08feaf36968d21a2789d792b5ac50753f045cbc76924a521c1559ea13`](https://tronscan.org/#/transaction/e2df5fe08feaf36968d21a2789d792b5ac50753f045cbc76924a521c1559ea13) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 77 | `86,449,321` | `2026-09-21T19:50:54Z` | 464 | [`3d24662b790006006499eed2675d730c245d170879c3a44650bc7eb8ec22320f`](https://tronscan.org/#/transaction/3d24662b790006006499eed2675d730c245d170879c3a44650bc7eb8ec22320f) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 78 | `86,441,098` | `2026-09-21T12:59:39Z` | 31 | [`fe2ba6feeaefb0e61006f43b09ebd703990db230fe2d9c65026c63f19fbcad44`](https://tronscan.org/#/transaction/fe2ba6feeaefb0e61006f43b09ebd703990db230fe2d9c65026c63f19fbcad44) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 284,851 |
| 79 | `86,431,349` | `2026-09-21T04:52:00Z` | 103 | [`23cb436337eb7e02ec36dd2c6e8680a6e18ae38fb42e98cc7228e8de00906486`](https://tronscan.org/#/transaction/23cb436337eb7e02ec36dd2c6e8680a6e18ae38fb42e98cc7228e8de00906486) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 80 | `86,422,240` | `2026-09-20T21:16:27Z` | 370 | [`eea9f35571b24400ea5a6d5f2270a7085775742ca2a22ad54fc2642ad3fd59f4`](https://tronscan.org/#/transaction/eea9f35571b24400ea5a6d5f2270a7085775742ca2a22ad54fc2642ad3fd59f4) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 81 | `86,413,337` | `2026-09-20T13:51:12Z` | 151 | [`45e90a3599baa99b68c69219a3118f6c007231b6b752681b5f15ac6d421c69fb`](https://tronscan.org/#/transaction/45e90a3599baa99b68c69219a3118f6c007231b6b752681b5f15ac6d421c69fb) | `TSqQQDnd9KraaGdBDB1kkrPZbLCtyFiPG8` | `SchnorrExampleTron`<br>`withdraw` (`0xf6502896`) | `SchnorrExampleTron` | `1` / `2` / `0` | 145,589 |
| 82 | `86,413,080` | `2026-09-20T13:38:21Z` | 403 | [`32c9a2be99c5acc9271d94c536e145a75979859bae79191c3ff2735182bcdfd4`](https://tronscan.org/#/transaction/32c9a2be99c5acc9271d94c536e145a75979859bae79191c3ff2735182bcdfd4) | `TSqQQDnd9KraaGdBDB1kkrPZbLCtyFiPG8` | `SchnorrExampleTron`<br>`withdraw` (`0xf6502896`) | `SchnorrExampleTron` | `1` / `2` / `0` | 75,624 |
| 83 | `86,401,364` | `2026-09-20T03:52:21Z` | 199 | [`39f43be0954abf4c6d0209b7e41f26a87cc422c1409247616831edb3f8a3523d`](https://tronscan.org/#/transaction/39f43be0954abf4c6d0209b7e41f26a87cc422c1409247616831edb3f8a3523d) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 84 | `86,386,188` | `2026-09-19T15:13:21Z` | 171 | [`8a6b3d5574172997194f278ee0d02b9e128ce1a6ad71bb3d66569c643b826de1`](https://tronscan.org/#/transaction/8a6b3d5574172997194f278ee0d02b9e128ce1a6ad71bb3d66569c643b826de1) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 85 | `86,347,780` | `2026-09-18T07:12:27Z` | 231 | [`c583713fef9a4bed5956f4bc0e9f6b701118611f5a34ee50f870138274e3eae4`](https://tronscan.org/#/transaction/c583713fef9a4bed5956f4bc0e9f6b701118611f5a34ee50f870138274e3eae4) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 210,880 |
| 86 | `86,338,081` | `2026-09-17T23:07:18Z` | 232 | [`162668e4d3164e086b386c1061c6c50aee84aca05e8f0d6084dfa6fb3ad874eb`](https://tronscan.org/#/transaction/162668e4d3164e086b386c1061c6c50aee84aca05e8f0d6084dfa6fb3ad874eb) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 87 | `86,330,860` | `2026-09-17T17:06:09Z` | 557 | [`56cd3b51c69fdce421a3d56901ac3b7e9bc9d771d58e7070dec7400469953799`](https://tronscan.org/#/transaction/56cd3b51c69fdce421a3d56901ac3b7e9bc9d771d58e7070dec7400469953799) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 88 | `86,330,578` | `2026-09-17T16:52:03Z` | 561 | [`8bbcfebfb72b096da910d1cb4cff34398a3881b172c79d874877249e2c9007ae`](https://tronscan.org/#/transaction/8bbcfebfb72b096da910d1cb4cff34398a3881b172c79d874877249e2c9007ae) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 89 | `86,330,360` | `2026-09-17T16:41:09Z` | 0 | [`94f44294d5eea549039ffc8b205c77a417a06bf287970c19b427c06a4f5819e2`](https://tronscan.org/#/transaction/94f44294d5eea549039ffc8b205c77a417a06bf287970c19b427c06a4f5819e2) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 90 | `86,325,930` | `2026-09-17T12:59:39Z` | 174 | [`db5fb04dd0eed8847417e5a6ed5b0494830ee84aab7c52361e1a780f503ce24e`](https://tronscan.org/#/transaction/db5fb04dd0eed8847417e5a6ed5b0494830ee84aab7c52361e1a780f503ce24e) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 210,880 |
| 91 | `86,292,270` | `2026-09-16T08:56:09Z` | 406 | [`996eb90aafb1815ca1b8ee4427859f2ba73a2af4306073d237133cc937852075`](https://tronscan.org/#/transaction/996eb90aafb1815ca1b8ee4427859f2ba73a2af4306073d237133cc937852075) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 144,880 |
| 92 | `86,292,002` | `2026-09-16T08:42:45Z` | 89 | [`3dd24a1c74062af8f1aee12481cc1627aa074a17f90ef07db937a229b7098539`](https://tronscan.org/#/transaction/3dd24a1c74062af8f1aee12481cc1627aa074a17f90ef07db937a229b7098539) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 144,880 |
| 93 | `86,287,078` | `2026-09-16T04:36:27Z` | 396 | [`1a7a1e3901a1e39dacd23826cb945e80ecd7f76d3f8a088a5b357753e8f25798`](https://tronscan.org/#/transaction/1a7a1e3901a1e39dacd23826cb945e80ecd7f76d3f8a088a5b357753e8f25798) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `CrossProxy`<br>`smgRelease` (`0x73fa58f5`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 218,851 |
| 94 | `86,145,992` | `2026-09-11T07:00:12Z` | 196 | [`d788556e2053f284cd9f9d38f2db3e95e4525c4c5aaad1de4c4d8ff353503f66`](https://tronscan.org/#/transaction/d788556e2053f284cd9f9d38f2db3e95e4525c4c5aaad1de4c4d8ff353503f66) | `TV7AQtasVoKD3auyCrhj8dwoHMmFx6qsFu` | `GroupApprove`<br>`approveAndExecute` (`0x413df8aa`) | `Bn128SchnorrVerifier` | `1` / `2` / `0` | 58,854 |

---

## 5. 其余候选合约与部署交易核验记录（均确认 0 次 BN128 调用）

### 5.1 全部 14 个 90 天活跃候选合约字节码反汇编汇总

| 合约地址 | 名称 | 筛选类别 | 90 天活跃高度数 | 字节码长度 | `CALL*` 总数 | `PUSH 06/07/08` | `CALL*` 邻近 `06/07/08` 指令 | 90 天实证结果 |
| :--- | :--- | :--- | --: | --: | --: | :---: | :--- | :--- |
| `TCf4ky4vGAXsVQzBwjdf9hoMhWmonpaYKB` | `Bn128SchnorrVerifier` | `exact_bb` | 91 | 2,744 B | 3 | `1`/`1`/`0` | `STATICCALL@1402[0x07@-2]`, `STATICCALL@1558[0x06@-2]` | **确认命中 91 笔** |
| `TXn9EiNndb7YXwN96AGqF9k3YwQMFDLjZK` | `-` | `bn254_prime_call` | 25 | 10,057 B | 1 | `0`/`0`/`0` | 无 | 纯域/Hash 运算，无 BN128 预编译调用（`0` 次） |
| `TYyhPon72Uxw3CcDjjsKge3itazWH3oiNp` | `AuthorizedVariableShiel_be4c84a9` | `bn254_prime_call` | 7 | 8,600 B | 8 | `5`/`3`/`1` | 无 | 纯域/Hash 运算，无 BN128 预编译调用（`0` 次） |
| `TL8fUbECdtMhibrUa1MNhR8McyAKLF7zVM` | `WithdrawStatementRegistry` | `bn254_prime_call` | 6 | 4,021 B | 1 | `0`/`0`/`0` | 无 | 纯域/Hash 运算，无 BN128 预编译调用（`0` 次） |
| `TDx8mRC5snkgUXGenQEHxW5pnbT2SKij8U` | `AuthorizedTwoPhaseSwapExecutor` | `bn254_prime_call` | 5 | 9,918 B | 10 | `14`/`7`/`1` | 无 | 纯域/Hash 运算，无 BN128 预编译调用（`0` 次） |
| `THU31hPDxeNV7L4s6wb215Ab8LmzV7ZWK1` | `SchnorrExampleTron` | `exact_bb` | 5 | 14,038 B | 6 | `1`/`1`/`0` | `STATICCALL@3069[0x07@-2]`, `STATICCALL@3225[0x06@-2]` | **确认命中 2 笔** |
| `TARx7hxW773xYfvSSwffXA9va6P7HDYBH2` | `SchnorrExampleTronV3` | `exact_bb` | 4 | 21,744 B | 7 | `5`/`5`/`20` | `STATICCALL@5788[0x07@-2]`, `STATICCALL@5944[0x06@-2]` | **确认命中 1 笔** |
| `TTBTvpWx1gUXAvNkzidHGHqQdKaUiaBusb` | `SchnorrExampleTronV3` | `exact_bb` | 2 | 21,728 B | 8 | `5`/`5`/`20` | `STATICCALL@5761[0x07@-2]`, `STATICCALL@5917[0x06@-2]` | 仅部署或仅调用非验签函数（`0` 次） |
| `TGJ3u4oPjaNfo9DEZfjgcNEGHZR8oeXqWi` | `DepositStatementRegistry` | `bn254_prime_call` | 2 | 4,021 B | 1 | `0`/`0`/`0` | 无 | 纯域/Hash 运算，无 BN128 预编译调用（`0` 次） |
| `TRkHxXa7JW7dRjuQrxpB4kUZjTNXUyBahZ` | `-` | `bn254_prime_call` | 1 | 20,617 B | 14 | `5`/`6`/`8` | 无 | 纯域/Hash 运算，无 BN128 预编译调用（`0` 次） |
| `TSMEe8Uai2R1Cjai1WoUprXS6N41NJMCch` | `-` | `exact_bb` | 1 | 519 B | 1 | `0`/`0`/`1` | `CALL@77[0x08@-2]` | 仅部署（`87,824,505`），未曾调用 |
| `TMCBNd3BUxekJQvx7YfffwMrKbszN7Byv8` | `SchnorrExampleTron` | `exact_bb` | 1 | 18,412 B | 8 | `16`/`1`/`0` | `STATICCALL@4858[0x07@-2]`, `STATICCALL@5014[0x06@-2]` | 仅部署或仅调用非验签函数（`0` 次） |
| `TYbmKyxxFTYD6zEpUeM3gHXSKvKyvZDPpo` | `SchnorrExampleTron` | `exact_bb` | 1 | 18,412 B | 8 | `16`/`1`/`0` | `STATICCALL@4858[0x07@-2]`, `STATICCALL@5014[0x06@-2]` | 仅部署或仅调用非验签函数（`0` 次） |
| `TYgUNXGeg9orBcVi1npF3Rr2XZq3btr793` | `SchnorrExampleTron` | `exact_bb` | 1 | 10,144 B | 5 | `1`/`1`/`0` | `STATICCALL@1910[0x07@-2]`, `STATICCALL@2066[0x06@-2]` | 仅部署或仅调用非验签函数（`0` 次） |

### 5.2 90 天内全部 8 笔 BN128 相关 `CreateSmartContract` 部署交易

> 经反汇编全部 8 笔部署交易的构造函数前缀（`CODECOPY` + `RETURN` 之前），**全部 `initCalls = 0`**，无任何构造函数内调用 BN128 预编译的行为。

| 区块高度 | UTC 时间 | 交易哈希 | 部署合约地址 / 名称 | 链上状态 | 构造函数 / 总长度 | 运行时预编译位置 |
| --: | :--- | :--- | :--- | :---: | :---: | :--- |
| `88,389,863` | `2026-11-28T05:31:27Z` | [`08c21fcf775125db5a665910b8f40e406df96de6bdd86fa58dee658c383189ef`](https://tronscan.org/#/transaction/08c21fcf775125db5a665910b8f40e406df96de6bdd86fa58dee658c383189ef) | `TARx7hxW773xYfvSSwffXA9va6P7HDYBH2` (`SchnorrExampleTronV3`) | `SUCCESS` | `2563` / `24532` B | `STATICCALL@7013[0x07@-2]`, `STATICCALL@7169[0x06@-2]` |
| `87,824,505` | `2026-11-08T14:14:12Z` | [`d5c593ddb5c7c5d975cdf0d8e47b9638078ae5708b70b6c43d7e706fb8da5373`](https://tronscan.org/#/transaction/d5c593ddb5c7c5d975cdf0d8e47b9638078ae5708b70b6c43d7e706fb8da5373) | `TSMEe8Uai2R1Cjai1WoUprXS6N41NJMCch` | `SUCCESS` | `44` / `581` B | `CALL@119[0x08@-2]` |
| `87,502,863` | `2026-10-28T10:04:33Z` | [`25b8d518779183b20130cbc5a89fe1de9ee365259b016aa59eba69ba89ad8349`](https://tronscan.org/#/transaction/25b8d518779183b20130cbc5a89fe1de9ee365259b016aa59eba69ba89ad8349) | `TTBTvpWx1gUXAvNkzidHGHqQdKaUiaBusb` (`SchnorrExampleTronV3`) | `SUCCESS` | `2556` / `24509` B | `STATICCALL@6981[0x07@-2]`, `STATICCALL@7137[0x06@-2]` |
| `86,903,701` | `2026-10-07T14:37:27Z` | [`bb79184ffeab354f5f980461b9a0b7b4b0fcb0bbc5ad28e4dc8ba9baff41d5ef`](https://tronscan.org/#/transaction/bb79184ffeab354f5f980461b9a0b7b4b0fcb0bbc5ad28e4dc8ba9baff41d5ef) | `TMCBNd3BUxekJQvx7YfffwMrKbszN7Byv8` (`SchnorrExampleTron`) | `SUCCESS` | `2008` / `20581` B | `STATICCALL@5785[0x07@-2]`, `STATICCALL@5941[0x06@-2]` |
| `86,812,622` | `2026-10-04T10:42:12Z` | [`05649b3c522d04d6abdf757e4f52d6ea5b10c6e13dfc226533451d97a8207088`](https://tronscan.org/#/transaction/05649b3c522d04d6abdf757e4f52d6ea5b10c6e13dfc226533451d97a8207088) | `TYbmKyxxFTYD6zEpUeM3gHXSKvKyvZDPpo` (`SchnorrExampleTron`) | `SUCCESS` | `2008` / `20581` B | `STATICCALL@5785[0x07@-2]`, `STATICCALL@5941[0x06@-2]` |
| `86,343,512` | `2026-09-18T03:38:57Z` | [`7d577178d992d605a1d34e803486e3702218e4cc0f57944d23b744ae7fb81f63`](https://tronscan.org/#/transaction/7d577178d992d605a1d34e803486e3702218e4cc0f57944d23b744ae7fb81f63) | `THU31hPDxeNV7L4s6wb215Ab8LmzV7ZWK1` (`SchnorrExampleTron`) | `SUCCESS` | `2010` / `16209` B | `STATICCALL@3998[0x07@-2]`, `STATICCALL@4154[0x06@-2]` |
| `86,054,613` | `2026-09-08T02:47:09Z` | [`487dd542fc7f1d2da61cdf4ee6dba6e7f14799ba5279879db2387f2328fe3359`](https://tronscan.org/#/transaction/487dd542fc7f1d2da61cdf4ee6dba6e7f14799ba5279879db2387f2328fe3359) | `TYgUNXGeg9orBcVi1npF3Rr2XZq3btr793` (`SchnorrExampleTron`) | `SUCCESS` | `1738` / `12011` B | `STATICCALL@2699[0x07@-2]`, `STATICCALL@2855[0x06@-2]` |
| `86,053,793` | `2026-09-08T02:06:09Z` | [`64d6e3663e790f6270fa55ed2ae98838d4baf100faeef8a36b2ab982ba0d6697`](https://tronscan.org/#/transaction/64d6e3663e790f6270fa55ed2ae98838d4baf100faeef8a36b2ab982ba0d6697) | `SchnorrExampleTron` (`SchnorrExampleTron`) | `OUT_OF_ENERGY` | `1738` / `12011` B | `STATICCALL@2699[0x07@-2]`, `STATICCALL@2855[0x06@-2]` |

### 5.3 唯一 Calldata 含 TRON 预编译地址的交易

- 区块 `87,623,105`（`2026-11-01T14:19:54Z`），交易 [`3d33b3a7a7922af2103d8921b85124f2ff11f1c9196e6e19a5c694e87cbc9c5d`](https://tronscan.org/#/transaction/3d33b3a7a7922af2103d8921b85124f2ff11f1c9196e6e19a5c694e87cbc9c5d) 调用 `TLeCLR5QtkNuPD67hjGpsoEyEXvQbCC9Cw` 的 `0xa9059cbb`（TRC20 `transfer`），仅将 `0x4100...07` 作为转账接收参数，`callTracer` 实证 `0` 次 BN128 预编译调用。

---

## 6. 审计方法、覆盖边界与方案 2 离线扫描器说明

### 6.1 轻量精确审计链路（本次结论来源）

1. **Stage 1（全库字节码 + 账户普查）**：扫描 `chaindata/StateCode` 全部 `142,942` 份唯一字节码，筛选 `88` 份候选字节码（`53` 份单基本块 `PUSH 06/07/08 + CALL*` + `35` 份含 BN254 素数前缀 `30644e72e131a029b85045b68181585d` 且含 `CALL*`）；随后扫描 `StateAccountLatest` 全部 `419,143,525` 个账户，定位 `121` 个候选合约。
2. **Stage 2（90 天冷热 `ContractRuntimeState` 历史反查）**：对 121 个合约在 `state-snapshots`（`.kv`）与 `history` 中反查 90 天内每一次 `ContractRuntimeState` 变更（**覆盖所有直接调用以及任意深度 `CALL` / `STATICCALL` / `DELEGATECALL` 间接子调用**），并利用 `StateDomainChange.TxNum - StateTxRange.BeginTxNum` 精确反推出对应交易索引与 `TxHash`。
3. **Stage 3（全量 2,592,000 块交易体顺序扫描）**：直读 `ancient/` + `chaindata/`，补齐全部直接调用（含 revert）、`CreateSmartContract` 构造函数字节码、以及 calldata 含 `0x41 00{19} 06/07/08` 的交易。
4. **Stage 4（100% 逐笔 `callTracer` 验证）**：对全部 `140` 笔唯一 `TriggerSmartContract` 交易逐笔执行 `debug_traceCall`（`blockNum - 1` + `callTracer`），对链上 `SUCCESS` 与 `debug_traceCall` 回执不一致的交易自动回退 `debug_traceTransaction`；共确认 `94` 笔 BN128 命中、`44` 笔 0 调用，仅 `TXn9EiNndb...`（字节码已静态证明 `p06=p07=p08=0`）有 2 笔深度历史 `debug_traceTransaction` 超时。

### 6.2 覆盖边界

- **100% 覆盖**：全部 121 个候选合约的直接与间接成功调用、全部直接失败调用、全部 90 天新部署含 BN128 字节码的构造函数、以及 calldata 传入预编译地址的交易。
- **理论极窄盲区**：不含 BN254 素数常量、也不在单基本块内 push `0x06/0x07/0x08`、通过动态地址拼接在子调用内调用 BN128 且最终整笔 revert（未提交 `ContractRuntimeState`）的混淆合约。

### 6.3 方案 2 离线回溯全量 TVM 扫描器（`cmd/precompile-scan`）

如需零假设全量重放 TVM（覆盖包括混淆 + revert 子调用在内的所有执行路径），仓库已实现并单测通过离线只读回溯扫描器：

- **核心代码**：`vm/precompiles.go`、`vm/tvm.go`、`vm/tvm_config.go`、`actuator/vm_actuator.go`、`core/state_processor.go`、`cmd/precompile-scan/{main.go,overlay_store.go,unwind.go}`
- **主网只读副本实测**：启用 off-heap `fastcache`、`GetNoCopyCached`、`--handles 2500` 及派生 DP 指针修复后，100 块热区实测 **`2.1 blk/s` 均值（预热后 `3.0–3.4 blk/s`）、`execErrs=0`、RSS `1.92 GiB`**；全 90 天 `259.2 万` 块暴力全量重放预计需约 **1.5–2.5 天**。
