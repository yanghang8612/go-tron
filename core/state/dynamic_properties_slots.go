package state

type dpIntSlot uint8

const (
	dpSlotMaintenanceTimeInterval dpIntSlot = iota
	dpSlotNextMaintenanceTime
	dpSlotStateFlag
	dpSlotLatestBlockHeaderNumber
	dpSlotLatestBlockHeaderTimestamp
	dpSlotLatestSolidifiedBlockNum
	dpSlotWitnessPayPerBlock
	dpSlotWitnessStandbyAllowance
	dpSlotTransactionFee
	dpSlotEnergyFee
	dpSlotCreateAccountFee
	dpSlotCreateNewAccountFeeInSystemContract
	dpSlotCreateNewAccountBandwidthRate
	dpSlotTotalEnergyCurrentLimit
	dpSlotBlockEnergyUsage
	dpSlotTotalEnergyAverageTime
	dpSlotTotalNetLimit
	dpSlotTotalNetWeight
	dpSlotTotalEnergyWeight
	dpSlotTotalTronPowerWeight
	dpSlotUnfreezeDelayDays
	dpSlotMaxCpuTimeOfOneTx
	dpSlotAllowNewResourceModel
	dpSlotAllowSameTokenName
	dpSlotAllowDelegateResource
	dpSlotAllowAdaptiveEnergy
	dpSlotAllowMultiSign
	dpSlotChangeDelegation
	dpSlotAllowTvmTransferTrc10
	dpSlotAllowTvmConstantinople
	dpSlotAllowTvmSolidity059
	dpSlotAllowTvmIstanbul
	dpSlotAllowMarketTransaction
	dpSlotAllowTvmFreeze
	dpSlotAllowTvmVote
	dpSlotAllowPbft
	dpSlotAllowTvmLondon
	dpSlotAllowTvmCompatibleEvm
	dpSlotAllowDynamicEnergy
	dpSlotAllowTvmBlob
	dpSlotAllowTvmCancun
	dpSlotAllowEnergyAdjustment
	dpSlotFreeNetLimit
	dpSlotLatestProposalNum
	dpSlotTokenIdNum
	dpSlotLatestExchangeNum
	dpSlotAssetIssueFee
	dpSlotExchangeCreateFee
	dpSlotExchangeBalanceLimit
	dpSlotAccountUpgradeCost
	dpSlotForbidTransferToContract
	dpSlotUpdateAccountPermissionFee
	dpSlotTotalSignNum
	dpSlotProposalExpireTime
	dpSlotAllowShieldedTransaction
	dpSlotZenTokenID
	dpSlotTotalShieldedPoolValue
	dpSlotShieldedTransactionFee
	dpSlotShieldedTransactionCreateAccountFee
	dpSlotAdaptiveResourceLimitMultiplier
	dpSlotAdaptiveResourceLimitTargetRatio
	dpSlotTotalEnergyLimit
	dpSlotTotalEnergyTargetLimit
	dpSlotTotalEnergyAverageUsage
	dpSlotDynamicEnergyIncreaseFactor
	dpSlotDynamicEnergyMaxFactor
	dpSlotDynamicEnergyThreshold
	dpSlotMarketCancelFee
	dpSlotMarketSellFee
	dpSlotMarketQuantityLimit
	dpSlotMaxCreateAccountTxSize
	dpSlotMaxDelegateLockPeriod
	dpSlotMaxFeeLimit
	dpSlotBurnTrxAmount
	dpSlotMemoFee
	dpSlotMultiSignFee
	dpSlotWitness127PayPerBlock
	dpSlotAllowAccountAssetOptimization
	dpSlotAllowAccountStateRoot
	dpSlotAllowAssetOptimization
	dpSlotAllowCancelAllUnfreezeV2
	dpSlotAllowCreationOfContracts
	dpSlotAllowDelegateOptimization
	dpSlotAllowHigherLimitForMaxCpuTimeOfOneTx
	dpSlotAllowNewReward
	dpSlotAllowOldRewardOpt
	dpSlotCurrentCycleNumber
	dpSlotNewRewardAlgorithmEffectiveCycle
	dpSlotAllowBlackHoleOptimization
	dpSlotAllowOptimizedReturnValueOfChainId
	dpSlotAllowProtoFilterNum
	dpSlotAllowShieldedTrc20Transaction
	dpSlotAllowStrictMath
	dpSlotAllowTransactionFeePool
	dpSlotAllowTvmOsaka
	dpSlotAllowTvmPrague
	dpSlotBlockHashHistoryInstalled
	dpSlotAllowTvmSelfdestructRestriction
	dpSlotAllowTvmShanghai
	dpSlotAllowUpdateAccountName
	dpSlotConsensusLogicOptimization
	dpSlotAllowHardenResourceCalculation
	dpSlotAllowHardenExchangeCalculation
	dpSlotAllowFnDsa512
	dpSlotAllowMlDsa44
	dpSlotRemoveThePowerOfTheGr
	dpSlotTotalStoragePool
	dpSlotTotalStorageTax
	dpSlotTotalStorageReserved
	dpSlotStorageExchangeTaxRate
	dpSlotMaxFrozenTime
	dpSlotMinFrozenTime
	dpSlotMaxFrozenSupplyNumber
	dpSlotMaxFrozenSupplyTime
	dpSlotMinFrozenSupplyTime
	dpSlotWitnessAllowanceFrozenTime
	dpSlotOneDayNetLimit
	dpSlotPublicNetLimit
	dpSlotPublicNetUsage
	dpSlotPublicNetTime
	dpSlotTransactionFeePool
	dpSlotTotalTransactionCost
	dpSlotTotalCreateAccountCost
	dpSlotTotalCreateWitnessCost
	dpSlotBlockFilledSlotsIndex
	dpSlotVersionNumber
	dpSlotEnergyPriceHistoryDone
	dpSlotBandwidthPriceHistoryDone
	dpSlotAllowOptimizeTvmStorage
	dpSlotAllowStrictEcdsaValidation
	dpSlotCloseExchange
	dpSlotAllowOptimizeTvmStorageKey
	dpSlotAllowTvmVotePowerOptimization
	dpSlotAllowTvmResourceOptimization
	dpIntSlotCount
)

var dpIntSlotByKey = map[string]dpIntSlot{
	"maintenance_time_interval":                     dpSlotMaintenanceTimeInterval,
	"next_maintenance_time":                         dpSlotNextMaintenanceTime,
	"state_flag":                                    dpSlotStateFlag,
	"latest_block_header_number":                    dpSlotLatestBlockHeaderNumber,
	"latest_block_header_timestamp":                 dpSlotLatestBlockHeaderTimestamp,
	"latest_solidified_block_num":                   dpSlotLatestSolidifiedBlockNum,
	"witness_pay_per_block":                         dpSlotWitnessPayPerBlock,
	"witness_standby_allowance":                     dpSlotWitnessStandbyAllowance,
	"transaction_fee":                               dpSlotTransactionFee,
	"energy_fee":                                    dpSlotEnergyFee,
	"create_account_fee":                            dpSlotCreateAccountFee,
	"create_new_account_fee_in_system_contract":     dpSlotCreateNewAccountFeeInSystemContract,
	"create_new_account_bandwidth_rate":             dpSlotCreateNewAccountBandwidthRate,
	"total_energy_current_limit":                    dpSlotTotalEnergyCurrentLimit,
	"block_energy_usage":                            dpSlotBlockEnergyUsage,
	"total_energy_average_time":                     dpSlotTotalEnergyAverageTime,
	"total_net_limit":                               dpSlotTotalNetLimit,
	"total_net_weight":                              dpSlotTotalNetWeight,
	"total_energy_weight":                           dpSlotTotalEnergyWeight,
	"total_tron_power_weight":                       dpSlotTotalTronPowerWeight,
	"unfreeze_delay_days":                           dpSlotUnfreezeDelayDays,
	"max_cpu_time_of_one_tx":                        dpSlotMaxCpuTimeOfOneTx,
	"allow_new_resource_model":                      dpSlotAllowNewResourceModel,
	"allow_same_token_name":                         dpSlotAllowSameTokenName,
	"allow_delegate_resource":                       dpSlotAllowDelegateResource,
	"allow_adaptive_energy":                         dpSlotAllowAdaptiveEnergy,
	"allow_multi_sign":                              dpSlotAllowMultiSign,
	"change_delegation":                             dpSlotChangeDelegation,
	"allow_tvm_transfer_trc10":                      dpSlotAllowTvmTransferTrc10,
	"allow_tvm_constantinople":                      dpSlotAllowTvmConstantinople,
	"allow_tvm_solidity059":                         dpSlotAllowTvmSolidity059,
	"allow_tvm_istanbul":                            dpSlotAllowTvmIstanbul,
	"allow_market_transaction":                      dpSlotAllowMarketTransaction,
	"allow_tvm_freeze":                              dpSlotAllowTvmFreeze,
	"allow_tvm_vote":                                dpSlotAllowTvmVote,
	"allow_pbft":                                    dpSlotAllowPbft,
	"allow_tvm_london":                              dpSlotAllowTvmLondon,
	"allow_tvm_compatible_evm":                      dpSlotAllowTvmCompatibleEvm,
	"allow_dynamic_energy":                          dpSlotAllowDynamicEnergy,
	"allow_tvm_blob":                                dpSlotAllowTvmBlob,
	"allow_tvm_cancun":                              dpSlotAllowTvmCancun,
	"allow_energy_adjustment":                       dpSlotAllowEnergyAdjustment,
	"free_net_limit":                                dpSlotFreeNetLimit,
	"latest_proposal_num":                           dpSlotLatestProposalNum,
	"token_id_num":                                  dpSlotTokenIdNum,
	"latest_exchange_num":                           dpSlotLatestExchangeNum,
	"asset_issue_fee":                               dpSlotAssetIssueFee,
	"exchange_create_fee":                           dpSlotExchangeCreateFee,
	"exchange_balance_limit":                        dpSlotExchangeBalanceLimit,
	"account_upgrade_cost":                          dpSlotAccountUpgradeCost,
	"forbid_transfer_to_contract":                   dpSlotForbidTransferToContract,
	"update_account_permission_fee":                 dpSlotUpdateAccountPermissionFee,
	"total_sign_num":                                dpSlotTotalSignNum,
	"proposal_expire_time":                          dpSlotProposalExpireTime,
	"allow_shielded_transaction":                    dpSlotAllowShieldedTransaction,
	"zen_token_id":                                  dpSlotZenTokenID,
	"total_shielded_pool_value":                     dpSlotTotalShieldedPoolValue,
	"shielded_transaction_fee":                      dpSlotShieldedTransactionFee,
	"shielded_transaction_create_account_fee":       dpSlotShieldedTransactionCreateAccountFee,
	"adaptive_resource_limit_multiplier":            dpSlotAdaptiveResourceLimitMultiplier,
	"adaptive_resource_limit_target_ratio":          dpSlotAdaptiveResourceLimitTargetRatio,
	"total_energy_limit":                            dpSlotTotalEnergyLimit,
	"total_energy_target_limit":                     dpSlotTotalEnergyTargetLimit,
	"total_energy_average_usage":                    dpSlotTotalEnergyAverageUsage,
	"dynamic_energy_increase_factor":                dpSlotDynamicEnergyIncreaseFactor,
	"dynamic_energy_max_factor":                     dpSlotDynamicEnergyMaxFactor,
	"dynamic_energy_threshold":                      dpSlotDynamicEnergyThreshold,
	"market_cancel_fee":                             dpSlotMarketCancelFee,
	"market_sell_fee":                               dpSlotMarketSellFee,
	"market_quantity_limit":                         dpSlotMarketQuantityLimit,
	"max_create_account_tx_size":                    dpSlotMaxCreateAccountTxSize,
	"max_delegate_lock_period":                      dpSlotMaxDelegateLockPeriod,
	"max_fee_limit":                                 dpSlotMaxFeeLimit,
	"burn_trx_amount":                               dpSlotBurnTrxAmount,
	"memo_fee":                                      dpSlotMemoFee,
	"multi_sign_fee":                                dpSlotMultiSignFee,
	"witness_127_pay_per_block":                     dpSlotWitness127PayPerBlock,
	"allow_account_asset_optimization":              dpSlotAllowAccountAssetOptimization,
	"allow_account_state_root":                      dpSlotAllowAccountStateRoot,
	"allow_asset_optimization":                      dpSlotAllowAssetOptimization,
	"allow_cancel_all_unfreeze_v2":                  dpSlotAllowCancelAllUnfreezeV2,
	"allow_creation_of_contracts":                   dpSlotAllowCreationOfContracts,
	"allow_delegate_optimization":                   dpSlotAllowDelegateOptimization,
	"allow_higher_limit_for_max_cpu_time_of_one_tx": dpSlotAllowHigherLimitForMaxCpuTimeOfOneTx,
	"allow_new_reward":                              dpSlotAllowNewReward,
	"allow_old_reward_opt":                          dpSlotAllowOldRewardOpt,
	"current_cycle_number":                          dpSlotCurrentCycleNumber,
	"new_reward_algorithm_effective_cycle":          dpSlotNewRewardAlgorithmEffectiveCycle,
	"allow_blackhole_optimization":                  dpSlotAllowBlackHoleOptimization,
	"allow_optimized_return_value_of_chain_id":      dpSlotAllowOptimizedReturnValueOfChainId,
	"allow_proto_filter_num":                        dpSlotAllowProtoFilterNum,
	"allow_shielded_trc20_transaction":              dpSlotAllowShieldedTrc20Transaction,
	"allow_strict_math":                             dpSlotAllowStrictMath,
	"allow_transaction_fee_pool":                    dpSlotAllowTransactionFeePool,
	"allow_tvm_osaka":                               dpSlotAllowTvmOsaka,
	"allow_tvm_prague":                              dpSlotAllowTvmPrague,
	"block_hash_history_installed":                  dpSlotBlockHashHistoryInstalled,
	"allow_tvm_selfdestruct_restriction":            dpSlotAllowTvmSelfdestructRestriction,
	"allow_tvm_shanghai":                            dpSlotAllowTvmShanghai,
	"allow_update_account_name":                     dpSlotAllowUpdateAccountName,
	"consensus_logic_optimization":                  dpSlotConsensusLogicOptimization,
	"allow_harden_resource_calculation":             dpSlotAllowHardenResourceCalculation,
	"allow_harden_exchange_calculation":             dpSlotAllowHardenExchangeCalculation,
	"allow_fn_dsa_512":                              dpSlotAllowFnDsa512,
	"allow_ml_dsa_44":                               dpSlotAllowMlDsa44,
	"remove_the_power_of_the_gr":                    dpSlotRemoveThePowerOfTheGr,
	"total_storage_pool":                            dpSlotTotalStoragePool,
	"total_storage_tax":                             dpSlotTotalStorageTax,
	"total_storage_reserved":                        dpSlotTotalStorageReserved,
	"storage_exchange_tax_rate":                     dpSlotStorageExchangeTaxRate,
	"max_frozen_time":                               dpSlotMaxFrozenTime,
	"min_frozen_time":                               dpSlotMinFrozenTime,
	"max_frozen_supply_number":                      dpSlotMaxFrozenSupplyNumber,
	"max_frozen_supply_time":                        dpSlotMaxFrozenSupplyTime,
	"min_frozen_supply_time":                        dpSlotMinFrozenSupplyTime,
	"witness_allowance_frozen_time":                 dpSlotWitnessAllowanceFrozenTime,
	"one_day_net_limit":                             dpSlotOneDayNetLimit,
	"public_net_limit":                              dpSlotPublicNetLimit,
	"public_net_usage":                              dpSlotPublicNetUsage,
	"public_net_time":                               dpSlotPublicNetTime,
	"transaction_fee_pool":                          dpSlotTransactionFeePool,
	"total_transaction_cost":                        dpSlotTotalTransactionCost,
	"total_create_account_cost":                     dpSlotTotalCreateAccountCost,
	"total_create_witness_cost":                     dpSlotTotalCreateWitnessCost,
	"block_filled_slots_index":                      dpSlotBlockFilledSlotsIndex,
	"version_number":                                dpSlotVersionNumber,
	"energy_price_history_done":                     dpSlotEnergyPriceHistoryDone,
	"bandwidth_price_history_done":                  dpSlotBandwidthPriceHistoryDone,
	"allow_optimize_tvm_storage":                    dpSlotAllowOptimizeTvmStorage,
	"allow_strict_ecdsa_validation":                 dpSlotAllowStrictEcdsaValidation,
	"close_exchange":                                dpSlotCloseExchange,
	"allow_optimize_tvm_storage_key":                dpSlotAllowOptimizeTvmStorageKey,
	"allow_tvm_vote_power_optimization":             dpSlotAllowTvmVotePowerOptimization,
	"allow_tvm_resource_optimization":               dpSlotAllowTvmResourceOptimization,
}

func (dp *DynamicProperties) syncIntSlot(key string, value int64) {
	if !dp.slotSynced {
		return
	}
	if slot, ok := dpIntSlotByKey[key]; ok {
		dp.slotVals[slot] = value
	}
}

func (dp *DynamicProperties) rebuildIntSlots() {
	clear(dp.slotVals[:])
	for key, val := range dp.props {
		if slot, ok := dpIntSlotByKey[key]; ok {
			dp.slotVals[slot] = val
		}
	}
	dp.slotSynced = true
}

func (dp *DynamicProperties) readIntSlot(slot dpIntSlot, key string) int64 {
	if dp == nil {
		return 0
	}
	if !dp.slotSynced || dp.lazyLoader != nil {
		return dp.readInt(key)
	}
	return dp.slotVals[slot]
}

func (dp *DynamicProperties) readBoolSlot(slot dpIntSlot, key string) bool {
	return dp.readIntSlot(slot, key) != 0
}
