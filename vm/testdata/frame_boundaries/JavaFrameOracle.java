import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.protobuf.ByteString;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.bouncycastle.util.encoders.Hex;
import org.tron.common.crypto.Hash;
import org.tron.common.parameter.CommonParameter;
import org.tron.common.runtime.InternalTransaction;
import org.tron.common.runtime.ProgramResult;
import org.tron.common.runtime.vm.DataWord;
import org.tron.common.runtime.vm.LogInfo;
import org.tron.common.utils.ForkController;
import org.tron.core.ChainBaseManager;
import org.tron.core.capsule.AbiCapsule;
import org.tron.core.capsule.AccountCapsule;
import org.tron.core.capsule.CodeCapsule;
import org.tron.core.capsule.ContractCapsule;
import org.tron.core.capsule.ContractStateCapsule;
import org.tron.core.capsule.StorageRowCapsule;
import org.tron.core.store.AbiStore;
import org.tron.core.store.AccountStore;
import org.tron.core.store.CodeStore;
import org.tron.core.store.ContractStateStore;
import org.tron.core.store.ContractStore;
import org.tron.core.store.DynamicPropertiesStore;
import org.tron.core.store.StorageRowStore;
import org.tron.core.store.StoreFactory;
import org.tron.core.vm.JumpTable;
import org.tron.core.vm.OperationRegistry;
import org.tron.core.vm.VM;
import org.tron.core.vm.config.VMConfig;
import org.tron.core.vm.program.Program;
import org.tron.core.vm.program.invoke.ProgramInvokeImpl;
import org.tron.core.vm.repository.Repository;
import org.tron.core.vm.repository.RepositoryImpl;
import org.tron.protos.Protocol.AccountType;
import org.tron.protos.contract.SmartContractOuterClass.SmartContract;

/**
 * Real Java VM and RepositoryImpl oracle.
 *
 * Modes:
 *   1. Static golden corpus CLI (100% backward-compatible):
 *        java JavaFrameOracle <out.json> <java_commit>
 *   2. Persistent NDJSON stdio daemon (1,000-5,000+ tx/s inside one warm JVM):
 *        java JavaFrameOracle --stdio-daemon
 */
public final class JavaFrameOracle {
  static final Gson JSON = new GsonBuilder().setPrettyPrinting().create();
  static final Gson NDJSON = new GsonBuilder().disableHtmlEscaping().create();
  static final String CALLER = address(0xc0), PARENT = address(0xc1);
  static final String CHILD = address(0xc2), LEAF = address(0xc3);
  static final String ROOT_ID = "0000000000000000000000000000000000000000000000000000000000000001";
  static final byte[] DEFAULT_ACTIVE_OPS =
      Hex.decode("7fff1fc0033e0000000000000000000000000000000000000000000000000000");
  static final byte[] DEFAULT_BLACKHOLE =
      Hex.decode("410000000000000000000000000000000000000099");
  static final byte[] VOTE_UPGRADE = new byte[]{1};
  static final byte[] VOTE_DOWNGRADE = new byte[]{0};

  static class Input {
    String name, family;
    boolean dynamic, london, compatibility, osaka;
    int version;
    long messageValue;
    long energy = 1_000_000;
    Map<String, String> code = new LinkedHashMap<>();
    Map<String, Long> balances = new LinkedHashMap<>();
    Map<String, long[]> states = new LinkedHashMap<>();
  }

  /** Arbitrary TVM execution request consumed in --stdio-daemon NDJSON mode. */
  static class DaemonRequest {
    String id;
    String caller;
    String target;
    String origin;
    String rootTxId;
    String calldata;
    long messageValue;
    long energy = 1_000_000L;
    boolean transferRootValue;

    // Fork & governance flags
    boolean transferTrc10;
    boolean constantinople = true;
    boolean multiSign = true;
    boolean solidity059;
    boolean istanbul;
    boolean london;
    boolean compatibility;
    boolean dynamicEnergy;
    boolean energyAdjustment;
    boolean strictMath;
    boolean shanghai;
    boolean cancun;
    boolean selfdestructRestrict;
    boolean osaka;
    boolean higherLimitCpu;
    boolean shareLegacyStorage;

    // Proposal 99 / 102 / 103 / 104 & SR software fork version gates
    boolean proposal99;
    boolean proposal102;
    boolean proposal103;
    boolean proposal104;
    boolean storageAliasCheck;
    boolean validateDeploymentHashes;
    boolean cpuTimeGuard;

    long currentCycle = 2L;
    long timestamp = 1_600_000_000_000L;
    long blockNumber = 1L;
    long dynamicThreshold = 1_000_000L;
    long dynamicIncreaseFactor = 2000L;
    long dynamicMaxFactor = 34000L;
    int defaultVersion = 0;

    // Pre-state maps
    List<String> normalAccounts;
    Map<String, Long> balances;
    Map<String, Integer> contractVersions;
    Map<String, String> contractCodeHashes;
    Map<String, String> code;
    Map<String, long[]> states;
    Map<String, String> physicalStorage;

    // Post-state observation selectors
    List<String> watchAddresses;
    Map<String, List<String>> watchSlots;
    boolean dumpPhysicalStorage;
  }

  /** Reusable single-JVM mock environment avoiding per-tx Mockito proxy creation. */
  static final class DaemonEnv {
    final Map<ByteString, AccountCapsule> accountMap = new HashMap<>();
    final Map<ByteString, CodeCapsule> codeMap = new HashMap<>();
    final Map<ByteString, ContractCapsule> contractMap = new HashMap<>();
    final Map<ByteString, ContractStateCapsule> contractStateMap = new HashMap<>();
    final Map<ByteString, AbiCapsule> abiMap = new HashMap<>();
    final Map<ByteString, byte[]> storageMap = new HashMap<>();
    final ChainBaseManager manager;
    DaemonRequest curReq = new DaemonRequest();

    DaemonEnv() {
      manager = mock(ChainBaseManager.class);
      DynamicPropertiesStore dp = mock(DynamicPropertiesStore.class);
      AccountStore accountStore = mock(AccountStore.class);
      CodeStore codeStore = mock(CodeStore.class);
      ContractStore contractStore = mock(ContractStore.class);
      ContractStateStore contractStateStore = mock(ContractStateStore.class);
      AbiStore abiStore = mock(AbiStore.class);
      StorageRowStore storageRowStore = mock(StorageRowStore.class);

      when(manager.getDynamicPropertiesStore()).thenReturn(dp);
      when(manager.getAccountStore()).thenReturn(accountStore);
      when(manager.getCodeStore()).thenReturn(codeStore);
      when(manager.getContractStore()).thenReturn(contractStore);
      when(manager.getContractStateStore()).thenReturn(contractStateStore);
      when(manager.getAbiStore()).thenReturn(abiStore);
      when(manager.getStorageRowStore()).thenReturn(storageRowStore);

      when(dp.getCurrentCycleNumber()).thenAnswer(inv -> curReq.currentCycle);
      when(dp.getAllowMultiSign()).thenAnswer(inv -> curReq.multiSign ? 1L : 0L);
      when(dp.getLatestBlockHeaderTimestamp()).thenAnswer(inv -> curReq.timestamp);
      when(dp.getLatestBlockHeaderNumber()).thenAnswer(inv -> curReq.blockNumber);
      when(dp.getMaintenanceTimeInterval()).thenReturn(21_600_000L);
      when(dp.getLatestVersion()).thenAnswer(inv -> curReq.storageAliasCheck ? 38 : 1);
      when(dp.getActiveDefaultOperations()).thenAnswer(inv -> DEFAULT_ACTIVE_OPS.clone());
      when(dp.disableJavaLangMath()).thenAnswer(inv -> curReq.strictMath);

      when(dp.getAllowOptimizeTvmStorage()).thenAnswer(inv -> curReq.proposal99 ? 1L : 0L);
      when(dp.allowOptimizeTvmStorage()).thenAnswer(inv -> curReq.proposal99);
      when(dp.getAllowOptimizeTvmStorageKey()).thenAnswer(inv -> curReq.proposal102 ? 1L : 0L);
      when(dp.allowOptimizeTvmStorageKey()).thenAnswer(inv -> curReq.proposal102);
      when(dp.allowTvmStorageOptimization())
          .thenAnswer(inv -> curReq.proposal99 || curReq.proposal102);
      when(dp.getAllowTvmVotePowerOptimization()).thenAnswer(inv -> curReq.proposal103 ? 1L : 0L);
      when(dp.allowTvmVotePowerOptimization()).thenAnswer(inv -> curReq.proposal103);
      when(dp.getAllowTvmResourceOptimization()).thenAnswer(inv -> curReq.proposal104 ? 1L : 0L);
      when(dp.allowTvmResourceOptimization()).thenAnswer(inv -> curReq.proposal104);

      when(dp.statsByVersion(anyInt())).thenAnswer(inv -> {
        int v = ((Integer) inv.getArgument(0)).intValue();
        if (v == 38) { // VERSION_4_8_2_3 (StorageAliasCheck)
          return curReq.storageAliasCheck ? VOTE_UPGRADE : VOTE_DOWNGRADE;
        }
        if (v == 37) { // VERSION_4_8_2_2 (ValidateDeploymentHashes)
          return curReq.validateDeploymentHashes ? VOTE_UPGRADE : VOTE_DOWNGRADE;
        }
        if (v == 35) { // VERSION_4_8_1_1 (CpuTimeGuard)
          return curReq.cpuTimeGuard ? VOTE_UPGRADE : VOTE_DOWNGRADE;
        }
        return VOTE_DOWNGRADE;
      });

      // AccountStore
      when(accountStore.getBlackholeAddress()).thenReturn(DEFAULT_BLACKHOLE);
      when(accountStore.get(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        AccountCapsule c = accountMap.get(ByteString.copyFrom(k));
        return c == null ? null : new AccountCapsule(c.getInstance());
      });
      when(accountStore.has(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return accountMap.containsKey(ByteString.copyFrom(k));
      });
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        AccountCapsule c = (AccountCapsule) inv.getArgument(1);
        accountMap.put(ByteString.copyFrom(k), new AccountCapsule(c.getInstance()));
        return null;
      }).when(accountStore).put(any(byte[].class), any(AccountCapsule.class));
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        accountMap.remove(ByteString.copyFrom(k));
        return null;
      }).when(accountStore).delete(any(byte[].class));

      // CodeStore
      when(codeStore.get(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        CodeCapsule c = codeMap.get(ByteString.copyFrom(k));
        return c == null || c.getData() == null ? null : new CodeCapsule(c.getData().clone());
      });
      when(codeStore.has(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return codeMap.containsKey(ByteString.copyFrom(k));
      });
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        CodeCapsule c = (CodeCapsule) inv.getArgument(1);
        codeMap.put(ByteString.copyFrom(k),
            new CodeCapsule(c.getData() == null ? new byte[0] : c.getData().clone()));
        return null;
      }).when(codeStore).put(any(byte[].class), any(CodeCapsule.class));
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        codeMap.remove(ByteString.copyFrom(k));
        return null;
      }).when(codeStore).delete(any(byte[].class));

      // ContractStore
      when(contractStore.get(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        ContractCapsule c = contractMap.get(ByteString.copyFrom(k));
        return c == null ? null : new ContractCapsule(c.getInstance());
      });
      when(contractStore.has(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return contractMap.containsKey(ByteString.copyFrom(k));
      });
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        ContractCapsule c = (ContractCapsule) inv.getArgument(1);
        contractMap.put(ByteString.copyFrom(k), new ContractCapsule(c.getInstance()));
        return null;
      }).when(contractStore).put(any(byte[].class), any(ContractCapsule.class));
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        contractMap.remove(ByteString.copyFrom(k));
        return null;
      }).when(contractStore).delete(any(byte[].class));

      // ContractStateStore
      when(contractStateStore.get(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        ContractStateCapsule c = contractStateMap.get(ByteString.copyFrom(k));
        return c == null ? null : new ContractStateCapsule(c.getInstance());
      });
      when(contractStateStore.has(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return contractStateMap.containsKey(ByteString.copyFrom(k));
      });
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        ContractStateCapsule c = (ContractStateCapsule) inv.getArgument(1);
        contractStateMap.put(ByteString.copyFrom(k), new ContractStateCapsule(c.getInstance()));
        return null;
      }).when(contractStateStore).put(any(byte[].class), any(ContractStateCapsule.class));
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        contractStateMap.remove(ByteString.copyFrom(k));
        return null;
      }).when(contractStateStore).delete(any(byte[].class));

      // AbiStore
      when(abiStore.has(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return abiMap.containsKey(ByteString.copyFrom(k));
      });
      when(abiStore.get(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return abiMap.get(ByteString.copyFrom(k));
      });
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        AbiCapsule c = (AbiCapsule) inv.getArgument(1);
        abiMap.put(ByteString.copyFrom(k), c);
        return null;
      }).when(abiStore).put(any(byte[].class), any(AbiCapsule.class));

      // StorageRowStore: construct clean (dirty=false) StorageRowCapsule with non-null rowKey
      when(storageRowStore.get(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        byte[] val = storageMap.get(ByteString.copyFrom(k));
        if (val == null) {
          return null;
        }
        StorageRowCapsule row = new StorageRowCapsule(val.clone());
        row.setRowKey(k.clone());
        return row;
      });
      when(storageRowStore.has(any(byte[].class))).thenAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        return storageMap.containsKey(ByteString.copyFrom(k));
      });
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        StorageRowCapsule row = (StorageRowCapsule) inv.getArgument(1);
        byte[] v = row == null || row.getValue() == null ? new byte[32] : row.getValue().clone();
        storageMap.put(ByteString.copyFrom(k), v);
        return null;
      }).when(storageRowStore).put(any(byte[].class), any(StorageRowCapsule.class));
      doAnswer(inv -> {
        byte[] k = (byte[]) inv.getArgument(0);
        storageMap.remove(ByteString.copyFrom(k));
        return null;
      }).when(storageRowStore).delete(any(byte[].class));

      StoreFactory.init();
      StoreFactory.getInstance().setChainBaseManager(manager);
      ForkController.instance().init(manager);
    }

    void reset(DaemonRequest req) {
      accountMap.clear();
      codeMap.clear();
      contractMap.clear();
      contractStateMap.clear();
      abiMap.clear();
      storageMap.clear();
      curReq = req;
    }
  }

  static String address(int first) {
    byte[] b = new byte[21]; b[0] = 0x41; b[1] = (byte) first;
    return Hex.toHexString(b);
  }

  static byte[] bytes(int... values) {
    byte[] b = new byte[values.length];
    for (int i = 0; i < b.length; i++) b[i] = (byte) values[i];
    return b;
  }

  static byte[] join(byte[]... arrays) {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    for (byte[] a : arrays) b.write(a, 0, a.length);
    return b.toByteArray();
  }

  static byte[] invoke(int op, String target, int value, int energy) {
    byte[] args = bytes(0x60, 0, 0x60, 0, 0x60, 0, 0x60, 0);
    if (op == 0xf1 || op == 0xf2) args = join(args, bytes(0x60, value));
    // Solidity ABI addresses on the stack contain 20 bytes, without TRON's
    // network prefix. Java's precompile lookup compares that original word.
    return join(args, bytes(0x73), Arrays.copyOfRange(Hex.decode(target), 1, 21),
        bytes(0x62, energy >> 16, energy >> 8, energy, op));
  }

  static Input input(String name, String family) {
    Input i = new Input(); i.name = name; i.family = family;
    for (String a : new String[]{CALLER, PARENT, CHILD, LEAF}) i.balances.put(a, 0L);
    return i;
  }

  static List<Input> cases() {
    List<Input> all = new ArrayList<>();
    for (boolean dynamic : new boolean[]{false, true}) {
      for (String ending : new String[]{"revert", "invalid", "write-protection", "out-of-energy", "success"}) {
        Input i = input("static/dynamic=" + dynamic + "/" + ending, "static");
        i.dynamic = dynamic;
        i.states.put(CHILD, new long[]{1, 17, 0}); i.states.put(LEAF, new long[]{1, 17, 0});
        i.code.put(LEAF, "60015000");
        byte[] child = join(invoke(0xfa, LEAF, 0, 10_000), bytes(0x50));
        byte[] tail;
        switch (ending) {
          case "revert": tail = bytes(0x60, 0, 0x60, 0, 0xfd); break;
          case "invalid": tail = bytes(0xfe); break;
          case "write-protection": tail = bytes(0x60, 1, 0x60, 0, 0x55); break;
          case "out-of-energy": tail = bytes(0x5b, 0x60, child.length, 0x56); break;
          default: tail = bytes(0);
        }
        i.code.put(CHILD, Hex.toHexString(join(child, tail)));
        i.code.put(PARENT, Hex.toHexString(join(invoke(0xfa, CHILD, 0, 100_000), bytes(0x60, 0, 0x55, 0))));
        all.add(i);
        if (dynamic && (ending.equals("revert") || ending.equals("success"))) {
          Input hot = JSON.fromJson(JSON.toJson(i), Input.class);
          hot.name += "/factor=5000";
          hot.states.get(CHILD)[2] = 5000; hot.states.get(LEAF)[2] = 5000;
          all.add(hot);
        }
      }
    }
    for (boolean precompile : new boolean[]{false, true}) {
      for (int[] pair : new int[][]{{0, 1}, {1, 2}, {1, 1}, {0, 0}}) {
        Input i = input("callcode/precompile=" + precompile + "/balance=" + pair[0] + "/value=" + pair[1], "callcode");
        i.balances.put(PARENT, (long) pair[0]);
        i.code.put(CHILD, "604460005500");
        String target = precompile ? "410000000000000000000000000000000000000004" : CHILD;
        i.code.put(PARENT, Hex.toHexString(join(invoke(0xf2, target, pair[1], 100_000), bytes(0x60, 1, 0x55, 0))));
        all.add(i);
      }
      Input i = input("delegate/inherited-value/precompile=" + precompile, "delegate");
      i.messageValue = 2;
      i.code.put(CHILD, "3460005500");
      String target = precompile ? "410000000000000000000000000000000000000004" : CHILD;
      i.code.put(PARENT, Hex.toHexString(join(invoke(0xf4, target, 0, 100_000), bytes(0x60, 1, 0x55, 0))));
      all.add(i);
    }
    for (int op : new int[]{0xf0, 0xf5}) {
      for (boolean london : new boolean[]{false, true}) {
        for (int prefix : new int[]{0xee, 0xef}) {
          for (boolean revert : new boolean[]{false, true}) {
            all.add(creation(op, london, prefix, revert, false, false));
          }
        }
      }
    }
    all.add(creation(0xf5, true, 0xef, true, true, false));
    all.add(creation(0xf5, true, 0xef, true, true, true));
    return all;
  }

  static Input creation(int op, boolean london, int prefix, boolean revert, boolean priorReturn, boolean osaka) {
    Input i = input((op == 0xf0 ? "create" : "create2") + "/london=" + london
        + "/prefix=" + prefix + "/revert=" + revert + "/prior=" + priorReturn + "/osaka=" + osaka, "create");
    i.london = london; i.compatibility = true; i.version = 1; i.osaka = osaka;
    byte[] init = bytes(0x60, prefix, 0x60, 0, 0x53, 0x60, 1, 0x60, 0, revert ? 0xfd : 0xf3);
    byte[] seed = new byte[0];
    if (priorReturn) {
      i.code.put(CHILD, "61aabb6000526002601ef3");
      seed = join(invoke(0xf1, CHILD, 0, 10_000), bytes(0x50));
    }
    byte[] args = op == 0xf5 ? bytes(0x60, 1) : new byte[0];
    byte[] copy = bytes(0x60, init.length, 0x60, 0, 0x60, 0, 0x39);
    // Return CREATE's result, exact RETURNDATASIZE and the return bytes.
    byte[] body = join(args, bytes(0x60, init.length, 0x60, 0, 0x60, 0, op),
        bytes(0x60, 0, 0x52, 0x3d, 0x80, 0x60, 32, 0x52,
            0x60, 0, 0x60, 64, 0x3e, 0x60, 96, 0x60, 0, 0xf3));
    copy[3] = (byte) (seed.length + copy.length + body.length);
    i.code.put(PARENT, Hex.toHexString(join(seed, copy, body, init))); return i;
  }

  static Repository repository() {
    ChainBaseManager manager = mock(ChainBaseManager.class);
    DynamicPropertiesStore dp = mock(DynamicPropertiesStore.class);
    when(manager.getDynamicPropertiesStore()).thenReturn(dp);
    when(manager.getAccountStore()).thenReturn(mock(AccountStore.class));
    when(manager.getCodeStore()).thenReturn(mock(CodeStore.class));
    when(manager.getContractStore()).thenReturn(mock(ContractStore.class));
    when(manager.getContractStateStore()).thenReturn(mock(ContractStateStore.class));
    when(manager.getStorageRowStore()).thenReturn(mock(StorageRowStore.class));
    when(dp.getCurrentCycleNumber()).thenReturn(2L);
    when(dp.getAllowMultiSign()).thenReturn(1L);
    when(dp.getLatestBlockHeaderTimestamp()).thenReturn(1000L);
    when(dp.getMaintenanceTimeInterval()).thenReturn(21_600_000L);
    when(dp.getLatestVersion()).thenReturn(1);
    StoreFactory.init(); StoreFactory.getInstance().setChainBaseManager(manager);
    ForkController.instance().init(manager);
    return RepositoryImpl.createRoot(StoreFactory.getInstance());
  }

  static Map<String, Object> execute(Input i) {
    VMConfig.Snapshot config = new VMConfig.Snapshot();
    config.allowMultiSign = true; config.allowTvmConstantinople = true;
    config.allowTvmLondon = i.london; config.allowTvmCompatibleEvm = i.compatibility;
    config.allowTvmOsaka = i.osaka; config.allowDynamicEnergy = i.dynamic;
    config.dynamicEnergyThreshold = 1_000_000; config.dynamicEnergyIncreaseFactor = 2000;
    config.dynamicEnergyMaxFactor = 34000; VMConfig.setGlobalSnapshot(config);
    Repository repo = repository();
    for (Map.Entry<String, Long> entry : i.balances.entrySet()) {
      byte[] a = Hex.decode(entry.getKey()); repo.createAccount(a, AccountType.Contract);
      repo.addBalance(a, entry.getValue());
      repo.createContract(a, new ContractCapsule(SmartContract.newBuilder()
          .setContractAddress(ByteString.copyFrom(a)).setVersion(i.version).build()));
    }
    for (Map.Entry<String, String> entry : i.code.entrySet()) repo.saveCode(Hex.decode(entry.getKey()), Hex.decode(entry.getValue()));
    for (Map.Entry<String, long[]> entry : i.states.entrySet()) {
      long[] s = entry.getValue(); ContractStateCapsule cs = new ContractStateCapsule(s[0]);
      cs.addEnergyUsage(s[1]); cs.setEnergyFactor(s[2]);
      repo.updateContractState(Hex.decode(entry.getKey()), cs);
    }
    byte[] parent = Hex.decode(PARENT), caller = Hex.decode(CALLER);
    InternalTransaction root = new InternalTransaction(new byte[32], -1, 0, caller, parent, 0,
        new byte[0], "call", 0, null);
    ProgramInvokeImpl invoke = new ProgramInvokeImpl(new DataWord(parent), new DataWord(caller),
        new DataWord(caller), new DataWord(repo.getBalance(parent)), new DataWord(i.messageValue),
        DataWord.ZERO(), DataWord.ZERO(), new byte[0], DataWord.ZERO(), DataWord.ZERO(),
        new DataWord(1), new DataWord(1), DataWord.ZERO(), repo, 0, false, false,
        0, Long.MAX_VALUE, i.energy);
    Program program = new Program(Hex.decode(i.code.get(PARENT)), parent, invoke, root);
    program.setRootTransactionId(Hex.decode(ROOT_ID)); program.setContractVersion(i.version);
    VM.play(program, OperationRegistry.prepareAndGetTable(false));
    ProgramResult r = program.getResult();
    if (r.getException() != null || r.isRevert()) throw new AssertionError(i.name + ": unexpected root failure " + r.getException());
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("return", Hex.toHexString(r.getHReturn())); out.put("energy_left", i.energy - r.getEnergyUsed());
    out.put("penalty", r.getEnergyPenaltyTotal()); out.put("nonce", program.getNonce());
    List<Object> internal = new ArrayList<>();
    for (InternalTransaction tx : r.getInternalTransactions()) {
      Map<String, Object> row = new LinkedHashMap<>(); row.put("note", tx.getNote());
      row.put("rejected", tx.isRejected()); row.put("value", tx.getValue()); internal.add(row);
    }
    out.put("internal", internal);
    Map<String, Object> states = new LinkedHashMap<>(), balances = new LinkedHashMap<>();
    for (String addr : i.balances.keySet()) {
      byte[] a = Hex.decode(addr); balances.put(addr, repo.getBalance(a));
      ContractStateCapsule cs = repo.getContractState(a);
      if (cs != null) states.put(addr, new long[]{cs.getUpdateCycle(), cs.getEnergyUsage(), cs.getEnergyFactor()});
    }
    out.put("states", states); out.put("balances", balances);
    List<String> slots = new ArrayList<>();
    for (int slot = 0; slot < 2; slot++) {
      DataWord word = repo.getStorageValue(parent, new DataWord(slot));
      slots.add(Hex.toHexString(word == null ? new byte[32] : word.getData()));
    }
    out.put("storage", slots); return out;
  }

  static Map<String, Object> executeDaemon(DaemonEnv env, DaemonRequest req) {
    env.reset(req);
    CommonParameter.ENERGY_LIMIT_HARD_FORK = !req.shareLegacyStorage;

    VMConfig.Snapshot config = new VMConfig.Snapshot();
    config.allowTvmTransferTrc10 = req.transferTrc10;
    config.allowTvmConstantinople = req.constantinople;
    config.allowMultiSign = req.multiSign;
    config.allowTvmSolidity059 = req.solidity059;
    config.allowTvmIstanbul = req.istanbul;
    config.allowTvmLondon = req.london;
    config.allowTvmCompatibleEvm = req.compatibility;
    config.allowHigherLimitForMaxCpuTimeOfOneTx = req.higherLimitCpu;
    config.allowDynamicEnergy = req.dynamicEnergy;
    config.dynamicEnergyThreshold = req.dynamicThreshold > 0 ? req.dynamicThreshold : 1_000_000L;
    config.dynamicEnergyIncreaseFactor =
        req.dynamicIncreaseFactor > 0 ? req.dynamicIncreaseFactor : 2000L;
    config.dynamicEnergyMaxFactor = req.dynamicMaxFactor > 0 ? req.dynamicMaxFactor : 34000L;
    config.allowTvmShanghai = req.shanghai;
    config.allowEnergyAdjustment = req.energyAdjustment;
    config.allowStrictMath = req.strictMath;
    config.allowTvmCancun = req.cancun;
    config.allowTvmSelfdestructRestriction = req.selfdestructRestrict;
    config.allowTvmOsaka = req.osaka;
    config.allowOptimizeTvmStorageKey = req.proposal102;
    config.allowTvmVotePowerOptimization = req.proposal103;
    config.allowTvmResourceOptimization = req.proposal104;
    VMConfig.setGlobalSnapshot(config);

    // Seed pre-state directly into backing maps so pre-state represents committed state.
    Map<String, Boolean> isNormal = new HashMap<>();
    if (req.normalAccounts != null) {
      for (String hexAddr : req.normalAccounts) {
        isNormal.put(hexAddr.toLowerCase(), Boolean.TRUE);
      }
    }

    if (req.balances != null) {
      for (Map.Entry<String, Long> entry : req.balances.entrySet()) {
        String keyHex = entry.getKey().toLowerCase();
        byte[] addr = Hex.decode(keyHex);
        ByteString bs = ByteString.copyFrom(addr);
        AccountType acctType =
            Boolean.TRUE.equals(isNormal.get(keyHex)) ? AccountType.Normal : AccountType.Contract;
        AccountCapsule acct = new AccountCapsule(bs, acctType);
        acct.setBalance(entry.getValue() == null ? 0L : entry.getValue().longValue());
        env.accountMap.put(bs, acct);
        if (acctType == AccountType.Contract) {
          int ver = req.defaultVersion;
          if (req.contractVersions != null && req.contractVersions.containsKey(keyHex)) {
            ver = req.contractVersions.get(keyHex).intValue();
          }
          SmartContract.Builder sc =
              SmartContract.newBuilder().setContractAddress(bs).setVersion(ver);
          if (req.contractCodeHashes != null && req.contractCodeHashes.containsKey(keyHex)) {
            String ch = req.contractCodeHashes.get(keyHex);
            if (ch != null && !ch.isEmpty()) {
              sc.setCodeHash(ByteString.copyFrom(Hex.decode(ch)));
            }
          }
          env.contractMap.put(bs, new ContractCapsule(sc.build()));
        }
      }
    }

    if (req.contractVersions != null) {
      for (Map.Entry<String, Integer> entry : req.contractVersions.entrySet()) {
        String keyHex = entry.getKey().toLowerCase();
        byte[] addr = Hex.decode(keyHex);
        ByteString bs = ByteString.copyFrom(addr);
        if (!env.accountMap.containsKey(bs)) {
          env.accountMap.put(bs, new AccountCapsule(bs, AccountType.Contract));
        }
        SmartContract.Builder sc =
            SmartContract.newBuilder()
                .setContractAddress(bs)
                .setVersion(entry.getValue().intValue());
        if (req.contractCodeHashes != null && req.contractCodeHashes.containsKey(keyHex)) {
          String ch = req.contractCodeHashes.get(keyHex);
          if (ch != null && !ch.isEmpty()) {
            sc.setCodeHash(ByteString.copyFrom(Hex.decode(ch)));
          }
        }
        env.contractMap.put(bs, new ContractCapsule(sc.build()));
      }
    }

    if (req.code != null) {
      for (Map.Entry<String, String> entry : req.code.entrySet()) {
        String keyHex = entry.getKey().toLowerCase();
        byte[] addr = Hex.decode(keyHex);
        ByteString bs = ByteString.copyFrom(addr);
        byte[] codeBytes =
            entry.getValue() == null || entry.getValue().isEmpty()
                ? new byte[0]
                : Hex.decode(entry.getValue());
        if (codeBytes.length > 0) {
          env.codeMap.put(bs, new CodeCapsule(codeBytes));
        }
        if (!env.accountMap.containsKey(bs)) {
          env.accountMap.put(bs, new AccountCapsule(bs, AccountType.Contract));
        }
        if (!env.contractMap.containsKey(bs)) {
          SmartContract.Builder sc =
              SmartContract.newBuilder().setContractAddress(bs).setVersion(req.defaultVersion);
          if (config.allowTvmConstantinople && codeBytes.length > 0) {
            sc.setCodeHash(ByteString.copyFrom(Hash.sha3(codeBytes)));
          }
          env.contractMap.put(bs, new ContractCapsule(sc.build()));
        } else if (config.allowTvmConstantinople
            && codeBytes.length > 0
            && (req.contractCodeHashes == null || !req.contractCodeHashes.containsKey(keyHex))) {
          ContractCapsule cc = env.contractMap.get(bs);
          cc.setCodeHash(Hash.sha3(codeBytes));
          env.contractMap.put(bs, cc);
        }
      }
    }

    if (req.states != null) {
      for (Map.Entry<String, long[]> entry : req.states.entrySet()) {
        String keyHex = entry.getKey().toLowerCase();
        long[] s = entry.getValue();
        if (s != null && s.length >= 3) {
          ContractStateCapsule cs = new ContractStateCapsule(s[0]);
          cs.addEnergyUsage(s[1]);
          cs.setEnergyFactor(s[2]);
          env.contractStateMap.put(ByteString.copyFrom(Hex.decode(keyHex)), cs);
        }
      }
    }

    if (req.physicalStorage != null) {
      for (Map.Entry<String, String> entry : req.physicalStorage.entrySet()) {
        byte[] k = Hex.decode(entry.getKey());
        byte[] v = Hex.decode(entry.getValue());
        env.storageMap.put(ByteString.copyFrom(k), v);
      }
    }

    byte[] caller =
        Hex.decode(req.caller != null && !req.caller.isEmpty() ? req.caller : CALLER);
    byte[] target =
        Hex.decode(req.target != null && !req.target.isEmpty() ? req.target : PARENT);
    byte[] origin =
        Hex.decode(
            req.origin != null && !req.origin.isEmpty() ? req.origin : Hex.toHexString(caller));
    byte[] rootTxId =
        Hex.decode(req.rootTxId != null && !req.rootTxId.isEmpty() ? req.rootTxId : ROOT_ID);
    byte[] calldata =
        req.calldata == null || req.calldata.isEmpty() ? new byte[0] : Hex.decode(req.calldata);

    Repository rootRepo = RepositoryImpl.createRoot(StoreFactory.getInstance());
    Repository txRepo = rootRepo.newRepositoryChild();

    if (req.transferRootValue && req.messageValue > 0) {
      long callerBal = txRepo.getBalance(caller);
      if (callerBal < req.messageValue) {
        Map<String, Object> early = new LinkedHashMap<>();
        early.put("id", req.id == null ? "" : req.id);
        early.put("reverted", false);
        early.put("exception", "InsufficientBalance");
        early.put("return", "");
        early.put("energy_left", req.energy);
        early.put("penalty", 0L);
        early.put("nonce", 0L);
        return early;
      }
      txRepo.addBalance(caller, -req.messageValue);
      txRepo.addBalance(target, req.messageValue);
    }

    byte[] targetCode = txRepo.getCode(target);
    if (targetCode == null) {
      targetCode = new byte[0];
    }
    ContractCapsule targetContract = txRepo.getContract(target);
    int targetVersion =
        targetContract != null ? targetContract.getContractVersion() : req.defaultVersion;

    InternalTransaction root =
        new InternalTransaction(rootTxId, -1, 0, caller, target, req.messageValue, calldata, "call", 0, null);
    ProgramInvokeImpl invoke =
        new ProgramInvokeImpl(
            new DataWord(target),
            new DataWord(origin),
            new DataWord(caller),
            new DataWord(txRepo.getBalance(target)),
            new DataWord(req.messageValue),
            DataWord.ZERO(),
            DataWord.ZERO(),
            calldata,
            DataWord.ZERO(),
            DataWord.ZERO(),
            new DataWord(req.blockNumber),
            new DataWord(req.timestamp),
            DataWord.ZERO(),
            txRepo,
            0,
            false,
            false,
            0,
            Long.MAX_VALUE,
            req.energy);
    Program program = new Program(targetCode, target, invoke, root);
    program.setRootTransactionId(rootTxId);
    program.setContractVersion(targetVersion);

    ProgramResult r;
    if (targetCode.length > 0) {
      try {
        VM.play(program, OperationRegistry.prepareAndGetTable(false));
        r = program.getResult();
        if (r.getException() != null || r.isRevert()) {
          r.getDeleteAccounts().clear();
          r.getLogInfoList().clear();
          r.rejectInternalTransactions();
          if (r.getException() != null && !(r.getException() instanceof Program.TransferException)) {
            program.spendAllEnergy();
          }
        } else {
          txRepo.commit();
          rootRepo.commit();
        }
      } catch (Program.JVMStackOverFlowException | Program.OutOfTimeException e) {
        program.spendAllEnergy();
        r = program.getResult();
        r.setException(e);
        r.rejectInternalTransactions();
        if (VMConfig.allowTvmOsaka()) {
          r.getDeleteAccounts().clear();
          r.getLogInfoList().clear();
        }
      } catch (Throwable t) {
        if (!(t instanceof Program.TransferException)) {
          program.spendAllEnergy();
        }
        r = program.getResult();
        r.rejectInternalTransactions();
        if (VMConfig.allowTvmOsaka()) {
          r.getDeleteAccounts().clear();
          r.getLogInfoList().clear();
        }
        if (r.getException() == null) {
          r.setException(new RuntimeException(t.getMessage(), t));
        }
      }
    } else {
      r = program.getResult();
      txRepo.commit();
      rootRepo.commit();
    }

    Map<String, Object> out = new LinkedHashMap<>();
    out.put("id", req.id == null ? "" : req.id);
    out.put("reverted", r.isRevert());
    String excClass = "";
    String excMsg = "";
    if (r.getException() != null) {
      excClass = r.getException().getClass().getSimpleName();
      excMsg = r.getException().getMessage() == null ? "" : r.getException().getMessage();
    }
    out.put("exception", excClass);
    out.put("exception_msg", excMsg);
    byte[] hRet = r.getHReturn();
    out.put("return", hRet == null ? "" : Hex.toHexString(hRet));
    out.put("energy_left", req.energy - r.getEnergyUsed());
    out.put("penalty", r.getEnergyPenaltyTotal());
    out.put("nonce", program.getNonce());

    List<Object> logs = new ArrayList<>();
    for (LogInfo li : r.getLogInfoList()) {
      Map<String, Object> lrow = new LinkedHashMap<>();
      byte[] rawAddr = li.getAddress();
      if (rawAddr != null && rawAddr.length == 20) {
        byte[] tronAddr = new byte[21];
        tronAddr[0] = 0x41;
        System.arraycopy(rawAddr, 0, tronAddr, 1, 20);
        rawAddr = tronAddr;
      }
      lrow.put("address", rawAddr == null ? "" : Hex.toHexString(rawAddr));
      List<String> topics = new ArrayList<>();
      if (li.getTopics() != null) {
        for (DataWord tw : li.getTopics()) {
          topics.add(Hex.toHexString(tw.getData()));
        }
      }
      lrow.put("topics", topics);
      lrow.put("data", li.getData() == null ? "" : Hex.toHexString(li.getData()));
      logs.add(lrow);
    }
    out.put("logs", logs);

    List<Object> internal = new ArrayList<>();
    for (InternalTransaction tx : r.getInternalTransactions()) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("note", tx.getNote());
      row.put("rejected", tx.isRejected());
      row.put("value", tx.getValue());
      internal.add(row);
    }
    out.put("internal", internal);

    List<String> watches = new ArrayList<>();
    if (req.watchAddresses != null && !req.watchAddresses.isEmpty()) {
      for (String w : req.watchAddresses) {
        watches.add(w.toLowerCase());
      }
    } else if (req.balances != null) {
      for (String w : req.balances.keySet()) {
        watches.add(w.toLowerCase());
      }
    }

    Map<String, Long> balances = new LinkedHashMap<>();
    Map<String, Boolean> exists = new LinkedHashMap<>();
    Map<String, long[]> states = new LinkedHashMap<>();
    Map<String, String> codeHashes = new LinkedHashMap<>();
    for (String addrHex : watches) {
      ByteString bs = ByteString.copyFrom(Hex.decode(addrHex));
      AccountCapsule acct = env.accountMap.get(bs);
      exists.put(addrHex, Boolean.valueOf(acct != null));
      balances.put(addrHex, Long.valueOf(acct == null ? 0L : acct.getBalance()));
      ContractStateCapsule cs = env.contractStateMap.get(bs);
      if (cs != null) {
        states.put(addrHex, new long[]{cs.getUpdateCycle(), cs.getEnergyUsage(), cs.getEnergyFactor()});
      }
      ContractCapsule cc = env.contractMap.get(bs);
      if (cc != null) {
        byte[] ch = cc.getCodeHash();
        codeHashes.put(addrHex, ch == null ? "" : Hex.toHexString(ch));
      }
    }
    out.put("balances", balances);
    out.put("exists", exists);
    out.put("states", states);
    out.put("code_hashes", codeHashes);

    Map<String, Map<String, String>> logicalStorage = new LinkedHashMap<>();
    if (req.watchSlots != null && !req.watchSlots.isEmpty()) {
      for (Map.Entry<String, List<String>> entry : req.watchSlots.entrySet()) {
        String addrHex = entry.getKey().toLowerCase();
        byte[] addrBytes = Hex.decode(addrHex);
        Map<String, String> slotMap = new LinkedHashMap<>();
        if (entry.getValue() != null) {
          for (String slotHex : entry.getValue()) {
            // Fresh root repository per slot (mirrors independent eth_getStorageAt calls
            // without cross-slot alias-owner interference across colliding V0 slots).
            Repository slotRepo = RepositoryImpl.createRoot(StoreFactory.getInstance());
            DataWord word = slotRepo.getStorageValue(addrBytes, new DataWord(Hex.decode(slotHex)));
            slotMap.put(
                slotHex.toLowerCase(),
                Hex.toHexString(word == null ? new byte[32] : word.getData()));
          }
        }
        logicalStorage.put(addrHex, slotMap);
      }
    }
    out.put("logical_storage", logicalStorage);

    if (req.dumpPhysicalStorage) {
      Map<String, String> phys = new TreeMap<>();
      for (Map.Entry<ByteString, byte[]> entry : env.storageMap.entrySet()) {
        phys.put(
            Hex.toHexString(entry.getKey().toByteArray()),
            Hex.toHexString(entry.getValue()));
      }
      out.put("physical_storage", phys);
    }
    return out;
  }

  static void runStdioDaemon() throws Exception {
    CommonParameter.getInstance().setDebug(true);
    CommonParameter.ENERGY_LIMIT_HARD_FORK = true;
    DaemonEnv env = new DaemonEnv();
    BufferedReader reader =
        new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    OutputStream stdout = new BufferedOutputStream(System.out, 65536);
    String line;
    while ((line = reader.readLine()) != null) {
      String trimmed = line.trim();
      if (trimmed.isEmpty()) {
        continue;
      }
      if ("{\"cmd\":\"ping\"}".equals(trimmed) || "PING".equals(trimmed)) {
        byte[] pong = "{\"ok\":true,\"pong\":true}\n".getBytes(StandardCharsets.UTF_8);
        stdout.write(pong);
        stdout.flush();
        continue;
      }
      if ("{\"cmd\":\"quit\"}".equals(trimmed) || "QUIT".equals(trimmed)) {
        break;
      }
      Map<String, Object> resp;
      try {
        DaemonRequest req = NDJSON.fromJson(trimmed, DaemonRequest.class);
        resp = executeDaemon(env, req);
      } catch (Throwable t) {
        resp = new LinkedHashMap<>();
        resp.put("fatal_error", t.getClass().getName() + ": " + t.getMessage());
      }
      byte[] payload = (NDJSON.toJson(resp) + "\n").getBytes(StandardCharsets.UTF_8);
      stdout.write(payload);
      stdout.flush();
    }
    System.exit(0);
  }

  public static void main(String[] args) throws Exception {
    if (args.length > 0 && "--stdio-daemon".equals(args[0])) {
      runStdioDaemon();
      return;
    }
    CommonParameter.getInstance().setDebug(true);
    CommonParameter.ENERGY_LIMIT_HARD_FORK = true;
    List<Object> records = new ArrayList<>();
    for (Input input : cases()) {
      Map<String, Object> record = new LinkedHashMap<>(); record.put("input", input);
      record.put("output", execute(input)); records.add(record);
    }
    Map<String, Object> result = new LinkedHashMap<>(); result.put("java_commit", args[1]);
    result.put("cases", records);
    Files.write(Paths.get(args[0]), JSON.toJson(result).getBytes(StandardCharsets.UTF_8));
    System.out.println("JAVA_FRAME_ORACLE_PASS cases=" + records.size());
  }
}
