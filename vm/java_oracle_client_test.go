package vm

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// javaDaemonRequest mirrors JavaFrameOracle.DaemonRequest for single-line NDJSON
// execution against the persistent warm JVM oracle (--stdio-daemon).
type javaDaemonRequest struct {
	ID                string `json:"id,omitempty"`
	Caller            string `json:"caller,omitempty"`
	Target            string `json:"target,omitempty"`
	Origin            string `json:"origin,omitempty"`
	RootTxID          string `json:"rootTxId,omitempty"`
	Calldata          string `json:"calldata,omitempty"`
	MessageValue      int64  `json:"messageValue"`
	Energy            uint64 `json:"energy"`
	TransferRootValue bool   `json:"transferRootValue"`

	TransferTrc10        bool `json:"transferTrc10"`
	Constantinople       bool `json:"constantinople"`
	MultiSign            bool `json:"multiSign"`
	Solidity059          bool `json:"solidity059"`
	Istanbul             bool `json:"istanbul"`
	London               bool `json:"london"`
	Compatibility        bool `json:"compatibility"`
	DynamicEnergy        bool `json:"dynamicEnergy"`
	EnergyAdjustment     bool `json:"energyAdjustment"`
	StrictMath           bool `json:"strictMath"`
	Shanghai             bool `json:"shanghai"`
	Cancun               bool `json:"cancun"`
	SelfdestructRestrict bool `json:"selfdestructRestrict"`
	Osaka                bool `json:"osaka"`
	HigherLimitCPU       bool `json:"higherLimitCpu"`
	ShareLegacyStorage   bool `json:"shareLegacyStorage"`

	Proposal99               bool `json:"proposal99"`
	Proposal102              bool `json:"proposal102"`
	Proposal103              bool `json:"proposal103"`
	Proposal104              bool `json:"proposal104"`
	StorageAliasCheck        bool `json:"storageAliasCheck"`
	ValidateDeploymentHashes bool `json:"validateDeploymentHashes"`
	CPUTimeGuard             bool `json:"cpuTimeGuard"`

	CurrentCycle          int64 `json:"currentCycle"`
	Timestamp             int64 `json:"timestamp"`
	BlockNumber           int64 `json:"blockNumber"`
	DynamicThreshold      int64 `json:"dynamicThreshold"`
	DynamicIncreaseFactor int64 `json:"dynamicIncreaseFactor"`
	DynamicMaxFactor      int64 `json:"dynamicMaxFactor"`
	DefaultVersion        int32 `json:"defaultVersion"`

	NormalAccounts     []string            `json:"normalAccounts,omitempty"`
	Balances           map[string]int64    `json:"balances,omitempty"`
	ContractVersions   map[string]int32    `json:"contractVersions,omitempty"`
	ContractCodeHashes map[string]string   `json:"contractCodeHashes,omitempty"`
	Code               map[string]string   `json:"code,omitempty"`
	States             map[string][]int64  `json:"states,omitempty"`
	PhysicalStorage    map[string]string   `json:"physicalStorage,omitempty"`
	WatchAddresses     []string            `json:"watchAddresses,omitempty"`
	WatchSlots         map[string][]string `json:"watchSlots,omitempty"`
	DumpPhysical       bool                `json:"dumpPhysicalStorage"`
}

type javaDaemonLog struct {
	Address string   `json:"address"`
	Topics  []string `json:"topics"`
	Data    string   `json:"data"`
}

type javaDaemonResponse struct {
	ID              string                       `json:"id"`
	FatalError      string                       `json:"fatal_error,omitempty"`
	Reverted        bool                         `json:"reverted"`
	Exception       string                       `json:"exception"`
	ExceptionMsg    string                       `json:"exception_msg"`
	Return          string                       `json:"return"`
	EnergyLeft      uint64                       `json:"energy_left"`
	Penalty         uint64                       `json:"penalty"`
	Nonce           uint64                       `json:"nonce"`
	Logs            []javaDaemonLog              `json:"logs"`
	Internal        []javaFrameInternal          `json:"internal"`
	Balances        map[string]int64             `json:"balances"`
	Exists          map[string]bool              `json:"exists"`
	States          map[string][]int64           `json:"states"`
	CodeHashes      map[string]string            `json:"code_hashes"`
	LogicalStorage  map[string]map[string]string `json:"logical_storage"`
	PhysicalStorage map[string]string            `json:"physical_storage,omitempty"`
}

type javaOracleClient struct {
	mu      sync.Mutex
	cmd     *exec.Cmd
	stdin   *bufio.Writer
	stdout  *bufio.Reader
	stderr  bytes.Buffer
	tempDir string
}

var (
	sharedJavaOracleOnce sync.Once
	sharedJavaOracle     *javaOracleClient
	sharedJavaOracleErr  error
)

// javaOracleEnvConfigured reports whether the caller opted into live JVM
// differential execution via JAVA_TRON_CLASSPATH or JAVA_TRON_JAR. When unset,
// all Go tests and fuzzers remain 100% hermetic with zero external subprocesses.
func javaOracleEnvConfigured() bool {
	return strings.TrimSpace(os.Getenv("JAVA_TRON_CLASSPATH")) != "" ||
		strings.TrimSpace(os.Getenv("JAVA_TRON_JAR")) != ""
}

func resolveJavaBinary(tool string) (string, error) {
	if javaHome := strings.TrimSpace(os.Getenv("JAVA_HOME")); javaHome != "" {
		cand := filepath.Join(javaHome, "bin", tool)
		if _, err := os.Stat(cand); err == nil {
			return cand, nil
		}
	}
	// On macOS, prefer JDK 17 when /usr/libexec/java_home is available so
	// Mockito/ByteBuddy compatibility matches java-tron's Gradle build.
	if out, err := exec.Command("/usr/libexec/java_home", "-v", "17").Output(); err == nil {
		cand := filepath.Join(strings.TrimSpace(string(out)), "bin", tool)
		if _, err := os.Stat(cand); err == nil {
			return cand, nil
		}
	}
	return exec.LookPath(tool)
}

func buildJavaOracleClasspath() (string, string, error) {
	rawCP := strings.TrimSpace(os.Getenv("JAVA_TRON_CLASSPATH"))
	rawJar := strings.TrimSpace(os.Getenv("JAVA_TRON_JAR"))
	if rawCP == "" && rawJar == "" {
		return "", "", nil
	}

	m2 := strings.TrimSpace(os.Getenv("JAVA_TRON_M2"))
	if m2 == "" {
		if home, err := os.UserHomeDir(); err == nil {
			m2 = filepath.Join(home, ".m2", "repository")
		}
	}

	var entries []string
	if rawCP != "" {
		entries = append(entries, filepath.SplitList(rawCP)...)
	}
	if rawJar != "" {
		absJar, err := filepath.Abs(rawJar)
		if err != nil {
			return "", "", err
		}
		if _, err := os.Stat(absJar); err != nil {
			return "", "", fmt.Errorf("JAVA_TRON_JAR not found: %w", err)
		}
		// If FullNode.jar lives inside a java-tron checkout (<repo>/build/libs/FullNode.jar),
		// include module class directories ahead of the fat jar just like run_vm_frame_oracle.py.
		repoRoot := filepath.Dir(filepath.Dir(filepath.Dir(absJar)))
		for _, mod := range []string{"actuator", "common", "chainbase", "crypto", "protocol", "platform", "consensus", "framework"} {
			modDir := filepath.Join(repoRoot, mod, "build", "classes", "java", "main")
			if st, err := os.Stat(modDir); err == nil && st.IsDir() {
				entries = append(entries, modDir)
			}
		}
		entries = append(entries, absJar)
	}

	var lombokJar string
	if m2 != "" {
		lombokCand := filepath.Join(m2, "org", "projectlombok", "lombok", "1.18.34", "lombok-1.18.34.jar")
		if _, err := os.Stat(lombokCand); err == nil {
			lombokJar = lombokCand
			entries = append(entries, lombokCand)
		}
		for _, rel := range []string{
			filepath.Join("org", "mockito", "mockito-core", "4.11.0", "mockito-core-4.11.0.jar"),
			filepath.Join("net", "bytebuddy", "byte-buddy", "1.12.19", "byte-buddy-1.12.19.jar"),
			filepath.Join("org", "objenesis", "objenesis", "3.3", "objenesis-3.3.jar"),
		} {
			cand := filepath.Join(m2, rel)
			if _, err := os.Stat(cand); err == nil {
				entries = append(entries, cand)
			}
		}
	}

	return strings.Join(entries, string(os.PathListSeparator)), lombokJar, nil
}

func startJavaOracleClient() (*javaOracleClient, error) {
	baseCP, lombokJar, err := buildJavaOracleClasspath()
	if err != nil || baseCP == "" {
		return nil, err
	}
	javacBin, err := resolveJavaBinary("javac")
	if err != nil {
		return nil, fmt.Errorf("locate javac: %w", err)
	}
	javaBin, err := resolveJavaBinary("java")
	if err != nil {
		return nil, fmt.Errorf("locate java: %w", err)
	}

	oracleSrc := filepath.Join("testdata", "frame_boundaries", "JavaFrameOracle.java")
	srcBytes, err := os.ReadFile(oracleSrc)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", oracleSrc, err)
	}
	cacheSum := sha256.Sum256(append(append([]byte(baseCP), 0), srcBytes...))
	tempDir := filepath.Join(os.TempDir(), "gtron-java-frame-oracle-"+hex.EncodeToString(cacheSum[:8]))
	classesDir := filepath.Join(tempDir, "classes")
	if err := os.MkdirAll(classesDir, 0o755); err != nil {
		return nil, err
	}
	classSentinel := filepath.Join(classesDir, "JavaFrameOracle.class")
	if _, err := os.Stat(classSentinel); err != nil {
		// Compile into a unique staging dir and rename atomically so parallel
		// go test -fuzz workers never race on javac output files.
		stageDir, err := os.MkdirTemp(tempDir, "compile-*")
		if err != nil {
			return nil, err
		}
		compileArgs := []string{"-source", "8", "-target", "8", "-cp", baseCP}
		if lombokJar != "" {
			compileArgs = append(compileArgs, "-processorpath", lombokJar)
		}
		compileArgs = append(compileArgs, "-d", stageDir, oracleSrc)
		compileCmd := exec.Command(javacBin, compileArgs...)
		if out, err := compileCmd.CombinedOutput(); err != nil {
			_ = os.RemoveAll(stageDir)
			return nil, fmt.Errorf("compile JavaFrameOracle.java failed: %w\n%s", err, string(out))
		}
		entries, _ := os.ReadDir(stageDir)
		for _, ent := range entries {
			_ = os.Rename(filepath.Join(stageDir, ent.Name()), filepath.Join(classesDir, ent.Name()))
		}
		_ = os.RemoveAll(stageDir)
	}

	logbackPath := filepath.Join(tempDir, "logback.xml")
	if _, err := os.Stat(logbackPath); err != nil {
		_ = os.WriteFile(logbackPath, []byte("<configuration><root level=\"ERROR\"/></configuration>\n"), 0o644)
	}

	fullCP := classesDir + string(os.PathListSeparator) + baseCP
	cmd := exec.Command(
		javaBin,
		"-Xmx384m",
		"-Dlogback.configurationFile="+logbackPath,
		"-cp", fullCP,
		"JavaFrameOracle",
		"--stdio-daemon",
	)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, err
	}
	client := &javaOracleClient{
		cmd:     cmd,
		stdin:   bufio.NewWriterSize(stdinPipe, 64*1024),
		stdout:  bufio.NewReaderSize(stdoutPipe, 256*1024),
		tempDir: tempDir,
	}
	cmd.Stderr = &client.stderr
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("start JavaFrameOracle --stdio-daemon: %w", err)
	}

	// Verify readiness via NDJSON ping handshake.
	if _, err := client.stdin.WriteString("{\"cmd\":\"ping\"}\n"); err != nil {
		_ = cmd.Process.Kill()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("ping JavaFrameOracle: %w", err)
	}
	if err := client.stdin.Flush(); err != nil {
		_ = cmd.Process.Kill()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("flush ping JavaFrameOracle: %w", err)
	}
	line, err := client.stdout.ReadBytes('\n')
	if err != nil || !bytes.Contains(line, []byte("\"pong\":true")) {
		_ = cmd.Process.Kill()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("JavaFrameOracle handshake failed (err=%v, line=%q, stderr=%s)", err, string(line), client.stderr.String())
	}
	return client, nil
}

// acquireJavaOracleDaemon returns the shared warm JVM oracle client when
// JAVA_TRON_CLASSPATH or JAVA_TRON_JAR is set, or nil when running hermetically.
func acquireJavaOracleDaemon(tb testing.TB) *javaOracleClient {
	tb.Helper()
	if !javaOracleEnvConfigured() {
		return nil
	}
	sharedJavaOracleOnce.Do(func() {
		sharedJavaOracle, sharedJavaOracleErr = startJavaOracleClient()
	})
	if sharedJavaOracleErr != nil {
		tb.Fatalf("live JavaFrameOracle --stdio-daemon setup failed: %v", sharedJavaOracleErr)
	}
	return sharedJavaOracle
}

func (c *javaOracleClient) Execute(req *javaDaemonRequest) (*javaDaemonResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := c.stdin.Write(payload); err != nil {
		return nil, fmt.Errorf("write NDJSON request: %w (stderr=%s)", err, c.stderr.String())
	}
	if err := c.stdin.WriteByte('\n'); err != nil {
		return nil, err
	}
	if err := c.stdin.Flush(); err != nil {
		return nil, fmt.Errorf("flush NDJSON request: %w (stderr=%s)", err, c.stderr.String())
	}

	line, err := c.stdout.ReadBytes('\n')
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("JavaFrameOracle daemon EOF (stderr=%s)", c.stderr.String())
		}
		return nil, fmt.Errorf("read NDJSON response: %w (stderr=%s)", err, c.stderr.String())
	}
	var resp javaDaemonResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, fmt.Errorf("decode NDJSON response %q: %w", string(line), err)
	}
	if resp.FatalError != "" {
		return nil, fmt.Errorf("JavaFrameOracle daemon error: %s", resp.FatalError)
	}
	return &resp, nil
}

// mapGoErrToJavaExceptionClass maps Go TVM terminal errors to java-tron Program
// exception simple class names emitted by JavaFrameOracle --stdio-daemon.
func mapGoErrToJavaExceptionClass(err error) (reverted bool, excClass string) {
	if err == nil {
		return false, ""
	}
	if errors.Is(err, ErrExecutionReverted) {
		return true, ""
	}
	switch {
	case errors.Is(err, ErrOutOfEnergy):
		return false, "OutOfEnergyException"
	case errors.Is(err, ErrOutOfMemory):
		return false, "OutOfMemoryException"
	case errors.Is(err, ErrAlreadyTimeOut):
		return false, "OutOfTimeException"
	case errors.Is(err, ErrJVMStackOverflow):
		return false, "JVMStackOverFlowException"
	case errors.Is(err, ErrWriteProtection):
		return false, "StaticCallModificationException"
	case errors.Is(err, ErrInvalidJump):
		return false, "BadJumpDestinationException"
	case errors.Is(err, ErrStackUnderflow):
		return false, "StackTooSmallException"
	case errors.Is(err, ErrStackOverflow):
		return false, "StackTooLargeException"
	case errors.Is(err, ErrInvalidCode):
		return false, "InvalidCodeException"
	case errors.Is(err, ErrInsufficientBalance):
		return false, "InsufficientBalance"
	case errors.Is(err, ErrTransferFailed), errors.Is(err, ErrTokenTransferFailed), errors.Is(err, ErrEndowmentOutOfRange):
		return false, "TransferException"
	case errors.Is(err, ErrPrecompileTransferFailure), errors.Is(err, ErrValidateForSmartContract), errors.Is(err, ErrLegacyEndowmentOutOfRange):
		return false, "BytecodeExecutionException"
	case errors.Is(err, ErrInvalidOpCode):
		return false, "IllegalOperationException"
	default:
		return false, "RuntimeException"
	}
}

// executeGoDaemonRequest executes req on go-tron's TVM and collects the exact
// same post-state projection as JavaFrameOracle.executeDaemon, allowing both
// hermetic metamorphic self-diffs (traced vs untraced) and live JVM diffs.
func executeGoDaemonRequest(t testing.TB, req *javaDaemonRequest, traced bool) (*javaDaemonResponse, error) {
	t.Helper()
	cfg := TVMConfig{
		TransferTrc10:                   req.TransferTrc10,
		Constantinople:                  req.Constantinople,
		MultiSign:                       req.MultiSign,
		Solidity059:                     req.Solidity059,
		Istanbul:                        req.Istanbul,
		London:                          req.London,
		Compatibility:                   req.Compatibility,
		DynamicEnergy:                   req.DynamicEnergy,
		EnergyAdjustment:                req.EnergyAdjustment,
		Shanghai:                        req.Shanghai,
		Cancun:                          req.Cancun,
		SelfdestructRestrict:            req.SelfdestructRestrict,
		Osaka:                           req.Osaka,
		HigherLimitForMaxCpuTimeOfOneTx: req.HigherLimitCPU,
		ShareLegacyStorage:              req.ShareLegacyStorage,
		OptimizeStorage:                 req.Proposal99 || req.Proposal102,
		ProtectLegacyStorageReads:       req.Proposal102,
		TvmVotePowerOptimization:        req.Proposal103,
		TvmResourceOptimization:         req.Proposal104,
		StorageAliasCheck:               req.StorageAliasCheck,
		ValidateDeploymentHashes:        req.ValidateDeploymentHashes,
		CpuTimeGuard:                    req.CPUTimeGuard,
	}
	if traced {
		cfg.Tracer = &recorderTracer{}
	}

	cycle := req.CurrentCycle
	if cycle == 0 {
		cycle = 2
	}
	ts := req.Timestamp
	if ts == 0 {
		ts = 1_600_000_000_000
	}
	blk := uint64(1)
	if req.BlockNumber > 0 {
		blk = uint64(req.BlockNumber)
	}
	dynThresh := req.DynamicThreshold
	if dynThresh <= 0 {
		dynThresh = 1_000_000
	}
	dynInc := req.DynamicIncreaseFactor
	if dynInc <= 0 {
		dynInc = 2000
	}
	dynMax := req.DynamicMaxFactor
	if dynMax <= 0 {
		dynMax = 34000
	}

	callerAddr := mustDecodeTronAddrHex(t, defaultHex(req.Caller, "41c000000000000000000000000000000000000000"))
	targetAddr := mustDecodeTronAddrHex(t, defaultHex(req.Target, "41c100000000000000000000000000000000000000"))
	originAddr := callerAddr
	if strings.TrimSpace(req.Origin) != "" {
		originAddr = mustDecodeTronAddrHex(t, req.Origin)
	}
	rootTxBytes, err := hex.DecodeString(defaultHex(req.RootTxID, "0000000000000000000000000000000000000000000000000000000000000001"))
	if err != nil || len(rootTxBytes) != 32 {
		t.Fatalf("invalid rootTxId %q: %v", req.RootTxID, err)
	}
	var rootTxHash tcommon.Hash
	copy(rootTxHash[:], rootTxBytes)

	var calldata []byte
	if req.Calldata != "" {
		calldata, err = hex.DecodeString(req.Calldata)
		if err != nil {
			t.Fatalf("invalid calldata %q: %v", req.Calldata, err)
		}
	}

	dp := state.NewDynamicProperties()
	dp.SetCurrentCycleNumber(cycle)
	dp.SetAllowMultiSign(req.MultiSign)
	dp.SetLatestBlockHeaderTimestamp(ts)
	dp.SetAllowDynamicEnergy(req.DynamicEnergy)
	dp.SetDynamicEnergyThreshold(dynThresh)
	dp.SetDynamicEnergyIncreaseFactor(dynInc)
	dp.SetDynamicEnergyMaxFactor(dynMax)
	dp.SetAllowStrictMath(req.StrictMath)
	setDPBool := func(key string, on bool) {
		if on {
			dp.Set(key, 1)
		} else {
			dp.Set(key, 0)
		}
	}
	setDPBool("allow_optimize_tvm_storage", req.Proposal99)
	setDPBool("allow_optimize_tvm_storage_key", req.Proposal102)
	setDPBool("allow_tvm_vote_power_optimization", req.Proposal103)
	setDPBool("allow_tvm_resource_optimization", req.Proposal104)

	sdb := newOracleStateDB(t)
	isNormal := make(map[string]bool, len(req.NormalAccounts))
	for _, a := range req.NormalAccounts {
		isNormal[strings.ToLower(a)] = true
	}

	// Track all contract addresses so physicalStorage keys (prefix addrHash[:16])
	// can be routed to the owning account domain in StateDB.
	knownAddrs := make(map[tcommon.Address]struct{})
	for addrHex, bal := range req.Balances {
		keyHex := strings.ToLower(addrHex)
		addr := mustDecodeTronAddrHex(t, keyHex)
		knownAddrs[addr] = struct{}{}
		if isNormal[keyHex] {
			sdb.CreateAccount(addr, corepb.AccountType_Normal)
			sdb.AddBalance(addr, bal)
			continue
		}
		sdb.CreateAccount(addr, corepb.AccountType_Contract)
		sdb.AddBalance(addr, bal)
		ver := req.DefaultVersion
		if v, ok := req.ContractVersions[keyHex]; ok {
			ver = v
		}
		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: ver}
		if chHex, ok := req.ContractCodeHashes[keyHex]; ok && chHex != "" {
			ch, err := hex.DecodeString(chHex)
			if err != nil {
				t.Fatal(err)
			}
			meta.CodeHash = ch
		}
		sdb.SetContract(addr, meta)
	}

	for addrHex, ver := range req.ContractVersions {
		keyHex := strings.ToLower(addrHex)
		addr := mustDecodeTronAddrHex(t, keyHex)
		knownAddrs[addr] = struct{}{}
		if !sdb.AccountExists(addr) {
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
		}
		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: ver}
		if chHex, ok := req.ContractCodeHashes[keyHex]; ok && chHex != "" {
			ch, err := hex.DecodeString(chHex)
			if err != nil {
				t.Fatal(err)
			}
			meta.CodeHash = ch
		}
		sdb.SetContract(addr, meta)
	}

	for addrHex, codeHex := range req.Code {
		keyHex := strings.ToLower(addrHex)
		addr := mustDecodeTronAddrHex(t, keyHex)
		knownAddrs[addr] = struct{}{}
		codeBytes, err := hex.DecodeString(codeHex)
		if err != nil {
			t.Fatal(err)
		}
		if !sdb.AccountExists(addr) {
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
		}
		if len(codeBytes) > 0 {
			sdb.SetCode(addr, codeBytes)
		}
		meta := sdb.GetContract(addr)
		if meta == nil {
			meta = &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: req.DefaultVersion}
		}
		_, explicitCH := req.ContractCodeHashes[keyHex]
		if cfg.Constantinople && len(codeBytes) > 0 && !explicitCH {
			ch := tcommon.Keccak256(codeBytes)
			meta.CodeHash = ch.Bytes()
		}
		sdb.SetContract(addr, meta)
	}

	for addrHex, st := range req.States {
		if len(st) < 3 {
			continue
		}
		addr := mustDecodeTronAddrHex(t, strings.ToLower(addrHex))
		knownAddrs[addr] = struct{}{}
		cs := types.NewContractState(st[0])
		cs.AddEnergyUsage(st[1])
		cs.SetEnergyFactor(st[2])
		if err := sdb.WriteContractState(addr, cs); err != nil {
			t.Fatal(err)
		}
	}

	// Route pre-seeded physicalStorage keys (32B legacy or 48B optimized) to
	// their owning contract by matching keccak256(addr)[:16].
	if len(req.PhysicalStorage) > 0 {
		prefixOwner := make(map[[16]byte]tcommon.Address, len(knownAddrs))
		for addr := range knownAddrs {
			ah := tcommon.Keccak256(addr[:])
			var pfx [16]byte
			copy(pfx[:], ah[:16])
			prefixOwner[pfx] = addr
		}
		for kHex, vHex := range req.PhysicalStorage {
			kBytes, err := hex.DecodeString(kHex)
			if err != nil || len(kBytes) < 16 {
				t.Fatalf("invalid physicalStorage key %q: %v", kHex, err)
			}
			vBytes, err := hex.DecodeString(vHex)
			if err != nil {
				t.Fatalf("invalid physicalStorage val %q: %v", vHex, err)
			}
			var pfx [16]byte
			copy(pfx[:], kBytes[:16])
			owner, ok := prefixOwner[pfx]
			if !ok {
				t.Fatalf("physicalStorage key %s does not match any seeded contract addrHash prefix", kHex)
			}
			if err := sdb.SetAccountKV(owner, kvdomains.ContractStorage, kBytes, vBytes); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Commit pre-state so execution starts against clean committed state (identical
	// to JavaFrameOracle seeding its backing store maps before createRoot).
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit pre-state: %v", err)
	}

	tvm := NewTVM(sdb, dp, originAddr, blk, ts, tcommon.Address{}, 1, cfg)
	defer ReleaseTVM(tvm)
	tvm.SetRootTransactionID(rootTxHash)
	blackhole, _ := hex.DecodeString("410000000000000000000000000000000000000099")
	tvm.SetBlackholeAddress(tcommon.BytesToAddress(blackhole))

	var (
		ret        []byte
		energyLeft uint64
		execErr    error
	)
	if req.TransferRootValue {
		ret, energyLeft, execErr = tvm.Call(callerAddr, targetAddr, calldata, req.Energy, req.MessageValue)
	} else {
		// Direct root-contract entry (used e.g. when testing DELEGATECALL with
		// inherited messageValue > parent balance without a preceding transfer).
		var legacyCompleted bool
		snap := sdb.Snapshot()
		var finishLegacy func()
		if !cfg.OptimizeStorage {
			finishLegacy = tvm.enterLegacyStorageFrame(snap, &execErr, &legacyCompleted)
		}
		logSnap := tvm.LogSnapshot()
		internalSnap := tvm.InternalTransactionSnapshot()
		penaltySnap := tvm.EnergyPenaltyTotal
		nonceSnap := tvm.Nonce

		contract := NewContract(callerAddr, targetAddr, req.MessageValue, req.Energy)
		contract.Version = tvm.contractVersion(targetAddr)
		contract.SetCode(targetAddr, sdb.GetCode(targetAddr))
		contract.SetInput(calldata)
		ret, execErr = tvm.runContract(contract)
		if execErr != nil {
			tvm.unwindFrameFailure(execErr, logSnap, internalSnap, false, penaltySnap, nonceSnap)
			sdb.RevertToSnapshot(snap)
			if errors.Is(execErr, ErrExecutionReverted) || isTransferFailure(execErr) {
				energyLeft = contract.Energy
			} else {
				energyLeft = 0
			}
		} else {
			legacyCompleted = true
			energyLeft = contract.Energy
		}
		if finishLegacy != nil {
			finishLegacy()
		}
	}

	reverted, excClass := mapGoErrToJavaExceptionClass(execErr)
	if excClass == "InsufficientBalance" && req.TransferRootValue {
		return &javaDaemonResponse{
			ID:         req.ID,
			Reverted:   false,
			Exception:  "InsufficientBalance",
			Return:     "",
			EnergyLeft: req.Energy,
			Penalty:    0,
			Nonce:      0,
		}, execErr
	}

	out := &javaDaemonResponse{
		ID:             req.ID,
		Reverted:       reverted,
		Exception:      excClass,
		Return:         hex.EncodeToString(ret),
		EnergyLeft:     energyLeft,
		Penalty:        tvm.EnergyPenaltyTotal,
		Nonce:          tvm.Nonce,
		Logs:           make([]javaDaemonLog, 0, len(tvm.Logs)),
		Internal:       make([]javaFrameInternal, 0, len(tvm.InternalTransactions)),
		Balances:       make(map[string]int64),
		Exists:         make(map[string]bool),
		States:         make(map[string][]int64),
		CodeHashes:     make(map[string]string),
		LogicalStorage: make(map[string]map[string]string),
	}
	if execErr != nil && !reverted {
		out.ExceptionMsg = execErr.Error()
	}
	for i := range tvm.Logs {
		lg := &tvm.Logs[i]
		topics := make([]string, 0, lg.TopicCount())
		for ti := 0; ti < lg.TopicCount(); ti++ {
			topics = append(topics, hex.EncodeToString(lg.Topic(ti)))
		}
		out.Logs = append(out.Logs, javaDaemonLog{
			Address: hex.EncodeToString(lg.Address[:]),
			Topics:  topics,
			Data:    hex.EncodeToString(lg.Data),
		})
	}
	for _, itx := range tvm.InternalTransactions {
		row := javaFrameInternal{
			Note:     string(itx.Note),
			Rejected: itx.Rejected,
		}
		if len(itx.CallValueInfo) > 0 {
			row.Value = itx.CallValueInfo[0].CallValue
		}
		out.Internal = append(out.Internal, row)
	}

	watches := make([]string, 0, len(req.WatchAddresses))
	if len(req.WatchAddresses) > 0 {
		for _, w := range req.WatchAddresses {
			watches = append(watches, strings.ToLower(w))
		}
	} else {
		for w := range req.Balances {
			watches = append(watches, strings.ToLower(w))
		}
		sort.Strings(watches)
	}
	for _, addrHex := range watches {
		addr := mustDecodeTronAddrHex(t, addrHex)
		knownAddrs[addr] = struct{}{}
		ex := sdb.AccountExists(addr)
		out.Exists[addrHex] = ex
		out.Balances[addrHex] = sdb.GetBalance(addr)
		if cs := sdb.ReadContractState(addr); cs != nil {
			out.States[addrHex] = []int64{cs.UpdateCycle(), cs.EnergyUsage(), cs.EnergyFactor()}
		}
		if meta := sdb.GetContract(addr); meta != nil {
			out.CodeHashes[addrHex] = hex.EncodeToString(meta.GetCodeHash())
		}
	}

	if req.DumpPhysical {
		// Capture physical storage BEFORE any WatchSlots logical reads so Proposal-99
		// eager read-migration never perturbs the committed post-tx physical rows.
		out.PhysicalStorage = collectPhysicalStorageRows(t, sdb, knownAddrs, req)
	}

	if len(req.WatchSlots) > 0 {
		// Read each watched slot in an isolated read-only TVM view (matching
		// independent eth_getStorageAt queries without cross-slot V0 alias errors).
		inspectCfg := cfg
		inspectCfg.StorageAliasCheck = false
		if inspectCfg.OptimizeStorage {
			inspectCfg.ProtectLegacyStorageReads = true
		}
		for addrHex, slots := range req.WatchSlots {
			keyHex := strings.ToLower(addrHex)
			addr := mustDecodeTronAddrHex(t, keyHex)
			slotMap := make(map[string]string, len(slots))
			for _, slotHex := range slots {
				sb, err := hex.DecodeString(slotHex)
				if err != nil {
					t.Fatal(err)
				}
				inspectTVM := NewTVM(sdb, dp, originAddr, blk, ts, tcommon.Address{}, 1, inspectCfg)
				val, _, err := inspectTVM.readStorage(addr, tcommon.BytesToHash(sb))
				ReleaseTVM(inspectTVM)
				if err != nil {
					t.Fatal(err)
				}
				slotMap[strings.ToLower(slotHex)] = hex.EncodeToString(val[:])
			}
			out.LogicalStorage[keyHex] = slotMap
		}
	}
	if err := sdb.Error(); err != nil {
		t.Fatalf("unexpected StateDB error: %v", err)
	}
	return out, execErr
}

func collectPhysicalStorageRows(t testing.TB, sdb *state.StateDB, addrs map[tcommon.Address]struct{}, req *javaDaemonRequest) map[string]string {
	t.Helper()
	phys := make(map[string]string)
	// Probe all pre-seeded physical keys plus legacy & optimized derivations of watched slots.
	candidateKeys := make(map[tcommon.Address][][]byte)
	prefixOwner := make(map[[16]byte]tcommon.Address, len(addrs))
	for addr := range addrs {
		ah := tcommon.Keccak256(addr[:])
		var pfx [16]byte
		copy(pfx[:], ah[:16])
		prefixOwner[pfx] = addr
	}
	for kHex := range req.PhysicalStorage {
		kb, err := hex.DecodeString(kHex)
		if err == nil && len(kb) >= 16 {
			var pfx [16]byte
			copy(pfx[:], kb[:16])
			if owner, ok := prefixOwner[pfx]; ok {
				candidateKeys[owner] = append(candidateKeys[owner], kb)
			}
		}
	}
	for addrHex, slots := range req.WatchSlots {
		addr := mustDecodeTronAddrHex(t, addrHex)
		meta := sdb.GetContract(addr)
		if meta == nil {
			meta = &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: req.DefaultVersion}
		}
		for _, slotHex := range slots {
			sb, err := hex.DecodeString(slotHex)
			if err != nil {
				continue
			}
			slot := tcommon.BytesToHash(sb)
			leg := state.LegacyStorageRowKey(addr, slot, meta)
			legCopy := make([]byte, len(leg))
			copy(legCopy, leg[:])
			opt := state.OptimizedStorageRowKey(addr, slot, meta)
			candidateKeys[addr] = append(candidateKeys[addr], legCopy, opt)
		}
	}
	for addr, keys := range candidateKeys {
		for _, k := range keys {
			val, ok, err := sdb.GetAccountKV(addr, kvdomains.ContractStorage, k)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				var word [32]byte
				if len(val) <= 32 {
					copy(word[32-len(val):], val)
				} else {
					copy(word[:], val[:32])
				}
				phys[hex.EncodeToString(k)] = hex.EncodeToString(word[:])
			}
		}
	}
	return phys
}

func newOracleStateDB(t testing.TB) *state.StateDB {
	t.Helper()
	// Reuse newTestStateDB from vm test suite if *testing.T, or construct directly.
	if tt, ok := t.(*testing.T); ok {
		_, st, _ := newTestTVMForCreate(tt, TVMConfig{}, nil)
		return st
	}
	t.Fatal("unsupported testing.TB type")
	return nil
}

func mustDecodeTronAddrHex(t testing.TB, encoded string) tcommon.Address {
	t.Helper()
	raw, err := hex.DecodeString(strings.TrimPrefix(strings.ToLower(strings.TrimSpace(encoded)), "0x"))
	if err != nil || len(raw) != 21 || raw[0] != 0x41 {
		t.Fatalf("invalid 21-byte TRON hex address %q (err=%v)", encoded, err)
	}
	return tcommon.BytesToAddress(raw)
}

func defaultHex(val, fallback string) string {
	if strings.TrimSpace(val) == "" {
		return fallback
	}
	return strings.ToLower(strings.TrimSpace(val))
}

func diffDaemonResponses(got, want *javaDaemonResponse) string {
	var diffs []string
	if got.Reverted != want.Reverted {
		diffs = append(diffs, fmt.Sprintf("reverted: got=%v want=%v", got.Reverted, want.Reverted))
	}
	if got.Exception != want.Exception {
		diffs = append(diffs, fmt.Sprintf("exception: got=%q (%s) want=%q (%s)", got.Exception, got.ExceptionMsg, want.Exception, want.ExceptionMsg))
	}
	if got.Return != want.Return {
		diffs = append(diffs, fmt.Sprintf("return: got=%s want=%s", got.Return, want.Return))
	}
	if got.EnergyLeft != want.EnergyLeft {
		diffs = append(diffs, fmt.Sprintf("energy_left: got=%d want=%d", got.EnergyLeft, want.EnergyLeft))
	}
	if got.Penalty != want.Penalty {
		diffs = append(diffs, fmt.Sprintf("penalty: got=%d want=%d", got.Penalty, want.Penalty))
	}
	if got.Nonce != want.Nonce {
		diffs = append(diffs, fmt.Sprintf("nonce: got=%d want=%d", got.Nonce, want.Nonce))
	}
	if !reflect.DeepEqual(got.Logs, want.Logs) {
		diffs = append(diffs, fmt.Sprintf("logs: got=%+v want=%+v", got.Logs, want.Logs))
	}
	if !reflect.DeepEqual(got.Internal, want.Internal) {
		diffs = append(diffs, fmt.Sprintf("internal: got=%+v want=%+v", got.Internal, want.Internal))
	}
	if !reflect.DeepEqual(got.Balances, want.Balances) {
		diffs = append(diffs, fmt.Sprintf("balances: got=%v want=%v", got.Balances, want.Balances))
	}
	if !reflect.DeepEqual(got.Exists, want.Exists) {
		diffs = append(diffs, fmt.Sprintf("exists: got=%v want=%v", got.Exists, want.Exists))
	}
	if !reflect.DeepEqual(got.States, want.States) {
		diffs = append(diffs, fmt.Sprintf("states: got=%v want=%v", got.States, want.States))
	}
	if !reflect.DeepEqual(got.CodeHashes, want.CodeHashes) {
		diffs = append(diffs, fmt.Sprintf("code_hashes: got=%v want=%v", got.CodeHashes, want.CodeHashes))
	}
	if !reflect.DeepEqual(got.LogicalStorage, want.LogicalStorage) {
		diffs = append(diffs, fmt.Sprintf("logical_storage: got=%v want=%v", got.LogicalStorage, want.LogicalStorage))
	}
	if want.PhysicalStorage != nil && !reflect.DeepEqual(got.PhysicalStorage, want.PhysicalStorage) {
		diffs = append(diffs, fmt.Sprintf("physical_storage: got=%v want=%v", got.PhysicalStorage, want.PhysicalStorage))
	}
	return strings.Join(diffs, "; ")
}

func TestJavaFrameOracleStdioDaemonParity(t *testing.T) {
	data, err := os.ReadFile("testdata/frame_boundaries/java_golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var corpus struct {
		JavaCommit string `json:"java_commit"`
		Cases      []struct {
			Input  javaFrameInput  `json:"input"`
			Output javaFrameOutput `json:"output"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &corpus); err != nil {
		t.Fatal(err)
	}

	parentHex := "41c100000000000000000000000000000000000000"
	slot0 := hex.EncodeToString(tcommon.Hash{31: 0}.Bytes())
	slot1 := hex.EncodeToString(tcommon.Hash{31: 1}.Bytes())

	client := acquireJavaOracleDaemon(t)

	reqs := make([]*javaDaemonRequest, 0, len(corpus.Cases))
	for _, fixture := range corpus.Cases {
		in := fixture.Input
		watches := make([]string, 0, len(in.Balances))
		for k := range in.Balances {
			watches = append(watches, strings.ToLower(k))
		}
		sort.Strings(watches)
		req := &javaDaemonRequest{
			ID:             in.Name,
			Caller:         "41c000000000000000000000000000000000000000",
			Target:         parentHex,
			MessageValue:   in.MessageValue,
			Energy:         in.Energy,
			Constantinople: true,
			MultiSign:      true,
			DynamicEnergy:  in.Dynamic,
			London:         in.London,
			Compatibility:  in.Compatibility,
			Osaka:          in.Osaka,
			CurrentCycle:   2,
			Timestamp:      1000,
			DefaultVersion: in.Version,
			Balances:       in.Balances,
			Code:           in.Code,
			States:         in.States,
			WatchAddresses: watches,
			WatchSlots:     map[string][]string{parentHex: {slot0, slot1}},
		}
		reqs = append(reqs, req)

		// Hermetically verify executeGoDaemonRequest reproduces checked-in java_golden.json
		// across both untraced and traced loops.
		goPlain, err := executeGoDaemonRequest(t, req, false)
		if err != nil {
			t.Fatalf("%s plain err: %v", in.Name, err)
		}
		goTraced, err := executeGoDaemonRequest(t, req, true)
		if err != nil {
			t.Fatalf("%s traced err: %v", in.Name, err)
		}
		if d := diffDaemonResponses(goPlain, goTraced); d != "" {
			t.Fatalf("%s plain vs traced mismatch: %s", in.Name, d)
		}
		if goPlain.Return != fixture.Output.Return ||
			goPlain.EnergyLeft != fixture.Output.EnergyLeft ||
			goPlain.Penalty != fixture.Output.Penalty ||
			goPlain.Nonce != fixture.Output.Nonce {
			t.Fatalf("%s scalar golden mismatch: got=%+v want=%+v", in.Name, goPlain, fixture.Output)
		}
		if client != nil {
			javaResp, err := client.Execute(req)
			if err != nil {
				t.Fatalf("%s live JVM daemon error: %v", in.Name, err)
			}
			if d := diffDaemonResponses(goPlain, javaResp); d != "" {
				t.Fatalf("%s Go vs live JavaFrameOracle --stdio-daemon mismatch: %s", in.Name, d)
			}
		}
	}

	// When JAVA_TRON_CLASSPATH / JAVA_TRON_JAR is set, benchmark warm persistent
	// NDJSON throughput inside the single JVM and assert >= 1,000 tx/s!
	if client != nil {
		const warmup = 200
		const batch = 1200
		for i := 0; i < warmup; i++ {
			if _, err := client.Execute(reqs[i%len(reqs)]); err != nil {
				t.Fatalf("warmup %d: %v", i, err)
			}
		}
		start := time.Now()
		for i := 0; i < batch; i++ {
			if _, err := client.Execute(reqs[i%len(reqs)]); err != nil {
				t.Fatalf("batch %d: %v", i, err)
			}
		}
		elapsed := time.Since(start)
		tps := float64(batch) / elapsed.Seconds()
		t.Logf("JavaFrameOracle --stdio-daemon warm throughput: %.0f tx/s (%d txs in %s)", tps, batch, elapsed)
		if tps < 1000 {
			t.Fatalf("JavaFrameOracle --stdio-daemon throughput %.0f tx/s < 1000 tx/s target", tps)
		}
	}
}
