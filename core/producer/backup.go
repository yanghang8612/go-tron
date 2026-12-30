package producer

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// Backup wire protocol constants matching java-tron:
//   - org.tron.common.backup.message.UdpMessageTypeEnum.BACKUP_KEEP_ALIVE = 0x05
//   - org.tron.common.backup.socket.PacketDecoder.MAXSIZE = 2048
//   - BackupAuthKeepAliveMsgType (0x06): authenticated go-tron extension
//     [0x06][timestamp_ms_be8][hmac_sha256_32][proto(BackupMessage)] (Zellic 3.4).
const (
	BackupKeepAliveMsgType      byte = 0x05
	BackupAuthKeepAliveMsgType  byte = 0x06
	backupMaxPacketSize              = 2048
	backupAuthHeaderSize             = 1 + 8 + sha256.Size
	backupAuthTimestampWindowMs      = int64(15_000)
	backupWarnLogInterval            = time.Minute

	DefaultBackupPriority          int32         = 8
	DefaultBackupPort              int           = 10001
	DefaultBackupKeepAliveInterval time.Duration = 3000 * time.Millisecond
	DefaultBackupInitialDelay      time.Duration = 1000 * time.Millisecond
	DefaultBackupDNSRefreshPeriod  time.Duration = 60 * time.Second
	defaultBackupDNSLookupTimeout  time.Duration = 5 * time.Second
)

// ErrBackupManagerStopped is returned when Bind, Start, or AddMember is called
// after terminal shutdown has begun.
var ErrBackupManagerStopped = errors.New("backup manager stopped")

// ErrBackupManagerStarted is returned when AddMember is called after Start.
var ErrBackupManagerStarted = errors.New("backup manager already started")

// BackupStatus mirrors java-tron BackupManager.BackupStatusEnum.
type BackupStatus int32

const (
	BackupStatusInit BackupStatus = iota
	BackupStatusSlave
	BackupStatusMaster
)

func (s BackupStatus) String() string {
	switch s {
	case BackupStatusInit:
		return "INIT"
	case BackupStatusSlave:
		return "SLAVER"
	case BackupStatusMaster:
		return "MASTER"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", int(s))
	}
}

// BackupConfig configures the SR Master/Slave UDP failover coordinator,
// mirroring java-tron node.backup.{priority, port, keepAliveInterval, members}.
type BackupConfig struct {
	Port              int
	Priority          int32
	KeepAliveInterval time.Duration
	InitialDelay      time.Duration
	DNSRefreshPeriod  time.Duration
	Members           []string
	ListenAddr        string       // optional UDP bind override (default ":<Port>")
	LocalIP           string       // optional local IP override for equal-priority tie-breaker
	AuthKey           []byte       // optional shared secret for HMAC-SHA256 authenticated keep-alives (Zellic 3.4)
	EnableIPv6        bool         // when false, wildcard binds use udp4
	RequireLiveBlock  bool         // mirror java-tron TronNetDelegate.java:289-293: stay SLAVER and suppress election until a live block (<3s old) arrives while synced
	NowFunc           func() int64 // optional millisecond clock override for tests
}

type backupMember struct {
	raw          string
	host         string
	ip           string
	allIPs       []string
	port         int
	explicitPort bool
	isDomain     bool
}

// EncodeKeepAlive encodes a java-tron wire-compatible BACKUP_KEEP_ALIVE UDP
// packet: [0x05] || proto.Marshal(Discover.BackupMessage{Flag, Priority}).
func EncodeKeepAlive(flag bool, priority int32) ([]byte, error) {
	if priority <= 0 {
		priority = 1
	}
	payload, err := proto.Marshal(&corepb.BackupMessage{
		Flag:     flag,
		Priority: priority,
	})
	if err != nil {
		return nil, err
	}
	pkt := make([]byte, 1+len(payload))
	pkt[0] = BackupKeepAliveMsgType
	copy(pkt[1:], payload)
	return pkt, nil
}

// DecodeKeepAlive decodes a java-tron BACKUP_KEEP_ALIVE UDP packet, enforcing
// the same packet length bounds as java-tron PacketDecoder (1 < len < 2048)
// and discarding unknown protobuf fields (#7048).
func DecodeKeepAlive(packet []byte) (flag bool, priority int32, err error) {
	if len(packet) <= 1 || len(packet) >= backupMaxPacketSize {
		return false, 0, fmt.Errorf("invalid backup packet length %d", len(packet))
	}
	if packet[0] != BackupKeepAliveMsgType {
		return false, 0, fmt.Errorf("unexpected backup message type 0x%02x", packet[0])
	}
	var msg corepb.BackupMessage
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(packet[1:], &msg); err != nil {
		return false, 0, fmt.Errorf("unmarshal BackupMessage: %w", err)
	}
	return msg.GetFlag(), msg.GetPriority(), nil
}

// EncodeAuthenticatedKeepAlive encodes an HMAC-SHA256 authenticated keep-alive
// packet: [0x06][timestamp_ms_be8][hmac_sha256_32][proto(BackupMessage)].
func EncodeAuthenticatedKeepAlive(flag bool, priority int32, timestampMs int64, authKey []byte) ([]byte, error) {
	if len(authKey) == 0 {
		return nil, errors.New("empty backup auth key")
	}
	if priority <= 0 {
		priority = 1
	}
	payload, err := proto.Marshal(&corepb.BackupMessage{
		Flag:     flag,
		Priority: priority,
	})
	if err != nil {
		return nil, err
	}
	pkt := make([]byte, backupAuthHeaderSize+len(payload))
	pkt[0] = BackupAuthKeepAliveMsgType
	binary.BigEndian.PutUint64(pkt[1:9], uint64(timestampMs))
	copy(pkt[backupAuthHeaderSize:], payload)
	mac := computeBackupMAC(authKey, pkt[0:9], payload)
	copy(pkt[9:9+sha256.Size], mac)
	return pkt, nil
}

// DecodeAuthenticatedKeepAlive verifies HMAC-SHA256 and timestamp freshness
// before decoding BackupMessage (mitigating Zellic 3.4 UDP IP spoofing).
func DecodeAuthenticatedKeepAlive(packet []byte, authKey []byte, nowMs int64) (flag bool, priority int32, err error) {
	if len(authKey) == 0 {
		return false, 0, errors.New("empty backup auth key")
	}
	if len(packet) <= backupAuthHeaderSize || len(packet) >= backupMaxPacketSize {
		return false, 0, fmt.Errorf("invalid authenticated backup packet length %d", len(packet))
	}
	if packet[0] != BackupAuthKeepAliveMsgType {
		return false, 0, fmt.Errorf("unauthenticated or unexpected backup message type 0x%02x", packet[0])
	}
	payload := packet[backupAuthHeaderSize:]
	expectedMAC := computeBackupMAC(authKey, packet[0:9], payload)
	if !hmac.Equal(packet[9:9+sha256.Size], expectedMAC) {
		return false, 0, errors.New("backup keep-alive HMAC verification failed")
	}
	tsMs := int64(binary.BigEndian.Uint64(packet[1:9]))
	// Order the signed endpoints before subtracting in the unsigned domain.
	delta := uint64(nowMs) - uint64(tsMs)
	if tsMs > nowMs {
		delta = uint64(tsMs) - uint64(nowMs)
	}
	if delta > uint64(backupAuthTimestampWindowMs) {
		return false, 0, fmt.Errorf("backup keep-alive timestamp outside freshness window (%dms)", delta)
	}
	var msg corepb.BackupMessage
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(payload, &msg); err != nil {
		return false, 0, fmt.Errorf("unmarshal BackupMessage: %w", err)
	}
	return msg.GetFlag(), msg.GetPriority(), nil
}

func computeBackupMAC(key, header, payload []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(header)
	h.Write(payload)
	return h.Sum(nil)
}

// BackupManager coordinates Master/Slave block production across redundant SR
// nodes using java-tron's UDP BackupMessage keep-alive protocol.
//
// When no members are configured, BackupManager stays in MASTER status and
// performs no network I/O (single-node SR default).
type BackupManager struct {
	port              int
	priority          int32
	keepAliveInterval time.Duration
	keepAliveTimeout  int64 // milliseconds (keepAliveInterval * 6)
	initialDelay      time.Duration
	dnsRefreshPeriod  time.Duration
	listenAddr        string
	localIP           string
	localIPs          map[string]bool
	authKey           []byte
	enableIPv6        bool
	requireLiveBlock  bool
	nowMsFn           func() int64

	badPacketWarnDrops atomic.Uint64
	lastBadWarnNanos   atomic.Int64
	nonMemberWarnDrops atomic.Uint64
	lastNonMemberNanos atomic.Int64

	mu               sync.Mutex
	members          []backupMember
	status           BackupStatus
	waitingLiveBlock bool
	onStatusChange   func(BackupStatus)
	lastKeepAliveMs  int64
	conn             *net.UDPConn
	localPort        int
	started          bool
	stopped          bool
	dispatchRunning  bool
	quit             chan struct{}
	stopCtx          context.Context
	stopCancel       context.CancelFunc
	stopDone         chan struct{}
	workersWG        sync.WaitGroup
	dispatchWG       sync.WaitGroup

	statusMu            sync.Mutex
	statusCond          *sync.Cond
	statusQueue         []statusChangeEvent
	statusHead          int
	statusClosed        bool
	inStatusCallback    atomic.Bool
	dispatchGoroutineID atomic.Uint64

	dnsLookupTimeout time.Duration
	lookupIPAddrFn   func(ctx context.Context, host string) ([]net.IPAddr, error)
}

type statusChangeEvent struct {
	cb     func(BackupStatus)
	status BackupStatus
}

// NewBackupManager validates cfg and constructs a BackupManager.
func NewBackupManager(cfg BackupConfig) (*BackupManager, error) {
	if cfg.Priority <= 0 {
		cfg.Priority = 1
	}
	port := cfg.Port
	if port == 0 && cfg.ListenAddr == "" {
		port = DefaultBackupPort
	}
	interval := cfg.KeepAliveInterval
	if interval <= 0 {
		interval = DefaultBackupKeepAliveInterval
	}
	initialDelay := cfg.InitialDelay
	if initialDelay <= 0 {
		initialDelay = DefaultBackupInitialDelay
	}
	dnsRefresh := cfg.DNSRefreshPeriod
	if dnsRefresh <= 0 {
		dnsRefresh = DefaultBackupDNSRefreshPeriod
	}
	localIP := strings.TrimSpace(cfg.LocalIP)
	if localIP == "" {
		localIP = detectLocalIP()
	}

	localIPs := map[string]bool{localIP: true}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, addr := range addrs {
			if n, ok := addr.(*net.IPNet); ok && !n.IP.IsLoopback() && !n.IP.IsUnspecified() {
				localIPs[n.IP.String()] = true
			}
		}
	}

	var authKeyCopy []byte
	if len(cfg.AuthKey) > 0 {
		authKeyCopy = append([]byte(nil), cfg.AuthKey...)
	}
	bm := &BackupManager{
		port:              port,
		priority:          cfg.Priority,
		keepAliveInterval: interval,
		keepAliveTimeout:  interval.Milliseconds() * 6,
		initialDelay:      initialDelay,
		dnsRefreshPeriod:  dnsRefresh,
		listenAddr:        strings.TrimSpace(cfg.ListenAddr),
		localIP:           localIP,
		localIPs:          localIPs,
		authKey:           authKeyCopy,
		enableIPv6:        cfg.EnableIPv6,
		requireLiveBlock:  cfg.RequireLiveBlock,
		nowMsFn:           cfg.NowFunc,
		status:            BackupStatusMaster,
		stopDone:          make(chan struct{}),
		dnsLookupTimeout:  defaultBackupDNSLookupTimeout,
	}
	bm.statusCond = sync.NewCond(&bm.statusMu)
	bm.lastKeepAliveMs = bm.nowMs()

	for _, raw := range cfg.Members {
		if err := bm.AddMember(raw); err != nil {
			return nil, err
		}
	}
	return bm, nil
}

func (bm *BackupManager) nowMs() int64 {
	if bm != nil && bm.nowMsFn != nil {
		return bm.nowMsFn()
	}
	return time.Now().UnixMilli()
}

// AddMember resolves and registers a peer backup member. Entries may be bare
// IPs/domains (using cfg.Port, matching java-tron config.conf) or host:port.
// Membership is init-only (matching java-tron BackupManager.init); calling
// AddMember after Start or Stop returns ErrBackupManagerStarted or
// ErrBackupManagerStopped.
func (bm *BackupManager) AddMember(raw string) error {
	raw = strings.TrimSpace(raw)
	bm.mu.Lock()
	defer bm.mu.Unlock()
	if bm.stopped {
		return ErrBackupManagerStopped
	}
	if bm.started {
		return ErrBackupManagerStarted
	}
	if raw == "" {
		return nil
	}

	member, err := parseBackupMember(raw, bm.port)
	if err != nil {
		return err
	}
	// Skip self-entries matching java-tron BackupManager.init (lines 130-132),
	// resolving the effective listen port even before Bind()/Start() so
	// explicit ip:port entries matching our configured port are never retained.
	if bm.isSelfMemberLocked(member) {
		return nil
	}
	for _, existing := range bm.members {
		if existing.raw == member.raw || (member.ip != "" && existing.ip == member.ip && existing.port == member.port && existing.explicitPort == member.explicitPort) {
			return nil
		}
	}
	bm.members = append(bm.members, member)
	if !bm.started && bm.isConfiguredLocked() {
		if bm.requireLiveBlock {
			bm.status = BackupStatusSlave
			bm.waitingLiveBlock = true
		} else {
			bm.status = BackupStatusInit
		}
	}
	return nil
}

func (bm *BackupManager) effectiveSelfPortLocked() int {
	if bm.localPort > 0 {
		return bm.localPort
	}
	if bm.listenAddr != "" {
		if _, p, err := net.SplitHostPort(strings.TrimSpace(bm.listenAddr)); err == nil {
			if parsed, perr := strconv.Atoi(p); perr == nil && parsed > 0 {
				return parsed
			}
		}
	}
	return bm.port
}

func (bm *BackupManager) isSelfMemberLocked(member backupMember) bool {
	if member.ip == "" || !bm.localIPs[member.ip] {
		return false
	}
	if !member.explicitPort {
		return true
	}
	selfPort := bm.effectiveSelfPortLocked()
	return selfPort > 0 && member.port == selfPort
}

func (bm *BackupManager) pruneSelfMembersLocked() {
	if len(bm.members) == 0 {
		return
	}
	kept := bm.members[:0]
	for _, m := range bm.members {
		if bm.isSelfMemberLocked(m) {
			continue
		}
		kept = append(kept, m)
	}
	bm.members = kept
}

func (bm *BackupManager) isConfiguredLocked() bool {
	return len(bm.members) > 0 && (bm.port > 0 || bm.listenAddr != "" || bm.conn != nil)
}

// IsConfigured reports whether backup election is enabled (at least one peer
// member configured and a valid UDP bind address/port).
func (bm *BackupManager) IsConfigured() bool {
	if bm == nil {
		return false
	}
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.isConfiguredLocked()
}

// Status returns the current Master/Slave election state.
func (bm *BackupManager) Status() BackupStatus {
	if bm == nil {
		return BackupStatusMaster
	}
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.status
}

// IsMaster reports whether this node is currently allowed to produce blocks.
func (bm *BackupManager) IsMaster() bool {
	return bm.Status() == BackupStatusMaster
}

// LocalAddr returns the bound UDP socket address, or nil if not bound.
func (bm *BackupManager) LocalAddr() *net.UDPAddr {
	if bm == nil {
		return nil
	}
	bm.mu.Lock()
	defer bm.mu.Unlock()
	if bm.conn == nil {
		return nil
	}
	addr, _ := bm.conn.LocalAddr().(*net.UDPAddr)
	return addr
}

// Bind opens the UDP listen socket ahead of Start. Calling Bind explicitly is
// optional (Start calls it automatically) and enables tests to bind ephemeral
// ports ("127.0.0.1:0") before registering peer addresses.
func (bm *BackupManager) Bind() error {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.bindLocked()
}

func (bm *BackupManager) bindLocked() error {
	if bm.stopped {
		return ErrBackupManagerStopped
	}
	if bm.conn != nil {
		return nil
	}
	addrStr := bm.listenAddr
	if addrStr == "" {
		addrStr = fmt.Sprintf(":%d", bm.port)
	}
	network := "udp"
	if !bm.enableIPv6 {
		host, _, err := net.SplitHostPort(strings.TrimSpace(addrStr))
		isV6 := false
		if err == nil && host != "" {
			if a, perr := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")); perr == nil && a.Is6() && !a.Is4In6() {
				isV6 = true
			}
		}
		if !isV6 {
			network = "udp4"
		}
	}
	udpAddr, err := net.ResolveUDPAddr(network, addrStr)
	if err != nil {
		return fmt.Errorf("resolve backup listen addr %q: %w", addrStr, err)
	}
	conn, err := net.ListenUDP(network, udpAddr)
	if err != nil {
		return fmt.Errorf("listen backup udp %q: %w", addrStr, err)
	}
	bm.conn = conn
	if bound, ok := conn.LocalAddr().(*net.UDPAddr); ok {
		bm.localPort = bound.Port
	}
	bm.pruneSelfMembersLocked()
	return nil
}

// Start launches the UDP receiver, keep-alive election loop, and optional DNS
// refresh worker. Implements node.Lifecycle.
func (bm *BackupManager) Start() error {
	bm.mu.Lock()
	if bm.stopped {
		bm.mu.Unlock()
		return ErrBackupManagerStopped
	}
	if bm.started {
		bm.mu.Unlock()
		return nil
	}
	if !bm.isConfiguredLocked() {
		bm.status = BackupStatusMaster
		bm.started = true
		bm.mu.Unlock()
		return nil
	}
	if err := bm.bindLocked(); err != nil {
		bm.mu.Unlock()
		return err
	}
	bm.lastKeepAliveMs = bm.nowMs()
	quit := make(chan struct{})
	stopCtx, stopCancel := context.WithCancel(context.Background())
	bm.quit = quit
	bm.stopCtx = stopCtx
	bm.stopCancel = stopCancel
	bm.started = true
	bm.dispatchRunning = true
	bm.statusMu.Lock()
	bm.statusQueue = nil
	bm.statusHead = 0
	bm.statusClosed = false
	bm.statusMu.Unlock()

	hasDomains := false
	for _, m := range bm.members {
		if m.isDomain {
			hasDomains = true
			break
		}
	}
	memberCount := len(bm.members)
	localAddr := bm.conn.LocalAddr().String()

	// Register all goroutines with WaitGroups BEFORE releasing bm.mu so a
	// concurrent Stop() cannot observe wg==0 and return ahead of workers.
	workers := 2
	if hasDomains {
		workers++
	}
	bm.workersWG.Add(workers)
	bm.dispatchWG.Add(1)
	if bm.requireLiveBlock {
		bm.waitingLiveBlock = true
		bm.setStatusLocked(BackupStatusSlave)
	} else {
		bm.waitingLiveBlock = false
		bm.setStatusLocked(BackupStatusInit)
	}
	bm.mu.Unlock()

	log.Info("Backup manager started",
		"listen", localAddr,
		"localIP", bm.localIP,
		"priority", bm.priority,
		"members", memberCount,
		"keepAliveMs", bm.keepAliveInterval.Milliseconds(),
		"authenticated", len(bm.authKey) > 0)
	if len(bm.authKey) == 0 && isWildcardUDPAddr(bm.listenAddr) {
		log.Warn("Backup manager listening on wildcard UDP without --backup.auth-key; ensure the backup port is firewalled to trusted SR peers only or configure --backup.auth-key and --backup.listen-addr",
			"listen", localAddr)
	}

	go bm.statusDispatchLoop()
	go bm.readLoop(quit)
	go bm.keepAliveLoop(quit)
	if hasDomains {
		go bm.dnsRefreshLoop(quit, stopCtx)
	}
	return nil
}

// RequestStop initiates asynchronous shutdown without blocking on background
// workers or in-flight status callbacks. Safe to call from inside a
// SetStatusChangeHook callback. External callers that need to wait for full
// shutdown should call Stop().
func (bm *BackupManager) RequestStop() {
	if bm == nil {
		return
	}
	bm.initiateStop()
}

func (bm *BackupManager) initiateStop() <-chan struct{} {
	bm.mu.Lock()
	done := bm.stopDone
	if bm.stopped {
		bm.mu.Unlock()
		return done
	}
	bm.stopped = true
	started := bm.started
	dispatchRunning := bm.dispatchRunning
	quit := bm.quit
	cancel := bm.stopCancel
	conn := bm.conn
	bm.conn = nil
	bm.mu.Unlock()

	if quit != nil {
		close(quit)
	}
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}

	finalize := func() {
		if started {
			bm.workersWG.Wait()
		}
		if dispatchRunning {
			bm.statusMu.Lock()
			bm.statusClosed = true
			bm.statusCond.Broadcast()
			bm.statusMu.Unlock()
			bm.dispatchWG.Wait()
		}
		if done != nil {
			close(done)
		}
	}
	if !started && !dispatchRunning {
		finalize()
		return done
	}
	go finalize()
	return done
}

func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	// First line of runtime.Stack output is always "goroutine <id> [...".
	const prefix = "goroutine "
	if n <= len(prefix) || string(buf[:len(prefix)]) != prefix {
		return 0
	}
	var id uint64
	for i := len(prefix); i < n; i++ {
		c := buf[i]
		if c < '0' || c > '9' {
			break
		}
		id = id*10 + uint64(c-'0')
	}
	return id
}

func (bm *BackupManager) isStatusDispatchGoroutine() bool {
	if !bm.inStatusCallback.Load() {
		return false
	}
	id := bm.dispatchGoroutineID.Load()
	return id != 0 && id == currentGoroutineID()
}

// Stop shuts down the UDP socket and background goroutines. Implements node.Lifecycle.
// Concurrent external Stop calls all wait until every background worker and
// status change callback has completed. Callbacks that wish to initiate
// shutdown should prefer RequestStop(); calling Stop() directly from inside a
// status callback initiates shutdown asynchronously and returns immediately
// rather than self-deadlocking on the dispatcher goroutine.
func (bm *BackupManager) Stop() error {
	if bm == nil {
		return nil
	}
	done := bm.initiateStop()
	if bm.isStatusDispatchGoroutine() {
		return nil
	}
	if done != nil {
		<-done
	}
	return nil
}

// SetStatusChangeHook registers an optional callback invoked asynchronously on
// a dedicated serialized FIFO dispatcher goroutine whenever BackupManager
// transitions between INIT, SLAVER, and MASTER while running (between Start and
// Stop). Transitions before Start or after Stop update Status() without
// invoking the hook. Callbacks needing to trigger shutdown should call
// RequestStop() (or avoid expecting Stop() to block until the callback returns).
func (bm *BackupManager) SetStatusChangeHook(fn func(BackupStatus)) {
	if bm == nil {
		return
	}
	bm.mu.Lock()
	bm.onStatusChange = fn
	bm.mu.Unlock()
}

func (bm *BackupManager) invokeStatusCallback(ev statusChangeEvent) {
	bm.inStatusCallback.Store(true)
	defer bm.inStatusCallback.Store(false)
	ev.cb(ev.status)
}

func (bm *BackupManager) statusDispatchLoop() {
	bm.dispatchGoroutineID.Store(currentGoroutineID())
	defer bm.dispatchGoroutineID.Store(0)
	defer bm.dispatchWG.Done()
	for {
		bm.statusMu.Lock()
		for bm.statusHead == len(bm.statusQueue) && !bm.statusClosed {
			bm.statusCond.Wait()
		}
		if bm.statusHead == len(bm.statusQueue) && bm.statusClosed {
			bm.statusQueue = nil
			bm.statusHead = 0
			bm.statusMu.Unlock()
			return
		}
		ev := bm.statusQueue[bm.statusHead]
		bm.statusQueue[bm.statusHead] = statusChangeEvent{}
		bm.statusHead++
		if bm.statusHead == len(bm.statusQueue) {
			bm.statusQueue = bm.statusQueue[:0]
			bm.statusHead = 0
		} else if bm.statusHead >= 1024 && bm.statusHead*2 >= len(bm.statusQueue) {
			n := copy(bm.statusQueue, bm.statusQueue[bm.statusHead:])
			clear(bm.statusQueue[n:])
			bm.statusQueue = bm.statusQueue[:n]
			bm.statusHead = 0
		}
		bm.statusMu.Unlock()
		bm.invokeStatusCallback(ev)
	}
}

func (bm *BackupManager) setStatusLocked(next BackupStatus) {
	if bm.status == next {
		return
	}
	prev := bm.status
	bm.status = next
	cb := bm.onStatusChange
	log.Info("Backup status changed", "from", prev.String(), "to", next.String(), "priority", bm.priority)
	if cb == nil || bm.stopped || !bm.dispatchRunning {
		return
	}
	bm.statusMu.Lock()
	if !bm.statusClosed {
		bm.statusQueue = append(bm.statusQueue, statusChangeEvent{cb: cb, status: next})
		bm.statusCond.Signal()
	}
	bm.statusMu.Unlock()
}

// HandleKeepAlive processes a single decoded keep-alive message from a peer,
// implementing the exact state machine in java-tron BackupManager.handleEvent
// (lines 180-211). Returns true if the sender was a recognized member.
func (bm *BackupManager) HandleKeepAlive(peerIP string, peerPort int, flag bool, peerPriority int32) bool {
	if bm == nil {
		return false
	}
	peerIP = strings.TrimSpace(peerIP)
	bm.mu.Lock()

	if !bm.isMemberLocked(peerIP, peerPort) {
		bm.logSampledWarn(&bm.nonMemberWarnDrops, &bm.lastNonMemberNanos,
			"Ignoring backup keep-alive from non-member",
			"peerIP", peerIP, "peerPort", peerPort)
		bm.mu.Unlock()
		return false
	}

	bm.lastKeepAliveMs = bm.nowMs()

	// Use the MASTER tie-break in INIT too, so equal peers cannot
	// indefinitely refresh each other's election timer.
	peerWins := peerPriority > bm.priority || (peerPriority == bm.priority && bm.localIP < peerIP)
	if bm.status == BackupStatusInit && (flag || peerWins) {
		bm.setStatusLocked(BackupStatusSlave)
		bm.mu.Unlock()
		return true
	}

	if bm.status == BackupStatusMaster && flag && peerWins {
		bm.setStatusLocked(BackupStatusSlave)
	}
	bm.mu.Unlock()
	return true
}

// NotifyLiveBlock mirrors java-tron TronNetDelegate.java:289-293: when
// RequireLiveBlock is set, BackupManager stays in SLAVER without emitting
// keep-alives until the node is synced and receives a live block within one
// block interval (3s), preventing a lagging restarted primary from demoting a
// synced Java standby SR while still catching up.
func (bm *BackupManager) NotifyLiveBlock(blockTimestampMs int64, syncing bool) {
	if bm == nil || syncing {
		return
	}
	now := bm.nowMs()
	if now-blockTimestampMs >= int64(params.BlockProducedInterval) {
		return
	}
	bm.mu.Lock()
	if !bm.waitingLiveBlock || bm.stopped {
		bm.mu.Unlock()
		return
	}
	bm.waitingLiveBlock = false
	bm.lastKeepAliveMs = now
	bm.setStatusLocked(BackupStatusInit)
	bm.mu.Unlock()
	log.Info("Backup manager activated election after receiving live block",
		"blockTimestampMs", blockTimestampMs, "nowMs", now)
}

func (bm *BackupManager) isMemberLocked(peerIP string, peerPort int) bool {
	loopback := isLoopbackIP(peerIP)
	for _, m := range bm.members {
		matchedIP := m.ip != "" && m.ip == peerIP
		if !matchedIP {
			for _, candidate := range m.allIPs {
				if candidate == peerIP {
					matchedIP = true
					break
				}
			}
		}
		if !matchedIP {
			continue
		}
		// Match java-tron BackupManager.java:186 over NAT where UDP source
		// ports can be rewritten; enforce explicit port matching only on
		// loopback where local multi-node tests share 127.0.0.1.
		if loopback && m.explicitPort && peerPort > 0 && m.port != peerPort {
			continue
		}
		return true
	}
	return false
}

func isLoopbackIP(s string) bool {
	ip := net.ParseIP(strings.TrimSpace(s))
	return ip != nil && ip.IsLoopback()
}

// Tick executes one keep-alive evaluation cycle (mirrors BackupManager.java:145-165).
// Exported for deterministic unit testing without waiting on wall-clock timers.
func (bm *BackupManager) Tick() {
	if bm == nil {
		return
	}
	now := bm.nowMs()
	bm.mu.Lock()
	if bm.waitingLiveBlock {
		bm.mu.Unlock()
		return
	}
	if bm.status != BackupStatusMaster && now-bm.lastKeepAliveMs > bm.keepAliveTimeout {
		if bm.status == BackupStatusSlave {
			bm.setStatusLocked(BackupStatusInit)
			bm.lastKeepAliveMs = now
		} else {
			resolved := true
			for _, m := range bm.members {
				if m.ip == "" {
					resolved = false
					break
				}
			}
			if resolved {
				bm.setStatusLocked(BackupStatusMaster)
			}
		}
	}
	status := bm.status
	conn := bm.conn
	targets := make([]*net.UDPAddr, 0, len(bm.members))
	if status != BackupStatusSlave && conn != nil {
		for _, m := range bm.members {
			ip := net.ParseIP(m.ip)
			if ip == nil {
				continue
			}
			targets = append(targets, &net.UDPAddr{IP: ip, Port: m.port})
		}
	}
	bm.mu.Unlock()

	if status == BackupStatusSlave || conn == nil || len(targets) == 0 {
		return
	}
	var (
		pkt []byte
		err error
	)
	if len(bm.authKey) > 0 {
		pkt, err = EncodeAuthenticatedKeepAlive(status == BackupStatusMaster, bm.priority, bm.nowMs(), bm.authKey)
	} else {
		pkt, err = EncodeKeepAlive(status == BackupStatusMaster, bm.priority)
	}
	if err != nil {
		log.Warn("Failed to encode backup keep-alive", "err", err)
		return
	}
	for _, target := range targets {
		if _, err := conn.WriteToUDP(pkt, target); err != nil && !errors.Is(err, net.ErrClosed) {
			log.Debug("Failed to send backup keep-alive", "target", target.String(), "err", err)
		}
	}
}

func (bm *BackupManager) keepAliveLoop(quit <-chan struct{}) {
	defer bm.workersWG.Done()
	delay := time.NewTimer(bm.initialDelay)
	select {
	case <-delay.C:
	case <-quit:
		delay.Stop()
		return
	}

	bm.Tick()

	ticker := time.NewTicker(bm.keepAliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			bm.Tick()
		case <-quit:
			return
		}
	}
}

func (bm *BackupManager) readLoop(quit <-chan struct{}) {
	defer bm.workersWG.Done()
	buf := make([]byte, backupMaxPacketSize)
	for {
		bm.mu.Lock()
		conn := bm.conn
		bm.mu.Unlock()
		if conn == nil {
			return
		}
		n, sender, err := conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-quit:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			log.Debug("Backup UDP read error", "err", err)
			continue
		}
		var (
			flag     bool
			priority int32
		)
		if len(bm.authKey) > 0 {
			flag, priority, err = DecodeAuthenticatedKeepAlive(buf[:n], bm.authKey, bm.nowMs())
		} else {
			flag, priority, err = DecodeKeepAlive(buf[:n])
		}
		if err != nil {
			bm.logSampledWarn(&bm.badPacketWarnDrops, &bm.lastBadWarnNanos,
				"Malformed or unauthenticated backup UDP packet",
				"from", sender.String(), "len", n, "err", err)
			continue
		}
		bm.HandleKeepAlive(sender.IP.String(), sender.Port, flag, priority)
	}
}

func (bm *BackupManager) logSampledWarn(suppressed *atomic.Uint64, lastNanos *atomic.Int64, msg string, attrs ...any) {
	now := time.Now()
	last := lastNanos.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < backupWarnLogInterval {
		suppressed.Add(1)
		return
	}
	if !lastNanos.CompareAndSwap(last, now.UnixNano()) {
		suppressed.Add(1)
		return
	}
	if prev := suppressed.Swap(0); prev > 0 {
		attrs = append(attrs, "suppressedSinceLastReport", prev)
	}
	log.Warn(msg, attrs...)
}

func isWildcardUDPAddr(addrStr string) bool {
	s := strings.TrimSpace(addrStr)
	if s == "" {
		return true
	}
	host, _, err := net.SplitHostPort(s)
	if err != nil {
		return true
	}
	host = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(host), "["), "]")
	if host == "" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsUnspecified()
	}
	return false
}

func (bm *BackupManager) dnsRefreshLoop(quit <-chan struct{}, stopCtx context.Context) {
	defer bm.workersWG.Done()
	ticker := time.NewTicker(bm.dnsRefreshPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			bm.refreshMemberIPs(stopCtx)
		case <-quit:
			return
		}
	}
}

func (bm *BackupManager) refreshMemberIPs(ctx context.Context) {
	bm.mu.Lock()
	snapshot := append([]backupMember(nil), bm.members...)
	lookupFn := bm.lookupIPAddrFn
	timeout := bm.dnsLookupTimeout
	bm.mu.Unlock()
	if timeout <= 0 {
		timeout = defaultBackupDNSLookupTimeout
	}

	// Apply DNS changes and remove self addresses in one critical section.
	// Resolve off-lock so a slow peer cannot hold up the election.
	for i, m := range snapshot {
		if ctx.Err() != nil {
			return
		}
		if !m.isDomain {
			continue
		}
		lookupCtx, cancel := context.WithTimeout(ctx, timeout)
		newIP, allIPs, err := resolveHostAllIPsContext(lookupCtx, m.host, lookupFn)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Warn("Backup DNS refresh failed; keeping previous IP", "domain", m.host, "ip", m.ip, "err", err)
			continue
		}
		snapshot[i].ip = newIP
		snapshot[i].allIPs = allIPs
	}
	bm.mu.Lock()
	defer bm.mu.Unlock()
	for i, m := range snapshot {
		if !m.isDomain || i >= len(bm.members) || bm.members[i].raw != m.raw {
			continue
		}
		if old := bm.members[i].ip; old != m.ip {
			log.Info("Backup member IP refreshed", "domain", m.host, "oldIP", old, "newIP", m.ip)
		}
		bm.members[i].ip = m.ip
		bm.members[i].allIPs = m.allIPs
	}
	bm.pruneSelfMembersLocked()
}

func parseBackupMember(raw string, defaultPort int) (backupMember, error) {
	host := raw
	port := defaultPort
	explicitPort := false
	if h, p, err := net.SplitHostPort(raw); err == nil {
		parsedPort, perr := strconv.Atoi(p)
		if perr != nil || parsedPort <= 0 || parsedPort > 65535 {
			return backupMember{}, fmt.Errorf("invalid backup member port in %q", raw)
		}
		host = h
		port = parsedPort
		explicitPort = true
	} else {
		host = strings.Trim(raw, "[]")
	}
	if port <= 0 || port > 65535 {
		return backupMember{}, fmt.Errorf("invalid backup port %d for member %q", port, raw)
	}

	if ip := net.ParseIP(host); ip != nil {
		return backupMember{
			raw:          raw,
			host:         host,
			ip:           ip.String(),
			port:         port,
			explicitPort: explicitPort,
			isDomain:     false,
		}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultBackupDNSLookupTimeout)
	resolved, allIPs, err := resolveHostAllIPsContext(ctx, host, nil)
	cancel()
	if err != nil {
		// Mirror java-tron BackupManager.java:124-128: tolerate transient DNS
		// failures at startup and retain the domain entry so dnsRefreshLoop can
		// resolve it once DNS becomes available.
		log.Warn("Backup member DNS lookup failed at startup; will retry in background",
			"member", raw, "err", err)
		return backupMember{
			raw:          raw,
			host:         host,
			ip:           "",
			port:         port,
			explicitPort: explicitPort,
			isDomain:     true,
		}, nil
	}
	return backupMember{
		raw:          raw,
		host:         host,
		ip:           resolved,
		allIPs:       allIPs,
		port:         port,
		explicitPort: explicitPort,
		isDomain:     true,
	}, nil
}

func resolveHostIP(host string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultBackupDNSLookupTimeout)
	defer cancel()
	return resolveHostIPContext(ctx, host, nil)
}

func resolveHostIPContext(ctx context.Context, host string, lookupFn func(context.Context, string) ([]net.IPAddr, error)) (string, error) {
	primary, _, err := resolveHostAllIPsContext(ctx, host, lookupFn)
	return primary, err
}

func resolveHostAllIPsContext(ctx context.Context, host string, lookupFn func(context.Context, string) ([]net.IPAddr, error)) (string, []string, error) {
	if lookupFn == nil {
		lookupFn = net.DefaultResolver.LookupIPAddr
	}
	ips, err := lookupFn(ctx, host)
	if err != nil || len(ips) == 0 {
		return "", nil, fmt.Errorf("lookup %q: %w", host, err)
	}
	all := make([]string, 0, len(ips))
	primary := ""
	for _, ipAddr := range ips {
		if ipAddr.IP == nil {
			continue
		}
		if v4 := ipAddr.IP.To4(); v4 != nil {
			s := v4.String()
			if primary == "" {
				primary = s
			}
			all = append(all, s)
		} else {
			all = append(all, ipAddr.IP.String())
		}
	}
	if primary == "" && len(all) > 0 {
		primary = all[0]
	}
	return primary, all, nil
}

func detectLocalIP() string {
	if host, err := os.Hostname(); err == nil && host != "" {
		if ips, err := net.LookupIP(host); err == nil {
			for _, ip := range ips {
				if v4 := ip.To4(); v4 != nil && !v4.IsLoopback() {
					return v4.String()
				}
			}
		}
	}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok || ipNet.IP == nil || ipNet.IP.IsLoopback() {
				continue
			}
			if v4 := ipNet.IP.To4(); v4 != nil {
				return v4.String()
			}
		}
	}
	return "127.0.0.1"
}
