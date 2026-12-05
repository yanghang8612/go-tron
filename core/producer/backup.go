package producer

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// Backup wire protocol constants matching java-tron:
//   - org.tron.common.backup.message.UdpMessageTypeEnum.BACKUP_KEEP_ALIVE = 0x05
//   - org.tron.common.backup.socket.PacketDecoder.MAXSIZE = 2048
const (
	BackupKeepAliveMsgType byte = 0x05
	backupMaxPacketSize         = 2048

	DefaultBackupPriority          int32         = 8
	DefaultBackupPort              int           = 10001
	DefaultBackupKeepAliveInterval time.Duration = 3000 * time.Millisecond
	DefaultBackupInitialDelay      time.Duration = 1000 * time.Millisecond
	DefaultBackupDNSRefreshPeriod  time.Duration = 60 * time.Second
)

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
	NowFunc           func() int64 // optional millisecond clock override for tests
}

type backupMember struct {
	raw          string
	host         string
	ip           string
	port         int
	explicitPort bool
	isDomain     bool
}

// EncodeKeepAlive encodes a java-tron wire-compatible BACKUP_KEEP_ALIVE UDP
// packet: [0x05] || proto.Marshal(Discover.BackupMessage{Flag, Priority}).
func EncodeKeepAlive(flag bool, priority int32) ([]byte, error) {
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
// the same packet length bounds as java-tron PacketDecoder (1 < len < 2048).
func DecodeKeepAlive(packet []byte) (flag bool, priority int32, err error) {
	if len(packet) <= 1 || len(packet) >= backupMaxPacketSize {
		return false, 0, fmt.Errorf("invalid backup packet length %d", len(packet))
	}
	if packet[0] != BackupKeepAliveMsgType {
		return false, 0, fmt.Errorf("unexpected backup message type 0x%02x", packet[0])
	}
	var msg corepb.BackupMessage
	if err := proto.Unmarshal(packet[1:], &msg); err != nil {
		return false, 0, fmt.Errorf("unmarshal BackupMessage: %w", err)
	}
	return msg.GetFlag(), msg.GetPriority(), nil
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
	nowMsFn           func() int64

	mu              sync.Mutex
	members         []backupMember
	status          BackupStatus
	onStatusChange  func(BackupStatus)
	lastKeepAliveMs int64
	conn            *net.UDPConn
	localPort       int
	started         bool
	stopped         bool
	quit            chan struct{}
	wg              sync.WaitGroup
}

// NewBackupManager validates cfg and constructs a BackupManager.
func NewBackupManager(cfg BackupConfig) (*BackupManager, error) {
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

	bm := &BackupManager{
		port:              port,
		priority:          cfg.Priority,
		keepAliveInterval: interval,
		keepAliveTimeout:  interval.Milliseconds() * 6,
		initialDelay:      initialDelay,
		dnsRefreshPeriod:  dnsRefresh,
		listenAddr:        strings.TrimSpace(cfg.ListenAddr),
		localIP:           localIP,
		nowMsFn:           cfg.NowFunc,
		status:            BackupStatusMaster,
	}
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
func (bm *BackupManager) AddMember(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	bm.mu.Lock()
	defer bm.mu.Unlock()

	member, err := parseBackupMember(raw, bm.port)
	if err != nil {
		return err
	}
	// Skip self-entries matching java-tron BackupManager.init (lines 130-132),
	// while still permitting distinct explicit ports on loopback for local tests.
	if member.ip == bm.localIP && (!member.explicitPort || (bm.localPort > 0 && member.port == bm.localPort)) {
		return nil
	}
	for _, existing := range bm.members {
		if existing.ip == member.ip && existing.port == member.port && existing.explicitPort == member.explicitPort {
			return nil
		}
	}
	bm.members = append(bm.members, member)
	if !bm.started && bm.isConfiguredLocked() {
		bm.status = BackupStatusInit
	}
	return nil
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
	if bm.conn != nil {
		return nil
	}
	addrStr := bm.listenAddr
	if addrStr == "" {
		addrStr = fmt.Sprintf(":%d", bm.port)
	}
	udpAddr, err := net.ResolveUDPAddr("udp", addrStr)
	if err != nil {
		return fmt.Errorf("resolve backup listen addr %q: %w", addrStr, err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("listen backup udp %q: %w", addrStr, err)
	}
	bm.conn = conn
	if bound, ok := conn.LocalAddr().(*net.UDPAddr); ok {
		bm.localPort = bound.Port
	}
	return nil
}

// Start launches the UDP receiver, keep-alive election loop, and optional DNS
// refresh worker. Implements node.Lifecycle.
func (bm *BackupManager) Start() error {
	bm.mu.Lock()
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
	bm.setStatusLocked(BackupStatusInit)
	bm.lastKeepAliveMs = bm.nowMs()
	bm.quit = make(chan struct{})
	bm.started = true
	bm.stopped = false
	hasDomains := false
	for _, m := range bm.members {
		if m.isDomain {
			hasDomains = true
			break
		}
	}
	memberCount := len(bm.members)
	localAddr := bm.conn.LocalAddr().String()
	bm.mu.Unlock()

	log.Info("Backup manager started",
		"listen", localAddr,
		"localIP", bm.localIP,
		"priority", bm.priority,
		"members", memberCount,
		"keepAliveMs", bm.keepAliveInterval.Milliseconds())

	bm.wg.Add(2)
	go bm.readLoop()
	go bm.keepAliveLoop()
	if hasDomains {
		bm.wg.Add(1)
		go bm.dnsRefreshLoop()
	}
	return nil
}

// Stop shuts down the UDP socket and background goroutines. Implements node.Lifecycle.
func (bm *BackupManager) Stop() error {
	bm.mu.Lock()
	if bm.stopped {
		bm.mu.Unlock()
		return nil
	}
	bm.stopped = true
	quit := bm.quit
	conn := bm.conn
	bm.mu.Unlock()

	if quit != nil {
		close(quit)
	}
	if conn != nil {
		_ = conn.Close()
	}
	bm.wg.Wait()
	return nil
}

// SetStatusChangeHook registers an optional callback invoked asynchronously
// whenever the BackupManager transitions between INIT, SLAVER, and MASTER.
func (bm *BackupManager) SetStatusChangeHook(fn func(BackupStatus)) {
	if bm == nil {
		return
	}
	bm.mu.Lock()
	bm.onStatusChange = fn
	bm.mu.Unlock()
}

func (bm *BackupManager) setStatusLocked(next BackupStatus) {
	if bm.status == next {
		return
	}
	prev := bm.status
	bm.status = next
	cb := bm.onStatusChange
	log.Info("Backup status changed", "from", prev.String(), "to", next.String(), "priority", bm.priority)
	if cb != nil {
		go cb(next)
	}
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
	defer bm.mu.Unlock()

	if !bm.isMemberLocked(peerIP, peerPort) {
		log.Warn("Ignoring backup keep-alive from non-member", "peerIP", peerIP, "peerPort", peerPort)
		return false
	}

	bm.lastKeepAliveMs = bm.nowMs()

	if bm.status == BackupStatusInit && (flag || peerPriority > bm.priority) {
		bm.setStatusLocked(BackupStatusSlave)
		return true
	}

	if bm.status == BackupStatusMaster && flag {
		if peerPriority > bm.priority {
			bm.setStatusLocked(BackupStatusSlave)
		} else if peerPriority == bm.priority && bm.localIP < peerIP {
			bm.setStatusLocked(BackupStatusSlave)
		}
	}
	return true
}

func (bm *BackupManager) isMemberLocked(peerIP string, peerPort int) bool {
	for _, m := range bm.members {
		if m.ip != peerIP {
			continue
		}
		if m.explicitPort && peerPort > 0 && m.port != peerPort {
			continue
		}
		return true
	}
	return false
}

// Tick executes one keep-alive evaluation cycle (mirrors BackupManager.java:145-165).
// Exported for deterministic unit testing without waiting on wall-clock timers.
func (bm *BackupManager) Tick() {
	if bm == nil {
		return
	}
	now := bm.nowMs()
	bm.mu.Lock()
	if bm.status != BackupStatusMaster && now-bm.lastKeepAliveMs > bm.keepAliveTimeout {
		if bm.status == BackupStatusSlave {
			bm.setStatusLocked(BackupStatusInit)
			bm.lastKeepAliveMs = now
		} else {
			bm.setStatusLocked(BackupStatusMaster)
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
	pkt, err := EncodeKeepAlive(status == BackupStatusMaster, bm.priority)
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

func (bm *BackupManager) keepAliveLoop() {
	defer bm.wg.Done()
	delay := time.NewTimer(bm.initialDelay)
	select {
	case <-delay.C:
	case <-bm.quit:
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
		case <-bm.quit:
			return
		}
	}
}

func (bm *BackupManager) readLoop() {
	defer bm.wg.Done()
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
			case <-bm.quit:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			log.Debug("Backup UDP read error", "err", err)
			continue
		}
		flag, priority, err := DecodeKeepAlive(buf[:n])
		if err != nil {
			log.Warn("Malformed backup UDP packet", "from", sender.String(), "len", n, "err", err)
			continue
		}
		bm.HandleKeepAlive(sender.IP.String(), sender.Port, flag, priority)
	}
}

func (bm *BackupManager) dnsRefreshLoop() {
	defer bm.wg.Done()
	ticker := time.NewTicker(bm.dnsRefreshPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			bm.refreshMemberIPs()
		case <-bm.quit:
			return
		}
	}
}

func (bm *BackupManager) refreshMemberIPs() {
	bm.mu.Lock()
	snapshot := append([]backupMember(nil), bm.members...)
	bm.mu.Unlock()

	for i, m := range snapshot {
		if !m.isDomain {
			continue
		}
		newIP, err := resolveHostIP(m.host)
		if err != nil {
			log.Warn("Backup DNS refresh failed; keeping previous IP", "domain", m.host, "ip", m.ip, "err", err)
			continue
		}
		if newIP == m.ip {
			continue
		}
		bm.mu.Lock()
		if i < len(bm.members) && bm.members[i].raw == m.raw {
			log.Info("Backup member IP refreshed", "domain", m.host, "oldIP", m.ip, "newIP", newIP)
			bm.members[i].ip = newIP
		}
		bm.mu.Unlock()
	}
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

	resolved, err := resolveHostIP(host)
	if err != nil {
		return backupMember{}, fmt.Errorf("resolve backup member %q: %w", raw, err)
	}
	return backupMember{
		raw:          raw,
		host:         host,
		ip:           resolved,
		port:         port,
		explicitPort: explicitPort,
		isDomain:     true,
	}, nil
}

func resolveHostIP(host string) (string, error) {
	ips, err := net.LookupIP(host)
	if err != nil || len(ips) == 0 {
		return "", fmt.Errorf("lookup %q: %w", host, err)
	}
	for _, ip := range ips {
		if v4 := ip.To4(); v4 != nil {
			return v4.String(), nil
		}
	}
	return ips[0].String(), nil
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
