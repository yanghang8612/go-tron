package jsonrpc

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/rpc"
)

const (
	defaultMaxWSSubsPerConn = 128
	defaultMaxWSTotalSubs   = 10000
	defaultMaxWSConnections = 1024
	defaultWSWriteTimeout   = 10 * time.Second
	defaultWSPingInterval   = 30 * time.Second
	defaultWSPongWait       = 75 * time.Second

	// DefaultMaxWSConnections is the default maximum concurrent WebSocket clients.
	DefaultMaxWSConnections = defaultMaxWSConnections
	// DefaultMaxWSSubsPerConn is the default maximum subscriptions per WebSocket connection.
	DefaultMaxWSSubsPerConn = defaultMaxWSSubsPerConn
	// DefaultWSPingInterval is the default WebSocket keepalive ping interval.
	DefaultWSPingInterval = defaultWSPingInterval
)

var wsUpgrader = websocket.Upgrader{
	// Safe same-origin default (empty Origin allowed for non-browser CLI/SDK
	// clients; browser cross-origin upgrades rejected unless explicitly allowed
	// via --http.corsdomain / CORSAllowedOrigins).
	CheckOrigin: nil,
}

// wsSub is a single active eth_subscribe subscription for one WebSocket connection.
type wsSub struct {
	id           string
	seq          uint64
	createdEpoch uint64
	kind         string             // "newHeads" or "logs"
	logFilter    *LogFilter         // non-nil for "logs"
	compiled     *compiledLogFilter // precompiled matcher for "logs"
	outCh        chan<- []byte
	overflow     func()

	mu     sync.Mutex
	closed bool
}

func (s *wsSub) trySend(frame []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	select {
	case s.outCh <- frame:
		return true
	default:
		// A gap cannot be repaired in-band. Disconnect so the client can resync.
		s.closed = true
		if s.overflow != nil {
			s.overflow()
		}
		return false
	}
}

func (s *wsSub) markClosed() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

// SubscriptionManager tracks active WebSocket subscriptions and connections.
type SubscriptionManager struct {
	mu             sync.RWMutex
	overflowMu     sync.Mutex
	subs           map[string]*wsSub
	nextSubSeq     atomic.Uint64
	filterMgr      atomic.Pointer[FilterManager]
	conns          map[*websocket.Conn]struct{}
	upgrading      map[net.Conn]struct{}
	queueSize      int
	closed         bool
	ctx            context.Context
	cancel         context.CancelFunc
	activeConns    int
	connWG         sync.WaitGroup
	logLimits      LogQueryLimits
	rateLimiter    *ratelimit.Manager
	corsMatcher    *rpc.CORSOriginMatcher
	maxReadBytes   int64
	maxSubsPerConn int
	maxTotalSubs   int
	maxConns       int
	pingInterval   time.Duration
	pongWait       time.Duration
}

type subscriptionManagerOptions struct {
	LogLimits          LogQueryLimits
	RateLimiter        *ratelimit.Manager
	CORSAllowedOrigins []string
	MaxReadBytes       int64
	MaxConns           int
	MaxSubsPerConn     int
	PingInterval       time.Duration
	PongWait           time.Duration
}

func newSubscriptionManager() *SubscriptionManager {
	return newSubscriptionManagerWithLimits(DefaultLogQueryLimits())
}

func newSubscriptionManagerWithLimits(limits LogQueryLimits) *SubscriptionManager {
	return newSubscriptionManagerWithOptions(limits, nil, DefaultMaxRequestSize, 0, 0)
}

func newSubscriptionManagerWithOptions(limits LogQueryLimits, rl *ratelimit.Manager, maxReadBytes int64, pingInterval, pongWait time.Duration) *SubscriptionManager {
	return newSubscriptionManagerWithConfig(subscriptionManagerOptions{
		LogLimits:    limits,
		RateLimiter:  rl,
		MaxReadBytes: maxReadBytes,
		PingInterval: pingInterval,
		PongWait:     pongWait,
	})
}

func newSubscriptionManagerWithConfig(opts subscriptionManagerOptions) *SubscriptionManager {
	maxReadBytes := opts.MaxReadBytes
	if maxReadBytes <= 0 {
		maxReadBytes = DefaultMaxRequestSize
	}
	maxConns := opts.MaxConns
	if maxConns <= 0 {
		maxConns = defaultMaxWSConnections
	}
	maxSubsPerConn := opts.MaxSubsPerConn
	if maxSubsPerConn <= 0 {
		maxSubsPerConn = defaultMaxWSSubsPerConn
	}
	pingInterval := opts.PingInterval
	pongWait := opts.PongWait
	explicitPong := pongWait > 0
	if pingInterval <= 0 {
		pingInterval = defaultWSPingInterval
	}
	if pongWait <= 0 {
		pongWait = defaultWSPongWait
		if pingInterval >= pongWait {
			// Scale default pong timeout when operator sets a long ping interval.
			pongWait = pingInterval*2 + pingInterval/2
		}
	}
	if explicitPong && pingInterval >= pongWait {
		pingInterval = pongWait / 2
		if pingInterval <= 0 {
			pingInterval = time.Millisecond
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &SubscriptionManager{
		subs:           make(map[string]*wsSub),
		conns:          make(map[*websocket.Conn]struct{}),
		upgrading:      make(map[net.Conn]struct{}),
		queueSize:      8192,
		ctx:            ctx,
		cancel:         cancel,
		logLimits:      opts.LogLimits.normalized(),
		rateLimiter:    opts.RateLimiter,
		corsMatcher:    rpc.NewCORSOriginMatcher(opts.CORSAllowedOrigins),
		maxReadBytes:   maxReadBytes,
		maxSubsPerConn: maxSubsPerConn,
		maxTotalSubs:   defaultMaxWSTotalSubs,
		maxConns:       maxConns,
		pingInterval:   pingInterval,
		pongWait:       pongWait,
	}
}

func (sm *SubscriptionManager) lifecycleCtx() context.Context {
	if sm != nil && sm.ctx != nil {
		return sm.ctx
	}
	return context.Background()
}

// Close closes all active WebSocket connections, cancels any pending WS
// rate-limiter waits, and waits (bounded by ctx) for reader/writer goroutines
// to exit. It is safe to call multiple times.
func (sm *SubscriptionManager) Close(ctx context.Context) error {
	if sm == nil {
		return nil
	}
	sm.beginClose()
	if ctx == nil {
		sm.connWG.Wait()
		return nil
	}
	done := make(chan struct{})
	go func() {
		sm.connWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// beginClose prevents new admissions and interrupts both established sessions
// and hijacked connections still writing the HTTP 101 response.
func (sm *SubscriptionManager) beginClose() {
	sm.mu.Lock()
	sm.closed = true
	active := make([]net.Conn, 0, len(sm.conns)+len(sm.upgrading))
	for c := range sm.conns {
		active = append(active, c.UnderlyingConn())
	}
	for c := range sm.upgrading {
		active = append(active, c)
	}
	sm.mu.Unlock()
	if sm.cancel != nil {
		sm.cancel()
	}
	for _, c := range active {
		_ = c.Close()
	}
}

// net/http stops tracking connections as soon as Hijack returns, before
// Gorilla writes the handshake and returns a *websocket.Conn.
type upgradeWriter struct {
	http.ResponseWriter
	sm   *SubscriptionManager
	conn net.Conn
}

func (w *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	w.sm.mu.Lock()
	defer w.sm.mu.Unlock()
	if w.sm.closed {
		_ = c.Close()
		return nil, nil, net.ErrClosed
	}
	w.conn = c
	w.sm.upgrading[c] = struct{}{}
	return c, rw, nil
}

func (sm *SubscriptionManager) eventDemand() (block, logs bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	for _, sub := range sm.subs {
		switch sub.kind {
		case "newHeads":
			block = true
		case "logs":
			logs = true
		}
		if block && logs {
			break
		}
	}
	return block, logs
}

// closeOnUpstreamOverflow disconnects active newHeads/logs WebSocket
// subscribers created at or before maxSeq when the upstream block/log event
// stream dropped events, sparing subscribers registered after the loss was drained.
func (sm *SubscriptionManager) closeOnUpstreamOverflow(maxSeq uint64) {
	if sm == nil {
		return
	}
	sm.mu.RLock()
	subs := make([]*wsSub, 0, len(sm.subs))
	for _, sub := range sm.subs {
		if (sub.kind == "newHeads" || sub.kind == "logs") && sub.seq <= maxSeq {
			subs = append(subs, sub)
		}
	}
	sm.mu.RUnlock()
	for _, sub := range subs {
		sub.mu.Lock()
		already := sub.closed
		sub.closed = true
		overflow := sub.overflow
		sub.mu.Unlock()
		if !already && overflow != nil {
			overflow()
		}
	}
}

// notify is called by FilterManager.publish (after releasing fm.mu) for each new block.
// It snapshots matching subscribers under a brief read lock, releases sm.mu,
// then computes blockToRPC and marshals each shared block/log payload at most once.
func (sm *SubscriptionManager) notify(block *types.Block, logs []*RPCLog, removed bool) {
	sm.notifyAtEpoch(block, logs, removed, ^uint64(0))
}

func (sm *SubscriptionManager) notifyAtEpoch(block *types.Block, logs []*RPCLog, removed bool, epoch uint64) {
	var (
		headSubs []*wsSub
		logSubs  []*wsSub
	)

	sm.mu.RLock()
	if len(sm.subs) > 0 {
		for _, sub := range sm.subs {
			if sub.createdEpoch > epoch {
				continue
			}
			switch sub.kind {
			case "newHeads":
				if !removed && block != nil {
					headSubs = append(headSubs, sub)
				}
			case "logs":
				if len(logs) > 0 {
					logSubs = append(logSubs, sub)
				}
			}
		}
	}
	sm.mu.RUnlock()

	if len(headSubs) > 0 {
		if blockJSON, err := json.Marshal(blockToRPC(block, false)); err == nil {
			for _, sub := range headSubs {
				frame := buildSubscriptionPushFrame(sub.id, blockJSON)
				sub.trySend(frame)
			}
		}
	}

	if len(logSubs) > 0 {
		var encodedLogs [][]byte
		for _, sub := range logSubs {
			if sub.compiled != nil {
				if !sub.compiled.matchesBlock(block) {
					continue
				}
			} else if sub.logFilter != nil {
				if !matchesLogFilterBlock(block, sub.logFilter) {
					continue
				}
			}
			for i, l := range logs {
				var matched bool
				if sub.compiled != nil {
					matched = sub.compiled.matchesLog(l)
				} else {
					matched = matchesLogFilter(l, sub.logFilter)
				}
				if !matched {
					continue
				}
				if encodedLogs == nil {
					encodedLogs = make([][]byte, len(logs))
				}
				if encodedLogs[i] == nil {
					b, err := json.Marshal(l)
					if err != nil {
						continue
					}
					encodedLogs[i] = b
				}
				frame := buildSubscriptionPushFrame(sub.id, encodedLogs[i])
				if !sub.trySend(frame) {
					break
				}
			}
		}
	}
}

// ServeWS upgrades the HTTP connection to WebSocket and runs the subscription loop.
func (sm *SubscriptionManager) ServeWS(w http.ResponseWriter, r *http.Request) {
	wsCtx := sm.lifecycleCtx()
	if wsCtx.Err() != nil {
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	var (
		clientIP         string
		handshakeRelease func()
	)
	if sm.rateLimiter.Enabled() {
		clientIP = sm.rateLimiter.ClientIP(r)
		acqCtx, acqCancel := context.WithCancel(r.Context())
		stopCancel := context.AfterFunc(wsCtx, acqCancel)
		release, _, ok := sm.rateLimiter.AcquireJSONRPC(acqCtx, clientIP)
		stopCancel()
		acqCancel()
		if !ok {
			if wsCtx.Err() != nil {
				http.Error(w, "server shutting down", http.StatusServiceUnavailable)
				return
			}
			ratelimit.WriteHTTPRateLimitError(w)
			return
		}
		handshakeRelease = release
	}
	releaseHandshake := func() {
		if handshakeRelease != nil {
			fn := handshakeRelease
			handshakeRelease = nil
			fn()
		}
	}
	defer releaseHandshake()

	sm.mu.Lock()
	if sm.closed {
		sm.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	if sm.maxConns > 0 && sm.activeConns >= sm.maxConns {
		sm.mu.Unlock()
		http.Error(w, ratelimit.RateLimitErrorMessage, http.StatusTooManyRequests)
		return
	}
	sm.activeConns++
	sm.connWG.Add(1)
	sm.mu.Unlock()

	upgrader := wsUpgrader
	if sm.corsMatcher.Enabled() {
		upgrader = websocket.Upgrader{
			CheckOrigin: func(req *http.Request) bool {
				origin := req.Header.Get("Origin")
				if origin == "" {
					return true
				}
				_, ok := sm.corsMatcher.Allows(origin)
				return ok
			},
		}
	}
	uw := &upgradeWriter{ResponseWriter: w, sm: sm}
	conn, err := upgrader.Upgrade(uw, r, nil)
	// Release handshake concurrency permit right after Upgrade completes so
	// active handshakes are bounded without starving slots during idle WS lifetime.
	releaseHandshake()
	sm.mu.Lock()
	delete(sm.upgrading, uw.conn)
	if err != nil {
		sm.activeConns--
		sm.mu.Unlock()
		sm.connWG.Done()
		return
	}

	if sm.closed {
		sm.activeConns--
		sm.mu.Unlock()
		_ = conn.Close()
		sm.connWG.Done()
		return
	}
	if sm.conns == nil {
		sm.conns = make(map[*websocket.Conn]struct{})
	}
	sm.conns[conn] = struct{}{}
	sm.mu.Unlock()

	defer func() {
		_ = conn.Close()
		sm.mu.Lock()
		delete(sm.conns, conn)
		sm.activeConns--
		sm.mu.Unlock()
		sm.connWG.Done()
	}()
	if sm.maxReadBytes > 0 {
		conn.SetReadLimit(sm.maxReadBytes)
	}
	pongWait := sm.pongWait
	if pongWait <= 0 {
		pongWait = defaultWSPongWait
	}
	pingInterval := sm.pingInterval
	if pingInterval <= 0 {
		pingInterval = defaultWSPingInterval
	}
	if pingInterval >= pongWait {
		pingInterval = pongWait / 2
		if pingInterval <= 0 {
			pingInterval = time.Millisecond
		}
	}
	writeTimeout := defaultWSWriteTimeout
	if writeTimeout > pongWait {
		writeTimeout = pongWait
	}
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	outCh := make(chan []byte, sm.queueSize)
	ctrlCh := make(chan []byte)
	writerDone := make(chan struct{})
	var msgRelease func()
	releaseMessage := func() {
		if msgRelease != nil {
			msgRelease()
			msgRelease = nil
		}
	}
	reply := func(resp rpcResponse) {
		// Never hold a concurrency permit while waiting for socket backpressure.
		releaseMessage()
		data, _ := json.Marshal(resp)
		select {
		case ctrlCh <- data:
		case <-writerDone:
		case <-wsCtx.Done():
		}
	}
	closeConn := func() { _ = conn.Close() }
	quit := make(chan struct{})
	go func() {
		defer close(writerDone)
		writerLoop(conn, ctrlCh, outCh, quit, pingInterval, writeTimeout)
	}()

	connSubIDs := make(map[string]struct{})
	defer func() {
		var removedSubs []*wsSub
		sm.mu.Lock()
		for id := range connSubIDs {
			if sub, ok := sm.subs[id]; ok {
				delete(sm.subs, id)
				removedSubs = append(removedSubs, sub)
			}
		}
		sm.mu.Unlock()
		for _, sub := range removedSubs {
			sub.markClosed()
		}
		close(quit)
		closeConn()
		<-writerDone
	}()

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		var req rpcRequest
		parseErr := json.Unmarshal(msg, &req)
		if sm.rateLimiter.Enabled() {
			wsCtx := sm.lifecycleCtx()
			rel, _, ok := sm.rateLimiter.AcquireJSONRPC(wsCtx, clientIP)
			if !ok {
				if wsCtx.Err() != nil {
					return
				}
				if req.ID != nil {
					id := req.ID
					if !rpc.ValidCallID(id) && !rpc.InvalidNumericCallID(id) {
						id = nil
					}
					reply(errResp(id, codeRateLimited, ratelimit.RateLimitErrorMessage))
				}
				continue
			}
			msgRelease = rel
		}
		func() {
			defer releaseMessage()
			if parseErr != nil {
				if !json.Valid(msg) {
					reply(errResp(nil, codeParseError, "parse error"))
				} else {
					reply(errResp(nil, codeInvalidRequest, "Invalid Request"))
				}
				return
			}
			switch {
			case req.JSONRPC != "2.0":
				id := req.ID
				if !rpc.ValidCallID(id) && !rpc.InvalidNumericCallID(id) {
					id = nil
				}
				reply(errResp(id, codeInvalidRequest, `Invalid Request: jsonrpc must be "2.0"`))
				return
			case rpc.InvalidNumericCallID(req.ID):
				reply(errResp(req.ID, codeInvalidRequest, "Invalid Request: numeric id must be an integer literal within the signed 64-bit range"))
				return
			case req.Method == "" || (req.ID != nil && !rpc.ValidCallID(req.ID)):
				reply(errResp(nil, codeInvalidRequest, "Invalid Request"))
				return
			case req.ID == nil:
				// Notifications must not create an unreachable subscription.
				return
			}
			switch req.Method {
			case "eth_subscribe":
				if sm.maxSubsPerConn > 0 && len(connSubIDs) >= sm.maxSubsPerConn {
					reply(errResp(req.ID, codeRateLimited, "too many subscriptions for connection"))
					return
				}
				id, err := sm.handleSubscribe(req, outCh, closeConn)
				if err != nil {
					reply(errResp(req.ID, codeInvalidParams, err.Error()))
					return
				}
				connSubIDs[id] = struct{}{}
				reply(rpcResponse{JSONRPC: "2.0", Result: id, ID: req.ID})
			case "eth_unsubscribe":
				var p []string
				if err := json.Unmarshal(req.Params, &p); err != nil || len(p) == 0 {
					reply(errResp(req.ID, codeInvalidParams, "invalid params"))
					return
				}
				removed := false
				if _, owned := connSubIDs[p[0]]; owned {
					delete(connSubIDs, p[0])
					removed = sm.removeByID(p[0])
				}
				reply(rpcResponse{JSONRPC: "2.0", Result: removed, ID: req.ID})
			default:
				reply(errResp(req.ID, codeMethodNotFound, "method not found"))
			}
		}()
	}
}

func (sm *SubscriptionManager) handleSubscribe(req rpcRequest, outCh chan<- []byte, overflow func()) (string, error) {
	var p []json.RawMessage
	if err := json.Unmarshal(req.Params, &p); err != nil || len(p) == 0 {
		return "", fmt.Errorf("invalid params")
	}
	var kind string
	if err := json.Unmarshal(p[0], &kind); err != nil {
		return "", fmt.Errorf("invalid subscription type")
	}

	id, err := generateFilterID()
	if err != nil {
		return "", err
	}

	sub := &wsSub{id: id, kind: kind, outCh: outCh, overflow: overflow}
	switch kind {
	case "newHeads":
		// no extra params
	case "logs":
		lf := LogFilter{}
		if len(p) > 1 {
			lf, err = parseLogFilterObjectWithLimits(p[1], sm.logLimits.normalized())
			if err != nil {
				return "", err
			}
		}
		sub.logFilter = &lf
		sub.compiled = compileLogFilter(&lf)
	default:
		return "", fmt.Errorf("unsupported subscription type %q", kind)
	}

	var (
		subSeq   uint64
		subEpoch uint64
	)
	for {
		if fm := sm.filterMgr.Load(); fm != nil {
			fm.syncUpstreamOverflow()
		}
		sm.overflowMu.Lock()
		fm := sm.filterMgr.Load()
		if fm != nil && fm.eventOverflow != nil && fm.eventOverflow.Load() {
			sm.overflowMu.Unlock()
			continue
		}
		subSeq = sm.nextSubSeq.Add(1)
		if fm != nil {
			subEpoch = fm.dropEpoch.Load()
		}
		sm.overflowMu.Unlock()
		break
	}

	sm.mu.Lock()
	if sm.closed {
		sm.mu.Unlock()
		return "", fmt.Errorf("server shutting down")
	}
	if sm.maxTotalSubs > 0 && len(sm.subs) >= sm.maxTotalSubs {
		sm.mu.Unlock()
		return "", fmt.Errorf("subscription limit reached")
	}
	sub.seq = subSeq
	sub.createdEpoch = subEpoch
	sm.subs[id] = sub
	sm.mu.Unlock()
	return id, nil
}

func (sm *SubscriptionManager) removeByID(id string) bool {
	sm.mu.Lock()
	sub, ok := sm.subs[id]
	if ok {
		delete(sm.subs, id)
	}
	sm.mu.Unlock()
	if ok && sub != nil {
		// Synchronize with any concurrent notify() holding a snapshot of sub so
		// no notification can be enqueued to outCh after unsubscribe returns.
		sub.markClosed()
	}
	return ok
}

// writerLoop is the single writer goroutine for a WebSocket connection.
// It also drives periodic Ping frames so half-open idle connections are reaped.
func writerLoop(conn *websocket.Conn, ctrl, pushes <-chan []byte, quit <-chan struct{}, pingInterval, writeTimeout time.Duration) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	defer conn.Close()
	for {
		var data []byte
		kind := websocket.TextMessage
		// Prioritize waiting control replies even during a sustained log burst.
		select {
		case <-quit:
			return
		case data = <-ctrl:
		default:
			select {
			case <-quit:
				return
			case data = <-ctrl:
			case data = <-pushes:
			case <-ticker.C:
				kind = websocket.PingMessage
			}
		}
		_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		if err := conn.WriteMessage(kind, data); err != nil {
			return
		}
	}
}

const (
	subPushPrefix = `{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":`
	subPushMid    = `,"result":`
	subPushSuffix = `}}`
)

func isPlainJSONString(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == '"' || c == '\\' || c >= 0x80 {
			return false
		}
	}
	return true
}

// buildSubscriptionPushFrame wraps a pre-marshaled JSON payload in an
// eth_subscription notification envelope using a single buffer allocation.
func buildSubscriptionPushFrame(subID string, resultJSON []byte) []byte {
	if isPlainJSONString(subID) {
		buf := make([]byte, 0, len(subPushPrefix)+len(subID)+2+len(subPushMid)+len(resultJSON)+len(subPushSuffix))
		buf = append(buf, subPushPrefix...)
		buf = append(buf, '"')
		buf = append(buf, subID...)
		buf = append(buf, '"')
		buf = append(buf, subPushMid...)
		buf = append(buf, resultJSON...)
		buf = append(buf, subPushSuffix...)
		return buf
	}
	quotedID, _ := json.Marshal(subID)
	buf := make([]byte, 0, len(subPushPrefix)+len(quotedID)+len(subPushMid)+len(resultJSON)+len(subPushSuffix))
	buf = append(buf, subPushPrefix...)
	buf = append(buf, quotedID...)
	buf = append(buf, subPushMid...)
	buf = append(buf, resultJSON...)
	buf = append(buf, subPushSuffix...)
	return buf
}

// marshalPush builds an eth_subscription push frame.
func marshalPush(subID string, result interface{}) []byte {
	payload, _ := json.Marshal(result)
	return buildSubscriptionPushFrame(subID, payload)
}
