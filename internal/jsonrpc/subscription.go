package jsonrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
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
	id        string
	kind      string             // "newHeads" or "logs"
	logFilter *LogFilter         // non-nil for "logs"
	compiled  *compiledLogFilter // precompiled matcher for "logs"
	outCh     chan<- []byte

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
	default: // slow subscriber — drop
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
	subs           map[string]*wsSub
	conns          map[*websocket.Conn]struct{}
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
	sm.mu.Lock()
	sm.closed = true
	cancel := sm.cancel
	active := make([]*websocket.Conn, 0, len(sm.conns))
	for conn := range sm.conns {
		active = append(active, conn)
	}
	sm.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	for _, conn := range active {
		_ = conn.Close()
	}

	done := make(chan struct{})
	go func() {
		sm.connWG.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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

// notify is called by FilterManager.publish (after releasing fm.mu) for each new block.
// It snapshots matching subscribers under a brief read lock, releases sm.mu,
// then computes blockToRPC and marshals each shared block/log payload at most once.
func (sm *SubscriptionManager) notify(block *types.Block, logs []*RPCLog, removed bool) {
	var (
		headSubs []*wsSub
		logSubs  []*wsSub
	)

	sm.mu.RLock()
	if len(sm.subs) > 0 {
		for _, sub := range sm.subs {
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
				sub.trySend(frame)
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
	conn, err := upgrader.Upgrade(w, r, nil)
	// Release handshake concurrency permit right after Upgrade completes so
	// active handshakes are bounded without starving slots during idle WS lifetime.
	releaseHandshake()
	if err != nil {
		sm.mu.Lock()
		sm.activeConns--
		sm.mu.Unlock()
		sm.connWG.Done()
		return
	}

	sm.mu.Lock()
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

	outCh := make(chan []byte, 128)
	quit := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		writerLoop(conn, outCh, quit, pingInterval, writeTimeout)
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
		wg.Wait()
	}()

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		var msgRelease func()
		if sm.rateLimiter.Enabled() {
			wsCtx := sm.lifecycleCtx()
			rel, _, ok := sm.rateLimiter.AcquireJSONRPC(wsCtx, clientIP)
			if !ok {
				if wsCtx.Err() != nil {
					return
				}
				var reqMeta struct {
					ID json.RawMessage `json:"id"`
				}
				_ = json.Unmarshal(msg, &reqMeta)
				sendWS(outCh, errResp(reqMeta.ID, codeRateLimited, ratelimit.RateLimitErrorMessage))
				continue
			}
			msgRelease = rel
		}
		func() {
			if msgRelease != nil {
				defer msgRelease()
			}
			var req rpcRequest
			if err := json.Unmarshal(msg, &req); err != nil {
				sendWS(outCh, errResp(nil, codeParseError, "parse error"))
				return
			}
			switch req.Method {
			case "eth_subscribe":
				if sm.maxSubsPerConn > 0 && len(connSubIDs) >= sm.maxSubsPerConn {
					sendWS(outCh, errResp(req.ID, codeRateLimited, "too many subscriptions for connection"))
					return
				}
				id, err := sm.handleSubscribe(req, outCh)
				if err != nil {
					sendWS(outCh, errResp(req.ID, codeInvalidParams, err.Error()))
					return
				}
				connSubIDs[id] = struct{}{}
				sendWS(outCh, rpcResponse{JSONRPC: "2.0", Result: id, ID: req.ID})
			case "eth_unsubscribe":
				var p []string
				if err := json.Unmarshal(req.Params, &p); err != nil || len(p) == 0 {
					sendWS(outCh, errResp(req.ID, codeInvalidParams, "invalid params"))
					return
				}
				removed := false
				if _, owned := connSubIDs[p[0]]; owned {
					delete(connSubIDs, p[0])
					removed = sm.removeByID(p[0])
				}
				sendWS(outCh, rpcResponse{JSONRPC: "2.0", Result: removed, ID: req.ID})
			default:
				sendWS(outCh, errResp(req.ID, codeMethodNotFound, "method not found"))
			}
		}()
	}
}

func (sm *SubscriptionManager) handleSubscribe(req rpcRequest, outCh chan<- []byte) (string, error) {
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

	sub := &wsSub{id: id, kind: kind, outCh: outCh}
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

	sm.mu.Lock()
	if sm.closed {
		sm.mu.Unlock()
		return "", fmt.Errorf("server shutting down")
	}
	if sm.maxTotalSubs > 0 && len(sm.subs) >= sm.maxTotalSubs {
		sm.mu.Unlock()
		return "", fmt.Errorf("subscription limit reached")
	}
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
func writerLoop(conn *websocket.Conn, ch <-chan []byte, quit <-chan struct{}, pingInterval, writeTimeout time.Duration) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-quit:
			return
		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				_ = conn.Close()
				return
			}
		case data, ok := <-ch:
			if !ok {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				_ = conn.Close()
				return
			}
		}
	}
}

// sendWS routes a JSON-RPC response through the connection's outCh so the
// single writerLoop goroutine handles the write.
func sendWS(outCh chan<- []byte, resp rpcResponse) {
	data, _ := json.Marshal(resp)
	select {
	case outCh <- data:
	default:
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
