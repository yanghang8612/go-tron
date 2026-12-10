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
)

const (
	defaultMaxWSSubsPerConn = 128
	defaultMaxWSTotalSubs   = 10000
	defaultMaxWSConnections = 1024
	defaultWSWriteTimeout   = 10 * time.Second
	defaultWSPingInterval   = 30 * time.Second
	defaultWSPongWait       = 75 * time.Second
)

var wsUpgrader = websocket.Upgrader{
	CheckOrigin: func(_ *http.Request) bool { return true },
}

// wsSub is a single active eth_subscribe subscription for one WebSocket connection.
type wsSub struct {
	id        string
	kind      string     // "newHeads" or "logs"
	logFilter *LogFilter // non-nil for "logs"
	outCh     chan<- []byte
}

// SubscriptionManager tracks active WebSocket subscriptions.
type SubscriptionManager struct {
	mu             sync.Mutex
	subs           map[string]*wsSub
	activeConns    int
	logLimits      LogQueryLimits
	rateLimiter    *ratelimit.Manager
	maxReadBytes   int64
	maxSubsPerConn int
	maxTotalSubs   int
	maxConns       int
	pingInterval   time.Duration
	pongWait       time.Duration
}

func newSubscriptionManager() *SubscriptionManager {
	return newSubscriptionManagerWithLimits(DefaultLogQueryLimits())
}

func newSubscriptionManagerWithLimits(limits LogQueryLimits) *SubscriptionManager {
	return newSubscriptionManagerWithOptions(limits, nil, DefaultMaxRequestSize, 0, 0)
}

func newSubscriptionManagerWithOptions(limits LogQueryLimits, rl *ratelimit.Manager, maxReadBytes int64, pingInterval, pongWait time.Duration) *SubscriptionManager {
	if maxReadBytes <= 0 {
		maxReadBytes = DefaultMaxRequestSize
	}
	if pongWait <= 0 {
		pongWait = defaultWSPongWait
	}
	if pingInterval <= 0 {
		pingInterval = defaultWSPingInterval
	}
	if pingInterval >= pongWait {
		pingInterval = pongWait / 2
		if pingInterval <= 0 {
			pingInterval = time.Millisecond
		}
	}
	return &SubscriptionManager{
		subs:           make(map[string]*wsSub),
		logLimits:      limits.normalized(),
		rateLimiter:    rl,
		maxReadBytes:   maxReadBytes,
		maxSubsPerConn: defaultMaxWSSubsPerConn,
		maxTotalSubs:   defaultMaxWSTotalSubs,
		maxConns:       defaultMaxWSConnections,
		pingInterval:   pingInterval,
		pongWait:       pongWait,
	}
}

func (sm *SubscriptionManager) eventDemand() (block, logs bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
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

// notify is called by FilterManager.fanOut (after releasing fm.mu) for each new block.
// It copies the relevant sub set under sm.mu, then sends to per-connection channels
// without holding any lock.
func (sm *SubscriptionManager) notify(block *types.Block, logs []*RPCLog, removed bool) {
	type work struct {
		sub    *wsSub
		frames [][]byte
	}

	sm.mu.Lock()
	pending := make([]work, 0, len(sm.subs))
	for _, sub := range sm.subs {
		switch sub.kind {
		case "newHeads":
			if removed {
				continue
			}
			frame := marshalPush(sub.id, blockToRPC(block, false))
			pending = append(pending, work{sub: sub, frames: [][]byte{frame}})
		case "logs":
			var frames [][]byte
			for _, l := range logs {
				if matchesLogFilter(l, sub.logFilter) {
					frames = append(frames, marshalPush(sub.id, l))
				}
			}
			if len(frames) > 0 {
				pending = append(pending, work{sub: sub, frames: frames})
			}
		}
	}
	sm.mu.Unlock()

	for _, p := range pending {
		for _, frame := range p.frames {
			select {
			case p.sub.outCh <- frame:
			default: // slow subscriber — drop
			}
		}
	}
}

// ServeWS upgrades the HTTP connection to WebSocket and runs the subscription loop.
func (sm *SubscriptionManager) ServeWS(w http.ResponseWriter, r *http.Request) {
	var clientIP string
	if sm.rateLimiter.Enabled() {
		clientIP = sm.rateLimiter.ClientIP(r)
		release, _, ok := sm.rateLimiter.AcquireJSONRPC(r.Context(), clientIP)
		if !ok {
			ratelimit.WriteHTTPRateLimitError(w)
			return
		}
		// Release immediately after handshake so idle long-lived WebSocket
		// connections never starve GlobalPreemptibleAdapter concurrency slots.
		if release != nil {
			release()
		}
	}

	sm.mu.Lock()
	if sm.maxConns > 0 && sm.activeConns >= sm.maxConns {
		sm.mu.Unlock()
		http.Error(w, ratelimit.RateLimitErrorMessage, http.StatusTooManyRequests)
		return
	}
	sm.activeConns++
	sm.mu.Unlock()

	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		sm.mu.Lock()
		sm.activeConns--
		sm.mu.Unlock()
		return
	}
	defer func() {
		_ = conn.Close()
		sm.mu.Lock()
		sm.activeConns--
		sm.mu.Unlock()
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
		close(quit)
		wg.Wait()
		sm.mu.Lock()
		for id := range connSubIDs {
			delete(sm.subs, id)
		}
		sm.mu.Unlock()
	}()

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		if sm.rateLimiter.Enabled() {
			msgRelease, _, ok := sm.rateLimiter.AcquireJSONRPC(context.Background(), clientIP)
			if !ok {
				var reqMeta struct {
					ID json.RawMessage `json:"id"`
				}
				_ = json.Unmarshal(msg, &reqMeta)
				sendWS(outCh, errResp(reqMeta.ID, codeRateLimited, ratelimit.RateLimitErrorMessage))
				continue
			}
			if msgRelease != nil {
				msgRelease()
			}
		}
		var req rpcRequest
		if err := json.Unmarshal(msg, &req); err != nil {
			sendWS(outCh, errResp(nil, codeParseError, "parse error"))
			continue
		}
		switch req.Method {
		case "eth_subscribe":
			if sm.maxSubsPerConn > 0 && len(connSubIDs) >= sm.maxSubsPerConn {
				sendWS(outCh, errResp(req.ID, codeRateLimited, "too many subscriptions for connection"))
				continue
			}
			id, err := sm.handleSubscribe(req, outCh)
			if err != nil {
				sendWS(outCh, errResp(req.ID, codeInvalidParams, err.Error()))
				continue
			}
			connSubIDs[id] = struct{}{}
			sendWS(outCh, rpcResponse{JSONRPC: "2.0", Result: id, ID: req.ID})
		case "eth_unsubscribe":
			var p []string
			if err := json.Unmarshal(req.Params, &p); err != nil || len(p) == 0 {
				sendWS(outCh, errResp(req.ID, codeInvalidParams, "invalid params"))
				continue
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
	default:
		return "", fmt.Errorf("unsupported subscription type %q", kind)
	}

	sm.mu.Lock()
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
	defer sm.mu.Unlock()
	_, ok := sm.subs[id]
	if ok {
		delete(sm.subs, id)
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

// marshalPush builds an eth_subscription push frame.
func marshalPush(subID string, result interface{}) []byte {
	data, _ := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0",
		"method":  "eth_subscription",
		"params": map[string]interface{}{
			"subscription": subID,
			"result":       result,
		},
	})
	return data
}
