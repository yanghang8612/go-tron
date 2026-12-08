package jsonrpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/internal/rpc"
)

var log = gtronlog.NewModule("api/jsonrpc")

// Server runs the Ethereum-compatible JSON-RPC server. HTTP JSON-RPC requests
// are dispatched by the reflection-based internal/rpc framework over the
// Web3API/NetAPI/EthAPI services; WebSocket upgrades are handed to the TRON
// subscription manager (newHeads/logs), which the framework does not own.
type Server struct {
	httpServer *http.Server
	filters    *FilterManager
	listener   net.Listener
}

// ServerOptions configures optional JSON-RPC server behavior.
type ServerOptions struct {
	LogQueryLimits LogQueryLimits
}

// NewServer creates a JSON-RPC server on the given port with default options.
func NewServer(backend Backend, port int) *Server {
	return NewServerWithOptions(backend, port, ServerOptions{})
}

// NewServerWithOptions creates a JSON-RPC server on the given port with
// operator-configured options such as log query limits.
func NewServerWithOptions(backend Backend, port int, opts ServerOptions) *Server {
	limits := opts.LogQueryLimits.normalized()
	sm := newSubscriptionManagerWithLimits(limits)
	fm := NewFilterManagerWithLimits(backend, limits)
	fm.subMgr = sm
	fm.Start()

	rpcSrv := rpc.NewServer()
	for _, reg := range []struct {
		name string
		svc  interface{}
	}{
		{"web3", new(Web3API)},
		{"net", NewNetAPI(backend)},
		{"eth", NewEthAPIWithLimits(backend, fm, limits)},
		{"debug", NewDebugAPI(backend)},
		{"gtron", NewGtronAPI(backend)},
	} {
		// RegisterName only fails if a service exposes no eligible methods,
		// which is a static programming error for these fixed structs.
		if err := rpcSrv.RegisterName(reg.name, reg.svc); err != nil {
			panic(fmt.Sprintf("jsonrpc: register %q service: %v", reg.name, err))
		}
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			sm.ServeWS(w, r)
			return
		}
		rpcSrv.ServeHTTP(w, r)
	})

	return &Server{
		httpServer: &http.Server{
			Addr:    fmt.Sprintf(":%d", port),
			Handler: handler,
		},
		filters: fm,
	}
}

// Handler returns the HTTP handler for use in tests.
func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}

// ListenAddr returns the actual bind address after Start. It is useful for
// tests that start the server on port 0.
func (s *Server) ListenAddr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("jsonrpc listen: %w", err)
	}
	s.listener = ln
	addr := ln.Addr().String()
	log.Info("JSON-RPC listening", "addr", addr)
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("JSON-RPC serve failed", "addr", addr, "err", err)
		}
	}()
	return nil
}

func (s *Server) Stop() error {
	if s.filters != nil {
		s.filters.Stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}
