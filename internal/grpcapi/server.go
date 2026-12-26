package grpcapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/version"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	DefaultMaxConcurrentStreams = 100
	defaultMaxGRPCHeaderBytes   = 64 << 10
)

// guardedProtoCodec wraps the standard gRPC proto CodecV2 and runs java-tron
// v4.8.3 GuardedRequestMarshaller wire admission (depth <= 32, fields <= 50,000,
// no legacy group wire types) on raw incoming buffers BEFORE proto.Unmarshal.
type guardedProtoCodec struct {
	base encoding.CodecV2
}

func newGuardedProtoCodec() encoding.CodecV2 {
	return guardedProtoCodec{base: encoding.GetCodecV2("proto")}
}

func (c guardedProtoCodec) Name() string { return "proto" }

func (c guardedProtoCodec) Marshal(v any) (mem.BufferSlice, error) {
	return c.base.Marshal(v)
}

func (c guardedProtoCodec) Unmarshal(data mem.BufferSlice, v any) error {
	if pm, ok := v.(proto.Message); ok {
		raw := data.MaterializeToBuffer(mem.DefaultBufferPool())
		defer raw.Free()
		if err := tronapi.CheckProtobufMessageAdmission(raw.ReadOnlyData(), pm.ProtoReflect().Descriptor()); err != nil {
			return status.Errorf(codes.InvalidArgument, "protobuf request rejected by admission guard: %v", err)
		}
	}
	return c.base.Unmarshal(data, v)
}

var log = gtronlog.NewModule("api/grpc")

// ServerOptions configures optional gRPC server behavior.
type ServerOptions struct {
	MaxConcurrentStreams uint32
	RateLimiter          *ratelimit.Manager
}

// Server implements the gRPC Wallet service as a thin adapter over tronapi.Backend.
// Unimplemented methods return codes.Unimplemented via the embedded stub.
// Server implements node.Lifecycle: Start() binds the configured addr; Stop() is idempotent.
type Server struct {
	apipb.UnimplementedWalletServer
	backend              tronapi.Backend
	addr                 string
	grpc                 *grpc.Server
	listener             net.Listener
	maxConcurrentStreams uint32
	rateLimiter          *ratelimit.Manager
}

// NewServer creates a Server that will listen on addr when Start is called.
func NewServer(backend tronapi.Backend, addr string) *Server {
	return NewServerWithOptions(backend, addr, ServerOptions{})
}

// NewServerWithMaxConcurrentStreams bounds simultaneous HTTP/2 streams for
// each incoming connection. Zero selects the java-tron default.
func NewServerWithMaxConcurrentStreams(backend tronapi.Backend, addr string, limit uint32) *Server {
	return NewServerWithOptions(backend, addr, ServerOptions{MaxConcurrentStreams: limit})
}

// NewServerWithOptions creates a gRPC server with stream limits and optional
// shared API rate limiting.
func NewServerWithOptions(backend tronapi.Backend, addr string, opts ServerOptions) *Server {
	limit := opts.MaxConcurrentStreams
	if limit == 0 {
		limit = DefaultMaxConcurrentStreams
	}
	return &Server{
		backend:              backend,
		addr:                 addr,
		maxConcurrentStreams: limit,
		rateLimiter:          opts.RateLimiter,
	}
}

// ListenAddr returns the actual bind address after Start. Useful for port-0 tests.
func (s *Server) ListenAddr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// unaryPanicRecoveryInterceptor isolates panics in unary gRPC handlers so a
// faulty request or bug cannot crash the entire gtron process (API-01).
func unaryPanicRecoveryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("gRPC unary handler panicked", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
				resp = nil
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// streamPanicRecoveryInterceptor isolates panics in streaming gRPC handlers (API-01).
func streamPanicRecoveryInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("gRPC stream handler panicked", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(srv, ss)
	}
}

func registeredGRPCMethods(gs *grpc.Server) []string {
	if gs == nil {
		return nil
	}
	info := gs.GetServiceInfo()
	var methods []string
	for svc, svcInfo := range info {
		for _, m := range svcInfo.Methods {
			methods = append(methods, svc+"/"+m.Name)
		}
	}
	return methods
}

func parseGRPCPagination(in *apipb.PaginatedMessage) (int, int, error) {
	if in == nil {
		return 0, 0, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Offset < 0 || in.Limit < 0 {
		return 0, 0, status.Error(codes.InvalidArgument, "offset and limit must be non-negative")
	}
	maxInt := int64(math.MaxInt)
	offset := math.MaxInt
	if in.Offset < maxInt {
		offset = int(in.Offset)
	}
	limit := math.MaxInt
	if in.Limit < maxInt {
		limit = int(in.Limit)
	}
	return offset, limit, nil
}

// Start binds the listener and begins serving.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("grpc listen %s: %w", s.addr, err)
	}
	s.listener = ln
	// Populated below right after service registration and strictly before
	// s.grpc.Serve(ln) starts reading requests.
	knownMethods := make(map[string]struct{})
	unaryInterceptors := []grpc.UnaryServerInterceptor{
		unaryMetricsInterceptor(nil, knownMethods),
		unaryPanicRecoveryInterceptor(),
	}
	streamInterceptors := []grpc.StreamServerInterceptor{
		streamMetricsInterceptor(nil, knownMethods),
		streamPanicRecoveryInterceptor(),
	}
	if s.rateLimiter.Enabled() {
		unaryInterceptors = append(unaryInterceptors, s.rateLimiter.GRPCUnaryInterceptor())
		streamInterceptors = append(streamInterceptors, s.rateLimiter.GRPCStreamInterceptor())
	}
	grpcOpts := []grpc.ServerOption{
		grpc.ForceServerCodecV2(newGuardedProtoCodec()),
		grpc.MaxConcurrentStreams(s.maxConcurrentStreams),
		grpc.MaxRecvMsgSize(tronapi.DefaultMaxRequestSize),
		grpc.MaxHeaderListSize(defaultMaxGRPCHeaderBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             30 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	}
	s.grpc = grpc.NewServer(grpcOpts...)
	apipb.RegisterWalletServer(s.grpc, s)
	apipb.RegisterWalletSolidityServer(s.grpc, NewSolidityServer(s.backend))
	apipb.RegisterDatabaseServer(s.grpc, NewDatabaseServer(s.backend))
	registered := registeredGRPCMethods(s.grpc)
	for _, m := range registered {
		knownMethods[m] = struct{}{}
	}
	if s.rateLimiter.Enabled() {
		s.rateLimiter.RegisterKnownGRPCMethods(registered)
	}
	go func() {
		if err := s.grpc.Serve(ln); err != nil {
			log.Warn("gRPC server stopped", "err", err)
		}
	}()
	log.Info("gRPC listening", "addr", ln.Addr().String())
	return nil
}

// Stop gracefully shuts down the gRPC server, falling back to an immediate stop
// after 5 seconds so hung client streams cannot block node shutdown indefinitely.
func (s *Server) Stop() error {
	if s.grpc != nil {
		done := make(chan struct{})
		go func() {
			s.grpc.GracefulStop()
			close(done)
		}()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			log.Warn("gRPC graceful stop timed out; forcing immediate stop")
			s.grpc.Stop()
			<-done
		}
	}
	return nil
}

// GetNowBlock returns the current best block.
func (s *Server) GetNowBlock(_ context.Context, _ *apipb.EmptyMessage) (*corepb.Block, error) {
	block := s.backend.CurrentBlock()
	if block == nil {
		return nil, status.Error(codes.NotFound, "no current block")
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

// GetBlockByNum returns the block at the given number.
func (s *Server) GetBlockByNum(_ context.Context, in *apipb.NumberMessage) (*corepb.Block, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Num < 0 {
		return nil, status.Error(codes.InvalidArgument, "block number must be non-negative")
	}
	block, err := s.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		return nil, grpcBlockLookupError(err, "block not found")
	}
	if block == nil {
		return nil, status.Error(codes.NotFound, "block not found")
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

// GetAccount returns the account state for the address carried in in.Address.
func (s *Server) GetAccount(_ context.Context, in *corepb.Account) (*corepb.Account, error) {
	if in == nil || len(in.Address) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Address)
	acc, err := s.backend.GetAccount(addr)
	if err != nil {
		if accountLookupNotFound(err) {
			return &corepb.Account{}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if acc == nil {
		return &corepb.Account{}, nil
	}
	return tronapi.WireFormatAccount(acc.Proto()), nil
}

func (s *Server) GetAccountBalance(_ context.Context, in *contractpb.AccountBalanceRequest) (*contractpb.AccountBalanceResponse, error) {
	resp, err := s.backend.GetAccountBalanceTrace(in)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return resp, nil
}

func (s *Server) GetBlockBalanceTrace(_ context.Context, in *contractpb.BlockBalanceTrace_BlockIdentifier) (*contractpb.BlockBalanceTrace, error) {
	trace, err := s.backend.GetBlockBalanceTrace(in)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return trace, nil
}

// GetTransactionById returns the transaction with the given 32-byte hash.
func (s *Server) GetTransactionById(_ context.Context, in *apipb.BytesMessage) (*corepb.Transaction, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "transaction hash required")
	}
	txHash := common.BytesToHash(in.Value)
	tx, err := s.backend.GetTransactionByID(txHash)
	if err != nil {
		if transactionLookupNotFound(err) {
			return nil, status.Error(codes.NotFound, "transaction not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if tx == nil {
		return nil, status.Error(codes.NotFound, "transaction not found")
	}
	return types.NormalizeJavaTransactionProtoCopy(tx), nil
}

// GetChainParameters returns the current chain governance parameters.
func (s *Server) GetChainParameters(_ context.Context, _ *apipb.EmptyMessage) (*corepb.ChainParameters, error) {
	params, err := s.backend.GetChainParameters()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	cp := make([]*corepb.ChainParameters_ChainParameter, len(params))
	for i, p := range params {
		cp[i] = &corepb.ChainParameters_ChainParameter{
			Key:   p.Key,
			Value: p.Value,
		}
	}
	return &corepb.ChainParameters{ChainParameter: cp}, nil
}

// blockToExtention converts a types.Block to a BlockExtention.
func blockToExtention(block *types.Block) *apipb.BlockExtention {
	return blockToExtentionWithDetail(block, true)
}

func blockToExtentionWithDetail(block *types.Block, detail bool) *apipb.BlockExtention {
	blockHash := types.CanonicalJavaBlockHash(block)
	var txExts []*apipb.TransactionExtention
	if detail {
		// Mirror java-tron Wallet.java:4836-4840 & RpcApiService.java:254-279:
		// detail=false clears transactions; detail=true (and GetNowBlock2/GetBlockByNum2)
		// populates every TransactionExtention with a successful Result.
		txs := block.Transactions()
		txExts = make([]*apipb.TransactionExtention, len(txs))
		for i, tx := range txs {
			norm := types.NormalizeJavaTransaction(tx)
			txExts[i] = &apipb.TransactionExtention{
				Transaction: norm.Proto(),
				Txid:        types.CanonicalJavaTransactionHash(norm).Bytes(),
				Result: &apipb.Return{
					Result: true,
					Code:   apipb.Return_SUCCESS,
				},
			}
		}
	}
	return &apipb.BlockExtention{
		Transactions: txExts,
		BlockHeader:  types.NormalizeJavaBlockHeaderProto(block.Proto().BlockHeader),
		Blockid:      blockHash[:],
	}
}

// GetNowBlock2 returns the current best block as a BlockExtention.
func (s *Server) GetNowBlock2(_ context.Context, _ *apipb.EmptyMessage) (*apipb.BlockExtention, error) {
	block := s.backend.CurrentBlock()
	if block == nil {
		return nil, status.Error(codes.NotFound, "no current block")
	}
	return blockToExtention(block), nil
}

// GetBlockByNum2 returns the block at the given number as a BlockExtention.
func (s *Server) GetBlockByNum2(_ context.Context, in *apipb.NumberMessage) (*apipb.BlockExtention, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Num < 0 {
		return nil, status.Error(codes.InvalidArgument, "block number must be non-negative")
	}
	block, err := s.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		return nil, grpcBlockLookupError(err, "block not found")
	}
	if block == nil {
		return nil, status.Error(codes.NotFound, "block not found")
	}
	return blockToExtention(block), nil
}

// GetBlock returns a block extension by empty (head), signed decimal number (+N/N/Unicode digits), or 64-hex BlockID.
// Mirrors java-tron Wallet.java:4798-4840 & RpcApiService.java:2500-2513.
func (s *Server) GetBlock(_ context.Context, in *apipb.BlockReq) (*apipb.BlockExtention, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	idOrNum := in.GetIdOrNum()
	if idOrNum == "" {
		block := s.backend.CurrentBlock()
		if block == nil {
			return &apipb.BlockExtention{}, nil
		}
		return blockToExtentionWithDetail(block, in.GetDetail()), nil
	}

	if num, ok := parseJavaBlockLong(idOrNum); ok {
		if num < 0 {
			return nil, status.Error(codes.InvalidArgument, "num must be non-positive number.")
		}
		if cur := s.backend.CurrentBlock(); cur != nil && uint64(num) > cur.Number() {
			return &apipb.BlockExtention{}, nil
		}
		block, err := s.backend.GetBlockByNumber(uint64(num))
		if err != nil {
			if isPrunedHistoryError(err) {
				return nil, status.Error(codes.FailedPrecondition, err.Error())
			}
			if blockLookupNotFound(err) {
				return &apipb.BlockExtention{}, nil
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		if block == nil {
			return &apipb.BlockExtention{}, nil
		}
		return blockToExtentionWithDetail(block, in.GetDetail()), nil
	}

	hash, hashBytes, ok, err := parseGRPCBlockID(idOrNum)
	if !ok || err != nil {
		return nil, status.Error(codes.InvalidArgument, "id must be legal block hash.")
	}
	hashNum := int64(binary.BigEndian.Uint64(hashBytes[:8]))
	var headNum uint64
	if cur := s.backend.CurrentBlock(); cur != nil {
		headNum = cur.Number()
	}
	if hashNum < 0 || uint64(hashNum) > headNum {
		return nil, status.Error(codes.InvalidArgument, "id must be legal block hash.")
	}
	block, err := s.backend.GetBlockByHash(hash)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockExtention{}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if block == nil {
		return &apipb.BlockExtention{}, nil
	}
	return blockToExtentionWithDetail(block, in.GetDetail()), nil
}

// GetBlockById returns the block matching the given block ID (hash bytes).
func (s *Server) GetBlockById(_ context.Context, in *apipb.BytesMessage) (*corepb.Block, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "block id required")
	}
	hash := common.BytesToHash(in.Value)
	block, err := s.backend.GetBlockByHash(hash)
	if err != nil {
		return nil, grpcBlockLookupError(err, "block not found")
	}
	if block == nil {
		return nil, status.Error(codes.NotFound, "block not found")
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

// GetBlockByLimitNext returns all blocks in [startNum, endNum).
func (s *Server) GetBlockByLimitNext(_ context.Context, in *apipb.BlockLimit) (*apipb.BlockList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	start, end, err := validateGRPCBlockLimit(in)
	if err != nil {
		return nil, err
	}
	blocks, err := s.backend.GetBlocksByRange(start, end)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockList{}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	result := make([]*corepb.Block, len(blocks))
	for i, b := range blocks {
		result[i] = types.NormalizeJavaBlockProto(b.Proto())
	}
	return &apipb.BlockList{Block: result}, nil
}

// GetBlockByLimitNext2 returns blocks in [startNum, endNum) as BlockExtention list.
func (s *Server) GetBlockByLimitNext2(_ context.Context, in *apipb.BlockLimit) (*apipb.BlockListExtention, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	start, end, err := validateGRPCBlockLimit(in)
	if err != nil {
		return nil, err
	}
	blocks, err := s.backend.GetBlocksByRange(start, end)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockListExtention{}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	result := make([]*apipb.BlockExtention, len(blocks))
	for i, b := range blocks {
		result[i] = blockToExtention(b)
	}
	return &apipb.BlockListExtention{Block: result}, nil
}

func validateGRPCBlockLimit(in *apipb.BlockLimit) (uint64, uint64, error) {
	if in.StartNum < 0 || in.EndNum < 0 || in.EndNum <= in.StartNum || in.EndNum-in.StartNum > 100 {
		return 0, 0, status.Error(codes.InvalidArgument, "invalid block range")
	}
	return uint64(in.StartNum), uint64(in.EndNum), nil
}

// GetBlockByLatestNum returns the latest N blocks.
func (s *Server) GetBlockByLatestNum(_ context.Context, in *apipb.NumberMessage) (*apipb.BlockList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	n := in.Num
	if n <= 0 || n >= 100 {
		return &apipb.BlockList{}, nil
	}
	current := s.backend.CurrentBlock()
	if current == nil {
		return &apipb.BlockList{}, nil
	}
	end := current.Number() + 1
	start := uint64(0)
	if end > uint64(n) {
		start = end - uint64(n)
	}
	blocks, err := s.backend.GetBlocksByRange(start, end)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockList{}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	result := make([]*corepb.Block, len(blocks))
	for i, b := range blocks {
		result[i] = types.NormalizeJavaBlockProto(b.Proto())
	}
	return &apipb.BlockList{Block: result}, nil
}

// GetBlockByLatestNum2 returns the latest N blocks as BlockExtention list.
func (s *Server) GetBlockByLatestNum2(_ context.Context, in *apipb.NumberMessage) (*apipb.BlockListExtention, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	n := in.Num
	if n <= 0 || n >= 100 {
		return &apipb.BlockListExtention{}, nil
	}
	current := s.backend.CurrentBlock()
	if current == nil {
		return &apipb.BlockListExtention{}, nil
	}
	end := current.Number() + 1
	start := uint64(0)
	if end > uint64(n) {
		start = end - uint64(n)
	}
	blocks, err := s.backend.GetBlocksByRange(start, end)
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if blockLookupNotFound(err) {
			return &apipb.BlockListExtention{}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	result := make([]*apipb.BlockExtention, len(blocks))
	for i, b := range blocks {
		result[i] = blockToExtention(b)
	}
	return &apipb.BlockListExtention{Block: result}, nil
}

// GetTransactionCountByBlockNum returns the number of transactions in the block at num.
func (s *Server) GetTransactionCountByBlockNum(_ context.Context, in *apipb.NumberMessage) (*apipb.NumberMessage, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Num < 0 {
		return nil, status.Error(codes.InvalidArgument, "block number must be non-negative")
	}
	block, err := s.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		return nil, grpcBlockLookupError(err, "block not found")
	}
	if block == nil {
		return nil, status.Error(codes.NotFound, "block not found")
	}
	return &apipb.NumberMessage{Num: int64(len(block.Transactions()))}, nil
}

// GetAccountById returns the account identified by its account ID field.
// The no-index fallback returns an empty account when the ID is unknown.
func (s *Server) GetAccountById(_ context.Context, in *corepb.Account) (*corepb.Account, error) {
	if in == nil {
		return &corepb.Account{}, nil
	}
	// If address bytes are provided use them for the lookup.
	if len(in.Address) > 0 {
		addr := common.BytesToAddress(in.Address)
		acc, err := s.backend.GetAccount(addr)
		if err != nil {
			if accountLookupNotFound(err) {
				return &corepb.Account{}, nil
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		if acc == nil {
			return &corepb.Account{}, nil
		}
		return tronapi.WireFormatAccount(acc.Proto()), nil
	}
	if len(in.AccountId) > 0 {
		acc, err := s.backend.GetAccountById(in.AccountId)
		if err != nil {
			if accountLookupNotFound(err) {
				return &corepb.Account{}, nil
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		if acc == nil {
			return &corepb.Account{}, nil
		}
		return tronapi.WireFormatAccount(acc.Proto()), nil
	}
	return &corepb.Account{}, nil
}

// GetContract returns the smart contract stored at the given address.
func (s *Server) GetContract(_ context.Context, in *apipb.BytesMessage) (*contractpb.SmartContract, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Value)
	sc, err := s.backend.GetContract(addr)
	if err != nil {
		if contractLookupNotFound(err) {
			return nil, status.Error(codes.NotFound, "contract not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if sc == nil {
		return nil, status.Error(codes.NotFound, "contract not found")
	}
	return sc, nil
}

// GetContractInfo returns the smart contract along with its deployed runtime
// bytecode and dynamic-energy ContractState.
func (s *Server) GetContractInfo(_ context.Context, in *apipb.BytesMessage) (*contractpb.SmartContractDataWrapper, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Value)
	if ci, ok := s.backend.(tronapi.ContractInfoBackend); ok {
		wrapper, err := ci.GetContractInfo(addr)
		if err != nil {
			if contractLookupNotFound(err) {
				return nil, status.Error(codes.NotFound, "contract not found")
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		if wrapper == nil {
			return nil, status.Error(codes.NotFound, "contract not found")
		}
		return wrapper, nil
	}
	sc, err := s.backend.GetContract(addr)
	if err != nil {
		if contractLookupNotFound(err) {
			return nil, status.Error(codes.NotFound, "contract not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if sc == nil {
		return nil, status.Error(codes.NotFound, "contract not found")
	}
	return &contractpb.SmartContractDataWrapper{
		SmartContract: sc,
		Runtimecode:   sc.Bytecode,
	}, nil
}

// ListWitnesses returns all registered witnesses.
func (s *Server) ListWitnesses(_ context.Context, _ *apipb.EmptyMessage) (*apipb.WitnessList, error) {
	witnesses, err := s.backend.ListWitnesses()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return witnessListFromInfos(witnesses), nil
}

func (s *Server) GetPaginatedNowWitnessList(_ context.Context, in *apipb.PaginatedMessage) (*apipb.WitnessList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Offset < 0 || in.Limit < 0 {
		return nil, status.Error(codes.InvalidArgument, "offset and limit must be non-negative")
	}
	page, err := s.backend.GetPaginatedNowWitnessList(in.Offset, in.Limit)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return witnessListFromInfos(page), nil
}

func witnessListFromInfos(witnesses []*tronapi.WitnessInfo) *apipb.WitnessList {
	result := make([]*corepb.Witness, 0, len(witnesses))
	for _, w := range witnesses {
		if w != nil {
			result = append(result, w.Proto())
		}
	}
	return &apipb.WitnessList{Witnesses: result}
}

// GetNextMaintenanceTime returns the timestamp of the next maintenance window.
func (s *Server) GetNextMaintenanceTime(_ context.Context, _ *apipb.EmptyMessage) (*apipb.NumberMessage, error) {
	next, err := s.backend.NextMaintenanceTime()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.NumberMessage{Num: next}, nil
}

// ── PR-A2: Resource / Market / TRC10 / Node read RPCs ────────────────────────

// GetAccountResource returns bandwidth and energy usage for an address.
func (s *Server) GetAccountResource(_ context.Context, in *corepb.Account) (*apipb.AccountResourceMessage, error) {
	if in == nil || len(in.Address) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Address)
	res, err := s.backend.GetAccountResource(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if res == nil {
		return &apipb.AccountResourceMessage{}, nil
	}
	msg := &apipb.AccountResourceMessage{
		FreeNetUsed:          res.FreeNetUsed,
		FreeNetLimit:         res.FreeNetLimit,
		NetUsed:              res.NetUsed,
		NetLimit:             res.NetLimit,
		TotalNetLimit:        res.TotalNetLimit,
		TotalNetWeight:       res.TotalNetWeight,
		TotalTronPowerWeight: res.TotalTronPowerWeight,
		TronPowerUsed:        res.TronPowerUsed,
		TronPowerLimit:       res.TronPowerLimit,
		EnergyUsed:           res.EnergyUsed,
		EnergyLimit:          res.EnergyLimit,
		TotalEnergyLimit:     res.TotalEnergyLimit,
		TotalEnergyWeight:    res.TotalEnergyWeight,
		StorageUsed:          res.StorageUsed,
		StorageLimit:         res.StorageLimit,
	}
	if len(res.AssetNetUsed) > 0 {
		msg.AssetNetUsed = make(map[string]int64, len(res.AssetNetUsed))
		for k, v := range res.AssetNetUsed {
			msg.AssetNetUsed[k] = v
		}
	}
	if len(res.AssetNetLimit) > 0 {
		msg.AssetNetLimit = make(map[string]int64, len(res.AssetNetLimit))
		for k, v := range res.AssetNetLimit {
			msg.AssetNetLimit[k] = v
		}
	}
	return msg, nil
}

// GetDelegatedResourceV2 returns the delegation record from one address to another.
func (s *Server) GetDelegatedResource(_ context.Context, in *apipb.DelegatedResourceMessage) (*apipb.DelegatedResourceList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	from := common.BytesToAddress(in.FromAddress)
	to := common.BytesToAddress(in.ToAddress)
	infos, err := s.backend.GetDelegatedResource(from, to)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.DelegatedResourceList{
		DelegatedResource: delegatedResourcesFromInfos(in.FromAddress, in.ToAddress, infos),
	}, nil
}

func (s *Server) GetDelegatedResourceV2(_ context.Context, in *apipb.DelegatedResourceMessage) (*apipb.DelegatedResourceList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	from := common.BytesToAddress(in.FromAddress)
	to := common.BytesToAddress(in.ToAddress)
	infos, err := s.backend.GetDelegatedResourceV2(from, to)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.DelegatedResourceList{
		DelegatedResource: delegatedResourcesFromInfos(in.FromAddress, in.ToAddress, infos),
	}, nil
}

func delegatedResourcesFromInfos(from, to []byte, infos []*tronapi.DelegatedResourceInfo) []*corepb.DelegatedResource {
	if len(infos) == 0 {
		return nil
	}
	resources := make([]*corepb.DelegatedResource, len(infos))
	for i, info := range infos {
		resources[i] = &corepb.DelegatedResource{
			From:                      from,
			To:                        to,
			FrozenBalanceForBandwidth: info.FrozenBalanceForBandwidth,
			FrozenBalanceForEnergy:    info.FrozenBalanceForEnergy,
			ExpireTimeForBandwidth:    info.ExpireTimeForBandwidth,
			ExpireTimeForEnergy:       info.ExpireTimeForEnergy,
		}
	}
	return resources
}

// GetDelegatedResourceAccountIndexV2 returns the delegation index for an address.
func (s *Server) GetDelegatedResourceAccountIndex(_ context.Context, in *apipb.BytesMessage) (*corepb.DelegatedResourceAccountIndex, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	if len(in.Value) != common.AddressLength {
		return &corepb.DelegatedResourceAccountIndex{}, nil
	}
	addr := common.BytesToAddress(in.Value)
	idx, err := s.backend.GetDelegatedResourceAccountIndex(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if idx == nil {
		return &corepb.DelegatedResourceAccountIndex{Account: in.Value}, nil
	}
	return idx, nil
}

func (s *Server) GetDelegatedResourceAccountIndexV2(_ context.Context, in *apipb.BytesMessage) (*corepb.DelegatedResourceAccountIndex, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	if len(in.Value) != common.AddressLength {
		return &corepb.DelegatedResourceAccountIndex{}, nil
	}
	addr := common.BytesToAddress(in.Value)
	idx, err := s.backend.GetDelegatedResourceAccountIndexV2(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if idx == nil {
		return &corepb.DelegatedResourceAccountIndex{Account: in.Value}, nil
	}
	fromAccounts := make([][]byte, len(idx.FromAccounts))
	for i, a := range idx.FromAccounts {
		fromAccounts[i] = common.FromHex(a)
	}
	toAccounts := make([][]byte, len(idx.ToAccounts))
	for i, a := range idx.ToAccounts {
		toAccounts[i] = common.FromHex(a)
	}
	return &corepb.DelegatedResourceAccountIndex{
		Account:      in.Value,
		FromAccounts: fromAccounts,
		ToAccounts:   toAccounts,
	}, nil
}

// GetCanDelegatedMaxSize returns the maximum resource an address can still delegate.
func (s *Server) GetCanDelegatedMaxSize(_ context.Context, in *apipb.CanDelegatedMaxSizeRequestMessage) (*apipb.CanDelegatedMaxSizeResponseMessage, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "owner address required")
	}
	addr := common.BytesToAddress(in.OwnerAddress)
	resource := corepb.ResourceCode(in.Type)
	info, err := canDelegateWithPQ(s.backend, addr, resource, in.GetPqScheme())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if info == nil {
		return &apipb.CanDelegatedMaxSizeResponseMessage{}, nil
	}
	maxSize := info.CanDelegateSize
	if maxSize < 1_000_000 {
		maxSize = 0
	}
	return &apipb.CanDelegatedMaxSizeResponseMessage{MaxSize: maxSize}, nil
}

type pqCanDelegateBackend interface {
	CanDelegateResourceWithPQ(common.Address, int64, corepb.ResourceCode, corepb.PQScheme) (*tronapi.CanDelegateInfo, error)
}

func canDelegateWithPQ(backend tronapi.Backend, addr common.Address, resource corepb.ResourceCode, scheme corepb.PQScheme) (*tronapi.CanDelegateInfo, error) {
	if pqBackend, ok := backend.(pqCanDelegateBackend); ok {
		return pqBackend.CanDelegateResourceWithPQ(addr, 0, resource, scheme)
	}
	return backend.CanDelegateResource(addr, 0, resource)
}

// GetAvailableUnfreezeCount returns the number of remaining unfreeze slots.
func (s *Server) GetAvailableUnfreezeCount(_ context.Context, in *apipb.GetAvailableUnfreezeCountRequestMessage) (*apipb.GetAvailableUnfreezeCountResponseMessage, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "owner address required")
	}
	addr := common.BytesToAddress(in.OwnerAddress)
	info, err := s.backend.GetAvailableUnfreezeCount(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if info == nil {
		return &apipb.GetAvailableUnfreezeCountResponseMessage{}, nil
	}
	return &apipb.GetAvailableUnfreezeCountResponseMessage{Count: info.Count}, nil
}

// GetCanWithdrawUnfreezeAmount returns the withdrawable expired-unfreeze amount.
func (s *Server) GetCanWithdrawUnfreezeAmount(_ context.Context, in *apipb.CanWithdrawUnfreezeAmountRequestMessage) (*apipb.CanWithdrawUnfreezeAmountResponseMessage, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "owner address required")
	}
	addr := common.BytesToAddress(in.OwnerAddress)
	info, err := s.backend.GetCanWithdrawUnfreezeAmount(addr, in.Timestamp)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if info == nil {
		return &apipb.CanWithdrawUnfreezeAmountResponseMessage{}, nil
	}
	return &apipb.CanWithdrawUnfreezeAmountResponseMessage{Amount: info.Amount}, nil
}

// GetRewardInfo returns the unclaimed witness reward for the given address.
func (s *Server) GetRewardInfo(_ context.Context, in *apipb.BytesMessage) (*apipb.NumberMessage, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Value)
	info, err := s.backend.GetReward(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if info == nil {
		return &apipb.NumberMessage{Num: 0}, nil
	}
	return &apipb.NumberMessage{Num: info.Reward}, nil
}

// GetBrokerageInfo returns the brokerage rate (0–100) for the given witness address.
func (s *Server) GetBrokerageInfo(_ context.Context, in *apipb.BytesMessage) (*apipb.NumberMessage, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Value)
	rate, err := s.backend.GetBrokerageInfo(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.NumberMessage{Num: rate}, nil
}

// GetAssetIssueById returns the TRC10 token with the given numeric ID.
func (s *Server) GetAssetIssueById(_ context.Context, in *apipb.BytesMessage) (*contractpb.AssetIssueContract, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "asset id required")
	}
	// Decode numeric ID from ASCII bytes.
	var id int64
	for _, b := range in.Value {
		if b < '0' || b > '9' {
			return nil, status.Error(codes.InvalidArgument, "asset id must be numeric")
		}
		id = id*10 + int64(b-'0')
	}
	ac, err := s.backend.GetAssetIssueByID(id)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if ac == nil {
		return nil, status.Error(codes.NotFound, "asset not found")
	}
	return ac, nil
}

func (s *Server) GetAssetIssueByName(_ context.Context, in *apipb.BytesMessage) (*contractpb.AssetIssueContract, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "asset name required")
	}
	ac, err := s.backend.GetAssetIssueByName(in.Value)
	if err != nil {
		if errors.Is(err, tronapi.ErrNonUniqueAsset) {
			return nil, status.Error(codes.NotFound, "asset not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if ac == nil {
		return nil, status.Error(codes.NotFound, "asset not found")
	}
	return ac, nil
}

func (s *Server) GetAssetIssueListByName(ctx context.Context, in *apipb.BytesMessage) (*apipb.AssetIssueList, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "asset name required")
	}
	if fast, ok := s.backend.(interface {
		GetAssetIssueListByNameContext(context.Context, []byte) ([]*contractpb.AssetIssueContract, error)
	}); ok {
		matches, err := fast.GetAssetIssueListByNameContext(ctx, in.Value)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &apipb.AssetIssueList{AssetIssue: matches}, nil
	}
	all, err := s.backend.GetAssetIssueList()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	var matches []*contractpb.AssetIssueContract
	for _, asset := range all {
		if asset != nil && bytes.Equal(asset.GetName(), in.Value) {
			matches = append(matches, asset)
		}
	}
	return &apipb.AssetIssueList{AssetIssue: matches}, nil
}

// GetAssetIssueByAccount returns the TRC10 token created by the given account.
func (s *Server) GetAssetIssueByAccount(_ context.Context, in *corepb.Account) (*apipb.AssetIssueList, error) {
	if in == nil || len(in.Address) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Address)
	ac, err := s.backend.GetAssetIssueByAccount(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if ac == nil {
		return &apipb.AssetIssueList{}, nil
	}
	return &apipb.AssetIssueList{AssetIssue: []*contractpb.AssetIssueContract{ac}}, nil
}

// GetAssetIssueList returns all TRC10 tokens.
func (s *Server) GetAssetIssueList(_ context.Context, _ *apipb.EmptyMessage) (*apipb.AssetIssueList, error) {
	assets, err := s.backend.GetAssetIssueList()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.AssetIssueList{AssetIssue: assets}, nil
}

// GetMarketOrderById returns the market order with the given ID bytes.
func (s *Server) GetMarketOrderById(_ context.Context, in *apipb.BytesMessage) (*corepb.MarketOrder, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "order id required")
	}
	order, err := s.backend.GetMarketOrderByID(in.Value)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if order == nil {
		return nil, status.Error(codes.NotFound, "market order not found")
	}
	return order, nil
}

// GetMarketOrderByAccount returns all market orders for the given account.
func (s *Server) GetMarketOrderByAccount(_ context.Context, in *apipb.BytesMessage) (*corepb.MarketOrderList, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "address required")
	}
	addr := common.BytesToAddress(in.Value)
	orders, err := s.backend.GetMarketOrdersByAccount(addr)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &corepb.MarketOrderList{Orders: orders}, nil
}

// GetMarketPriceByPair returns the price list for a sell/buy token pair.
func (s *Server) GetMarketPriceByPair(_ context.Context, in *corepb.MarketOrderPair) (*corepb.MarketPriceList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	pl, err := s.backend.GetMarketPriceByPair(in.SellTokenId, in.BuyTokenId)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if pl == nil {
		return &corepb.MarketPriceList{}, nil
	}
	return pl, nil
}

// GetMarketOrderListByPair returns all active orders for a sell/buy token pair.
func (s *Server) GetMarketOrderListByPair(_ context.Context, in *corepb.MarketOrderPair) (*corepb.MarketOrderList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	orders, err := s.backend.GetMarketOrderListByPair(in.SellTokenId, in.BuyTokenId)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &corepb.MarketOrderList{Orders: orders}, nil
}

// GetMarketPairList returns all active market pairs.
func (s *Server) GetMarketPairList(_ context.Context, _ *apipb.EmptyMessage) (*corepb.MarketOrderPairList, error) {
	pairs, err := s.backend.GetMarketPairList()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if pairs == nil {
		return &corepb.MarketOrderPairList{}, nil
	}
	return pairs, nil
}

// ListNodes returns connected P2P peers as a NodeList.
func (s *Server) ListNodes(_ context.Context, _ *apipb.EmptyMessage) (*apipb.NodeList, error) {
	peers, err := s.backend.ListNodes()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	nodes := make([]*apipb.Node, len(peers))
	for i, p := range peers {
		nodes[i] = &apipb.Node{
			Address: &apipb.Address{
				Host: []byte(p.Host),
				Port: int32(p.Port),
			},
		}
	}
	return &apipb.NodeList{Nodes: nodes}, nil
}

// GetNodeInfo returns basic information about the current node.
func (s *Server) GetNodeInfo(_ context.Context, _ *apipb.EmptyMessage) (*corepb.NodeInfo, error) {
	info := s.backend.GetNodeInfo()
	codeVer := version.ClientCodeVersion()
	if info.ConfigNodeInfo != nil && info.ConfigNodeInfo.CodeVersion != "" {
		codeVer = info.ConfigNodeInfo.CodeVersion
	}
	return &corepb.NodeInfo{
		Block: fmt.Sprintf("Num:%d", info.CurrentBlock),
		ConfigNodeInfo: &corepb.NodeInfo_ConfigNodeInfo{
			CodeVersion: codeVer,
		},
	}, nil
}

// ListProposals returns all governance proposals.
func (s *Server) ListProposals(_ context.Context, _ *apipb.EmptyMessage) (*apipb.ProposalList, error) {
	proposals, err := s.backend.ListProposals()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	result := make([]*corepb.Proposal, len(proposals))
	for i, p := range proposals {
		result[i] = proposalInfoToPB(p)
	}
	return &apipb.ProposalList{Proposals: result}, nil
}

// ListExchanges returns all Bancor exchanges.
func (s *Server) ListExchanges(_ context.Context, _ *apipb.EmptyMessage) (*apipb.ExchangeList, error) {
	exchanges, err := s.backend.ListExchanges()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.ExchangeList{Exchanges: exchanges}, nil
}

func (s *Server) GetExchangeById(_ context.Context, in *apipb.BytesMessage) (*corepb.Exchange, error) {
	id, err := parseExchangeIDMessage(in)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	exchange, err := s.backend.GetExchangeByID(id)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if exchange == nil {
		return nil, status.Error(codes.NotFound, "exchange not found")
	}
	return exchange, nil
}

// GetTransactionInfoById returns the receipt and log for the given transaction hash.
func (s *Server) GetTransactionInfoById(_ context.Context, in *apipb.BytesMessage) (*corepb.TransactionInfo, error) {
	if in == nil || len(in.Value) == 0 {
		return nil, status.Error(codes.InvalidArgument, "transaction hash required")
	}
	hash := common.BytesToHash(in.Value)
	info, err := s.backend.GetTransactionInfoByID(hash)
	if err != nil {
		if transactionLookupNotFound(err) {
			return nil, status.Error(codes.NotFound, "transaction info not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if info == nil {
		return nil, status.Error(codes.NotFound, "transaction info not found")
	}
	return info, nil
}

func transactionLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "transaction not found" || msg == "transaction info not found"
}

func isPrunedHistoryError(err error) bool {
	var pruned interface{ PrunedHistory() bool }
	return errors.As(err, &pruned) && pruned.PrunedHistory()
}

func grpcBlockLookupError(err error, notFoundMsg string) error {
	if isPrunedHistoryError(err) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if blockLookupNotFound(err) {
		return status.Error(codes.NotFound, notFoundMsg)
	}
	return status.Error(codes.Internal, err.Error())
}

func blockLookupNotFound(err error) bool {
	if err == nil || isPrunedHistoryError(err) {
		return false
	}
	var nf interface{ NotFound() bool }
	return errors.As(err, &nf) && nf.NotFound()
}

func accountLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "account not found" || strings.HasPrefix(msg, "account not found at block ")
}

func contractLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	return strings.TrimSpace(err.Error()) == "contract not found"
}

func parseExchangeIDMessage(in *apipb.BytesMessage) (int64, error) {
	if in == nil || len(in.Value) == 0 {
		return 0, fmt.Errorf("exchange id required")
	}
	if exchangeIDValueLooksText(in.Value) {
		id, err := strconv.ParseInt(strings.TrimSpace(string(in.Value)), 10, 64)
		if err != nil || id <= 0 {
			return 0, fmt.Errorf("exchange id must be numeric")
		}
		return id, nil
	}
	if len(in.Value) > 8 {
		return 0, fmt.Errorf("exchange id must be numeric")
	}
	var buf [8]byte
	copy(buf[8-len(in.Value):], in.Value)
	id := int64(binary.BigEndian.Uint64(buf[:]))
	if id <= 0 {
		return 0, fmt.Errorf("exchange id must be positive")
	}
	return id, nil
}

func exchangeIDValueLooksText(value []byte) bool {
	for _, b := range value {
		if b != '\t' && b != '\n' && b != '\r' && (b < ' ' || b > '~') {
			return false
		}
	}
	return true
}

// GetTransactionInfoByBlockNum returns all transaction receipts in the given block.
func (s *Server) GetTransactionInfoByBlockNum(_ context.Context, in *apipb.NumberMessage) (*apipb.TransactionInfoList, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Num < 0 {
		return nil, status.Error(codes.InvalidArgument, "block number must be non-negative")
	}
	infos, err := s.backend.GetTransactionInfoByBlockNum(uint64(in.Num))
	if err != nil {
		if isPrunedHistoryError(err) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.TransactionInfoList{TransactionInfo: infos}, nil
}

// GetPendingSize returns the number of transactions currently in the pool.
func (s *Server) GetPendingSize(_ context.Context, _ *apipb.EmptyMessage) (*apipb.NumberMessage, error) {
	return &apipb.NumberMessage{Num: int64(s.backend.PendingTransactionCount())}, nil
}

// GetTransactionListFromPending returns all transaction IDs currently in the mempool.
func (s *Server) GetTransactionListFromPending(_ context.Context, _ *apipb.EmptyMessage) (*apipb.TransactionIdList, error) {
	if fast, ok := s.backend.(interface {
		GetPendingTransactionIDs() ([]string, error)
	}); ok {
		ids, err := fast.GetPendingTransactionIDs()
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &apipb.TransactionIdList{TxId: ids}, nil
	}
	txs, err := s.backend.GetTransactionListFromPending()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	ids := make([]string, 0, len(txs))
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		ids = append(ids, types.CanonicalJavaTransactionHash(types.NewTransactionFromPB(tx)).Hex())
	}
	return &apipb.TransactionIdList{TxId: ids}, nil
}

// TotalTransaction returns the total number of transactions ever processed.
func (s *Server) TotalTransaction(_ context.Context, _ *apipb.EmptyMessage) (*apipb.NumberMessage, error) {
	count, err := s.backend.TotalTransaction()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.NumberMessage{Num: count}, nil
}

// GetBurnTrx returns the amount of TRX burned by energy consumption.
func (s *Server) GetBurnTrx(_ context.Context, _ *apipb.EmptyMessage) (*apipb.NumberMessage, error) {
	burned, err := s.backend.GetBurnTrx()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.NumberMessage{Num: burned}, nil
}

// ── PR-B: Transaction building RPCs ──────────────────────────────────────────

// txToExtention wraps a built transaction as a TransactionExtention with its ID.
func txToExtention(tx *corepb.Transaction) *apipb.TransactionExtention {
	if tx == nil {
		return nil
	}
	normTx := types.NormalizeJavaTransactionProtoCopy(tx)
	rawBytes, _ := types.CanonicalJavaTransactionRawBytes(normTx.GetRawData())
	txid := common.Sha256(rawBytes)
	return &apipb.TransactionExtention{
		Transaction: normTx,
		Txid:        txid[:],
		Result:      &apipb.Return{Result: true},
	}
}

func txExtFromBuildResult(tx *corepb.Transaction, err error) (*apipb.TransactionExtention, error) {
	if err != nil {
		var cve *tronapi.ContractValidateError
		if errors.As(err, &cve) {
			return &apipb.TransactionExtention{
				Result: &apipb.Return{
					Result:  false,
					Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
					Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, cve),
				},
			}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return txToExtention(tx), nil
}

// CreateTransaction builds a TRX transfer transaction.
func (s *Server) CreateTransaction(_ context.Context, in *contractpb.TransferContract) (*corepb.Transaction, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	to := common.BytesToAddress(in.ToAddress)
	tx, err := s.backend.BuildTransferTransaction(owner, to, in.Amount)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return tx, nil
}

// CreateTransaction2 builds a TRX transfer transaction and returns a TransactionExtention.
func (s *Server) CreateTransaction2(_ context.Context, in *contractpb.TransferContract) (*apipb.TransactionExtention, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	to := common.BytesToAddress(in.ToAddress)
	tx, err := s.backend.BuildTransferTransaction(owner, to, in.Amount)
	return txExtFromBuildResult(tx, err)
}

func broadcastErrorCode(err error) apipb.ReturnResponseCode {
	if err == nil {
		return apipb.Return_SUCCESS
	}
	if errors.Is(err, txpool.ErrAlreadyKnown) {
		return apipb.Return_DUP_TRANSACTION_ERROR
	}
	if errors.Is(err, txpool.ErrPoolFull) {
		return apipb.Return_SERVER_BUSY
	}
	if errors.Is(err, txpool.ErrNoContract) || errors.Is(err, txpool.ErrTooManyContracts) ||
		errors.Is(err, txpool.ErrAuthsNotAllowed) || errors.Is(err, txpool.ErrExchangeRejected) {
		return apipb.Return_CONTRACT_VALIDATE_ERROR
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "duplicate signer") || strings.Contains(msg, "signature") ||
		strings.Contains(msg, "sigerror") || strings.Contains(msg, "permission") ||
		strings.Contains(msg, "weight") || strings.Contains(msg, "recover signer") ||
		strings.Contains(msg, "multi-sig"):
		return apipb.Return_SIGERROR
	case strings.Contains(msg, "tapos") ||
		strings.Contains(msg, "ref_block_bytes/ref_block_hash") ||
		strings.Contains(msg, "references unknown recent block") ||
		strings.Contains(msg, "ref_block_hash diverges"):
		return apipb.Return_TAPOS_ERROR
	case strings.Contains(msg, "already in pool") || strings.Contains(msg, "already exists") ||
		strings.Contains(msg, "dup transaction") || strings.Contains(msg, "duplicate transaction") ||
		strings.Contains(msg, "duplicate tx"):
		return apipb.Return_DUP_TRANSACTION_ERROR
	case strings.Contains(msg, "expir"):
		return apipb.Return_TRANSACTION_EXPIRATION_ERROR
	case strings.Contains(msg, "too big") || strings.Contains(msg, "size exceed") || strings.Contains(msg, "max transaction size"):
		return apipb.Return_TOO_BIG_TRANSACTION_ERROR
	case strings.Contains(msg, "bandwidth") || strings.Contains(msg, "net insufficient") || strings.Contains(msg, "resource insufficient"):
		return apipb.Return_BANDWITH_ERROR
	case strings.Contains(msg, "pool is full") || strings.Contains(msg, "server busy") || strings.Contains(msg, "too many pending"):
		return apipb.Return_SERVER_BUSY
	case strings.Contains(msg, "validate") || strings.Contains(msg, "contract") ||
		strings.Contains(msg, "invalid") || strings.Contains(msg, "not exist") || strings.Contains(msg, "insufficient"):
		return apipb.Return_CONTRACT_VALIDATE_ERROR
	default:
		return apipb.Return_OTHER_ERROR
	}
}

// BroadcastTransaction submits a signed transaction to the network.
func (s *Server) BroadcastTransaction(_ context.Context, in *corepb.Transaction) (*apipb.Return, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "transaction required")
	}
	tx := types.NormalizeJavaTransaction(types.NewTransactionFromPB(in))
	if err := s.backend.ValidateTransaction(tx); err != nil {
		return &apipb.Return{
			Result:  false,
			Code:    broadcastErrorCode(err),
			Message: []byte(err.Error()),
		}, nil
	}
	if err := s.backend.BroadcastTransaction(tx); err != nil {
		return &apipb.Return{
			Result:  false,
			Code:    broadcastErrorCode(err),
			Message: []byte(err.Error()),
		}, nil
	}
	return &apipb.Return{Result: true, Code: apipb.Return_SUCCESS}, nil
}

// VoteWitnessAccount2 builds a vote-witness transaction.
func (s *Server) VoteWitnessAccount2(_ context.Context, in *contractpb.VoteWitnessContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	cleanedVotes := make([]*contractpb.VoteWitnessContract_Vote, 0, len(in.Votes))
	for _, v := range in.Votes {
		if v == nil {
			return nil, status.Error(codes.InvalidArgument, "vote entry must not be nil")
		}
		cleanedVotes = append(cleanedVotes, &contractpb.VoteWitnessContract_Vote{
			VoteAddress: append([]byte(nil), v.VoteAddress...),
			VoteCount:   v.VoteCount,
		})
	}
	return s.buildContractTxExt(corepb.Transaction_Contract_VoteWitnessContract, &contractpb.VoteWitnessContract{
		OwnerAddress: append([]byte(nil), in.OwnerAddress...),
		Votes:        cleanedVotes,
		Support:      in.Support,
	})
}

// FreezeBalanceV2 builds a Stake 2.0 freeze transaction.
func (s *Server) FreezeBalanceV2(_ context.Context, in *contractpb.FreezeBalanceV2Contract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildFreezeBalanceV2Transaction(owner, in.FrozenBalance, in.Resource)
	return txExtFromBuildResult(tx, err)
}

// UnfreezeBalanceV2 builds a Stake 2.0 unfreeze transaction.
func (s *Server) UnfreezeBalanceV2(_ context.Context, in *contractpb.UnfreezeBalanceV2Contract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildUnfreezeBalanceV2Transaction(owner, in.UnfreezeBalance, in.Resource)
	return txExtFromBuildResult(tx, err)
}

// DelegateResource builds a resource delegation transaction.
func (s *Server) DelegateResource(_ context.Context, in *contractpb.DelegateResourceContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	receiver := common.BytesToAddress(in.ReceiverAddress)
	tx, err := s.backend.BuildDelegateResourceTransaction(owner, receiver, in.Balance, in.Resource, in.Lock, in.LockPeriod)
	return txExtFromBuildResult(tx, err)
}

// UnDelegateResource builds a resource undelegation transaction.
func (s *Server) UnDelegateResource(_ context.Context, in *contractpb.UnDelegateResourceContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	receiver := common.BytesToAddress(in.ReceiverAddress)
	tx, err := s.backend.BuildUnDelegateResourceTransaction(owner, receiver, in.Balance, in.Resource)
	return txExtFromBuildResult(tx, err)
}

// CancelAllUnfreezeV2 builds a cancel-all-unfreeze transaction.
func (s *Server) CancelAllUnfreezeV2(_ context.Context, in *contractpb.CancelAllUnfreezeV2Contract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildCancelAllUnfreezeV2Transaction(owner)
	return txExtFromBuildResult(tx, err)
}

// WithdrawExpireUnfreeze builds a withdraw-expired-unfreeze transaction.
func (s *Server) WithdrawExpireUnfreeze(_ context.Context, in *contractpb.WithdrawExpireUnfreezeContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildWithdrawExpireUnfreezeTransaction(owner)
	return txExtFromBuildResult(tx, err)
}

// ProposalCreate builds a governance proposal creation transaction.
func (s *Server) ProposalCreate(_ context.Context, in *contractpb.ProposalCreateContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildProposalCreateTransaction(owner, in.Parameters)
	return txExtFromBuildResult(tx, err)
}

// ProposalApprove builds a proposal approval transaction.
func (s *Server) ProposalApprove(_ context.Context, in *contractpb.ProposalApproveContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildProposalApproveTransaction(owner, in.ProposalId, in.IsAddApproval)
	return txExtFromBuildResult(tx, err)
}

// ProposalDelete builds a proposal deletion transaction.
func (s *Server) ProposalDelete(_ context.Context, in *contractpb.ProposalDeleteContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	tx, err := s.backend.BuildProposalDeleteTransaction(owner, in.ProposalId)
	return txExtFromBuildResult(tx, err)
}

// DeployContract builds a smart-contract deployment transaction.
func (s *Server) DeployContract(_ context.Context, in *contractpb.CreateSmartContract) (*apipb.TransactionExtention, error) {
	if in == nil || len(in.OwnerAddress) == 0 {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	newContract := in.NewContract
	if newContract == nil {
		return nil, status.Error(codes.InvalidArgument, "new_contract required")
	}
	tx, err := s.backend.BuildDeployContractTransactionWithOptions(
		owner,
		tronapi.DeployContractOptions{
			ABI:                        newContract.GetAbi(),
			Bytecode:                   newContract.GetBytecode(),
			FeeLimit:                   0, // feeLimit set by client before signing
			CallValue:                  newContract.GetCallValue(),
			Name:                       newContract.GetName(),
			ConsumeUserResourcePercent: newContract.GetConsumeUserResourcePercent(),
			OriginEnergyLimit:          newContract.GetOriginEnergyLimit(),
			TokenID:                    in.GetTokenId(),
			CallTokenValue:             in.GetCallTokenValue(),
		},
	)
	return txExtFromBuildResult(tx, err)
}

func triggerCallOptionsFromPB(in *contractpb.TriggerSmartContract, energyLimit int64) tronapi.ContractCallOptions {
	return tronapi.ContractCallOptions{
		CallValue:      in.GetCallValue(),
		TokenID:        in.GetTokenId(),
		CallTokenValue: in.GetCallTokenValue(),
		EnergyLimit:    energyLimit,
	}
}

func isVMInfrastructureError(err error) bool {
	return errors.Is(err, vm.ErrTraceTimeout) ||
		errors.Is(err, vm.ErrUnreproducibleJavaHashMapOrder)
}

func isVMExecutionError(err error) bool {
	return errors.Is(err, vm.ErrExecutionReverted) ||
		errors.Is(err, vm.ErrOutOfEnergy) ||
		errors.Is(err, vm.ErrInvalidOpCode) ||
		errors.Is(err, vm.ErrStackUnderflow) ||
		errors.Is(err, vm.ErrStackOverflow) ||
		errors.Is(err, vm.ErrInvalidJump) ||
		errors.Is(err, vm.ErrOutOfMemory) ||
		errors.Is(err, vm.ErrDepthExceeded) ||
		errors.Is(err, vm.ErrJVMStackOverflow) ||
		errors.Is(err, vm.ErrAlreadyTimeOut) ||
		errors.Is(err, vm.ErrTransferFailed) ||
		errors.Is(err, vm.ErrTokenTransferFailed) ||
		errors.Is(err, vm.ErrEndowmentOutOfRange) ||
		errors.Is(err, vm.ErrLegacyEndowmentOutOfRange) ||
		errors.Is(err, vm.ErrLegacyCreateEmptyCode) ||
		errors.Is(err, vm.ErrInvalidTokenID) ||
		errors.Is(err, vm.ErrInvalidTokenIDTransfer) ||
		errors.Is(err, vm.ErrInvalidCode) ||
		errors.Is(err, vm.ErrContractCodeTooLarge) ||
		errors.Is(err, vm.ErrContractAlreadyExists) ||
		errors.Is(err, vm.ErrPrecompiledContract) ||
		errors.Is(err, vm.ErrPrecompileUnknown) ||
		errors.Is(err, vm.ErrPrecompileTransferFailure) ||
		errors.Is(err, vm.ErrWriteProtection) ||
		errors.Is(err, vm.ErrReturnDataOutOfBounds) ||
		errors.Is(err, vm.ErrSelfDestructTransferFailure) ||
		errors.Is(err, vm.ErrSelfDestructBalanceAllowanceOverflow) ||
		errors.Is(err, vm.ErrValidateForSmartContract)
}

const grpcContractValidateErrorPrefix = "Contract validate error : "

func formatGRPCConstantCallErrorMessage(code apipb.ReturnResponseCode, err error) []byte {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if code == apipb.Return_CONTRACT_VALIDATE_ERROR && !strings.HasPrefix(msg, grpcContractValidateErrorPrefix) {
		return []byte(grpcContractValidateErrorPrefix + msg)
	}
	return []byte(msg)
}

// formatGRPCTriggerErrorMessage mirrors java-tron RpcApiService.java:1528-1536:
// escaped VM runtime exceptions on TriggerContract / TriggerConstantContract
// format as "class <JavaClass> : <message>" (unlike ordinary failed
// EstimateEnergy probes in Wallet.java:3216-3222, 3384-3389 which preserve bare
// runtime messages).
func formatGRPCTriggerErrorMessage(code apipb.ReturnResponseCode, err error) []byte {
	if err == nil {
		return nil
	}
	if code == apipb.Return_CONTRACT_EXE_ERROR {
		return []byte(tronapi.FormatTriggerVMErrorMessage(err))
	}
	return formatGRPCConstantCallErrorMessage(code, err)
}

// formatGRPCEstimateEnergyErrorMessage mirrors java-tron Wallet.java:3208-3222,
// 3367-3389 and RpcApiService.java:1489-1492: ordinary failed probes keep bare
// runtime messages (normalizing ErrInvalidTokenIDTransfer to Java's message),
// while escaped OutOfTimeException includes its Java class.
func formatGRPCEstimateEnergyErrorMessage(code apipb.ReturnResponseCode, err error) []byte {
	if err == nil {
		return nil
	}
	if code == apipb.Return_CONTRACT_EXE_ERROR {
		return []byte(tronapi.FormatEstimateEnergyErrorMessage(err))
	}
	return formatGRPCConstantCallErrorMessage(code, err)
}

func isValidRawTronAddress(raw []byte) bool {
	return len(raw) == common.AddressLength && raw[0] == 0x41
}

func triggerCallOptionsWithRawAddresses(in *contractpb.TriggerSmartContract, feeLimit int64) tronapi.ContractCallOptions {
	opts := triggerCallOptionsFromPB(in, feeLimit)
	if in != nil {
		opts.HasRawOwnerAddress = true
		if len(in.OwnerAddress) > 0 {
			opts.RawOwnerAddress = append([]byte(nil), in.OwnerAddress...)
		}
		if !isValidRawTronAddress(in.OwnerAddress) {
			opts.InvalidOwnerAddress = true
		}
		if len(in.ContractAddress) > 0 {
			opts.NonEmptyContractAddress = true
		}
	}
	return opts
}

func isGRPCInfraErrorMessage(msg string) bool {
	return strings.Contains(msg, "dynamic property") ||
		strings.Contains(msg, "corrupt") ||
		strings.Contains(msg, "statecodec:") ||
		strings.Contains(msg, "decode contract") ||
		strings.Contains(msg, "state root") ||
		strings.Contains(msg, "open state") ||
		strings.Contains(msg, "runtime code unavailable") ||
		strings.Contains(msg, "read contract") ||
		strings.Contains(msg, "snapshot") ||
		strings.Contains(msg, "context canceled") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "revert replay diverged") ||
		strings.Contains(msg, "settle head state") ||
		strings.Contains(msg, "archive history") ||
		strings.Contains(msg, "pruned")
}

func constantCallErrorCode(err error) apipb.ReturnResponseCode {
	if err == nil {
		return apipb.Return_SUCCESS
	}
	var ie *tronapi.ContractInfraError
	if errors.As(err, &ie) {
		return apipb.Return_OTHER_ERROR
	}
	var ve *tronapi.ContractValidateError
	if errors.As(err, &ve) || errors.Is(err, vm.ErrInsufficientBalance) {
		return apipb.Return_CONTRACT_VALIDATE_ERROR
	}
	if isVMInfrastructureError(err) {
		return apipb.Return_OTHER_ERROR
	}
	var ce *tronapi.ContractExeError
	if errors.As(err, &ce) || errors.Is(err, tronapi.ErrEmptyContractRuntime) || isVMExecutionError(err) {
		return apipb.Return_CONTRACT_EXE_ERROR
	}
	var coded interface{ ErrorCode() int }
	if errors.As(err, &coded) && coded.ErrorCode() == 3 {
		return apipb.Return_CONTRACT_EXE_ERROR
	}
	msg := strings.ToLower(err.Error())
	if isGRPCInfraErrorMessage(msg) {
		return apipb.Return_OTHER_ERROR
	}
	switch {
	case strings.Contains(msg, "no contract") || strings.Contains(msg, "contract not found") ||
		strings.Contains(msg, "not a valid smart contract") || strings.Contains(msg, "smart contract is not exist") ||
		strings.Contains(msg, "at least one of") || strings.Contains(msg, "owner_address") ||
		strings.Contains(msg, "validate") || strings.Contains(msg, "must be non-negative") ||
		strings.Contains(msg, "invalid") || strings.Contains(msg, "token_id") ||
		strings.Contains(msg, "call_value") || strings.Contains(msg, "call_token_value") ||
		strings.Contains(msg, "fee_limit") || strings.Contains(msg, "energy_limit") ||
		strings.Contains(msg, "empty initcode") || strings.Contains(msg, "contract address required") ||
		strings.Contains(msg, "cannot transfer"):
		return apipb.Return_CONTRACT_VALIDATE_ERROR
	case strings.Contains(msg, "revert") || strings.Contains(msg, "out of energy") ||
		strings.Contains(msg, "not enough energy") || strings.Contains(msg, "out of gas") ||
		strings.Contains(msg, "invalid opcode") || strings.Contains(msg, "invalid operation code") ||
		strings.Contains(msg, "stack") || strings.Contains(msg, "contract execute") ||
		strings.Contains(msg, "execution") || strings.Contains(msg, "cpu timeout") ||
		strings.Contains(msg, "already time out") || strings.Contains(msg, "tvm") || strings.Contains(msg, "evm"):
		return apipb.Return_CONTRACT_EXE_ERROR
	default:
		return apipb.Return_OTHER_ERROR
	}
}

func isTriggerRevert(result *tronapi.TriggerResult, err error) bool {
	var ie *tronapi.ContractInfraError
	if errors.As(err, &ie) {
		return false
	}
	return (result != nil && result.Reverted) || errors.Is(err, vm.ErrExecutionReverted)
}

func transactionHashBytes(tx *corepb.Transaction) []byte {
	if tx == nil || tx.RawData == nil {
		return nil
	}
	rawBytes, err := types.CanonicalJavaTransactionRawBytes(tx.RawData)
	if err != nil {
		return nil
	}
	h := common.Sha256(rawBytes)
	return h[:]
}

// triggerCapsuleTxID computes the SHA-256 transaction ID of the original
// TriggerSmartContract capsule sharing the simulated transaction's header/ref
// fields (matching java-tron RpcApiService.java:1516-1525 for deployment calls).
func triggerCapsuleTxID(in *contractpb.TriggerSmartContract, simTx *corepb.Transaction) []byte {
	if in == nil || simTx == nil || simTx.RawData == nil {
		return transactionHashBytes(simTx)
	}
	paramAny, err := anypb.New(in)
	if err != nil {
		return transactionHashBytes(simTx)
	}
	raw := &corepb.TransactionRaw{
		RefBlockBytes: simTx.RawData.RefBlockBytes,
		RefBlockNum:   simTx.RawData.RefBlockNum,
		RefBlockHash:  simTx.RawData.RefBlockHash,
		Expiration:    simTx.RawData.Expiration,
		Timestamp:     simTx.RawData.Timestamp,
		FeeLimit:      simTx.RawData.FeeLimit,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TriggerSmartContract,
			Parameter: paramAny,
		}},
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return transactionHashBytes(simTx)
	}
	h := common.Sha256(rawBytes)
	return h[:]
}

func buildSimulatedTriggerTransaction(in *contractpb.TriggerSmartContract, headBlock *types.Block, isRevert bool) (*corepb.Transaction, []byte) {
	var (
		ct  corepb.Transaction_Contract_ContractType
		msg proto.Message
	)
	if len(in.GetContractAddress()) == 0 {
		ct = corepb.Transaction_Contract_CreateSmartContract
		msg = &contractpb.CreateSmartContract{
			OwnerAddress: in.GetOwnerAddress(),
			NewContract: &contractpb.SmartContract{
				OriginAddress:              in.GetOwnerAddress(),
				Bytecode:                   in.GetData(),
				CallValue:                  in.GetCallValue(),
				ConsumeUserResourcePercent: 100,
				OriginEnergyLimit:          1,
			},
			CallTokenValue: in.GetCallTokenValue(),
			TokenId:        in.GetTokenId(),
		}
	} else {
		ct = corepb.Transaction_Contract_TriggerSmartContract
		msg = in
	}

	var tx *corepb.Transaction
	if headBlock != nil {
		tx, _ = tronapi.BuildTransaction(headBlock.Number(), types.CanonicalJavaBlockHash(headBlock).Bytes(), headBlock.Timestamp(), ct, msg, 0)
	}
	if tx == nil {
		paramAny, err := anypb.New(msg)
		if err != nil {
			return nil, nil
		}
		now := time.Now().UnixMilli()
		tx = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Expiration: now + 60*1000,
				Timestamp:  now,
				Contract: []*corepb.Transaction_Contract{{
					Type:      ct,
					Parameter: paramAny,
				}},
			},
		}
	}
	if isRevert {
		tx.Ret = []*corepb.Transaction_Result{{
			Ret:         corepb.Transaction_Result_FAILED,
			ContractRet: corepb.Transaction_Result_REVERT,
		}}
	} else {
		tx.Ret = []*corepb.Transaction_Result{{
			Ret: corepb.Transaction_Result_SUCESS,
		}}
	}
	if len(in.GetContractAddress()) == 0 {
		return tx, triggerCapsuleTxID(in, tx)
	}
	return tx, transactionHashBytes(tx)
}

// buildOriginalTriggerCapsuleTxID constructs the original TriggerSmartContract
// capsule BEFORE deployment conversion (matching java-tron RpcApiService.java:1516-1525)
// so deployment extension Txid comes from the original Trigger capsule rather than
// being reconstructed from the replacement CreateSmartContract timestamp.
func buildOriginalTriggerCapsuleTxID(in *contractpb.TriggerSmartContract, refBlock *types.Block) []byte {
	if refBlock == nil {
		return buildOriginalTriggerCapsuleTxIDFromRef(in, 0, nil, 0, false)
	}
	return buildOriginalTriggerCapsuleTxIDFromRef(in, refBlock.Number(), types.CanonicalJavaBlockHash(refBlock).Bytes(), refBlock.Timestamp(), true)
}

func buildOriginalTriggerCapsuleTxIDFromRef(in *contractpb.TriggerSmartContract, refNum uint64, refHash []byte, refTs int64, hasRef bool) []byte {
	if in == nil {
		return nil
	}
	var tx *corepb.Transaction
	if hasRef {
		tx, _ = tronapi.BuildTransaction(refNum, refHash, refTs,
			corepb.Transaction_Contract_TriggerSmartContract, in, 0)
	}
	if tx == nil {
		paramAny, err := anypb.New(in)
		if err != nil {
			return nil
		}
		now := time.Now().UnixMilli()
		tx = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Expiration: now + 60*1000,
				Timestamp:  now,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: paramAny,
				}},
			},
		}
	}
	return transactionHashBytes(tx)
}

func buildTriggerConstantExtention(in *contractpb.TriggerSmartContract, headBlock *types.Block, origDeployTxID []byte, result *tronapi.TriggerResult, err error) *apipb.TransactionExtention {
	isRevert := isTriggerRevert(result, err)
	if err != nil && !isRevert {
		// Match java-tron Wallet.java:3367-3382 & RpcApiService.java:1528-1546:
		// on non-REVERT failure do not populate constant_result/energy/logs/itxs/transaction.
		code := constantCallErrorCode(err)
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    code,
				Message: formatGRPCTriggerErrorMessage(code, err),
			},
		}
	}

	var (
		simTx *corepb.Transaction
		txid  []byte
	)
	if result != nil && result.Transaction != nil {
		simTx = result.Transaction
		if len(in.GetContractAddress()) == 0 {
			if len(origDeployTxID) > 0 {
				txid = origDeployTxID
			} else {
				txid = triggerCapsuleTxID(in, simTx)
			}
		} else {
			txid = transactionHashBytes(simTx)
		}
	} else {
		simTx, txid = buildSimulatedTriggerTransaction(in, headBlock, isRevert)
		if len(in.GetContractAddress()) == 0 && len(origDeployTxID) > 0 {
			txid = origDeployTxID
		}
	}
	ret := &apipb.Return{Result: true, Code: apipb.Return_SUCCESS}
	if isRevert {
		if simTx != nil {
			simTx.Ret = []*corepb.Transaction_Result{{
				Ret:         corepb.Transaction_Result_FAILED,
				ContractRet: corepb.Transaction_Result_REVERT,
			}}
		}
		msg := "REVERT opcode executed"
		if result != nil && result.RuntimeError != "" {
			msg = result.RuntimeError
		}
		ret.Message = []byte(msg)
	}
	ext := &apipb.TransactionExtention{
		Transaction: simTx,
		Txid:        txid,
		Result:      ret,
	}
	if result != nil {
		ext.EnergyUsed = result.EnergyUsed
		ext.EnergyPenalty = result.EnergyPenalty
		ext.ConstantResult = [][]byte{result.Result}
		ext.Logs = result.Logs
		ext.InternalTransactions = result.InternalTransactions
	}
	return ext
}

// TriggerContract builds a smart-contract trigger transaction (with simulation).
func (s *Server) TriggerContract(ctx context.Context, in *contractpb.TriggerSmartContract) (*apipb.TransactionExtention, error) {
	if in == nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("owner_address is required")),
			},
		}, nil
	}
	if !isValidRawTronAddress(in.ContractAddress) {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("No contract or not a valid smart contract")),
			},
		}, nil
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	contract := common.BytesToAddress(in.ContractAddress)
	tx, result, err := s.backend.BuildTriggerContractTransactionWithOptionsContext(ctx, owner, contract, in.Data, 0, triggerCallOptionsWithRawAddresses(in, 0))
	isRevert := isTriggerRevert(result, err)
	if err != nil && !isRevert {
		// Match java-tron Wallet.java:3367-3382 & RpcApiService.java:1528-1546:
		// on non-REVERT failure do not populate transaction/constant_result/energy/logs/itxs.
		code := constantCallErrorCode(err)
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    code,
				Message: formatGRPCTriggerErrorMessage(code, err),
			},
		}, nil
	}
	if tx == nil && result != nil {
		tx = result.Transaction
	}
	ext := txToExtention(tx)
	if isRevert {
		if ext.Transaction != nil {
			ext.Transaction.Ret = []*corepb.Transaction_Result{{
				Ret:         corepb.Transaction_Result_FAILED,
				ContractRet: corepb.Transaction_Result_REVERT,
			}}
		}
		msg := "REVERT opcode executed"
		if result != nil && result.RuntimeError != "" {
			msg = result.RuntimeError
		}
		ext.Result = &apipb.Return{
			Result:  true,
			Code:    apipb.Return_SUCCESS,
			Message: []byte(msg),
		}
	}
	if result != nil {
		ext.EnergyUsed = result.EnergyUsed
		ext.EnergyPenalty = result.EnergyPenalty
		ext.ConstantResult = [][]byte{result.Result}
		ext.Logs = result.Logs
		ext.InternalTransactions = result.InternalTransactions
	}
	return ext, nil
}

// TriggerConstantContract simulates a smart-contract call (read-only).
func (s *Server) TriggerConstantContract(ctx context.Context, in *contractpb.TriggerSmartContract) (*apipb.TransactionExtention, error) {
	if in == nil {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("owner_address is required")),
			},
		}, nil
	}
	if len(in.ContractAddress) > 0 && !isValidRawTronAddress(in.ContractAddress) {
		return &apipb.TransactionExtention{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("Smart contract is not exist.")),
			},
		}, nil
	}
	var (
		headBlock      *types.Block
		origDeployTxID []byte
	)
	if len(in.GetContractAddress()) == 0 {
		headBlock = s.backend.CurrentBlock()
		origDeployTxID = buildOriginalTriggerCapsuleTxID(in, headBlock)
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	contract := common.BytesToAddress(in.ContractAddress)
	result, err := s.backend.TriggerConstantContractWithOptionsContext(ctx, owner, contract, in.Data, triggerCallOptionsWithRawAddresses(in, 0))
	if headBlock == nil && (result == nil || result.Transaction == nil) {
		headBlock = s.backend.CurrentBlock()
	}
	return buildTriggerConstantExtention(in, headBlock, origDeployTxID, result, err), nil
}

// EstimateEnergy estimates the energy required for a smart-contract call.
func (s *Server) EstimateEnergy(ctx context.Context, in *contractpb.TriggerSmartContract) (*apipb.EstimateEnergyMessage, error) {
	if in == nil {
		return &apipb.EstimateEnergyMessage{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("owner_address is required")),
			},
		}, nil
	}
	if len(in.ContractAddress) > 0 && !isValidRawTronAddress(in.ContractAddress) {
		return &apipb.EstimateEnergyMessage{
			Result: &apipb.Return{
				Result:  false,
				Code:    apipb.Return_CONTRACT_VALIDATE_ERROR,
				Message: formatGRPCConstantCallErrorMessage(apipb.Return_CONTRACT_VALIDATE_ERROR, errors.New("Smart contract is not exist.")),
			},
			EnergyRequired: 0,
		}, nil
	}
	owner := common.BytesToAddress(in.OwnerAddress)
	contract := common.BytesToAddress(in.ContractAddress)
	energy, err := s.backend.EstimateEnergyWithOptionsContext(ctx, owner, contract, in.Data, triggerCallOptionsWithRawAddresses(in, 0))
	if err != nil {
		code := constantCallErrorCode(err)
		return &apipb.EstimateEnergyMessage{
			Result:         &apipb.Return{Result: false, Code: code, Message: formatGRPCEstimateEnergyErrorMessage(code, err)},
			EnergyRequired: 0,
		}, nil
	}
	return &apipb.EstimateEnergyMessage{
		Result:         &apipb.Return{Result: true, Code: apipb.Return_SUCCESS},
		EnergyRequired: energy,
	}, nil
}

// ── PR-C: Sign weight helper ──────────────────────────────────────────────────

// GetTransactionSignWeight returns multi-sig weight info for a transaction.
func (s *Server) GetTransactionSignWeight(_ context.Context, in *corepb.Transaction) (*apipb.TransactionSignWeight, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "transaction required")
	}
	return tronapi.EvaluateTransactionSignWeight(s.backend, in), nil
}

// ── PR-E: Monitor/Node — paginated + price history ────────────────────────────

// GetPaginatedProposalList returns a page of governance proposals.
func (s *Server) GetPaginatedProposalList(_ context.Context, in *apipb.PaginatedMessage) (*apipb.ProposalList, error) {
	offset, limit, err := parseGRPCPagination(in)
	if err != nil {
		return nil, err
	}
	proposals, err := s.backend.ListProposalsPaginated(offset, limit)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	result := make([]*corepb.Proposal, len(proposals))
	for i, p := range proposals {
		result[i] = proposalInfoToPB(p)
	}
	return &apipb.ProposalList{Proposals: result}, nil
}

// GetPaginatedAssetIssueList returns a page of TRC10 assets.
func (s *Server) GetPaginatedAssetIssueList(_ context.Context, in *apipb.PaginatedMessage) (*apipb.AssetIssueList, error) {
	offset, limit, err := parseGRPCPagination(in)
	if err != nil {
		return nil, err
	}
	assets, err := s.backend.GetAssetIssueListPaginated(offset, limit)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.AssetIssueList{AssetIssue: assets}, nil
}

// GetPaginatedExchangeList returns a page of Bancor exchanges.
func (s *Server) GetPaginatedExchangeList(_ context.Context, in *apipb.PaginatedMessage) (*apipb.ExchangeList, error) {
	offset, limit, err := parseGRPCPagination(in)
	if err != nil {
		return nil, err
	}
	exchanges, err := s.backend.ListExchangesPaginated(offset, limit)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.ExchangeList{Exchanges: exchanges}, nil
}

// GetBandwidthPrices returns the historical bandwidth price string.
func (s *Server) GetBandwidthPrices(_ context.Context, _ *apipb.EmptyMessage) (*apipb.PricesResponseMessage, error) {
	prices, err := s.backend.GetBandwidthPrices()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.PricesResponseMessage{Prices: prices}, nil
}

// GetEnergyPrices returns the historical energy price string.
func (s *Server) GetEnergyPrices(_ context.Context, _ *apipb.EmptyMessage) (*apipb.PricesResponseMessage, error) {
	prices, err := s.backend.GetEnergyPrices()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &apipb.PricesResponseMessage{Prices: prices}, nil
}
