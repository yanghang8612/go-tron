package jsonrpc_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/rpc"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// ── API-19: Block tag sentinel collision, finalized, parseCallValue, CallContextBackend ──

type callContextStubBackend struct {
	stubBackend
	callCtxCalls     atomic.Int32
	estimateCtxCalls atomic.Int32
	callCtxFn        func(ctx context.Context, from, to *common.Address, data []byte, value int64) ([]byte, error)
	estimateCtxFn    func(ctx context.Context, from, to *common.Address, data []byte, value int64) (uint64, error)
	getBlockByHashFn func(hash common.Hash) (*types.Block, error)
	gotBalanceAtBlk  atomic.Uint64
	gotCodeAtBlk     atomic.Uint64
	gotStorageAtBlk  atomic.Uint64
}

var _ jsonrpc.CallContextBackend = (*callContextStubBackend)(nil)

func (b *callContextStubBackend) CallContext(ctx context.Context, from, to *common.Address, data []byte, value int64) ([]byte, error) {
	b.callCtxCalls.Add(1)
	if b.callCtxFn != nil {
		return b.callCtxFn(ctx, from, to, data, value)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b.Call(from, to, data, value)
}

func (b *callContextStubBackend) EstimateGasContext(ctx context.Context, from, to *common.Address, data []byte, value int64) (uint64, error) {
	b.estimateCtxCalls.Add(1)
	if b.estimateCtxFn != nil {
		return b.estimateCtxFn(ctx, from, to, data, value)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return b.EstimateGas(from, to, data, value)
}

func (b *callContextStubBackend) GetBlockByHash(hash common.Hash) (*types.Block, error) {
	if b.getBlockByHashFn != nil {
		return b.getBlockByHashFn(hash)
	}
	return b.stubBackend.GetBlockByHash(hash)
}

func (b *callContextStubBackend) GetBalanceAtContext(ctx context.Context, addr common.Address, blockNum uint64) (int64, error) {
	b.gotBalanceAtBlk.Store(blockNum)
	return b.stubBackend.GetBalanceAtContext(ctx, addr, blockNum)
}

func (b *callContextStubBackend) GetCodeAtContext(ctx context.Context, addr common.Address, blockNum uint64) ([]byte, error) {
	b.gotCodeAtBlk.Store(blockNum)
	return b.stubBackend.GetCodeAtContext(ctx, addr, blockNum)
}

func (b *callContextStubBackend) GetStorageAtBlockContext(ctx context.Context, addr common.Address, slot common.Hash, blockNum uint64) (common.Hash, error) {
	b.gotStorageAtBlk.Store(blockNum)
	return b.stubBackend.GetStorageAtBlockContext(ctx, addr, slot, blockNum)
}

func TestAPI19_MaxUint64DoesNotCollideWithLatestAndFinalizedWorks(t *testing.T) {
	headBlock := buildFreezeBlock() // block 100
	be := &callContextStubBackend{
		stubBackend: stubBackend{
			blockNumber:        100,
			solidifiedBlockNum: 80,
			balance:            999,
			balanceAt:          555,
			code:               []byte{0xaa},
			codeAt:             []byte{0xbb},
			storage:            common.Hash{31: 1},
			storageAt:          common.Hash{31: 2},
			callResult:         []byte{0x01},
			callAtResult:       []byte{0x02},
			estimateGas:        11,
			estimateGasAt:      22,
			getBlockByNumber: func(num uint64) (*types.Block, error) {
				if num == 100 {
					return headBlock, nil
				}
				return nil, nil
			},
		},
	}
	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. "0xffffffffffffffff" must NOT return head block 100; must return null / route archive at ^uint64(0).
	for _, method := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0xffffffffffffffff",false]}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_getBlockTransactionCountByNumber","params":["0xffffffffffffffff"]}`,
		`{"jsonrpc":"2.0","id":3,"method":"eth_getUncleCountByBlockNumber","params":["0xffffffffffffffff"]}`,
		`{"jsonrpc":"2.0","id":4,"method":"eth_getTransactionByBlockNumberAndIndex","params":["0xffffffffffffffff","0x0"]}`,
		`{"jsonrpc":"2.0","id":5,"method":"eth_getBlockReceipts","params":["0xffffffffffffffff"]}`,
	} {
		res, errObj := postRPC(t, ts.URL, method)
		if errObj != nil {
			t.Fatalf("%s returned error: %+v", method, errObj)
		}
		if string(res) != "null" {
			t.Fatalf("%s returned %s, want null (must not resolve 0xffffffffffffffff as latest)", method, res)
		}
	}

	// State queries with "0xffffffffffffffff" must route to archive path at ^uint64(0), not live head.
	res, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":6,"method":"eth_getBalance","params":["`+freezeContractAddr20+`","0xffffffffffffffff"]}`)
	if errObj != nil || string(res) != `"0x22b"` || be.gotBalanceAtBlk.Load() != ^uint64(0) {
		t.Fatalf("eth_getBalance(0xffffffffffffffff) = (%s, %+v) blk=%x", res, errObj, be.gotBalanceAtBlk.Load())
	}

	// 2. "finalized" works on eth_getBalance, eth_getCode, eth_getStorageAt, eth_call, eth_estimateGas.
	res, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["`+freezeContractAddr20+`","finalized"]}`)
	if errObj != nil || string(res) != `"0x22b"` || be.gotBalanceAtBlk.Load() != 80 {
		t.Fatalf("eth_getBalance(finalized) = (%s, %+v) blk=%d, want 80", res, errObj, be.gotBalanceAtBlk.Load())
	}
	res, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":8,"method":"eth_getCode","params":["`+freezeContractAddr20+`","FINALIZED"]}`)
	if errObj != nil || string(res) != `"0xbb"` || be.gotCodeAtBlk.Load() != 80 {
		t.Fatalf("eth_getCode(FINALIZED) = (%s, %+v) blk=%d, want 80", res, errObj, be.gotCodeAtBlk.Load())
	}
	res, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":9,"method":"eth_getStorageAt","params":["`+freezeContractAddr20+`","0x0","finalized"]}`)
	if errObj != nil || be.gotStorageAtBlk.Load() != 80 {
		t.Fatalf("eth_getStorageAt(finalized) = (%s, %+v) blk=%d, want 80", res, errObj, be.gotStorageAtBlk.Load())
	}
	res, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":10,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`","data":"0x70a08231"},"finalized"]}`)
	if errObj != nil || string(res) != `"0x02"` || be.callAtBlock != 80 {
		t.Fatalf("eth_call(finalized) = (%s, %+v) blk=%d, want 80", res, errObj, be.callAtBlock)
	}
	res, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":11,"method":"eth_estimateGas","params":[{"to":"`+freezeContractAddr20+`","data":"0x70a08231"},"finalized"]}`)
	if errObj != nil || string(res) != `"0x16"` || be.estimateAtBlock != 80 {
		t.Fatalf("eth_estimateGas(finalized) = (%s, %+v) blk=%d, want 80", res, errObj, be.estimateAtBlock)
	}
}

func TestAPI19_InvalidCallValueAndContextCancellation(t *testing.T) {
	be := &callContextStubBackend{
		stubBackend: stubBackend{
			blockNumber: 100,
			callResult:  []byte{0x01},
			estimateGas: 21000,
			traceResult: []tracers.FlatCallFrame{},
		},
	}
	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Negative, malformed, empty-hex ("0x"/"0X"), and > MaxInt64 call values must return -32602.
	badValues := []string{"0x", "0X", "-0x1", "-1", "0x-1", "0xzzzz", "0x8000000000000000", "0xffffffffffffffff"}
	for _, val := range badValues {
		for _, body := range []string{
			fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"%s","value":"%s"},"latest"]}`, freezeContractAddr20, val),
			fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"eth_estimateGas","params":[{"to":"%s","value":"%s"},"latest"]}`, freezeContractAddr20, val),
			fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"debug_traceCall","params":[{"to":"%s","value":"%s"},"latest",null]}`, freezeContractAddr20, val),
			fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"trace_call","params":[{"to":"%s","value":"%s"},["trace"],"latest"]}`, freezeContractAddr20, val),
		} {
			_, errObj := postRPC(t, ts.URL, body)
			if errObj == nil || errObj.Code != -32602 {
				t.Fatalf("value=%q body=%s: expected -32602 error, got %+v", val, body, errObj)
			}
		}
	}
	if be.callCtxCalls.Load() != 0 || be.estimateCtxCalls.Load() != 0 {
		t.Fatalf("bad values must not reach backend, got call=%d estimate=%d", be.callCtxCalls.Load(), be.estimateCtxCalls.Load())
	}
	// Empty string "" and "0x0" must still be accepted as 0.
	for _, okVal := range []string{"", "0x0"} {
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":5,"method":"eth_call","params":[{"to":"%s","value":"%s"},"latest"]}`, freezeContractAddr20, okVal)
		if _, errObj := postRPC(t, ts.URL, body); errObj != nil {
			t.Fatalf("value=%q unexpectedly failed: %+v", okVal, errObj)
		}
	}
	if be.callCtxCalls.Load() != 2 {
		t.Fatalf("expected 2 CallContext calls for valid zero values, got %d", be.callCtxCalls.Load())
	}

	// Cancelled ctx aborts latest eth_call and eth_estimateGas via CallContextBackend.
	ethAPI := jsonrpc.NewEthAPI(be, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ethAPI.Call(ctx, jsonrpc.CallArgsForTest(freezeContractAddr20, "0x70a08231"), jsonrpc.BlockNumberArgForTest("latest")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Call(latest, canceled ctx) err = %v, want context.Canceled", err)
	}
	if _, err := ethAPI.EstimateGas(ctx, jsonrpc.CallArgsForTest(freezeContractAddr20, "0x70a08231"), jsonrpc.BlockNumberArgForTest("latest")); !errors.Is(err, context.Canceled) {
		t.Fatalf("EstimateGas(latest, canceled ctx) err = %v, want context.Canceled", err)
	}
	if be.callCtxCalls.Load() != 3 || be.estimateCtxCalls.Load() != 1 {
		t.Fatalf("expected CallContext/EstimateGasContext invoked 3/1 times, got %d/%d", be.callCtxCalls.Load(), be.estimateCtxCalls.Load())
	}

	// Fallback backend (without CallContextBackend) also honors pre-canceled ctx.
	plainEth := jsonrpc.NewEthAPI(&stubBackend{blockNumber: 100}, nil)
	if _, err := plainEth.Call(ctx, jsonrpc.CallArgsForTest(freezeContractAddr20, "0x70a08231"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("fallback Call(canceled ctx) err = %v, want context.Canceled", err)
	}
	if _, err := plainEth.EstimateGas(ctx, jsonrpc.CallArgsForTest(freezeContractAddr20, "0x70a08231"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("fallback EstimateGas(canceled ctx) err = %v, want context.Canceled", err)
	}
}

// ── API-30: EIP-1898 block selector objects ──────────────────────────────────

func TestAPI30_EIP1898BlockSelectorObjects(t *testing.T) {
	canonBlock := buildFreezeBlock() // block 100
	canonHash := canonBlock.Hash()
	canonHashHex := "0x" + canonHash.Hex()

	forkBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    100,
				Timestamp: 1_700_000_099_000,
			},
		},
	})
	forkHash := forkBlock.Hash()
	forkHashHex := "0x" + forkHash.Hex()

	be := &callContextStubBackend{
		stubBackend: stubBackend{
			blockNumber:        200,
			solidifiedBlockNum: 150,
			callResult:         []byte{0xaa},
			callAtResult:       []byte{0xbb},
			getBlockByNumber: func(num uint64) (*types.Block, error) {
				if num == 100 {
					return canonBlock, nil
				}
				return nil, nil
			},
		},
		getBlockByHashFn: func(h common.Hash) (*types.Block, error) {
			if h == canonHash {
				return canonBlock, nil
			}
			if h == forkHash {
				return forkBlock, nil
			}
			return nil, nil
		},
	}
	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. {"blockNumber": "0x64"} -> archive call at block 100.
	res, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`","data":"0x70a08231"},{"blockNumber":"0x64"}]}`)
	if errObj != nil || string(res) != `"0xbb"` || be.callAtBlock != 100 {
		t.Fatalf("eth_call({blockNumber:0x64}) = (%s, %+v) blk=%d, want 0xbb at 100", res, errObj, be.callAtBlock)
	}

	// 2. {"blockHash": canonHash, "requireCanonical": true} -> validated canonical block 100.
	be.callAtBlock = 0
	res, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":2,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`","data":"0x70a08231"},{"blockHash":"`+canonHashHex+`","requireCanonical":true}]}`)
	if errObj != nil || string(res) != `"0xbb"` || be.callAtBlock != 100 {
		t.Fatalf("eth_call({blockHash:canon}) = (%s, %+v) blk=%d, want 0xbb at 100", res, errObj, be.callAtBlock)
	}

	// 3. Unknown blockHash -> error.
	unknownHash := "0x" + strings.Repeat("ff", 32)
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":3,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`"},{"blockHash":"`+unknownHash+`"}]}`); errObj == nil {
		t.Fatal("expected error for unknown blockHash")
	}

	// 4. Non-canonical fork blockHash -> error.
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":4,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`"},{"blockHash":"`+forkHashHex+`","requireCanonical":true}]}`); errObj == nil {
		t.Fatal("expected error for non-canonical fork blockHash")
	}

	// 5. Conflicting {blockNumber, blockHash} -> -32602.
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":5,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`"},{"blockNumber":"0x64","blockHash":"`+canonHashHex+`"}]}`); errObj == nil || errObj.Code != -32602 {
		t.Fatalf("expected -32602 for conflicting selector, got %+v", errObj)
	}

	// 6. Empty selector object {} -> -32602.
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":6,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`"},{}]}`); errObj == nil || errObj.Code != -32602 {
		t.Fatalf("expected -32602 for empty selector, got %+v", errObj)
	}

	// 6b. eth_getTransactionCount validates EIP-1898 blockHash selectors (unknown/non-canonical rejected).
	if res, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":61,"method":"eth_getTransactionCount","params":["`+freezeContractAddr20+`",{"blockHash":"`+canonHashHex+`"}]}`); errObj != nil || string(res) != `"0x0"` {
		t.Fatalf("eth_getTransactionCount(canon blockHash) = (%s, %+v), want \"0x0\"", res, errObj)
	}
	if res, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":62,"method":"eth_getTransactionCount","params":["`+freezeContractAddr20+`",{"blockNumber":"0x64"}]}`); errObj != nil || string(res) != `"0x0"` {
		t.Fatalf("eth_getTransactionCount(blockNumber) = (%s, %+v), want \"0x0\"", res, errObj)
	}
	if res, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":63,"method":"eth_getTransactionCount","params":["`+freezeContractAddr20+`"]}`); errObj != nil || string(res) != `"0x0"` {
		t.Fatalf("eth_getTransactionCount(omitted block) = (%s, %+v), want \"0x0\"", res, errObj)
	}
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":64,"method":"eth_getTransactionCount","params":["`+freezeContractAddr20+`",{"blockHash":"`+unknownHash+`"}]}`); errObj == nil {
		t.Fatal("eth_getTransactionCount expected error for unknown blockHash")
	}
	if _, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":65,"method":"eth_getTransactionCount","params":["`+freezeContractAddr20+`",{"blockHash":"`+forkHashHex+`"}]}`); errObj == nil {
		t.Fatal("eth_getTransactionCount expected error for non-canonical fork blockHash")
	}

	// 7. Mid-call reorg after initial canonical check must be rejected (Defect 11).
	var reorged atomic.Bool
	reorgBe := &midCallReorgBackend{
		callContextStubBackend: callContextStubBackend{
			stubBackend: stubBackend{
				blockNumber:  200,
				callAtResult: []byte{0xbb},
				balanceAt:    99,
				getBlockByNumber: func(num uint64) (*types.Block, error) {
					if num == 100 {
						if reorged.Load() {
							return forkBlock, nil
						}
						return canonBlock, nil
					}
					return nil, nil
				},
			},
			getBlockByHashFn: func(h common.Hash) (*types.Block, error) {
				if h == canonHash {
					return canonBlock, nil
				}
				return nil, nil
			},
		},
		onCallAt: func() { reorged.Store(true) },
	}
	reorgSrv := jsonrpc.NewServer(reorgBe, 0)
	defer reorgSrv.Stop()
	reorgTS := httptest.NewServer(reorgSrv.Handler())
	defer reorgTS.Close()

	_, errObj = postRPC(t, reorgTS.URL, `{"jsonrpc":"2.0","id":7,"method":"eth_call","params":[{"to":"`+freezeContractAddr20+`","data":"0x70a08231"},{"blockHash":"`+canonHashHex+`"}]}`)
	if errObj == nil || !strings.Contains(errObj.Message, "no longer canonical") {
		t.Fatalf("expected mid-call reorg rejection for eth_call, got %+v", errObj)
	}
	reorged.Store(false)
	_, errObj = postRPC(t, reorgTS.URL, `{"jsonrpc":"2.0","id":8,"method":"eth_getBalance","params":["`+freezeContractAddr20+`",{"blockHash":"`+canonHashHex+`"}]}`)
	if errObj == nil || !strings.Contains(errObj.Message, "no longer canonical") {
		t.Fatalf("expected mid-call reorg rejection for eth_getBalance, got %+v", errObj)
	}
}

type midCallReorgBackend struct {
	callContextStubBackend
	onCallAt func()
}

func (b *midCallReorgBackend) CallAtContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNum uint64) ([]byte, error) {
	if b.onCallAt != nil {
		b.onCallAt()
	}
	return b.stubBackend.CallAtContext(ctx, from, to, data, value, blockNum)
}

func (b *midCallReorgBackend) GetBalanceAtContext(ctx context.Context, addr common.Address, blockNum uint64) (int64, error) {
	if b.onCallAt != nil {
		b.onCallAt()
	}
	return b.stubBackend.GetBalanceAtContext(ctx, addr, blockNum)
}

// ── API-08: eth_getFilterLogs honors ctx and MaxResponseBytes (-32003) ──────

type logsCtxFilterBackend struct {
	stubBackend
	seenMaxBytes atomic.Int64
	seenCanceled atomic.Bool
}

var _ jsonrpc.LogsContextBackend = (*logsCtxFilterBackend)(nil)

func (b *logsCtxFilterBackend) GetLogsContext(ctx context.Context, filter jsonrpc.LogFilter) ([]*jsonrpc.RPCLog, error) {
	b.seenMaxBytes.Store(int64(filter.MaxResponseBytes))
	if err := ctx.Err(); err != nil {
		b.seenCanceled.Store(true)
		return nil, err
	}
	if filter.MaxResponseBytes > 0 && filter.MaxResponseBytes <= 2048 {
		return nil, jsonrpc.ErrResponseTooLarge
	}
	return []*jsonrpc.RPCLog{}, nil
}

func TestAPI08_GetFilterLogsHonorsContextAndMaxResponseBytes(t *testing.T) {
	be := &logsCtxFilterBackend{stubBackend: stubBackend{blockNumber: 100}}
	srv := jsonrpc.NewServerWithOptions(be, 0, jsonrpc.ServerOptions{MaxResponseSize: 1024})
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Create log filter over HTTP.
	rawID, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":1,"method":"eth_newFilter","params":[{"fromBlock":"0x64","toBlock":"0x64"}]}`)
	if errObj != nil {
		t.Fatalf("eth_newFilter error: %+v", errObj)
	}
	var filterID string
	if err := json.Unmarshal(rawID, &filterID); err != nil {
		t.Fatal(err)
	}

	// eth_getFilterLogs must pass MaxResponseBytes=1024 and surface -32003.
	_, errObj = postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":2,"method":"eth_getFilterLogs","params":["`+filterID+`"]}`)
	if errObj == nil || errObj.Code != -32003 {
		t.Fatalf("eth_getFilterLogs expected -32003, got %+v", errObj)
	}
	if got := be.seenMaxBytes.Load(); got != 1024 {
		t.Fatalf("GetLogsContext MaxResponseBytes = %d, want 1024", got)
	}

	// Direct EthAPI call with canceled ctx must abort with context.Canceled.
	fm := jsonrpc.NewFilterManager(be)
	id, err := fm.NewLogFilter(jsonrpc.LogFilter{})
	if err != nil {
		t.Fatal(err)
	}
	eth := jsonrpc.NewEthAPIWithOptions(be, fm, jsonrpc.DefaultLogQueryLimits(), 4096)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := eth.GetFilterLogs(ctx, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetFilterLogs(canceled) err = %v, want context.Canceled", err)
	}
	if !be.seenCanceled.Load() {
		t.Fatal("expected GetLogsContext to observe canceled ctx")
	}
}

// ── API-20: Server.Stop() idempotency & prompt WS connection teardown ───────

func TestAPI20_ServerStopIdempotentWithoutStartAndClosesActiveWS(t *testing.T) {
	// 1. Stop() safe & idempotent even when Start() was never called.
	srvUnstarted := jsonrpc.NewServer(&stubBackend{}, 0)
	if err := srvUnstarted.Stop(); err != nil {
		t.Fatalf("first Stop() without Start(): %v", err)
	}
	if err := srvUnstarted.Stop(); err != nil {
		t.Fatalf("second Stop() without Start(): %v", err)
	}

	// 2. Active WebSocket connection closes promptly (<1s) when srv.Stop() runs.
	be := &wsTestBackend{}
	srv := jsonrpc.NewServer(be, 0)
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	addr := srv.ListenAddr()
	if addr == "" {
		t.Fatal("empty ListenAddr after Start")
	}
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+addr, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer conn.Close()

	// Establish an active subscription so reader + writerLoop are both running.
	if err := conn.WriteMessage(websocket.TextMessage, rpcMsg("eth_subscribe", []any{"newHeads"})); err != nil {
		t.Fatalf("ws subscribe write: %v", err)
	}
	resp := readWSMsg(t, conn)
	if _, ok := resp["result"].(string); !ok {
		t.Fatalf("expected subscription ID, got %v", resp)
	}

	readErrCh := make(chan error, 1)
	go func() {
		_, _, err := conn.ReadMessage()
		readErrCh <- err
	}()

	start := time.Now()
	if err := srv.Stop(); err != nil {
		t.Fatalf("srv.Stop: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("srv.Stop took %v, expected prompt shutdown < 1s", elapsed)
	}
	select {
	case err := <-readErrCh:
		if err == nil {
			t.Fatal("expected WS ReadMessage error after srv.Stop()")
		}
	case <-time.After(time.Second):
		t.Fatal("WS connection did not close within 1s after srv.Stop()")
	}

	// Second Stop() remains idempotent.
	if err := srv.Stop(); err != nil {
		t.Fatalf("second srv.Stop: %v", err)
	}

	// 3. Defect 7: WS reader blocked inside blocking rate-limiter permit wait unblocks promptly on Stop().
	rlCfg := ratelimit.DefaultConfig()
	rlCfg.APINonBlocking = false
	rlCfg.HTTPRules = []ratelimit.Rule{
		{Component: ratelimit.JSONRPCComponentName, Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"},
	}
	rlMgr, err := ratelimit.NewManager(rlCfg)
	if err != nil {
		t.Fatalf("ratelimit.NewManager: %v", err)
	}
	rlSrv := jsonrpc.NewServerWithOptions(&wsTestBackend{}, 0, jsonrpc.ServerOptions{
		RateLimiter: rlMgr,
	})
	if err := rlSrv.Start(); err != nil {
		t.Fatalf("rlSrv.Start: %v", err)
	}
	rlConn, _, err := websocket.DefaultDialer.Dial("ws://"+rlSrv.ListenAddr(), nil)
	if err != nil {
		t.Fatalf("rl ws dial: %v", err)
	}
	defer rlConn.Close()

	// Hold the single GlobalPreemptible permit so the WS message's AcquireJSONRPC blocks.
	holdRelease, _, ok := rlMgr.AcquireJSONRPC(context.Background(), "127.0.0.1")
	if !ok {
		t.Fatal("failed to acquire test permit")
	}
	defer func() {
		if holdRelease != nil {
			holdRelease()
		}
	}()

	// Send a WS message that will block inside AcquireJSONRPC(sm.lifecycleCtx(), ...).
	if err := rlConn.WriteMessage(websocket.TextMessage, rpcMsg("eth_subscribe", []any{"newHeads"})); err != nil {
		t.Fatalf("rl ws write: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	stopStart := time.Now()
	if err := rlSrv.Stop(); err != nil {
		t.Fatalf("rlSrv.Stop: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > time.Second {
		t.Fatalf("rlSrv.Stop blocked for %v while WS reader waited on rate limiter", elapsed)
	}

	// Note: pre-dial WS handshake rate-limiter cancellation is tested deterministically
	// (without sleep, asserting HTTP 503 and rate-limiter rejection metrics) in
	// TestAPI20_WSHandshakeRateLimitCancelledOnStopDeterministic.

	// 4. Defect 8: End-to-end WS post-unsubscribe silence under continuous notify blasts.
	wsBe := &wsTestBackend{}
	wsSrv := jsonrpc.NewServer(wsBe, 0)
	if err := wsSrv.Start(); err != nil {
		t.Fatalf("wsSrv.Start: %v", err)
	}
	defer wsSrv.Stop()
	wsConn, _, err := websocket.DefaultDialer.Dial("ws://"+wsSrv.ListenAddr(), nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer wsConn.Close()

	if err := wsConn.WriteMessage(websocket.TextMessage, rpcMsg("eth_subscribe", []any{"newHeads"})); err != nil {
		t.Fatal(err)
	}
	subResp := readWSMsg(t, wsConn)
	subID := subResp["result"].(string)

	stopBlast := make(chan struct{})
	blastDone := make(chan struct{})
	go func() {
		defer close(blastDone)
		for i := uint64(1); ; i++ {
			select {
			case <-stopBlast:
				return
			default:
				wsBe.injectBlock(makeBlock(i))
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Receive at least one push before unsubscribing.
	_ = readWSMsg(t, wsConn)

	// Send unsubscribe and read until we observe its response (id=1, result=true).
	if err := wsConn.WriteMessage(websocket.TextMessage, rpcMsg("eth_unsubscribe", []any{subID})); err != nil {
		t.Fatal(err)
	}
	for {
		msg := readWSMsg(t, wsConn)
		if msg["method"] == "eth_subscription" {
			continue
		}
		if msg["result"] != true {
			t.Fatalf("expected eth_unsubscribe true, got %v", msg)
		}
		break
	}

	// After eth_unsubscribe response is received, zero further pushes may arrive even while blocks keep arriving.
	wsConn.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	_, extra, err := wsConn.ReadMessage()
	wsConn.SetReadDeadline(time.Time{})
	close(stopBlast)
	<-blastDone
	if err == nil {
		t.Fatalf("received push frame after eth_unsubscribe returned true: %s", extra)
	}
}

// ── API-23 & API-42: TraceCallMultiBackend, Parity stateDiff, TraceResolvedTxBackend ──

type multiTraceMockBackend struct {
	stubBackend
	multiCalls    atomic.Int32
	resolvedCalls atomic.Int32
	legacyTxCalls atomic.Int32
	legacyCallCnt atomic.Int32

	gotPinnedBlocks []uint64
	gotWantTrace    bool
	gotWantDiff     bool

	multiOutput []byte
	multiTrace  interface{}
	multiDiff   interface{}

	gotResolvedHash  common.Hash
	gotResolvedBlock *types.Block
	gotResolvedIdx   int
}

var (
	_ jsonrpc.TraceCallMultiBackend  = (*multiTraceMockBackend)(nil)
	_ jsonrpc.TraceResolvedTxBackend = (*multiTraceMockBackend)(nil)
)

func (b *multiTraceMockBackend) TraceCallContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	b.legacyCallCnt.Add(1)
	return b.stubBackend.TraceCallContext(ctx, from, to, data, value, blockNumber, cfg)
}

func (b *multiTraceMockBackend) TraceCallMultiContext(ctx context.Context, from, to *common.Address, data []byte, value int64, blockNumber *uint64, wantTrace, wantStateDiff bool, cfg *tracers.TraceConfig) ([]byte, interface{}, interface{}, error) {
	b.multiCalls.Add(1)
	b.gotWantTrace = wantTrace
	b.gotWantDiff = wantStateDiff
	if blockNumber != nil {
		b.gotPinnedBlocks = append(b.gotPinnedBlocks, *blockNumber)
	}
	return b.multiOutput, b.multiTrace, b.multiDiff, nil
}

func (b *multiTraceMockBackend) TraceTransactionContext(ctx context.Context, hash common.Hash, cfg *tracers.TraceConfig) (interface{}, error) {
	b.legacyTxCalls.Add(1)
	return b.stubBackend.TraceTransactionContext(ctx, hash, cfg)
}

func (b *multiTraceMockBackend) TraceResolvedTransactionContext(ctx context.Context, hash common.Hash, block *types.Block, txIndex int, cfg *tracers.TraceConfig) (interface{}, error) {
	b.resolvedCalls.Add(1)
	b.gotResolvedHash = hash
	b.gotResolvedBlock = block
	b.gotResolvedIdx = txIndex
	return b.traceResult, nil
}

func TestAPI23_TraceCallSinglePassOutputAndParityStateDiff(t *testing.T) {
	slotCreated := "0x0000000000000000000000000000000000000000000000000000000000000001"
	slotModified := "0x0000000000000000000000000000000000000000000000000000000000000002"
	slotCleared := "0x0000000000000000000000000000000000000000000000000000000000000003"
	valZero := "0x0000000000000000000000000000000000000000000000000000000000000000"
	valA := "0x00000000000000000000000000000000000000000000000000000000000000aa"
	valB := "0x00000000000000000000000000000000000000000000000000000000000000bb"
	// Realistic 21-byte TRON addresses as emitted by vm/tracers/prestate.go.
	addrMod := "0x410000000000000000000000000000000000000001"
	addrCreated := "0x410000000000000000000000000000000000000002"
	addrDeleted := "0x410000000000000000000000000000000000000003"

	prestateDiff := tracers.PrestateDiffResult{
		Pre: map[string]*tracers.PrestateAccount{
			addrMod: { // modified balance + code + storage (0->X, X->Y, X->0)
				Balance: "0x100",
				Code:    "0x6001",
				Storage: map[string]string{
					slotModified: valA,
					slotCleared:  valA,
				},
			},
			addrDeleted: { // self-destructed
				Balance: "0x50",
				Code:    "0x6003",
				Storage: map[string]string{slotCreated: valA},
			},
		},
		Post: map[string]*tracers.PrestateAccount{
			addrMod: {
				Balance: "0x200",
				Code:    "0x6002",
				Storage: map[string]string{
					slotCreated:  valB,
					slotModified: valB,
				},
			},
			addrCreated: { // created
				Balance: "0x77",
				Code:    "0x60ff",
				Storage: map[string]string{slotCreated: valA},
			},
		},
	}

	be := &multiTraceMockBackend{
		stubBackend: stubBackend{blockNumber: 555, traceResult: prestateDiff},
		multiOutput: []byte{0x00, 0x00, 0x00, 0x2a},
		multiTrace: []tracers.FlatCallFrame{{
			Action:       tracers.FlatCallAction{CallType: "call", Input: "0xabcd"},
			Result:       &tracers.FlatCallResult{GasUsed: "0x52", Output: "0x0000002a"},
			TraceAddress: []int{},
			Type:         "call",
		}},
		multiDiff: prestateDiff,
	}
	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Combined ["trace", "stateDiff"] at "latest" executes TVM ONCE at pinned block 555.
	raw, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":1,"method":"trace_call","params":[{"to":"`+freezeContractAddr20+`","data":"0xabcd"},["trace","stateDiff"],"latest"]}`)
	if errObj != nil {
		t.Fatalf("trace_call combined error: %+v", errObj)
	}
	if be.multiCalls.Load() != 1 || be.legacyCallCnt.Load() != 0 {
		t.Fatalf("expected 1 single-pass TraceCallMultiContext call (0 legacy), got multi=%d legacy=%d", be.multiCalls.Load(), be.legacyCallCnt.Load())
	}
	if len(be.gotPinnedBlocks) != 1 || be.gotPinnedBlocks[0] != 555 {
		t.Fatalf("expected pinned block 555, got %v", be.gotPinnedBlocks)
	}

	var combined map[string]any
	if err := json.Unmarshal(raw, &combined); err != nil {
		t.Fatalf("unmarshal combined: %v", err)
	}
	if combined["output"] != "0x0000002a" {
		t.Fatalf("combined output = %v, want 0x0000002a", combined["output"])
	}
	sd, ok := combined["stateDiff"].(map[string]any)
	if !ok {
		t.Fatalf("stateDiff = %T %v, want Parity object", combined["stateDiff"], combined["stateDiff"])
	}
	// Verify modified existing account addrMod: all storage changes use {"*": {from, to}}
	acc1 := sd[addrMod].(map[string]any)
	if acc1["nonce"] != "=" {
		t.Fatalf("acc1 nonce = %v, want =", acc1["nonce"])
	}
	balStar := acc1["balance"].(map[string]any)["*"].(map[string]any)
	if balStar["from"] != "0x100" || balStar["to"] != "0x200" {
		t.Fatalf("acc1 balance diff = %v", acc1["balance"])
	}
	codeStar := acc1["code"].(map[string]any)["*"].(map[string]any)
	if codeStar["from"] != "0x6001" || codeStar["to"] != "0x6002" {
		t.Fatalf("acc1 code diff = %v", acc1["code"])
	}
	st1 := acc1["storage"].(map[string]any)
	createdStar := st1[slotCreated].(map[string]any)["*"].(map[string]any)
	if createdStar["from"] != valZero || createdStar["to"] != valB {
		t.Fatalf("slotCreated = %v, want * {from:%s, to:%s}", st1[slotCreated], valZero, valB)
	}
	modStar := st1[slotModified].(map[string]any)["*"].(map[string]any)
	if modStar["from"] != valA || modStar["to"] != valB {
		t.Fatalf("slotModified = %v", st1[slotModified])
	}
	clearedStar := st1[slotCleared].(map[string]any)["*"].(map[string]any)
	if clearedStar["from"] != valA || clearedStar["to"] != valZero {
		t.Fatalf("slotCleared = %v, want * {from:%s, to:%s}", st1[slotCleared], valA, valZero)
	}
	// Verify created account addrCreated uses "+"
	acc2 := sd[addrCreated].(map[string]any)
	if acc2["balance"].(map[string]any)["+"] != "0x77" || acc2["code"].(map[string]any)["+"] != "0x60ff" || acc2["nonce"].(map[string]any)["+"] != "0x0" {
		t.Fatalf("acc2 created diff = %v", acc2)
	}
	if acc2["storage"].(map[string]any)[slotCreated].(map[string]any)["+"] != valA {
		t.Fatalf("acc2 created storage = %v", acc2["storage"])
	}
	// Verify deleted account addrDeleted uses "-"
	acc3 := sd[addrDeleted].(map[string]any)
	if acc3["balance"].(map[string]any)["-"] != "0x50" || acc3["code"].(map[string]any)["-"] != "0x6003" || acc3["nonce"].(map[string]any)["-"] != "0x0" {
		t.Fatalf("acc3 deleted diff = %v", acc3)
	}
	if acc3["storage"].(map[string]any)[slotCreated].(map[string]any)["-"] != valA {
		t.Fatalf("acc3 deleted storage = %v", acc3["storage"])
	}

	// 2. ["stateDiff"]-only call STILL captures actual non-empty output bytes.
	rawSD, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":2,"method":"trace_call","params":[{"to":"`+freezeContractAddr20+`","data":"0xabcd"},["stateDiff"],"latest"]}`)
	if errObj != nil {
		t.Fatalf("trace_call stateDiff-only error: %+v", errObj)
	}
	var sdOnly map[string]any
	if err := json.Unmarshal(rawSD, &sdOnly); err != nil {
		t.Fatal(err)
	}
	if sdOnly["output"] != "0x0000002a" {
		t.Fatalf("stateDiff-only output = %v, want 0x0000002a", sdOnly["output"])
	}
	if be.gotWantTrace || !be.gotWantDiff {
		t.Fatalf("expected wantTrace=false wantStateDiff=true, got %v/%v", be.gotWantTrace, be.gotWantDiff)
	}

	// 3. debug_traceCall with prestateTracer remains untouched ({pre, post} schema).
	rawDebug, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":3,"method":"debug_traceCall","params":[{"to":"`+freezeContractAddr20+`","data":"0xabcd"},"latest",{"tracer":"prestateTracer","tracerConfig":{"diffMode":true}}]}`)
	if errObj != nil {
		t.Fatalf("debug_traceCall error: %+v", errObj)
	}
	var debugObj map[string]any
	if err := json.Unmarshal(rawDebug, &debugObj); err != nil {
		t.Fatal(err)
	}
	if _, hasPre := debugObj["pre"]; !hasPre {
		t.Fatalf("debug_traceCall prestateTracer must keep {pre, post} schema, got %s", rawDebug)
	}

	// 4. Fallback backend (without TraceCallMultiBackend) pins "latest" once so both
	// calls see the identical head height even if BlockNumber() advances mid-request,
	// and still converts prestateDiff into Parity stateDiff schema.
	var movingHead atomic.Uint64
	movingHead.Store(900)
	var seenFallbackBlocks []uint64
	fb := &movingHeadFallbackBackend{
		stubBackend: stubBackend{
			traceResult: prestateDiff,
		},
		head:   &movingHead,
		frames: be.multiTrace.([]tracers.FlatCallFrame),
		diff:   prestateDiff,
		onCall: func(bn *uint64) {
			if bn != nil {
				seenFallbackBlocks = append(seenFallbackBlocks, *bn)
			}
			movingHead.Add(1) // advance head between trace and stateDiff!
		},
	}
	fbSrv := traceServer(t, fb)
	rawFB, errObj := postRPC(t, fbSrv.URL, `{"jsonrpc":"2.0","id":4,"method":"trace_call","params":[{"to":"`+freezeContractAddr20+`","data":"0xabcd"},["trace","stateDiff"],"latest"]}`)
	if errObj != nil {
		t.Fatalf("fallback trace_call error: %+v", errObj)
	}
	if len(seenFallbackBlocks) != 2 || seenFallbackBlocks[0] != 900 || seenFallbackBlocks[1] != 900 {
		t.Fatalf("fallback trace_call blocks = %v, want [900, 900] pinned", seenFallbackBlocks)
	}
	var fbRes map[string]any
	if err := json.Unmarshal(rawFB, &fbRes); err != nil {
		t.Fatal(err)
	}
	if fbSD, ok := fbRes["stateDiff"].(map[string]any); !ok || fbSD[addrCreated] == nil {
		t.Fatalf("fallback trace_call stateDiff must use Parity schema, got %s", rawFB)
	}
}

type movingHeadFallbackBackend struct {
	stubBackend
	head   *atomic.Uint64
	frames []tracers.FlatCallFrame
	diff   tracers.PrestateDiffResult
	onCall func(bn *uint64)
}

func (b *movingHeadFallbackBackend) BlockNumber() uint64 { return b.head.Load() }

func (b *movingHeadFallbackBackend) TraceCallContext(_ context.Context, _, _ *common.Address, _ []byte, _ int64, blockNumber *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	if b.onCall != nil {
		b.onCall(blockNumber)
	}
	if cfg != nil && cfg.Tracer != nil && *cfg.Tracer == "prestateTracer" {
		return b.diff, nil
	}
	return b.frames, nil
}

func TestAPI42_TraceTransactionUsesResolvedBackendWithoutDuplicateLookup(t *testing.T) {
	from := common.Address{0x41, 0x01}
	contractAddr := common.Address{0x41, 0x03}
	vmTx := makeTestTriggerTx(t, from, contractAddr)
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 42, Timestamp: 1_700_000_000_000},
		},
		Transactions: []*corepb.Transaction{vmTx.Proto()},
	})

	frames := []tracers.FlatCallFrame{{
		Action:       tracers.FlatCallAction{CallType: "call", Input: "0xdeadbeef"},
		Result:       &tracers.FlatCallResult{GasUsed: "0x100", Output: "0x01"},
		TraceAddress: []int{},
		Type:         "call",
	}}
	be := &multiTraceMockBackend{
		stubBackend: stubBackend{
			blockNumber: 42,
			block:       blk,
			txBlock:     blk,
			tx:          vmTx.Proto(),
			txIndex:     0,
			traceResult: frames,
		},
	}
	ts := traceServer(t, be)
	txHash := "0x" + vmTx.Hash().Hex()
	rawRes, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":1,"method":"trace_transaction","params":["`+txHash+`"]}`)
	if errObj != nil {
		t.Fatalf("trace_transaction error: %+v", errObj)
	}
	if be.resolvedCalls.Load() != 1 || be.legacyTxCalls.Load() != 0 {
		t.Fatalf("expected 1 TraceResolvedTransactionContext call and 0 legacy calls, got %d/%d",
			be.resolvedCalls.Load(), be.legacyTxCalls.Load())
	}
	if be.gotResolvedHash != vmTx.Hash() || be.gotResolvedBlock != blk || be.gotResolvedIdx != 0 {
		t.Fatalf("resolved metadata mismatch: hash=%x blk=%v idx=%d", be.gotResolvedHash, be.gotResolvedBlock, be.gotResolvedIdx)
	}
	var out []tracers.FlatCallFrame
	if err := json.Unmarshal(rawRes, &out); err != nil || len(out) != 1 || *out[0].BlockNumber != 42 {
		t.Fatalf("unexpected trace_transaction output: %s (err=%v)", rawRes, err)
	}
}

// ── API-32 & API-33: Block & Tx fields (size, gasUsed, gasLimit, roots, 20B miner, r/s/v) ──

func TestAPI32_API33_BlockAndTransactionJavaParity(t *testing.T) {
	owner := common.Address{0x41, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0x01}
	recipient := common.Address{0x41, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	contract := common.Address{0x41, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd}

	makeSig := func(rSeed, sSeed, v byte) []byte {
		sig := make([]byte, 65)
		for i := 0; i < 32; i++ {
			sig[i] = rSeed
			sig[32+i] = sSeed
		}
		sig[64] = v
		return sig
	}

	transferParam, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    recipient[:],
		Amount:       500_000,
	})
	triggerParam, _ := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contract[:],
		CallValue:       123,
		Data:            []byte{0x12, 0x34, 0x56, 0x78},
	})
	createParam, _ := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress: owner[:],
		NewContract: &contractpb.SmartContract{
			Bytecode:  []byte{0x60, 0x80, 0x60, 0x40},
			CallValue: 45,
		},
	})

	txTransfer := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			FeeLimit: 0,
			Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: transferParam}},
		},
		Signature: [][]byte{makeSig(0x11, 0x22, 1)}, // v=1 -> 28 = 0x1c
	}
	txTrigger := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			FeeLimit: 100_000_000,
			Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: triggerParam}},
		},
		Signature: [][]byte{makeSig(0x33, 0x44, 27)}, // v=27 -> 0x1b
	}
	txCreate := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			FeeLimit: 200_000_000,
			Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_CreateSmartContract, Parameter: createParam}},
		},
		// Unsigned / empty signature -> v=0x00, r=0x00..00, s=0x00..00
	}

	txTrieRoot := common.BytesToHash(common.FromHex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	blockPB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:           77,
				Timestamp:        1_700_000_000_000,
				ParentHash:       common.FromHex("0x000000000000004c000000000000000000000000000000000000000000001234"),
				TxTrieRoot:       txTrieRoot[:],
				AccountStateRoot: common.FromHex("0x2222222222222222222222222222222222222222222222222222222222222222"),
				WitnessAddress:   owner[:],
			},
		},
		Transactions: []*corepb.Transaction{txTransfer, txTrigger, txCreate},
	}
	blk := types.NewBlockFromPB(blockPB)
	infos := []*corepb.TransactionInfo{
		{BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 0}},
		{BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 40_000}},
		{BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 90_000}},
	}
	wantSize := fmt.Sprintf("0x%x", proto.Size(blockPB))

	be := &stubBackend{
		blockNumber: 77,
		block:       blk,
		txBlock:     blk,
		tx:          txTrigger,
		txIndex:     1,
		txInfo:      infos[1],
		txInfos:     infos,
		gasPrice:    420,
	}
	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Check both fullTx=false and fullTx=true block fields.
	for _, fullTx := range []bool{false, true} {
		raw, errObj := postRPC(t, ts.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x4d",%v]}`, fullTx))
		if errObj != nil {
			t.Fatalf("eth_getBlockByNumber(fullTx=%v): %+v", fullTx, errObj)
		}
		var bObj map[string]any
		if err := json.Unmarshal(raw, &bObj); err != nil {
			t.Fatal(err)
		}
		if bObj["size"] != wantSize {
			t.Fatalf("size = %v, want %s", bObj["size"], wantSize)
		}
		if bObj["gasUsed"] != fmt.Sprintf("0x%x", 40_000+90_000) {
			t.Fatalf("gasUsed = %v, want 0x%x", bObj["gasUsed"], 40_000+90_000)
		}
		if bObj["gasLimit"] != fmt.Sprintf("0x%x", 300_000_000) {
			t.Fatalf("gasLimit = %v, want 0x%x", bObj["gasLimit"], 300_000_000)
		}
		if bObj["transactionsRoot"] != "0x"+txTrieRoot.Hex() {
			t.Fatalf("transactionsRoot = %v", bObj["transactionsRoot"])
		}
		if bObj["receiptsRoot"] != "0x"+strings.Repeat("00", 32) {
			t.Fatalf("receiptsRoot = %v", bObj["receiptsRoot"])
		}
		wantMiner := "0x" + hex.EncodeToString(owner[1:])
		if bObj["miner"] != wantMiner {
			t.Fatalf("miner = %v, want 20-byte %s", bObj["miner"], wantMiner)
		}

		if fullTx {
			txList := bObj["transactions"].([]any)
			if len(txList) != 3 {
				t.Fatalf("len(transactions) = %d, want 3", len(txList))
			}
			// Tx 0: TransferContract
			t0 := txList[0].(map[string]any)
			if t0["gas"] != "0x0" || t0["gasPrice"] != "0x1a4" || t0["v"] != "0x1c" ||
				t0["r"] != "0x"+strings.Repeat("11", 32) || t0["s"] != "0x"+strings.Repeat("22", 32) {
				t.Fatalf("transfer tx mismatch: %+v", t0)
			}
			// Tx 1: TriggerSmartContract
			t1 := txList[1].(map[string]any)
			if t1["gas"] != "0x9c40" || t1["gasPrice"] != "0x1a4" || t1["v"] != "0x1b" ||
				t1["r"] != "0x"+strings.Repeat("33", 32) || t1["s"] != "0x"+strings.Repeat("44", 32) {
				t.Fatalf("trigger tx mismatch: %+v", t1)
			}
			// Tx 2: CreateSmartContract (to == nil, unsigned v=0x00, value == "0x0" per Java JsonRpcApiUtil)
			t2 := txList[2].(map[string]any)
			if t2["to"] != nil || t2["value"] != "0x0" || t2["gas"] != "0x15f90" || t2["gasPrice"] != "0x1a4" || t2["v"] != "0x00" ||
				t2["r"] != "0x"+strings.Repeat("00", 32) || t2["s"] != "0x"+strings.Repeat("00", 32) || t2["input"] != "0x60806040" {
				t.Fatalf("create tx mismatch: %+v", t2)
			}
		}
	}

	// Verify eth_getTransactionByHash matches TriggerSmartContract fields.
	tx1Hash := "0x" + blk.Transactions()[1].Hash().Hex()
	rawTx, errObj := postRPC(t, ts.URL, `{"jsonrpc":"2.0","id":2,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`)
	if errObj != nil {
		t.Fatalf("eth_getTransactionByHash: %+v", errObj)
	}
	var txObj map[string]any
	if err := json.Unmarshal(rawTx, &txObj); err != nil {
		t.Fatal(err)
	}
	if txObj["gas"] != "0x9c40" || txObj["gasPrice"] != "0x1a4" || txObj["v"] != "0x1b" ||
		txObj["r"] != "0x"+strings.Repeat("33", 32) || txObj["s"] != "0x"+strings.Repeat("44", 32) {
		t.Fatalf("eth_getTransactionByHash mismatch: %+v", txObj)
	}

	// Defect 3: Genesis block 0 with Blackhole TransferContract (Amount = -9223372036854775808)
	// must format value as "0x8000000000000000" and compute identical gasPrice on fullTx and tx lookup.
	blackholeParam, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    recipient[:],
		Amount:       math.MinInt64, // -9223372036854775808
	})
	genesisTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: blackholeParam,
			}},
		},
	}
	genesisPB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         0,
				Timestamp:      1_529_891_469_000,
				WitnessAddress: owner[:],
			},
		},
		Transactions: []*corepb.Transaction{genesisTx},
	}
	genesisBlk := types.NewBlockFromPB(genesisPB)
	genBe := &stubBackend{
		blockNumber: 0,
		block:       genesisBlk,
		gasPrice:    420,
		txInfoErr:   errors.New("must not query tx infos for genesis block 0"),
	}
	genSrv := jsonrpc.NewServer(genBe, 0)
	defer genSrv.Stop()
	genTS := httptest.NewServer(genSrv.Handler())
	defer genTS.Close()

	rawGen, errObj := postRPC(t, genTS.URL, `{"jsonrpc":"2.0","id":3,"method":"eth_getBlockByNumber","params":["0x0",true]}`)
	if errObj != nil {
		t.Fatalf("eth_getBlockByNumber(0x0, true): %+v", errObj)
	}
	var genObj map[string]any
	if err := json.Unmarshal(rawGen, &genObj); err != nil {
		t.Fatal(err)
	}
	if genObj["miner"] != "0x"+strings.Repeat("00", 20) || genObj["gasUsed"] != "0x0" || genObj["gasLimit"] != "0x0" ||
		genObj["size"] != fmt.Sprintf("0x%x", proto.Size(genesisPB)) {
		t.Fatalf("genesis block mismatch: %+v", genObj)
	}
	genTx0 := genObj["transactions"].([]any)[0].(map[string]any)
	if genTx0["value"] != "0x8000000000000000" || genTx0["gasPrice"] != "0x1a4" || genTx0["gas"] != "0x0" {
		t.Fatalf("genesis blackhole tx mismatch: %+v", genTx0)
	}
	rawGenTx, errObj := postRPC(t, genTS.URL, `{"jsonrpc":"2.0","id":4,"method":"eth_getTransactionByBlockNumberAndIndex","params":["0x0","0x0"]}`)
	if errObj != nil {
		t.Fatalf("eth_getTransactionByBlockNumberAndIndex(0x0, 0x0): %+v", errObj)
	}
	var genTxLookup map[string]any
	if err := json.Unmarshal(rawGenTx, &genTxLookup); err != nil {
		t.Fatal(err)
	}
	if genTxLookup["value"] != "0x8000000000000000" || genTxLookup["gasPrice"] != genTx0["gasPrice"] {
		t.Fatalf("genesis tx lookup mismatch vs fullTx block: lookup=%+v block=%+v", genTxLookup, genTx0)
	}

	// Defect 2: Reorg / mismatched TransactionInfo validation & error propagation on block & tx lookups.
	t.Run("reorg_mismatched_tx_info_rejected", func(t *testing.T) {
		wrongHash := common.Hash{0xde, 0xad}
		mismatchedInfos := []*corepb.TransactionInfo{
			{Id: wrongHash.Bytes(), BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 1}},
			{Id: blk.Transactions()[1].Hash().Bytes(), BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 2}},
			{Id: blk.Transactions()[2].Hash().Bytes(), BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 3}},
		}
		badBlkSrv := jsonrpc.NewServer(&stubBackend{blockNumber: 77, block: blk, txInfos: mismatchedInfos, gasPrice: 420}, 0)
		defer badBlkSrv.Stop()
		badBlkTS := httptest.NewServer(badBlkSrv.Handler())
		defer badBlkTS.Close()

		if _, errObj := postRPC(t, badBlkTS.URL, `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil {
			t.Fatal("expected error when block txInfos have mismatched tx ID (reorg)")
		}
		if _, errObj := postRPC(t, badBlkTS.URL, `{"jsonrpc":"2.0","id":2,"method":"eth_getBlockByNumber","params":["0x4d",true]}`); errObj == nil {
			t.Fatal("expected error when fullTx block txInfos have mismatched tx ID (reorg)")
		}

		// Mismatched info count rejected.
		shortSrv := jsonrpc.NewServer(&stubBackend{blockNumber: 77, block: blk, txInfos: infos[:1], gasPrice: 420}, 0)
		defer shortSrv.Stop()
		shortTS := httptest.NewServer(shortSrv.Handler())
		defer shortTS.Close()
		if _, errObj := postRPC(t, shortTS.URL, `{"jsonrpc":"2.0","id":3,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil {
			t.Fatal("expected error when block txInfos count mismatches block txs")
		}

		// GetTransactionInfoByBlockNum error propagated.
		errSrv := jsonrpc.NewServer(&stubBackend{blockNumber: 77, block: blk, txInfoErr: errors.New("receipt db failed"), gasPrice: 420}, 0)
		defer errSrv.Stop()
		errTS := httptest.NewServer(errSrv.Handler())
		defer errTS.Close()
		if _, errObj := postRPC(t, errTS.URL, `{"jsonrpc":"2.0","id":4,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil || !strings.Contains(errObj.Message, "receipt db failed") {
			t.Fatalf("expected propagated GetTransactionInfoByBlockNum error, got %+v", errObj)
		}

		// Mismatched txInfo block number rejected in eth_getTransactionByHash.
		badTxSrv := jsonrpc.NewServer(&stubBackend{
			blockNumber: 77,
			tx:          txTrigger,
			txBlock:     blk,
			txIndex:     1,
			txInfo:      &corepb.TransactionInfo{Id: blk.Transactions()[1].Hash().Bytes(), BlockNumber: 999},
			gasPrice:    420,
		}, 0)
		defer badTxSrv.Stop()
		badTxTS := httptest.NewServer(badTxSrv.Handler())
		defer badTxTS.Close()
		if _, errObj := postRPC(t, badTxTS.URL, `{"jsonrpc":"2.0","id":5,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`); errObj == nil {
			t.Fatal("expected error when txInfo block number mismatches containing block")
		}

		// Same-height replacement block containing identical tx IDs (reorg between
		// block lookup and receipt lookup) must be caught by post-receipt canonical check.
		blkReplacement := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:           77,
					Timestamp:        1_700_000_099_000, // different hash at same height
					ParentHash:       make([]byte, 32),
					TxTrieRoot:       txTrieRoot[:],
					AccountStateRoot: make([]byte, 32),
					WitnessAddress:   owner[:],
				},
			},
			Transactions: []*corepb.Transaction{txTransfer, txTrigger, txCreate},
		})
		if blkReplacement.Hash() == blk.Hash() {
			t.Fatal("expected distinct replacement block hash")
		}
		replacementInfos := []*corepb.TransactionInfo{
			{Id: blk.Transactions()[0].Hash().Bytes(), BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 999}},
			{Id: blk.Transactions()[1].Hash().Bytes(), BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 88888}},
			{Id: blk.Transactions()[2].Hash().Bytes(), BlockNumber: 77, Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 77777}},
		}
		var blockSwitched atomic.Bool
		reorgBlkBe := &sameHeightReceiptReorgBackend{
			stubBackend: stubBackend{
				blockNumber: 77,
				gasPrice:    420,
				getBlockByNumber: func(num uint64) (*types.Block, error) {
					if num == 77 {
						if blockSwitched.Load() {
							return blkReplacement, nil
						}
						return blk, nil
					}
					return nil, nil
				},
			},
			onFetchInfos: func() []*corepb.TransactionInfo {
				blockSwitched.Store(true)
				return replacementInfos
			},
		}
		reorgBlkSrv := jsonrpc.NewServer(reorgBlkBe, 0)
		defer reorgBlkSrv.Stop()
		reorgBlkTS := httptest.NewServer(reorgBlkSrv.Handler())
		defer reorgBlkTS.Close()

		if _, errObj := postRPC(t, reorgBlkTS.URL, `{"jsonrpc":"2.0","id":6,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil {
			t.Fatal("expected error when same-height reorg replaces block with identical txs (hashesOnly)")
		}
		blockSwitched.Store(false)
		if _, errObj := postRPC(t, reorgBlkTS.URL, `{"jsonrpc":"2.0","id":7,"method":"eth_getBlockByNumber","params":["0x4d",true]}`); errObj == nil {
			t.Fatal("expected error when same-height reorg replaces block with identical txs (fullTx)")
		}

		var txSwitched atomic.Bool
		reorgTxBe := &sameHeightReceiptReorgBackend{
			stubBackend: stubBackend{
				blockNumber: 77,
				tx:          txTrigger,
				txBlock:     blk,
				txIndex:     1,
				gasPrice:    420,
				getBlockByNumber: func(num uint64) (*types.Block, error) {
					if num == 77 {
						if txSwitched.Load() {
							return blkReplacement, nil
						}
						return blk, nil
					}
					return nil, nil
				},
			},
			onFetchInfo: func() *corepb.TransactionInfo {
				txSwitched.Store(true)
				return replacementInfos[1]
			},
		}
		reorgTxSrv := jsonrpc.NewServer(reorgTxBe, 0)
		defer reorgTxSrv.Stop()
		reorgTxTS := httptest.NewServer(reorgTxSrv.Handler())
		defer reorgTxTS.Close()
		if _, errObj := postRPC(t, reorgTxTS.URL, `{"jsonrpc":"2.0","id":8,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`); errObj == nil {
			t.Fatal("expected error when same-height reorg replaces tx block with identical tx ID")
		}

		// (a) (nil, nil) receipt lookup followed by same-height replacement must still be rejected.
		var nilReorgSwitched atomic.Bool
		nilReorgBlkBe := &sameHeightReceiptReorgBackend{
			stubBackend: stubBackend{
				blockNumber: 77,
				tx:          txTrigger,
				txBlock:     blk,
				txIndex:     1,
				gasPrice:    420,
				getBlockByNumber: func(num uint64) (*types.Block, error) {
					if num == 77 {
						if nilReorgSwitched.Load() {
							return blkReplacement, nil
						}
						return blk, nil
					}
					return nil, nil
				},
			},
			onFetchInfos: func() []*corepb.TransactionInfo {
				nilReorgSwitched.Store(true)
				return nil
			},
			onFetchInfo: func() *corepb.TransactionInfo {
				nilReorgSwitched.Store(true)
				return nil
			},
		}
		nilReorgSrv := jsonrpc.NewServer(nilReorgBlkBe, 0)
		defer nilReorgSrv.Stop()
		nilReorgTS := httptest.NewServer(nilReorgSrv.Handler())
		defer nilReorgTS.Close()
		if _, errObj := postRPC(t, nilReorgTS.URL, `{"jsonrpc":"2.0","id":81,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil {
			t.Fatal("expected error when nil receipt lookup is followed by same-height replacement (hashesOnly)")
		}
		nilReorgSwitched.Store(false)
		if _, errObj := postRPC(t, nilReorgTS.URL, `{"jsonrpc":"2.0","id":82,"method":"eth_getBlockByNumber","params":["0x4d",true]}`); errObj == nil {
			t.Fatal("expected error when nil receipt lookup is followed by same-height replacement (fullTx)")
		}
		nilReorgSwitched.Store(false)
		if _, errObj := postRPC(t, nilReorgTS.URL, `{"jsonrpc":"2.0","id":83,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`); errObj == nil {
			t.Fatal("expected error when nil tx receipt lookup is followed by same-height replacement")
		}

		// (b) Fork-switch head rewind: receipt lookup returns (nil, nil) and
		// GetBlockByNumber subsequently returns "block 77 not found" -> must reject.
		var rewound atomic.Bool
		rewindBe := &sameHeightReceiptReorgBackend{
			stubBackend: stubBackend{
				blockNumber: 77,
				tx:          txTrigger,
				txBlock:     blk,
				txIndex:     1,
				gasPrice:    420,
				getBlockByNumber: func(num uint64) (*types.Block, error) {
					if num == 77 {
						if rewound.Load() {
							return nil, fmt.Errorf("block %d not found", num)
						}
						return blk, nil
					}
					return nil, nil
				},
			},
			onFetchInfos: func() []*corepb.TransactionInfo {
				rewound.Store(true)
				return nil
			},
			onFetchInfo: func() *corepb.TransactionInfo {
				rewound.Store(true)
				return nil
			},
		}
		rewindSrv := jsonrpc.NewServer(rewindBe, 0)
		defer rewindSrv.Stop()
		rewindTS := httptest.NewServer(rewindSrv.Handler())
		defer rewindTS.Close()
		if _, errObj := postRPC(t, rewindTS.URL, `{"jsonrpc":"2.0","id":84,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil {
			t.Fatal("expected error when fork-switch rewind makes block 77 not found")
		}
		rewound.Store(false)
		if _, errObj := postRPC(t, rewindTS.URL, `{"jsonrpc":"2.0","id":85,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`); errObj == nil {
			t.Fatal("expected error when fork-switch rewind makes tx block 77 not found")
		}

		// (c) A->B->A restoration across distinct slot timestamps caught via BlockTimeStamp check.
		abaInfos := []*corepb.TransactionInfo{
			{Id: blk.Transactions()[0].Hash().Bytes(), BlockNumber: 77, BlockTimeStamp: blkReplacement.Timestamp(), Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 999}},
			{Id: blk.Transactions()[1].Hash().Bytes(), BlockNumber: 77, BlockTimeStamp: blkReplacement.Timestamp(), Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 88888}},
			{Id: blk.Transactions()[2].Hash().Bytes(), BlockNumber: 77, BlockTimeStamp: blkReplacement.Timestamp(), Receipt: &corepb.ResourceReceipt{EnergyUsageTotal: 77777}},
		}
		abaSrv := jsonrpc.NewServer(&stubBackend{
			blockNumber: 77,
			block:       blk,
			tx:          txTrigger,
			txBlock:     blk,
			txIndex:     1,
			txInfo:      abaInfos[1],
			txInfos:     abaInfos,
			gasPrice:    420,
		}, 0)
		defer abaSrv.Stop()
		abaTS := httptest.NewServer(abaSrv.Handler())
		defer abaTS.Close()
		if _, errObj := postRPC(t, abaTS.URL, `{"jsonrpc":"2.0","id":86,"method":"eth_getBlockByNumber","params":["0x4d",false]}`); errObj == nil {
			t.Fatal("expected error when txInfo BlockTimeStamp mismatches block timestamp (A->B->A)")
		}
		if _, errObj := postRPC(t, abaTS.URL, `{"jsonrpc":"2.0","id":87,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`); errObj == nil {
			t.Fatal("expected error when txInfo BlockTimeStamp mismatches tx block timestamp (A->B->A)")
		}

		// (d) Signed fee_limit aggregation matching java-tron BlockResult.java: [-1, 100] -> "0x63".
		txNegFee := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  1_700_000_000_001,
				Expiration: 1_700_000_060_001,
				FeeLimit:   -1,
				Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: transferParam}},
			},
			Signature: txTransfer.Signature,
		}
		txPosFee := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  1_700_000_000_002,
				Expiration: 1_700_000_060_002,
				FeeLimit:   100,
				Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: transferParam}},
			},
			Signature: txTransfer.Signature,
		}
		signedFeeBlk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         78,
					Timestamp:      1_700_000_003_000,
					WitnessAddress: owner[:],
				},
			},
			Transactions: []*corepb.Transaction{txNegFee, txPosFee},
		})
		signedFeeSrv := jsonrpc.NewServer(&stubBackend{blockNumber: 78, block: signedFeeBlk, gasPrice: 420}, 0)
		defer signedFeeSrv.Stop()
		signedFeeTS := httptest.NewServer(signedFeeSrv.Handler())
		defer signedFeeTS.Close()
		for _, fullTx := range []bool{false, true} {
			raw, errObj := postRPC(t, signedFeeTS.URL, fmt.Sprintf(`{"jsonrpc":"2.0","id":88,"method":"eth_getBlockByNumber","params":["0x4e",%v]}`, fullTx))
			if errObj != nil {
				t.Fatalf("signed fee_limit block (fullTx=%v) error: %+v", fullTx, errObj)
			}
			var obj map[string]any
			if err := json.Unmarshal(raw, &obj); err != nil {
				t.Fatal(err)
			}
			if obj["gasLimit"] != "0x63" {
				t.Fatalf("signed fee_limit [-1, 100] fullTx=%v gasLimit = %v, want 0x63", fullTx, obj["gasLimit"])
			}
		}

		// GasPriceAt error falls back to backend.GasPrice() (matching Java Wallet.getEnergyFee).
		gpFallbackBe := &gasPriceAtErrBackend{
			stubBackend: stubBackend{
				blockNumber: 77,
				block:       blk,
				tx:          txTrigger,
				txBlock:     blk,
				txIndex:     1,
				txInfo:      infos[1],
				txInfos:     infos,
				gasPrice:    420,
			},
			gasPriceAtErr: errors.New("state root unavailable"),
		}
		gpSrv := jsonrpc.NewServer(gpFallbackBe, 0)
		defer gpSrv.Stop()
		gpTS := httptest.NewServer(gpSrv.Handler())
		defer gpTS.Close()

		gpTxRaw, errObj := postRPC(t, gpTS.URL, `{"jsonrpc":"2.0","id":9,"method":"eth_getTransactionByHash","params":["`+tx1Hash+`"]}`)
		if errObj != nil {
			t.Fatalf("eth_getTransactionByHash should fallback on GasPriceAt error, got %+v", errObj)
		}
		var gpTx map[string]any
		if err := json.Unmarshal(gpTxRaw, &gpTx); err != nil {
			t.Fatal(err)
		}
		if gpTx["gasPrice"] != "0x1a4" {
			t.Fatalf("fallback gasPrice = %v, want 0x1a4 (420)", gpTx["gasPrice"])
		}
		gpBlkRaw, errObj := postRPC(t, gpTS.URL, `{"jsonrpc":"2.0","id":10,"method":"eth_getBlockByNumber","params":["0x4d",true]}`)
		if errObj != nil {
			t.Fatalf("eth_getBlockByNumber(fullTx) should fallback on GasPriceAt error, got %+v", errObj)
		}
		var gpBlk map[string]any
		if err := json.Unmarshal(gpBlkRaw, &gpBlk); err != nil {
			t.Fatal(err)
		}
		gpBlkTxs := gpBlk["transactions"].([]any)
		if gpBlkTxs[1].(map[string]any)["gasPrice"] != "0x1a4" {
			t.Fatalf("fallback fullTx block gasPrice = %v, want 0x1a4 (420)", gpBlkTxs[1].(map[string]any)["gasPrice"])
		}
	})
}

type sameHeightReceiptReorgBackend struct {
	stubBackend
	onFetchInfos func() []*corepb.TransactionInfo
	onFetchInfo  func() *corepb.TransactionInfo
}

func (b *sameHeightReceiptReorgBackend) GetTransactionInfoByBlockNum(blockNum uint64) ([]*corepb.TransactionInfo, error) {
	if b.onFetchInfos != nil {
		return b.onFetchInfos(), nil
	}
	return b.stubBackend.GetTransactionInfoByBlockNum(blockNum)
}

func (b *sameHeightReceiptReorgBackend) GetTransactionInfo(hash common.Hash) (*corepb.TransactionInfo, error) {
	if b.onFetchInfo != nil {
		return b.onFetchInfo(), nil
	}
	return b.stubBackend.GetTransactionInfo(hash)
}

type gasPriceAtErrBackend struct {
	stubBackend
	gasPriceAtErr error
}

func (b *gasPriceAtErrBackend) GasPriceAt(_ int64) (int64, error) {
	return 0, b.gasPriceAtErr
}

// ── Benchmarks for API-23 (single-pass vs two-pass trace_call) & API-42 ─────

type benchWorkMultiBackend struct {
	stubBackend
	workBytes []byte
	frames    []tracers.FlatCallFrame
	diff      tracers.PrestateDiffResult
}

func (b *benchWorkMultiBackend) simulateTVMWork() {
	// Deterministic CPU work proportional to one TVM execution pass so single-pass
	// vs two-pass speedup is directly measurable without external state DB.
	var acc byte
	for i := 0; i < 4096; i++ {
		acc ^= b.workBytes[i%len(b.workBytes)] + byte(i)
	}
	b.workBytes[0] = acc
}

func (b *benchWorkMultiBackend) TraceCallContext(_ context.Context, _, _ *common.Address, _ []byte, _ int64, _ *uint64, cfg *tracers.TraceConfig) (interface{}, error) {
	b.simulateTVMWork()
	if cfg != nil && cfg.Tracer != nil && *cfg.Tracer == "prestateTracer" {
		return b.diff, nil
	}
	return b.frames, nil
}

func (b *benchWorkMultiBackend) TraceCallMultiContext(_ context.Context, _, _ *common.Address, _ []byte, _ int64, _ *uint64, _, _ bool, _ *tracers.TraceConfig) ([]byte, interface{}, interface{}, error) {
	b.simulateTVMWork()
	return []byte{0x00, 0x01}, b.frames, b.diff, nil
}

func BenchmarkTraceCallCombined(b *testing.B) {
	base := &benchWorkMultiBackend{
		stubBackend: stubBackend{blockNumber: 100},
		workBytes:   []byte("tvm-simulation-workload-bytes-0123456789"),
		frames: []tracers.FlatCallFrame{{
			Action:       tracers.FlatCallAction{CallType: "call", Input: "0xabcd"},
			Result:       &tracers.FlatCallResult{GasUsed: "0x52", Output: "0x0001"},
			TraceAddress: []int{},
			Type:         "call",
		}},
		diff: tracers.PrestateDiffResult{
			Pre:  map[string]*tracers.PrestateAccount{"0x0000000000000000000000000000000000000001": {Balance: "0x10"}},
			Post: map[string]*tracers.PrestateAccount{"0x0000000000000000000000000000000000000001": {Balance: "0x20"}},
		},
	}
	args := jsonrpc.CallArgsForTest(freezeContractAddr20, "0xabcd")
	latest := "latest"
	typesBoth := []string{"trace", "stateDiff"}

	b.Run("two_pass_fallback", func(b *testing.B) {
		// Wrap without TraceCallMultiBackend using a minimal struct embedding jsonrpc.Backend.
		type fallbackOnly struct{ jsonrpc.Backend }
		api := jsonrpc.NewTraceAPI(fallbackOnly{Backend: base})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := api.Call(context.Background(), args, typesBoth, &latest); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("single_pass_multi", func(b *testing.B) {
		api := jsonrpc.NewTraceAPI(base)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := api.Call(context.Background(), args, typesBoth, &latest); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestAPI17_HTTPEndToEndInvalidFiltersReturn32602(t *testing.T) {
	srv := jsonrpc.NewServer(&stubBackend{blockNumber: 100}, 0)
	defer srv.Stop()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Test both eth_getLogs and eth_newFilter return -32602 on invalid topic shapes.
	for _, body := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"topics":[null,null,null,null,null]}]}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_getLogs","params":[{"topics":"not-an-array"}]}`,
		`{"jsonrpc":"2.0","id":3,"method":"eth_getLogs","params":[{"topics":[42]}]}`,
		`{"jsonrpc":"2.0","id":4,"method":"eth_getLogs","params":[{"topics":["0x1234"]}]}`,
		`{"jsonrpc":"2.0","id":5,"method":"eth_getLogs","params":[{"blockHash":"0x1234"}]}`,
		`{"jsonrpc":"2.0","id":6,"method":"eth_getLogs","params":[{"blockHash":""}]}`,
		`{"jsonrpc":"2.0","id":7,"method":"eth_newFilter","params":[{"topics":[{}]}]}`,
	} {
		_, errObj := postRPC(t, ts.URL, body)
		if errObj == nil || errObj.Code != -32602 {
			t.Fatalf("body=%s: expected -32602, got %+v", body, errObj)
		}
	}

	// Verify WS eth_subscribe("logs", ...) also rejects malformed topics with -32602.
	conn := dialWS(t, ts)
	if err := conn.WriteMessage(websocket.TextMessage, rpcMsg("eth_subscribe", []any{"logs", map[string]any{"topics": []any{"0x1234"}}})); err != nil {
		t.Fatal(err)
	}
	resp := readWSMsg(t, conn)
	errMap, ok := resp["error"].(map[string]any)
	if !ok || errMap["code"] != float64(-32602) {
		t.Fatalf("WS invalid topic expected -32602, got %v", resp)
	}
}

// Verify HTTP handler compatibility with standard net/http requests on Server.
func TestServerJSONRPCBasicSmoke(t *testing.T) {
	srv := jsonrpc.NewServer(&stubBackend{blockNumber: 12}, 0)
	defer srv.Stop()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"0xc"`) {
		t.Fatalf("unexpected status=%d body=%s", rec.Code, rec.Body.String())
	}
}

var _ = rpc.NewServer
