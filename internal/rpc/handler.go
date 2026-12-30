// Copyright 2019 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

// handler handles JSON-RPC messages. There is one handler per connection. Note that
// handler is not safe for concurrent use. Message handling never blocks indefinitely
// because RPCs are processed on background goroutines launched by handler.
//
// The entry points for incoming messages are:
//
//	h.handleMsg(message)
//	h.handleBatch(message)
//
// Outgoing calls use the requestOp struct. Register the request before sending it
// on the connection:
//
//	op := &requestOp{ids: ...}
//	h.addRequestOp(op)
//
// Now send the request, then wait for the reply to be delivered through handleMsg:
//
//	if err := op.wait(...); err != nil {
//		h.removeRequestOp(op) // timeout, etc.
//	}
type handler struct {
	reg                  *serviceRegistry
	unsubscribeCb        *callback
	idgen                func() ID                      // subscription ID generator
	respWait             map[string]*requestOp          // active client requests
	clientSubs           map[string]*ClientSubscription // active client subscriptions
	callWG               sync.WaitGroup                 // pending call goroutines
	rootCtx              context.Context                // canceled by close()
	cancelRoot           func()                         // cancel function for rootCtx
	conn                 jsonWriter                     // where responses will be sent
	log                  gtronlog.Module
	allowSubscribe       bool
	batchRequestLimit    int
	batchResponseMaxSize int
	batchItemRateLimiter func(context.Context) error
	batchConcurrency     int
	batchParallelSafe    func(method string) bool
	batchContextWrapper  func(context.Context) (context.Context, func())

	subLock    sync.Mutex
	serverSubs map[ID]*Subscription
}

type callProc struct {
	ctx           context.Context
	notifiers     []*Notifier
	isBatch       bool
	responseBytes int        // preceding serialized payloads in this batch
	record        func(bool) // report the outcome after ordered size/deadline checks
}

func newHandler(connCtx context.Context, conn jsonWriter, idgen func() ID, reg *serviceRegistry, batchRequestLimit, batchResponseMaxSize int) *handler {
	rootCtx, cancelRoot := context.WithCancel(connCtx)
	h := &handler{
		reg:                  reg,
		idgen:                idgen,
		conn:                 conn,
		respWait:             make(map[string]*requestOp),
		clientSubs:           make(map[string]*ClientSubscription),
		rootCtx:              rootCtx,
		cancelRoot:           cancelRoot,
		allowSubscribe:       true,
		serverSubs:           make(map[ID]*Subscription),
		log:                  log,
		batchRequestLimit:    batchRequestLimit,
		batchResponseMaxSize: batchResponseMaxSize,
	}
	if conn.remoteAddr() != "" {
		h.log = h.log.With("conn", conn.remoteAddr())
	}
	h.unsubscribeCb = newCallback(reflect.Value{}, reflect.ValueOf(h.unsubscribe))
	return h
}

// batchCallBuffer manages in progress call messages and their responses during a batch
// call. Calls need to be synchronized between the processing and timeout-triggering
// goroutines.
type batchCallBuffer struct {
	mutex sync.Mutex
	calls []*jsonrpcMessage
	resp  []*jsonrpcMessage
	wrote bool
}

// nextCall returns the next unprocessed message.
func (b *batchCallBuffer) nextCall() *jsonrpcMessage {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if len(b.calls) == 0 {
		return nil
	}
	// The popping happens in `pushAnswer`. The in progress call is kept
	// so we can return an error for it in case of timeout.
	msg := b.calls[0]
	return msg
}

// pushResponse adds the response to last call returned by nextCall.
func (b *batchCallBuffer) pushResponse(answer *jsonrpcMessage) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if answer != nil {
		b.resp = append(b.resp, answer)
	}
	b.calls = b.calls[1:]
}

// write sends the responses.
func (b *batchCallBuffer) write(ctx context.Context, conn jsonWriter) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.doWrite(ctx, conn, false)
}

// respondWithError sends the responses added so far. For the remaining unanswered call
// messages, it responds with the given error.
func (b *batchCallBuffer) respondWithError(ctx context.Context, conn jsonWriter, err error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if b.wrote {
		return
	}
	for _, msg := range b.calls {
		if !msg.isNotification() {
			b.resp = append(b.resp, msg.errorResponse(err))
		}
	}
	b.doWrite(ctx, conn, true)
}

// doWrite actually writes the response.
// This assumes b.mutex is held.
func (b *batchCallBuffer) doWrite(ctx context.Context, conn jsonWriter, isErrorResponse bool) {
	if b.wrote {
		return
	}
	b.wrote = true // can only write once
	if len(b.resp) > 0 {
		conn.writeJSON(ctx, b.resp, isErrorResponse)
	}
}

// handleBatch executes all messages in a batch and returns the responses.
func (h *handler) handleBatch(msgs []*jsonrpcMessage) {
	// Emit error response for empty batches:
	if len(msgs) == 0 {
		h.startCallProc(func(cp *callProc) {
			resp := errorMessage(&invalidRequestError{"empty batch"})
			h.conn.writeJSON(cp.ctx, resp, true)
		})
		return
	}
	// Apply limit on total number of requests.
	if h.batchRequestLimit != 0 && len(msgs) > h.batchRequestLimit {
		h.startCallProc(func(cp *callProc) {
			h.respondWithBatchTooLarge(cp, msgs)
		})
		return
	}

	// Handle non-call messages first.
	// Here we need to find the requestOp that sent the request batch.
	calls := make([]*jsonrpcMessage, 0, len(msgs))
	h.handleResponses(msgs, func(msg *jsonrpcMessage) {
		calls = append(calls, msg)
	})
	if len(calls) == 0 {
		return
	}

	// Process calls on a goroutine because they may block indefinitely:
	h.startCallProc(func(cp *callProc) {
		cp.isBatch = true
		var (
			timer       *time.Timer
			timeoutDone chan struct{}
			cancel      context.CancelFunc
			callBuffer  = &batchCallBuffer{calls: calls, resp: make([]*jsonrpcMessage, 0, len(calls))}
		)

		cp.ctx, cancel = context.WithCancel(cp.ctx)
		defer cancel()

		var releaseBatch func()
		if h.batchContextWrapper != nil && len(calls) > 1 {
			var finishBatch func()
			cp.ctx, finishBatch = h.batchContextWrapper(cp.ctx)
			if finishBatch != nil {
				var once sync.Once
				releaseBatch = func() { once.Do(finishBatch) }
				defer releaseBatch()
			}
		}

		// Cancel the request context after timeout and send an error response. Since the
		// currently-running method might not return immediately on timeout, we must wait
		// for the timeout concurrently with processing the request.
		if timeout, ok := ContextRequestTimeout(cp.ctx); ok {
			if timeout <= 0 {
				cancel()
				err := &internalServerError{errcodeTimeout, errMsgTimeout}
				callBuffer.respondWithError(cp.ctx, h.conn, err)
				return
			}
			timeoutDone = make(chan struct{})
			timer = time.AfterFunc(timeout, func() {
				defer close(timeoutDone)
				cancel()
				err := &internalServerError{errcodeTimeout, errMsgTimeout}
				callBuffer.respondWithError(cp.ctx, h.conn, err)
			})
		}

		if h.canRunBatchParallel(calls) {
			h.executeBatchParallel(cp, calls, callBuffer)
		} else {
			itemIdx := 0
			for {
				// No need to handle rest of calls if timed out.
				if cp.ctx.Err() != nil {
					break
				}
				msg := callBuffer.nextCall()
				if msg == nil {
					break
				}
				// Item 0 was admitted at HTTP transport level; charge QPS permits
				// for every subsequent call so batches cannot amplify rate limits.
				if itemIdx > 0 && h.batchItemRateLimiter != nil {
					if rlErr := h.batchItemRateLimiter(cp.ctx); rlErr != nil {
						if cp.ctx.Err() != nil {
							break
						}
						callBuffer.respondWithError(cp.ctx, h.conn, rlErr)
						break
					}
				}
				itemIdx++
				resp := h.handleCallMsg(cp, msg)
				if cp.ctx.Err() != nil {
					cp.finishCall(false)
					break
				}
				respSize := respPayloadBytes(resp)
				if h.exceedsResponseLimit(resp, cp.responseBytes, respSize) {
					cp.finishCall(false)
					resp = nil
					err := &internalServerError{errcodeResponseTooLarge, errMsgResponseTooLarge}
					callBuffer.respondWithError(cp.ctx, h.conn, err)
					break
				}
				cp.finishCall(true)
				callBuffer.pushResponse(resp)
				if resp != nil && h.batchResponseMaxSize != 0 {
					cp.responseBytes += respSize
				}
			}
		}
		if timer != nil {
			if !timer.Stop() {
				<-timeoutDone
			}
		}
		if releaseBatch != nil {
			releaseBatch()
		}

		h.addSubscriptions(cp.notifiers)
		if errors.Is(cp.ctx.Err(), context.DeadlineExceeded) {
			callBuffer.respondWithError(cp.ctx, h.conn, &internalServerError{errcodeTimeout, errMsgTimeout})
		} else {
			callBuffer.write(cp.ctx, h.conn)
		}
		for _, n := range cp.notifiers {
			n.activate()
		}
	})
}

func (h *handler) canRunBatchParallel(calls []*jsonrpcMessage) bool {
	if h.batchConcurrency <= 1 || len(calls) <= 1 {
		return false
	}
	for _, msg := range calls {
		if !msg.isCall() || msg.isSubscribe() || msg.isUnsubscribe() {
			return false
		}
		if h.batchParallelSafe != nil && !h.batchParallelSafe(msg.Method) {
			return false
		}
	}
	return true
}

func (h *handler) executeBatchParallel(cp *callProc, calls []*jsonrpcMessage, callBuffer *batchCallBuffer) {
	total := len(calls)
	if total == 0 {
		return
	}

	workers := h.batchConcurrency
	if workers > total {
		workers = total
	}
	window := workers
	if h.batchResponseMaxSize == 0 {
		window = workers * 2
	}
	if window > total {
		window = total
	}

	subCtx, subCancel := context.WithCancel(cp.ctx)
	defer subCancel()

	var (
		mu              sync.Mutex
		cond            = sync.NewCond(&mu)
		prefixNext      int
		prefixBytes     int
		nextDispatch    int
		dispatchLimit   = total
		sizeCutoffLimit = total
		sizeExceeded    bool
		rateLimitErr    error
		rateLimiting    bool
		done            = make([]bool, total)
		results         = make([]*jsonrpcMessage, total)
		records         = make([]func(bool), total)
		itemCancels     = make([]context.CancelFunc, total)
	)

	// Wake any workers parked on the sliding window when subCtx is canceled
	// (e.g., request timeout or connection close) so they exit promptly without deadlock.
	stopWake := context.AfterFunc(subCtx, func() {
		mu.Lock()
		cond.Broadcast()
		mu.Unlock()
	})
	defer stopWake()

	// shrinkDispatchLimitLocked lowers dispatchLimit to newLimit, immediately
	// releasing buffered results and canceling any in-flight calls at >= newLimit.
	// Caller must hold mu.
	shrinkDispatchLimitLocked := func(newLimit int) {
		if newLimit >= dispatchLimit {
			return
		}
		oldLimit := dispatchLimit
		dispatchLimit = newLimit
		for j := newLimit; j < oldLimit; j++ {
			if itemCancels[j] != nil {
				itemCancels[j]()
				itemCancels[j] = nil
			}
			results[j] = nil
		}
	}

	acquireNext := func() (int, context.Context, bool) {
		mu.Lock()
		defer mu.Unlock()

		for {
			if sizeExceeded || subCtx.Err() != nil {
				return 0, nil, false
			}
			if nextDispatch >= dispatchLimit {
				return 0, nil, false
			}
			if nextDispatch-prefixNext >= window || rateLimiting {
				cond.Wait()
				continue
			}

			idx := nextDispatch
			if idx > 0 && h.batchItemRateLimiter != nil {
				// Charge rate-limit permits strictly in dispatch order without holding
				// mu across the callback; trailing items cut off by size limits never
				// consume permits.
				rateLimiting = true
				rlCtx, rlCancel := context.WithCancel(subCtx)
				itemCancels[idx] = rlCancel
				mu.Unlock()

				rlErr := h.batchItemRateLimiter(rlCtx)

				mu.Lock()
				rateLimiting = false
				cond.Broadcast()

				if rlErr != nil {
					rlCancel()
					itemCancels[idx] = nil
					if !sizeExceeded && cp.ctx.Err() == nil && idx < dispatchLimit {
						rateLimitErr = rlErr
						shrinkDispatchLimitLocked(idx)
						cond.Broadcast()
					}
					return 0, nil, false
				}
				if sizeExceeded || subCtx.Err() != nil || idx >= dispatchLimit {
					rlCancel()
					itemCancels[idx] = nil
					return 0, nil, false
				}
				nextDispatch = idx + 1
				return idx, rlCtx, true
			}

			itemCtx, itemCancel := context.WithCancel(subCtx)
			itemCancels[idx] = itemCancel
			nextDispatch = idx + 1
			return idx, itemCtx, true
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx, itemCtx, ok := acquireNext()
				if !ok {
					return
				}
				mu.Lock()
				workerCP := &callProc{ctx: itemCtx, isBatch: true, responseBytes: prefixBytes}
				mu.Unlock()
				resp := h.handleCallMsg(workerCP, calls[idx])
				records[idx] = workerCP.record

				sendSizeErr := false
				mu.Lock()
				if cancel := itemCancels[idx]; cancel != nil {
					cancel()
					itemCancels[idx] = nil
				}
				if !sizeExceeded && cp.ctx.Err() == nil && idx < dispatchLimit {
					results[idx] = resp
					done[idx] = true
				}

				prefixAdvanced := false
				for prefixNext < dispatchLimit && done[prefixNext] && !sizeExceeded && cp.ctx.Err() == nil {
					r := results[prefixNext]
					results[prefixNext] = nil
					rSize := respPayloadBytes(r)
					if h.exceedsResponseLimit(r, prefixBytes, rSize) {
						sizeExceeded = true
						sendSizeErr = true
						shrinkDispatchLimitLocked(prefixNext)
						subCancel()
						break
					}
					callBuffer.pushResponse(r)
					if r != nil && h.batchResponseMaxSize != 0 {
						prefixBytes += rSize
					}
					prefixNext++
					prefixAdvanced = true
				}
				if !sizeExceeded && cp.ctx.Err() == nil && sizeCutoffLimit < total && prefixNext == sizeCutoffLimit {
					sizeExceeded = true
					sendSizeErr = true
					shrinkDispatchLimitLocked(prefixNext)
					subCancel()
				}

				limitShrank := false
				if !sizeExceeded && cp.ctx.Err() == nil && h.batchResponseMaxSize != 0 && prefixNext < dispatchLimit {
					// Monotonic lower bound over completed items in [prefixNext, scanEnd):
					// every unfinished item contributes >= 0 bytes, so at the earliest c
					// where prefixBytes + sum(completed <= c) > batchResponseMaxSize,
					// item c and all items > c can never fit in serial order.
					acc := 0
					scanEnd := nextDispatch
					if scanEnd > dispatchLimit {
						scanEnd = dispatchLimit
					}
					for j := prefixNext; j < scanEnd; j++ {
						if done[j] && results[j] != nil {
							acc += respPayloadBytes(results[j])
							if h.exceedsResponseLimit(results[j], prefixBytes, acc) {
								if j < sizeCutoffLimit {
									sizeCutoffLimit = j
								}
								if j < dispatchLimit {
									rateLimitErr = nil
									shrinkDispatchLimitLocked(j)
									limitShrank = true
								}
								break
							}
						}
					}
				}

				if prefixAdvanced || limitShrank || sizeExceeded || cp.ctx.Err() != nil {
					cond.Broadcast()
				}
				mu.Unlock()

				if sendSizeErr {
					err := &internalServerError{errcodeResponseTooLarge, errMsgResponseTooLarge}
					callBuffer.respondWithError(cp.ctx, h.conn, err)
				}
			}
		}()
	}
	wg.Wait()
	// A speculative worker may have succeeded before an earlier item forced
	// a cutoff. Only the committed prefix is eligible for success metrics.
	for i, record := range records {
		if record != nil {
			record(i < prefixNext)
		}
	}

	if rateLimitErr != nil && !sizeExceeded && cp.ctx.Err() == nil {
		callBuffer.respondWithError(cp.ctx, h.conn, rateLimitErr)
	}
}

func (h *handler) respondWithBatchTooLarge(cp *callProc, batch []*jsonrpcMessage) {
	resp := errorMessage(&invalidRequestError{errMsgBatchTooLarge})
	// Find the first call and add its "id" field to the error.
	// This is the best we can do, given that the protocol doesn't have a way
	// of reporting an error for the entire batch.
	for _, msg := range batch {
		if msg.isCall() {
			resp.ID = msg.ID
			break
		}
	}
	h.conn.writeJSON(cp.ctx, []*jsonrpcMessage{resp}, true)
}

// handleMsg handles a single non-batch message.
func (h *handler) handleMsg(msg *jsonrpcMessage) {
	msgs := []*jsonrpcMessage{msg}
	h.handleResponses(msgs, func(msg *jsonrpcMessage) {
		h.startCallProc(func(cp *callProc) {
			h.handleNonBatchCall(cp, msg)
		})
	})
}

func (h *handler) handleNonBatchCall(cp *callProc, msg *jsonrpcMessage) {
	var (
		responded   sync.Once
		timer       *time.Timer
		timeoutDone chan struct{}
		cancel      context.CancelFunc
	)
	cp.ctx, cancel = context.WithCancel(cp.ctx)
	defer cancel()

	// Cancel the request context after timeout and send an error response. Since the
	// running method might not return immediately on timeout, we must wait for the
	// timeout concurrently with processing the request.
	if timeout, ok := ContextRequestTimeout(cp.ctx); ok {
		if timeout <= 0 {
			cancel()
			if !msg.isNotification() {
				responded.Do(func() {
					resp := msg.errorResponse(&internalServerError{errcodeTimeout, errMsgTimeout})
					h.conn.writeJSON(cp.ctx, resp, true)
				})
			}
			return
		}
		timeoutDone = make(chan struct{})
		timer = time.AfterFunc(timeout, func() {
			defer close(timeoutDone)
			cancel()
			if !msg.isNotification() {
				responded.Do(func() {
					resp := msg.errorResponse(&internalServerError{errcodeTimeout, errMsgTimeout})
					h.conn.writeJSON(cp.ctx, resp, true)
				})
			}
		})
	}

	answer := h.handleCallMsg(cp, msg)
	if timer != nil {
		if !timer.Stop() {
			<-timeoutDone
		}
	}
	oversized := h.exceedsResponseLimit(answer, 0, respPayloadBytes(answer))
	if oversized {
		answer = msg.errorResponse(&internalServerError{errcodeResponseTooLarge, errMsgResponseTooLarge})
	}
	h.addSubscriptions(cp.notifiers)
	if answer != nil {
		responded.Do(func() {
			timedOut := errors.Is(cp.ctx.Err(), context.DeadlineExceeded)
			if timedOut {
				answer = msg.errorResponse(&internalServerError{errcodeTimeout, errMsgTimeout})
			}
			cp.finishCall(!timedOut && !oversized)
			h.conn.writeJSON(cp.ctx, answer, timedOut)
		})
	}
	cp.finishCall(msg.isNotification())
	for _, n := range cp.notifiers {
		n.activate()
	}
}

func (cp *callProc) finishCall(accepted bool) {
	if cp.record != nil {
		cp.record(accepted)
		cp.record = nil
	}
}

func (h *handler) exceedsResponseLimit(msg *jsonrpcMessage, used, size int) bool {
	return msg != nil && h.batchResponseMaxSize > 0 && (msg.oversized || size > h.batchResponseMaxSize-used)
}

func respPayloadBytes(msg *jsonrpcMessage) int {
	if msg == nil {
		return 0
	}
	n := len(msg.Result)
	if len(msg.ID) > 64 {
		n += len(msg.ID) - 64
	}
	if msg.Error != nil {
		if len(msg.Error.Message) > 256 {
			n += len(msg.Error.Message) - 256
		}
		switch d := msg.Error.Data.(type) {
		case nil:
		case string:
			n += len(d)
		case []byte:
			n += len(d)
		case json.RawMessage:
			n += len(d)
		default:
			if enc, err := json.Marshal(d); err == nil {
				n += len(enc)
			}
		}
	}
	return n
}

// close cancels all requests except for inflightReq and waits for
// call goroutines to shut down.
func (h *handler) close(err error, inflightReq *requestOp) {
	h.cancelAllRequests(err, inflightReq)
	if !errors.Is(err, io.EOF) {
		h.cancelRoot()
	}
	h.callWG.Wait()
	h.cancelRoot()
	h.cancelServerSubscriptions(err)
}

// addRequestOp registers a request operation.
func (h *handler) addRequestOp(op *requestOp) {
	for _, id := range op.ids {
		h.respWait[string(id)] = op
	}
}

// removeRequestOp stops waiting for the given request IDs.
func (h *handler) removeRequestOp(op *requestOp) {
	for _, id := range op.ids {
		delete(h.respWait, string(id))
	}
}

// cancelAllRequests unblocks and removes pending requests and active subscriptions.
func (h *handler) cancelAllRequests(err error, inflightReq *requestOp) {
	didClose := make(map[*requestOp]bool)
	if inflightReq != nil {
		didClose[inflightReq] = true
	}

	for id, op := range h.respWait {
		// Remove the op so that later calls will not close op.resp again.
		delete(h.respWait, id)

		if !didClose[op] {
			op.err = err
			close(op.resp)
			didClose[op] = true
		}
	}
	for id, sub := range h.clientSubs {
		delete(h.clientSubs, id)
		sub.close(err)
	}
}

func (h *handler) addSubscriptions(nn []*Notifier) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	for _, n := range nn {
		if sub := n.takeSubscription(); sub != nil {
			h.serverSubs[sub.ID] = sub
		}
	}
}

// cancelServerSubscriptions removes all subscriptions and closes their error channels.
func (h *handler) cancelServerSubscriptions(err error) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	for id, s := range h.serverSubs {
		s.err <- err
		close(s.err)
		delete(h.serverSubs, id)
	}
}

// startCallProc runs fn in a new goroutine and starts tracking it in the h.calls wait group.
func (h *handler) startCallProc(fn func(*callProc)) {
	h.callWG.Add(1)
	go func() {
		ctx, cancel := context.WithCancel(h.rootCtx)
		defer h.callWG.Done()
		defer cancel()
		fn(&callProc{ctx: ctx})
	}()
}

// handleResponses processes method call responses.
func (h *handler) handleResponses(batch []*jsonrpcMessage, handleCall func(*jsonrpcMessage)) {
	var resolvedops []*requestOp
	handleResp := func(msg *jsonrpcMessage) {
		op := h.respWait[string(msg.ID)]
		if op == nil {
			h.log.Debug("Unsolicited RPC response", "reqid", idForLog{msg.ID})
			return
		}
		resolvedops = append(resolvedops, op)
		delete(h.respWait, string(msg.ID))

		// For subscription responses, start the subscription if the server
		// indicates success. EthSubscribe gets unblocked in either case through
		// the op.resp channel.
		if op.sub != nil {
			if msg.Error != nil {
				op.err = msg.Error
			} else {
				op.err = json.Unmarshal(msg.Result, &op.sub.subid)
				if op.err == nil {
					go op.sub.run()
					h.clientSubs[op.sub.subid] = op.sub
				}
			}
		}

		if !op.hadResponse {
			op.hadResponse = true
			op.resp <- batch
		}
	}

	for _, msg := range batch {
		start := time.Now()
		switch {
		case msg.isResponse():
			handleResp(msg)
			h.log.Trace("Handled RPC response", "reqid", idForLog{msg.ID}, "elapsed", gtronlog.Duration(time.Since(start)))

		case msg.isNotification():
			if strings.HasSuffix(msg.Method, notificationMethodSuffix) {
				h.handleSubscriptionResult(msg)
				continue
			}
			handleCall(msg)

		default:
			handleCall(msg)
		}
	}

	for _, op := range resolvedops {
		h.removeRequestOp(op)
	}
}

// handleSubscriptionResult processes subscription notifications.
func (h *handler) handleSubscriptionResult(msg *jsonrpcMessage) {
	var result subscriptionResult
	if err := json.Unmarshal(msg.Params, &result); err != nil {
		h.log.Debug("Dropping invalid subscription message")
		return
	}
	if h.clientSubs[result.ID] != nil {
		h.clientSubs[result.ID].deliver(result.Result)
	}
}

// handleCallMsg executes a call message and returns the answer.
func (h *handler) handleCallMsg(ctx *callProc, msg *jsonrpcMessage) *jsonrpcMessage {
	start := time.Now()
	switch {
	case msg.isNotification():
		h.handleCall(ctx, msg)
		h.log.Debug("RPC notification served",
			"method", boundedRPCMethodLog(msg.Method),
			"elapsed", gtronlog.Duration(time.Since(start)))
		return nil

	case msg.isCall():
		resp := h.handleCall(ctx, msg)
		requestID := idForLog{msg.ID}
		logctx := []any{
			"method", boundedRPCMethodLog(msg.Method),
			"reqid", requestID,
		}
		if len(msg.Method) > maxRPCMethodLogBytes {
			logctx = append(logctx, "methodBytes", len(msg.Method))
		}
		if requestID.Truncated() {
			logctx = append(logctx, "reqidBytes", requestID.Len())
		}
		if resp.Error != nil {
			logctx = append(logctx,
				"code", gtronlog.RawInt(int64(resp.Error.Code)),
				"err", boundedRPCLogText(resp.Error.Message),
			)
			if resp.Error.Data != nil {
				// Error data can contain revert output or application-specific
				// payloads. The response remains unchanged, but Info/Warn logs only
				// record its presence; operators can opt into method-level tracing
				// without copying remote-controlled data into the log pipeline.
				logctx = append(logctx, "hasErrorData", true)
			}
			if isRPCClientErrorCode(resp.Error.Code) {
				logctx = append(logctx, "elapsed", gtronlog.Duration(time.Since(start)))
				h.log.Debug("RPC request served", logctx...)
			} else if report, suppressed := rpcServerErrorWarnLimiter.Allow(time.Now()); report {
				if suppressed > 0 {
					logctx = append(logctx, "suppressed", suppressed)
				}
				logctx = append(logctx, "elapsed", gtronlog.Duration(time.Since(start)))
				h.log.Warn("RPC request failed", logctx...)
			} else {
				logctx = append(logctx, "warnSuppressed", true, "elapsed", gtronlog.Duration(time.Since(start)))
				h.log.Debug("RPC request failed", logctx...)
			}
		} else {
			logctx = append(logctx, "elapsed", gtronlog.Duration(time.Since(start)))
			h.log.Debug("RPC request served", logctx...)
		}
		return resp

	case msg.isInvalidNumericCallID():
		return msg.errorResponse(&invalidRequestError{"Invalid Request: numeric id must be an integer literal within the signed 64-bit range"})

	case msg.hasValidCallID():
		return msg.errorResponse(&invalidRequestError{"invalid request"})

	default:
		return errorMessage(&invalidRequestError{"invalid request"})
	}
}

// handleCall processes method calls.
func (h *handler) handleCall(cp *callProc, msg *jsonrpcMessage) *jsonrpcMessage {
	if msg.isSubscribe() {
		return h.handleSubscribe(cp, msg)
	}
	if msg.isUnsubscribe() {
		args, err := parsePositionalArguments(msg.Params, h.unsubscribeCb.argTypes)
		if err != nil {
			return msg.errorResponse(&invalidParamsError{err.Error()})
		}
		return h.runMethod(cp.ctx, cp.responseBytes, msg, h.unsubscribeCb, args)
	}

	// Check method name length
	if len(msg.Method) > maxMethodNameLength {
		return msg.errorResponse(&invalidRequestError{fmt.Sprintf("method name too long: %d > %d", len(msg.Method), maxMethodNameLength)})
	}
	// NOTE(go-tron): the service/method names returned here were only consumed by the
	// removed OpenTelemetry RPCInfo span; discard them. See docs/dev/rpc-vendor.md.
	callb, _, _ := h.reg.callback(msg.Method)

	// If the method is not found, return an error.
	if callb == nil {
		return msg.errorResponse(&methodNotFoundError{method: msg.Method})
	}

	// NOTE(go-tron): OpenTelemetry request tracing removed during vendoring.
	// Upstream wrapped this section in spans via the go-ethereum internal/telemetry
	// package, which a foreign module may not import. The span bookkeeping was pure
	// instrumentation, so it is replaced with the underlying plain calls. See
	// docs/dev/rpc-vendor.md.
	args, pErr := parsePositionalArguments(msg.Params, callb.argTypes)
	if pErr != nil {
		return msg.errorResponse(&invalidParamsError{pErr.Error()})
	}
	start := time.Now()

	answer := h.runMethod(cp.ctx, cp.responseBytes, msg, callb, args)

	elapsed := time.Since(start)
	success := answer.Error == nil
	cp.record = func(accepted bool) {
		rpcRequestGauge.Inc(1)
		if success && accepted {
			successfulRequestGauge.Inc(1)
		} else {
			failedRequestGauge.Inc(1)
		}
		rpcServingTimer.Update(elapsed)
		updateServeTimeHistogram(msg.Method, success && accepted, elapsed)
	}
	return answer
}

// handleSubscribe processes *_subscribe method calls.
func (h *handler) handleSubscribe(cp *callProc, msg *jsonrpcMessage) *jsonrpcMessage {
	if !h.allowSubscribe {
		return msg.errorResponse(ErrNotificationsUnsupported)
	}

	// Check method name length
	if len(msg.Method) > maxMethodNameLength {
		return msg.errorResponse(&invalidRequestError{fmt.Sprintf("subscription name too long: %d > %d", len(msg.Method), maxMethodNameLength)})
	}

	// Subscription method name is first argument.
	name, err := parseSubscriptionName(msg.Params)
	if err != nil {
		return msg.errorResponse(&invalidParamsError{err.Error()})
	}
	namespace := msg.namespace()
	callb := h.reg.subscription(namespace, name)
	if callb == nil {
		return msg.errorResponse(&subscriptionNotFoundError{namespace, name})
	}

	// Parse subscription name arg too, but remove it before calling the callback.
	argTypes := append([]reflect.Type{stringType}, callb.argTypes...)
	args, err := parsePositionalArguments(msg.Params, argTypes)
	if err != nil {
		return msg.errorResponse(&invalidParamsError{err.Error()})
	}
	args = args[1:]

	// Install notifier in context so the subscription handler can find it.
	n := &Notifier{h: h, namespace: namespace}
	cp.notifiers = append(cp.notifiers, n)
	ctx := context.WithValue(cp.ctx, notifierKey{}, n)
	return h.runMethod(ctx, cp.responseBytes, msg, callb, args)
}

// runMethod runs the Go callback for an RPC method.
//
// NOTE(go-tron): the upstream signature took a variadic attributes ...telemetry.Attribute
// and wrapped the response encoding in an OpenTelemetry span. Both were dropped during
// vendoring because the go-ethereum internal/telemetry package is not importable from a
// foreign module; all call sites passed no attributes. See docs/dev/rpc-vendor.md.
func (h *handler) runMethod(ctx context.Context, used int, msg *jsonrpcMessage, callb *callback, args []reflect.Value) *jsonrpcMessage {
	result, err := callb.call(ctx, msg.Method, args)
	if err != nil {
		return msg.errorResponse(err)
	}
	limit := -1
	if h.batchResponseMaxSize > 0 {
		limit = max(0, h.batchResponseMaxSize-used-max(0, len(msg.ID)-64))
	}
	return msg.response(result, limit)
}

// unsubscribe is the callback function for all *_unsubscribe calls.
func (h *handler) unsubscribe(ctx context.Context, id ID) (bool, error) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	s := h.serverSubs[id]
	if s == nil {
		return false, ErrSubscriptionNotFound
	}
	close(s.err)
	delete(h.serverSubs, id)
	return true, nil
}

type idForLog struct{ json.RawMessage }

const (
	maxRPCRequestIDLogBytes = 128
	maxRPCMethodLogBytes    = 128
	maxRPCErrorLogBytes     = 512
	rpcErrorWarnInterval    = 30 * time.Second
)

var rpcServerErrorWarnLimiter rpcWarnLimiter

// rpcWarnLimiter bounds remotely-triggered server/application error warnings
// across HTTP, WebSocket, and IPC handlers. Suppressed events remain visible at
// Debug and are counted on the next Warn; RPC execution and responses are not
// affected.
type rpcWarnLimiter struct {
	lastReportNanos atomic.Int64
	suppressed      atomic.Uint64
}

func (l *rpcWarnLimiter) Allow(now time.Time) (report bool, suppressed uint64) {
	if l == nil {
		return true, 0
	}
	l.suppressed.Add(1)
	last := l.lastReportNanos.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < rpcErrorWarnInterval {
		return false, 0
	}
	if !l.lastReportNanos.CompareAndSwap(last, now.UnixNano()) {
		return false, 0
	}
	count := l.suppressed.Swap(0)
	if count > 0 {
		count-- // The current event is represented by the Warn itself.
	}
	return true, count
}

func (id idForLog) String() string {
	if id.Truncated() {
		digest := sha256.Sum256(id.RawMessage)
		return fmt.Sprintf("<request-id bytes=%d sha256=%x>", len(id.RawMessage), digest[:6])
	}
	if s, err := strconv.Unquote(string(id.RawMessage)); err == nil {
		return s
	}
	return string(id.RawMessage)
}

func (id idForLog) Len() int {
	return len(id.RawMessage)
}

func (id idForLog) Truncated() bool {
	return len(id.RawMessage) > maxRPCRequestIDLogBytes
}

func boundedRPCLogText(text string) string {
	if len(text) <= maxRPCErrorLogBytes {
		return text
	}
	digest := sha256.Sum256([]byte(text))
	prefix := text[:maxRPCErrorLogBytes]
	for len(prefix) > 0 && !utf8.ValidString(prefix) {
		prefix = prefix[:len(prefix)-1]
	}
	return fmt.Sprintf("%s... <truncated bytes=%d sha256=%x>", prefix, len(text), digest[:6])
}

func boundedRPCMethodLog(method string) string {
	if len(method) <= maxRPCMethodLogBytes {
		return method
	}
	digest := sha256.Sum256([]byte(method))
	return fmt.Sprintf("<method bytes=%d sha256=%x>", len(method), digest[:6])
}

func isRPCClientErrorCode(code int) bool {
	switch code {
	case -32700, -32600, -32601, -32602:
		return true
	default:
		return false
	}
}
