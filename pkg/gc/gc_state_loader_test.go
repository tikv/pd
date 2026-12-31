// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestGCStateLoadConcurrent(t *testing.T) {
	var reads atomic.Int32
	var enabled atomic.Bool
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		matches := false
		switch r := req.(type) {
		case *etcdserverpb.RangeRequest:
			matches = string(r.Key) == keypath.TxnSafePointPath(2)
		case *etcdserverpb.TxnRequest:
			for _, op := range r.Success {
				if read := op.GetRequestRange(); read != nil && string(read.Key) == keypath.TxnSafePointPath(2) {
					matches = true
				}
			}
		}
		if enabled.Load() && matches {
			reads.Add(1)
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	defer unblock()
	seedGCStateSafePoints(t, m, 2)
	joined := observeGCStateLoadJoins(t, 15)
	enabled.Store(true)
	results := make(chan GCState, 16)
	failures := make(chan error, 16)
	for range 16 {
		go func() { state, err := m.GetGCState(context.Background(), 2, true); results <- state; failures <- err }()
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("load did not start")
	}
	// Keep the owner in storage until every other reader has joined its flight.
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for range 15 {
		select {
		case id := <-joined:
			require.Equal(t, uint32(2), id)
		case <-deadline.C:
			t.Fatal("readers did not all join the blocked load")
		}
	}
	unblock()
	for range 16 {
		require.NoError(t, <-failures)
		require.Equal(t, GCState{KeyspaceID: 2, IsKeyspaceLevel: true, TxnSafePoint: 90, GCSafePoint: 70}, <-results)
	}
	require.Equal(t, int32(1), reads.Load(), "overlapping cold reads must share one storage transaction")
}

func gcStateLoadCandidates(ids ...uint32) func() (uint32, bool) {
	return func() (uint32, bool) {
		if len(ids) == 0 {
			return 0, false
		}
		id := ids[0]
		ids = ids[1:]
		return id, true
	}
}

func pauseGCStateBatchRead(t *testing.T) (<-chan struct{}, func()) {
	t.Helper()
	read := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	pause := sync.OnceFunc(func() {
		close(read)
		<-release
	})
	const hook = "github.com/tikv/pd/pkg/gc/afterGCStateLoadBatchRead"
	require.NoError(t, failpoint.EnableCall(hook, func(context.Context, *GCStateManager, []uint32) { pause() }))
	t.Cleanup(func() {
		unblock()
		require.NoError(t, failpoint.Disable(hook))
	})
	return read, unblock
}

func TestGCStateLoadBatchSkipsCachedScopesAndIsolatesDecodeFailure(t *testing.T) {
	var batchSize atomic.Int32
	storage, m := newGCStateLoaderFixture(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if txn := gcWarmupRead(req); txn != nil {
			batchSize.Store(int32(len(txn.Success) / 2))
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	generation := m.activeGeneration.Load()
	// Interleaved cached IDs must not consume any of the 60 read slots.
	ids := make([]uint32, 120)
	for i := range ids {
		ids[i] = uint32(i)
		if i%2 == 0 {
			m.gcStateCache.store(uint32(i), gcStateCacheEntry{TxnSafePoint: 20})
		}
	}
	require.NoError(t, storage.Save(keypath.TxnSafePointPath(1), "broken"))
	result, err := m.loadGCStateBatch(context.Background(), generation, gcStateLoadCandidates(ids...))
	require.NoError(t, err)
	require.Equal(t, int32(60), batchSize.Load())
	require.Len(t, result.completed, 119)
	require.Len(t, result.failed, 1)
	require.Error(t, result.failed[1])
	_, ok := m.gcStateCache.load(1)
	require.False(t, ok)
}

func withGCClientInterceptor(interceptor grpc.UnaryClientInterceptor) etcdutil.CreateEtcdClientOpt {
	return func(cfg *clientv3.Config) {
		cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(interceptor))
	}
}

func newGCStateLoaderManager(t *testing.T, interceptor grpc.UnaryClientInterceptor) *GCStateManager {
	t.Helper()
	_, m := newGCStateLoaderFixture(t, interceptor)
	return m
}

func newGCStateLoaderFixture(t *testing.T, interceptor grpc.UnaryClientInterceptor) (*endpoint.StorageEndpoint, *GCStateManager) {
	t.Helper()
	var opts newGCStateManagerForTestOptions
	if interceptor != nil {
		opts.etcdClientCfgModifier = withGCClientInterceptor(interceptor)
	}
	storage, _, m, clean, cancel := newGCStateManagerForTest(t, opts)
	t.Cleanup(func() {
		m.stopGCStateGeneration(m.activeGeneration.Load())
		cancel()
		clean()
	})
	return storage, m
}

func seedGCStateSafePoints(t *testing.T, m *GCStateManager, id uint32) {
	t.Helper()
	require.NoError(t, m.gcMetaStorage.RunInGCStateTransaction(t.Context(), func(wb *endpoint.GCStateWriteBatch) error {
		if err := wb.SetTxnSafePoint(id, 90); err != nil {
			return err
		}
		return wb.SetGCSafePoint(id, 70)
	}))
}

func observeGCStateLoadJoins(t *testing.T, capacity int) <-chan uint32 {
	t.Helper()
	joined := make(chan uint32, capacity)
	const hook = "github.com/tikv/pd/pkg/gc/onGCStateLoadJoined"
	require.NoError(t, failpoint.EnableCall(hook, func(id uint32) { joined <- id }))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	return joined
}

func gcStateLoadTestTxn(req any) bool {
	txn, ok := req.(*etcdserverpb.TxnRequest)
	if !ok || len(txn.Compare) != 0 || len(txn.Success) != 2 {
		return false
	}
	return txnReadsKey(txn, keypath.TxnSafePointPath(2))
}

func txnReadsKey(txn *etcdserverpb.TxnRequest, key string) bool {
	return slices.ContainsFunc(txn.Success, func(op *etcdserverpb.RequestOp) bool {
		return string(op.GetRequestRange().GetKey()) == key
	})
}

func TestGCStateLoadJoinedWaiterRetriesAfterInvalidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{})
	releaseLoad := make(chan struct{})
	var reads atomic.Int32
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcStateLoadTestTxn(req) && reads.Add(1) == 1 {
			close(entered)
			select {
			case <-releaseLoad:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	unblockLoad := sync.OnceFunc(func() { close(releaseLoad) })
	defer unblockLoad()
	seedGCStateSafePoints(t, m, 2)
	joined := observeGCStateLoadJoins(t, 1)
	waited := make(chan struct{})
	releaseWaiter := make(chan struct{})
	const waitedFailpoint = "github.com/tikv/pd/pkg/gc/afterGCStateLoadJoinedWait"
	require.NoError(t, failpoint.EnableCall(waitedFailpoint, func() {
		close(waited)
		select {
		case <-releaseWaiter:
		case <-ctx.Done():
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(waitedFailpoint)) }()
	unblockWaiter := sync.OnceFunc(func() { close(releaseWaiter) })
	defer unblockWaiter()

	// Own the initial cold load, then make a foreground request join it.
	generation := m.activeGeneration.Load()
	loaded := make(chan gcStateLoadResult, 1)
	go func() {
		result, err := m.loadGCStateBatch(ctx, generation, gcStateLoadCandidates(2))
		if err != nil {
			result.failed = map[uint32]error{2: err}
		}
		loaded <- result
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("cold load did not start")
	}
	type foregroundResult struct {
		state GCState
		err   error
	}
	foreground := make(chan foregroundResult, 1)
	go func() {
		state, err := m.getGCStateImpl(ctx, 2, true)
		foreground <- foregroundResult{state: state, err: err}
	}()
	select {
	case id := <-joined:
		require.Equal(t, uint32(2), id)
	case <-ctx.Done():
		t.Fatal("foreground reader did not join the cold load")
	}
	unblockLoad()
	select {
	case <-waited:
	case <-ctx.Done():
		t.Fatal("joined reader did not observe successful load completion")
	}
	select {
	case result := <-loaded:
		require.Empty(t, result.failed)
		require.Equal(t, []uint32{2}, result.completed)
	case <-ctx.Done():
		t.Fatal("cold load did not finish")
	}
	cached, ok := m.gcStateCache.load(2)
	require.True(t, ok)
	require.Equal(t, gcStateCacheEntry{TxnSafePoint: 90, GCSafePoint: 70}, cached)

	// Publish newer values, then invalidate the cache through a rejected writer
	// before the joined reader can recheck it. Successful writes alone refresh it.
	gcStateInvalidateAfterWrite(t, m, 80)
	unblockWaiter()
	select {
	case result := <-foreground:
		require.NoError(t, result.err)
		require.Equal(t, GCState{KeyspaceID: 2, IsKeyspaceLevel: true, TxnSafePoint: 100, GCSafePoint: 80}, result.state)
	case <-ctx.Done():
		t.Fatal("joined reader did not retry the invalidated load")
	}
	require.Equal(t, int32(2), reads.Load(), "the joined reader must reload invalidated values from storage")
}

func gcStateLoadCompletionGate(t *testing.T, ctx context.Context) (<-chan struct{}, chan<- struct{}) {
	t.Helper()
	loaded := make(chan struct{}, 1)
	resume := make(chan struct{})
	const hook = "github.com/tikv/pd/pkg/gc/afterGCStateLoadCompleted"
	require.NoError(t, failpoint.EnableCall(hook, func() {
		select {
		case loaded <- struct{}{}:
		case <-ctx.Done():
			return
		}
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	return loaded, resume
}

func gcStateInvalidateAfterWrite(t *testing.T, m *GCStateManager, gcSafePoint uint64) {
	t.Helper()
	_, err := m.AdvanceTxnSafePoint(t.Context(), 2, gcSafePoint+20, time.Now())
	require.NoError(t, err)
	_, _, err = m.AdvanceGCSafePoint(t.Context(), 2, gcSafePoint)
	require.NoError(t, err)
	_, _, err = m.AdvanceGCSafePoint(t.Context(), 2, gcSafePoint-1)
	require.ErrorIs(t, err, errs.ErrDecreasingGCSafePoint)
	_, cached := m.gcStateCache.load(2)
	require.False(t, cached)
}

func TestGCStateLoadDirectFallback(t *testing.T) {
	for _, name := range []string{"success", "storage-error", "txn-decode-error", "gc-decode-error", "request-cancel", "request-deadline", "retirement", "request-cancel-before-return", "retirement-before-return"} {
		t.Run(name, func(t *testing.T) {
			var reads atomic.Int32
			rpcContexts := make(chan context.Context, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			loadErr := errors.New("fallback read unavailable")
			storage, m := newGCStateLoaderFixture(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if gcStateLoadTestTxn(req) && reads.Add(1) == 3 {
					var err error
					if name == "storage-error" {
						err = loadErr
					} else {
						err = invoker(ctx, method, req, reply, cc, opts...)
					}
					// Return the already-read response even after cancellation so
					// the loader must check cancellation and leadership itself.
					rpcContexts <- ctx
					select {
					case <-release:
					case <-ctx.Done():
					}
					return err
				}
				return invoker(ctx, method, req, reply, cc, opts...)
			})
			defer unblock()
			type valueKey struct{}
			ctx := context.WithValue(context.Background(), valueKey{}, "foreground")
			var cancelRequest context.CancelFunc
			if name == "request-deadline" {
				ctx, cancelRequest = context.WithTimeout(ctx, 2*time.Second)
			} else {
				ctx, cancelRequest = context.WithTimeout(ctx, 10*time.Second)
			}
			defer cancelRequest()
			shared, resume := gcStateLoadCompletionGate(t, ctx)
			type foregroundResult struct {
				state GCState
				err   error
			}
			foreground := make(chan foregroundResult, 1)
			go func() {
				state, err := m.getGCStateImpl(ctx, 2, true)
				foreground <- foregroundResult{state: state, err: err}
			}()
			for _, target := range []uint64{80, 90} {
				gcWarmupWait(t, shared)
				gcStateInvalidateAfterWrite(t, m, target)
				if target == 90 {
					switch name {
					case "txn-decode-error":
						require.NoError(t, storage.Save(keypath.TxnSafePointPath(2), "broken"))
					case "gc-decode-error":
						require.NoError(t, storage.Save(keypath.GCSafePointPath(2), "broken"))
					}
				}
				select {
				case resume <- struct{}{}:
				case <-ctx.Done():
					t.Fatal("request canceled before resuming the shared reader")
				}
			}
			var rpcCtx context.Context
			select {
			case rpcCtx = <-rpcContexts:
			case <-ctx.Done():
				t.Fatal("fallback read did not start")
			}
			require.Equal(t, "foreground", rpcCtx.Value(valueKey{}))
			generation := m.activeGeneration.Load()
			var stopped <-chan struct{}
			switch name {
			case "request-cancel":
				cancelRequest()
			case "request-deadline":
				deadline, _ := ctx.Deadline()
				rpcDeadline, hasDeadline := rpcCtx.Deadline()
				require.True(t, hasDeadline)
				require.Equal(t, deadline, rpcDeadline)
				gcWarmupWait(t, ctx.Done())
			case "retirement":
				done := make(chan struct{})
				stopped = done
				go func() { m.stopGCStateGeneration(generation); close(done) }()
				gcWarmupWait(t, generation.done)
				gcWarmupWait(t, rpcCtx.Done())
			case "request-cancel-before-return", "retirement-before-return":
				consumed := make(chan struct{})
				resumeReturn := make(chan struct{})
				unblockReturn := sync.OnceFunc(func() { close(resumeReturn) })
				const hook = "github.com/tikv/pd/pkg/gc/beforeGCStateLoadDirectReturn"
				require.NoError(t, failpoint.EnableCall(hook, func() {
					close(consumed)
					select {
					case <-resumeReturn:
					case <-ctx.Done():
					}
				}))
				defer func() { require.NoError(t, failpoint.Disable(hook)) }()
				defer unblockReturn()
				unblock()
				gcWarmupWait(t, consumed)
				// The reader has returned a successful pair and released its lock;
				// only the foreground result branch can now reject the stale result.
				if name == "retirement-before-return" {
					done := make(chan struct{})
					stopped = done
					m.stopGCStateGeneration(generation)
					close(done)
					stop := m.OnNodeBecomesLeader()
					defer stop()
					m.gcStateCache.store(2, gcStateCacheEntry{TxnSafePoint: 120, GCSafePoint: 100})
				} else {
					cancelRequest()
				}
				unblockReturn()
			default:
				unblock()
			}
			var result foregroundResult
			select {
			case result = <-foreground:
			case <-shared:
				t.Fatal("another shared reload started instead of returning the direct read")
			case <-time.After(3 * time.Second):
				t.Fatal("foreground fallback did not finish")
			}
			switch name {
			case "success":
				require.NoError(t, result.err)
				require.Equal(t, GCState{KeyspaceID: 2, IsKeyspaceLevel: true, TxnSafePoint: 110, GCSafePoint: 90}, result.state)
			case "storage-error":
				require.ErrorIs(t, result.err, loadErr)
			case "txn-decode-error", "gc-decode-error":
				require.Error(t, result.err)
			case "request-cancel", "request-cancel-before-return":
				require.ErrorIs(t, result.err, context.Canceled)
				gcWarmupWait(t, rpcCtx.Done())
			case "request-deadline":
				require.ErrorIs(t, result.err, context.DeadlineExceeded)
			case "retirement", "retirement-before-return":
				require.ErrorIs(t, result.err, errs.ErrNotLeader)
				gcWarmupWait(t, stopped)
				if name == "retirement" {
					stop := m.OnNodeBecomesLeader()
					defer stop()
					m.gcStateCache.store(2, gcStateCacheEntry{TxnSafePoint: 120, GCSafePoint: 100})
				}
				m.stopGCStateGeneration(generation)
				state, err := m.getGCStateImpl(context.Background(), 2, true)
				require.NoError(t, err)
				require.Equal(t, uint64(120), state.TxnSafePoint)
				require.Equal(t, uint64(100), state.GCSafePoint)
			}
			require.Equal(t, int32(3), reads.Load(), "two shared reads and one independent fallback must suffice")
			if name != "retirement" && name != "retirement-before-return" {
				_, cached := m.gcStateCache.load(2)
				require.False(t, cached, "fallback must not depend on or repopulate the cache")
			}
		})
	}
}

func TestGCStateLoadDirectFallbackCancellationBeforeManagerLock(t *testing.T) {
	var reads atomic.Int32
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcStateLoadTestTxn(req) {
			reads.Add(1)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shared, resume := gcStateLoadCompletionGate(t, ctx)
	var lockAttempts atomic.Int32
	waiting := make(chan struct{})
	const hook = "github.com/tikv/pd/pkg/gc/beforeGCStateLoadManagerLock"
	require.NoError(t, failpoint.EnableCall(hook, func() {
		if lockAttempts.Add(1) == 3 {
			close(waiting)
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	foreground := make(chan error, 1)
	go func() { _, err := m.getGCStateImpl(ctx, 2, true); foreground <- err }()
	locked := false
	defer func() {
		if locked {
			m.mu.Unlock()
		}
	}()
	for _, target := range []uint64{80, 90} {
		gcWarmupWait(t, shared)
		gcStateInvalidateAfterWrite(t, m, target)
		if target == 90 {
			m.mu.Lock()
			locked = true
		}
		select {
		case resume <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("request canceled before resuming the shared reader")
		}
	}
	gcWarmupWait(t, waiting)
	cancel()
	err := waitForGCStateResult(t, foreground, 3*time.Second, "request cancellation waited for the fallback's manager lock")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int32(2), reads.Load(), "direct I/O must not start while a writer holds the manager lock")
}

func startGCStateBatchForKeyspace(ctx context.Context, m *GCStateManager, generation *gcStateGeneration, id uint32) <-chan error {
	done := make(chan error, 1)
	go func() {
		result, err := m.loadGCStateBatch(ctx, generation, gcStateLoadCandidates(id))
		if err == nil {
			err = result.failed[id]
		}
		done <- err
	}()
	return done
}

func waitForGCStateResult[T any](t *testing.T, result <-chan T, timeout time.Duration, failure string) T {
	t.Helper()
	select {
	case got := <-result:
		return got
	case <-time.After(timeout):
		t.Fatal(failure)
		var zero T
		return zero
	}
}

func startGCStateRead(ctx context.Context, m *GCStateManager, id uint32) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := m.GetGCState(ctx, id, true)
		result <- err
	}()
	return result
}

func requireGCStateReadResult(t *testing.T, reader string, result <-chan error, want error) {
	t.Helper()
	err := waitForGCStateResult(t, result, 5*time.Second, reader+" did not return")
	require.ErrorIs(t, err, want, "%s", reader)
}

func blockGCStateLoad(t *testing.T) (*GCStateManager, <-chan struct{}, func(), *atomic.Int32) {
	t.Helper()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var reads atomic.Int32
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcStateLoadTestTxn(req) {
			reads.Add(1)
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	return m, entered, unblock, &reads
}

func TestGCStateLoadWaiterCancellationAndOverlap(t *testing.T) {
	m, entered, unblock, reads := blockGCStateLoad(t)
	waiting := observeGCStateLoadJoins(t, 2)
	ownerCtx, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	waiterCtx, cancelWaiter := context.WithCancel(t.Context())
	defer cancelWaiter()
	owner := startGCStateRead(ownerCtx, m, 2)
	gcWarmupWait(t, entered)
	// Warmup can hold the generation lock while assembling another batch.
	// Foreground readers must still be able to join and cancel independently.
	generation := m.activeGeneration.Load()
	generation.mu.Lock()
	unlock := sync.OnceFunc(generation.mu.Unlock)
	defer unlock()
	waiter := startGCStateRead(waiterCtx, m, 2)
	liveWaiter := startGCStateRead(t.Context(), m, 2)
	// Both readers have joined the owner's flight before either caller cancels.
	for range 2 {
		waitForGCStateResult(t, waiting, 5*time.Second, "reader did not join the shared GC state load")
	}
	cancelWaiter()
	requireGCStateReadResult(t, "canceled joined reader", waiter, context.Canceled)
	cancelOwner()
	requireGCStateReadResult(t, "canceled owner", owner, context.Canceled)
	unlock()
	// A cache miss for another scope can complete while the first read is still in storage.
	m.gcStateCache.remove(constant.NullKeyspaceID)
	other := startGCStateRead(t.Context(), m, constant.NullKeyspaceID)
	requireGCStateReadResult(t, "reader for unrelated scope", other, nil)
	unblock()
	requireGCStateReadResult(t, "live joined reader", liveWaiter, nil)
	require.Equal(t, int32(1), reads.Load())
}

func TestGCStateLoadWaiterCancellationWhileManagerLocked(t *testing.T) {
	m := newGCStateLoaderManager(t, nil)
	const beforeLock = "github.com/tikv/pd/pkg/gc/beforeGCStateLoadManagerLock"
	const joined = "github.com/tikv/pd/pkg/gc/onGCStateLoadJoined"
	events := make(chan string, 1)
	require.NoError(t, failpoint.EnableCall(beforeLock, func() { events <- "start" }))
	defer func() { require.NoError(t, failpoint.Disable(beforeLock)) }()
	require.NoError(t, failpoint.EnableCall(joined, func(uint32) { events <- "join" }))
	defer func() { require.NoError(t, failpoint.Disable(joined)) }()

	m.mu.Lock()
	unlock := sync.OnceFunc(m.mu.Unlock)
	defer unlock()
	// Even with just one caller at a time, retries must reuse the loader
	// left waiting for the read lock by the first canceled request.
	for _, want := range []string{"start", "join", "join"} {
		ctx, cancel := context.WithCancel(t.Context())
		result := startGCStateRead(ctx, m, constant.NullKeyspaceID)
		select {
		case event := <-events:
			cancel()
			require.Equal(t, want, event)
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("reader neither started nor joined a load")
		}
		requireGCStateReadResult(t, "canceled reader", result, context.Canceled)
	}
	unlock()
	// The leader-owned load can still fill the cache after its only waiter leaves.
	require.Eventually(t, func() bool {
		_, ok := m.gcStateCache.load(constant.NullKeyspaceID)
		return ok
	}, 5*time.Second, 10*time.Millisecond)
}

func TestGetGCStateCancelsKeyspaceMetadataReadOnCacheHit(t *testing.T) {
	const id = 2
	var block atomic.Bool
	entered := make(chan struct{})
	exited := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if read, ok := req.(*etcdserverpb.RangeRequest); ok && block.Load() && string(read.Key) == keypath.KeyspaceMetaPath(id) {
			close(entered)
			defer close(exited)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	m.gcStateCache.store(id, gcStateCacheEntry{TxnSafePoint: 100, GCSafePoint: 50})
	block.Store(true)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type result struct {
		state GCState
		err   error
	}
	read := make(chan result, 1)
	go func() {
		state, err := m.GetGCState(ctx, id, true)
		read <- result{state: state, err: err}
	}()
	gcWarmupWait(t, entered)
	cancel()
	gcWarmupWait(t, exited)
	got := waitForGCStateResult(t, read, 5*time.Second, "request did not return when the metadata read was canceled")
	require.ErrorIs(t, got.err, context.Canceled)
	require.Empty(t, got.state)
}

func TestGCReadCancellationReachesStorage(t *testing.T) {
	const id = 2
	type blockReadKey struct{}
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		read, ok := req.(*etcdserverpb.RangeRequest)
		if block, tagged := ctx.Value(blockReadKey{}).(func(context.Context) error); ok && tagged {
			switch string(read.Key) {
			case keypath.KeyspaceMetaPath(id), keypath.GCSafePointPath(constant.NullKeyspaceID), keypath.GlobalGCBarrierPrefix():
				return block(ctx)
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	m.gcStateCache.store(id, gcStateCacheEntry{TxnSafePoint: 100, GCSafePoint: 50})
	for _, tc := range []struct {
		name string
		read func(context.Context) error
	}{
		{"legacy metadata on cache hit", func(ctx context.Context) error {
			_, err := m.CompatibleLoadGCSafePoint(ctx, id)
			return err
		}},
		{"legacy safe point", func(ctx context.Context) error {
			_, err := m.CompatibleLoadGCSafePoint(ctx, constant.NullKeyspaceID)
			return err
		}},
		{"global barriers", func(ctx context.Context) error {
			_, err := m.LoadAllGlobalGCBarriers(ctx)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered := make(chan struct{})
			storageErr := make(chan error, 1)
			ctx = context.WithValue(ctx, blockReadKey{}, func(storageCtx context.Context) error {
				close(entered)
				<-storageCtx.Done()
				storageErr <- storageCtx.Err()
				return storageCtx.Err()
			})
			read := func(ctx context.Context) <-chan error {
				done := make(chan error, 1)
				go func() { done <- tc.read(ctx) }()
				return done
			}
			caller := read(ctx)
			gcWarmupWait(t, entered)
			other := read(t.Context())
			cancel()
			requireGCStateReadResult(t, "storage", storageErr, context.Canceled)
			requireGCStateReadResult(t, "canceled reader", caller, context.Canceled)
			requireGCStateReadResult(t, "independent reader", other, nil)
		})
	}
}

func TestGCReadRetriesTransientUnavailable(t *testing.T) {
	type retryKey string
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// Inject the same fault if a point or prefix read is wrapped in a transaction.
		read, _ := req.(*etcdserverpb.RangeRequest)
		if txn, ok := req.(*etcdserverpb.TxnRequest); ok && len(txn.Success) == 1 {
			read = txn.Success[0].GetRequestRange()
		}
		if attempts, ok := ctx.Value(retryKey(read.GetKey())).(*atomic.Int32); ok && attempts.Add(1) == 1 {
			return status.Error(codes.Unavailable, "transport is closing")
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	barrier := endpoint.NewGlobalGCBarrier("backup", 100, nil)
	require.NoError(t, m.gcMetaStorage.RunInGCStateTransaction(t.Context(), func(wb *endpoint.GCStateWriteBatch) error {
		if err := wb.SetGCSafePoint(constant.NullKeyspaceID, 50); err != nil {
			return err
		}
		return wb.SetGlobalGCBarrier(barrier)
	}))

	t.Run("legacy safe point", func(t *testing.T) {
		var attempts atomic.Int32
		ctx := context.WithValue(t.Context(), retryKey(keypath.GCSafePointPath(constant.NullKeyspaceID)), &attempts)
		safePoint, err := m.CompatibleLoadGCSafePoint(ctx, constant.NullKeyspaceID)
		require.NoError(t, err)
		require.Equal(t, uint64(50), safePoint)
		require.Equal(t, int32(2), attempts.Load())
	})
	t.Run("global barriers", func(t *testing.T) {
		var attempts atomic.Int32
		ctx := context.WithValue(t.Context(), retryKey(keypath.GlobalGCBarrierPrefix()), &attempts)
		barriers, err := m.LoadAllGlobalGCBarriers(ctx)
		require.NoError(t, err)
		require.Equal(t, []*endpoint.GlobalGCBarrier{barrier}, barriers)
		require.Equal(t, int32(2), attempts.Load())
	})
}

func blockGCStateBarrierSnapshot(t *testing.T, globalBarriers bool) (*GCStateManager, <-chan struct{}, <-chan error) {
	t.Helper()
	entered := make(chan struct{})
	storageErr := make(chan error, 1)
	release := make(chan struct{})

	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		txn, ok := req.(*etcdserverpb.TxnRequest)
		if ok && len(txn.Compare) == 0 && txnReadsKey(txn, keypath.GCBarrierPrefix(constant.NullKeyspaceID)) &&
			(!globalBarriers || txnReadsKey(txn, keypath.GlobalGCBarrierPrefix())) {
			close(entered)
			select {
			case <-ctx.Done():
				storageErr <- ctx.Err()
				return ctx.Err()
			case <-release:
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})

	t.Cleanup(func() { close(release) })
	return m, entered, storageErr
}

func startGCStateBarrierWriter(t *testing.T, m *GCStateManager, entered <-chan struct{}) <-chan error {
	t.Helper()
	gcWarmupWait(t, entered)
	if m.mu.TryLock() {
		m.mu.Unlock()
		t.Fatal("snapshot released the manager lock before storage returned")
	}
	write := make(chan error, 1)
	go func() {
		_, err := m.SetGCBarrier(t.Context(), constant.NullKeyspaceID, "after-cancel", gcTestTS(100), time.Hour, time.Now())
		write <- err
	}()
	return write
}

func TestGetGCStateCancelsDedicatedSnapshotAndReleasesReadLock(t *testing.T) {
	m, entered, storageErr := blockGCStateBarrierSnapshot(t, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type result struct {
		state    GCState
		barriers []*endpoint.GlobalGCBarrier
		err      error
	}
	read := make(chan result, 1)
	go func() {
		state, barriers, err := m.GetGCStateWithGlobalGCBarriers(ctx, constant.NullKeyspaceID, false)
		read <- result{state: state, barriers: barriers, err: err}
	}()
	write := startGCStateBarrierWriter(t, m, entered)
	cancel()
	requireGCStateReadResult(t, "snapshot storage transaction", storageErr, context.Canceled)
	got := waitForGCStateResult(t, read, 5*time.Second, "canceled snapshot request did not return")
	require.ErrorIs(t, got.err, context.Canceled)
	require.Empty(t, got.state)
	require.Nil(t, got.barriers)
	requireGCStateReadResult(t, "queued writer", write, nil)
}

func TestGCStateLoadFailureWakesJoinedReaders(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var fail atomic.Bool
	fail.Store(true)
	loadErr := errors.New("load unavailable")
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcStateLoadTestTxn(req) && fail.Load() {
			entered <- struct{}{}
			select {
			case <-release:
				return loadErr
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	joined := observeGCStateLoadJoins(t, 2)
	completed, resume := gcStateLoadCompletionGate(t, t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	owner := startGCStateRead(ctx, m, 2)
	gcWarmupWait(t, entered)
	waiter := startGCStateRead(ctx, m, 2)
	liveWaiter := startGCStateRead(t.Context(), m, 2)
	for range 2 {
		waitForGCStateResult(t, joined, 5*time.Second, "reader did not join the shared GC state load")
	}
	unblock()
	// All callers have received the same storage failure. Cancel the owner
	// and one joined waiter just before they decide which error to return.
	for range 3 {
		gcWarmupWait(t, completed)
	}
	cancel()
	close(resume)
	requireGCStateReadResult(t, "canceled owner", owner, context.Canceled)
	requireGCStateReadResult(t, "canceled joined reader", waiter, context.Canceled)
	requireGCStateReadResult(t, "live joined reader", liveWaiter, loadErr)
	_, ok := m.gcStateCache.load(2)
	require.False(t, ok)
	fail.Store(false)
	state, err := m.getGCStateImpl(context.Background(), 2, true)
	require.NoError(t, err)
	require.Equal(t, GCState{KeyspaceID: 2, IsKeyspaceLevel: true}, state)
}

func TestGCStateLoadOverlappingBatchesCompleteOwnedScopesIndependently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	loadErr := errors.New("overlapping batch unavailable")
	reads := make(chan []string, 4)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if txn := gcWarmupRead(req); txn != nil {
			keys := make([]string, 0, len(txn.Success))
			for _, op := range txn.Success {
				keys = append(keys, string(op.GetRequestRange().GetKey()))
			}
			reads <- keys
			if keys[0] == keypath.TxnSafePointPath(1) {
				close(entered)
				select {
				case <-release:
					return loadErr
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	seedGCStateSafePoints(t, m, 3)

	generation := m.activeGeneration.Load()
	type batchResult struct {
		result gcStateLoadResult
		err    error
	}
	first := make(chan batchResult, 1)
	go func() {
		result, err := m.loadGCStateBatch(ctx, generation, gcStateLoadCandidates(1, 2))
		first <- batchResult{result: result, err: err}
	}()
	gcWarmupWait(t, entered)
	second := make(chan batchResult, 1)
	go func() {
		result, err := m.loadGCStateBatch(ctx, generation, gcStateLoadCandidates(2, 3))
		second <- batchResult{result: result, err: err}
	}()
	var overlap gcStateLoadResult
	select {
	case result := <-second:
		require.NoError(t, result.err)
		overlap = result.result
	case <-ctx.Done():
		t.Fatal("owned scope C waited for joined scope B")
	}
	// The [B, C] result must publish C before [A, B] finishes, while keeping
	// B attached to its original flight instead of reading that pair again.
	require.Equal(t, []uint32{3}, overlap.completed)
	require.Empty(t, overlap.failed)
	require.Len(t, overlap.joined, 1)
	flight := overlap.joined[2]
	require.NotNil(t, flight)
	select {
	case <-flight.done:
		t.Fatal("joined scope B completed before its storage read was released")
	default:
	}
	entry, ok := m.gcStateCache.load(3)
	require.True(t, ok)
	require.Equal(t, gcStateCacheEntry{TxnSafePoint: 90, GCSafePoint: 70}, entry)
	unblock()
	require.ErrorIs(t, flight.wait(ctx), loadErr)
	select {
	case result := <-first:
		require.NoError(t, result.err)
		require.Empty(t, result.result.completed)
		require.Len(t, result.result.failed, 2)
		require.ErrorIs(t, result.result.failed[1], loadErr)
		require.Same(t, result.result.failed[2], flight.err)
	case <-ctx.Done():
		t.Fatal("failed batch did not finish")
	}
	for _, id := range []uint32{1, 2} {
		_, cached := m.gcStateCache.load(id)
		require.False(t, cached)
	}
	entry, ok = m.gcStateCache.load(3)
	require.True(t, ok)
	require.Equal(t, gcStateCacheEntry{TxnSafePoint: 90, GCSafePoint: 70}, entry)
	require.Len(t, reads, 2)
	require.Equal(t, []string{keypath.TxnSafePointPath(1), keypath.GCSafePointPath(1), keypath.TxnSafePointPath(2), keypath.GCSafePointPath(2)}, <-reads)
	require.Equal(t, []string{keypath.TxnSafePointPath(3), keypath.GCSafePointPath(3)}, <-reads)
	require.Empty(t, reads, "overlapping scope B must be read only by the first batch")
}

func requireStoredGCStateSafePoints(t *testing.T, m *GCStateManager, id uint32, txnSafePoint, gcSafePoint uint64) {
	t.Helper()
	values, err := m.gcMetaStorage.LoadGCSafePointPairs(context.Background(), []uint32{id})
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.NoError(t, values[0].Err)
	require.Equal(t, id, values[0].KeyspaceID)
	require.Equal(t, txnSafePoint, values[0].TxnSafePoint)
	require.Equal(t, gcSafePoint, values[0].GCSafePoint)
}

func TestGCStateLoadPublicationPrecedesSafePointWriter(t *testing.T) {
	m := newGCStateLoaderManager(t, nil)
	for _, tc := range []struct {
		name string
		want gcStateCacheEntry
	}{
		{name: "txn safe point", want: gcStateCacheEntry{TxnSafePoint: 120, GCSafePoint: 70}},
		{name: "GC safe point", want: gcStateCacheEntry{TxnSafePoint: 90, GCSafePoint: 80}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(m.OnNodeBecomesLeader())
			seedGCStateSafePoints(t, m, 2)
			read, unblock := pauseGCStateBatchRead(t)
			loaded := startGCStateBatchForKeyspace(context.Background(), m, m.activeGeneration.Load(), 2)
			gcWarmupWait(t, read)
			written := make(chan error, 1)
			go func() {
				var err error
				if tc.want.TxnSafePoint == 120 {
					_, err = m.AdvanceTxnSafePoint(t.Context(), 2, 120, time.Now())
				} else {
					_, _, err = m.AdvanceGCSafePoint(t.Context(), 2, 80)
				}
				written <- err
			}()
			// A pending writer prevents new readers from taking the RWMutex.
			// This proves the real writer reached the lock, without a timing sleep.
			require.Eventually(t, func() bool {
				if m.mu.TryRLock() {
					m.mu.RUnlock()
					return false
				}
				return true
			}, 3*time.Second, time.Millisecond, "safe-point writer did not queue behind publication")
			select {
			case err := <-written:
				t.Fatalf("writer completed before the old read was published: %v", err)
			default:
			}
			requireStoredGCStateSafePoints(t, m, 2, 90, 70)
			unblock()
			for _, done := range []<-chan error{loaded, written} {
				err := waitForGCStateResult(t, done, 3*time.Second, "loader or writer did not finish after releasing publication")
				require.NoError(t, err)
			}
			entry, ok := m.gcStateCache.load(2)
			require.True(t, ok)
			require.Equal(t, tc.want, entry, "late publication must not overwrite the writer's newer state")
			requireStoredGCStateSafePoints(t, m, 2, tc.want.TxnSafePoint, tc.want.GCSafePoint)
		})
	}
}

func TestGCStateLeadershipCancelsLoadBeforeLock(t *testing.T) {
	entered := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	var block atomic.Bool
	block.Store(true)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcStateLoadTestTxn(req) && block.Load() {
			entered <- struct{}{}
			<-ctx.Done()
			canceled <- struct{}{}
			return ctx.Err()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	generation := m.activeGeneration.Load()
	loaded := make(chan error, 1)
	go func() { _, err := m.getGCStateImpl(context.Background(), 2, true); loaded <- err }()
	<-entered
	stopped := make(chan struct{})
	go func() { m.stopGCStateGeneration(generation); close(stopped) }()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("retirement waited for manager lock before canceling I/O")
	}
	require.ErrorIs(t, <-loaded, errs.ErrNotLeader)
	<-stopped
	require.False(t, m.nodeIsLeader())
	block.Store(false)
	stop := m.OnNodeBecomesLeader()
	defer stop()
	state, err := m.getGCStateImpl(context.Background(), 2, true)
	require.NoError(t, err)
	require.Equal(t, uint64(0), state.TxnSafePoint)
}

func TestGCStateGenerationCancellationCancelsAllBatches(t *testing.T) {
	entered := make(chan struct{}, 2)
	canceled := make(chan struct{}, 2)
	release := make(chan struct{})
	defer close(release)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcWarmupRead(req) != nil {
			entered <- struct{}{}
			select {
			case <-ctx.Done():
				canceled <- struct{}{}
				return ctx.Err()
			case <-release:
				return context.Canceled
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	generation := m.activeGeneration.Load()
	require.Nil(t, generation.index, "foreground-only generations must also own a cancellation domain")
	require.NotNil(t, generation.cancel)
	results := make(chan error, 2)
	for _, id := range []uint32{2, 3} {
		go func() {
			result, err := m.loadGCStateBatch(context.Background(), generation, gcStateLoadCandidates(id))
			if err == nil {
				err = result.failed[id]
			}
			results <- err
		}()
	}
	for range 2 {
		gcWarmupWait(t, entered)
	}
	// Exercise the common cancellation domain directly, without retirement's
	// flight notification or any per-batch registration traversal.
	generation.cancel()
	for range 2 {
		gcWarmupWait(t, canceled)
		err := waitForGCStateResult(t, results, 3*time.Second, "batch did not complete after generation cancellation")
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Same(t, generation, m.activeGeneration.Load())
	for _, id := range []uint32{2, 3} {
		_, cached := m.gcStateCache.load(id)
		require.False(t, cached)
	}
}

func TestGCStateLoadBatchInputCancellation(t *testing.T) {
	type valueKey struct{}
	rpcContexts := make(chan context.Context, 1)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gcStateLoadTestTxn(req) {
			rpcContexts <- ctx
			<-ctx.Done()
			return ctx.Err()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	for _, deadline := range []bool{false, true} {
		name := "cancellation"
		if deadline {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			generation := m.activeGeneration.Load()
			ctx := context.WithValue(context.Background(), valueKey{}, "batch")
			var cancelLoad context.CancelFunc
			wantErr := context.Canceled
			if deadline {
				ctx, cancelLoad = context.WithTimeout(ctx, time.Second)
				wantErr = context.DeadlineExceeded
			} else {
				ctx, cancelLoad = context.WithCancel(ctx)
			}
			defer cancelLoad()
			loaded := startGCStateBatchForKeyspace(ctx, m, generation, 2)
			rpcCtx := waitForGCStateResult(t, rpcContexts, 5*time.Second, "batch did not start its storage transaction")
			require.Equal(t, "batch", rpcCtx.Value(valueKey{}))
			if deadline {
				inputDeadline, _ := ctx.Deadline()
				rpcDeadline, hasDeadline := rpcCtx.Deadline()
				require.True(t, hasDeadline)
				require.Equal(t, inputDeadline, rpcDeadline)
			}
			if !deadline {
				cancelLoad()
			}
			err := waitForGCStateResult(t, loaded, 3*time.Second, "batch ignored input context cancellation")
			require.ErrorIs(t, err, wantErr)
			require.Same(t, generation, m.activeGeneration.Load())
			_, cached := m.gcStateCache.load(2)
			require.False(t, cached)
		})
	}
}

func TestGCStateLoadCancelBeforePublication(t *testing.T) {
	m := newGCStateLoaderManager(t, nil)
	read, unblock := pauseGCStateBatchRead(t)
	generation := m.activeGeneration.Load()
	loaded := make(chan error, 1)
	go func() { _, err := m.getGCStateImpl(context.Background(), 2, true); loaded <- err }()
	<-read
	stopped := make(chan struct{})
	go func() { m.stopGCStateGeneration(generation); close(stopped) }()
	<-generation.done
	unblock()
	require.ErrorIs(t, <-loaded, errs.ErrNotLeader)
	<-stopped
	_, ok := m.gcStateCache.load(2)
	require.False(t, ok)
}

func TestGCStateLoadChecksAfterManagerLock(t *testing.T) {
	m := newGCStateLeaderWithoutStorage(t)
	generation := m.activeGeneration.Load()
	ctx, cancelLoad := context.WithCancel(context.Background())
	m.mu.Lock()
	started := make(chan struct{})
	require.NoError(t, failpoint.EnableCall("github.com/tikv/pd/pkg/gc/beforeGCStateLoadManagerLock", func() { close(started) }))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/gc/beforeGCStateLoadManagerLock"))
	}()
	result := startGCStateBatchForKeyspace(ctx, m, generation, 2)
	<-started
	cancelLoad()
	m.mu.Unlock()
	require.ErrorIs(t, <-result, context.Canceled)
	_, ok := m.gcStateCache.load(2)
	require.False(t, ok)
}

func TestGCStateLoadCancellationDuringAssembly(t *testing.T) {
	for _, retire := range []bool{false, true} {
		name := "cancellation"
		if retire {
			name = "retirement"
		}
		t.Run(name, func(t *testing.T) {
			m := newGCStateLeaderWithoutStorage(t)
			generation := m.activeGeneration.Load()
			defer m.stopGCStateGeneration(generation)
			ctx, cancelLoad := context.WithCancel(context.Background())
			defer cancelLoad()
			pending := true
			wantErr := context.Canceled
			if retire {
				wantErr = errs.ErrNotLeader
			}
			result, err := m.loadGCStateBatch(ctx, generation, func() (uint32, bool) {
				if pending {
					pending = false
					return 2, true
				}
				// End assembly after a flight has already been claimed. Retirement
				// gates new work before it can acquire the generation lock itself.
				if retire {
					m.activeGeneration.CompareAndSwap(generation, nil)
				} else {
					cancelLoad()
				}
				return 0, false
			})
			require.NoError(t, err)
			require.ErrorIs(t, result.failed[2], wantErr)
			require.Empty(t, result.completed)
			_, cached := m.gcStateCache.load(2)
			require.False(t, cached)
			generation.mu.Lock()
			flights := len(generation.flights)
			generation.mu.Unlock()
			require.Zero(t, flights, "claimed flights must complete on cancellation")
			writerDone := make(chan struct{})
			go func() {
				m.mu.Lock()
				m.gcStateCache.remove(2)
				m.mu.Unlock()
				close(writerDone)
			}()
			gcWarmupWait(t, writerDone)
		})
	}
}

func TestGCStateLoadMissBeforeFlightRetires(t *testing.T) {
	m, entered, unblock, reads := blockGCStateLoad(t)
	owner := make(chan error, 1)
	go func() { _, err := m.getGCStateImpl(context.Background(), 2, true); owner <- err }()
	<-entered
	missed := make(chan struct{})
	resume := make(chan struct{})
	resumeReader := sync.OnceFunc(func() { close(resume) })
	defer resumeReader()
	require.NoError(t, failpoint.EnableCall("github.com/tikv/pd/pkg/gc/getGCStateBeforeSlowPath", func() { close(missed); <-resume }))
	defer func() { require.NoError(t, failpoint.Disable("github.com/tikv/pd/pkg/gc/getGCStateBeforeSlowPath")) }()
	waiter := make(chan error, 1)
	go func() { _, err := m.getGCStateImpl(context.Background(), 2, true); waiter <- err }()
	<-missed
	unblock()
	require.NoError(t, <-owner)
	resumeReader()
	require.NoError(t, <-waiter)
	require.Equal(t, int32(1), reads.Load(), "cache recheck and flight claim must not race completed publication")
}

func TestGCStateLeadershipResetWaitsForOldPublication(t *testing.T) {
	m := newGCStateLoaderManager(t, nil)
	oldStop := m.OnNodeBecomesLeader()
	old := m.activeGeneration.Load()
	read, unblock := pauseGCStateBatchRead(t)
	defer unblock()
	loaded := make(chan error, 1)
	go func() { _, err := m.getGCStateImpl(context.Background(), 2, true); loaded <- err }()
	<-read
	reset := make(chan func(), 1)
	go func() { reset <- m.OnNodeBecomesLeader() }()
	<-old.done
	require.Nil(t, m.activeGeneration.Load(), "new generation cannot publish before old batch releases manager RLock")
	require.False(t, m.nodeIsLeader(), "the previous cache must be ineligible before the reset takes the manager lock")
	unblock()
	require.ErrorIs(t, <-loaded, errs.ErrNotLeader)
	newStop := <-reset
	defer newStop()
	current := m.activeGeneration.Load()
	require.NotSame(t, old, current)
	m.gcStateCache.store(2, gcStateCacheEntry{TxnSafePoint: 30, GCSafePoint: 20})
	oldStop()
	oldStop()
	require.Same(t, current, m.activeGeneration.Load())
	state, err := m.GetGCState(t.Context(), 2, true)
	require.NoError(t, err)
	require.Equal(t, uint64(30), state.TxnSafePoint)
	require.Equal(t, uint64(20), state.GCSafePoint)
	newStop()
	newStop()
	require.False(t, m.nodeIsLeader())
	_, cached := m.gcStateCache.load(2)
	require.False(t, cached)
}
