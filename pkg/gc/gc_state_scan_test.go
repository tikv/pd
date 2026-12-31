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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/server/config"
)

type gcScanResult struct {
	states map[uint32]GCState
	err    error
}

func startGCScan(ctx context.Context, m *GCStateManager, exclude bool) <-chan gcScanResult {
	result := make(chan gcScanResult, 1)
	go func() {
		states, err := m.GetAllKeyspacesGCStates(ctx, exclude)
		result <- gcScanResult{states, err}
	}()
	return result
}

func requireGCScanResult(t *testing.T, result <-chan gcScanResult, want error) map[uint32]GCState {
	t.Helper()
	select {
	case got := <-result:
		require.ErrorIs(t, got.err, want)
		if want != nil {
			require.Nil(t, got.states)
		}
		return got.states
	case <-time.After(5 * time.Second):
		t.Fatal("GC scan did not return")
		return nil
	}
}

// Hold a page in storage so synctest can wait for callers to join the next batch.
type gcScanPageStorage struct {
	endpoint.KeyspaceStorage
	entered chan context.Context
	release chan struct{}
}

func (s *gcScanPageStorage) LoadRangeKeyspaceWithContext(ctx context.Context, startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error) {
	select {
	case s.entered <- ctx:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.release:
		return s.KeyspaceStorage.LoadRangeKeyspaceWithContext(ctx, startID, limit)
	}
}

func TestGCScanWaiterCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
		pages := &gcScanPageStorage{store, make(chan context.Context), make(chan struct{})}
		ks := keyspace.NewKeyspaceManager(t.Context(), pages, nil, nil, nil, nil, nil)
		m := NewGCStateManager(store.GetGCStateProvider(), config.PDServerConfig{}, ks, nil, nil, 0)
		t.Cleanup(m.OnNodeBecomesLeader())
		m.gcStateCache.store(constant.NullKeyspaceID, gcStateCacheEntry{TxnSafePoint: 100})
		want := map[uint32]GCState{constant.NullKeyspaceID: {KeyspaceID: constant.NullKeyspaceID, TxnSafePoint: 100}}
		scan := m.activeGeneration.Load().scanWithoutBarriers
		for _, cancelBoth := range []bool{true, false} {
			before := scan.ExecCount()
			a := startGCScan(t.Context(), m, true)
			<-pages.entered
			ctxB, cancelB := context.WithCancel(t.Context())
			ctxC, cancelC := context.WithCancel(t.Context())
			b := startGCScan(ctxB, m, true)
			c := startGCScan(ctxC, m, true)
			synctest.Wait()
			pages.release <- struct{}{}
			require.Equal(t, want, requireGCScanResult(t, a, nil))
			page := <-pages.entered
			cancelB()
			requireGCScanResult(t, b, context.Canceled)
			synctest.Wait()
			require.NoError(t, page.Err())
			if cancelBoth {
				cancelC()
				requireGCScanResult(t, c, context.Canceled)
				synctest.Wait()
				require.ErrorIs(t, page.Err(), context.Canceled)
			} else {
				pages.release <- struct{}{}
				require.Equal(t, want, requireGCScanResult(t, c, nil))
				cancelC()
			}
			require.Equal(t, before+2, scan.ExecCount())
		}
	})
}

func TestGCScanLeadershipChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
		ks := keyspace.NewKeyspaceManager(t.Context(), store, nil, nil, nil, nil, nil)
		m := NewGCStateManager(store.GetGCStateProvider(), config.PDServerConfig{}, ks, nil, nil, 1)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		requireGCScanResult(t, startGCScan(ctx, m, true), context.Canceled)
		requireGCScanResult(t, startGCScan(t.Context(), m, true), errs.ErrNotLeader)

		t.Cleanup(m.OnNodeBecomesLeader())
		old := m.activeGeneration.Load()
		m.gcStateCache.store(constant.NullKeyspaceID, gcStateCacheEntry{})
		m.gcStateCache.store(2, gcStateCacheEntry{})
		evicting, release := make(chan struct{}), make(chan struct{})
		const hook = "github.com/tikv/pd/pkg/gc/beforeGCStateScanEviction"
		require.NoError(t, failpoint.EnableCall(hook, func() { close(evicting); <-release }))
		defer func() { require.NoError(t, failpoint.Disable(hook)) }()
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()
		first := startGCScan(t.Context(), m, true)
		gcWarmupWait(t, evicting)
		queued := startGCScan(t.Context(), m, true)
		synctest.Wait()

		t.Cleanup(m.OnNodeBecomesLeader())
		requireGCScanResult(t, first, errs.ErrNotLeader)
		requireGCScanResult(t, queued, errs.ErrNotLeader)
		m.gcStateCache.store(constant.NullKeyspaceID, gcStateCacheEntry{TxnSafePoint: 100})
		states := requireGCScanResult(t, startGCScan(t.Context(), m, true), nil)
		require.Equal(t, uint64(100), states[constant.NullKeyspaceID].TxnSafePoint)

		// Even before asynchronous cancellation reaches an old reader, it
		// cannot start a shared load or migration in the new generation.
		for _, exclude := range []bool{false, true} {
			_, err := m.getGCStateForScan(t.Context(), old, 2, exclude)
			require.ErrorIs(t, err, errs.ErrNotLeader)
		}
		entry := gcStateCacheEntry{TxnSafePoint: 200}
		m.gcStateCache.store(2, entry)
		resume()
		synctest.Wait()
		require.Equal(t, int64(1), old.scanWithoutBarriers.ExecCount())
		cached, ok := m.gcStateCache.load(2)
		require.True(t, ok)
		require.Equal(t, entry, cached)
	})
}

func isGCScanPage(req any) bool {
	r, ok := req.(*etcdserverpb.RangeRequest)
	return ok && len(r.RangeEnd) > 0 && strings.HasPrefix(string(r.Key), keypath.KeyspaceMetaPrefix())
}

func TestGCScanInterruptedSecondPage(t *testing.T) {
	var remaining atomic.Int32
	entered := make(chan context.Context, 1)
	fail := make(chan struct{}, 1)
	defer close(fail)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if isGCScanPage(req) && remaining.Add(-1) == 0 {
			entered <- ctx
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-fail:
				return errors.New("second page unavailable")
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	const batch = "github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize"
	require.NoError(t, failpoint.Enable(batch, "return(1)"))
	defer func() { require.NoError(t, failpoint.Disable(batch)) }()

	entry := gcStateCacheEntry{TxnSafePoint: 100}
	m.gcStateCache.store(2, entry)
	for _, exclude := range []bool{false, true} {
		for _, interrupt := range []bool{true, false} {
			remaining.Store(2)
			ctx, cancel := context.WithCancel(t.Context())
			result := startGCScan(ctx, m, exclude)
			var page context.Context
			select {
			case page = <-entered:
			case <-time.After(5 * time.Second):
				cancel()
				t.Fatal("scan did not request the second page")
			}
			if interrupt {
				cancel()
				requireGCScanResult(t, result, context.Canceled)
				gcWarmupWait(t, page.Done())
				require.ErrorIs(t, page.Err(), context.Canceled)
			} else {
				fail <- struct{}{}
				got := <-result
				cancel()
				require.ErrorContains(t, got.err, "second page unavailable")
				require.Nil(t, got.states)
			}
			cached, ok := m.gcStateCache.load(2)
			require.True(t, ok)
			require.Equal(t, entry, cached)
		}
	}
}

func TestGCScanCancelsBarrierSnapshot(t *testing.T) {
	const id = constant.NullKeyspaceID
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	storageErr := make(chan error, 1)
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if txn, ok := req.(*etcdserverpb.TxnRequest); ok && len(txn.Compare) == 0 && txnReadsKey(txn, keypath.GCBarrierPrefix(id)) {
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
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := startGCScan(ctx, m, false)
	gcWarmupWait(t, entered)
	if m.mu.TryLock() {
		m.mu.Unlock()
		t.Fatal("snapshot released the manager lock before the read finished")
	}
	write := make(chan error, 1)
	go func() {
		_, err := m.SetGCBarrier(t.Context(), id, "after-cancel", gcTestTS(100), time.Hour, time.Now())
		write <- err
	}()
	cancel()
	requireGCScanResult(t, result, context.Canceled)
	requireGCStateReadResult(t, "snapshot storage transaction", storageErr, context.Canceled)
	requireGCStateReadResult(t, "queued writer", write, nil)
}

func TestGCScanCancellationPreservesSharedLoad(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var pages, loads atomic.Int32
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if isGCScanPage(req) {
			pages.Add(1)
		}
		if gcStateLoadTestTxn(req) && loads.Add(1) == 1 {
			close(entered)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	reader := startGCStateRead(t.Context(), m, 2)
	gcWarmupWait(t, entered)
	joined := make(chan struct{})
	const hook = "github.com/tikv/pd/pkg/gc/onGCStateLoadJoined"
	require.NoError(t, failpoint.EnableCall(hook, func(id uint32) {
		if id == 2 {
			close(joined)
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	pages.Store(0)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := startGCScan(ctx, m, true)
	gcWarmupWait(t, joined)
	cancel()
	requireGCScanResult(t, result, context.Canceled)
	scan := m.activeGeneration.Load().scanWithoutBarriers
	require.Eventually(t, func() bool { return scan.ExecCount() == 1 }, 5*time.Second, time.Millisecond)
	require.Equal(t, int32(1), pages.Load())
	unblock()
	requireGCStateReadResult(t, "shared reader", reader, nil)
	_, ok := m.gcStateCache.load(2)
	require.True(t, ok)
	require.Equal(t, int32(1), loads.Load())
}
