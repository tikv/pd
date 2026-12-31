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
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestGCWriteLeadershipLostBeforeCommit(t *testing.T) {
	const id = constant.NullKeyspaceID
	ctx, now := t.Context(), time.Now()
	storage, provider, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{useNextGenGC: true})
	defer clean()
	defer cancel()
	_, err := m.AdvanceTxnSafePoint(ctx, id, 100, now)
	require.NoError(t, err)
	_, _, err = m.AdvanceGCSafePoint(ctx, id, 50)
	require.NoError(t, err)
	_, err = m.SetGCBarrier(ctx, id, "expired", 110, time.Minute, now)
	require.NoError(t, err)
	revision, err := storage.Load(keypath.GCStateRevisionPath())
	require.NoError(t, err)
	later := now.Add(time.Hour)
	stale := m.NewRequest()
	term := stale.generation.term
	next, err := m.etcdClient.Grant(ctx, 60)
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		write func(StateRequest) error
	}{
		{"txn", func(r StateRequest) error { _, err := r.AdvanceTxnSafePoint(ctx, id, 200, later); return err }},
		{"gc", func(r StateRequest) error { _, _, err := r.AdvanceGCSafePoint(ctx, id, 90); return err }},
		{"legacy-empty", func(r StateRequest) error { _, _, err := r.CompatibleUpdateGCSafePoint(ctx, id, 0); return err }},
		{"gc-worker-v1", func(r StateRequest) error {
			_, _, err := r.UpdateServiceSafePointV1(ctx, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, later)
			return err
		}},
		{"gc-worker-v2", func(r StateRequest) error {
			_, _, err := r.CompatibleUpdateServiceGCSafePoint(ctx, id, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, later)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			_, err := m.etcdClient.Put(ctx, term.LeaderKey(), term.LeaderValue(), clientv3.WithLease(term.LeaseID()))
			re.NoError(err)
			stop := m.OnNodeBecomesLeader(term)
			defer stop()
			w, err := m.WatchGCStates(ctx, true)
			re.NoError(err)
			defer w.Close()
			re.ErrorIs(tc.write(StateRequest{}), errs.ErrNotLeader)
			re.ErrorIs(tc.write(stale), errs.ErrNotLeader, "an old request must not borrow the active generation")
			wrapper := &gcStateTestKV{Base: storage.Base, beforeCommit: func() {
				// Only the etcd lease changes. Local checks still consider the term active.
				_, err := m.etcdClient.Put(ctx, term.LeaderKey(), term.LeaderValue(), clientv3.WithLease(next.ID))
				re.NoError(err)
				re.True(m.nodeIsLeader())
			}}
			m.gcMetaStorage = endpoint.NewStorageEndpoint(wrapper, nil).GetGCStateProvider()
			defer func() { m.gcMetaStorage = provider }()
			re.ErrorIs(tc.write(m.NewRequest()), errs.ErrNotLeader)
			re.False(m.nodeIsLeader())
			re.ErrorIs(w.Err(), errs.ErrNotLeader, "idle watches must end before cluster cleanup")
			re.Empty(w.liveCh)
			_, cached := m.gcStateCache.load(id)
			re.False(cached)
			after, err := storage.Load(keypath.GCStateRevisionPath())
			re.NoError(err)
			re.Equal(revision, after)
			barrier, err := provider.LoadGCBarrier(ctx, id, "expired")
			re.NoError(err)
			re.NotNil(barrier)
		})
	}
}

func TestGCWriteLeadershipLostAfterCommit(t *testing.T) {
	const id = constant.NullKeyspaceID
	ctx := t.Context()
	storage, provider, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{useNextGenGC: true})
	defer clean()
	defer cancel()
	next := NewGCStateManager(provider, m.cfg, nil, nil, nil, 0)
	defer next.CloseBarrierMetrics()
	wrapper := &gcStateTestKV{Base: storage.Base, afterCommit: func() {
		// Let another leader serve its first read before the old leader replies.
		old := m.activeGeneration.Load()
		_, err := m.etcdClient.Delete(ctx, old.term.LeaderKey())
		require.NoError(t, err)
		m.retireGCStateGeneration(old)
		term, resign := campaignGCLeader(t, m.etcdClient)
		defer resign()
		stop := next.OnNodeBecomesLeader(term)
		defer stop()
		state, err := next.GetGCState(ctx, id, true)
		require.NoError(t, err)
		require.EqualValues(t, 200, state.TxnSafePoint)
	}}
	m.gcMetaStorage = endpoint.NewStorageEndpoint(wrapper, nil).GetGCStateProvider()
	result, err := m.AdvanceTxnSafePoint(ctx, id, 200, time.Now())
	require.NoError(t, err)
	require.EqualValues(t, 200, result.NewTxnSafePoint)
	require.False(t, m.nodeIsLeader())
}

func TestGCWriteRechecksGenerationAfterLock(t *testing.T) {
	const id = constant.NullKeyspaceID
	ctx := t.Context()
	re := require.New(t)
	storage, provider, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{})
	defer clean()
	defer cancel()
	_, err := m.AdvanceTxnSafePoint(ctx, id, 100, time.Now())
	re.NoError(err)
	revision, err := storage.Load(keypath.GCStateRevisionPath())
	re.NoError(err)
	term := m.activeGeneration.Load().term

	const hook = "github.com/tikv/pd/pkg/gc/beforeGCStateLock"
	queued, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	re.NoError(failpoint.EnableCall(hook, sync.OnceFunc(func() {
		close(queued)
		<-resume
	})))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	defer unblock()
	done := make(chan error, 1)
	go func() {
		_, _, err := m.AdvanceGCSafePoint(ctx, id, 80)
		done <- err
	}()
	gcWarmupWait(t, queued)

	// Keep the etcd lease valid so only the post-lock generation check can
	// stop the old request from writing into the replacement generation.
	stop := m.OnNodeBecomesLeader(term)
	defer stop()
	w, err := m.WatchGCStates(ctx, true)
	re.NoError(err)
	defer w.Close()
	unblock()
	requireGCStateReadResult(t, "queued GC safe point write", done, errs.ErrNotLeader)
	after, err := storage.Load(keypath.GCStateRevisionPath())
	re.NoError(err)
	re.Equal(revision, after)
	g, err := provider.LoadGCSafePoint(ctx, id)
	re.NoError(err)
	re.Zero(g)
	_, cached := m.gcStateCache.load(id)
	re.False(cached)
	re.Empty(w.liveCh)

	_, g, err = m.AdvanceGCSafePoint(ctx, id, 90)
	re.NoError(err)
	re.EqualValues(90, g)
	re.Len(w.liveCh, 1)
	re.Equal(g, mustUpsert(t, <-w.liveCh).GCSafePoint)
}

func TestGCWriteCanceledWhileQueued(t *testing.T) {
	const id = constant.NullKeyspaceID
	var revisions atomic.Int32
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if r, ok := req.(*etcdserverpb.RangeRequest); ok && string(r.Key) == keypath.GCStateRevisionPath() {
			revisions.Add(1)
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	now := time.Now()
	_, err := m.AdvanceTxnSafePoint(t.Context(), id, 100, now)
	require.NoError(t, err)
	before := revisions.Load()
	const hook = "github.com/tikv/pd/pkg/gc/beforeGCStateLock"
	queued := make(chan struct{}, 1)
	require.NoError(t, failpoint.EnableCall(hook, func() { queued <- struct{}{} }))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	for _, write := range []func(context.Context) error{
		func(ctx context.Context) error { _, err := m.AdvanceTxnSafePoint(ctx, id, 200, now); return err },
		func(ctx context.Context) error {
			_, err := m.SetGCBarrier(ctx, id, "backup", 150, time.Hour, now)
			return err
		},
		func(ctx context.Context) error { return m.ForceDeleteServiceGCSafePoint(ctx, "backup") },
	} {
		m.mu.Lock()
		unlock := sync.OnceFunc(m.mu.Unlock)
		t.Cleanup(unlock)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- write(ctx) }()
		gcWarmupWait(t, queued)
		cancel()
		unlock()
		requireGCStateReadResult(t, "queued write", done, context.Canceled)
	}
	require.Equal(t, before, revisions.Load(), "queued writes must exit before reading the GC revision")
	cached, ok := m.gcStateCache.load(id)
	require.True(t, ok)
	require.Equal(t, uint64(100), cached.TxnSafePoint)
}

func TestGCWriteCancellationReachesStorage(t *testing.T) {
	const id = 2
	type blockReadKey string
	m := newGCStateLoaderManager(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		r, _ := req.(*etcdserverpb.RangeRequest)
		if txn, ok := req.(*etcdserverpb.TxnRequest); ok && len(txn.Compare) == 0 && len(txn.Success) == 1 {
			r = txn.Success[0].GetRequestRange()
		}
		if block, ok := ctx.Value(blockReadKey(r.GetKey())).(func(context.Context) error); ok {
			return block(ctx)
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	now := time.Now()
	_, err := m.AdvanceTxnSafePoint(t.Context(), id, 100, now)
	require.NoError(t, err)
	_, err = m.SetGCBarrier(t.Context(), id, "expired", 110, time.Minute, now)
	require.NoError(t, err)
	w, err := m.WatchGCStates(t.Context(), true)
	require.NoError(t, err)
	defer w.Close()
	// Cancellation while reading the reports or global barriers must discard
	// the deletion staged for the expired local barrier as well.
	later := now.Add(time.Hour)
	advance := func(ctx context.Context) error {
		_, err := m.AdvanceTxnSafePoint(ctx, id, 200, later)
		return err
	}
	for _, tc := range []struct {
		name, key string
		write     func(context.Context) error
	}{
		{"metadata", keypath.KeyspaceMetaPath(id), advance},
		{"revision", keypath.GCStateRevisionPath(), advance},
		{"GC safe point", keypath.GCSafePointPath(id), func(ctx context.Context) error {
			_, _, err := m.AdvanceGCSafePoint(ctx, id, 50)
			return err
		}},
		{"txn safe point", keypath.TxnSafePointPath(id), func(ctx context.Context) error {
			_, err := m.SetGCBarrier(ctx, id, "new", 150, time.Hour, now)
			return err
		}},
		{"local barriers", keypath.GCBarrierPrefix(id), advance},
		{"local report", keypath.CompatibleTiDBMinStartTSPrefix(id), advance},
		{"legacy local report", keypath.CompatibleTiDBMinStartTSPrefix(id), func(ctx context.Context) error {
			_, _, err := m.CompatibleUpdateServiceGCSafePoint(ctx, id, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, later)
			return err
		}},
		{"global barriers", keypath.GlobalGCBarrierPrefix(), advance},
		{"local delete", keypath.GCBarrierPath(id, "expired"), func(ctx context.Context) error {
			_, err := m.DeleteGCBarrier(ctx, id, "expired")
			return err
		}},
		{"global set", keypath.GlobalGCBarrierPrefix(), func(ctx context.Context) error {
			_, err := m.SetGlobalGCBarrier(ctx, "backup", 150, time.Hour, now)
			return err
		}},
		{"global delete", keypath.GlobalGCBarrierPath("backup"), func(ctx context.Context) error {
			_, err := m.DeleteGlobalGCBarrier(ctx, "backup")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			core, logs := observer.New(zap.ErrorLevel)
			restore := log.ReplaceGlobals(zap.New(core), nil)
			defer restore()
			entered := make(chan struct{})
			ctx = context.WithValue(ctx, blockReadKey(tc.key), func(storageCtx context.Context) error {
				close(entered)
				<-storageCtx.Done()
				return storageCtx.Err()
			})
			done := make(chan error, 1)
			go func() { done <- tc.write(ctx) }()
			gcWarmupWait(t, entered)
			cancel()
			requireGCStateReadResult(t, "interrupted write", done, context.Canceled)
			require.Empty(t, logs.FilterMessageSnippet("failed to ").All(), "pre-commit cancellation should not log a GC failure")
			require.True(t, m.mu.TryLock(), "canceled write must release the manager lock")
			m.mu.Unlock()
			cached, ok := m.gcStateCache.load(id)
			require.True(t, ok)
			require.Equal(t, gcStateCacheEntry{TxnSafePoint: 100}, cached)
			require.Empty(t, w.liveCh)
		})
	}
	barrier, err := m.gcMetaStorage.LoadGCBarrier(t.Context(), id, "expired")
	require.NoError(t, err)
	require.NotNil(t, barrier)
}

// Block the external Range itself. The txnSafePointMinStartTSLoaded hook
// runs after it returns, too late to detect a detached etcd request.
type blockedReportServer struct {
	etcdserverpb.UnimplementedKVServer
	entered chan *etcdserverpb.RangeRequest
	exited  chan error
}

func (s *blockedReportServer) Range(ctx context.Context, r *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	s.entered <- r
	<-ctx.Done()
	s.exited <- ctx.Err()
	return nil, ctx.Err()
}

func TestGCWriteExternalReportCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	reports := &blockedReportServer{entered: make(chan *etcdserverpb.RangeRequest, 1), exited: make(chan error, 1)}
	etcdserverpb.RegisterKVServer(server, reports)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	opt := newGCStateManagerForTestOptions{metaServiceGroups: map[string]string{"group1": listener.Addr().String()}}
	opt.generateKeyspacesByCount(1)
	storage, _, m, clean, stop := newGCStateManagerForTest(t, opt)
	defer clean()
	defer stop()
	client, _, err := m.metaServiceGroupManager.GetEtcdClientWithConfigRevision(t.Context(), "group1")
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		write func(context.Context) error
	}{
		{"txn safe point", func(ctx context.Context) error {
			_, err := m.AdvanceTxnSafePoint(ctx, 1, 200, time.Now())
			return err
		}},
		{"legacy gc_worker", func(ctx context.Context) error {
			_, _, err := m.CompatibleUpdateServiceGCSafePoint(ctx, 1, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, time.Now())
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- tc.write(ctx) }()
			select {
			case r := <-reports.entered:
				prefix := keypath.CompatibleTiDBMinStartTSPrefix(1)
				require.Equal(t, prefix, string(r.GetKey()))
				require.Equal(t, clientv3.GetPrefixRangeEnd(prefix), string(r.GetRangeEnd()))
			case <-time.After(5 * time.Second):
				t.Fatal("no external min_start_ts read")
			}
			require.True(t, m.mu.TryLock(), "external reads must run outside the GC lock")
			m.mu.Unlock()
			cancel()
			requireGCStateReadResult(t, "external Range", reports.exited, context.Canceled)
			requireGCStateReadResult(t, "advancement", done, context.Canceled)
			require.NoError(t, client.Ctx().Err(), "the group client is shared")
		})
	}
	revision, err := storage.Load(keypath.GCStateRevisionPath())
	require.NoError(t, err)
	require.Empty(t, revision)
}

func TestGCWriteCancelAfterCommit(t *testing.T) {
	const id = 2
	storage, provider, m, clean, stop := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{})
	defer clean()
	defer stop()
	now := time.Now()
	_, err := m.AdvanceTxnSafePoint(t.Context(), id, 100, now)
	require.NoError(t, err)
	w, err := m.WatchGCStates(t.Context(), true)
	require.NoError(t, err)
	defer w.Close()
	for _, tc := range []struct {
		name     string
		target   uint64
		replyErr error
	}{
		{"confirmed", 200, nil},
		{"lost reply", 300, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			core, logs := observer.New(zap.ErrorLevel)
			restore := log.ReplaceGlobals(zap.New(core), nil)
			defer restore()
			wrapper := &gcStateTestKV{Base: storage.Base, afterCommit: cancel, writeReplyErr: tc.replyErr}
			m.gcMetaStorage = endpoint.NewStorageEndpoint(wrapper, nil).GetGCStateProvider()
			result, err := m.AdvanceTxnSafePoint(ctx, id, tc.target, now)
			m.gcMetaStorage = provider
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			if tc.replyErr == nil {
				require.NoError(t, err)
				require.Equal(t, tc.target, result.NewTxnSafePoint)
			} else {
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, err, errs.ErrEtcdTxnInternal)
				require.Len(t, logs.FilterMessage("failed to advance txn safe point").All(), 1)
				_, cached := m.gcStateCache.load(id)
				require.False(t, cached)
				require.Empty(t, w.liveCh)
				// An equal-value retry recovers the notification lost with the reply.
				retry, err := m.AdvanceTxnSafePoint(t.Context(), id, tc.target, now)
				require.NoError(t, err)
				require.Equal(t, tc.target, retry.OldTxnSafePoint)
			}
			cached, ok := m.gcStateCache.load(id)
			require.True(t, ok)
			require.Equal(t, tc.target, cached.TxnSafePoint)
			require.Len(t, w.liveCh, 1)
			require.Equal(t, cached.asGCState(id), mustUpsert(t, <-w.liveCh))
		})
	}
}

func TestGCWriteLegacyReadAfterDeleteCanceled(t *testing.T) {
	storage, provider, m, clean, stop := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{})
	defer clean()
	defer stop()
	now := time.Now()
	_, err := m.SetGCBarrier(t.Context(), 2, "backup", 100, time.Hour, now)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wrapper := &gcStateTestKV{Base: storage.Base, afterCommit: cancel}
	m.gcMetaStorage = endpoint.NewStorageEndpoint(wrapper, nil).GetGCStateProvider()
	minimum, updated, err := m.CompatibleUpdateServiceGCSafePoint(ctx, 2, "backup", 0, 0, now)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, minimum)
	require.False(t, updated)
	require.Equal(t, 2, wrapper.loads, "only revision and old barrier should be read")
	barrier, err := provider.LoadGCBarrier(t.Context(), 2, "backup")
	require.NoError(t, err)
	require.Nil(t, barrier)
}

func TestGCWriteCancellationStopsAdmissionRetry(t *testing.T) {
	storage, _, m, clean, stop := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{})
	defer clean()
	defer stop()
	now := time.Now()
	setTestTSOWindow(t, storage, 1)
	_, err := m.SetGlobalGCBarrier(t.Context(), "backup", 0, time.Hour, now)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wrapper := &gcStateTestKV{Base: storage.Base, failWrites: true, beforeCommit: cancel}
	m.gcMetaStorage = endpoint.NewStorageEndpoint(wrapper, nil).GetGCStateProvider()
	_, err = m.SetGlobalGCBarrier(ctx, "second", 0, time.Hour, now)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, wrapper.ranges, "must not restart admission after cancellation")
}
