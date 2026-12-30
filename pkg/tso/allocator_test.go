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

package tso

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type staleUpdateElection struct {
	mockElection
	serving  atomic.Bool
	resigned chan struct{}
}

func (m *staleUpdateElection) IsServing() bool { return m.serving.Load() }
func (m *staleUpdateElection) PromoteSelf()    { m.serving.Store(true) }
func (m *staleUpdateElection) Resign() {
	m.serving.Store(false)
	close(m.resigned)
}

type staleUpdateStorage struct {
	failing atomic.Bool
	calls   atomic.Int32

	mu                  sync.Mutex
	finalFailureReached chan struct{}
	releaseFinalFailure <-chan struct{}
	nextSuccessfulSave  chan struct{}
}

func (*staleUpdateStorage) LoadTimestamp(uint32) (time.Time, error) {
	return typeutil.ZeroTime, nil
}

func (s *staleUpdateStorage) SaveTimestamp(context.Context, uint32, time.Time, *election.Leadership, election.LeadershipTerm) error {
	if !s.failing.Load() {
		s.mu.Lock()
		nextSuccessfulSave := s.nextSuccessfulSave
		s.nextSuccessfulSave = nil
		s.mu.Unlock()
		if nextSuccessfulSave != nil {
			close(nextSuccessfulSave)
		}
		return nil
	}
	if s.calls.Add(1) == maxUpdateTSORetryCount {
		s.mu.Lock()
		finalFailureReached := s.finalFailureReached
		releaseFinalFailure := s.releaseFinalFailure
		s.mu.Unlock()
		close(finalFailureReached)
		if releaseFinalFailure != nil {
			<-releaseFinalFailure
		}
	}
	return errors.New("tso update failed")
}

func (*staleUpdateStorage) DeleteTimestamp(context.Context, uint32) error { return nil }

func (s *staleUpdateStorage) startFailures(releaseFinalFailure <-chan struct{}) <-chan struct{} {
	s.mu.Lock()
	s.finalFailureReached = make(chan struct{})
	s.releaseFinalFailure = releaseFinalFailure
	finalFailureReached := s.finalFailureReached
	s.mu.Unlock()
	s.calls.Store(0)
	s.failing.Store(true)
	return finalFailureReached
}

func (s *staleUpdateStorage) stopFailures() {
	s.failing.Store(false)
}

func (s *staleUpdateStorage) notifyOnNextSuccessfulSave() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextSuccessfulSave = make(chan struct{})
	return s.nextSuccessfulSave
}

func isSignaled(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

// TestAllocatorIgnoresStaleUpdateFailure is a regression test for #11086.
func TestAllocatorIgnoresStaleUpdateFailure(t *testing.T) {
	re := require.New(t)

	member := &staleUpdateElection{
		resigned: make(chan struct{}),
	}
	member.serving.Store(true)
	storage := &staleUpdateStorage{}
	allocator := NewAllocator(context.Background(), 11086, member, storage, &TestServiceConfig{
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           2 * time.Millisecond,
		MaxResetTSGap:             time.Hour,
	})
	defer allocator.Close()

	re.NoError(allocator.Initialize())
	releaseStaleFailure := make(chan struct{}, 1)
	defer close(releaseStaleFailure)
	staleFailure := storage.startFailures(releaseStaleFailure)
	testutil.Eventually(re, func() bool { return isSignaled(staleFailure) })

	// Reinitialize and promote before the old UpdateTSO returns its final error.
	member.serving.Store(false)
	storage.stopFailures()
	re.NoError(allocator.Initialize())
	nextSuccessfulSave := storage.notifyOnNextSuccessfulSave()
	member.PromoteSelf()
	releaseStaleFailure <- struct{}{}
	// The updater must handle the stale error before it can perform this save.
	testutil.Eventually(re, func() bool {
		return isSignaled(nextSuccessfulSave) || isSignaled(member.resigned)
	})
	re.False(isSignaled(member.resigned), "a stale update failure resigned the reinitialized allocator")
	re.True(allocator.IsInitialize(), "a stale update failure reset the reinitialized timestamp")

	_, err := allocator.GenerateTSO(context.Background(), 1)
	re.NoError(err)

	currentFailure := storage.startFailures(nil)
	testutil.Eventually(re, func() bool { return isSignaled(currentFailure) })
	testutil.Eventually(re, func() bool { return isSignaled(member.resigned) })
	re.False(allocator.IsInitialize())
}

// TestClosingAllocatorReturnsNotLeader checks that a closing allocator, which resets its timestamp
// before it resigns, fails the requests with the leader-change error, whether it starts to close
// before or while a request generates the TSO, and refuses to be initialized again.
func TestClosingAllocatorReturnsNotLeader(t *testing.T) {
	re := require.New(t)
	newAllocator := func() (*Allocator, *staleUpdateElection) {
		member := &staleUpdateElection{resigned: make(chan struct{})}
		member.serving.Store(true)
		allocator := NewAllocator(context.Background(), 1, member, &staleUpdateStorage{}, &TestServiceConfig{
			TSOUpdatePhysicalInterval: time.Millisecond,
			TSOSaveInterval:           2 * time.Millisecond,
			MaxResetTSGap:             time.Hour,
		})
		re.NoError(allocator.Initialize())
		_, err := allocator.GenerateTSO(context.Background(), 1)
		re.NoError(err)
		return allocator, member
	}

	// Closed before the request: the timestamp is reset while the member is still the primary.
	allocator, _ := newAllocator()
	allocator.Close()
	re.False(allocator.IsInitialize())
	start := time.Now()
	_, err := allocator.GenerateTSO(context.Background(), 1)
	re.ErrorContains(err, "not leader")
	// It fails at once instead of waiting for the timestamp to be initialized again.
	re.Less(time.Since(start), 200*time.Millisecond)
	// The first request of a keyspace group initializes the allocator, which a closed
	// allocator must refuse even though the member is still the primary.
	re.ErrorContains(allocator.Initialize(), "not leader")
	re.False(allocator.IsInitialize())
	re.Zero(promtestutil.ToFloat64(allocator.tsoAllocatorRoleGauge))

	// Closed and resigned after the serving check of the request.
	allocator, member := newAllocator()
	defer allocator.Close()
	fp := "github.com/tikv/pd/pkg/tso/afterGenerateTSOServingCheck"
	re.NoError(failpoint.EnableCall(fp, func() {
		allocator.Close()
		member.Resign()
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()
	_, err = allocator.GenerateTSO(context.Background(), 1)
	re.ErrorContains(err, "not leader")
}

func newPTPGroup(t *testing.T) *KeyspaceGroupManager {
	t.Helper()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)
	cfg := &TestServiceConfig{LeaderLease: 5, TSOSaveInterval: 5 * time.Second, TSOUpdatePhysicalInterval: time.Hour}
	kgm := NewKeyspaceGroupManager(t.Context(), nil, client, nil, "", cfg)
	kgm.fence = newPTPFence(client, 5*time.Second, 50*time.Millisecond)
	const id uint32 = 0
	p := member.NewParticipant(client, keypath.MsParam{ServiceName: constant.TSOServiceName, GroupID: id})
	p.InitInfo(&tsopb.Participant{Id: 1, Name: "ptp-test"}, keyspaceGroupPrimaryElectionPurpose(id))
	require.NoError(t, p.Campaign(kgm.ctx, cfg.LeaderLease))
	t.Cleanup(p.Resign)
	a := newAllocatorWithFence(kgm.ctx, id, p, kgm.storage, cfg, kgm.fence)
	kgm.kgs[id] = &endpoint.KeyspaceGroup{ID: id}
	kgm.allocators[id] = a
	require.NoError(t, a.Initialize())
	p.PromoteSelf()
	t.Cleanup(kgm.Close)
	return kgm
}

func TestPTPFenceAndRecovery(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroup(t)
	ctx, f := kgm.ctx, kgm.fence
	a := kgm.allocators[0]
	initial := a.timestampOracle.state.Load()
	first, err := a.GenerateTSO(ctx, 3)
	re.NoError(err)
	re.Zero(initial.confirmations.ExecCount())
	fp := "github.com/tikv/pd/pkg/tso/afterGenerateTSOServingCheck"
	re.NoError(failpoint.EnableCall(fp, func() { f.window.Store(nil) }))
	t.Cleanup(func() { re.NoError(failpoint.Disable(fp)) })
	second, err := a.GenerateTSO(ctx, 2)
	re.NoError(err)
	re.Equal(int64(1), initial.confirmations.ExecCount())
	re.Equal(first.Logical+2, second.Logical)
	re.NoError(failpoint.Disable(fp))
	ts, err := a.GenerateTSO(ctx, 2)
	re.NoError(err)
	re.Equal(second.Logical+2, ts.Logical)

	// A device error after a fence allows fresh grants without reviving the
	// old one, even if the first request reinitializes the same term.
	sampler := &ptpSampler{ptpFence: f}
	runPTPReadError(t, sampler)
	w := f.window.Load()
	re.NotNil(w)
	re.False(w.since.IsZero())
	re.NoError(a.Initialize())
	s := a.timestampOracle.state.Load()
	re.NotSame(initial, s)
	_, err = a.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.NotSame(w, s.grant.Load())
	a.member.GetLeadership().Keep(ctx)
	testutil.Eventually(re, func() bool {
		start, _ := s.lease.Confirmation()
		return start.After(w.since)
	})
	_, err = a.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Same(w, s.grant.Load())
	runPTPReadError(t, sampler)
	re.Same(w, f.window.Load())
	_, err = a.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Equal(int64(2), s.confirmations.ExecCount())
}

func TestPTPReelectionDuringFinalCheck(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroup(t)
	a := kgm.allocators[0]
	m := a.member
	old := a.timestampOracle.state.Load()
	kgm.fence.window.Store(nil)
	// Even a successful read cannot authorize an old range under a new term.
	kgm.fence.client = afterReadKV{KV: kgm.etcdClient.KV, after: func() {
		m.Resign()
		a.Reset(false)
		assert.NoError(t, m.Campaign(kgm.ctx, kgm.cfg.GetLease()))
		assert.NoError(t, a.Initialize())
		m.PromoteSelf()
	}}
	ts, err := a.GenerateTSO(kgm.ctx, 1)
	re.ErrorContains(err, "not leader")
	re.Zero(ts)
	re.NotEqual(old.term.LeaseID(), m.GetLeadership().GetLease().GetID())

	// After re-election, both a fresh check and a late save must reject the old lease.
	kgm.fence.client = kgm.etcdClient
	valid, err := kgm.fence.confirmTerm(kgm.ctx, old)
	re.NoError(err)
	re.False(valid)
	// A larger window reaches the commit. An equal or smaller one is
	// rejected before the commit can check the old lease.
	saved, err := kgm.storage.LoadTimestamp(0)
	re.NoError(err)
	for _, ts := range []time.Time{saved.Add(time.Millisecond), saved, saved.Add(-time.Millisecond)} {
		err = a.timestampOracle.saveTimestamp(ts, old)
		re.True(errs.IsLeaderChanged(err), "unexpected error for %v: %v", ts, err)
	}
	err = a.timestampOracle.saveTimestamp(saved, a.timestampOracle.state.Load())
	re.ErrorContains(err, "less than or equal to the previous one")
	re.True(m.IsServing())
}

func TestPTPStaleWindowSave(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroup(t)
	a := kgm.allocators[0]
	clock := a.timestampOracle
	old := clock.state.Load()
	saved, err := kgm.storage.LoadTimestamp(0)
	re.NoError(err)

	// The next logical tick needs a window extension while physical time
	// is ahead of the wall clock. Retrying that tick will choose the same bound.
	next := saved.Add(-updateTimestampGuard - time.Nanosecond).UnixMilli()
	re.NoError(a.SetTSO(tsoutil.ComposeTS(next, maxLogical/2+1), false, true))
	physical, _ := clock.getTSO()
	const beforeTxnCommit = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	reinitializing := false
	re.NoError(failpoint.EnableCall(beforeTxnCommit, func([]clientv3.Op) {
		re.False(reinitializing, "the same term should reuse the persisted window")
		reinitializing = true
		re.NoError(a.Initialize())
	}))
	defer func() { re.NoError(failpoint.Disable(beforeTxnCommit)) }()
	_, err = clock.updateTimestamp(intervalUpdate)
	re.NoError(err)
	re.NotSame(old, clock.state.Load())
	re.Same(old.lease, clock.state.Load().lease)

	// Only the persisted bound carries over. The new clock advances on its own tick.
	persisted, err := kgm.storage.LoadTimestamp(0)
	re.NoError(err)
	re.True(persisted.After(saved))
	current, _ := clock.getTSO()
	re.Equal(physical, current)
	_, err = clock.updateTimestamp(intervalUpdate)
	re.NoError(err)
	current, _ = clock.getTSO()
	re.Equal(physical.Add(time.Millisecond), current)
}
