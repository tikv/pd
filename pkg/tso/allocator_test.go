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
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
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

func (s *staleUpdateStorage) SaveTimestamp(context.Context, uint32, time.Time, *election.Leadership, ...clientv3.Cmp) error {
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

func newPTPGroups(t *testing.T) *KeyspaceGroupManager {
	t.Helper()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)
	cfg := &TestServiceConfig{LeaderLease: 5, TSOSaveInterval: 5 * time.Second, TSOUpdatePhysicalInterval: time.Hour}
	kgm := NewKeyspaceGroupManager(t.Context(), nil, client, nil, "", cfg)
	kgm.fence = newPTPFence(kgm.ctx, 5*time.Second, 50*time.Millisecond)
	for id := range uint32(2) {
		p := member.NewParticipant(client, keypath.MsParam{ServiceName: constant.TSOServiceName, GroupID: id})
		p.InitInfo(&tsopb.Participant{Id: uint64(id) + 1, Name: "ptp-test"}, keyspaceGroupPrimaryElectionPurpose(id))
		require.NoError(t, p.Campaign(kgm.ctx, cfg.LeaderLease))
		t.Cleanup(p.Resign)
		a := newAllocatorWithFence(kgm.ctx, id, p, kgm.storage, cfg, kgm.fence)
		kgm.kgs[id] = &endpoint.KeyspaceGroup{ID: id}
		kgm.allocators[id] = a
		require.NoError(t, a.Initialize())
		p.PromoteSelf()
	}
	t.Cleanup(kgm.Close)
	return kgm
}

func TestPTPFenceAndRecovery(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroups(t)
	ctx, f := kgm.ctx, kgm.fence
	kgm.wg.Go(func() { f.serveConfirmations(ctx, kgm.etcdClient) })
	a := kgm.allocators[0]
	first, pending, err := a.prepareTSO(ctx, 3)
	re.NoError(err)
	re.Nil(pending)
	fp := "github.com/tikv/pd/pkg/tso/afterGenerateTSOServingCheck"
	re.NoError(failpoint.EnableCall(fp, func() { f.window.Store(nil) }))
	t.Cleanup(func() { re.NoError(failpoint.Disable(fp)) })
	second, pending, err := a.prepareTSO(ctx, 2)
	re.NoError(err)
	re.NotNil(pending)
	re.Equal(first.Logical+2, second.Logical)
	re.NoError(failpoint.Disable(fp))
	ts, err := a.GenerateTSO(ctx, 2)
	re.NoError(err)
	re.Equal(second.Logical+2, ts.Logical)

	// A first request may reinitialize the same term after sampling recovers.
	w := &ptpWindow{since: time.Now()}
	f.window.Store(w)
	re.NoError(a.Initialize())
	s := a.timestampOracle.state.Load()
	re.NotSame(pending, s)
	_, err = a.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.NotSame(w, s.grant.Load())
	a.member.GetLeadership().Keep(ctx)
	testutil.Eventually(re, func() bool {
		start, _ := s.term.Lease().Confirmation()
		return start.After(w.since)
	})
	_, err = a.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Same(w, s.grant.Load())
	_, pending, err = a.prepareTSO(ctx, 1)
	re.NoError(err)
	re.Nil(pending)
	re.NotSame(w, kgm.allocators[1].timestampOracle.state.Load().grant.Load())

	// Recreate the same election key, even reusing both the value and lease.
	// The creation revision must fence both writes and allocations.
	f.window.Store(nil)
	term := s.term
	_, err = kgm.etcdClient.Delete(ctx, term.LeaderKey())
	re.NoError(err)
	_, err = kgm.etcdClient.Put(ctx, term.LeaderKey(), term.LeaderValue(), clientv3.WithLease(term.LeaseID()))
	re.NoError(err)
	re.Error(a.timestampOracle.saveTimestamp(time.Now().Add(time.Minute), s))
	re.True(a.isServing())
	ts, err = a.GenerateTSO(ctx, 1)
	re.ErrorContains(err, "not leader")
	re.Zero(ts)
	re.False(a.isServing())
	re.True(kgm.allocators[1].isServing())
}

type reelectOnLoss struct {
	member.Election
	reelect func()
}

func (m reelectOnLoss) IsServing() bool {
	if m.GetLeadership().GetLease().IsExpired() {
		m.reelect()
	}
	return m.Election.IsServing()
}

func TestPTPReelectionDuringFinalCheck(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroups(t)
	a := kgm.allocators[0]
	m := a.member
	old := m.GetLeadership().GetLease()
	kgm.fence.window.Store(nil)
	kgm.wg.Go(func() { kgm.fence.serveConfirmations(kgm.ctx, kgm.etcdClient) })
	_, err := kgm.etcdClient.Delete(kgm.ctx, m.GetElectionPath())
	re.NoError(err)

	// Once the read invalidates the old lease, let the same allocator win
	// a new term before the request observes the serving role.
	a.member = reelectOnLoss{
		Election: m,
		reelect: func() {
			m.Resign()
			a.Reset(false)
			re.NoError(m.Campaign(kgm.ctx, kgm.cfg.GetLease()))
			re.NoError(a.Initialize())
			m.PromoteSelf()
		},
	}
	ts, err := a.GenerateTSO(kgm.ctx, 1)
	re.ErrorContains(err, "not leader")
	re.Zero(ts)
	re.NotSame(old, m.GetLeadership().GetLease())
	re.True(m.IsServing())
}

func TestPTPStaleWindowSave(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroups(t)
	a := kgm.allocators[0]
	clock := a.timestampOracle
	old := clock.state.Load()
	physical, _ := clock.getTSO()
	saved, err := kgm.storage.LoadTimestamp(0)
	re.NoError(err)

	// Reinitialize under the same lease before an in-flight window extension commits.
	const advance = "github.com/tikv/pd/pkg/tso/fallBackUpdate"
	const commit = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	re.NoError(failpoint.Enable(advance, "return(true)"))
	defer func() { re.NoError(failpoint.Disable(advance)) }()
	reinitializing := false
	re.NoError(failpoint.EnableCall(commit, func([]clientv3.Op) {
		re.False(reinitializing, "the same term should reuse the persisted window")
		reinitializing = true
		re.NoError(a.Initialize())
	}))
	defer func() { re.NoError(failpoint.Disable(commit)) }()
	_, err = clock.updateTimestamp(intervalUpdate)
	re.NoError(err)
	re.NotSame(old, clock.state.Load())
	re.Same(old.term.Lease(), clock.state.Load().term.Lease())

	// The successful write belongs to the old clock.
	persisted, err := kgm.storage.LoadTimestamp(0)
	re.NoError(err)
	re.True(persisted.After(saved))
	clock.tsoMux.RLock()
	defer clock.tsoMux.RUnlock()
	re.Equal(physical, clock.tsoMux.physical)
	re.True(saved.Equal(clock.tsoMux.saved))
}
