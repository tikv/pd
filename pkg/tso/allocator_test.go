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
	"testing/synctest"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/keyspace/constant"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

const testPrimaryAddr = "http://127.0.0.1:1234"

func newTestTSOParticipant(client *clientv3.Client, groupID uint32, id uint64, addr string) *member.Participant {
	participant := member.NewParticipant(client, keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: groupID})
	participant.InitInfo(&tsopb.Participant{Id: id, ListenUrls: []string{addr}}, keyspaceGroupPrimaryElectionPurpose(groupID))
	return participant
}

func newTestElectionAllocator(t *testing.T, client *clientv3.Client, groupID uint32, revision, id uint64, store endpoint.TSOStorage) (*Allocator, *member.Participant) {
	participant := newTestTSOParticipant(client, groupID, id, testPrimaryAddr)
	cfg := &TestServiceConfig{LeaderLease: mcs.DefaultLease, TSOSaveInterval: time.Minute, TSOUpdatePhysicalInterval: 50 * time.Millisecond}
	allocator := newAllocatorWithCreateRevision(t.Context(), groupID, revision, participant, store, cfg)
	t.Cleanup(allocator.Close)
	return allocator, participant
}

func newCampaignTestClient(t *testing.T, conflicts *atomic.Int32) *clientv3.Client {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(
				func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					err := invoke(ctx, method, req, reply, cc, opts...)
					if response, ok := reply.(*etcdserverpb.TxnResponse); err == nil && ok && !response.Succeeded {
						conflicts.Add(1)
					}
					return err
				}))
		},
	})
	t.Cleanup(clean)
	return client
}

func TestAllocatorCampaignRequiresGroupMembership(t *testing.T) {
	var conflicts atomic.Int32
	client := newCampaignTestClient(t, &conflicts)
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	for id, tc := range []struct {
		name         string
		staleOnStart bool
		recreate     bool
	}{
		{name: "default group before bootstrap"},
		{name: "deleted group with transfer", staleOnStart: true},
		{name: "recreated group before campaign", staleOnStart: true, recreate: true},
		{name: "recreated group while serving", recreate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re, ctx, groupID := require.New(t), t.Context(), uint32(id)
			group := &endpoint.KeyspaceGroup{ID: groupID}
			if groupID != constant.DefaultKeyspaceGroupID {
				putGroupWithRevisions(ctx, re, client, group)
			}
			revision := group.CreateRevision
			allocator, participant := newTestElectionAllocator(t, client, groupID, revision, 1, store)
			replaceMembership := func() {
				re.NoError(deleteKeyspaceGroupInEtcd(ctx, client, groupID))
				if tc.recreate {
					putGroupWithRevisions(ctx, re, client, group)
					re.Greater(group.CreateRevision, revision)
				}
			}
			loadWindow := func() time.Time {
				window, err := store.LoadTimestamp(groupID)
				re.NoError(err)
				return window
			}
			previousWindow := time.Now().Add(-time.Hour).UnixNano()
			re.NoError(store.Save(keypath.TimestampPath(groupID), string(typeutil.Uint64ToBytes(uint64(previousWindow)))))
			if tc.staleOnStart {
				replaceMembership()
				expectedKey := keypath.ExpectedPrimaryPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: groupID})
				if !tc.recreate {
					re.NoError(store.Save(expectedKey, testPrimaryAddr))
				}
				before := conflicts.Load()
				allocator.startPrimaryElectionLoop()
				testutil.Eventually(re, func() bool { return conflicts.Load() > before },
					testutil.WithTickInterval(time.Millisecond))
				primary, err := etcdutil.GetValue(client, participant.GetElectionPath())
				re.NoError(err)
				re.Empty(primary)
				re.Equal(previousWindow, loadWindow().UnixNano())
				if !tc.recreate {
					flag, err := store.Load(expectedKey)
					re.NoError(err)
					re.Equal(testPrimaryAddr, flag)
					re.Never(func() bool { return conflicts.Load() > before+3 }, 250*time.Millisecond, time.Millisecond)
				}
				return
			}
			allocator.wg.Go(func() { allocator.campaignPrimary("") })
			testutil.Eventually(re, participant.IsServing)
			window := loadWindow()
			re.Greater(window.UnixNano(), previousWindow)
			if tc.recreate {
				replaceMembership()
				before := conflicts.Load()
				const fp = "github.com/tikv/pd/pkg/tso/fallBackUpdate"
				re.NoError(failpoint.Enable(fp, "return(true)"))
				defer func() { re.NoError(failpoint.Disable(fp)) }()
				testutil.Eventually(re, func() bool { return !participant.IsServing() && !allocator.IsInitialize() })
				re.Greater(conflicts.Load(), before)
				re.Equal(window, loadWindow())
			}
		})
	}
}

func TestCampaignPrimaryWatchesWinnerWithoutBackoff(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)
	const groupID = constant.DefaultKeyspaceGroupID
	const winnerAddr = "http://127.0.0.1:1235"
	winner := newTestTSOParticipant(client, groupID, 1, winnerAddr)
	t.Cleanup(winner.Resign)
	allocator, follower := newTestElectionAllocator(t, client, groupID, 0, 2, nil)
	won := make(chan error, 1)
	follower.SetCampaignChecker(func(*election.Leadership) bool {
		follower.SetCampaignChecker(nil)
		err := winner.Campaign(t.Context(), mcs.DefaultLease)
		won <- err
		return err == nil
	})
	allocator.startPrimaryElectionLoop()
	re.Eventually(func() bool { return len(won) > 0 }, 5*time.Second, time.Millisecond)
	re.NoError(<-won)
	re.Eventually(follower.IsPrimaryElected, primaryCampaignRetryInterval/2, time.Millisecond)
	re.Equal(winnerAddr, allocator.GetPrimaryAddr())
}

func TestWaitPrimaryCampaignRetryCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		allocator := &Allocator{ctx: ctx}
		retryDone := make(chan struct{})
		go func() {
			allocator.waitPrimaryCampaignRetry()
			close(retryDone)
		}()
		synctest.Wait()
		require.False(t, isSignaled(retryDone))

		start := time.Now()
		cancel()
		<-retryDone
		require.Zero(t, time.Since(start), "cancellation must end the retry wait without waiting for the timer")
	})
}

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

func (s *staleUpdateStorage) SaveTimestamp(context.Context, uint32, uint64, time.Time, *election.Leadership) error {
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
