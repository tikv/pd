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

package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/metadata"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/ratelimit"
	sc "github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestStopCluster(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, core.NewBasicCluster())
	storage := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	cluster := &Cluster{hbStreams: hbStreams, storage: storage}

	s := &Server{}
	s.cluster.Store(cluster)

	s.stopCluster()

	re.Nil(s.GetCluster())
	re.Nil(cluster.GetHeartbeatStreams())
	re.Nil(cluster.GetStorage())
}

func TestRegionStatisticsExternalChanges(t *testing.T) {
	for _, placementRules := range []bool{false, true} {
		t.Run(fmt.Sprintf("placement-rules=%t", placementRules), func(t *testing.T) {
			re := require.New(t)
			cfg, err := GenerateConfig(&config.Config{})
			re.NoError(err)
			cfg.Replication.EnablePlacementRules = placementRules
			persistConfig := config.NewPersistConfig(cfg, nil)
			basicCluster := core.NewBasicCluster()
			hbStreams := hbstream.NewHeartbeatStreams(t.Context(), constant.SchedulingServiceName, basicCluster)
			store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
			cluster, err := NewCluster(t.Context(), persistConfig, store, basicCluster, hbStreams, nil, nil, "")
			re.NoError(err)
			t.Cleanup(func() {
				cluster.cancel()
				cluster.cleanupRuntimeResources()
			})
			if placementRules {
				re.NoError(cluster.ruleManager.SetRule(&placement.Rule{
					GroupID: placement.DefaultGroupID,
					ID:      placement.DefaultRuleID,
					Role:    placement.Voter,
					Count:   persistConfig.GetMaxReplicas(),
				}))
			}
			for id := uint64(1); id <= 3; id++ {
				basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: id, NodeState: metapb.NodeState_Serving}))
			}
			peers := []*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}}
			region := core.NewRegionInfo(&metapb.Region{
				Id:          1,
				Peers:       peers,
				RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1},
			}, peers[0], core.SetSource(core.Heartbeat), core.SetApproximateSize(100), core.SetApproximateKeys(1000))
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			assertStats := func(t *testing.T, missing, extra, offline bool) {
				t.Helper()
				re := require.New(t)
				saveKV, saveCache, _, _ := core.GenerateRegionGuideFunc(false)(core.ContextTODO(), region, cluster.GetRegion(region.GetID()))
				re.False(saveKV)
				re.False(saveCache)
				re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region.Clone()))
				re.Equal(missing, cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.MissPeer))
				re.Equal(extra, cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.ExtraPeer))
				re.Equal(offline, cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer))
			}
			assertStats(t, false, false, false)
			setReplicas := func(replicas int) {
				if placementRules {
					rule := cluster.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
					rule.Count = replicas
					re.NoError(cluster.ruleManager.SetRule(rule))
				} else {
					persistConfig.SetMaxReplicas(replicas)
				}
			}
			t.Run("replicas", func(t *testing.T) {
				t.Cleanup(func() { setReplicas(3) })
				for _, replicas := range []int{4, 2, 3} {
					setReplicas(replicas)
					assertStats(t, replicas > len(peers), replicas < len(peers), false)
				}
			})
			t.Run("store-state", func(t *testing.T) {
				for _, state := range []metapb.StoreState{metapb.StoreState_Offline, metapb.StoreState_Up} {
					basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(state, false)))
					assertStats(t, false, false, state == metapb.StoreState_Offline)
				}
			})
			if placementRules {
				t.Run("rule-boundary", func(t *testing.T) {
					re := require.New(t)
					rule := cluster.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
					rule.ID = "left"
					rule.Index++
					rule.Override = true
					rule.EndKeyHex = "6d" // "m"
					re.NoError(cluster.ruleManager.SetRule(rule))
					t.Cleanup(func() { re.NoError(cluster.ruleManager.DeleteRule(placement.DefaultGroupID, "left")) })
					re.Empty(cluster.ruleManager.GetRulesForApplyRegion(region))
					assertStats(t, false, false, false)
					basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Offline, false)))
					assertStats(t, false, false, true)
					basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Up)))
					assertStats(t, false, false, false)
				})
			}
			if placementRules {
				t.Run("rule-update", func(t *testing.T) {
					re := require.New(t)
					var workers sync.WaitGroup
					cluster.ruleManager.Lock()
					t.Cleanup(func() {
						cluster.ruleManager.Unlock()
						workers.Wait()
					})
					done := make(chan error, 1)
					workers.Go(func() { done <- cluster.processRegionHeartbeat(core.ContextTODO(), region.Clone()) })
					select {
					case err := <-done:
						re.NoError(err)
					case <-time.After(5 * time.Second):
						t.Fatal("unchanged heartbeat waited for the rule update lock")
					}
				})
			}
			t.Run("queued-store-state", func(t *testing.T) {
				re := require.New(t)
				limiter := ratelimit.NewConcurrencyLimiter(1)
				runner := ratelimit.NewConcurrentRunner("region-statistics-test", limiter, time.Minute)
				runner.Start(t.Context())
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				t.Cleanup(func() {
					unblock()
					runner.Stop()
				})
				t.Cleanup(func() { setReplicas(3) })
				re.NoError(runner.RunTask(0, "block", func(context.Context) { <-release }))
				testutil.Eventually(re, func() bool { return limiter.GetRunningTasksNum() == 1 })

				basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Offline, false)))
				ctx := core.ContextTODO()
				ctx.TaskRunner = runner
				saveKV, saveCache, _, _ := core.GenerateRegionGuideFunc(false)(ctx, region, cluster.GetRegion(region.GetID()))
				re.False(saveKV)
				re.False(saveCache)
				re.NoError(cluster.processRegionHeartbeat(ctx, region.Clone()))
				testutil.Eventually(re, func() bool { return limiter.GetWaitingTasksNum() == 1 })
				re.False(cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer))

				// Recover before collection. The replica change also proves that
				// the queued observation ran.
				basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Up)))
				setReplicas(4)
				unblock()
				testutil.Eventually(re, func() bool {
					return cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.MissPeer) &&
						!cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer)
				})
			})
		})
	}
}

type schedulerWithBlockingCleanup struct {
	schedulers.Scheduler
	cleanupEntered chan struct{}
	resumeCleanup  <-chan struct{}
}

func (s *schedulerWithBlockingCleanup) CleanConfig(cluster sche.SchedulerCluster) {
	close(s.cleanupEntered)
	<-s.resumeCleanup
	s.Scheduler.CleanConfig(cluster)
}

func TestSchedulerReconciliationDoesNotWaitForRemoval(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	schedulers.Register()
	cfg, err := GenerateConfig(&config.Config{})
	re.NoError(err)
	a := sc.SchedulerConfig{Type: types.SchedulerTypeCompatibleMap[types.ShuffleLeaderScheduler]}
	b := sc.SchedulerConfig{Type: types.SchedulerTypeCompatibleMap[types.BalanceLeaderScheduler]}
	cfg.Schedule.Schedulers = sc.SchedulerConfigs{a, b}
	persistConfig := config.NewPersistConfig(cfg, nil)
	basicCluster := core.NewBasicCluster()
	hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, basicCluster)
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	cluster, err := NewCluster(ctx, persistConfig, store, basicCluster, hbStreams, nil, nil, "")
	re.NoError(err)
	coordinator := cluster.GetCoordinator()
	controller := coordinator.GetSchedulersController()
	t.Cleanup(func() {
		cluster.StopBackgroundJobs()
		controller.Wait()
		cluster.cleanupRuntimeResources()
	})

	addBlockingScheduler := func(typ types.CheckerSchedulerType) (<-chan struct{}, func()) {
		t.Helper()
		scheduler, err := schedulers.CreateScheduler(typ, coordinator.GetOperatorController(), store,
			schedulers.ConfigSliceDecoder(typ, nil))
		re.NoError(err)
		cleanupEntered, resumeCleanup := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(resumeCleanup) })
		t.Cleanup(release)
		re.NoError(controller.AddScheduler(&schedulerWithBlockingCleanup{
			Scheduler:      scheduler,
			cleanupEntered: cleanupEntered,
			resumeCleanup:  resumeCleanup,
		}))
		return cleanupEntered, release
	}
	aCleaning, releaseA := addBlockingScheduler(types.ShuffleLeaderScheduler)
	bCleaning, releaseB := addBlockingScheduler(types.BalanceLeaderScheduler)
	coordinator.InitSchedulers(true)
	// Let the initial reconciliation observe A's disable without queuing a
	// second config notification.
	a.Disable = true
	next := cfg.Schedule.Clone()
	next.Schedulers = sc.SchedulerConfigs{a, b}
	persistConfig.SetScheduleConfig(next)
	cluster.heartbeatRunner.Start(ctx)
	cluster.miscRunner.Start(ctx)
	cluster.logRunner.Start(ctx)
	cluster.running.Store(true)
	cluster.wg.Add(1)
	go cluster.updateScheduler()

	aName := types.ShuffleLeaderScheduler.String()
	oldA := controller.GetScheduler(aName)
	re.NotNil(oldA)
	waitForCleanup := func(entered <-chan struct{}, name string) {
		t.Helper()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("scheduler %s did not start cleanup", name)
		}
	}

	waitForCleanup(aCleaning, aName)

	// Reconciliation must see A's re-enable before starting B's removal.
	// Keep B's cleanup blocked too so only A's completion can wake the next pass.
	a.Disable, b.Disable = false, true
	next = cfg.Schedule.Clone()
	next.Schedulers = sc.SchedulerConfigs{a, b}
	persistConfig.SetScheduleConfig(next)
	waitForCleanup(bCleaning, types.BalanceLeaderScheduler.String())
	re.Same(oldA, controller.GetScheduler(aName))

	// As with the RaftKV2 auto-enable path, this scheduler is added locally
	// after the removal scan takes its snapshot, without changing PD config.
	localType := types.EvictSlowTrendScheduler
	local, err := schedulers.CreateScheduler(localType, coordinator.GetOperatorController(), store,
		schedulers.ConfigSliceDecoder(localType, nil))
	re.NoError(err)
	re.NoError(controller.AddScheduler(local))

	releaseA()
	testutil.Eventually(re, func() bool {
		current := controller.GetScheduler(aName)
		return current != nil && current != oldA
	}, testutil.WithWaitFor(5*time.Second))

	// Run shutdown without a coordinator job in the cluster's WaitGroup:
	// the config loop can exit even though B has not finished removal.
	stopped := make(chan struct{})
	go func() {
		cluster.StopBackgroundJobs()
		close(stopped)
	}()
	t.Cleanup(func() {
		releaseB()
		<-stopped
	})
	<-cluster.ctx.Done()
	cluster.wg.Wait()

	// The pass that rebuilt A did not start removing the local scheduler.
	handler, exists := controller.GetSchedulerHandlers()[local.GetName()]
	re.True(exists, "another scheduler's removal completion must not remove the local scheduler")
	re.Same(local, handler)

	select {
	case <-stopped:
		t.Fatal("shutdown returned before B finished removal")
	case <-time.After(100 * time.Millisecond):
	}
	releaseB()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not return after B finished removal")
	}
	re.Nil(controller.GetScheduler(types.BalanceLeaderScheduler.String()))
}

func TestGetClusterBeforeStoredDoesNotPanic(t *testing.T) {
	re := require.New(t)
	s := &Server{}

	re.NotPanics(func() {
		re.Nil(s.GetCluster())
		re.Nil(s.GetBasicCluster())
	})
}

// TestMultipleLeaderTermsNoHbStreamGoroutineLeak is a regression test for the
// production memory leak where each leader→follower transition left behind a
// leaked hbstream.run() goroutine. The leaked goroutines held a strong GC root
// to their term's BasicCluster via the storeInformer field, preventing the
// full region tree (~400 MB/term) from being collected. Four leaked goroutines
// were confirmed in the follower heap profile (IDs 11227, 1829530, 3823982,
// 9489109) with a total inuse heap of 1641 MB.
//
// The fix: stopCluster() calls cleanupRuntimeResources() which calls
// hbStreams.Close(). Close() cancels hbStreamCtx and waits (wg.Wait) for
// run() to exit before returning. The test exploits the LIFO ordering of
// deferred calls — goleak fires before cancel() — so any goroutine still
// blocking on ctx.Done() (instead of having been stopped by Close()) is
// detected as a leak.
func TestMultipleLeaderTermsNoHbStreamGoroutineLeak(t *testing.T) {
	// Simulate the server-level root context shared across all leadership terms.
	ctx := t.Context() // executes LAST (registered first)
	// goleak executes FIRST (registered second, LIFO), before cancel().
	// Goroutines that have not yet exited via Close() are still blocked on
	// ctx.Done() at this point and will be detected as leaks.
	defer goleak.VerifyNone(t, testutil.LeakOptions...)

	s := &Server{}

	// Simulate 4 leader→follower transitions on the same server instance,
	// matching the 4 leaked goroutines observed in the production profile.
	for range 4 {
		hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, core.NewBasicCluster())
		s.cluster.Store(&Cluster{
			hbStreams: hbStreams,
			storage:   endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil),
		})
		s.stopCluster()
	}

	// After all terms, GetCluster() must return nil so incoming heartbeat
	// requests are rejected rather than processed by a stale cluster.
	require.Nil(t, s.GetCluster())
}

func TestRegionHeartbeatReturnsNotBootstrappedWhenHeartbeatStreamsMissing(t *testing.T) {
	re := require.New(t)
	cluster := &Cluster{BasicCluster: core.NewBasicCluster()}
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, Address: "store-1"}))
	service := &Service{Server: &Server{service: &Service{}}}
	service.service = service
	service.cluster.Store(cluster)

	stream := &mockRegionHeartbeatStream{
		recvs: []*schedulingpb.RegionHeartbeatRequest{{
			Leader: &metapb.Peer{StoreId: 1},
			Region: &metapb.Region{Id: 1},
		}},
	}

	err := service.RegionHeartbeat(stream)
	re.NoError(err)
	re.Len(stream.sent, 1)
	re.Equal(schedulingpb.ErrorType_NOT_BOOTSTRAPPED, stream.sent[0].GetHeader().GetError().GetType())
}

func TestStoreHeartbeatReturnsNotBootstrappedWhenMetaWatcherMissing(t *testing.T) {
	re := require.New(t)
	service := &Service{Server: &Server{service: &Service{}}}
	service.service = service
	service.cluster.Store(&Cluster{BasicCluster: core.NewBasicCluster()})

	resp, err := service.StoreHeartbeat(context.Background(), &schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: 1},
	})
	re.NoError(err)
	re.Equal(schedulingpb.ErrorType_NOT_BOOTSTRAPPED, resp.GetHeader().GetError().GetType())
}

func TestRegionHeartbeatDuringCleanupDoesNotPanic(t *testing.T) {
	re := require.New(t)

	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, Address: "store-1"}))

	s := &Server{}
	s.cluster.Store(&Cluster{BasicCluster: basicCluster})

	stream := &mockRegionHeartbeatStream{
		recvs: []*schedulingpb.RegionHeartbeatRequest{
			{
				Region: &metapb.Region{
					Id:    1,
					Peers: []*metapb.Peer{{Id: 1, StoreId: 1}},
				},
				Leader: &metapb.Peer{Id: 1, StoreId: 1},
			},
		},
	}

	re.NotPanics(func() {
		_ = (&Service{Server: s}).RegionHeartbeat(stream)
	})
	re.Nil(s.GetCluster().GetHeartbeatStreams())
}

func TestStoreHeartbeatDuringCleanupDoesNotPanic(t *testing.T) {
	re := require.New(t)

	basicCluster := core.NewBasicCluster()
	s := &Server{}
	s.cluster.Store(&Cluster{BasicCluster: basicCluster})

	re.NotPanics(func() {
		_, _ = (&Service{Server: s}).StoreHeartbeat(context.Background(), &schedulingpb.StoreHeartbeatRequest{
			Stats: &pdpb.StoreStats{StoreId: 1},
		})
	})
	re.Nil(s.GetCluster().GetMetaWatcher())
}

func TestClusterResourceGettersHandleNilReceiver(t *testing.T) {
	re := require.New(t)

	var cluster *Cluster
	re.Nil(cluster.GetHeartbeatStreams())
	re.Nil(cluster.GetMetaWatcher())
	re.Nil(cluster.GetStorage())
}

type mockRegionHeartbeatStream struct {
	schedulingpb.Scheduling_RegionHeartbeatServer
	recvs []*schedulingpb.RegionHeartbeatRequest
	sent  []*schedulingpb.RegionHeartbeatResponse
}

func (m *mockRegionHeartbeatStream) Send(resp *schedulingpb.RegionHeartbeatResponse) error {
	m.sent = append(m.sent, resp)
	return nil
}

func (m *mockRegionHeartbeatStream) Recv() (*schedulingpb.RegionHeartbeatRequest, error) {
	if len(m.recvs) == 0 {
		return nil, io.EOF
	}
	req := m.recvs[0]
	m.recvs = m.recvs[1:]
	return req, nil
}

func (*mockRegionHeartbeatStream) SetHeader(metadata.MD) error  { return nil }
func (*mockRegionHeartbeatStream) SendHeader(metadata.MD) error { return nil }
func (*mockRegionHeartbeatStream) SetTrailer(metadata.MD)       {}
func (*mockRegionHeartbeatStream) Context() context.Context     { return context.Background() }
func (*mockRegionHeartbeatStream) SendMsg(any) error            { return nil }
func (*mockRegionHeartbeatStream) RecvMsg(any) error            { return nil }

func TestSchedulingRunDoesNotRegisterBeforeBind(t *testing.T) {
	re := require.New(t)
	servers, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, err := endpoint.InitClusterID(client)
	re.NoError(err)
	t.Cleanup(keypath.ResetClusterID)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	defer lis.Close()
	occupiedAddr := "http://" + lis.Addr().String()

	cfg := config.NewConfig()
	cfg.BackendEndpoints = servers[0].Config().ListenClientUrls[0].String()
	cfg.ListenAddr = occupiedAddr
	cfg.AdvertiseListenAddr = occupiedAddr
	s := CreateServer(t.Context(), cfg)
	re.Error(s.Run())

	resp, err := client.Get(t.Context(), keypath.RegistryPath(constant.SchedulingServiceName, occupiedAddr))
	re.NoError(err)
	re.Empty(resp.Kvs)
}

func TestInitEvictionConfigRequiresEnabledScheduler(t *testing.T) {
	re := require.New(t)
	defaultLimit := sc.DefaultStoreLimitConfig()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, err := endpoint.InitClusterID(client)
	re.NoError(err)
	t.Cleanup(keypath.ResetClusterID)

	leader := election.NewLeadership(client, "/test-scheduling-leader", "test", "scheduling")
	re.NoError(leader.Campaign(60, "test"))
	term, ok := leader.CaptureTerm()
	re.True(ok)
	backend := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	store := &schedulingStorage{etcd: backend, term: term}
	ctx := t.Context()
	name := types.EvictSlowTrendScheduler.String()
	const enabled = `{"schedule":{"schedulers-v2":[{"type":"evict-slow-trend"}]}}`
	const removed = `{"schedule":{"schedulers-v2":[]}}`
	setConfig := func(data string) {
		_, err := client.Put(ctx, keypath.ConfigPath(), data)
		re.NoError(err)
	}
	create := func(_ string, creationRevision int64) ([]byte, error) {
		re.Zero(creationRevision)
		return []byte(`{}`), nil
	}

	setConfig(enabled)
	_, err = store.InitSchedulerConfig(ctx, name, func(_ string, creationRevision int64) ([]byte, error) {
		// PD deletes the scheduler after MCS reads the enabled list and missing key.
		setConfig(removed)
		re.NoError(backend.RemoveSchedulerConfig(name))
		re.Zero(creationRevision)
		return []byte(`{}`), nil
	})
	re.ErrorIs(err, errs.ErrEtcdTxnConflict)
	_, err = store.InitSchedulerConfig(ctx, name, create)
	re.ErrorIs(err, errs.ErrSchedulerNotFound)
	value, err := backend.LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(value)

	setConfig(`{"schedule":{"schedulers-v2":[{"type":"evict-slow-trend","disable":true}]}}`)
	_, err = store.InitSchedulerConfig(ctx, name, create)
	re.ErrorIs(err, errs.ErrSchedulerNotFound)
	value, err = backend.LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(value)

	setConfig(enabled)
	createRevision, err := store.InitSchedulerConfig(ctx, name, create)
	re.NoError(err)
	resp, err := client.Get(ctx, keypath.SchedulerConfigPath(name))
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	re.Equal(resp.Kvs[0].CreateRevision, createRevision.CreateRevision)
	re.Equal(resp.Kvs[0].ModRevision, createRevision.ModRevision)
	value, err = backend.LoadSchedulerConfig(name)
	re.NoError(err)
	re.JSONEq(`{}`, value)

	// Old persisted configs can omit default schedulers.
	defaultName := types.EvictSlowStoreScheduler.String()
	setConfig(removed)
	_, err = store.InitSchedulerConfig(ctx, defaultName, create)
	re.NoError(err)
	value, err = backend.LoadSchedulerConfig(defaultName)
	re.NoError(err)
	re.JSONEq(`{}`, value)
	setConfig(`{"schedule":{"schedulers-v2":[{"type":"evict-slow-store","disable":true}]}}`)
	re.NoError(backend.RemoveSchedulerConfig(defaultName))
	_, err = store.InitSchedulerConfig(ctx, defaultName, create)
	re.ErrorIs(err, errs.ErrSchedulerNotFound)
	re.Equal(defaultLimit, sc.DefaultStoreLimitConfig())
}

type evictionConfigTimeoutStorage struct {
	*schedulingStorage
	initCalls atomic.Int32
}

func (s *evictionConfigTimeoutStorage) InitSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (endpoint.SchedulerConfigRevision, error) {
	if name == types.EvictStoppingStoreScheduler.String() && s.initCalls.Add(1) == 1 {
		return endpoint.SchedulerConfigRevision{}, context.DeadlineExceeded
	}
	return s.schedulingStorage.InitSchedulerConfig(ctx, name, update)
}

func (s *evictionConfigTimeoutStorage) LoadSchedulerConfig(name string) (string, error) {
	if name == types.EvictStoppingStoreScheduler.String() {
		return "", context.DeadlineExceeded
	}
	return s.schedulingStorage.LoadSchedulerConfig(name)
}

type schedulerConfigInitHook struct {
	*endpoint.StorageEndpoint
	afterInit func(string) error
}

func (s *schedulerConfigInitHook) InitSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (endpoint.SchedulerConfigRevision, error) {
	revision, err := s.UpdateSchedulerConfig(ctx, name, update)
	if err != nil {
		return revision, err
	}
	return revision, s.afterInit(name)
}

func TestInitSchedulersPreservesWatchedDisable(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	schedulers.Register()
	typ := types.EvictStoppingStoreScheduler
	name := typ.String()
	cfg, err := GenerateConfig(&config.Config{})
	re.NoError(err)
	cfg.Schedule.Schedulers = sc.SchedulerConfigs{{Type: types.SchedulerTypeCompatibleMap[typ]}}
	persistConfig := config.NewPersistConfig(cfg, nil)
	disabled := cfg.Schedule.Clone()
	disabled.Schedulers[0].Disable = true
	backend := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	re.NoError(backend.SaveSchedulerConfig(name, []byte(`{"evicted-stores":[1]}`)))
	store := &schedulerConfigInitHook{
		StorageEndpoint: backend,
		afterInit: func(name string) error {
			// The initialization has read both enabled snapshots. Apply the PD
			// updates before InitSchedulers can publish its old scheduler list.
			persistConfig.SetScheduleConfig(disabled)
			return backend.RemoveSchedulerConfig(name)
		},
	}
	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}, core.SetStoreStats(&pdpb.StoreStats{IsStopping: true})))
	hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, basicCluster)
	cluster, err := NewCluster(ctx, persistConfig, store, basicCluster, hbStreams, nil, nil, "")
	re.NoError(err)
	coordinator := cluster.GetCoordinator()
	controller := coordinator.GetSchedulersController()
	t.Cleanup(func() {
		cluster.StopBackgroundJobs()
		controller.Wait()
		cluster.cleanupRuntimeResources()
	})
	coordinator.InitSchedulers(true)
	re.NotNil(controller.GetScheduler(name))
	re.True(basicCluster.GetStore(1).EvictedAsStoppingStore())
	re.Equal(disabled.Schedulers, persistConfig.GetScheduleConfig().Schedulers)
	data, err := backend.LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(data)

	cluster.heartbeatRunner.Start(ctx)
	cluster.miscRunner.Start(ctx)
	cluster.logRunner.Start(ctx)
	cluster.running.Store(true)
	cluster.wg.Add(1)
	go cluster.updateScheduler()
	testutil.Eventually(re, func() bool {
		return controller.GetScheduler(name) == nil && !basicCluster.GetStore(1).EvictedAsStoppingStore()
	}, testutil.WithWaitFor(5*time.Second))
}

func TestDynamicEvictionSchedulerRetriesAndReloadsFromWatch(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, err := endpoint.InitClusterID(client)
	re.NoError(err)
	defer keypath.ResetClusterID()
	leader := election.NewLeadership(client, "/test-scheduling-leader", "test", "scheduling")
	re.NoError(leader.Campaign(60, "test"))
	term, ok := leader.CaptureTerm()
	re.True(ok)

	schedulers.Register()
	cfg, err := GenerateConfig(&config.Config{})
	re.NoError(err)
	cfg.Schedule.Schedulers = nil
	persistConfig := config.NewPersistConfig(cfg, nil)
	basicCluster := core.NewBasicCluster()
	hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, basicCluster)
	store := &evictionConfigTimeoutStorage{schedulingStorage: &schedulingStorage{
		StorageEndpoint: endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil),
		etcd:            endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil),
		term:            term,
	}}
	cluster, err := NewCluster(ctx, persistConfig, store, basicCluster, hbStreams, nil, nil, "")
	re.NoError(err)
	coordinator := cluster.GetCoordinator()
	controller := coordinator.GetSchedulersController()
	defer func() {
		cluster.StopBackgroundJobs()
		controller.Wait()
		cluster.cleanupRuntimeResources()
	}()
	coordinator.InitSchedulers(true)
	typ := types.EvictStoppingStoreScheduler
	name := typ.String()
	re.Nil(controller.GetScheduler(name))

	_, err = client.Put(ctx, keypath.ConfigPath(), `{"schedule":{"schedulers-v2":[{"type":"evict-stopping-store"}]}}`)
	re.NoError(err)
	re.NoError(store.etcd.SaveSchedulerConfig(name, []byte(`{"batch":4}`)))
	watcher, err := config.NewWatcher(ctx, client, persistConfig, basicCluster, store.StorageEndpoint)
	re.NoError(err)
	defer watcher.Close()
	watcher.SetSchedulersController(controller)

	cluster.heartbeatRunner.Start(ctx)
	cluster.miscRunner.Start(ctx)
	cluster.logRunner.Start(ctx)
	cluster.running.Store(true)
	cluster.wg.Add(1)
	go cluster.updateScheduler()

	testutil.Eventually(re, func() bool {
		return controller.GetScheduler(name) != nil
	}, testutil.WithWaitFor(5*time.Second))
	re.Equal(int32(2), store.initCalls.Load())
	running := controller.GetScheduler(name)
	listConfig := func() string {
		response := httptest.NewRecorder()
		running.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/list", nil))
		return response.Body.String()
	}
	re.Contains(listConfig(), `"batch": 4`)
	re.NoError(store.etcd.SaveSchedulerConfig(name, []byte(`{"batch":7}`)))
	re.Eventually(func() bool {
		return strings.Contains(listConfig(), `"batch": 7`)
	}, 5*time.Second, 20*time.Millisecond)
	cached, err := store.StorageEndpoint.LoadSchedulerConfig(name)
	re.NoError(err)
	re.JSONEq(`{"batch":7}`, cached)

	// The global schedule list can coalesce both changes. The key's new
	// creation revision must still replace the retired running instance.
	re.NoError(store.etcd.RemoveSchedulerConfig(name))
	re.NoError(store.etcd.SaveSchedulerConfig(name, []byte(`{"batch":8}`)))
	testutil.Eventually(re, func() bool {
		current := controller.GetScheduler(name)
		if current == nil || current == running {
			return false
		}
		response := httptest.NewRecorder()
		current.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/list", nil))
		return strings.Contains(response.Body.String(), `"batch": 8`)
	}, testutil.WithWaitFor(5*time.Second))
	cached, err = store.StorageEndpoint.LoadSchedulerConfig(name)
	re.NoError(err)
	re.JSONEq(`{"batch":8}`, cached)
}
