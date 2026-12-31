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

package schedulers

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

type evictionRegionSampler struct {
	sche.SchedulerCluster
	mu         sync.Mutex
	samples    [][]*core.RegionInfo
	nextSample int
	calls      int
}

func (c *evictionRegionSampler) RandLeaderRegions(uint64, []keyutil.KeyRange) []*core.RegionInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	sample := c.samples[c.nextSample]
	c.nextSample = (c.nextSample + 1) % len(c.samples)
	c.calls++
	return sample
}

func (c *evictionRegionSampler) setSamples(samples ...[]*core.RegionInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.samples = samples
	c.nextSample = 0
}

func (c *evictionRegionSampler) sampleCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func TestAutomaticEvictionLeaderLimitAndEmptySampleRetry(t *testing.T) {
	for typ, isEvicted := range map[types.CheckerSchedulerType]func(*core.StoreInfo) bool{
		types.EvictSlowStoreScheduler:     (*core.StoreInfo).EvictedAsSlowStore,
		types.EvictStoppingStoreScheduler: (*core.StoreInfo).EvictedAsStoppingStore,
		types.EvictSlowTrendScheduler:     (*core.StoreInfo).IsEvictedAsSlowTrend,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			t.Run("zero", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { checkAutomaticEvictionTicks(t, typ, isEvicted, 0) })
			})
			t.Run("one", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { checkAutomaticEvictionTicks(t, typ, isEvicted, 1) })
			})
		})
	}
}

func leaderOperatorLimitCounter(t *testing.T, typ types.CheckerSchedulerType) prometheus.Counter {
	t.Helper()
	re := require.New(t)
	probe := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pd_schedule_operator_limit", Help: "Counter of operator meeting limit"}, []string{"type", "name"})
	var registered prometheus.AlreadyRegisteredError
	re.ErrorAs(prometheus.Register(probe), &registered)
	counters, ok := registered.ExistingCollector.(*prometheus.CounterVec)
	re.True(ok)
	return counters.WithLabelValues(typ.String(), operator.OpLeader.String())
}

func checkAutomaticEvictionTicks(t *testing.T, typ types.CheckerSchedulerType, isEvicted func(*core.StoreInfo) bool, limit int) {
	t.Helper()
	re := require.New(t)
	clean, _, cluster, oc := prepareSchedulersTest(true)
	defer clean()
	for id := uint64(1); id <= 4; id++ {
		cluster.AddLeaderStore(id, 0)
		cluster.PutStore(cluster.GetStore(id).Clone(func(s *core.StoreInfo) {
			s.GetStoreStats().SlowTrend = &pdpb.SlowTrend{CauseValue: 5, ResultRate: -1}
		}, core.SetLastHeartbeatTS(time.Now())))
	}
	re.NoError(cluster.PauseLeaderTransfer(2, constant.In))
	re.NoError(cluster.PauseLeaderTransfer(3, constant.In))
	blocked := cluster.AddLeaderRegion(1, 1, 2, 3)
	movable := cluster.AddLeaderRegion(2, 1, 2, 4)
	denied := cluster.AddLeaderRegion(3, 1, 2, 4)
	missing := cluster.AddLeaderRegion(4, 1, 2, 4)
	cluster.RemoveRegionIfExist(missing.GetID())
	re.Nil(cluster.GetRegion(missing.GetID()))
	busy := cluster.AddLeaderRegion(5, 2, 4)
	inFlight, err := operator.CreateTransferLeaderOperator("busy", cluster, busy, 4, nil, operator.OpLeader)
	re.NoError(err)
	re.True(oc.AddOperator(inFlight))
	re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader))
	sampler := &evictionRegionSampler{SchedulerCluster: cluster, samples: [][]*core.RegionInfo{{blocked}}}
	config := storage.NewStorageWithMemoryBackend()
	scheduler, err := CreateScheduler(typ, oc, config, ConfigSliceDecoder(typ, nil))
	re.NoError(err)
	switch s := scheduler.(type) {
	case *evictSlowStoreScheduler:
		s.conf.RecoverySec = 1
	case *evictSlowTrendScheduler:
		s.conf.RecoverySec = 1
	}
	setSlow := func(score uint64, stopping bool, trend pdpb.SlowTrend) {
		cluster.PutStore(cluster.GetStore(1).Clone(func(s *core.StoreInfo) {
			stats := s.GetStoreStats()
			stats.SlowScore, stats.IsStopping, stats.SlowTrend = score, stopping, &trend
		}))
	}
	setSlow(100, true, pdpb.SlowTrend{CauseValue: 50, CauseRate: 1, ResultRate: -1})
	cluster.SetLeaderScheduleLimit(limit)
	ctx, cancel := context.WithCancel(t.Context())
	c := NewController(ctx, sampler, config, oc)
	defer func() {
		cancel()
		c.Wait()
	}()
	re.NoError(c.AddScheduler(scheduler))
	synctest.Wait()

	counter := leaderOperatorLimitCounter(t, typ)
	base := BaseScheduler{}
	interval := MinScheduleInterval
	backoff := func() { interval = base.GetNextInterval(interval) }
	tick := func(wantLimitCount float64, wantSamples int) {
		t.Helper()
		before, calls := promtestutil.ToFloat64(counter), sampler.sampleCount()
		synctest.Sleep(interval - time.Nanosecond)
		re.Equal(before, promtestutil.ToFloat64(counter), "leader limit count before the next tick")
		re.Equal(calls, sampler.sampleCount(), "samples before the next tick")
		synctest.Sleep(time.Nanosecond)
		re.Equal(wantLimitCount, promtestutil.ToFloat64(counter)-before, "leader limit count per tick")
		re.Equal(wantSamples, sampler.sampleCount()-calls, "samples per tick")
	}
	if typ == types.EvictSlowTrendScheduler {
		tick(0, 0)
		backoff()
		re.False(isEvicted(cluster.GetStore(1)))
		re.Nil(oc.GetOperator(movable.GetID()))
		for id := uint64(2); id <= 4; id++ {
			cluster.PutStore(cluster.GetStore(id).Clone(core.SetLastHeartbeatTS(time.Now())))
		}
	}
	for range 2 {
		tick(1, 0)
		backoff()
		re.True(isEvicted(cluster.GetStore(1)))
		re.Nil(oc.GetOperator(movable.GetID()), "the first eviction must respect the occupied leader slot")
	}

	re.True(oc.RemoveOperator(inFlight))
	var op *operator.Operator
	labels := cluster.GetRegionLabeler()
	re.NoError(labels.SetLabelRule(&labeler.LabelRule{
		ID:       "deny-eviction",
		Labels:   []labeler.RegionLabel{{Key: "schedule", Value: "deny"}},
		RuleType: labeler.KeyRange,
		Data: []any{map[string]any{
			"start_key": hex.EncodeToString(denied.GetStartKey()),
			"end_key":   hex.EncodeToString(denied.GetEndKey()),
		}},
	}))
	re.True(labels.ScheduleDisabled(denied))
	re.False(labels.ScheduleDisabled(movable))

	sampler.setSamples([]*core.RegionInfo{denied})
	sampledDenials := promtestutil.ToFloat64(denySchedulersByLabelerCounter)
	noLeader := promtestutil.ToFloat64(evictLeaderNoLeaderCounter)
	tick(0, maxScheduleRetries)
	backoff()
	re.Equal(float64(maxScheduleRetries), promtestutil.ToFloat64(denySchedulersByLabelerCounter)-sampledDenials)
	re.Equal(noLeader, promtestutil.ToFloat64(evictLeaderNoLeaderCounter))
	re.Nil(oc.GetOperator(denied.GetID()))

	// The sampled region can have older keys than the controller's latest region.
	stale := denied.Clone(core.WithStartKey(movable.GetStartKey()), core.WithEndKey(movable.GetEndKey()))
	samples := make([][]*core.RegionInfo, maxScheduleRetries)
	for i := range samples {
		samples[i] = []*core.RegionInfo{blocked}
	}
	// The last sample lets a partly filled batch finish.
	samples[maxScheduleRetries-2] = []*core.RegionInfo{stale}
	sampler.setSamples(samples...)
	denials := promtestutil.ToFloat64(denySchedulersByLabelerCounter)
	tick(0, maxScheduleRetries)
	interval = MinScheduleInterval
	backoff()
	re.Equal(float64(1), promtestutil.ToFloat64(denySchedulersByLabelerCounter)-denials)
	re.Nil(oc.GetOperator(denied.GetID()))

	// A stale sample at the end of the budget must not start a second pass.
	samples[maxScheduleRetries-2] = []*core.RegionInfo{missing}
	sampler.setSamples(samples...)
	tick(0, maxScheduleRetries)
	interval = MinScheduleInterval
	backoff()
	re.Zero(oc.OperatorCount(operator.OpLeader))

	for _, region := range []*core.RegionInfo{
		movable,
		movable.Clone(core.WithPendingPeers([]*metapb.Peer{movable.GetStorePeer(2)})),
	} {
		sampler.setSamples([]*core.RegionInfo{missing}, []*core.RegionInfo{denied, region}, []*core.RegionInfo{blocked})
		tick(0, 3)
		interval = MinScheduleInterval
		op = oc.GetOperator(movable.GetID())
		re.NotNil(op, "the controller should promote the eviction operator")
		re.Equal(movable.GetID(), op.RegionID())
		re.Equal(scheduler.GetName(), op.Desc())
		re.Equal(constant.Urgent, op.GetPriorityLevel())
		if region == movable {
			re.True(oc.RemoveOperator(op))
			sampler.setSamples([]*core.RegionInfo{blocked})
			tick(0, maxScheduleRetries)
			backoff()
			re.Zero(oc.OperatorCount(operator.OpLeader))
		}
	}
	re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader))
	for range 2 {
		tick(1, 0)
		backoff()
	}

	setSlow(1, false, pdpb.SlowTrend{CauseValue: 5})
	before := sampler.sampleCount()
	synctest.Sleep(time.Second + MaxScheduleInterval)
	re.False(isEvicted(cluster.GetStore(1)), "recovery must finish while the leader quota is full")
	re.Equal(uint64(limit), cluster.GetSchedulerConfig().GetLeaderScheduleLimit())
	re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader))
	re.Same(op, oc.GetOperator(movable.GetID()))
	re.Equal(before, sampler.sampleCount())
	re.Empty(oc.GetWaitingOperators())
}

type shutdownTestScheduler struct {
	Scheduler
	allow func() bool
	clean func()
}

func (s *shutdownTestScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool {
	return s.allow()
}

func (s *shutdownTestScheduler) CleanConfig(sche.SchedulerCluster) {
	s.clean()
}

func TestRemoveSchedulerWaitsForLoopAndCleanup(t *testing.T) {
	re := require.New(t)
	clean, _, tc, oc := prepareSchedulersTest()
	t.Cleanup(clean)
	ctx, cancel := context.WithCancel(t.Context())
	store := storage.NewStorageWithMemoryBackend()
	c := NewController(ctx, tc, store, oc)
	scheduler, err := CreateScheduler(types.ShuffleLeaderScheduler, oc, store,
		ConfigSliceDecoder(types.ShuffleLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	name := scheduler.GetName()

	loopEntered, resumeLoop := make(chan struct{}), make(chan struct{})
	cleanupEntered, resumeCleanup := make(chan struct{}), make(chan struct{})
	cleanupFinished := make(chan struct{})
	releaseLoop := sync.OnceFunc(func() { close(resumeLoop) })
	releaseCleanup := sync.OnceFunc(func() { close(resumeCleanup) })
	t.Cleanup(func() {
		cancel()
		releaseLoop()
		releaseCleanup()
		c.Wait()
	})
	blockLoop := sync.OnceFunc(func() {
		close(loopEntered)
		<-resumeLoop
	})
	s := &shutdownTestScheduler{
		Scheduler: scheduler,
		allow: func() bool {
			blockLoop()
			return false
		},
		clean: func() {
			defer close(cleanupFinished)
			close(cleanupEntered)
			<-resumeCleanup
		},
	}
	re.NoError(c.AddScheduler(s))
	sc := c.GetScheduler(name)
	initial, err := store.LoadSchedulerConfig(name)
	re.NoError(err)
	re.NotEmpty(initial)
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for scheduler shutdown progress")
		}
	}
	wait(loopEntered)
	type removalResult struct {
		err             error
		cleanupFinished bool
	}
	removed := make(chan removalResult, 1)
	go func() {
		result := removalResult{err: c.RemoveScheduler(name)}
		select {
		case <-cleanupFinished:
			result.cleanupFinished = true
		default:
		}
		removed <- result
	}()
	wait(sc.Ctx().Done())

	// Config deletion succeeds before the loop is canceled.
	value, err := store.LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(value)
	releaseLoop()
	wait(cleanupEntered)
	select {
	case result := <-removed:
		t.Fatalf("removal returned before cleanup finished: %v", result.err)
	default:
	}

	// Pause requests must not mutate the old instance while its name is reserved.
	paused := make(chan [2]error, 1)
	go func() {
		paused <- [2]error{c.PauseOrResumeScheduler(name, 60), c.PauseOrResumeScheduler("all", 60)}
	}()
	select {
	case results := <-paused:
		re.ErrorIs(results[0], errs.ErrSchedulerNotFound)
		re.NoError(results[1])
		re.False(sc.IsPaused())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pause requests during scheduler removal")
	}

	releaseCleanup()
	select {
	case result := <-removed:
		re.NoError(result.err)
		re.True(result.cleanupFinished, "removal must wait for cleanup to finish")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scheduler removal")
	}
	re.Nil(c.GetScheduler(name))
}

type evictionTest struct {
	*require.Assertions
	cluster *mockcluster.Cluster
	c       *Controller
}

func newEvictionTest(t *testing.T, stores int) *evictionTest {
	t.Helper()
	clean, _, cluster, oc := prepareSchedulersTest()
	t.Cleanup(clean)
	for id := 1; id <= stores; id++ {
		cluster.AddLeaderStore(uint64(id), 0)
	}
	ctx, cancel := context.WithCancel(t.Context())
	store := cluster.GetStorage()
	c := NewController(ctx, cluster, store, oc)
	t.Cleanup(func() {
		cancel()
		c.Wait()
	})
	return &evictionTest{require.New(t), cluster, c}
}

func (f *evictionTest) scheduler(typ types.CheckerSchedulerType, config string) Scheduler {
	s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(), ConfigJSONDecoderForRestore([]byte(config)))
	f.NoError(err)
	return s
}

func (f *evictionTest) saved(name string) string {
	value, err := f.cluster.GetStorage().LoadSchedulerConfig(name)
	f.NoError(err)
	return value
}

func TestLeaderSchedulerRejectsUnpairedRange(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{types.GrantLeaderScheduler, types.EvictLeaderScheduler} {
		t.Run(typ.String(), func(t *testing.T) {
			f := newEvictionTest(t, 1)
			s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(),
				ConfigSliceDecoder(typ, []string{"1", "a", "b"}), f.c.RemoveScheduler)
			f.NoError(err)
			f.NoError(f.c.AddScheduler(s))
			name := s.GetName()
			before := f.saved(name)
			beforeLive, err := s.EncodeConfig()
			f.NoError(err)
			handler := f.c.GetSchedulerHandlers()[name]
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":1,"ranges":["a"]}`)))
			f.Equal(http.StatusBadRequest, resp.Code, resp.Body.String())
			afterLive, err := s.EncodeConfig()
			f.NoError(err)
			f.JSONEq(string(beforeLive), string(afterLive))
			f.JSONEq(before, f.saved(name))
		})
	}
}

func TestLeaderSchedulerStaleHandler(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{types.EvictLeaderScheduler, types.GrantLeaderScheduler} {
		for _, handlerOnly := range []bool{true, false} {
			for _, concurrent := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/handler=%t/concurrent=%t", typ, handlerOnly, concurrent), func(t *testing.T) {
					f := newEvictionTest(t, 3)
					add, remove := f.c.AddScheduler, f.c.RemoveScheduler
					if handlerOnly {
						add, remove = f.c.AddSchedulerHandler, f.c.RemoveSchedulerHandler
					}
					config := []byte(`{"store-id-ranges":{"1":[{"start-key":"","end-key":""}],"2":[{"start-key":"","end-key":""}]}}`)
					s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(), ConfigJSONDecoderForRestore(config), remove)
					f.NoError(err)
					f.NoError(add(s))
					store := f.cluster.GetStore(1)
					f.Equal(typ != types.EvictLeaderScheduler, store.AllowLeaderTransferIn())
					f.Equal(typ != types.GrantLeaderScheduler, store.AllowLeaderTransferOut())
					name := s.GetName()
					stale := f.c.GetSchedulerHandlers()[name]
					f.NotNil(stale)

					var cleanupErr error
					cleanup := func() {
						if handlerOnly {
							f.c.CleanSchedulerHandlers()
						} else {
							cleanupErr = remove(name)
						}
					}
					var wg sync.WaitGroup
					start := make(chan struct{})
					if concurrent {
						wg.Go(func() {
							<-start
							cleanup()
						})
					} else {
						cleanup()
					}
					deleted, posted := httptest.NewRecorder(), httptest.NewRecorder()
					wg.Go(func() {
						<-start
						stale.ServeHTTP(deleted, httptest.NewRequest(http.MethodDelete, "/delete/1", nil))
					})
					wg.Go(func() {
						<-start
						stale.ServeHTTP(posted, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":3}`)))
					})
					close(start)
					wg.Wait()

					f.NoError(cleanupErr)
					f.NotContains(f.c.GetSchedulerHandlers(), name)
					if !handlerOnly {
						f.Empty(f.saved(name))
					}
					after := httptest.NewRecorder()
					stale.ServeHTTP(after, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":3}`)))
					f.Equal(http.StatusNotFound, after.Code, after.Body.String())
					if !handlerOnly {
						f.Empty(f.saved(name))
					}
					for _, response := range []*httptest.ResponseRecorder{deleted, posted} {
						if concurrent {
							f.Contains([]int{http.StatusOK, http.StatusNotFound}, response.Code, response.Body.String())
						} else {
							f.Equal(http.StatusNotFound, response.Code, response.Body.String())
						}
					}
					for _, id := range []uint64{1, 2, 3} {
						store := f.cluster.GetStore(id)
						f.True(store.AllowLeaderTransferIn(), "store %d", id)
						f.True(store.AllowLeaderTransferOut(), "store %d", id)
					}
				})
			}
		}
	}
}

func TestLeaderSchedulerDeleteRollbackDuringCleanup(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{types.EvictLeaderScheduler, types.GrantLeaderScheduler} {
		for _, cleanupFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/cleanup-first=%t", typ, cleanupFirst), func(t *testing.T) {
				f := newEvictionTest(t, 1)
				entered, finish := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(finish) })
				defer release()
				remove := func(string) error {
					close(entered)
					<-finish
					return errors.New("failed to remove scheduler")
				}
				s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(), ConfigSliceDecoder(typ, []string{"1"}), remove)
				f.NoError(err)
				f.NoError(f.c.AddSchedulerHandler(s))
				stale := f.c.GetSchedulerHandlers()[s.GetName()]
				deleted := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					defer close(done)
					stale.ServeHTTP(deleted, httptest.NewRequest(http.MethodDelete, "/delete/1", nil))
				}()
				select {
				case <-entered:
				case <-done:
					t.Fatalf("DELETE returned before calling removal: %s", deleted.Body.String())
				}

				if cleanupFirst {
					f.c.CleanSchedulerHandlers()
				} else {
					posted := httptest.NewRecorder()
					stale.ServeHTTP(posted, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":1}`)))
					f.Equal(http.StatusOK, posted.Code, posted.Body.String())
				}
				release()
				<-done
				f.Equal(http.StatusInternalServerError, deleted.Code, deleted.Body.String())
				f.c.CleanSchedulerHandlers()
				store := f.cluster.GetStore(1)
				f.True(store.AllowLeaderTransferIn())
				f.True(store.AllowLeaderTransferOut())
			})
		}
	}
}

func TestSchedulerControllerEvictionCleanupDuringSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEvictionTest(t, 1)
		setStoreSlowScore(f.cluster, 1, 100)
		s := f.scheduler(types.EvictSlowStoreScheduler, "{}")
		const hook = "github.com/tikv/pd/pkg/schedule/schedulers/beforeAddEvictedStores"
		entered, resume := make(chan struct{}), make(chan struct{})
		defer close(resume)
		f.NoError(failpoint.EnableCall(hook, func() {
			close(entered)
			<-resume
		}))
		t.Cleanup(func() { f.NoError(failpoint.Disable(hook)) })
		f.NoError(f.c.AddScheduler(s))
		<-entered
		name := s.GetName()
		f.cluster.AddLeaderStore(2, 0)
		f.NoError(f.cluster.GetStorage().SaveSchedulerConfig(name, []byte(`{"evict-stores":[2]}`)))
		f.NoError(f.c.ReloadSchedulerConfig(name))
		f.True(f.cluster.GetStore(2).EvictedAsSlowStore())
		removed := make(chan error, 1)
		go func() { removed <- f.c.RemoveScheduler(name) }()
		synctest.Wait()
		f.Empty(f.saved(name))
		resume <- struct{}{}
		f.NoError(<-removed)
		synctest.Wait()
		f.Empty(f.saved(name))
		requireSlowMarkCleared(f.Assertions, f.cluster, 1)
		requireSlowMarkCleared(f.Assertions, f.cluster, 2)
	})
}

// Hold the running loop after removal has deleted the key, before CleanConfig can run.
func TestLeaderSchedulerConfigUpdateDuringRemoval(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{types.EvictLeaderScheduler, types.GrantLeaderScheduler} {
		t.Run(typ.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEvictionTest(t, 2)
				s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(),
					ConfigSliceDecoder(typ, []string{"1"}), f.c.RemoveScheduler)
				f.NoError(err)
				entered, unblock := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(unblock) })
				defer release()
				wrapped := &shutdownTestScheduler{
					Scheduler: s,
					allow: func() bool {
						close(entered)
						<-unblock
						return false
					},
					clean: func() { s.CleanConfig(f.cluster) },
				}
				f.NoError(f.c.AddScheduler(wrapped))
				<-entered
				name := s.GetName()
				stale := f.c.GetSchedulerHandlers()[name]
				removed := make(chan error, 1)
				go func() { removed <- f.c.RemoveScheduler(name) }()
				synctest.Wait()
				f.Empty(f.saved(name))

				resp := httptest.NewRecorder()
				stale.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":2}`)))
				f.Equal(http.StatusNotFound, resp.Code, resp.Body.String())
				f.Empty(f.saved(name))
				release()
				f.NoError(<-removed)
				f.Empty(f.saved(name))
				f.True(f.cluster.GetStore(1).AllowLeaderTransferIn())
				f.True(f.cluster.GetStore(1).AllowLeaderTransferOut())
			})
		})
	}
}

func TestAutomaticEvictionWriteRejectsRecreatedConfig(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%t", existing), func(t *testing.T) {
			f := newEvictionTest(t, 1)
			s := f.scheduler(types.EvictSlowStoreScheduler, "{}").(*evictSlowStoreScheduler)
			name := s.GetName()
			store := f.cluster.GetStorage()
			if existing {
				f.NoError(store.SaveSchedulerConfig(name, []byte(`{"batch":4}`)))
			}
			f.NoError(f.c.AddScheduler(s))
			f.NoError(store.RemoveSchedulerConfig(name))
			const replacement = `{"batch":7,"evict-stores":[]}`
			f.NoError(store.SaveSchedulerConfig(name, []byte(replacement)))

			f.ErrorIs(s.prepareEvictLeader(f.cluster, []uint64{1}), errs.ErrSchedulerNotFound)
			f.JSONEq(replacement, f.saved(name))
			requireSlowMarkCleared(f.Assertions, f.cluster, 1)
		})
	}
}

func TestAutomaticEvictionReconciliationPreservesWatchedConfig(t *testing.T) {
	f := newEvictionTest(t, 1)
	f.cluster.PutStore(f.cluster.GetStore(1).Clone(core.SetStoreStats(&pdpb.StoreStats{IsStopping: true})))
	s := f.scheduler(types.EvictStoppingStoreScheduler, `{"evicted-stores":[1]}`)
	f.NoError(f.c.AddScheduler(s))
	name := s.GetName()
	f.True(f.cluster.GetStore(1).EvictedAsStoppingStore())

	// The watch can receive the replacement before schedule-list reconciliation runs.
	const replacement = `{"batch":7}`
	store := f.cluster.GetStorage()
	f.NoError(store.RemoveSchedulerConfig(name))
	f.NoError(store.SaveSchedulerConfig(name, []byte(replacement)))
	f.NoError(f.c.StartRemoveScheduler(f.c.GetScheduler(name)))
	select {
	case <-f.c.SchedulerAdditions():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scheduler removal")
	}
	f.Nil(f.c.GetScheduler(name))
	f.False(f.cluster.GetStore(1).EvictedAsStoppingStore())
	f.JSONEq(replacement, f.saved(name))
}

func TestAutomaticEvictionWatchOrdersConfigAndStoreMarks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEvictionTest(t, 2)
		s := f.scheduler(types.EvictStoppingStoreScheduler, "{}").(*evictStoppingStoreScheduler)
		name := s.GetName()
		store := f.cluster.GetStorage()
		save := func(data string) endpoint.SchedulerConfigRevision {
			t.Helper()
			revision, err := store.UpdateSchedulerConfig(t.Context(), name, func(string, int64) ([]byte, error) {
				return []byte(data), nil
			})
			f.NoError(err)
			return revision
		}

		const stale = `{"batch":4}`
		staleRevision := save(stale)
		save(`{"batch":5}`)
		f.NoError(f.c.AddScheduler(s))
		f.NoError(f.c.ReloadSchedulerConfigFromWatch(name, []byte(stale), staleRevision))
		f.Equal(5, s.conf.getBatch())

		const params = `{"batch":6}`
		paramsRevision := save(params)
		f.NoError(s.prepareEvictLeader(f.cluster, 1))
		f.NoError(f.c.ReloadSchedulerConfigFromWatch(name, []byte(params), paramsRevision))
		f.Equal(6, s.conf.getBatch())
		f.True(f.cluster.GetStore(1).EvictedAsStoppingStore())

		// A newer committed set may have reached etcd without a successful
		// response to the runtime writer. The snapshot restores its marks.
		const committed = `{"batch":7,"evicted-stores":[2]}`
		committedRevision := save(committed)
		f.NoError(f.c.ReloadSchedulerConfigFromWatch(name, []byte(committed), committedRevision))
		f.Equal(7, s.conf.getBatch())
		f.False(f.cluster.GetStore(1).EvictedAsStoppingStore())
		f.True(f.cluster.GetStore(2).EvictedAsStoppingStore())
	})
}
