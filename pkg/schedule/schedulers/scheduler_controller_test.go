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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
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

func TestIAReturnYieldsToActiveRangePolicies(t *testing.T) {
	clean, _, tc, oc := prepareSchedulersTest(false)
	defer clean()
	// Keep the scheduler loops idle while exercising the actual registry.
	tc.SetLeaderScheduleLimit(0)
	tc.SetRegionScheduleLimit(0)
	ctx, cancel := context.WithCancel(t.Context())
	store := storage.NewStorageWithMemoryBackend()
	c := NewController(ctx, tc, store, oc)
	defer c.Wait()
	defer cancel()
	covered := func(start, end string) bool {
		return c.IsRangeScheduling(core.NewRegionInfo(&metapb.Region{StartKey: []byte(start), EndKey: []byte(end)}, nil))
	}

	kind := types.ScatterRangeScheduler
	scatter, err := CreateScheduler(kind, oc, store, ConfigSliceDecoder(kind, []string{"b", "d", "ia"}))
	require.NoError(t, err)
	require.NoError(t, c.AddScheduler(scatter))
	require.True(t, covered("a", "c"))
	require.False(t, covered("", "b"))
	require.False(t, covered("d", ""))

	kind = types.BalanceRangeScheduler
	job, err := CreateScheduler(kind, oc, store, ConfigSliceDecoder(kind, []string{"leader-scatter", "tikv", "1h", "ia", "c", "e", "g", ""}))
	require.NoError(t, err)
	require.False(t, job.(*balanceRangeScheduler).coversRegion(core.NewRegionInfo(&metapb.Region{}, nil)))
	require.NoError(t, job.(*balanceRangeScheduler).conf.beginLocked(0))
	data, err := job.EncodeConfig()
	require.NoError(t, err)
	restored, err := CreateScheduler(kind, oc, store, ConfigJSONDecoderForRestore(data))
	require.NoError(t, err)
	require.NoError(t, c.AddScheduler(restored))
	require.True(t, tc.GetKeyRangeManager().IsEmpty())
	require.True(t, covered("d", "e"))
	require.False(t, covered("e", "g"))
	require.True(t, covered("h", ""))

	// Removing one policy must leave the other's overlapping range protected.
	require.NoError(t, c.RemoveScheduler(scatter.GetName()))
	require.False(t, covered("a", "c"))
	require.True(t, covered("c", "d"))
	require.NoError(t, restored.(*balanceRangeScheduler).conf.deleteJob(0))
	require.False(t, covered("", ""))
}
