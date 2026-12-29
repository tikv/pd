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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func gaugeValueChecked(re *require.Assertions, metric, keyspace, group string) (float64, bool) {
	fams, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	for _, f := range fams {
		if f.GetName() != metric {
			continue
		}
		for _, x := range f.GetMetric() {
			match := 0
			for _, l := range x.GetLabel() {
				if (l.GetName() == keyspaceNameLabel && l.GetValue() == keyspace) ||
					(group != "" && l.GetName() == newResourceGroupNameLabel && l.GetValue() == group) {
					match++
				}
			}
			if (group != "" && match == 2) || (group == "" && match == 1) {
				return x.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func countGroupSeriesChecked(re *require.Assertions, keyspace, group string) int {
	fams, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	n := 0
	for _, f := range fams {
		for _, x := range f.GetMetric() {
			match := 0
			for _, l := range x.GetLabel() {
				if (l.GetName() == keyspaceNameLabel && l.GetValue() == keyspace) ||
					(l.GetName() == newResourceGroupNameLabel && l.GetValue() == group) {
					match++
				}
			}
			if match == 2 {
				n++
			}
		}
	}
	return n
}

func keyspaceSeriesChecked(re *require.Assertions, keyspace string) map[string]int {
	fams, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	out := map[string]int{}
	for _, f := range fams {
		for _, x := range f.GetMetric() {
			for _, l := range x.GetLabel() {
				if l.GetName() == keyspaceNameLabel && l.GetValue() == keyspace {
					out[strings.TrimPrefix(f.GetName(), "resource_manager_")]++
				}
			}
		}
	}
	return out
}

func grantSampleCount(re *require.Assertions, keyspace, group string) uint64 {
	return findHistogramMetric(re, "resource_manager_server_granted_tokens", map[string]string{
		newResourceGroupNameLabel: group,
		keyspaceNameLabel:         keyspace,
	}).GetSampleCount()
}

type countingStorage struct {
	storage.Storage
	txns      atomic.Int64
	afterRead func()
	readErr   error
}

func (s *countingStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	s.txns.Add(1)
	if s.readErr != nil {
		return s.readErr
	}
	err := s.Storage.RunInTxn(ctx, f)
	if hook := s.afterRead; hook != nil {
		s.afterRead = nil
		hook()
	}
	return err
}

// holdScrape keeps vec read-locked, as a scrape does, until the returned
// function runs. The vector needs at least two children.
func holdScrape(re *require.Assertions, vec prometheus.Collector) func() {
	ch := make(chan prometheus.Metric)
	done := make(chan struct{})
	go func() {
		defer close(done)
		vec.Collect(ch)
		close(ch)
	}()
	_, ok := <-ch
	re.True(ok)
	return sync.OnceFunc(func() {
		for range ch {
		}
		<-done
	})
}

func enableTokenAllocationMetricsForTest(re *require.Assertions, m *Manager) {
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	m.syncTokenAllocationMetrics(context.Background(), m.GetControllerConfig())
}

func addLifecycleTestGroup(re *require.Assertions, m *Manager, id uint32, name string) {
	re.NoError(m.AddResourceGroup(&rmpb.ResourceGroup{
		Name:       name,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue(id),
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200}},
		},
	}))
}

func runWithinTimeout(re *require.Assertions, what string, f func() error) {
	errCh := make(chan error, 1)
	go func() { errCh <- f() }()
	select {
	case err := <-errCh:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		re.FailNow(what)
	}
}

func acquireOneToken(svc *Service, id uint32, group string) (*rmpb.TokenBucketsResponse, error) {
	stream := &singleTokenStream{
		ctx: context.Background(),
		request: &rmpb.TokenBucketsRequest{
			ClientUniqueId:        1,
			TargetRequestPeriodMs: 1000,
			Requests: []*rmpb.TokenBucketRequest{{
				KeyspaceId:        keyspaceIDValue(id),
				ResourceGroupName: group,
				Request: &rmpb.TokenBucketRequest_RuItems{
					RuItems: &rmpb.TokenBucketRequest_RequestRU{
						RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 10}},
					},
				},
			}},
		},
	}
	if err := svc.AcquireTokenBuckets(stream); err != nil {
		return nil, err
	}
	return stream.response, nil
}

func TestDeletedIdleGroupMetricsAreRemoved(t *testing.T) {
	for _, how := range []string{"api", "watcher", "reconcile", "deleted-during-flush"} {
		t.Run(how, func(t *testing.T) {
			re := require.New(t)
			ks := "c2-" + how
			m := prepareManager()
			t.Cleanup(m.metrics.resetAll)
			prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(14200), ks)
			addLifecycleTestGroup(re, m, 14200, "idle")
			addLifecycleTestGroup(re, m, 14200, "alive")
			krgm := m.getKeyspaceResourceGroupManager(14200)
			m.flushResourceGroupMetrics(t.Context(), krgm)
			re.NotZero(countGroupSeriesChecked(re, ks, "idle"))
			switch how {
			case "api":
				re.NoError(m.DeleteResourceGroup(14200, "idle"))
			case "watcher":
				krgm.deleteResourceGroupFromCache("idle", 1<<40)
			case "reconcile":
				krgm.reconcileResourceGroups(map[string]*ResourceGroup{"idle": krgm.getMutableResourceGroup("idle")}, nil)
			case "deleted-during-flush":
				re.NoError(m.DeleteResourceGroup(14200, "idle"))
				// Simulate a flush that copied the group list before deletion.
				m.metrics.getMaxPerSecTracker(14200, ks, "idle").flushMetrics()
				m.metrics.getGaugeMetrics(14200, ks, "idle")
			}
			alive := countGroupSeriesChecked(re, ks, "alive")
			m.cleanUpMetrics()
			re.Zero(countGroupSeriesChecked(re, ks, "idle"))
			re.Equal(alive, countGroupSeriesChecked(re, ks, "alive"))
			re.NotContains(m.metrics.gaugeMetricsMap, metricsKey{14200, "idle", ""})
			re.NotContains(m.metrics.maxPerSecTrackerMap, trackerKey{14200, "idle"})
			// Re-adding the group publishes it again.
			krgm.Lock()
			delete(krgm.settingsRevisions, "idle")
			krgm.Unlock()
			addLifecycleTestGroup(re, m, 14200, "idle")
			m.flushResourceGroupMetrics(t.Context(), krgm)
			re.Equal(alive, countGroupSeriesChecked(re, ks, "idle"))
		})
	}
}

func TestSlotMetricsAreCreatedOnFirstSlotAndExpireAfterInactivity(t *testing.T) {
	re := require.New(t)
	const (
		slotMetric  = "resource_manager_server_active_slot_count"
		loanMetric  = "resource_manager_server_token_loan"
		eventMetric = "resource_manager_server_slot_events_total"
	)
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	const id = uint32(14300)
	addLifecycleTestGroup(re, m, id, "g")
	krgm := m.getKeyspaceResourceGroupManager(id)
	flush := func() { m.flushResourceGroupMetrics(t.Context(), krgm) }
	const ks = "c2-slot"
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)

	// Idle group exposes none of the five slot/loan series.
	flush()
	_, ok := gaugeValueChecked(re, slotMetric, ks, "g")
	re.False(ok)
	_, ok = gaugeValueChecked(re, loanMetric, ks, "g")
	re.False(ok)
	re.Zero(keyspaceSeriesChecked(re, ks)["server_slot_events_total"])
	re.NotZero(countGroupSeriesChecked(re, ks, "g"))

	// Create and delete a slot before the first tick: events and zeros still publish.
	addLifecycleTestGroup(re, m, id, "ephemeral")
	ephemeral := krgm.getMutableResourceGroup("ephemeral")
	ephemeral.RequestRU(time.Now(), 10, 1000, 1, nil, nil)
	ephemeral.RequestRU(time.Now(), 0, 1000, 1, nil, nil)
	flush()
	v, ok := gaugeValueChecked(re, slotMetric, ks, "ephemeral")
	re.True(ok)
	re.Zero(v)
	re.True(hasMetric(eventMetric, map[string]string{newResourceGroupNameLabel: "ephemeral", keyspaceNameLabel: ks, "event": slotCreatedEventLabel}))
	re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues("ephemeral", ks, slotCreatedEventLabel)))
	re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues("ephemeral", ks, slotDeletedEventLabel)))

	// Active slot -> explicit release stays at 0 while live, then does not
	// rebind after inactivity cleanup.
	rg := krgm.getMutableResourceGroup("g")
	rg.RequestRU(time.Now(), 10, 1000, 1, nil, nil)
	flush()
	v, ok = gaugeValueChecked(re, slotMetric, ks, "g")
	re.True(ok)
	re.Equal(1.0, v)

	rg.RequestRU(time.Now(), 0, 1000, 1, nil, nil)
	flush()
	v, ok = gaugeValueChecked(re, slotMetric, ks, "g")
	re.True(ok)
	re.Zero(v)

	// Expiring an old consumption record while slot activity is fresh preserves
	// the bound slot counters; aging both lets cleanup remove them permanently.
	m.metrics.insertConsumptionRecord(id, "g", defaultTypeLabel, time.Now().Add(-2*metricsCleanupTimeout))
	m.cleanUpMetrics()
	flush()
	v, ok = gaugeValueChecked(re, slotMetric, ks, "g")
	re.True(ok)
	re.Zero(v)
	re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues("g", ks, slotCreatedEventLabel)))

	m.metrics.insertConsumptionRecord(id, "g", defaultTypeLabel, time.Now().Add(-2*metricsCleanupTimeout))
	m.metrics.gaugeMetricsMap[metricsKey{id, "g", ""}].lastSlotActivity = time.Now().Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	flush()
	_, ok = gaugeValueChecked(re, slotMetric, ks, "g")
	re.False(ok)
	_, ok = gaugeValueChecked(re, loanMetric, ks, "g")
	re.False(ok)
	re.False(hasMetric(eventMetric, map[string]string{newResourceGroupNameLabel: "g", keyspaceNameLabel: ks, "event": slotCreatedEventLabel}))
}

func TestRecreatedGroupClearsSlotMetrics(t *testing.T) {
	re := require.New(t)
	const (
		id         = uint32(14350)
		ks         = "c2-recreated"
		group      = "g"
		slotMetric = "resource_manager_server_active_slot_count"
	)
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)
	krgm := m.getKeyspaceResourceGroupManager(id)
	krgm.getMutableResourceGroup(group).RequestRU(time.Now(), 10, 1000, 1, nil, nil)
	m.flushResourceGroupMetrics(t.Context(), krgm)
	v, ok := gaugeValueChecked(re, slotMetric, ks, group)
	re.True(ok)
	re.Equal(1.0, v)

	// Rapid delete and recreate before cleanup runs must zero the reused gauge.
	re.NoError(m.DeleteResourceGroup(id, group))
	addLifecycleTestGroup(re, m, id, group)
	m.flushResourceGroupMetrics(t.Context(), krgm)
	v, ok = gaugeValueChecked(re, slotMetric, ks, group)
	re.True(ok)
	re.Zero(v)
}

func TestRequestObservationEnvelope(t *testing.T) {
	const id, ks, group = uint32(100), "envelope", DefaultResourceGroupName
	for _, tc := range []struct {
		name   string
		values []float64
		report *rmpb.Consumption
		grants int
		obs    int
		sum    float64
	}{
		{"no-request", nil, nil, 0, 0, 0},
		{"first", []float64{8}, nil, 1, 1, 8},
		{"release", []float64{0}, nil, 1, 0, 0},
		{"denied-positive", []float64{10}, nil, 1, 1, 0},
		{"mixed-zero", []float64{2, 0, 3}, nil, 3, 2, 5},
		{"empty", nil, &rmpb.Consumption{}, 0, 0, 0},
		{"multiple", []float64{2, 3}, &rmpb.Consumption{RRU: 7}, 2, 2, 5},
		{"anomaly", []float64{-1}, &rmpb.Consumption{RRU: 4}, 0, 0, 0},
		{"background", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0, 0},
		{"raw", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0, 0},
		{"invalid", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			svc, _ := newCSETestService(t)
			m := svc.manager
			enableTokenAllocationMetricsForTest(re, m)
			t.Cleanup(m.metrics.resetAll)
			prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
			k := m.getOrCreateKeyspaceResourceGroupManager(id, true)
			rg := k.getMutableResourceGroup(group)
			if tc.name == "raw" {
				rg.Mode = rmpb.GroupMode_RawMode
			}
			if tc.name == "denied-positive" {
				rg.overrideFillRateAndBurstLimit(0, 0)
			}
			items := &rmpb.TokenBucketRequest_RequestRU{}
			for _, value := range tc.values {
				items.RequestRU = append(items.RequestRU, &rmpb.RequestUnitItem{Value: value})
			}
			// A future enum value must never duplicate the preceding grant.
			if len(tc.values) > 0 {
				items.RequestRU = append(items.RequestRU, &rmpb.RequestUnitItem{Type: 99})
			}
			req := &rmpb.TokenBucketRequest{
				KeyspaceId: keyspaceIDValue(id), ResourceGroupName: cseGroupName(id),
				IsBackground: tc.name == "background" || tc.name == "invalid", IsTiflash: tc.name == "invalid",
				ConsumptionSinceLastRequest: tc.report, Request: &rmpb.TokenBucketRequest_RuItems{RuItems: items},
			}
			stream := &singleTokenStream{ctx: t.Context(), request: &rmpb.TokenBucketsRequest{
				ClientUniqueId: 7, TargetRequestPeriodMs: 1000, Requests: []*rmpb.TokenBucketRequest{req},
			}}
			err := svc.AcquireTokenBuckets(stream)
			if tc.name == "invalid" {
				re.EqualError(err, "background and tiflash cannot be true at the same time")
				re.Empty(m.consumptionDispatcher)
				re.Nil(k.getGroupRUTracker(group))
				re.Empty(rg.RUSettings.RU.tokenSlots)
				return
			}
			re.NoError(err)
			if req.IsBackground || tc.name == "raw" {
				re.Empty(stream.response.Responses)
			} else {
				re.Len(stream.response.Responses, 1)
				re.Equal(req.ResourceGroupName, stream.response.Responses[0].ResourceGroupName)
				re.Len(stream.response.Responses[0].GrantedRUTokens, tc.grants)
			}
			re.Len(m.consumptionDispatcher, 1)
			item := <-m.consumptionDispatcher
			re.Equal(group, item.resourceGroupName)
			re.Equal(tc.obs > 0, item.hasRequest)
			if tc.obs < 2 {
				re.Nil(item.moreRequests)
			}
			re.Empty(m.metrics.requestMetricsMap)
			m.handleConsumption(t.Context(), item)
			if tc.obs > 0 {
				labels := map[string]string{keyspaceNameLabel: ks, newResourceGroupNameLabel: group}
				h := findHistogramMetric(re, "resource_manager_server_granted_tokens", labels)
				re.Equal(uint64(tc.obs), h.GetSampleCount())
				re.Equal(tc.sum, h.GetSampleSum())
				re.Equal(uint64(tc.obs), findHistogramMetric(re, "resource_manager_server_trickle_duration_ms", labels).GetSampleCount())
			} else {
				re.Empty(m.metrics.requestMetricsMap)
			}
			if tc.report == nil {
				re.Empty(m.metrics.counterMetricsMap)
				re.Empty(m.metrics.maxPerSecTrackerMap)
				re.Empty(m.metrics.ruTimeline.groups)
				re.Empty(m.ruCollector.Aggregate())
				re.Empty(m.metrics.consumptionRecordMap)
				if tc.obs == 0 {
					re.Empty(m.metricsKeyspaceNameByID)
					return
				}
				re.Contains(m.metrics.requestMetricsMap, trackerKey{id, group})
				m.metrics.cleanupStaleMetrics(time.Now().Add(2 * metricsCleanupTimeout))
				re.Empty(m.metrics.requestMetricsMap)
				re.Zero(countGroupSeriesChecked(re, ks, group))
				return
			}
			re.Len(m.metrics.counterMetricsMap, 1)
			re.Equal(tc.report.RRU, rg.RUConsumption.RRU)
			re.Equal(tc.report.RRU, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
			for _, cm := range m.metrics.counterMetricsMap {
				re.Equal(tc.report.RRU, promtestutil.ToFloat64(cm.RRUMetrics))
			}
		})
	}
}

func TestScrapeDoesNotBlockTokenRequestsOrInit(t *testing.T) {
	re := require.New(t)
	const id, ks = uint32(200), "scrape"
	svc, _ := newCSETestService(t)
	m := svc.manager
	enableTokenAllocationMetricsForTest(re, m)
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
	for _, group := range []string{"cached", "cold"} {
		addLifecycleTestGroup(re, m, id, group)
	}
	m.metrics.getRequestMetrics(id, ks, "cached")
	m.metrics.getRequestMetrics(id, ks, "another")
	release := holdScrape(re, grantedTokensHistogram)
	defer release()
	// The flusher cannot create or remove histogram children while Collect
	// holds the vector. Both kinds of token requests must still complete.
	for _, group := range []string{"cached", "cold"} {
		var response *rmpb.TokenBucketsResponse
		runWithinTimeout(re, group, func() error {
			var err error
			response, err = acquireOneToken(svc, id, group)
			return err
		})
		re.Len(response.GetResponses(), 1)
		re.Len(response.Responses[0].GrantedRUTokens, 1)
	}
	re.Len(m.consumptionDispatcher, 2)
	t.Cleanup(m.close)
	runWithinTimeout(re, "Init blocked by Collect", func() error { return m.Init(t.Context()) })
	release()
	// Queue entries follow the flusher that processes them, even across Init.
	testutil.Eventually(re, func() bool {
		return hasMetric("resource_manager_server_granted_tokens", map[string]string{
			newResourceGroupNameLabel: "cold", keyspaceNameLabel: ks,
		}) && grantSampleCount(re, ks, "cold") == 1
	})
	re.Equal(uint64(1), grantSampleCount(re, ks, "cached"))
	re.Equal(uint64(1), grantSampleCount(re, ks, "cold"))
}

func TestSharedCountersSurviveUntilLastRecord(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(302), "shared", "reports"
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
	m.handleConsumption(t.Context(), &consumptionItem{keyspaceID: id, resourceGroupName: group, isTiFlash: true,
		Consumption: &rmpb.Consumption{RRU: 1, KvReadRpcCount: 2, ReadCrossAzTrafficBytes: 3}})
	tpItem := &consumptionItem{keyspaceID: id, resourceGroupName: group,
		Consumption: &rmpb.Consumption{RRU: 4, KvReadRpcCount: 1}}
	tpItem.addRequest(requestMetricsObservation{grantedTokens: 5})
	m.handleConsumption(t.Context(), tpItem)

	// Expiring ap removes only ap counters; shared counters and tp remain live.
	m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, tiflashTypeLabel}] = time.Now().Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	re.Len(m.metrics.counterMetricsMap, 1)
	re.Equal(3.0, promtestutil.ToFloat64(requestCount.WithLabelValues(group, group, readTypeLabel, ks)))
	re.Equal(3.0, promtestutil.ToFloat64(crossAZTrafficCost.WithLabelValues(group, readTypeLabel, ks)))
	re.Equal(uint64(1), grantSampleCount(re, ks, group))

	// Expiring default/tp drops tp counters while keeping background, shared
	// counters, and a still-fresh request entry alive until lastObserved ages.
	m.handleConsumption(t.Context(), &consumptionItem{keyspaceID: id, resourceGroupName: group, isBackground: true,
		Consumption: &rmpb.Consumption{RRU: 2}})
	m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, defaultTypeLabel}] = time.Now().Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	re.Len(m.metrics.requestMetricsMap, 1)
	re.Equal(uint64(1), grantSampleCount(re, ks, group))
	re.Equal(3.0, promtestutil.ToFloat64(requestCount.WithLabelValues(group, group, readTypeLabel, ks)))
	re.Len(m.metrics.counterMetricsMap, 1)

	// Aging requestMetrics independently drops it without removing background counters.
	m.metrics.requestMetricsMap[trackerKey{id, group}].lastObserved = time.Now().Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	re.Empty(m.metrics.requestMetricsMap)
	re.False(hasMetric("resource_manager_server_granted_tokens", map[string]string{newResourceGroupNameLabel: group, keyspaceNameLabel: ks}))
	re.Equal(3.0, promtestutil.ToFloat64(requestCount.WithLabelValues(group, group, readTypeLabel, ks)))

	// Expiring the final record removes all remaining series for the group.
	m.metrics.cleanupStaleMetrics(time.Now().Add(2 * metricsCleanupTimeout))
	re.Zero(countGroupSeriesChecked(re, ks, group))
}

func TestMetricsKeyspaceTakeover(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const oldID, newID, ks, group = uint32(511), uint32(510), "reused-name", DefaultResourceGroupName
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	m.controllerConfig.RequestUnit.CPUMsCost = 1
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), ks)
	old := m.getOrCreateKeyspaceResourceGroupManager(oldID, true)
	old.setServiceLimitFromStorage(50)
	addLifecycleTestGroup(re, m, oldID, "retired-only")
	rg := old.getMutableResourceGroup(group)
	now := time.Now()
	rg.RUSettings.RU.tokenSlots[1] = &tokenSlot{lastReqTime: now, curTokenCapacity: -12}
	rg.RUSettings.RU.overrideFillRate = 25
	m.metrics.ruTimeline.since = now.Unix() - 3600
	report := func(id uint32, value float64) {
		item := timelineReport(1, now.Unix()-50, [][2]float64{{value, 0}})
		item.keyspaceID, item.resourceGroupName = id, group
		item.RRU, item.TotalCpuTimeMs, item.SqlLayerCpuTimeMs = value, value, value
		item.KvReadRpcCount, item.ReadCrossAzTrafficBytes = value, uint64(value)
		item.addRequest(requestMetricsObservation{grantedTokens: value})
		m.handleConsumption(ctx, item)
		m.metrics.ruTimeline.flush(now)
	}
	report(oldID, 7)
	for _, tp := range []string{tiflashTypeLabel, backgroundTypeLabel} {
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: oldID, resourceGroupName: group, isTiFlash: tp == tiflashTypeLabel, isBackground: tp == backgroundTypeLabel, Consumption: &rmpb.Consumption{RRU: 2}})
	}
	m.flushResourceGroupMetrics(ctx, old)
	re.Len(m.metrics.counterMetricsMap, 3)
	re.Equal(1, m.metrics.ruTimeline.sourceCount)
	re.Equal(7.0, promtestutil.ToFloat64(ruPeakPerSec.WithLabelValues(group, ks)))
	re.Equal(12.0, promtestutil.ToFloat64(tokenLoanGauge.WithLabelValues(group, ks)))
	re.Positive(countGroupSeriesChecked(re, ks, "retired-only"))
	re.Equal(50.0, promtestutil.ToFloat64(serviceLimit.WithLabelValues(ks)))
	for key := range m.metrics.consumptionRecordMap {
		m.metrics.consumptionRecordMap[key] = now.Add(-2 * metricsCleanupTimeout)
	}

	re.NoError(m.storage.RunInTxn(ctx, func(tx kv.Txn) error { return m.storage.RemoveKeyspace(tx, oldID, ks) }))
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), ks)
	live := m.getOrCreateKeyspaceResourceGroupManager(newID, true)
	// Rotate the owner before the successor binds even its first child.
	name, owned, err := m.resolveMetricsKeyspace(ctx, newID)
	re.NoError(err)
	re.Equal(ks, name)
	re.True(owned)
	re.Empty(keyspaceSeriesChecked(re, ks))
	re.Empty(m.metrics.consumptionRecordMap)
	re.Empty(m.metrics.counterMetricsMap)
	re.Empty(m.metrics.requestMetricsMap)
	re.Empty(m.metrics.gaugeMetricsMap)
	re.Empty(m.metrics.maxPerSecTrackerMap)
	re.Empty(m.metrics.serviceLimitMetricsMap)
	re.Empty(m.metrics.ruTimeline.groups)
	re.Zero(m.metrics.ruTimeline.sourceCount)

	live.setServiceLimitFromStorage(75)
	m.flushResourceGroupMetrics(ctx, live)
	report(newID, 3)
	// A delayed admin lookup and a straggling report cannot steal ownership.
	m.updateKeyspaceNameLookup(oldID, ks)
	reads := store.txns.Load()
	prev := rg.RUConsumption.RRU
	metered := m.ruCollector.keyspaceRUMetering[ks].oltpRU
	report(oldID, 21)
	m.flushResourceGroupMetrics(ctx, old)
	re.Equal(prev+21, rg.RUConsumption.RRU)
	re.Equal(metered+21, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
	m.cleanUpMetrics()
	re.Equal(reads, store.txns.Load())
	re.Len(m.metrics.counterMetricsMap, 1)
	re.Equal(1, m.metrics.ruTimeline.sourceCount)
	re.Equal(3.0, promtestutil.ToFloat64(ruPeakPerSec.WithLabelValues(group, ks)))
	re.Equal(3.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
	re.Equal(3.0, promtestutil.ToFloat64(sqlLayerRequestUnitCost.WithLabelValues(group, group, ks)))
	re.Equal(3.0, promtestutil.ToFloat64(requestCount.WithLabelValues(group, group, readTypeLabel, ks)))
	re.Equal(3.0, promtestutil.ToFloat64(crossAZTrafficCost.WithLabelValues(group, readTypeLabel, ks)))
	re.Equal(75.0, promtestutil.ToFloat64(serviceLimit.WithLabelValues(ks)))
	re.Equal(uint64(1), grantSampleCount(re, ks, group))
	re.Zero(countGroupSeriesChecked(re, ks, "retired-only"))
	_, present := gaugeValueChecked(re, "resource_manager_server_token_loan", ks, group)
	re.False(present)
	// Even if stale forward metadata lingered for an unseen retired ID, reverse
	// ownership confirmation prevents it from evicting the live successor.
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(513), ks)
	re.NoError(m.storage.RunInTxn(ctx, func(tx kv.Txn) error {
		return m.storage.SaveKeyspaceID(tx, newID, ks)
	}))
	name, owned, err = m.resolveMetricsKeyspace(ctx, 513)
	re.NoError(err)
	re.Equal(ks, name)
	re.False(owned)
	re.Equal(newID, m.metricsKeyspaceOwnerByName[ks])
	re.Equal(3.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
	// Term reset clears series, but retains knowledge of displaced IDs.
	reads = store.txns.Load()
	m.metrics.resetAll()
	m.flushResourceGroupMetrics(ctx, old)
	re.Equal(reads, store.txns.Load())
	re.Empty(keyspaceSeriesChecked(re, ks))
	// An unseen retired ID, prewarmed by an admin lookup, must pass storage validation.
	m.updateKeyspaceNameLookup(512, ks)
	_, owned, err = m.resolveMetricsKeyspace(ctx, 512)
	re.Error(err)
	re.False(owned)
	re.Equal(newID, m.metricsKeyspaceOwnerByName[ks])

	// A transient storage error during collision validation leaves the successor
	// uncached so it takes over cleanly once storage recovers.
	const nextID = uint32(509)
	re.NoError(m.storage.RunInTxn(ctx, func(tx kv.Txn) error { return m.storage.RemoveKeyspace(tx, newID, ks) }))
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(nextID), ks)
	store.afterRead = func() { store.readErr = context.DeadlineExceeded }
	_, owned, err = m.resolveMetricsKeyspace(ctx, nextID)
	re.ErrorIs(err, context.DeadlineExceeded)
	re.False(owned)
	re.NotContains(m.metricsKeyspaceNameByID, nextID)
	re.Equal(newID, m.metricsKeyspaceOwnerByName[ks])
	store.readErr = nil
	name, owned, err = m.resolveMetricsKeyspace(ctx, nextID)
	re.NoError(err)
	re.Equal(ks, name)
	re.True(owned)
	re.Equal(nextID, m.metricsKeyspaceOwnerByName[ks])
}

func TestColdLookupKeepsAllPushedRU(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const id, ks, group = uint32(620), "push-cold", "push-reports"
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id+1), "other")
	// Force a second lookup between reading the metadata and publishing it.
	store.afterRead = func() {
		var other *rmpb.KeyspaceIDValue
		runWithinTimeout(re, "admin lookup", func() error {
			var err error
			other, err = m.GetKeyspaceIDByName(ctx, "other")
			return err
		})
		re.Equal(id+1, other.GetValue())
	}
	before := store.txns.Load()
	for _, ru := range []float64{7, 3} {
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: ru}})
	}
	re.Equal(before+2, store.txns.Load())
	re.Equal(10.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
	m.handleConsumption(ctx, &consumptionItem{keyspaceID: constant.NullKeyspaceID, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 5}})
	reg := prometheus.NewRegistry()
	reg.MustRegister(readRequestUnitCost, writeRequestUnitCost, sqlLayerRequestUnitCost)
	families, err := reg.Gather()
	re.NoError(err)
	got := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "resource_manager_resource_unit_read_request_unit_sum" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := make(map[string]string)
			for _, l := range metric.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels[newResourceGroupNameLabel] == group {
				got[labels[keyspaceNameLabel]] = metric.GetCounter().GetValue()
			}
		}
	}
	re.Equal(map[string]float64{ks: 10, "": 5}, got)
}

func TestTokenAllocationMetricsDisabledByDefault(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const id, ks, group = uint32(701), "default-off-ks", "g"
	svc, _ := newCSETestService(t)
	m := svc.manager
	store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)
	krgm := m.getKeyspaceResourceGroupManager(id)
	rg := krgm.getMutableResourceGroup(group)
	rg.overrideFillRateAndBurstLimit(0, 0)

	// Positive request with nil consumption: allocation still works, zero storage
	// lookup in flusher, and none of the six families are emitted.
	beforeTxns := store.txns.Load()
	resp, err := acquireOneToken(svc, id, group)
	re.NoError(err)
	re.Len(resp.GetResponses(), 1)
	re.Len(resp.Responses[0].GrantedRUTokens, 1)
	item := <-m.consumptionDispatcher
	m.handleConsumption(ctx, item)
	re.Equal(beforeTxns, store.txns.Load())
	re.Empty(m.metrics.requestMetricsMap)
	re.Empty(m.metrics.consumptionRecordMap)

	// Mixed item with real consumption still records baseline RU and metering,
	// and periodic flush records baseline gauges without slot series.
	mixed := &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 9}}
	mixed.addRequest(requestMetricsObservation{grantedTokens: 10, serviceLimited: true, groupTrickled: true})
	m.handleConsumption(ctx, mixed)
	m.flushResourceGroupMetrics(ctx, krgm)
	re.Equal(9.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
	re.Equal(9.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
	series := keyspaceSeriesChecked(re, ks)
	for _, suffix := range []string{
		"server_granted_tokens", "server_trickle_duration_ms", "server_request_cause_total",
		"server_active_slot_count", "server_token_loan", "server_slot_events_total",
	} {
		re.Zero(series[suffix], "family %s should stay absent while disabled", suffix)
	}
	re.Positive(series["server_group_config"])
}

func TestTokenAllocationMetricsHotToggle(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const (
		id, unresolvedID = uint32(702), uint32(703)
		ks, unresolvedKS = "hot-toggle-ks", "hot-toggle-unresolved-ks"
		group            = "g"
	)
	m := prepareManager()
	t.Cleanup(m.close)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	re.NoError(m.Init(ctx))
	addLifecycleTestGroup(re, m, id, group)
	addLifecycleTestGroup(re, m, unresolvedID, group)
	re.NoError(m.SetKeyspaceServiceLimit(id, 80))

	// Accumulate slot create/delete events while disabled, including for a
	// keyspace whose name is not yet resolvable.
	rg, err := m.GetMutableResourceGroup(id, group)
	re.NoError(err)
	unresolvedRG, err := m.GetMutableResourceGroup(unresolvedID, group)
	re.NoError(err)
	now := time.Now()
	for range 3 {
		rg.RequestRU(now, 10, 1000, 1, nil, nil)
		rg.RequestRU(now, 0, 1000, 1, nil, nil)
		unresolvedRG.RequestRU(now, 10, 1000, 1, nil, nil)
		unresolvedRG.RequestRU(now, 0, 1000, 1, nil, nil)
	}
	// Baseline consumption works while disabled.
	m.consumptionDispatcher <- &consumptionItem{
		keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 4},
	}
	testutil.Eventually(re, func() bool {
		return promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)) == 4 &&
			promtestutil.ToFloat64(serviceLimit.WithLabelValues(ks)) == 80
	})
	for _, suffix := range []string{
		"server_granted_tokens", "server_trickle_duration_ms", "server_request_cause_total",
		"server_active_slot_count", "server_token_loan", "server_slot_events_total",
	} {
		re.Zero(keyspaceSeriesChecked(re, ks)[suffix])
	}

	// Enable at runtime: off-period events must not replay, including once the
	// unresolved keyspace becomes resolvable.
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	testutil.Eventually(re, func() bool {
		checkNow := time.Now()
		return !rg.GetSlotMetrics(checkNow).Active && !unresolvedRG.GetSlotMetrics(checkNow).Active
	})
	// Resolve the second keyspace and emit a fresh event on the first; neither
	// keyspace may replay disabled-period events.
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(unresolvedID), unresolvedKS)
	rg.RequestRU(time.Now(), 10, 1000, 2, nil, nil)
	reqItem := &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 2}}
	reqItem.addRequest(requestMetricsObservation{grantedTokens: 10, serviceLimited: true})
	m.consumptionDispatcher <- reqItem
	testutil.Eventually(re, func() bool {
		return hasMetric("resource_manager_server_granted_tokens", map[string]string{newResourceGroupNameLabel: group, keyspaceNameLabel: ks}) &&
			hasMetric("resource_manager_server_active_slot_count", map[string]string{newResourceGroupNameLabel: group, keyspaceNameLabel: ks}) &&
			hasMetric("resource_manager_server_slot_events_total", map[string]string{
				newResourceGroupNameLabel: group, keyspaceNameLabel: ks, slotEventLabel: slotCreatedEventLabel,
			}) &&
			promtestutil.ToFloat64(slotEventsCounter.WithLabelValues(group, ks, slotCreatedEventLabel)) == 1 &&
			hasMetric("resource_manager_server_request_cause_total", map[string]string{
				newResourceGroupNameLabel: group, keyspaceNameLabel: ks,
				kindLabel: throttleKindLabel, "cause": serviceLimitCauseLabel,
			}) &&
			hasMetric("resource_manager_server_group_config", map[string]string{
				newResourceGroupNameLabel: group, typeLabel: priorityLabel, keyspaceNameLabel: unresolvedKS,
			})
	})
	re.Zero(keyspaceSeriesChecked(re, unresolvedKS)["server_slot_events_total"])
	re.Zero(keyspaceSeriesChecked(re, unresolvedKS)["server_active_slot_count"])

	// Disable at runtime and send new observations: all six families are purged
	// and remain absent while baseline metrics and metering stay intact.
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "false"))
	for range 20 {
		extra := &consumptionItem{keyspaceID: id, resourceGroupName: group}
		extra.addRequest(requestMetricsObservation{grantedTokens: 5, groupLimited: true})
		m.consumptionDispatcher <- extra
	}
	testutil.Eventually(re, func() bool {
		series := keyspaceSeriesChecked(re, ks)
		return series["server_granted_tokens"] == 0 &&
			series["server_trickle_duration_ms"] == 0 &&
			series["server_request_cause_total"] == 0 &&
			series["server_active_slot_count"] == 0 &&
			series["server_token_loan"] == 0 &&
			series["server_slot_events_total"] == 0
	})
	re.Equal(6.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
	re.Equal(80.0, promtestutil.ToFloat64(serviceLimit.WithLabelValues(ks)))
	re.Positive(keyspaceSeriesChecked(re, ks)["server_group_config"])
}

func TestRequestAndSlotMetricsExpireUnderEmptyTPReports(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const id, ks, group = uint32(704), "empty-tp-expiry-ks", "g"
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)
	krgm := m.getKeyspaceResourceGroupManager(id)
	rg := krgm.getMutableResourceGroup(group)

	now := time.Now()
	rg.RequestRU(now, 10, 1000, 1, nil, nil)
	rg.RequestRU(now, 0, 1000, 1, nil, nil)
	item := &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 1}}
	item.addRequest(requestMetricsObservation{grantedTokens: 10})
	m.handleConsumption(ctx, item)
	m.flushResourceGroupMetrics(ctx, krgm)
	re.Equal(uint64(1), grantSampleCount(re, ks, group))
	_, ok := gaugeValueChecked(re, "resource_manager_server_active_slot_count", ks, group)
	re.True(ok)

	// Simulate 21m passing with continuing empty TP consumption reports:
	// baseline TP stays live, while both request and slot series expire.
	m.handleConsumption(ctx, &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{}})
	m.metrics.requestMetricsMap[trackerKey{id, group}].lastObserved = now.Add(-2 * metricsCleanupTimeout)
	m.metrics.gaugeMetricsMap[metricsKey{id, group, ""}].lastSlotActivity = now.Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	m.flushResourceGroupMetrics(ctx, krgm)

	re.Empty(m.metrics.requestMetricsMap)
	re.False(hasMetric("resource_manager_server_granted_tokens", map[string]string{newResourceGroupNameLabel: group, keyspaceNameLabel: ks}))
	_, ok = gaugeValueChecked(re, "resource_manager_server_active_slot_count", ks, group)
	re.False(ok)
	re.Equal(1.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
}

func TestDeletedRequestOnlyGroupCleanedUp(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const id, ks, group = uint32(705), "deleted-req-only-ks", "g"
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)

	item := &consumptionItem{keyspaceID: id, resourceGroupName: group}
	item.addRequest(requestMetricsObservation{grantedTokens: 10, groupLimited: true})
	m.handleConsumption(ctx, item)
	re.Contains(m.metrics.requestMetricsMap, trackerKey{id, group})
	re.Empty(m.metrics.consumptionRecordMap)

	re.NoError(m.DeleteResourceGroup(id, group))
	m.cleanUpMetrics()
	re.Empty(m.metrics.requestMetricsMap)
	re.Zero(countGroupSeriesChecked(re, ks, group))
}

func TestRequestMetricsOutliveLastConsumptionRecord(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(706), "req-outlives-record-ks", "g"
	m := prepareManager()
	enableTokenAllocationMetricsForTest(re, m)
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)
	item := &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 1}}
	item.addRequest(requestMetricsObservation{grantedTokens: 10})
	m.handleConsumption(t.Context(), item)
	m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, defaultTypeLabel}] = time.Now().Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	re.Empty(m.metrics.consumptionRecordMap)
	re.Equal(uint64(1), grantSampleCount(re, ks, group))
	// Boundary: kept before metricsCleanupTimeout, dropped after it.
	now := time.Now()
	m.metrics.requestMetricsMap[trackerKey{id, group}].lastObserved = now
	m.metrics.cleanupStaleMetrics(now.Add(metricsCleanupTimeout - time.Minute))
	re.Len(m.metrics.requestMetricsMap, 1)
	m.metrics.cleanupStaleMetrics(now.Add(metricsCleanupTimeout + time.Minute))
	re.Empty(m.metrics.requestMetricsMap)
}

func TestFreshSlotMetricsSurviveOldConsumptionExpiry(t *testing.T) {
	for _, ephemeral := range []bool{false, true} {
		name := "live-slot"
		if ephemeral {
			name = "ephemeral-release"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			id := uint32(707)
			if ephemeral {
				id = 708
			}
			ks := "fresh-slot-expiry-" + name
			const group = "g"
			m := prepareManager()
			enableTokenAllocationMetricsForTest(re, m)
			t.Cleanup(m.metrics.resetAll)
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
			addLifecycleTestGroup(re, m, id, group)
			krgm := m.getKeyspaceResourceGroupManager(id)
			rg := krgm.getMutableResourceGroup(group)

			// Record an old consumption report, then trigger a fresh slot event
			// with no consumption payload.
			m.handleConsumption(ctx, &consumptionItem{
				keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 1},
			})
			m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, defaultTypeLabel}] = time.Now().Add(-2 * metricsCleanupTimeout)
			now := time.Now()
			rg.RequestRU(now, 10, 1000, 1, nil, nil)
			if ephemeral {
				rg.RequestRU(now, 0, 1000, 1, nil, nil)
			}
			m.flushResourceGroupMetrics(ctx, krgm)
			re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues(group, ks, slotCreatedEventLabel)))

			// Expiring the old consumption record must keep the fresh slot counters.
			m.cleanUpMetrics()
			m.flushResourceGroupMetrics(ctx, krgm)
			re.Empty(m.metrics.consumptionRecordMap)
			re.True(hasMetric("resource_manager_server_slot_events_total", map[string]string{
				newResourceGroupNameLabel: group, keyspaceNameLabel: ks, slotEventLabel: slotCreatedEventLabel,
			}))
			re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues(group, ks, slotCreatedEventLabel)))
		})
	}
}

func TestCanceledFlusherDoesNotDrainSuccessorSlotEvents(t *testing.T) {
	re := require.New(t)
	const (
		id    = uint32(709)
		ks    = "canceled-drain-ks"
		group = "g"
	)
	enteredEnableLog := make(chan struct{})
	releaseOldFlusher := make(chan struct{})
	var pauseOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseOldFlusher) }) }
	defer release()
	logger := log.L().WithOptions(zap.Hooks(func(e zapcore.Entry) error {
		if e.Message == "token allocation metrics updated" {
			pauseOnce.Do(func() {
				close(enteredEnableLog)
				<-releaseOldFlusher
			})
		}
		return nil
	}))
	t.Cleanup(log.ReplaceGlobals(logger, nil))

	m := prepareManager()
	t.Cleanup(m.close)
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)

	// Hold flushMu through disabled Init A, then toggle enabled so flusher A
	// pauses right before draining.
	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	func() {
		m.flushMu.Lock()
		defer m.flushMu.Unlock()
		re.NoError(m.Init(ctxA))
		re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	}()

	select {
	case <-enteredEnableLog:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for flusher A to enter enable sync")
	}

	// Term B cancels A, initializes enabled, adds a group, and creates a slot.
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	re.NoError(m.Init(ctxB))
	addLifecycleTestGroup(re, m, id, group)
	rg, err := m.GetMutableResourceGroup(id, group)
	re.NoError(err)
	rg.RequestRU(time.Now(), 10, 1000, 1, nil, nil)

	// Resume canceled flusher A; it must exit without draining B's slot event.
	release()

	testutil.Eventually(re, func() bool {
		return hasMetric("resource_manager_server_active_slot_count", map[string]string{newResourceGroupNameLabel: group, keyspaceNameLabel: ks})
	})
	// Follow with a consumption report on the same flusher goroutine so the
	// preceding flushResourceGroupMetrics (including DrainSlotEvents) is done.
	m.consumptionDispatcher <- &consumptionItem{
		keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 3},
	}
	testutil.Eventually(re, func() bool {
		return promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)) == 3
	})
	re.Equal(1.0, promtestutil.ToFloat64(activeSlotCountGauge.WithLabelValues(group, ks)))
	re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues(group, ks, slotCreatedEventLabel)))
}

func TestHandleConsumptionKeepsMeteringWhenMetricsValidationFails(t *testing.T) {
	t.Run("cached-lookup-survives-storage-error", func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			re := require.New(t)
			ctx := t.Context()
			id := uint32(710)
			ks := "cached-metering-ks-off"
			if enabled {
				id = 715
				ks = "cached-metering-ks-on"
			}
			const group = "g"
			m := prepareManager()
			m.controllerConfig.RequestUnit.CPUMsCost = defaultCPUMsCost
			if enabled {
				enableTokenAllocationMetricsForTest(re, m)
			}
			t.Cleanup(m.metrics.resetAll)
			store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
			m.storage = store
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
			addLifecycleTestGroup(re, m, id, group)
			rg := m.getKeyspaceResourceGroupManager(id).getMutableResourceGroup(group)

			// Admin GetKeyspaceIDByName populates the shared cache before storage fails.
			gotID, err := m.GetKeyspaceIDByName(ctx, ks)
			re.NoError(err)
			re.Equal(id, gotID.GetValue())

			store.readErr = context.DeadlineExceeded
			item := &consumptionItem{
				keyspaceID: id, resourceGroupName: group,
				Consumption: &rmpb.Consumption{RRU: 11, WRU: 5, TotalCpuTimeMs: 6, SqlLayerCpuTimeMs: 3},
			}
			item.addRequest(requestMetricsObservation{grantedTokens: 5})
			m.handleConsumption(ctx, item)

			// Metering and group accounting use the cached name immediately, while
			// Prometheus buffers the delta until a fresh metadata read confirms ownership.
			re.Equal(11.0, rg.RUConsumption.RRU)
			re.Equal(16.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
			re.Empty(m.metrics.counterMetricsMap)
			re.Empty(m.metrics.requestMetricsMap)
			re.NotContains(m.metricsKeyspaceNameByID, id)
			re.Equal(1, m.metrics.pendingCount)

			// Changing CPUMsCost before recovery must not alter the already-buffered SQL RU.
			m.controllerConfig.RequestUnit.CPUMsCost = 99
			// Once storage recovers, the buffered delta replays into Prometheus counters
			// without double-counting metering or group stats.
			store.readErr = nil
			m.handleConsumption(ctx, &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 4}})
			re.Equal(15.0, rg.RUConsumption.RRU)
			re.Equal(20.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
			re.Zero(m.metrics.pendingCount)
			re.Equal(15.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
			re.Equal(5.0, promtestutil.ToFloat64(writeRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
			re.InDelta(1.0, promtestutil.ToFloat64(sqlLayerRequestUnitCost.WithLabelValues(group, group, ks)), 1e-9)
			re.InDelta(3.0, promtestutil.ToFloat64(kvCPUCost.WithLabelValues(group, group, defaultTypeLabel, ks)), 1e-9)
		}
	})

	t.Run("tick-recovery-replays-pending-without-second-report", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		const id, ks, group = uint32(716), "tick-pending-ks", "g"
		m := prepareManager()
		t.Cleanup(m.metrics.resetAll)
		store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
		m.storage = store
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
		addLifecycleTestGroup(re, m, id, group)
		rg := m.getKeyspaceResourceGroupManager(id).getMutableResourceGroup(group)

		gotID, err := m.GetKeyspaceIDByName(ctx, ks)
		re.NoError(err)
		re.Equal(id, gotID.GetValue())

		store.readErr = context.DeadlineExceeded
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 7}})
		re.Equal(1, m.metrics.pendingCount)
		re.Empty(m.metrics.counterMetricsMap)

		// Storage recovers with no second consumption report: the next periodic flush
		// confirms ownership and replays the buffered delta into Prometheus/RU-push collectors.
		store.readErr = nil
		m.flushResourceGroupMetrics(ctx, m.getKeyspaceResourceGroupManager(id))
		re.Zero(m.metrics.pendingCount)
		re.Equal(7.0, rg.RUConsumption.RRU)
		re.Equal(7.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
		re.Equal(7.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
		// Replaying populates both maxPerSecTracker and consumptionRecordMap so the
		// series can still expire after metricsCleanupTimeout with no further reports.
		re.Equal(7.0, m.metrics.maxPerSecTrackerMap[trackerKey{id, group}].rruSum)
		re.Contains(m.metrics.consumptionRecordMap, consumptionRecordKey{id, group, defaultTypeLabel})
		m.metrics.cleanupStaleMetrics(time.Now().Add(metricsCleanupTimeout + time.Minute))
		re.Empty(m.metrics.counterMetricsMap)
	})

	t.Run("collision-check-error-keeps-metering", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		const oldID, newID, ks, group = uint32(711), uint32(712), "collision-metering-ks", "g"
		m := prepareManager()
		enableTokenAllocationMetricsForTest(re, m)
		t.Cleanup(m.metrics.resetAll)
		store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
		m.storage = store
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), ks)
		addLifecycleTestGroup(re, m, oldID, group)
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: oldID, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 2}})
		re.Equal(oldID, m.metricsKeyspaceOwnerByName[ks])

		// Recreate the keyspace under newID; let LoadKeyspaceMeta succeed and
		// fail the reverse LoadKeyspaceID collision check.
		re.NoError(m.storage.RunInTxn(ctx, func(tx kv.Txn) error { return m.storage.RemoveKeyspace(tx, oldID, ks) }))
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), ks)
		addLifecycleTestGroup(re, m, newID, group)
		newRG := m.getKeyspaceResourceGroupManager(newID).getMutableResourceGroup(group)
		store.afterRead = func() { store.readErr = context.DeadlineExceeded }

		m.handleConsumption(ctx, &consumptionItem{keyspaceID: newID, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 9}})
		re.Equal(9.0, newRG.RUConsumption.RRU)
		re.Equal(11.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
		re.Equal(oldID, m.metricsKeyspaceOwnerByName[ks])
		re.NotContains(m.metricsKeyspaceNameByID, newID)
		re.Equal(1, m.metrics.pendingCount)

		// Recovery completes takeover on the next report and replays the buffered
		// 9 RRU for the confirmed new owner without carrying over oldID's 2 RRU.
		store.readErr = nil
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: newID, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 3}})
		re.Equal(12.0, newRG.RUConsumption.RRU)
		re.Equal(14.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)
		re.Equal(newID, m.metricsKeyspaceOwnerByName[ks])
		re.Zero(m.metrics.pendingCount)
		re.Equal(12.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
	})

	t.Run("displaced-retired-id-drops-pending-without-polluting-live-owner", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		const oldID, newID, ks, group = uint32(717), uint32(718), "retired-pending-ks", "g"
		m := prepareManager()
		t.Cleanup(m.metrics.resetAll)
		store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
		m.storage = store
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), ks)
		addLifecycleTestGroup(re, m, newID, group)
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: newID, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 2}})
		re.Equal(newID, m.metricsKeyspaceOwnerByName[ks])

		// Simulate an unseen retired ID whose metadata still maps to ks while the
		// reverse collision check transiently fails.
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), ks)
		re.NoError(m.storage.RunInTxn(ctx, func(tx kv.Txn) error { return m.storage.SaveKeyspaceID(tx, newID, ks) }))
		store.afterRead = func() { store.readErr = context.DeadlineExceeded }
		m.handleConsumption(ctx, &consumptionItem{keyspaceID: oldID, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 50}})
		re.Equal(1, m.metrics.pendingCount)

		// Once storage recovers, flushPendingMetrics confirms oldID is displaced and
		// discards its pending delta without touching newID's counter.
		store.readErr = nil
		m.flushPendingMetrics(ctx, nil)
		re.Zero(m.metrics.pendingCount)
		re.Equal(newID, m.metricsKeyspaceOwnerByName[ks])
		re.Equal(2.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(group, group, defaultTypeLabel, ks)))
	})

	t.Run("stale-pending-delta-expires-on-cleanup", func(t *testing.T) {
		re := require.New(t)
		m := prepareManager()
		t.Cleanup(m.metrics.resetAll)
		old := time.Now().Add(-metricsCleanupTimeout - time.Minute)
		m.metrics.bufferPendingConsumption(&consumptionItem{
			keyspaceID: 719, resourceGroupName: "g", Consumption: &rmpb.Consumption{RRU: 6},
		}, m.GetControllerConfig(), old)
		re.Equal(1, m.metrics.pendingCount)
		m.metrics.cleanupStaleMetrics(time.Now())
		re.Zero(m.metrics.pendingCount)
		re.Empty(m.metrics.pendingConsumption)
	})

	t.Run("empty-reports-do-not-occupy-cap-and-deleted-keyspace-drops-pending", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		m := prepareManager()
		t.Cleanup(m.metrics.resetAll)
		store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
		m.storage = store
		now := time.Now()

		// All-zero reports must not consume pending capacity.
		for i := range maxPendingConsumptionEntries + 10 {
			m.metrics.bufferPendingConsumption(&consumptionItem{
				keyspaceID: uint32(10000 + i), resourceGroupName: "g", Consumption: &rmpb.Consumption{},
			}, m.GetControllerConfig(), now)
		}
		re.Zero(m.metrics.pendingCount)

		// Non-zero reports fill up to maxPendingConsumptionEntries; overflow keys are dropped.
		for i := range maxPendingConsumptionEntries + 5 {
			m.metrics.bufferPendingConsumption(&consumptionItem{
				keyspaceID: uint32(20000 + i), resourceGroupName: "g", Consumption: &rmpb.Consumption{RRU: 1},
			}, m.GetControllerConfig(), now)
		}
		re.Equal(maxPendingConsumptionEntries, m.metrics.pendingCount)

		// A permanently deleted keyspace (missing metadata) drops its pending entry immediately.
		m.metrics.resetAll()
		const deletedID = uint32(725)
		m.metrics.bufferPendingConsumption(&consumptionItem{
			keyspaceID: deletedID, resourceGroupName: "g", Consumption: &rmpb.Consumption{RRU: 8},
		}, m.GetControllerConfig(), now)
		re.Equal(1, m.metrics.pendingCount)
		m.flushPendingMetrics(ctx, nil)
		re.Zero(m.metrics.pendingCount)
	})
}

type handoverRaceStorage struct {
	storage.Storage
	armed          atomic.Bool
	entered        atomic.Bool
	enteredResolve chan struct{}
	releaseResolve chan struct{}
	onceEnter      sync.Once
	onceRelease    sync.Once
}

func (s *handoverRaceStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	if s.armed.CompareAndSwap(true, false) {
		s.entered.Store(true)
		s.onceEnter.Do(func() { close(s.enteredResolve) })
		<-s.releaseResolve
		return context.Canceled
	}
	return s.Storage.RunInTxn(ctx, f)
}

func (s *handoverRaceStorage) LoadControllerConfig() (string, error) {
	v, err := s.Storage.LoadControllerConfig()
	if s.entered.Load() {
		s.onceRelease.Do(func() { close(s.releaseResolve) })
	}
	return v, err
}

func TestInitConcurrentWithCanceledFlusherPendingBuffer(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(726), "handover-race-ks", "g"
	svc, _ := newCSETestService(t)
	m := svc.manager
	store := &handoverRaceStorage{
		Storage:        storage.NewStorageWithMemoryBackend(),
		enteredResolve: make(chan struct{}),
		releaseResolve: make(chan struct{}),
	}
	t.Cleanup(func() {
		store.onceRelease.Do(func() { close(store.releaseResolve) })
		m.close()
		m.metrics.resetAll()
	})
	m.storage = store
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)
	re.NoError(m.SetKeyspaceRUVersion(id, RUVersionV2))
	gotID, err := m.GetKeyspaceIDByName(t.Context(), ks)
	re.NoError(err)
	re.Equal(id, gotID.GetValue())

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	re.NoError(m.Init(ctxA))

	// Pause term A's flusher inside its first ownership check so Init B's
	// initControllerConfig decodes controllerConfig concurrently with term A
	// handling the canceled read.
	store.armed.Store(true)
	stream := &singleTokenStream{
		ctx: t.Context(),
		request: &rmpb.TokenBucketsRequest{
			ClientUniqueId:        1,
			TargetRequestPeriodMs: 1000,
			Requests: []*rmpb.TokenBucketRequest{{
				KeyspaceId:                  keyspaceIDValue(id),
				ResourceGroupName:           group,
				ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 7},
				Request: &rmpb.TokenBucketRequest_RuItems{
					RuItems: &rmpb.TokenBucketRequest_RequestRU{
						RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 10}},
					},
				},
			}},
		},
	}
	re.NoError(svc.AcquireTokenBuckets(stream))
	select {
	case <-store.enteredResolve:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for flusher A to enter ownership check")
	}

	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	re.NoError(m.Init(ctxB))
}

func TestDeletedRecreatedGroupDoesNotReceivePriorGenerationConsumption(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const id, ks, group = uint32(720), "recreate-gen-ks", "g"
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	addLifecycleTestGroup(re, m, id, group)
	oldRG := m.getKeyspaceResourceGroupManager(id).getMutableResourceGroup(group)

	// In-place settings modification keeps the same generation and credits consumption.
	inPlaceItem := &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 5}}
	inPlaceItem.bindTargetGroup(oldRG)
	re.NoError(m.ModifyResourceGroup(&rmpb.ResourceGroup{
		Name:       group,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue(id),
		Priority:   10,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 150, BurstLimit: 300}},
		},
	}))
	m.handleConsumption(ctx, inPlaceItem)
	re.Equal(5.0, oldRG.RUConsumption.RRU)

	// Bind a request to oldRG, then delete and recreate the same group name before
	// handleConsumption runs. The new generation must not inherit oldRG's delta.
	staleItem := &consumptionItem{keyspaceID: id, resourceGroupName: group, Consumption: &rmpb.Consumption{RRU: 7}}
	staleItem.bindTargetGroup(oldRG)
	re.NoError(m.DeleteResourceGroup(id, group))
	addLifecycleTestGroup(re, m, id, group)
	newRG := m.getKeyspaceResourceGroupManager(id).getMutableResourceGroup(group)
	re.NotSame(oldRG, newRG)

	m.handleConsumption(ctx, staleItem)
	re.Zero(newRG.RUConsumption.RRU)
	re.Equal(12.0, m.ruCollector.keyspaceRUMetering[ks].oltpRU)

	// Different pointer with the same non-zero create revision still matches.
	sameRevA := &ResourceGroup{Name: group, settingsCreateRevision: 42}
	sameRevB := &ResourceGroup{Name: group, settingsCreateRevision: 42}
	diffRev := &ResourceGroup{Name: group, settingsCreateRevision: 43}
	revItem := &consumptionItem{}
	revItem.bindTargetGroup(sameRevA)
	re.True(revItem.matchesGroupGeneration(sameRevB))
	re.False(revItem.matchesGroupGeneration(diffRev))
}

func TestDisabledAllocationMetricsSkipsCauseAttribution(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const id, ks, group = uint32(721), "skip-attr-ks", "g"
	svc, _ := newCSETestService(t)
	m := svc.manager
	t.Cleanup(m.metrics.resetAll)
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(id), ks)
	re.NoError(m.AddResourceGroup(&rmpb.ResourceGroup{
		Name:       group,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue(id),
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 5000, BurstLimit: 15000}},
		},
	}))
	krgm := m.getKeyspaceResourceGroupManager(id)
	rg := krgm.getMutableResourceGroup(group)
	now := time.Now()
	rg.RUSettings.RU.Initialized, rg.RUSettings.RU.LastUpdate, rg.RUSettings.RU.Tokens = true, &now, 0
	for c := uint64(1); c <= 20; c++ {
		rg.RUSettings.RU.tokenSlots[c] = newTokenSlot(c, now)
	}
	rg.overrideFillRateAndBurstLimit(2500, 2500)

	// Direct allocation parity: disabling cause tracking must return the exact
	// same grant and trickle without populating cause flags or cloning slots.
	rgCopy := rg.Clone(false)
	rgCopy.RUSettings.RU.overrideFillRate = 2500
	rgCopy.RUSettings.RU.overrideBurstLimit = 2500
	resTracked, obsTracked := rg.requestRUWithAttribution(now, 50000, 1000, 1, nil, nil, true)
	resUntracked, obsUntracked := rgCopy.requestRUWithAttribution(now, 50000, 1000, 1, nil, nil, false)
	re.Equal(resTracked.GetGrantedTokens().GetTokens(), resUntracked.GetGrantedTokens().GetTokens())
	re.Equal(resTracked.GetTrickleTimeMs(), resUntracked.GetTrickleTimeMs())
	re.True(obsTracked.serviceLimited)
	re.False(obsUntracked.serviceLimited)
	re.False(obsUntracked.groupLimited)
	re.False(obsUntracked.serviceTrickled)
	re.False(obsUntracked.groupTrickled)

	// RPC path with toggle OFF and debug OFF attaches no request observation.
	core, entries := observer.New(zap.InfoLevel)
	infoLogger, infoProps, err := log.InitLogger(&log.Config{Level: "info"}, zap.WrapCore(func(zapcore.Core) zapcore.Core { return core }))
	re.NoError(err)
	restoreInfo := log.ReplaceGlobals(infoLogger, infoProps)
	defer restoreInfo()

	makeStream := func() *singleTokenStream {
		return &singleTokenStream{
			ctx: ctx,
			request: &rmpb.TokenBucketsRequest{
				ClientUniqueId:        1,
				TargetRequestPeriodMs: 1000,
				Requests: []*rmpb.TokenBucketRequest{{
					KeyspaceId:        keyspaceIDValue(id),
					ResourceGroupName: group,
					Request: &rmpb.TokenBucketRequest_RuItems{
						RuItems: &rmpb.TokenBucketRequest_RequestRU{
							RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 50000}},
						},
					},
				}},
			},
		}
	}
	re.NoError(svc.AcquireTokenBuckets(makeStream()))
	item := <-m.consumptionDispatcher
	re.False(item.hasRequest)
	re.Empty(entries.FilterMessage("resource group token request is limited").All())

	// Toggle OFF with debug ON still logs exact cause without attaching Prometheus observations.
	debugCore, debugEntries := observer.New(zap.DebugLevel)
	debugLogger, debugProps, err := log.InitLogger(&log.Config{Level: "debug"}, zap.WrapCore(func(zapcore.Core) zapcore.Core { return debugCore }))
	re.NoError(err)
	restoreDebug := log.ReplaceGlobals(debugLogger, debugProps)
	defer restoreDebug()

	re.NoError(svc.AcquireTokenBuckets(makeStream()))
	item = <-m.consumptionDispatcher
	re.False(item.hasRequest)
	limitedLogs := debugEntries.FilterMessage("resource group token request is limited").FilterField(zap.String("resource-group", group)).All()
	re.Len(limitedLogs, 1)
	re.Equal(serviceLimitCauseLabel, limitedLogs[0].ContextMap()["cause"])

	// Toggle ON attaches full request observations with exact service_limit cause.
	enableTokenAllocationMetricsForTest(re, m)
	re.NoError(svc.AcquireTokenBuckets(makeStream()))
	item = <-m.consumptionDispatcher
	re.True(item.hasRequest)
	re.True(item.firstRequest.serviceLimited)
	m.handleConsumption(ctx, item)
	re.Equal(1.0, promtestutil.ToFloat64(requestCauseCounter.WithLabelValues(group, ks, throttleKindLabel, serviceLimitCauseLabel)))
}
