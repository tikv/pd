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

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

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

func TestSlotMetricsAreCreatedOnFirstSlotAndStayWhileAlive(t *testing.T) {
	re := require.New(t)
	const (
		slotMetric  = "resource_manager_server_active_slot_count"
		loanMetric  = "resource_manager_server_token_loan"
		eventMetric = "resource_manager_server_slot_events_total"
	)
	m := prepareManager()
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

	// Active slot -> zero -> expired consumption record: stays at 0.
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

	m.metrics.insertConsumptionRecord(id, "g", defaultTypeLabel, time.Now().Add(-2*metricsCleanupTimeout))
	m.cleanUpMetrics()
	flush()
	v, ok = gaugeValueChecked(re, slotMetric, "c2-slot", "g")
	re.True(ok)
	re.Zero(v)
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
		sum    float64
	}{
		{"no-request", nil, nil, 0, 0},
		{"first", []float64{8}, nil, 1, 8},
		{"release", []float64{0}, nil, 1, 0},
		{"empty", nil, &rmpb.Consumption{}, 0, 0},
		{"multiple", []float64{2, 3}, &rmpb.Consumption{RRU: 7}, 2, 5},
		{"anomaly", []float64{-1}, &rmpb.Consumption{RRU: 4}, 0, 0},
		{"background", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0},
		{"raw", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0},
		{"invalid", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			svc, _ := newCSETestService(t)
			m := svc.manager
			t.Cleanup(m.metrics.resetAll)
			prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
			k := m.getOrCreateKeyspaceResourceGroupManager(id, true)
			rg := k.getMutableResourceGroup(group)
			if tc.name == "raw" {
				rg.Mode = rmpb.GroupMode_RawMode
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
			re.Equal(tc.grants > 0, item.hasRequest)
			if tc.grants < 2 {
				re.Nil(item.moreRequests)
			}
			re.Empty(m.metrics.requestMetricsMap)
			m.handleConsumption(t.Context(), item)
			if tc.grants > 0 {
				labels := map[string]string{keyspaceNameLabel: ks, newResourceGroupNameLabel: group}
				h := findHistogramMetric(re, "resource_manager_server_granted_tokens", labels)
				re.Equal(uint64(tc.grants), h.GetSampleCount())
				re.Equal(tc.sum, h.GetSampleSum())
				re.Equal(uint64(tc.grants), findHistogramMetric(re, "resource_manager_server_trickle_duration_ms", labels).GetSampleCount())
			} else {
				re.Empty(m.metrics.requestMetricsMap)
			}
			if tc.report == nil {
				re.Empty(m.metrics.counterMetricsMap)
				re.Empty(m.metrics.maxPerSecTrackerMap)
				re.Empty(m.metrics.ruTimeline.groups)
				re.Empty(m.ruCollector.Aggregate())
				if tc.grants == 0 {
					re.Empty(m.metrics.consumptionRecordMap)
					re.Empty(m.metricsKeyspaceNameByID)
					return
				}
				re.Contains(m.metrics.consumptionRecordMap, consumptionRecordKey{id, group, defaultTypeLabel})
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

	// Expiring default/tp while background stays active drops request metrics
	// and tp counters, while keeping background and shared counters alive.
	m.handleConsumption(t.Context(), &consumptionItem{keyspaceID: id, resourceGroupName: group, isBackground: true,
		Consumption: &rmpb.Consumption{RRU: 2}})
	m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, defaultTypeLabel}] = time.Now().Add(-2 * metricsCleanupTimeout)
	m.cleanUpMetrics()
	re.Empty(m.metrics.requestMetricsMap)
	re.False(hasMetric("resource_manager_server_granted_tokens", map[string]string{newResourceGroupNameLabel: group, keyspaceNameLabel: ks}))
	re.Equal(3.0, promtestutil.ToFloat64(requestCount.WithLabelValues(group, group, readTypeLabel, ks)))
	re.Len(m.metrics.counterMetricsMap, 1)

	// Expiring the final record removes all remaining series for the group.
	m.metrics.cleanupStaleMetrics(time.Now().Add(2 * metricsCleanupTimeout))
	re.Zero(countGroupSeriesChecked(re, ks, group))
}

func TestMetricsKeyspaceTakeover(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const oldID, newID, ks, group = uint32(511), uint32(510), "reused-name", DefaultResourceGroupName
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	store := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	m.controllerConfig.RequestUnit.CPUMsCost = 1
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), ks)
	old := m.getOrCreateKeyspaceResourceGroupManager(oldID, true)
	old.setServiceLimitFromStorage(50)
	addLifecycleTestGroup(re, m, oldID, "retired-only")
	rg := old.getMutableResourceGroup(group)
	rg.RUSettings.RU.tokenSlots[1] = &tokenSlot{curTokenCapacity: -12}
	rg.RUSettings.RU.overrideFillRate = 25
	now := time.Now()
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
