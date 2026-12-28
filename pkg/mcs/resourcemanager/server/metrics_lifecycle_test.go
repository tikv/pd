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
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	"github.com/tikv/pd/pkg/errs"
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
	txns atomic.Int64
}

func (s *countingStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	s.txns.Add(1)
	return s.Storage.RunInTxn(ctx, f)
}

type failingOwnerStorage struct {
	storage.Storage
	mu       sync.Mutex
	skip     int // successful calls before the failures
	failures int
	onFail   func()
}

func (s *failingOwnerStorage) LoadKeyspaceID(txn kv.Txn, name string) (bool, uint32, error) {
	s.mu.Lock()
	if s.skip > 0 {
		s.skip--
	} else if s.failures > 0 {
		s.failures--
		onFail := s.onFail
		s.mu.Unlock()
		if onFail != nil {
			onFail()
		}
		return false, 0, errors.New("mock storage failure")
	}
	s.mu.Unlock()
	return s.Storage.LoadKeyspaceID(txn, name)
}

type gatedLoadStorage struct {
	storage.Storage
	onAfterLoad func()
	gateID      uint32
	gateName    string
	matched     atomic.Bool
	gateOnce    sync.Once
}

func (s *gatedLoadStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	err := s.Storage.RunInTxn(ctx, f)
	if err == nil && s.matched.CompareAndSwap(true, false) && s.onAfterLoad != nil {
		s.gateOnce.Do(s.onAfterLoad)
	}
	return err
}

func (s *gatedLoadStorage) LoadKeyspaceMeta(txn kv.Txn, id uint32) (*keyspacepb.KeyspaceMeta, error) {
	meta, err := s.Storage.LoadKeyspaceMeta(txn, id)
	if err == nil && meta != nil && id == s.gateID {
		s.matched.Store(true)
	}
	return meta, err
}

func (s *gatedLoadStorage) LoadKeyspaceID(txn kv.Txn, name string) (bool, uint32, error) {
	ok, id, err := s.Storage.LoadKeyspaceID(txn, name)
	if err == nil && ok && name == s.gateName {
		s.matched.Store(true)
	}
	return ok, id, err
}

type hookedServingServer struct {
	testBasicServer
	onServing func()
}

func (s *hookedServingServer) IsServing() bool {
	if s.onServing != nil {
		s.onServing()
	}
	return true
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

func TestCachedTokenRequestDoesNotWaitForScrape(t *testing.T) {
	const cachedID, ks, group = uint32(14001), "c1-cached", "c1_group"
	now := time.Now()
	for _, tc := range []struct {
		name string
		vec  prometheus.Collector
		op   func(m *metrics)
	}{
		{"new-request-metrics", grantedTokensHistogram, func(m *metrics) {
			m.getRequestMetrics(m.currentTerm(), 14002, "c1-new", group, now)
		}},
		{"new-gauge", availableRUCounter, func(m *metrics) {
			m.getGaugeMetrics(14002, "c1-new", group)
		}},
		{"new-counter", readRequestUnitCost, func(m *metrics) {
			m.getCounterMetrics(14002, "c1-new", group, defaultTypeLabel)
		}},
		{"new-tracker", readRequestUnitMaxPerSecCost, func(m *metrics) {
			m.getMaxPerSecTracker(14002, "c1-new", group)
		}},
		{"new-service-limit", serviceLimit, func(m *metrics) {
			m.setOrRemoveServiceLimitMetrics(14002, "c1-new", 1)
		}},
		{"cleanup", grantedTokensHistogram, func(m *metrics) {
			m.cleanupAllMetrics(consumptionRecordKey{14003, group, defaultTypeLabel})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			svc, _ := newCSETestService(t)
			m := svc.manager.metrics
			svc.manager.updateKeyspaceNameLookup(cachedID, ks)
			addLifecycleTestGroup(re, svc.manager, cachedID, group)
			t.Cleanup(m.resetAll)

			for i, name := range []string{ks, "c1-second", "c1-third"} {
				id := []uint32{cachedID, 14004, 14003}[i]
				m.getRequestMetrics(m.currentTerm(), id, name, group, now)
				m.getGaugeMetrics(id, name, group)
				m.getMaxPerSecTracker(id, name, group)
				m.getCounterMetrics(id, name, group, defaultTypeLabel)
				m.setOrRemoveServiceLimitMetrics(id, name, 1)
			}

			release := holdScrape(re, tc.vec)
			opDone := make(chan struct{})
			go func() {
				defer close(opDone)
				tc.op(m)
			}()
			defer func() {
				release()
				<-opDone
			}()

			testutil.Eventually(re, func() bool {
				if m.seriesMu.TryLock() {
					m.seriesMu.Unlock()
					return false
				}
				return true
			})

			runWithinTimeout(re, "a cached token request waited for the scrape", func() error {
				for _, at := range []time.Time{now, now.Add(2 * metricsCleanupInterval)} {
					rm := m.getRequestMetrics(m.currentTerm(), cachedID, ks, group, at)
					if rm == nil || rm.keyspaceName != ks {
						return fmt.Errorf("unexpected request metrics: %v", rm)
					}
					rm.observe(requestMetricsObservation{grantedTokens: 1})
				}
				resp, err := acquireOneToken(svc, cachedID, group)
				if err != nil {
					return err
				}
				if len(resp.GetResponses()) != 1 || len(resp.GetResponses()[0].GetGrantedRUTokens()) != 1 {
					return fmt.Errorf("unexpected token response: %v", resp)
				}
				return nil
			})

			m.mu.RLock()
			record := m.consumptionRecordMap[consumptionRecordKey{cachedID, group, defaultTypeLabel}]
			m.mu.RUnlock()
			re.False(record.Before(now.Add(2 * metricsCleanupInterval)))
			select {
			case <-opDone:
				re.FailNow("the scrape did not block the operation, so the test proves nothing")
			default:
			}
		})
	}
}

func TestEndedTermIsVisibleDuringScrape(t *testing.T) {
	re := require.New(t)
	m := newMetrics()
	t.Cleanup(m.resetAll)
	term, err := m.beginTerm(t.Context())
	re.NoError(err)
	for i := range 3 {
		m.getRequestMetrics(term, uint32(14100+i), fmt.Sprintf("c1-end-%d", i), "g", time.Now())
	}
	release := holdScrape(re, grantedTokensHistogram)
	defer release()
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.endTerm(term)
	}()
	testutil.Eventually(re, func() bool { return m.currentTerm() == 0 })
	runWithinTimeout(re, "a late token request waited for the scrape", func() error {
		if rm := m.getRequestMetrics(term, 14100, "c1-end-0", "g", time.Now()); rm != nil {
			return fmt.Errorf("expected nil request metrics after endTerm, got %v", rm)
		}
		return nil
	})
	release()
	<-done
	re.Empty(keyspaceSeriesChecked(re, "c1-end-0"))
	re.Empty(m.seriesRefs)
}

func TestTokenRequestWaitingForSeriesSeesTermEnd(t *testing.T) {
	re := require.New(t)
	m := newMetrics()
	t.Cleanup(m.resetAll)
	now := time.Now()
	call := func(term uint64) chan *requestMetrics {
		ch := make(chan *requestMetrics, 8)
		for range cap(ch) {
			go func() { ch <- m.getRequestMetrics(term, 14700, "c1-wait", "g", now) }()
		}
		time.Sleep(50 * time.Millisecond)
		return ch
	}
	// Concurrent first requests share one entry.
	term, err := m.beginTerm(t.Context())
	re.NoError(err)
	m.seriesMu.Lock()
	ch := call(term)
	m.seriesMu.Unlock()
	first := <-ch
	re.NotNil(first)
	for range cap(ch) - 1 {
		re.Same(first, <-ch)
	}
	for _, refs := range m.seriesRefs {
		re.Equal(1, refs)
	}
	m.endTerm(term)

	// A request admitted before the term ended creates nothing afterwards.
	term, err = m.beginTerm(t.Context())
	re.NoError(err)
	m.seriesMu.Lock()
	ch = call(term)
	m.resetRequestMetricsLocked(0)
	m.seriesMu.Unlock()
	for range cap(ch) {
		re.Nil(<-ch)
	}
	re.Empty(m.requestMetricsMap)
	re.Empty(keyspaceSeriesChecked(re, "c1-wait"))
}

func TestConsumptionRecordsFollowRequestMetrics(t *testing.T) {
	re := require.New(t)
	m := newMetrics()
	t.Cleanup(m.resetAll)
	term, err := m.beginTerm(t.Context())
	re.NoError(err)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var tick atomic.Int64
	base := time.Now()
	for range 6 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					m.getRequestMetrics(term, 14800, "c1-pair", "g", base.Add(time.Duration(tick.Add(2))*metricsCleanupInterval))
				}
			}
		})
	}
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		m.cleanupAllMetrics(consumptionRecordKey{14800, "g", defaultTypeLabel})
		m.mu.RLock()
		records, cached := len(m.consumptionRecordMap), len(m.requestMetricsMap)
		m.mu.RUnlock()
		if records != cached {
			close(stop)
			wg.Wait()
			re.Equal(cached, records, "a record without request metrics means a grant went to a deleted series")
		}
	}
	close(stop)
	wg.Wait()
}

func TestDeletedIdleGroupMetricsAreRemoved(t *testing.T) {
	for _, how := range []string{"api", "watcher", "reconcile", "deleted-during-flush"} {
		t.Run(how, func(t *testing.T) {
			re := require.New(t)
			ks := "c2-" + how
			m := prepareManager()
			t.Cleanup(m.metrics.resetAll)
			m.updateKeyspaceNameLookup(14200, ks)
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
	fallback := fallbackKeyspaceName(id)

	// Idle group exposes none of the five slot/loan series.
	flush()
	_, ok := gaugeValueChecked(re, slotMetric, fallback, "g")
	re.False(ok)
	_, ok = gaugeValueChecked(re, loanMetric, fallback, "g")
	re.False(ok)
	re.Zero(keyspaceSeriesChecked(re, fallback)["server_slot_events_total"])

	// Create and delete a slot before the first tick: events and zeros still publish.
	addLifecycleTestGroup(re, m, id, "ephemeral")
	ephemeral := krgm.getMutableResourceGroup("ephemeral")
	ephemeral.RequestRU(time.Now(), 10, 1000, 1, fallback, nil, nil, nil)
	ephemeral.RequestRU(time.Now(), 0, 1000, 1, fallback, nil, nil, nil)
	flush()
	v, ok := gaugeValueChecked(re, slotMetric, fallback, "ephemeral")
	re.True(ok)
	re.Zero(v)
	re.True(hasMetric(eventMetric, map[string]string{newResourceGroupNameLabel: "ephemeral", keyspaceNameLabel: fallback, "event": slotCreatedEventLabel}))
	re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues("ephemeral", fallback, slotCreatedEventLabel)))
	re.Equal(1.0, promtestutil.ToFloat64(slotEventsCounter.WithLabelValues("ephemeral", fallback, slotDeletedEventLabel)))

	// Active slot -> zero -> resolved name -> expired consumption record: stays at 0.
	rg := krgm.getMutableResourceGroup("g")
	rg.RequestRU(time.Now(), 10, 1000, 1, fallback, nil, nil, nil)
	flush()
	v, ok = gaugeValueChecked(re, slotMetric, fallback, "g")
	re.True(ok)
	re.Equal(1.0, v)

	rg.RequestRU(time.Now(), 0, 1000, 1, fallback, nil, nil, nil)
	flush()
	v, ok = gaugeValueChecked(re, slotMetric, fallback, "g")
	re.True(ok)
	re.Zero(v)

	m.updateKeyspaceNameLookup(id, "c2-slot")
	flush()
	_, ok = gaugeValueChecked(re, slotMetric, fallback, "g")
	re.False(ok)
	v, ok = gaugeValueChecked(re, slotMetric, "c2-slot", "g")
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
	m.updateKeyspaceNameLookup(id, ks)
	addLifecycleTestGroup(re, m, id, group)
	krgm := m.getKeyspaceResourceGroupManager(id)
	krgm.getMutableResourceGroup(group).RequestRU(time.Now(), 10, 1000, 1, ks, nil, nil, nil)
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

func TestSweepKeepsRequestMetricsOfReaddedGroup(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(15701), "c2-readd", "g"
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	m.updateKeyspaceNameLookup(id, ks)
	addLifecycleTestGroup(re, m, id, group)
	krgm := m.getKeyspaceResourceGroupManager(id)
	m.flushResourceGroupMetrics(t.Context(), krgm)
	re.NoError(m.DeleteResourceGroup(id, group))
	re.Contains(m.metrics.getUnrecordedGroups(), trackerKey{id, group})
	re.Nil(krgm.getMutableResourceGroup(group))

	// Re-add and serve a token request before cleanupDeletedGroup runs.
	origGauge := m.metrics.gaugeMetricsMap[metricsKey{id, group, ""}]
	origTracker := m.metrics.maxPerSecTrackerMap[trackerKey{id, group}]
	re.NotNil(origGauge)
	re.NotNil(origTracker)
	addLifecycleTestGroup(re, m, id, group)
	rm := m.metrics.getRequestMetrics(m.metrics.currentTerm(), id, ks, group, time.Now())
	rm.observe(requestMetricsObservation{grantedTokens: 1})
	m.metrics.cleanupDeletedGroup(trackerKey{id, group})
	// The record recheck inside cleanupDeletedGroup must keep existing live handles intact immediately.
	re.Same(origGauge, m.metrics.gaugeMetricsMap[metricsKey{id, group, ""}])
	re.Same(origTracker, m.metrics.maxPerSecTrackerMap[trackerKey{id, group}])
	_, ok := gaugeValueChecked(re, "resource_manager_resource_unit_available_ru", ks, group)
	re.True(ok)
	re.Same(rm, m.metrics.getRequestMetrics(m.metrics.currentTerm(), id, ks, group, time.Now()))
	re.Equal(uint64(1), grantSampleCount(re, ks, group))
	m.metrics.mu.RLock()
	_, hasRecord := m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, defaultTypeLabel}]
	m.metrics.mu.RUnlock()
	re.True(hasRecord)
	m.flushResourceGroupMetrics(t.Context(), krgm)
	_, ok = gaugeValueChecked(re, "resource_manager_resource_unit_available_ru", ks, group)
	re.True(ok)
}

func TestReusedKeyspaceNameKeepsLiveMetrics(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	m := prepareManager()
	cs := &countingStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = cs
	t.Cleanup(m.metrics.resetAll)
	// Use a lower successor ID to verify ownership is not ID-order based.
	const oldID, newID, name, slotMetric = uint32(14402), uint32(14401), "c3-reused", "resource_manager_server_active_slot_count"
	create := func(id uint32) *keyspaceResourceGroupManager {
		re.NoError(cs.Storage.RunInTxn(ctx, func(txn kv.Txn) error {
			if err := m.storage.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}, Name: name}); err != nil {
				return err
			}
			return m.storage.SaveKeyspaceID(txn, id, name)
		}))
		krgm := m.getOrCreateKeyspaceResourceGroupManager(id, true)
		krgm.getMutableResourceGroup(DefaultResourceGroupName).RequestRU(time.Now(), 10, 1000, 1, name, nil, nil, nil)
		return krgm
	}

	oldK := create(oldID)
	oldK.setServiceLimitFromStorage(50)
	m.flushResourceGroupMetrics(ctx, oldK)
	oldK.getMutableResourceGroup(DefaultResourceGroupName).RequestRU(time.Now(), 0, 1000, 1, name, nil, nil, nil)
	re.NoError(cs.Storage.RunInTxn(ctx, func(txn kv.Txn) error { return m.storage.RemoveKeyspace(txn, oldID, name) }))

	newK := create(newID)
	newK.setServiceLimitFromStorage(70)
	m.flushResourceGroupMetrics(ctx, newK)
	txns := cs.txns.Load()
	for range 3 {
		m.flushResourceGroupMetrics(ctx, oldK)
		v, ok := gaugeValueChecked(re, slotMetric, name, DefaultResourceGroupName)
		re.True(ok)
		re.Equal(1.0, v)
		sl, ok := gaugeValueChecked(re, "resource_manager_resource_unit_service_limit", name, "")
		re.True(ok)
		re.Equal(70.0, sl)
		m.flushResourceGroupMetrics(ctx, newK)
	}
	re.Equal(txns, cs.txns.Load(), "a removed keyspace must not query storage on every flush")
	v, ok := gaugeValueChecked(re, slotMetric, fallbackKeyspaceName(oldID), DefaultResourceGroupName)
	re.True(ok)
	re.Zero(v)

	// A straggling report keeps metering behavior while Prometheus series use fallback.
	m.handleConsumption(ctx, &consumptionItem{
		keyspaceID:        oldID,
		resourceGroupName: DefaultResourceGroupName,
		Consumption:       &rmpb.Consumption{RRU: 3},
	})
	re.Len(m.ruCollector.Aggregate(), 1)
	re.Equal(name, m.metrics.maxPerSecTrackerMap[trackerKey{newID, DefaultResourceGroupName}].keyspaceName)
	re.Equal(fallbackKeyspaceName(oldID), m.metrics.maxPerSecTrackerMap[trackerKey{oldID, DefaultResourceGroupName}].keyspaceName)
	re.Equal(fallbackKeyspaceName(oldID), m.metrics.counterMetricsMap[metricsKey{oldID, DefaultResourceGroupName, defaultTypeLabel}].keyspaceName)
}

func TestReusedKeyspaceNameDropsRetiredValues(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	const oldID, newID, name, slotMetric = uint32(14411), uint32(14410), "c3-idle-successor", "resource_manager_server_active_slot_count"
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)
	oldK := m.getOrCreateKeyspaceResourceGroupManager(oldID, true)
	oldK.getMutableResourceGroup(DefaultResourceGroupName).RequestRU(time.Now(), 10, 1000, 1, name, nil, nil, nil)
	m.flushResourceGroupMetrics(ctx, oldK)
	v, ok := gaugeValueChecked(re, slotMetric, name, DefaultResourceGroupName)
	re.True(ok)
	re.Equal(1.0, v)

	re.NoError(m.storage.RunInTxn(ctx, func(txn kv.Txn) error { return m.storage.RemoveKeyspace(txn, oldID, name) }))
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), name)
	newK := m.getOrCreateKeyspaceResourceGroupManager(newID, true)
	// New idle keyspace flushes before oldID rebinds; it must not inherit oldID's slot count.
	m.flushResourceGroupMetrics(ctx, newK)
	m.flushResourceGroupMetrics(ctx, oldK)
	_, ok = gaugeValueChecked(re, slotMetric, name, DefaultResourceGroupName)
	re.False(ok)
	v, ok = gaugeValueChecked(re, slotMetric, fallbackKeyspaceName(oldID), DefaultResourceGroupName)
	re.True(ok)
	re.Equal(1.0, v)
}

func TestReusedKeyspaceNameMovesDisplacedDirectRequests(t *testing.T) {
	re := require.New(t)
	svc, _ := newCSETestService(t)
	m := svc.manager
	t.Cleanup(m.metrics.resetAll)
	const oldID, newID, name, group = uint32(14421), uint32(14420), "c3-direct-req", "g"
	m.updateKeyspaceNameLookup(oldID, name)
	addLifecycleTestGroup(re, m, oldID, group)

	_, err := acquireOneToken(svc, oldID, group)
	re.NoError(err)
	re.Equal(uint64(1), grantSampleCount(re, name, group))

	// Move name ownership to newID.
	m.updateKeyspaceNameLookup(newID, name)
	addLifecycleTestGroup(re, m, newID, group)
	_, err = acquireOneToken(svc, newID, group)
	re.NoError(err)
	re.Equal(uint64(2), grantSampleCount(re, name, group))

	// Late requests for displaced oldID move to fallback instead of polluting live name.
	_, err = acquireOneToken(svc, oldID, group)
	re.NoError(err)
	re.Equal(uint64(2), grantSampleCount(re, name, group))
	re.Equal(uint64(1), grantSampleCount(re, fallbackKeyspaceName(oldID), group))
}

func TestReusedKeyspaceNameKeepsLivePeak(t *testing.T) {
	re := require.New(t)
	const (
		oldID, newID = uint32(14431), uint32(14430)
		name         = "c3-peak"
		group        = "g"
		peakMetric   = "resource_manager_resource_unit_peak_per_second_rolling_60s"
	)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	m.updateKeyspaceNameLookup(oldID, name)

	nowSec := time.Now().Unix()
	m.metrics.ruTimeline.since = nowSec - 3600
	m.metrics.ruTimeline.record(&consumptionItem{
		clientUniqueID:    1,
		keyspaceID:        oldID,
		keyspaceName:      name,
		resourceGroupName: group,
		Consumption: &rmpb.Consumption{
			RRU: 99,
			RuBySecond: &rmpb.RUConsumptionBySecond{
				StartUnixSec: nowSec - 50,
				EndUnixSec:   nowSec - 49,
				Buckets:      []*rmpb.RUConsumptionBucket{{Rru: 99, Offset: 0}},
			},
		},
	}, time.Unix(nowSec, 0))
	m.metrics.ruTimeline.flush(time.Unix(nowSec, 0))
	v, ok := gaugeValueChecked(re, peakMetric, name, group)
	re.True(ok)
	re.Equal(99.0, v)

	// Transfer ownership to newID; oldID has no krgm group anymore (deleted group case),
	// yet rebindOwners moves it off name before flush publishes newID's peak.
	m.updateKeyspaceNameLookup(newID, name)
	m.metrics.ruTimeline.record(&consumptionItem{
		clientUniqueID:    2,
		keyspaceID:        newID,
		keyspaceName:      name,
		resourceGroupName: group,
		Consumption: &rmpb.Consumption{
			RRU: 15,
			RuBySecond: &rmpb.RUConsumptionBySecond{
				StartUnixSec: nowSec - 45,
				EndUnixSec:   nowSec - 44,
				Buckets:      []*rmpb.RUConsumptionBucket{{Rru: 15, Offset: 0}},
			},
		},
	}, time.Unix(nowSec+1, 0))
	m.metrics.ruTimeline.rebindOwners(m.getCachedKeyspaceNameForMetrics)
	m.metrics.ruTimeline.flush(time.Unix(nowSec+1, 0))
	v, ok = gaugeValueChecked(re, peakMetric, name, group)
	re.True(ok)
	re.Equal(15.0, v)
	v, ok = gaugeValueChecked(re, peakMetric, fallbackKeyspaceName(oldID), group)
	re.True(ok)
	re.Equal(99.0, v)

	// When oldID expires completely, newID's peak remains intact and labelRefs stays balanced.
	m.metrics.ruTimeline.flush(time.Unix(nowSec+42, 0))
	v, ok = gaugeValueChecked(re, peakMetric, name, group)
	re.True(ok)
	re.Equal(15.0, v)
	_, ok = gaugeValueChecked(re, peakMetric, fallbackKeyspaceName(oldID), group)
	re.False(ok)
	re.Equal(1, m.metrics.ruTimeline.labelRefs[ruTimelineLabelKey{groupName: group, keyspaceName: name}])
	re.NotContains(m.metrics.ruTimeline.labelRefs, ruTimelineLabelKey{groupName: group, keyspaceName: fallbackKeyspaceName(oldID)})
}

func TestDelayedKeyspaceLookupDoesNotInvertCacheOwner(t *testing.T) {
	for _, dir := range []string{"by-id", "by-name"} {
		t.Run(dir, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			const oldID, newID = uint32(14441), uint32(14440)
			name := "c3-race-" + dir
			m := prepareManager()
			t.Cleanup(m.metrics.resetAll)

			entered := make(chan struct{})
			release := make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			defer releaseOnce()
			base := storage.NewStorageWithMemoryBackend()
			gs := &gatedLoadStorage{
				Storage: base,
				onAfterLoad: func() {
					close(entered)
					<-release
				},
			}
			if dir == "by-id" {
				gs.gateID = oldID
			} else {
				gs.gateName = name
			}
			m.storage = gs
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)

			done := make(chan struct{})
			var resolvedID uint32
			go func() {
				defer close(done)
				if dir == "by-id" {
					_, _ = m.getKeyspaceNameByID(ctx, oldID)
				} else {
					res, err := m.GetKeyspaceIDByName(ctx, name)
					if err == nil && res != nil {
						resolvedID = ExtractKeyspaceID(res)
					}
				}
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				re.FailNow("timed out waiting for gated lookup")
			}

			// Remove oldID and create newID under the same name, then resolve newID first.
			re.NoError(base.RunInTxn(ctx, func(txn kv.Txn) error { return base.RemoveKeyspace(txn, oldID, name) }))
			re.NoError(base.RunInTxn(ctx, func(txn kv.Txn) error {
				if err := base.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: newID}, Name: name}); err != nil {
					return err
				}
				return base.SaveKeyspaceID(txn, newID, name)
			}))
			gotName, err := m.getKeyspaceNameByID(ctx, newID)
			re.NoError(err)
			re.Equal(name, gotName)

			releaseOnce()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				re.FailNow("timed out waiting for delayed lookup goroutine")
			}

			// Ownership must remain with newID, not revert to oldID.
			re.Equal(name, m.getCachedKeyspaceNameForMetrics(newID))
			lbl, displaced, _ := m.getCachedKeyspaceMetricsLabel(oldID)
			re.Equal(fallbackKeyspaceName(oldID), lbl)
			re.True(displaced)
			if dir == "by-name" {
				re.Equal(newID, resolvedID)
			}
		})
	}
}

func TestKeyspaceOwnerCheckIsRetriedAfterFailure(t *testing.T) {
	for _, stepDown := range []bool{false, true} {
		t.Run(fmt.Sprintf("stepDown=%v", stepDown), func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			const oldID, newID, name = uint32(14451), uint32(14450), "c3-owner-check"
			m := prepareManager()
			t.Cleanup(m.metrics.resetAll)
			fs := &failingOwnerStorage{Storage: storage.NewStorageWithMemoryBackend()}
			if stepDown {
				fs.onFail = cancel
			}
			m.storage = fs
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)
			re.Equal(name, m.getKeyspaceNameForMetrics(ctx, oldID))
			re.NoError(fs.RunInTxn(ctx, func(txn kv.Txn) error { return fs.RemoveKeyspace(txn, oldID, name) }))
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), name)

			fs.failures = 1
			re.Equal(fallbackKeyspaceName(newID), m.getKeyspaceNameForMetrics(ctx, newID))
			re.Zero(fs.failures, "the owner check must have failed")

			// Ambiguous name must not return stale oldID from GetKeyspaceIDByName;
			// fail the first read, then only the owner check that follows it.
			for skip := range 2 {
				fs.skip, fs.failures = skip, 1
				res, err := m.GetKeyspaceIDByName(t.Context(), name)
				re.Error(err)
				re.Nil(res)
				re.Zero(fs.failures)
			}

			// Once storage recovers, both by-ID and by-name resolve newID and push gatherer exports live RU.
			re.Equal(name, m.getKeyspaceNameForMetrics(t.Context(), newID))
			re.Equal(fallbackKeyspaceName(oldID), m.getCachedKeyspaceNameForMetrics(oldID))
			res, err := m.GetKeyspaceIDByName(t.Context(), name)
			re.NoError(err)
			re.Equal(newID, ExtractKeyspaceID(res))

			m.handleConsumption(t.Context(), &consumptionItem{
				keyspaceID:        newID,
				resourceGroupName: DefaultResourceGroupName,
				Consumption:       &rmpb.Consumption{RRU: 7},
			})
			families, err := newPushRUGatherer().Gather()
			re.NoError(err)
			foundLivePush := false
			for _, f := range families {
				if f.GetName() != "resource_manager_resource_unit_read_request_unit_sum" {
					continue
				}
				for _, metric := range f.GetMetric() {
					for _, l := range metric.GetLabel() {
						if l.GetName() == keyspaceNameLabel && l.GetValue() == name {
							foundLivePush = true
						}
					}
				}
			}
			re.True(foundLivePush)
		})
	}

	t.Run("missing-reverse-mapping", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		const oldID, newID, name = uint32(14453), uint32(14452), "c3-owner-missing"
		m := prepareManager()
		t.Cleanup(m.metrics.resetAll)
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)
		re.Equal(name, m.getKeyspaceNameForMetrics(ctx, oldID))
		re.NoError(m.storage.RunInTxn(ctx, func(txn kv.Txn) error { return m.storage.RemoveKeyspace(txn, oldID, name) }))
		// Validation on a missing reverse entry must return ErrKeyspaceNotExistsByName and clear stale reverse owner.
		_, err := m.cacheKeyspaceNameLookup(ctx, newID, name, m.keyspaceLookupRev.Load())
		re.True(errs.ErrKeyspaceNotExistsByName.Equal(err))
		re.Equal(fallbackKeyspaceName(oldID), m.getCachedKeyspaceNameForMetrics(oldID))
		re.Equal(fallbackKeyspaceName(newID), m.getCachedKeyspaceNameForMetrics(newID))
	})

	t.Run("missing-by-name-retry-clears-ambiguous-owner", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		const oldID, newID, name = uint32(14455), uint32(14454), "c3-owner-missing-retry"
		m := prepareManager()
		t.Cleanup(m.metrics.resetAll)
		fs := &failingOwnerStorage{Storage: storage.NewStorageWithMemoryBackend()}
		m.storage = fs
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)
		re.Equal(name, m.getKeyspaceNameForMetrics(ctx, oldID))
		re.NoError(fs.RunInTxn(ctx, func(txn kv.Txn) error { return fs.RemoveKeyspace(txn, oldID, name) }))
		prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), name)

		// Fail conflict validation once so name is marked ambiguous, then remove newID.
		fs.failures = 1
		re.Equal(fallbackKeyspaceName(newID), m.getKeyspaceNameForMetrics(ctx, newID))
		re.NoError(fs.RunInTxn(ctx, func(txn kv.Txn) error { return fs.RemoveKeyspace(txn, newID, name) }))

		// Retrying GetKeyspaceIDByName must return not-found AND clear stale oldID ownership.
		res, err := m.GetKeyspaceIDByName(ctx, name)
		re.True(errs.ErrKeyspaceNotExistsByName.Equal(err))
		re.Nil(res)
		re.Equal(fallbackKeyspaceName(oldID), m.getCachedKeyspaceNameForMetrics(oldID))
	})

	t.Run("delayed-lookup-does-not-clear-ambiguity-or-resurrect-deleted-owner", func(t *testing.T) {
		for _, mode := range []string{"failed-validation", "confirmed-deletion"} {
			t.Run(mode, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				const oldID, newID = uint32(14457), uint32(14456)
				name := "c3-delayed-guard-" + mode
				m := prepareManager()
				t.Cleanup(m.metrics.resetAll)

				entered := make(chan struct{})
				release := make(chan struct{})
				releaseOnce := sync.OnceFunc(func() { close(release) })
				defer releaseOnce()
				fs := &failingOwnerStorage{Storage: storage.NewStorageWithMemoryBackend()}
				gs := &gatedLoadStorage{
					Storage:  fs,
					gateName: name,
					onAfterLoad: func() {
						close(entered)
						<-release
					},
				}
				m.storage = gs
				prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)

				// Start a cold by-name lookup for oldID and pause it after storage commit.
				done := make(chan struct{})
				var delayedErr error
				var delayedRes *rmpb.KeyspaceIDValue
				go func() {
					defer close(done)
					delayedRes, delayedErr = m.GetKeyspaceIDByName(ctx, name)
				}()
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					re.FailNow("timed out waiting for delayed lookup")
				}

				// Flusher caches oldID, then name is removed and recreated as newID.
				re.Equal(name, m.getKeyspaceNameForMetrics(ctx, oldID))
				re.NoError(fs.RunInTxn(ctx, func(txn kv.Txn) error { return fs.RemoveKeyspace(txn, oldID, name) }))
				prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), name)

				if mode == "failed-validation" {
					// Fail newID's conflict validation once to mark name ambiguous.
					fs.failures = 1
					re.Equal(fallbackKeyspaceName(newID), m.getKeyspaceNameForMetrics(ctx, newID))
				} else {
					// Remove newID and trigger confirmed missing invalidation on name.
					re.NoError(fs.RunInTxn(ctx, func(txn kv.Txn) error { return fs.RemoveKeyspace(txn, newID, name) }))
					_, err := m.cacheKeyspaceNameLookup(ctx, newID, name, m.keyspaceLookupRev.Load())
					re.True(errs.ErrKeyspaceNotExistsByName.Equal(err))
				}

				// Resume the delayed oldID lookup; it must revalidate against storage.
				releaseOnce()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					re.FailNow("timed out waiting for delayed lookup completion")
				}

				freshRes, freshErr := m.GetKeyspaceIDByName(ctx, name)
				if mode == "failed-validation" {
					re.NoError(delayedErr)
					re.Equal(newID, ExtractKeyspaceID(delayedRes))
					re.NoError(freshErr)
					re.Equal(newID, ExtractKeyspaceID(freshRes))
					re.Equal(name, m.getCachedKeyspaceNameForMetrics(newID))
					re.Equal(fallbackKeyspaceName(oldID), m.getCachedKeyspaceNameForMetrics(oldID))
				} else {
					re.True(errs.ErrKeyspaceNotExistsByName.Equal(delayedErr))
					re.Nil(delayedRes)
					re.True(errs.ErrKeyspaceNotExistsByName.Equal(freshErr))
					re.Nil(freshRes)
					re.Equal(fallbackKeyspaceName(oldID), m.getCachedKeyspaceNameForMetrics(oldID))
				}
			})
		}
	})
}

func TestReusedKeyspaceNameResetsMaxPerSec(t *testing.T) {
	const (
		rruMaxMetric = "resource_manager_resource_unit_read_request_unit_max_per_sec"
		wruMaxMetric = "resource_manager_resource_unit_write_request_unit_max_per_sec"
	)
	for _, startOnFallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("startOnFallback=%v", startOnFallback), func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			const oldID, newID = uint32(14461), uint32(14460)
			name := fmt.Sprintf("c3-max-%v", startOnFallback)
			m := prepareManager()
			t.Cleanup(m.metrics.resetAll)
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(oldID), name)
			oldK := m.getOrCreateKeyspaceResourceGroupManager(oldID, true)
			m.flushResourceGroupMetrics(ctx, oldK)
			oldTracker := m.metrics.getMaxPerSecTracker(oldID, name, DefaultResourceGroupName)
			oldTracker.rruMaxMetrics.Set(77)
			oldTracker.wruMaxMetrics.Set(66)

			newK := m.getOrCreateKeyspaceResourceGroupManager(newID, true)
			if startOnFallback {
				// First bind newID on fallback before moving it onto the occupied real name.
				m.flushResourceGroupMetrics(ctx, newK)
			}

			re.NoError(m.storage.RunInTxn(ctx, func(txn kv.Txn) error { return m.storage.RemoveKeyspace(txn, oldID, name) }))
			prepareKeyspaceName(ctx, re, m, keyspaceIDValue(newID), name)
			// Flush idle successor first, then retired oldID over multiple periods.
			for range defaultCollectIntervalSec + 2 {
				m.flushResourceGroupMetrics(ctx, newK)
				m.flushResourceGroupMetrics(ctx, oldK)
			}

			rru, ok := gaugeValueChecked(re, rruMaxMetric, name, DefaultResourceGroupName)
			re.True(ok)
			re.Zero(rru)
			wru, ok := gaugeValueChecked(re, wruMaxMetric, name, DefaultResourceGroupName)
			re.True(ok)
			re.Zero(wru)
		})
	}
}

func TestDelayedRPCDoesNotEraseNewerFallbackSamples(t *testing.T) {
	re := require.New(t)
	const oldID, newID, name, group = uint32(14471), uint32(14470), "c3-delayed-rpc", "g"
	svc, _ := newCSETestService(t)
	m := svc.manager
	t.Cleanup(m.metrics.resetAll)
	m.updateKeyspaceNameLookup(oldID, name)
	addLifecycleTestGroup(re, m, oldID, group)

	// Client 1 captures the resolved label and revision before ownership moves.
	capturedName, capturedDisplaced, capturedRev := m.getCachedKeyspaceMetricsLabel(oldID)
	re.Equal(name, capturedName)
	re.False(capturedDisplaced)

	// Transfer ownership to newID through storage, as the flusher does; both newID
	// and displaced oldID (client 2) process grants.
	prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(newID), name)
	re.Equal(name, m.getKeyspaceNameForMetrics(t.Context(), newID))
	addLifecycleTestGroup(re, m, newID, group)
	_, err := acquireOneToken(svc, newID, group)
	re.NoError(err)
	_, err = acquireOneToken(svc, oldID, group)
	re.NoError(err)
	re.Equal(uint64(1), grantSampleCount(re, name, group))
	re.Equal(uint64(1), grantSampleCount(re, fallbackKeyspaceName(oldID), group))

	// Client 1 resumes with its pre-handoff snapshot; it must re-resolve to fallback
	// rather than deleting client 2's fallback series or incrementing newID's live series.
	rm := m.metrics.getRequestMetricsResolved(
		m.metrics.currentTerm(), oldID, group, time.Now(),
		capturedName, capturedDisplaced, capturedRev,
		m.getCachedKeyspaceMetricsLabel,
		m.keyspaceLookupRev.Load,
	)
	re.NotNil(rm)
	re.Equal(fallbackKeyspaceName(oldID), rm.keyspaceName)
	rm.observe(requestMetricsObservation{grantedTokens: 1})

	re.Equal(uint64(1), grantSampleCount(re, name, group))
	re.Equal(uint64(2), grantSampleCount(re, fallbackKeyspaceName(oldID), group))
}

func TestGrantsAfterInitSurviveSlowPreviousFlusher(t *testing.T) {
	for _, initialZero := range []bool{false, true} {
		t.Run(fmt.Sprintf("initialZero=%v", initialZero), func(t *testing.T) {
			re := require.New(t)
			const id, ks, group = uint32(14501), "c4-gap", "c4_group"
			svc, _ := newCSETestService(t)
			m := svc.manager
			t.Cleanup(m.close)
			m.updateKeyspaceNameLookup(id, ks)
			addLifecycleTestGroup(re, m, id, group)

			if initialZero {
				m.metrics.endTerm(m.metrics.currentTerm())
				re.Zero(m.metrics.currentTerm())
			}
			// Simulate a slow previous flusher holding flushMu.
			m.flushMu.Lock()
			held := true
			defer func() {
				if held {
					m.flushMu.Unlock()
				}
			}()

			runWithinTimeout(re, "Init waited for the previous flusher", func() error {
				return m.Init(t.Context())
			})
			term2 := m.metrics.currentTerm()
			re.NotZero(term2)

			for range 5 {
				_, err := acquireOneToken(svc, id, group)
				re.NoError(err)
			}
			re.Equal(uint64(5), grantSampleCount(re, ks, group))

			// Simulate the previous flusher exiting and calling endTerm on the prior term.
			m.metrics.endTerm(term2 - 1)
			re.Equal(uint64(5), grantSampleCount(re, ks, group))
			held = false
			m.flushMu.Unlock()

			// Wait for the new flusher to enter and publish gauges; grants must survive.
			testutil.Eventually(re, func() bool {
				v, ok := gaugeValueChecked(re, "resource_manager_server_active_slot_count", ks, group)
				return ok && v >= 1
			})
			_, err := acquireOneToken(svc, id, group)
			re.NoError(err)
			re.Equal(uint64(6), grantSampleCount(re, ks, group))
			m.metrics.mu.RLock()
			_, recorded := m.metrics.consumptionRecordMap[consumptionRecordKey{id, group, defaultTypeLabel}]
			m.metrics.mu.RUnlock()
			re.True(recorded)
			m.close()
			re.Empty(keyspaceSeriesChecked(re, ks))
			re.Empty(m.metrics.seriesRefs)
		})
	}
}

func TestInitCancellationDuringBlockedBeginTerm(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(14510), "c4-cancel-init", "g"
	m := prepareManager()
	t.Cleanup(m.close)
	t.Cleanup(m.metrics.resetAll)
	for i := range 2 {
		m.metrics.getRequestMetrics(m.metrics.currentTerm(), id+uint32(i), fmt.Sprintf("%s-%d", ks, i), group, time.Now())
	}

	release := holdScrape(re, grantedTokensHistogram)
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- m.Init(ctx) }()

	// Wait until beginTerm has entered seriesMu and cleared activeTerm while blocked on Collect.
	testutil.Eventually(re, func() bool { return m.metrics.currentTerm() == 0 })
	cancel()
	release()

	err := <-errCh
	re.ErrorIs(err, context.Canceled)
	re.Zero(m.metrics.currentTerm())
	re.Empty(m.metrics.requestMetricsMap)
	re.Empty(m.metrics.seriesRefs)
}

func TestStepDownRevokesRequestTermWhilePreviousFlusherStuck(t *testing.T) {
	for _, successor := range []bool{false, true} {
		t.Run(fmt.Sprintf("successor=%v", successor), func(t *testing.T) {
			re := require.New(t)
			const id, ks, group = uint32(14520), "c4-stepdown", "g"
			svc, _ := newCSETestService(t)
			m := svc.manager
			t.Cleanup(m.close)
			m.updateKeyspaceNameLookup(id, ks)
			addLifecycleTestGroup(re, m, id, group)

			// Hold flushMu to simulate stuck T1.
			m.flushMu.Lock()
			held := true
			defer func() {
				if held {
					m.flushMu.Unlock()
				}
			}()

			ctx2, cancel2 := context.WithCancel(t.Context())
			re.NoError(m.Init(ctx2))
			term2 := m.metrics.currentTerm()
			_, err := acquireOneToken(svc, id, group)
			re.NoError(err)
			re.Equal(uint64(1), grantSampleCount(re, ks, group))

			cancel2()
			if !successor {
				// Even while flushMu is still held, AfterFunc must immediately revoke T2.
				// The term is revoked before its series are deleted, so wait for both.
				testutil.Eventually(re, func() bool {
					return m.metrics.currentTerm() == 0 && len(keyspaceSeriesChecked(re, ks)) == 0
				})
				re.Nil(m.metrics.getRequestMetrics(term2, id, ks, group, time.Now()))
				held = false
				m.flushMu.Unlock()
			} else {
				re.NoError(m.Init(t.Context()))
				term3 := m.metrics.currentTerm()
				re.Greater(term3, term2)
				for range 3 {
					_, err := acquireOneToken(svc, id, group)
					re.NoError(err)
				}
				re.Equal(uint64(3), grantSampleCount(re, ks, group))
				// T1 exits late, then T2's canceled flusher and T3's flusher race for flushMu.
				m.metrics.endTerm(term2 - 1)
				re.Equal(uint64(3), grantSampleCount(re, ks, group))
				held = false
				m.flushMu.Unlock()
				testutil.Eventually(re, func() bool {
					_, ok := gaugeValueChecked(re, "resource_manager_resource_unit_available_ru", ks, group)
					return ok
				})
				re.Equal(uint64(3), grantSampleCount(re, ks, group))
			}

			m.close()
			re.Empty(keyspaceSeriesChecked(re, ks))
			re.Empty(m.metrics.seriesRefs)
			re.Empty(m.metrics.consumptionRecordMap)
		})
	}
}

func TestTokenRequestTermIsCapturedBeforeServingCheck(t *testing.T) {
	for _, warmTermB := range []bool{false, true} {
		t.Run(fmt.Sprintf("warmTermB=%v", warmTermB), func(t *testing.T) {
			re := require.New(t)
			const id, ks, group = uint32(14530), "c4-capture-order", "g"
			svc, _ := newCSETestService(t)
			srv := &hookedServingServer{}
			svc.manager.srv = srv
			m := svc.manager
			t.Cleanup(m.metrics.resetAll)
			m.updateKeyspaceNameLookup(id, ks)
			addLifecycleTestGroup(re, m, id, group)

			termA, err := m.metrics.beginTerm(t.Context())
			re.NoError(err)
			_, err = acquireOneToken(svc, id, group)
			re.NoError(err)
			re.Equal(uint64(1), grantSampleCount(re, ks, group))

			var termB uint64
			srv.onServing = func() {
				termB, _ = m.metrics.beginTerm(t.Context())
				if warmTermB {
					// Pre-warm term B's cache so the A-admitted RPC tests the warm hit guard too.
					m.metrics.getRequestMetrics(termB, id, ks, group, time.Now())
				}
			}
			_, err = acquireOneToken(svc, id, group)
			re.NoError(err)
			srv.onServing = nil
			re.Greater(termB, termA)

			if warmTermB {
				re.Zero(grantSampleCount(re, ks, group), "a term A request was recorded into warm term B")
			} else {
				re.Empty(keyspaceSeriesChecked(re, ks), "a term A request created series in cold term B")
			}

			// The next RPC captures termB and records normally.
			_, err = acquireOneToken(svc, id, group)
			re.NoError(err)
			re.Equal(uint64(1), grantSampleCount(re, ks, group))
		})
	}
}

func TestOldTermHandleDoesNotReachNewTerm(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(14540), "c4-detached-handle", "g"
	m := newMetrics()
	t.Cleanup(m.resetAll)

	term1, err := m.beginTerm(t.Context())
	re.NoError(err)
	rm1 := m.getRequestMetrics(term1, id, ks, group, time.Now())
	re.NotNil(rm1)
	rm1.observe(requestMetricsObservation{grantedTokens: 1})

	term2, err := m.beginTerm(t.Context())
	re.NoError(err)
	rm2 := m.getRequestMetrics(term2, id, ks, group, time.Now())
	re.NotNil(rm2)
	rm2.observe(requestMetricsObservation{grantedTokens: 2})

	// Late observation on detached rm1 must not affect term 2's histogram.
	rm1.observe(requestMetricsObservation{grantedTokens: 8})
	hist := findHistogramMetric(re, "resource_manager_server_granted_tokens", map[string]string{
		newResourceGroupNameLabel: group,
		keyspaceNameLabel:         ks,
	})
	re.Equal(uint64(1), hist.GetSampleCount())
	re.InDelta(2.0, hist.GetSampleSum(), 1e-9)
}

func TestStaleCleanupFromOldTermDoesNotAffectNewTerm(t *testing.T) {
	re := require.New(t)
	const id, ks, group = uint32(14550), "c4-stale-cleanup", "g"
	m := newMetrics()
	t.Cleanup(m.resetAll)

	term1, err := m.beginTerm(t.Context())
	re.NoError(err)
	ts := time.Now().Add(-2 * metricsCleanupTimeout)
	m.getRequestMetrics(term1, id, ks, group, ts)
	stale := m.getStaleConsumptionRecords(time.Now())
	re.Len(stale, 1)

	term2, err := m.beginTerm(t.Context())
	re.NoError(err)
	// Even with the same timestamp, term1's stale cleanup must be rejected under term2.
	rm2 := m.getRequestMetrics(term2, id, ks, group, ts)
	re.NotNil(rm2)
	re.False(m.cleanupStaleMetricsForTerm(term1, stale[0]))
	re.Same(rm2, m.getRequestMetrics(term2, id, ks, group, ts))
}

func TestLateTermEndKeepsSharedRequestSeries(t *testing.T) {
	re := require.New(t)
	m := newMetrics()
	t.Cleanup(m.resetAll)
	const ks = "c4-shared"
	term1, err := m.beginTerm(t.Context())
	re.NoError(err)
	term2, err := m.beginTerm(t.Context())
	re.NoError(err)
	now := time.Now()
	for _, id := range []uint32{14901, 14902} {
		m.getRequestMetrics(term2, id, ks, "g", now).observe(requestMetricsObservation{grantedTokens: 1})
	}
	// The previous term's cancel callback and flusher can both finish late.
	m.endRequestTerm(term1)
	re.Equal(term2, m.currentTerm())
	m.endTerm(term1)
	m.cleanupAllMetrics(consumptionRecordKey{14901, "g", defaultTypeLabel})
	re.NotEmpty(keyspaceSeriesChecked(re, ks)["server_granted_tokens"])
	m.cleanupAllMetrics(consumptionRecordKey{14902, "g", defaultTypeLabel})
	re.Empty(keyspaceSeriesChecked(re, ks))
	re.Empty(m.seriesRefs)
}

func TestMetricsConcurrentTermsLeaveNoOrphans(t *testing.T) {
	re := require.New(t)
	m := newMetrics()
	stop := make(chan struct{})
	var wg, flushers sync.WaitGroup
	spawn := func(f func()) {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					f()
				}
			}
		})
	}
	name := func(id uint32) string {
		return []string{fallbackKeyspaceName(id), "orphan-a", "orphan-b"}[rand.IntN(3)]
	}
	for range 6 {
		spawn(func() {
			term := m.currentTerm()
			id := uint32(14600 + rand.IntN(8))
			rm := m.getRequestMetrics(term, id, name(id), "orphan", time.Now().Add(time.Duration(rand.IntN(3))*time.Minute))
			rm.observe(requestMetricsObservation{grantedTokens: 1})
		})
	}
	spawn(func() { _, _ = prometheus.DefaultGatherer.Gather() })

	var flushMu sync.Mutex
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
		term, err := m.beginTerm(t.Context())
		re.NoError(err)
		flushers.Go(func() {
			flushMu.Lock()
			defer flushMu.Unlock()
			defer m.endTerm(term)
			m.resetFlushed()
			for range 30 {
				id := uint32(14600 + rand.IntN(8))
				ks := name(id)
				m.recordConsumption(&consumptionItem{
					keyspaceID:        id,
					keyspaceName:      ks,
					resourceGroupName: "orphan",
					isBackground:      rand.IntN(4) == 0,
					Consumption:       &rmpb.Consumption{RRU: 1},
				}, &ControllerConfig{}, time.Now())
				gm := m.getGaugeMetrics(id, ks, "orphan")
				gm.createSlotSeries()
				gm.activeSlotCountGauge.Set(1)
				m.setOrRemoveServiceLimitMetrics(id, ks, float64(rand.IntN(3)))
				for _, s := range m.getStaleConsumptionRecords(time.Now().Add(time.Duration(rand.IntN(2)) * time.Hour)) {
					m.cleanupStaleMetricsForTerm(term, s)
				}
				for _, key := range m.getUnrecordedGroups() {
					m.cleanupDeletedGroup(key)
				}
			}
		})
		time.Sleep(time.Duration(rand.IntN(6)) * time.Millisecond)
	}
	flushers.Wait()
	re.Zero(m.currentTerm())
	close(stop)
	wg.Wait()
	re.Empty(m.seriesRefs)
	re.Empty(m.requestMetricsMap)
	re.Empty(m.consumptionRecordMap)
	re.Zero(countGroupSeriesChecked(re, "orphan-a", "orphan") + countGroupSeriesChecked(re, "orphan-b", "orphan"))
	for i := range 8 {
		re.Zero(countGroupSeriesChecked(re, fallbackKeyspaceName(uint32(14600+i)), "orphan"))
	}
}
