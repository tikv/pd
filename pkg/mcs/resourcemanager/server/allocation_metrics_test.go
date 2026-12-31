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
	"math"
	"reflect"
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

	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/testutil"
)

// Gather without calling WithLabelValues, which would create missing children.
func allocationSamples(t *testing.T, key groupMetricsKey) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(grantedTokensHistogram, trickleDurationHistogram, requestCauseCounter, activeSlotCountGauge, tokenLoanGauge, slotEventsCounter)
	families, err := reg.Gather()
	require.NoError(t, err)
	out := make(map[string]float64)
	for _, f := range families {
		name := strings.TrimPrefix(f.GetName(), "resource_manager_server_")
		for _, s := range f.GetMetric() {
			lbl := make(map[string]string, len(s.GetLabel()))
			for _, lp := range s.GetLabel() {
				lbl[lp.GetName()] = lp.GetValue()
			}
			if lbl[keyspaceNameLabel] != key.keyspaceName || lbl[newResourceGroupNameLabel] != key.groupName {
				continue
			}
			switch {
			case s.GetHistogram() != nil:
				out[name+"_count"], out[name+"_sum"] = float64(s.GetHistogram().GetSampleCount()), s.GetHistogram().GetSampleSum()
			case s.GetGauge() != nil:
				out[name] = s.GetGauge().GetValue()
			case name == "slot_events_total":
				out[name+"/"+lbl[slotEventLabel]] = s.GetCounter().GetValue()
			default:
				out[name+"/"+lbl[kindLabel]+"/"+lbl[causeLabel]] = s.GetCounter().GetValue()
			}
		}
	}
	return out
}

func (m *metrics) resetTestMetrics() {
	m.resetAllocationMetrics()
	for _, tr := range m.maxPerSecTrackerMap {
		deleteLabelValues(tr.keyspaceName, tr.groupName, defaultTypeLabel)
		deleteLabelValues(tr.keyspaceName, tr.groupName, backgroundTypeLabel)
		crossAZTrafficCost.DeletePartialMatch(prometheus.Labels{keyspaceNameLabel: tr.keyspaceName, newResourceGroupNameLabel: tr.groupName})
	}
}

func flushAllocationTick(ctx context.Context, m *Manager, now time.Time) {
	m.syncAllocationMetrics(ctx, m.tokenAllocationMetricsEnabled())
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		if name, err := m.getKeyspaceNameByID(ctx, krgm.keyspaceID); err == nil {
			m.flushSlotMetrics(ctx, krgm, name, now)
		}
	}
	m.expireAllocationMetrics(ctx, now)
}

func TestRequestObservationEnvelope(t *testing.T) {
	const id, ks, group = uint32(100), "envelope", DefaultResourceGroupName
	for _, tc := range []struct {
		name             string
		values           []float64
		report           *rmpb.Consumption
		grants, obs      int
		sum              float64
		raw, deny, bg, f bool
	}{
		{"first", []float64{8}, nil, 1, 1, 8, false, false, false, false},
		{"release", []float64{0}, nil, 1, 0, 0, false, false, false, false},
		{"denied-positive", []float64{10}, nil, 1, 1, 0, false, true, false, false},
		{"mixed-zero", []float64{2, 0, 3}, nil, 3, 2, 5, false, false, false, false},
		{"multiple", []float64{2, 3}, &rmpb.Consumption{RRU: 7}, 2, 2, 5, false, false, false, false},
		{"anomaly", []float64{-1}, &rmpb.Consumption{RRU: 4}, 0, 0, 0, false, false, false, false},
		{"background", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0, 0, false, false, true, false},
		{"raw", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0, 0, true, false, false, false},
		{"invalid", []float64{2}, &rmpb.Consumption{RRU: 4}, 0, 0, 0, false, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := newCSETestService(t)
			re, m := require.New(t), svc.manager
			m.syncAllocationMetrics(t.Context(), true)
			t.Cleanup(m.metrics.resetTestMetrics)
			prepareKeyspaceName(t.Context(), re, m, keyspaceIDValue(id), ks)
			rg := m.getOrCreateKeyspaceResourceGroupManager(id, true).getMutableResourceGroup(group)
			if tc.raw {
				rg.Mode = rmpb.GroupMode_RawMode
			}
			if tc.deny {
				rg.overrideFillRateAndBurstLimit(0, 0)
			}
			items := &rmpb.TokenBucketRequest_RequestRU{}
			for _, value := range tc.values {
				items.RequestRU = append(items.RequestRU, &rmpb.RequestUnitItem{Value: value})
			}
			items.RequestRU = append(items.RequestRU, &rmpb.RequestUnitItem{Type: 99})
			stream := &singleTokenStream{ctx: t.Context(), request: &rmpb.TokenBucketsRequest{
				ClientUniqueId: 7, TargetRequestPeriodMs: 1000, Requests: []*rmpb.TokenBucketRequest{{
					KeyspaceId: keyspaceIDValue(id), ResourceGroupName: cseGroupName(id),
					IsBackground: tc.bg, IsTiflash: tc.f, ConsumptionSinceLastRequest: tc.report,
					Request: &rmpb.TokenBucketRequest_RuItems{RuItems: items},
				}},
			}}
			err := svc.AcquireTokenBuckets(stream)
			if tc.bg && tc.f {
				re.EqualError(err, "background and tiflash cannot be true at the same time")
				re.Empty(m.consumptionDispatcher)
				return
			}
			re.NoError(err)
			if tc.bg || tc.raw {
				re.Empty(stream.response.Responses)
			} else {
				re.Len(stream.response.Responses[0].GrantedRUTokens, tc.grants)
			}
			item := <-m.consumptionDispatcher
			re.Equal(tc.obs > 0, item.requests != nil)
			m.handleConsumption(t.Context(), item)
			samples := allocationSamples(t, groupMetricsKey{ks, group})
			if tc.obs == 0 {
				re.Empty(samples)
			} else {
				re.Equal([]float64{float64(tc.obs), tc.sum, float64(tc.obs)}, []float64{samples["granted_tokens_count"], samples["granted_tokens_sum"], samples["trickle_duration_ms_count"]})
				if tc.deny {
					re.Equal(1.0, samples["request_cause_total/throttling/service_limit"])
				}
			}
			if tc.report == nil {
				re.Empty(m.metrics.counterMetricsMap)
				return
			}
			re.Equal([]float64{tc.report.RRU, tc.report.RRU}, []float64{rg.RUConsumption.RRU, m.ruCollector.keyspaceRUMetering[ks].oltpRU})
			re.Len(m.metrics.counterMetricsMap, 1)
			for _, cm := range m.metrics.counterMetricsMap {
				re.Equal(tc.report.RRU, promtestutil.ToFloat64(cm.RRUMetrics))
			}
		})
	}
}

func TestRequestLimitInEffect(t *testing.T) {
	core, entries := observer.New(zap.DebugLevel)
	logger, props, err := log.InitLogger(&log.Config{Level: "debug"}, zap.WrapCore(func(zapcore.Core) zapcore.Core { return core }))
	require.NoError(t, err)
	t.Cleanup(log.ReplaceGlobals(logger, props))
	for _, tc := range []struct {
		name                                    string
		limit, high, demand                     float64
		fillRate                                uint64
		burst, oBurst                           int64
		oFill, bal, avail, ask, grant, reserved float64
		gLim, sLim, gTrk, sTrk                  bool
	}{
		{"default", 100, 0, 200, UnlimitedRate, UnlimitedBurstLimit, -2, -2, 0, 500, 300, 100, 0, false, true, false, true},
		{"priority-zero", 100, 100, 100, 100, 200, -2, -2, 0, 500, 80, 0, 0, false, true, false, true},
		{"equal-override", 100, 0, 100, 100, 100, -2, -2, 0, 500, 300, 100, 0, false, true, false, true},
		{"fill-rate-override-only", 0, 0, 50, 100, 200, -1, 40, 0, 0, 300, 80, 0, false, true, false, true},
		{"unlimited-burst-override-only", 0, 0, 50, UnlimitedRate, UnlimitedBurstLimit, 40, -1, 0, 0, 100, 100, 0, false, false, false, false},
		{"group-only", 0, 0, 50, 100, 300, -2, -2, 0, 0, 300, 200, 0, true, false, true, false},
		{"direct", 1000, 0, 50, 100, 300, -2, -2, 100, 20, 80, 20, 60, false, true, false, true},
		{"both", 1000, 0, 50, 100, 300, -2, -2, 0, 20, 300, 20, 180, true, true, true, true},
		{"floor-only", 1000, 0, 50, 100, 300, -2, -2, 100, 500, 80, 80, 0, false, false, false, true},
		{"unconstrained", 1000000, 0, 50, 100, -1, -2, -2, 100, 100, 10, 10, 0, false, false, false, false},
		{"release", 100, 0, 100, 100, 100, -2, -2, 100, 0, 0, 0, 0, false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re, now := require.New(t), time.Now()
			k := newKeyspaceResourceGroupManager(1, nil)
			add := func(name string, prio uint32, demand float64, rate uint64, burst int64) *ResourceGroup {
				rg := FromProtoResourceGroup(newTestResourceGroup(name, prio, rate, burst))
				k.groups[name] = rg
				rt := k.getOrCreateGroupRUTracker(name).getOrCreateRUTracker(1)
				rt.initialized, rt.lastEMA, rt.lastSampleTime = true, demand, now
				return rg
			}
			if tc.high > 0 {
				add("high", 16, tc.high, 100, 100)
			}
			rg := add(tc.name, 1, tc.demand, tc.fillRate, tc.burst)
			k.setServiceLimitFromStorage(tc.limit)
			k.conciliateFillRates()
			if tc.oFill != -2 || tc.oBurst != -2 {
				rg.overrideFillRateAndBurstLimit(tc.oFill, tc.oBurst)
			}
			sl := k.getServiceLimiter()
			sl.AvailableTokens, sl.LastUpdate = tc.avail, now
			ru := rg.RUSettings.RU
			ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, tc.bal
			res, obs := rg.requestRUWithObservation(now, tc.ask, 1000, 1, k.getGroupRUTracker(tc.name), sl, true)
			re.Equal([]float64{tc.grant, tc.reserved}, []float64{res.GetGrantedTokens().GetTokens(), ru.reservedServiceTokens})
			re.Equal([]bool{tc.gLim, tc.sLim, tc.gTrk, tc.sTrk}, []bool{obs.groupLimited, obs.serviceLimited, obs.groupTrickled, obs.serviceTrickled})
			re.Equal(res.GetTrickleTimeMs(), obs.trickleTimeMs)
			logs := entries.FilterMessage("resource group token request is constrained").FilterField(zap.String("resource-group", tc.name)).All()
			if tc.sLim || tc.gLim || tc.gTrk || tc.sTrk {
				re.Len(logs, 1)
				re.Equal(tc.sLim, logs[0].ContextMap()["service-limited"])
			} else {
				re.Empty(logs)
			}
		})
	}

	// Sustained 100 RU/s demand under a 40 RU/s service limit attributes only to service_limit.
	t.Run("sustained-service-limit", func(t *testing.T) {
		for _, limit := range []float64{0, 40} {
			re, limited := require.New(t), limit > 0
			k := newKeyspaceResourceGroupManager(100, storage.NewStorageWithMemoryBackend())
			re.NoError(k.addResourceGroup(newTestResourceGroup("g", 1, 100, 1000)))
			k.setServiceLimit(limit)
			rg, tracker, now := k.getMutableResourceGroup("g"), k.getOrCreateGroupRUTracker("g"), time.Now().Add(5*time.Second)
			for range 120 {
				tracker.sample(1, now, 500)
				_, obs := rg.requestRUWithObservation(now, 500, 5000, 1, tracker, k.getServiceLimiter(), true)
				re.Equal([]bool{false, limited, false, limited}, []bool{obs.groupLimited, obs.serviceLimited, obs.groupTrickled, obs.serviceTrickled})
				for range 5 {
					k.conciliateFillRates()
				}
				now = now.Add(5 * time.Second)
			}
		}
	})
}

func TestAllocationRoundingAndSlotLoan(t *testing.T) {
	re, now := require.New(t), time.Now()
	mkRG := func(name string, rate uint64, burst int64, bal float64) (*ResourceGroup, *GroupTokenBucket) {
		rg := FromProtoResourceGroup(newTestResourceGroup(name, 1, rate, burst))
		rg.RUSettings.RU.init(now)
		rg.RUSettings.RU.Tokens = bal
		return rg, rg.RUSettings.RU
	}
	const ask = 42.975
	for _, clip := range []bool{false, true} {
		rg, ru := mkRG("rounding", 100, 300, 100.0/178)
		var sl *serviceLimiter
		if clip {
			sl = newServiceLimiter(1, 100, nil)
			sl.AvailableTokens, sl.LastUpdate = 20, now
		}
		res, obs := rg.requestRUWithObservation(now, ask, 1000, 1, nil, sl, true)
		re.Equal([]bool{false, clip}, []bool{obs.groupLimited, obs.serviceLimited})
		re.Equal(math.Nextafter(ask, 0), res.GetGrantedTokens().GetTokens()+ru.reservedServiceTokens)
	}
	for _, tc := range []struct{ balance, ask, limit float64 }{{0.593, 42.975, 8.595}, {0.7, 2.9, 0.58}} {
		rg, ru := mkRG("upward", 100, 300, tc.balance)
		sl := newServiceLimiter(1, tc.limit, nil)
		sl.AvailableTokens, sl.LastUpdate = tc.limit*serviceLimiterBurstFactor, now
		res, obs := rg.requestRUWithObservation(now, tc.ask, 1000, 1, nil, sl, true)
		re.Equal(tc.ask, res.GetGrantedTokens().GetTokens())
		re.Equal([]bool{false, false, true}, []bool{obs.serviceLimited, obs.groupLimited, obs.serviceTrickled})
		re.Positive(ru.reservedServiceTokens)
	}
	short := 0
	for i := range 2000 {
		rg := FromProtoResourceGroup(newTestResourceGroup("g", 1, 1000, 2000))
		rg.RequestRU(now, 1, 1000, 1, nil, nil)
		rg.RUSettings.RU.Tokens = 0.1 + float64(i)*0.37
		req := rg.RUSettings.RU.Tokens + 0.3 + float64(i%97)*1.13
		if _, obs := rg.requestRUWithObservation(now, req, 1000, 1, nil, nil, true); obs.grantedTokens < req {
			short++
			re.False(obs.groupLimited)
		}
	}
	re.Positive(short)

	// Loan sums only negative slot capacities; getSlotMetrics hides silent slots read-only.
	group, ru := mkRG("loan", 10, 100, 0)
	for id, capVal := range []float64{-1e16, -1, 25} {
		ru.tokenSlots[uint64(id)] = &tokenSlot{lastReqTime: now, curTokenCapacity: capVal}
	}
	ru.request(now, 0, 1000, 0)
	re.Equal([]float64{1, 2}, []float64{group.getSlotMetrics(now).TokenLoan, float64(group.getSlotMetrics(now).SlotCount)})
	ru.tokenSlots[1].lastReqTime = now.Add(-slotExpireTimeout - time.Second)
	ru.request(now, 0, 1000, 99)
	re.Equal([]float64{0, 1}, []float64{group.getSlotMetrics(now).TokenLoan, float64(group.getSlotMetrics(now).SlotCount)})
	re.Equal([]uint64{1, 1}, []uint64{ru.slotsDeleted, ru.slotsExpired})
	ru.request(now, 100, 1000, 2)
	re.Positive(group.getSlotMetrics(now).TokenLoan)
	ru.resetLoan()
	re.Zero(group.getSlotMetrics(now).TokenLoan)
	ru.request(now, 100, 1000, 2)
	group.overrideFillRateAndBurstLimit(0, 0)
	ru.request(now, 100, 1000, 2)
	re.Zero(group.getSlotMetrics(now).TokenLoan)

	rg, sru := mkRG("silent", 5000, 0, 0)
	rg.RequestRU(now, 10000, 1000, 1, nil, nil)
	re.Equal([]float64{10000, 0}, []float64{rg.getSlotMetrics(now).TokenLoan, float64(rg.getSlotMetrics(now.Add(slotExpireTimeout)).SlotCount)})
	sru.tokenSlots[1].lastReqTime = now.Add(-11 * time.Minute)
	re.Equal(5000.0, rg.RequestRU(now.Add(11*time.Minute), 10000, 1000, 1, nil, nil).GetGrantedTokens().GetTokens())
	re.Equal(-15000.0, sru.tokenSlots[1].curTokenCapacity)
	c, d, e := rg.drainSlotEvents()
	re.Equal([]uint64{1, 0, 0}, []uint64{c, d, e})
}

type allocationStorage struct {
	storage.Storage
	reads atomic.Int64
	fail  atomic.Bool
}

func (s *allocationStorage) RunInTxn(ctx context.Context, fn func(kv.Txn) error) error {
	s.reads.Add(1)
	if s.fail.Load() {
		return context.DeadlineExceeded
	}
	return s.Storage.RunInTxn(ctx, fn)
}

func TestAllocationMetricsExpiry(t *testing.T) {
	ctx, re, m := t.Context(), require.New(t), prepareManager()
	t.Cleanup(m.metrics.resetTestMetrics)
	store := &allocationStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	addGroup := func(ksID uint32, ksName, name string) *ResourceGroup {
		m.updateKeyspaceNameLookup(ksID, ksName)
		g := FromProtoResourceGroup(newTestResourceGroup(name, 1, 100, 200))
		m.getOrCreateKeyspaceResourceGroupManager(ksID, false).groups[name] = g
		return g
	}
	tick := func(ts time.Time) { flushAllocationTick(ctx, m, ts) }
	key := groupMetricsKey{"slot-lifetime", "g"}
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(123), key.keyspaceName)
	group := addGroup(123, key.keyspaceName, key.groupName)
	now := time.Now()
	tick(now)
	re.Empty(m.metrics.allocationMetricsMap)

	// Lazy bind, 10m silent zeroing, and 20m boundary survival before cleanUpMetrics.
	reqItem := &consumptionItem{keyspaceID: 123, resourceGroupName: key.groupName}
	reqItem.addRequest(requestMetricsObservation{grantedTokens: 1, groupLimited: true})
	m.handleConsumption(ctx, reqItem)
	now = m.metrics.allocationMetricsMap[key].lastObserved
	group.RequestRU(now, 10, 1000, 1, nil, nil)
	tick(now)
	s := allocationSamples(t, key)
	re.Len(s, 10)
	re.Equal(1.0, s["request_cause_total/throttling/group_fill_rate_or_burst"])
	tick(now.Add(11 * time.Minute))
	re.Zero(allocationSamples(t, key)["active_slot_count"])
	old := &consumptionItem{keyspaceID: 123, keyspaceName: key.keyspaceName, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{RRU: 1}}
	m.metrics.recordConsumption(old, m.GetControllerConfig(), now.Add(-time.Hour))
	fresh := now.Add(21 * time.Minute)
	group.RequestRU(fresh, 10, 1000, 2, nil, nil)
	m.cleanUpMetrics(ctx)
	tick(fresh)
	s = allocationSamples(t, key)
	re.NotContains(s, "granted_tokens_count")
	re.Equal([]float64{2, 1}, []float64{s["slot_events_total/created"], s["active_slot_count"]})
	// Active TP does not pin silent slots; create+release drains once and expires after 20m.
	m.handleConsumption(ctx, reqItem)
	m.handleConsumption(ctx, &consumptionItem{keyspaceID: 123, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{}})
	tick(fresh.Add(21 * time.Minute))
	re.Empty(allocationSamples(t, key))
	group.RequestRU(fresh, 1, 1000, 3, nil, nil)
	group.RequestRU(fresh, 0, 1000, 3, nil, nil)
	tick(fresh.Add(22 * time.Minute))
	tick(fresh.Add(23 * time.Minute))
	s = allocationSamples(t, key)
	re.Equal([]float64{1, 1}, []float64{s["slot_events_total/created"], s["slot_events_total/deleted"]})
	tick(fresh.Add(43 * time.Minute))
	re.Empty(allocationSamples(t, key))
	// Shared keyspace name: idle old ID must not overwrite active new ID.
	t2 := fresh.Add(44 * time.Minute)
	addGroup(124, key.keyspaceName, key.groupName).RequestRU(t2, 10, 1000, 1, nil, nil)
	for _, id := range []uint32{124, 123} {
		m.flushSlotMetrics(ctx, m.getKeyspaceResourceGroupManager(id), key.keyspaceName, t2)
	}
	m.expireAllocationMetrics(ctx, t2)
	re.Equal(1.0, allocationSamples(t, key)["active_slot_count"])
	delete(m.krgms, 124)
	// Outage/canceled tick preserves live slots; rename drops old-name slots; delete clears even during outage.
	t3, later := t2.Add(time.Second), t2.Add(time.Hour)
	group.RequestRU(t3, 10, 1000, 4, nil, nil)
	tick(t3)
	delete(m.keyspaceNameLookup, 123)
	store.fail.Store(true)
	group.RequestRU(later, 2, 1000, 5, nil, nil)
	tick(later)
	re.Equal(2.0, allocationSamples(t, key)["slot_events_total/created"])
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	store.fail.Store(false)
	flushAllocationTick(canceled, m, later)
	re.Equal(2.0, allocationSamples(t, key)["slot_events_total/created"])
	tick(later)
	re.Equal(3.0, allocationSamples(t, key)["slot_events_total/created"])
	renamedKey := groupMetricsKey{key.keyspaceName + "-renamed", key.groupName}
	m.updateKeyspaceNameLookup(123, renamedKey.keyspaceName)
	tick(later.Add(time.Second))
	re.Empty(allocationSamples(t, key))
	re.Equal(1.0, allocationSamples(t, renamedKey)["active_slot_count"])
	k := m.getKeyspaceResourceGroupManager(123)
	k.groups[group.Name] = FromProtoResourceGroup(newTestResourceGroup(group.Name, 1, 100, 200))
	tick(later.Add(2 * time.Second))
	re.Zero(allocationSamples(t, renamedKey)["active_slot_count"])
	m.handleConsumption(ctx, reqItem)
	reqNow := m.metrics.allocationMetricsMap[renamedKey].lastObserved
	delete(m.keyspaceNameLookup, 123)
	store.fail.Store(true)
	delete(k.groups, group.Name)
	tick(reqNow.Add(time.Second))
	re.Empty(allocationSamples(t, renamedKey))
	re.Empty(m.metrics.allocationMetricsMap)
}

type endingContext struct {
	context.Context
	calls int
}

func (c *endingContext) Err() error {
	if c.calls--; c.calls < 0 {
		return context.Canceled
	}
	return nil
}

func TestAllocationSwitchAndLifecycle(t *testing.T) {
	re, ctx := require.New(t), t.Context()
	svc, _ := newCSETestService(t)
	m := svc.manager
	t.Cleanup(m.metrics.resetTestMetrics)
	store := &allocationStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	re.LessOrEqual(reflect.TypeFor[consumptionItem]().Size(), uintptr(64))

	acquire := func(id uint32) error {
		return svc.AcquireTokenBuckets(&singleTokenStream{ctx: ctx, request: &rmpb.TokenBucketsRequest{
			ClientUniqueId: 1, TargetRequestPeriodMs: 1000, Requests: []*rmpb.TokenBucketRequest{{
				KeyspaceId: keyspaceIDValue(id), ResourceGroupName: DefaultResourceGroupName,
				Request: &rmpb.TokenBucketRequest_RuItems{RuItems: &rmpb.TokenBucketRequest_RequestRU{RequestRU: []*rmpb.RequestUnitItem{{Value: 10}}}},
			}},
		}})
	}
	// Default off: zero storage reads on dropped observations; cached name keeps RU accounting on outage.
	key := groupMetricsKey{"switch-lifecycle", DefaultResourceGroupName}
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(120), key.keyspaceName)
	group := m.getOrCreateKeyspaceResourceGroupManager(120, true).getMutableResourceGroup(key.groupName)
	re.NoError(acquire(120))
	item := <-m.consumptionDispatcher
	re.Nil(item.requests)
	_, err := m.GetKeyspaceIDByName(ctx, key.keyspaceName)
	re.NoError(err)
	before, now := store.reads.Load(), time.Now()
	m.handleConsumption(ctx, item)
	dropped := &consumptionItem{keyspaceID: 999, resourceGroupName: key.groupName}
	dropped.addRequest(requestMetricsObservation{groupLimited: true})
	m.handleConsumption(ctx, dropped)
	store.fail.Store(true)
	for _, ru := range []float64{30, 1} {
		report := &consumptionItem{keyspaceID: 120, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{RRU: ru}}
		report.addRequest(requestMetricsObservation{serviceLimited: true})
		m.handleConsumption(ctx, report)
	}
	re.Equal(before, store.reads.Load())
	re.Equal(31.0, group.RUConsumption.RRU)
	re.Empty(allocationSamples(t, key))
	// Canceled sync keeps events; enable discards old events; disable clears 6 families only.
	store.fail.Store(false)
	m.syncAllocationMetrics(&endingContext{Context: ctx, calls: 2}, true)
	re.True(!m.metrics.allocationEnabled.Load() && group.getSlotMetrics(now).HasEvents)
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	flushAllocationTick(ctx, m, now)
	re.Equal([]float64{1, 0}, []float64{allocationSamples(t, key)["active_slot_count"], allocationSamples(t, key)["slot_events_total/created"]})
	store.fail.Store(true)
	bad := &consumptionItem{keyspaceID: 121, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{RRU: 5}}
	bad.addRequest(requestMetricsObservation{grantedTokens: 1})
	m.handleConsumption(ctx, bad)
	re.Len(m.ruCollector.keyspaceRUMetering, 1)
	store.fail.Store(false)
	obsItem := &consumptionItem{keyspaceID: 120, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{RRU: 7}}
	obsItem.addRequest(requestMetricsObservation{groupLimited: true, serviceLimited: true, serviceTrickled: true, groupTrickled: true})
	m.handleConsumption(ctx, obsItem)
	re.Len(allocationSamples(t, key), 13)
	m.syncAllocationMetrics(ctx, false)
	re.Empty(allocationSamples(t, key))
	re.Equal(38.0, m.ruCollector.keyspaceRUMetering[key.keyspaceName].oltpRU)
	// Live Init handover starting already enabled preserves initial slot creation and dynamic toggle.
	m.flushMu.Lock()
	release := sync.OnceFunc(m.flushMu.Unlock)
	t.Cleanup(m.close)
	defer release()
	re.NoError(m.Init(ctx))
	re.False(m.metrics.allocationEnabled.Load())
	re.NoError(acquire(120))
	release()
	testutil.Eventually(re, m.metrics.allocationEnabled.Load)
	re.NoError(acquire(120))
	testutil.Eventually(re, func() bool {
		s := allocationSamples(t, key)
		return s["granted_tokens_count"] == 1 && s["slot_events_total/created"] == 1
	})
	var wg sync.WaitGroup
	var firstErr atomic.Value
	workerCtx, stopWorkers := context.WithCancel(ctx)
	defer func() { stopWorkers(); wg.Wait() }()
	for range 4 {
		wg.Go(func() {
			for workerCtx.Err() == nil {
				if err := acquire(120); err != nil {
					firstErr.CompareAndSwap(nil, err)
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "false"))
	testutil.Eventually(re, func() bool { return !m.metrics.allocationEnabled.Load() && len(allocationSamples(t, key)) == 0 })
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	testutil.Eventually(re, func() bool {
		s := allocationSamples(t, key)
		return m.metrics.allocationEnabled.Load() && s["active_slot_count"] == 1 && s["granted_tokens_count"] >= 1
	})
	stopWorkers()
	wg.Wait()
	re.Nil(firstErr.Load())
	m.close()
	re.Empty(allocationSamples(t, key))
}
