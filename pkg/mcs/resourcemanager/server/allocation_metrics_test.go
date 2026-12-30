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
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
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
	reg.MustRegister(grantedTokensHistogram, trickleDurationHistogram, requestCauseCounter,
		activeSlotCountGauge, tokenLoanGauge, slotEventsCounter)
	families, err := reg.Gather()
	require.NoError(t, err)
	out := make(map[string]float64)
	for _, f := range families {
		for _, sample := range f.GetMetric() {
			labels := make(map[string]string)
			for _, label := range sample.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels[keyspaceNameLabel] != key.keyspaceName || labels[newResourceGroupNameLabel] != key.groupName {
				continue
			}
			name := strings.TrimPrefix(f.GetName(), "resource_manager_server_")
			switch {
			case sample.GetHistogram() != nil:
				out[name+"_count"] = float64(sample.GetHistogram().GetSampleCount())
				out[name+"_sum"] = sample.GetHistogram().GetSampleSum()
			case sample.GetGauge() != nil:
				out[name] = sample.GetGauge().GetValue()
			case name == "slot_events_total":
				out[name+"/"+labels[slotEventLabel]] = sample.GetCounter().GetValue()
			default:
				out[name+"/"+labels[kindLabel]+"/"+labels[causeLabel]] = sample.GetCounter().GetValue()
			}
		}
	}
	return out
}

func enableAllocation(m *Manager) {
	m.syncAllocationMetrics(context.Background(), true)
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
			enableAllocation(m)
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
			re.Equal(tc.obs > 0, item.requests != nil)
			re.Empty(m.metrics.allocationMetricsMap)
			m.handleConsumption(t.Context(), item)
			samples := allocationSamples(t, groupMetricsKey{ks, group})
			if tc.obs == 0 {
				re.Empty(samples)
			} else {
				re.Equal(float64(tc.obs), samples["granted_tokens_count"])
				re.Equal(tc.sum, samples["granted_tokens_sum"])
				re.Equal(float64(tc.obs), samples["trickle_duration_ms_count"])
				if tc.name == "first" {
					re.Len(samples, 4)
					re.Zero(samples["trickle_duration_ms_sum"])
				}
			}
			if tc.report == nil {
				re.Empty(m.metrics.counterMetricsMap)
				re.Empty(m.metrics.maxPerSecTrackerMap)
				re.Empty(m.metrics.ruTimeline.groups)
				re.Empty(m.ruCollector.Aggregate())
				re.Empty(m.metrics.consumptionRecordMap)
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

func TestRequestLimitInEffect(t *testing.T) {
	core, entries := observer.New(zap.DebugLevel)
	logger, props, err := log.InitLogger(&log.Config{Level: "debug"}, zap.WrapCore(func(zapcore.Core) zapcore.Core { return core }))
	require.NoError(t, err)
	t.Cleanup(log.ReplaceGlobals(logger, props))
	for _, tc := range []struct {
		name                                                         string
		limit, high, demand                                          float64
		fillRate                                                     uint64
		burst                                                        int64
		overrideFill                                                 float64
		overrideBurst                                                int64
		balance, available, ask, grant, reserved                     float64
		groupLimited, serviceLimited, groupTrickled, serviceTrickled bool
	}{
		{"default", 100, 0, 200, UnlimitedRate, UnlimitedBurstLimit, -2, -2, 0, 500, 300, 100, 0, false, true, false, true},
		{"priority-partial", 100, 60, 100, 100, 200, -2, -2, 0, 500, 80, 40, 0, false, true, false, true},
		{"priority-zero", 100, 100, 100, 100, 200, -2, -2, 0, 500, 80, 0, 0, false, true, false, true},
		{"equal-override", 100, 0, 100, 100, 100, -2, -2, 0, 500, 300, 100, 0, false, true, false, true},
		{"burst-override", 150, 0, 250, 100, 300, -2, -2, 0, 750, 300, 200, 0, false, true, false, true},
		{"fill-rate-override-only", 0, 0, 50, 100, 200, 40, -1, 0, 0, 300, 80, 0, false, true, false, true},
		{"unlimited-burst-override-only", 0, 0, 50, UnlimitedRate, UnlimitedBurstLimit, -1, 40, 0, 0, 100, 100, 0, false, false, false, false},
		{"group-only", 0, 0, 50, 100, 300, -2, -2, 0, 0, 300, 200, 0, true, false, true, false},
		{"direct", 1000, 0, 50, 100, 300, -2, -2, 100, 20, 80, 20, 60, false, true, false, true},
		{"both", 1000, 0, 50, 100, 300, -2, -2, 0, 20, 300, 20, 180, true, true, true, true},
		{"floor-only", 1000, 0, 50, 100, 300, -2, -2, 100, 500, 80, 80, 0, false, false, false, true},
		{"unconstrained", 1000000, 0, 50, 100, -1, -2, -2, 100, 100, 10, 10, 0, false, false, false, false},
		{"release", 100, 0, 100, 100, 100, -2, -2, 100, 0, 0, 0, 0, false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			now := time.Now()
			k := newKeyspaceResourceGroupManager(1, nil)
			add := func(name string, priority uint32, demand float64, fillRate uint64, burst int64) *ResourceGroup {
				rg := &ResourceGroup{Name: name, Priority: priority, Mode: rmpb.GroupMode_RUMode,
					RUSettings: NewRequestUnitSettings(name, &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: fillRate, BurstLimit: burst}})}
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
			if tc.overrideFill != -2 || tc.overrideBurst != -2 {
				rg.overrideFillRateAndBurstLimit(tc.overrideFill, tc.overrideBurst)
			}
			sl := k.getServiceLimiter()
			sl.AvailableTokens, sl.LastUpdate = tc.available, now
			ru := rg.RUSettings.RU
			ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, tc.balance
			result, obs := rg.requestRUWithObservation(now, tc.ask, 1000, 1, k.getGroupRUTracker(tc.name), sl, true)
			re.NotNil(result)
			re.Equal(tc.grant, result.GetGrantedTokens().GetTokens())
			re.Equal(tc.grant, obs.grantedTokens)
			re.Equal(tc.reserved, ru.reservedServiceTokens)
			re.Equal(tc.groupLimited, obs.groupLimited)
			re.Equal(tc.serviceLimited, obs.serviceLimited)
			re.Equal(tc.groupTrickled, obs.groupTrickled)
			re.Equal(tc.serviceTrickled, obs.serviceTrickled)
			re.Equal(result.GetTrickleTimeMs(), obs.trickleTimeMs)
			if tc.name == "priority-zero" {
				re.Zero(ru.overrideFillRate)
				re.Zero(ru.overrideBurstLimit)
				re.Equal(int64(1000), obs.trickleTimeMs)
			}
			logs := entries.FilterMessage("resource group token request is constrained").FilterField(zap.String("resource-group", tc.name)).All()
			if tc.serviceLimited || tc.groupLimited || tc.groupTrickled || tc.serviceTrickled {
				re.Len(logs, 1)
				fields := logs[0].ContextMap()
				re.Equal(tc.groupLimited, fields["group-limited"])
				re.Equal(tc.serviceLimited, fields["service-limited"])
				re.Equal(tc.groupTrickled, fields["group-trickled"])
				re.Equal(tc.serviceTrickled, fields["service-trickled"])
			} else {
				re.Empty(logs)
			}
		})
	}
}

// The group asks for 500 RU every 5s, matching its 100 RU/s fill rate. A 40 RU/s
// service limit shapes its balance, and that must not be blamed on the group.
func TestServiceLimitIsNotBlamedOnGroup(t *testing.T) {
	for _, tc := range []struct {
		serviceLimit                  float64
		serviceLimited, serviceTrickl bool
	}{
		{0, false, false},
		{40, true, true},
	} {
		re := require.New(t)
		krgm := newKeyspaceResourceGroupManager(100, storage.NewStorageWithMemoryBackend())
		re.NoError(krgm.addResourceGroup(newTestResourceGroup("g", 1, 100, 1000)))
		krgm.setServiceLimit(tc.serviceLimit)
		rg, tracker := krgm.getMutableResourceGroup("g"), krgm.getOrCreateGroupRUTracker("g")
		now := time.Now().Add(5 * time.Second)
		for i := range 120 {
			tracker.sample(1, now, 500)
			_, obs := rg.requestRUWithObservation(now, 500, 5000, 1, tracker, krgm.getServiceLimiter(), true)
			re.False(obs.groupLimited, "service limit %v request %d", tc.serviceLimit, i)
			re.False(obs.groupTrickled, "service limit %v request %d", tc.serviceLimit, i)
			re.Equal(tc.serviceLimited, obs.serviceLimited, "service limit %v request %d", tc.serviceLimit, i)
			re.Equal(tc.serviceTrickl, obs.serviceTrickled, "service limit %v request %d", tc.serviceLimit, i)
			for range 5 {
				krgm.conciliateFillRates()
			}
			now = now.Add(5 * time.Second)
		}
	}
}

func TestAllocationRoundingDoesNotChangeAccounting(t *testing.T) {
	re := require.New(t)
	now := time.Now()
	// Exact mixed balance + loan rounding case: tolerance affects only observation.
	const ask = 42.975
	for _, clip := range []bool{false, true} {
		rg := FromProtoResourceGroup(newTestResourceGroup("rounding", 1, 100, 300))
		ru := rg.RUSettings.RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 100.0/178
		var sl *serviceLimiter
		if clip {
			sl = newServiceLimiter(1, 100, nil)
			sl.AvailableTokens, sl.LastUpdate = 20, now
		}
		result, obs := rg.requestRUWithObservation(now, ask, 1000, 1, nil, sl, true)
		re.False(obs.groupLimited)
		re.Equal(clip, obs.serviceLimited)
		re.Equal(result.GetGrantedTokens().GetTokens(), obs.grantedTokens)
		re.Equal(math.Nextafter(ask, 0), obs.grantedTokens+ru.reservedServiceTokens)
	}
	// Upward bucket rounding clipped back to the exact ask by service limiter must not count as throttled.
	for _, tc := range []struct {
		balance, ask, limit float64
	}{
		{0.593, 42.975, 8.595},
		{0.7, 2.9, 0.58},
	} {
		rg := FromProtoResourceGroup(newTestResourceGroup("upward-round", 1, 100, 300))
		ru := rg.RUSettings.RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, tc.balance
		sl := newServiceLimiter(1, tc.limit, nil)
		sl.AvailableTokens, sl.LastUpdate = tc.limit*serviceLimiterBurstFactor, now
		result, obs := rg.requestRUWithObservation(now, tc.ask, 1000, 1, nil, sl, true)
		re.Equal(tc.ask, result.GetGrantedTokens().GetTokens())
		re.Equal(tc.ask, obs.grantedTokens)
		re.False(obs.serviceLimited)
		re.False(obs.groupLimited)
		re.True(obs.serviceTrickled)
		re.Positive(ru.reservedServiceTokens)
	}
	// Sweep 2,000 full grants that combine balance and loan.
	short := 0
	for i := range 2000 {
		rg := FromProtoResourceGroup(newTestResourceGroup("g", 1, 1000, 2000))
		rg.RequestRU(now, 1, 1000, 1, nil, nil)
		rg.RUSettings.RU.Tokens = 0.1 + float64(i)*0.37
		required := rg.RUSettings.RU.Tokens + 0.3 + float64(i%97)*1.13
		_, obs := rg.requestRUWithObservation(now, required, 1000, 1, nil, nil, true)
		if obs.grantedTokens < required {
			short++
		}
		re.False(obs.groupLimited, "required %v granted %v", required, obs.grantedTokens)
	}
	re.Positive(short)
}

func TestSlotLoanSnapshotAndReadOnly(t *testing.T) {
	re := require.New(t)
	now := time.Now()
	group := &ResourceGroup{RUSettings: NewRequestUnitSettings("loan", &rmpb.TokenBucket{
		Settings: &rmpb.TokenLimitSettings{FillRate: 10, BurstLimit: 100},
	})}
	ru := group.RUSettings.RU
	ru.init(now)
	ru.Tokens = 0
	// A positive balance cannot repay another client's loan. Removing a
	// large debt must not lose a small debt to floating-point cancellation.
	for id, capacity := range []float64{-1e16, -1, 25} {
		ru.tokenSlots[uint64(id)] = &tokenSlot{lastReqTime: now, curTokenCapacity: capacity}
	}
	ru.request(now, 0, 1000, 0)
	re.Equal(1.0, group.getSlotMetrics(now).TokenLoan)
	re.Equal(2, group.getSlotMetrics(now).SlotCount)
	ru.tokenSlots[1].lastReqTime = now.Add(-slotExpireTimeout - time.Second)
	ru.request(now, 0, 1000, 99)
	re.Equal(1, group.getSlotMetrics(now).SlotCount)
	re.Zero(group.getSlotMetrics(now).TokenLoan)
	re.Equal(uint64(1), ru.slotsDeleted)
	re.Equal(uint64(1), ru.slotsExpired)

	ru.request(now, 100, 1000, 2)
	re.Positive(group.getSlotMetrics(now).TokenLoan)
	ru.resetLoan()
	re.Zero(group.getSlotMetrics(now).TokenLoan)
	ru.request(now, 100, 1000, 2)
	re.Positive(group.getSlotMetrics(now).TokenLoan)
	group.overrideFillRateAndBurstLimit(0, 0)
	ru.request(now, 100, 1000, 2)
	re.Zero(group.getSlotMetrics(now).TokenLoan)

	// Silent slots are hidden from getSlotMetrics without mutating allocator state.
	rg := FromProtoResourceGroup(newTestResourceGroup("silent", 1, 5000, 0))
	sru := rg.RUSettings.RU
	sru.init(now)
	sru.Tokens = 0
	rg.RequestRU(now, 10000, 1000, 1, nil, nil)
	re.Equal(10000.0, rg.getSlotMetrics(now).TokenLoan)
	re.Zero(rg.getSlotMetrics(now.Add(slotExpireTimeout)).SlotCount)
	re.Equal(-10000.0, sru.tokenSlots[1].curTokenCapacity)
	sru.tokenSlots[1].lastReqTime = now.Add(-11 * time.Minute)
	grant := rg.RequestRU(now.Add(11*time.Minute), 10000, 1000, 1, nil, nil)
	re.Equal(5000.0, grant.GetGrantedTokens().GetTokens())
	re.Equal(-15000.0, sru.tokenSlots[1].curTokenCapacity)
	created, deleted, expired := rg.drainSlotEvents()
	re.Equal(uint64(1), created)
	re.Zero(deleted)
	re.Zero(expired)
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

// BenchmarkAcquireTokenBucketsAllocationOff also runs unchanged on the merge base.
func BenchmarkAcquireTokenBucketsAllocationOff(b *testing.B) {
	m := prepareManager()
	m.srv = &testBasicServer{}
	svc := &Service{ctx: b.Context(), manager: m}
	m.getOrCreateKeyspaceResourceGroupManager(100, true)
	for _, clients := range []uint64{1, 64} {
		b.Run(strconv.FormatUint(clients, 10), func(b *testing.B) {
			req := &rmpb.TokenBucketsRequest{TargetRequestPeriodMs: 1000, Requests: []*rmpb.TokenBucketRequest{{
				KeyspaceId: keyspaceIDValue(100), ResourceGroupName: DefaultResourceGroupName,
				Request: &rmpb.TokenBucketRequest_RuItems{RuItems: &rmpb.TokenBucketRequest_RequestRU{
					RequestRU: []*rmpb.RequestUnitItem{{Value: 10}},
				}},
			}}}
			stream := &singleTokenStream{ctx: b.Context()}
			b.ReportAllocs()
			var id uint64
			for b.Loop() {
				id = id%clients + 1
				req.ClientUniqueId = id
				stream.request = req
				if err := svc.AcquireTokenBuckets(stream); err != nil {
					b.Fatal(err)
				}
				<-m.consumptionDispatcher
			}
		})
	}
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

func TestAllocationOffAndStorageOutage(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	key := groupMetricsKey{"allocation-off", DefaultResourceGroupName}
	svc, _ := newCSETestService(t)
	m := svc.manager
	t.Cleanup(m.metrics.resetAll)
	store := &allocationStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	m.syncAllocationMetrics(ctx, false)
	re.False(m.metrics.allocationEnabled.Load())
	re.LessOrEqual(reflect.TypeFor[consumptionItem]().Size(), uintptr(64))
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(120), key.keyspaceName)
	k := m.getOrCreateKeyspaceResourceGroupManager(120, true)
	group := k.getMutableResourceGroup(key.groupName)
	resp, err := acquireOneToken(svc, 120, key.groupName)
	re.NoError(err)
	re.Len(resp.Responses[0].GrantedRUTokens, 1)
	item := <-m.consumptionDispatcher
	re.Nil(item.requests)
	before := store.reads.Load()
	m.handleConsumption(ctx, item)
	re.Equal(before, store.reads.Load())
	re.Equal(1, group.getSlotMetrics(time.Now()).SlotCount)

	// A disabled flusher drops a queued observation without reading storage.
	dropped := &consumptionItem{keyspaceID: 999, resourceGroupName: key.groupName}
	dropped.addRequest(requestMetricsObservation{groupLimited: true})
	m.handleConsumption(ctx, dropped)
	re.Equal(before, store.reads.Load())

	// A cached name keeps RU accounting and rolling peak complete during a
	// storage outage with zero storage reads, even when mixed items were queued.
	_, err = m.GetKeyspaceIDByName(ctx, key.keyspaceName)
	re.NoError(err)
	before = store.reads.Load()
	store.fail.Store(true)
	now := time.Now()
	for i, ru := range []float64{30, 1} {
		report := timelineReport(1, now.Unix()-int64(3-i), [][2]float64{{ru, 0}})
		report.keyspaceID, report.resourceGroupName, report.RRU = 120, key.groupName, ru
		report.addRequest(requestMetricsObservation{serviceLimited: true})
		m.handleConsumption(ctx, report)
		m.metrics.ruTimeline.flush(now.Add(time.Duration(i) * time.Second))
	}
	re.Equal(before, store.reads.Load())
	re.Equal(31.0, group.RUConsumption.RRU)
	re.Equal(31.0, m.ruCollector.keyspaceRUMetering[key.keyspaceName].oltpRU)
	re.Equal(31.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(key.groupName, key.groupName, defaultTypeLabel, key.keyspaceName)))
	peak, ok := m.metrics.ruTimeline.groups[trackerKey{120, key.groupName}].summarize(now.Unix() - 10)
	re.True(ok)
	re.Equal(30.0, peak)
	re.Empty(m.metrics.allocationMetricsMap)
	re.Empty(allocationSamples(t, key))

	// With the switch on, a failing lookup on an unknown keyspace leaves no partial state.
	enableAllocation(m)
	bad := &consumptionItem{keyspaceID: 121, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{RRU: 5}}
	bad.addRequest(requestMetricsObservation{grantedTokens: 1})
	m.handleConsumption(ctx, bad)
	re.Equal(before+1, store.reads.Load())
	re.Empty(m.metrics.allocationMetricsMap)
	re.Len(m.ruCollector.keyspaceRUMetering, 1)
	re.Len(m.metrics.consumptionRecordMap, 1)
}

func TestAllocationMetricsExpiry(t *testing.T) {
	ctx := t.Context()
	re := require.New(t)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	store := &allocationStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m.storage = store
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	enableAllocation(m)
	key := groupMetricsKey{"slot-lifetime", "g"}
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(123), key.keyspaceName)
	m.updateKeyspaceNameLookup(123, key.keyspaceName)
	k := m.getOrCreateKeyspaceResourceGroupManager(123, false)
	group := FromProtoResourceGroup(newTestResourceGroup(key.groupName, 1, 100, 200))
	k.groups[key.groupName] = group
	now := time.Now()
	flushAllocationTick(ctx, m, now)
	re.Empty(m.metrics.allocationMetricsMap)
	re.Empty(allocationSamples(t, key))

	// Request and slot series bind lazily on first activity.
	request := &consumptionItem{keyspaceID: 123, resourceGroupName: key.groupName}
	request.addRequest(requestMetricsObservation{grantedTokens: 1, groupLimited: true})
	m.handleConsumption(ctx, request)
	now = m.metrics.allocationMetricsMap[key].lastObserved
	group.RequestRU(now, 10, 1000, 1, nil, nil)
	flushAllocationTick(ctx, m, now)
	samples := allocationSamples(t, key)
	re.Equal(1.0, samples["request_cause_total/throttling/group_fill_rate_or_burst"])
	re.Equal(1.0, samples["slot_events_total/created"])
	re.Equal(1.0, samples["active_slot_count"])
	re.Len(samples, 10) // two histograms (count + sum), one cause, five slot series

	// Silent slot shows 0 after slotExpireTimeout, then expires after metricsCleanupTimeout.
	flushAllocationTick(ctx, m, now.Add(11*time.Minute))
	samples = allocationSamples(t, key)
	re.Contains(samples, "active_slot_count")
	re.Zero(samples["active_slot_count"])
	re.Zero(samples["token_loan"])

	// A new slot event arriving at the 20m boundary before cleanUpMetrics must survive.
	old := &consumptionItem{keyspaceID: 123, keyspaceName: key.keyspaceName, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{RRU: 1}}
	m.metrics.recordConsumption(old, m.GetControllerConfig(), now.Add(-time.Hour))
	fresh := now.Add(21 * time.Minute)
	group.RequestRU(fresh, 10, 1000, 2, nil, nil)
	m.cleanUpMetrics(ctx)
	re.Empty(m.metrics.consumptionRecordMap)
	re.Equal(1.0, allocationSamples(t, key)["slot_events_total/created"])
	flushAllocationTick(ctx, m, fresh)
	samples = allocationSamples(t, key)
	re.NotContains(samples, "granted_tokens_count")
	re.NotContains(samples, "request_cause_total/throttling/group_fill_rate_or_burst")
	re.Equal(2.0, samples["slot_events_total/created"])
	re.Equal(1.0, samples["active_slot_count"])

	// Active baseline TP reports do not pin silent slots or idle request metrics.
	m.handleConsumption(ctx, request)
	m.handleConsumption(ctx, &consumptionItem{keyspaceID: 123, resourceGroupName: key.groupName, Consumption: &rmpb.Consumption{}})
	flushAllocationTick(ctx, m, fresh.Add(21*time.Minute))
	re.Empty(allocationSamples(t, key))
	re.Empty(m.metrics.allocationMetricsMap)
	re.NotEmpty(m.metrics.consumptionRecordMap)
	re.Len(group.RUSettings.RU.tokenSlots, 2)

	// A create + release before a tick must be drained once and expire after 20m.
	group.RequestRU(fresh, 1, 1000, 3, nil, nil)
	group.RequestRU(fresh, 0, 1000, 3, nil, nil)
	flushAllocationTick(ctx, m, fresh.Add(22*time.Minute))
	flushAllocationTick(ctx, m, fresh.Add(23*time.Minute))
	samples = allocationSamples(t, key)
	re.Equal(1.0, samples["slot_events_total/created"])
	re.Equal(1.0, samples["slot_events_total/deleted"])
	re.Zero(samples["active_slot_count"])
	flushAllocationTick(ctx, m, fresh.Add(43*time.Minute))
	re.Empty(allocationSamples(t, key))

	// Two keyspace IDs sharing a name: an idle old ID must not overwrite an active new ID.
	t2 := fresh.Add(44 * time.Minute)
	k2 := m.getOrCreateKeyspaceResourceGroupManager(124, false)
	g2 := FromProtoResourceGroup(newTestResourceGroup(key.groupName, 1, 100, 200))
	k2.groups[key.groupName] = g2
	m.updateKeyspaceNameLookup(124, key.keyspaceName)
	g2.RequestRU(t2, 10, 1000, 1, nil, nil)
	for _, id := range []uint32{124, 123} {
		m.flushSlotMetrics(ctx, m.getKeyspaceResourceGroupManager(id), key.keyspaceName, t2)
	}
	m.expireAllocationMetrics(ctx, t2)
	re.Equal(1.0, allocationSamples(t, key)["active_slot_count"])
	delete(m.krgms, 124)

	// Transient storage outage or canceled tick preserves a live group's slot series.
	t3 := t2.Add(time.Second)
	group.RequestRU(t3, 10, 1000, 4, nil, nil)
	flushAllocationTick(ctx, m, t3)
	re.Equal(1.0, allocationSamples(t, key)["active_slot_count"])
	re.Equal(2.0, allocationSamples(t, key)["slot_events_total/created"])
	delete(m.keyspaceNameLookup, 123)
	store.fail.Store(true)
	later := t3.Add(time.Hour)
	group.RequestRU(later, 2, 1000, 5, nil, nil)
	flushAllocationTick(ctx, m, later)
	re.Equal(2.0, allocationSamples(t, key)["slot_events_total/created"])
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	store.fail.Store(false)
	flushAllocationTick(canceled, m, later)
	re.Equal(2.0, allocationSamples(t, key)["slot_events_total/created"])
	flushAllocationTick(ctx, m, later)
	re.Equal(3.0, allocationSamples(t, key)["slot_events_total/created"])

	// Keyspace ID with a new cached name removes the obsolete old-name slot series.
	m.updateKeyspaceNameLookup(123, key.keyspaceName+"-renamed")
	flushAllocationTick(ctx, m, later.Add(time.Second))
	re.Empty(allocationSamples(t, key))
	renamedKey := groupMetricsKey{key.keyspaceName + "-renamed", key.groupName}
	re.Equal(1.0, allocationSamples(t, renamedKey)["active_slot_count"])

	// Recreated group zeroes slot gauges; deleted group clears fresh request and slot series immediately.
	k.groups[group.Name] = FromProtoResourceGroup(newTestResourceGroup(group.Name, 1, 100, 200))
	flushAllocationTick(ctx, m, later.Add(2*time.Second))
	samples = allocationSamples(t, renamedKey)
	re.Contains(samples, "active_slot_count")
	re.Zero(samples["active_slot_count"])
	m.handleConsumption(ctx, request)
	reqNow := m.metrics.allocationMetricsMap[renamedKey].lastObserved
	re.Equal(1.0, allocationSamples(t, renamedKey)["granted_tokens_count"])
	delete(k.groups, group.Name)
	flushAllocationTick(ctx, m, reqNow.Add(time.Second))
	re.Empty(m.metrics.allocationMetricsMap)
	re.Empty(allocationSamples(t, renamedKey))

	// A group deleted while its keyspace name lookup is failing is still cleaned up immediately.
	g3 := FromProtoResourceGroup(newTestResourceGroup("g3", 1, 100, 200))
	k.groups[g3.Name] = g3
	g3Now := time.Now()
	g3.RequestRU(g3Now, 10, 1000, 1, nil, nil)
	flushAllocationTick(ctx, m, g3Now)
	g3Key := groupMetricsKey{key.keyspaceName + "-renamed", g3.Name}
	re.Equal(1.0, allocationSamples(t, g3Key)["active_slot_count"])
	delete(m.keyspaceNameLookup, 123)
	store.fail.Store(true)
	delete(k.groups, g3.Name)
	flushAllocationTick(ctx, m, g3Now.Add(time.Second))
	re.Empty(allocationSamples(t, g3Key))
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

func TestAllocationSwitchAndCancellation(t *testing.T) {
	ctx := t.Context()
	re := require.New(t)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)
	key := groupMetricsKey{"toggle", "g"}
	k := m.getOrCreateKeyspaceResourceGroupManager(7, false)
	g := FromProtoResourceGroup(newTestResourceGroup(key.groupName, 1, 100, 300))
	k.groups[g.Name] = g
	now := time.Now()
	g.RequestRU(now, 10, 1000, 1, nil, nil)
	g.RequestRU(now, 0, 1000, 1, nil, nil)

	// A canceled term must neither flip the switch nor drain the next term's slot events.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	m.syncAllocationMetrics(canceled, true)
	re.False(m.metrics.allocationEnabled.Load())
	re.True(g.getSlotMetrics(now).HasEvents)
	m.syncAllocationMetrics(&endingContext{Context: ctx, calls: 2}, true)
	re.False(m.metrics.allocationEnabled.Load())
	re.True(g.getSlotMetrics(now).HasEvents)

	// Enabling discards events accumulated while off.
	enableAllocation(m)
	re.False(g.getSlotMetrics(now).HasEvents)
	m.updateKeyspaceNameLookup(7, key.keyspaceName)
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	flushAllocationTick(ctx, m, now)
	re.Empty(allocationSamples(t, key))

	g.RequestRU(now, 10, 1000, 2, nil, nil)
	item := &consumptionItem{keyspaceID: 7, resourceGroupName: g.Name, Consumption: &rmpb.Consumption{RRU: 7}}
	item.addRequest(requestMetricsObservation{groupLimited: true, serviceLimited: true, serviceTrickled: true, groupTrickled: true})
	m.handleConsumption(ctx, item)
	flushAllocationTick(ctx, m, now)
	samples := allocationSamples(t, key)
	re.Len(samples, 13)
	re.Equal(1.0, samples["slot_events_total/created"])
	for _, kind := range []string{"throttling", "trickle"} {
		for _, cause := range []string{"service_limit", "group_fill_rate_or_burst"} {
			re.Equal(1.0, samples["request_cause_total/"+kind+"/"+cause])
		}
	}

	// Disabling removes only allocation series and preserves baseline metrics and slots.
	m.syncAllocationMetrics(ctx, false)
	re.False(m.metrics.allocationEnabled.Load())
	re.Empty(allocationSamples(t, key))
	re.Empty(m.metrics.allocationMetricsMap)
	re.Equal(7.0, m.ruCollector.keyspaceRUMetering[key.keyspaceName].oltpRU)
	re.Equal(7.0, promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(g.Name, g.Name, defaultTypeLabel, key.keyspaceName)))
	re.Len(m.metrics.consumptionRecordMap, 1)
	re.Len(g.RUSettings.RU.tokenSlots, 1)

	// Re-enabling shows the existing active slot without replaying old events.
	enableAllocation(m)
	m.handleConsumption(ctx, item)
	flushAllocationTick(ctx, m, now)
	samples = allocationSamples(t, key)
	re.Equal(1.0, samples["granted_tokens_count"])
	re.Equal(1.0, samples["active_slot_count"])
	re.Zero(samples["slot_events_total/created"])
	m.metrics.resetAll()
	re.Empty(allocationSamples(t, key))
}

func holdScrape(vec prometheus.Collector) (release func()) {
	ch, done := make(chan prometheus.Metric), make(chan struct{})
	go func() {
		defer close(done)
		vec.Collect(ch)
		close(ch)
	}()
	<-ch
	return func() {
		for range ch {
		}
		<-done
	}
}

func TestSlowScrapeDoesNotBlockUpdatesOrRPC(t *testing.T) {
	re := require.New(t)
	svc, _ := newCSETestService(t)
	m := svc.manager
	t.Cleanup(m.metrics.resetAll)
	enableAllocation(m)
	k := m.getOrCreateKeyspaceResourceGroupManager(314, true)
	group := k.getMutableResourceGroup(DefaultResourceGroupName)
	now := time.Now()
	group.RequestRU(now, 1e6, 1000, 1, nil, nil)
	all := requestMetricsObservation{1, 1, true, true, true, true}
	update := func(ks string) {
		m.metrics.observeRequest(314, ks, DefaultResourceGroupName, all, now)
		m.metrics.setSlots(314, ks, group, now)
	}
	update("scrape-1")
	group.RequestRU(now, 0, 1000, 1, nil, nil)
	update("scrape-2")
	group.RequestRU(now, 1e6, 1000, 1, nil, nil)

	// Updates of already-bound series must not block behind a scrape + pending writer.
	for _, vec := range []interface {
		prometheus.Collector
		DeletePartialMatch(prometheus.Labels) int
	}{grantedTokensHistogram, trickleDurationHistogram, requestCauseCounter, activeSlotCountGauge, tokenLoanGauge, slotEventsCounter} {
		release := holdScrape(vec)
		written := make(chan struct{})
		go func() {
			defer close(written)
			vec.DeletePartialMatch(prometheus.Labels{keyspaceNameLabel: "none"})
		}()
		time.Sleep(10 * time.Millisecond)
		updated := make(chan struct{})
		go func() {
			defer close(updated)
			update("scrape-1")
		}()
		blocked := false
		select {
		case <-updated:
		case <-time.After(5 * time.Second):
			blocked = true
		}
		release()
		<-written
		<-updated
		re.False(blocked, "an update of bound series waited for a scrape")
	}

	// Token RPC admission itself must never block behind a slow histogram scrape.
	release := holdScrape(grantedTokensHistogram)
	done := make(chan error, 1)
	go func() {
		_, err := acquireOneToken(svc, 314, DefaultResourceGroupName)
		done <- err
	}()
	select {
	case err := <-done:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		release()
		re.FailNow("token RPC waited for histogram collection")
	}
	release()
	re.Len(m.consumptionDispatcher, 1)
}

func TestFlusherStartsWithSwitchOnAndLiveToggle(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	svc, _ := newCSETestService(t)
	m := svc.manager
	key := groupMetricsKey{"live-toggle", DefaultResourceGroupName}
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(313), key.keyspaceName)
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))

	// Hold flushMu to simulate the previous term's flusher still exiting.
	m.flushMu.Lock()
	release := sync.OnceFunc(m.flushMu.Unlock)
	t.Cleanup(m.close)
	defer release()
	re.NoError(m.Init(ctx))
	re.False(m.metrics.allocationEnabled.Load())
	_, err := acquireOneToken(svc, 313, key.groupName)
	re.NoError(err)
	release()

	testutil.Eventually(re, m.metrics.allocationEnabled.Load)
	_, err = acquireOneToken(svc, 313, key.groupName)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		samples := allocationSamples(t, key)
		return samples["granted_tokens_count"] == 1 && samples["slot_events_total/created"] == 1
	})

	// Toggle dynamically under concurrent token requests.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	stopWorkers := sync.OnceFunc(func() {
		close(stop)
		wg.Wait()
	})
	defer stopWorkers()
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
					_, _ = acquireOneToken(svc, 313, key.groupName)
				}
			}
		})
	}
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "false"))
	testutil.Eventually(re, func() bool {
		return !m.metrics.allocationEnabled.Load() && len(allocationSamples(t, key)) == 0
	})
	re.NoError(m.UpdateControllerConfigItem("enable-token-allocation-metrics", "true"))
	testutil.Eventually(re, func() bool {
		samples := allocationSamples(t, key)
		return m.metrics.allocationEnabled.Load() && samples["active_slot_count"] == 1 && samples["granted_tokens_count"] >= 1
	})
	stopWorkers()
	m.close()
	re.Empty(allocationSamples(t, key))
}

type blockingOnceStorage struct {
	storage.Storage
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (s *blockingOnceStorage) RunInTxn(ctx context.Context, fn func(kv.Txn) error) error {
	s.once.Do(func() {
		close(s.entered)
		select {
		case <-s.resume:
		case <-ctx.Done():
		}
	})
	return s.Storage.RunInTxn(ctx, fn)
}

// Disabling RU push while a 1s metrics scan is in progress must still stop the
// push ticker at the end of that same tick, matching master's post-scan read.
func TestPushMetricsConfigReloadedAfterScan(t *testing.T) {
	re := require.New(t)
	svc, _ := newCSETestService(t)
	m := svc.manager
	store := &blockingOnceStorage{
		Storage: storage.NewStorageWithMemoryBackend(),
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	resumeOnce := sync.OnceFunc(func() { close(store.resume) })
	defer resumeOnce()
	m.storage = store

	pushed := make(chan struct{}, 4)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		pushed <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	re.NoError(m.UpdateControllerConfigItem("push-metrics-address", sink.URL))
	re.NoError(m.UpdateControllerConfigItem("push-metrics-interval", "1.6s"))
	re.NoError(m.Init(t.Context()))
	defer m.close()

	m.getOrCreateKeyspaceResourceGroupManager(701, false)
	re.NoError(m.dispatchConsumption(1, DefaultResourceGroupName, &rmpb.TokenBucketRequest{
		ResourceGroupName:           DefaultResourceGroupName,
		ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 12},
	}))
	select {
	case <-store.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("metrics tick did not reach keyspace lookup")
	}
	re.NoError(m.UpdateControllerConfigItem("push-metrics-address", ""))
	resumeOnce()
	select {
	case <-pushed:
		t.Fatal("unexpected push to disabled endpoint after scan completed")
	case <-time.After(900 * time.Millisecond):
	}
}
