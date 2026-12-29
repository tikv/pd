// Copyright 2024 TiKV Project Authors.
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
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"
)

func TestActiveRequestUnitMetricUsesV1ByDefault(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "billing-v1-keyspace"
		groupName    = "billing-v1-group"
		keyspaceID   = uint32(101)
	)

	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
	})

	metrics := newCounterMetrics(keyspaceName, groupName, defaultTypeLabel)
	metrics.add(&rmpb.Consumption{
		RRU:               10,
		WRU:               20,
		TotalCpuTimeMs:    4,
		SqlLayerCpuTimeMs: 3,
		TikvRUV2:          100,
		TidbRUV2:          200,
		TiflashRUV2:       300,
	}, &ControllerConfig{
		RequestUnit: RequestUnitConfig{CPUMsCost: 2},
	}, keyspaceID)

	re.Equal(float64(36), testutil.ToFloat64(metrics.ActiveRUMetrics))
}

func TestActiveRequestUnitMetricUsesV2ForOverriddenKeyspace(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "billing-v2-keyspace"
		groupName    = "billing-v2-group"
		keyspaceID   = uint32(202)
	)

	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
	})

	metrics := newCounterMetrics(keyspaceName, groupName, defaultTypeLabel)
	metrics.add(&rmpb.Consumption{
		RRU:               10,
		WRU:               20,
		TotalCpuTimeMs:    4,
		SqlLayerCpuTimeMs: 3,
		TikvRUV2:          7,
		TidbRUV2:          11,
		TiflashRUV2:       13,
	}, &ControllerConfig{
		RequestUnit: RequestUnitConfig{CPUMsCost: 2},
		RUVersionPolicy: &RUVersionPolicy{
			Default: RUVersionV1,
			Overrides: map[uint32]RUVersion{
				keyspaceID: RUVersionV2,
			},
		},
	}, keyspaceID)

	re.Equal(float64(31), testutil.ToFloat64(metrics.ActiveRUMetrics))
}

func TestCounterMetricsIgnoresNegativeRequestUnitConsumption(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "negative-ru-keyspace"
		groupName    = "negative-ru-group"
		keyspaceID   = uint32(303)
	)

	t.Cleanup(func() {
		deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	})

	metrics := newCounterMetrics(keyspaceName, groupName, defaultTypeLabel)
	metrics.add(&rmpb.Consumption{
		RRU: 10,
		WRU: 3,
	}, &ControllerConfig{}, keyspaceID)
	metrics.add(&rmpb.Consumption{
		RRU: -4,
		WRU: -1,
	}, &ControllerConfig{}, keyspaceID)

	re.Equal(float64(10), testutil.ToFloat64(metrics.RRUMetrics))
	re.Equal(float64(3), testutil.ToFloat64(metrics.WRUMetrics))
	re.Equal(float64(13), testutil.ToFloat64(metrics.ActiveRUMetrics))
}

func TestRecordConsumptionUsesActualRequestUnitCounters(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "actual-counter-keyspace"
		groupName    = "actual-counter-group"
		keyspaceID   = uint32(404)
	)

	t.Cleanup(func() {
		deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	})

	m := newMetrics()
	m.recordConsumption(&consumptionItem{
		keyspaceID:        keyspaceID,
		keyspaceName:      keyspaceName,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			RRU:        12,
			WRU:        8,
			WriteBytes: 1024,
		},
	}, &ControllerConfig{}, time.Now())

	counter := m.getCounterMetrics(keyspaceID, keyspaceName, groupName, defaultTypeLabel)
	re.Equal(float64(12), testutil.ToFloat64(counter.RRUMetrics))
	re.Equal(float64(8), testutil.ToFloat64(counter.WRUMetrics))
	re.Equal(float64(1024), testutil.ToFloat64(counter.WriteByteMetrics))
	re.Contains(m.consumptionRecordMap, consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  groupName,
		ruType:     defaultTypeLabel,
	})

	// Client RU timelines are merged without changing counter accounting.
	now := time.Now()
	report := timelineReport(1, now.Unix(), [][2]float64{{12, 8}})
	report.keyspaceID, report.keyspaceName = keyspaceID, keyspaceName
	report.resourceGroupName = groupName
	m.recordConsumption(report, &ControllerConfig{}, now.Add(time.Second))
	source := m.ruTimeline.groups[trackerKey{keyspaceID, groupName}].sources[1]
	bucket := source.buckets[now.Unix()%int64(len(source.buckets))]
	re.Equal(float64(20), bucket.ru)
	re.Equal(float64(12), testutil.ToFloat64(counter.RRUMetrics))
	re.Equal(float64(8), testutil.ToFloat64(counter.WRUMetrics))
}

func TestRecordConsumptionKeepsRecordForEmptyConsumption(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "empty-consumption-keyspace"
		groupName    = "empty-consumption-group"
		keyspaceID   = uint32(407)
	)

	t.Cleanup(func() {
		deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	})

	m := newMetrics()
	now := time.Now()
	m.recordConsumption(&consumptionItem{
		keyspaceID:        keyspaceID,
		keyspaceName:      keyspaceName,
		resourceGroupName: groupName,
		Consumption:       &rmpb.Consumption{},
	}, &ControllerConfig{}, now)

	key := consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  groupName,
		ruType:     defaultTypeLabel,
	}
	re.Equal(now, m.consumptionRecordMap[key])

	counter := m.counterMetricsMap[metricsKey{keyspaceID: keyspaceID, groupName: groupName, ruType: defaultTypeLabel}]
	re.NotNil(counter)
	re.Zero(testutil.ToFloat64(counter.RRUMetrics))
	re.Zero(testutil.ToFloat64(counter.WRUMetrics))
	re.Zero(testutil.ToFloat64(counter.ActiveRUMetrics))
}

func TestRecordConsumptionIgnoresNilConsumption(t *testing.T) {
	re := require.New(t)

	m := newMetrics()
	re.NotPanics(func() {
		m.recordConsumption(&consumptionItem{
			keyspaceID:        408,
			keyspaceName:      "nil-consumption-keyspace",
			resourceGroupName: "nil-consumption-group",
		}, &ControllerConfig{}, time.Now())
	})
	re.Empty(m.counterMetricsMap)
	re.Empty(m.consumptionRecordMap)
}

func TestRecordConsumptionDoesNotRefundNegativeConsumption(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "negative-consumption-keyspace"
		groupName    = "negative-consumption-group"
		keyspaceID   = uint32(405)
	)

	t.Cleanup(func() {
		deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	})

	m := newMetrics()
	m.recordConsumption(&consumptionItem{
		keyspaceID:        keyspaceID,
		keyspaceName:      keyspaceName,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			RRU: -12,
			WRU: -8,
		},
	}, &ControllerConfig{}, time.Now())

	counter := m.getCounterMetrics(keyspaceID, keyspaceName, groupName, defaultTypeLabel)
	re.Zero(testutil.ToFloat64(counter.RRUMetrics))
	re.Zero(testutil.ToFloat64(counter.WRUMetrics))
}

func TestRecordConsumptionUsesActualForActiveRequestUnit(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "actual-active-ru-keyspace"
		groupName    = "actual-active-ru-group"
		keyspaceID   = uint32(505)
	)

	t.Cleanup(func() {
		deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	})

	m := newMetrics()
	m.recordConsumption(&consumptionItem{
		keyspaceID:        keyspaceID,
		keyspaceName:      keyspaceName,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			RRU:               12,
			WRU:               8,
			TotalCpuTimeMs:    4,
			SqlLayerCpuTimeMs: 3,
		},
	}, &ControllerConfig{
		RequestUnit: RequestUnitConfig{CPUMsCost: 2},
	}, time.Now())

	counter := m.getCounterMetrics(keyspaceID, keyspaceName, groupName, defaultTypeLabel)
	re.Equal(float64(12), testutil.ToFloat64(counter.RRUMetrics))
	re.Equal(float64(8), testutil.ToFloat64(counter.WRUMetrics))
	re.Equal(float64(26), testutil.ToFloat64(counter.ActiveRUMetrics))
}

func TestRecordConsumptionUsesActualRUV2ForActiveRequestUnit(t *testing.T) {
	re := require.New(t)

	const (
		keyspaceName = "actual-active-ruv2-keyspace"
		groupName    = "actual-active-ruv2-group"
		keyspaceID   = uint32(606)
	)

	t.Cleanup(func() {
		deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	})

	m := newMetrics()
	m.recordConsumption(&consumptionItem{
		keyspaceID:        keyspaceID,
		keyspaceName:      keyspaceName,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			TikvRUV2:    7,
			TidbRUV2:    11,
			TiflashRUV2: 13,
		},
	}, &ControllerConfig{
		RUVersionPolicy: &RUVersionPolicy{
			Default: RUVersionV1,
			Overrides: map[uint32]RUVersion{
				keyspaceID: RUVersionV2,
			},
		},
	}, time.Now())

	counter := m.getCounterMetrics(keyspaceID, keyspaceName, groupName, defaultTypeLabel)
	re.Zero(testutil.ToFloat64(counter.RRUMetrics))
	re.Zero(testutil.ToFloat64(counter.WRUMetrics))
	re.Equal(float64(31), testutil.ToFloat64(counter.ActiveRUMetrics))
}

func TestMaxPerSecCostTracker(t *testing.T) {
	re := require.New(t)
	tracker := newMaxPerSecCostTracker("test", "test", defaultCollectIntervalSec)

	// Define the expected max values for each flushPeriod
	expectedMaxRU := []float64{19, 39, 59}
	expectedSum := []float64{190, 780, 1770}

	for i := range 60 {
		// Record data
		consumption := &rmpb.Consumption{
			RRU: float64(i),
			WRU: float64(i),
		}
		tracker.collect(consumption)
		tracker.flushMetrics()

		// Check the max values at the end of each flushPeriod
		if (i+1)%20 == 0 {
			period := i / 20
			re.Equalf(tracker.maxPerSecRRU, expectedMaxRU[period], "maxPerSecRRU in period %d is incorrect", period+1)
			re.Equalf(tracker.maxPerSecWRU, expectedMaxRU[period], "maxPerSecWRU in period %d is incorrect", period+1)
			re.Equal(tracker.rruSum, expectedSum[period])
			re.Equal(tracker.rruSum, expectedSum[period])
		}
	}
}

func TestMetricsResetAll(t *testing.T) {
	const groupName = "reset-group"
	for _, kind := range []string{"consumption", "keyspace-id-reused", "gauge-only", "tracker-only", "request-only", "service-limit-only", "service-limit-shared"} {
		t.Run(kind, func(t *testing.T) {
			re := require.New(t)
			keyspaceName := "reset-" + kind
			oldKeyspaceName := keyspaceName + "-old"
			m := newMetrics()
			t.Cleanup(m.resetAll)
			switch kind {
			case "consumption", "keyspace-id-reused":
				for _, ruType := range []string{defaultTypeLabel, backgroundTypeLabel, tiflashTypeLabel} {
					m.recordConsumption(&consumptionItem{
						keyspaceID: 505, keyspaceName: keyspaceName, resourceGroupName: groupName,
						isBackground: ruType == backgroundTypeLabel,
						isTiFlash:    ruType == tiflashTypeLabel,
						Consumption:  &rmpb.Consumption{RRU: 10, WRU: 5, ReadCrossAzTrafficBytes: 12},
					}, &ControllerConfig{}, time.Now())
				}
				gaugeName := keyspaceName
				if kind == "keyspace-id-reused" {
					// Reset uses each child's own labels even if they differ.
					gaugeName = oldKeyspaceName
				}
				gm := m.getGaugeMetrics(505, gaugeName, groupName)
				gm.availableRUCounter.Set(1)
				gm.createSlotSeries()
				gm.activeSlotCountGauge.Set(1)
				gm.tokenLoanGauge.Set(2)
				gm.slotCreatedCounter.Add(1)
				m.getRequestMetrics(505, gaugeName, groupName).observe(requestMetricsObservation{
					grantedTokens:   1,
					trickleTimeMs:   100,
					serviceLimited:  true,
					groupLimited:    true,
					serviceTrickled: true,
					groupTrickled:   true,
				})
				m.setOrRemoveServiceLimitMetrics(505, keyspaceName, 100)
			case "gauge-only":
				gm := m.getGaugeMetrics(505, keyspaceName, groupName)
				gm.availableRUCounter.Set(1)
				gm.createSlotSeries()
				gm.activeSlotCountGauge.Set(1)
				gm.tokenLoanGauge.Set(2)
				gm.slotCreatedCounter.Add(1)
			case "tracker-only":
				m.getMaxPerSecTracker(505, keyspaceName, groupName).rruMaxMetrics.Set(1)
			case "request-only":
				m.getRequestMetrics(505, keyspaceName, groupName).observe(requestMetricsObservation{
					grantedTokens:   10,
					trickleTimeMs:   200,
					serviceLimited:  true,
					groupLimited:    true,
					serviceTrickled: true,
					groupTrickled:   true,
				})
			case "service-limit-only":
				m.setOrRemoveServiceLimitMetrics(505, keyspaceName, 100)
			case "service-limit-shared":
				// Even duplicate service names reset safely.
				m.setOrRemoveServiceLimitMetrics(505, keyspaceName, 100)
				m.setOrRemoveServiceLimitMetrics(507, keyspaceName, 200)
				re.Len(m.serviceLimitMetricsMap, 2)
			}

			other := newMetrics()
			t.Cleanup(other.resetAll)
			otherCounter := other.getCounterMetrics(506, "keep-keyspace", groupName, defaultTypeLabel).RRUMetrics
			otherCounter.Add(2)
			otherGauge := other.getGaugeMetrics(506, "keep-keyspace", groupName).priorityResourceGroupConfigGauge
			otherGauge.Set(3)
			other.getRequestMetrics(506, "keep-keyspace", groupName).observe(requestMetricsObservation{
				grantedTokens:  4,
				serviceLimited: true,
			})
			other.setOrRemoveServiceLimitMetrics(506, "keep-keyspace", 300)
			registry := prometheus.NewRegistry()
			registry.MustRegister(readRequestUnitCost, writeRequestUnitCost, activeRequestUnitCost, requestUnitV2Cost,
				tikvRequestUnitV2Cost, tidbRequestUnitV2Cost, tiflashRequestUnitV2Cost, sqlLayerRequestUnitCost,
				readByteCost, writeByteCost, crossAZTrafficCost, kvCPUCost, sqlCPUCost, requestCount,
				availableRUCounter, resourceGroupConfigGauge, sampledRequestUnitPerSec, overrideSettings,
				readRequestUnitMaxPerSecCost, writeRequestUnitMaxPerSecCost, serviceLimit,
				grantedTokensHistogram, activeSlotCountGauge, slotEventsCounter, tokenLoanGauge,
				trickleDurationHistogram, requestCauseCounter)
			hasSeries := func() bool {
				families, err := registry.Gather()
				re.NoError(err)
				for _, family := range families {
					for _, metric := range family.GetMetric() {
						for _, label := range metric.GetLabel() {
							if label.GetName() == keyspaceNameLabel && (label.GetValue() == keyspaceName || label.GetValue() == oldKeyspaceName) {
								return true
							}
						}
					}
				}
				return false
			}
			re.True(hasSeries())

			m.resetAll()

			re.Empty(m.consumptionRecordMap)
			re.Empty(m.counterMetricsMap)
			re.Empty(m.gaugeMetricsMap)
			re.Empty(m.maxPerSecTrackerMap)
			re.Empty(m.requestMetricsMap)
			re.Empty(m.serviceLimitMetricsMap)
			re.False(hasSeries())
			re.Equal(2.0, testutil.ToFloat64(readRequestUnitCost.WithLabelValues(groupName, groupName, defaultTypeLabel, "keep-keyspace")))
			re.Equal(3.0, testutil.ToFloat64(resourceGroupConfigGauge.WithLabelValues(groupName, priorityLabel, "keep-keyspace")))
			re.Equal(1.0, testutil.ToFloat64(requestCauseCounter.WithLabelValues(groupName, "keep-keyspace", throttleKindLabel, serviceLimitCauseLabel)))
			re.Equal(300.0, testutil.ToFloat64(serviceLimit.WithLabelValues("keep-keyspace")))
			re.Zero(testutil.ToFloat64(m.getCounterMetrics(505, keyspaceName, groupName, defaultTypeLabel).RRUMetrics))
		})
	}
}

func TestObserveTokenGrantRecordsZeroTrickle(t *testing.T) {
	re := require.New(t)
	groupName := "observe_token_group"
	keyspaceName := "observe_token_keyspace"
	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
	})

	metrics := newRequestMetrics(keyspaceName, groupName)
	metrics.observe(requestMetricsObservation{
		grantedTokens: 42,
		trickleTimeMs: 0,
	})

	granted := findHistogramMetric(re, "resource_manager_server_granted_tokens", map[string]string{
		newResourceGroupNameLabel: groupName,
		keyspaceNameLabel:         keyspaceName,
	})
	re.Equal(uint64(1), granted.GetSampleCount())
	re.Equal(42.0, granted.GetSampleSum())

	trickle := findHistogramMetric(re, "resource_manager_server_trickle_duration_ms", map[string]string{
		newResourceGroupNameLabel: groupName,
		keyspaceNameLabel:         keyspaceName,
	})
	re.Equal(uint64(1), trickle.GetSampleCount())
	re.Zero(trickle.GetSampleSum())
}

func TestObserveRequestCause(t *testing.T) {
	re := require.New(t)
	groupName := "observe_request_group"
	keyspaceName := "observe_request_keyspace"
	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
	})
	causeLabels := func(kind, cause string) map[string]string {
		return map[string]string{
			newResourceGroupNameLabel: groupName,
			keyspaceNameLabel:         keyspaceName,
			kindLabel:                 kind,
			"cause":                   cause,
		}
	}
	metrics := newRequestMetrics(keyspaceName, groupName)
	// Cause series are bound lazily on first increment.
	metrics.observe(requestMetricsObservation{grantedTokens: 10})
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(throttleKindLabel, serviceLimitCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(throttleKindLabel, groupCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, serviceLimitCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, groupCauseLabel)))

	metrics.observe(requestMetricsObservation{serviceLimited: true})
	re.True(hasMetric("resource_manager_server_request_cause_total", causeLabels(throttleKindLabel, serviceLimitCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(throttleKindLabel, groupCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, serviceLimitCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, groupCauseLabel)))

	metrics.observe(requestMetricsObservation{groupTrickled: true})
	re.True(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, groupCauseLabel)))
	re.Equal(1.0, testutil.ToFloat64(metrics.serviceLimitThrottleCounter))
	re.Equal(1.0, testutil.ToFloat64(metrics.groupTrickleCounter))

	metrics.observe(requestMetricsObservation{groupLimited: true, serviceTrickled: true})
	re.Equal(1.0, testutil.ToFloat64(metrics.groupThrottleCounter))
	re.Equal(1.0, testutil.ToFloat64(metrics.serviceLimitTrickleCounter))

	metrics.deleteLabelValues()
	re.False(hasMetric("resource_manager_server_granted_tokens", map[string]string{newResourceGroupNameLabel: groupName, keyspaceNameLabel: keyspaceName}))
	re.False(hasMetric("resource_manager_server_trickle_duration_ms", map[string]string{newResourceGroupNameLabel: groupName, keyspaceNameLabel: keyspaceName}))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(throttleKindLabel, serviceLimitCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(throttleKindLabel, groupCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, serviceLimitCauseLabel)))
	re.False(hasMetric("resource_manager_server_request_cause_total", causeLabels(trickleKindLabel, groupCauseLabel)))
}

func TestDeleteCounterMetricLabelValuesUsesRUType(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10873)
		keyspaceName = "counter_cleanup_keyspace"
		groupName    = "counter_cleanup_group"
		metricName   = "resource_manager_resource_unit_read_request_unit_sum"
	)
	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
		deleteCounterMetricLabelValues(keyspaceName, groupName, backgroundTypeLabel)
	})

	defaultMetrics := newCounterMetrics(keyspaceName, groupName, defaultTypeLabel)
	defaultMetrics.add(&rmpb.Consumption{RRU: 1}, &ControllerConfig{}, keyspaceID)
	backgroundMetrics := newCounterMetrics(keyspaceName, groupName, backgroundTypeLabel)
	backgroundMetrics.add(&rmpb.Consumption{RRU: 2}, &ControllerConfig{}, keyspaceID)
	defaultLabels := map[string]string{
		resourceGroupNameLabel:    groupName,
		newResourceGroupNameLabel: groupName,
		typeLabel:                 defaultTypeLabel,
		keyspaceNameLabel:         keyspaceName,
	}
	backgroundLabels := map[string]string{
		resourceGroupNameLabel:    groupName,
		newResourceGroupNameLabel: groupName,
		typeLabel:                 backgroundTypeLabel,
		keyspaceNameLabel:         keyspaceName,
	}
	re.True(hasMetric(metricName, defaultLabels))
	re.True(hasMetric(metricName, backgroundLabels))

	deleteCounterMetricLabelValues(keyspaceName, groupName, backgroundTypeLabel)

	re.True(hasMetric(metricName, defaultLabels))
	re.False(hasMetric(metricName, backgroundLabels))
}

func TestRequestRUSeparatesServiceAndGroupTrickleCause(t *testing.T) {
	re := require.New(t)
	groupName := "request_ru_trickle_group"
	keyspaceName := "request_ru_trickle_keyspace"
	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
	})

	now := time.Now()
	rg := &ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: NewRequestUnitSettings(groupName, &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{
				FillRate:   100,
				BurstLimit: 1000,
			},
		}),
	}
	sl := newServiceLimiter(1, 10, nil)
	sl.AvailableTokens = 10
	sl.LastUpdate = now
	metrics := newRequestMetrics(keyspaceName, groupName)

	tokens, obs := rg.RequestRU(now, 10, 1000, 1, nil, sl)
	metrics.observe(obs)

	re.NotNil(tokens)
	re.Equal(10.0, tokens.GetGrantedTokens().GetTokens())
	re.Equal(int64(1000), tokens.GetTrickleTimeMs())
	re.NotNil(metrics.serviceLimitTrickleCounter)
	re.Equal(1.0, testutil.ToFloat64(metrics.serviceLimitTrickleCounter))
	re.Nil(metrics.groupTrickleCounter)
	re.False(hasMetric("resource_manager_server_request_cause_total", map[string]string{
		newResourceGroupNameLabel: groupName,
		keyspaceNameLabel:         keyspaceName,
		kindLabel:                 trickleKindLabel,
		"cause":                   groupCauseLabel,
	}))
}

func TestGaugeMetricsSetGroupSlotMetrics(t *testing.T) {
	re := require.New(t)
	groupName := "slot_group"
	keyspaceName := "slot_keyspace"
	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(keyspaceName, groupName)
	})
	rg := &ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: NewRequestUnitSettings(groupName, &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{
				FillRate:   100,
				BurstLimit: 200,
			},
		}),
	}
	now := time.Now()
	slot := newTokenSlot(1, now)
	rg.RUSettings.RU.tokenSlots[1] = slot
	slot.curTokenCapacity = -12.5
	rg.RUSettings.RU.slotsCreated = 2
	rg.RUSettings.RU.slotsDeleted = 1
	rg.RUSettings.RU.slotsExpired = 3

	gm := newGaugeMetrics(keyspaceName, groupName)
	gm.setGroup(rg)
	re.Nil(gm.activeSlotCountGauge)
	gm.setSlots(rg, now)

	re.Equal(1.0, testutil.ToFloat64(gm.activeSlotCountGauge))
	re.Equal(12.5, testutil.ToFloat64(gm.tokenLoanGauge))
	re.Equal(2.0, testutil.ToFloat64(gm.slotCreatedCounter))
	re.Equal(1.0, testutil.ToFloat64(gm.slotDeletedCounter))
	re.Equal(3.0, testutil.ToFloat64(gm.slotExpiredCounter))
	created, deleted, expired := rg.DrainSlotEvents()
	re.Zero(created)
	re.Zero(deleted)
	re.Zero(expired)
}

func TestSlotSeriesLifetimeWithoutConsumptionRecord(t *testing.T) {
	re := require.New(t)
	const (
		ks         = "slot_lifetime_ks"
		groupName  = "slot_lifetime_group"
		slotMetric = "resource_manager_server_active_slot_count"
		loanMetric = "resource_manager_server_token_loan"
	)
	t.Cleanup(func() {
		deleteDefaultLabelValuesForTest(ks, groupName)
	})
	now := time.Now()
	rg := &ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: NewRequestUnitSettings(groupName, &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200},
		}),
	}
	ru := rg.RUSettings.RU
	ru.init(now)
	ru.Tokens = 0
	// Simulate a slot already live when the switch is turned on (events drained).
	ru.request(now, 150, 1000, 1)
	rg.DrainSlotEvents()
	gm := newGaugeMetrics(ks, groupName)

	// t=0: live slot is visible with its loan.
	gm.setSlots(rg, now)
	v, ok := gaugeValueChecked(re, slotMetric, ks, groupName)
	re.True(ok)
	re.Equal(1.0, v)
	loan, ok := gaugeValueChecked(re, loanMetric, ks, groupName)
	re.True(ok)
	re.Positive(loan)

	// t=9m: repeated scans do not push lastSlotActivity forward.
	gm.setSlots(rg, now.Add(9*time.Minute))
	re.Equal(now, gm.lastSlotActivity)

	// t=11m (past 10m slotExpireTimeout, before 20m metricsCleanupTimeout):
	// reports zero while bound without mutating physical tokenSlots.
	gm.setSlots(rg, now.Add(11*time.Minute))
	v, ok = gaugeValueChecked(re, slotMetric, ks, groupName)
	re.True(ok)
	re.Zero(v)
	loan, ok = gaugeValueChecked(re, loanMetric, ks, groupName)
	re.True(ok)
	re.Zero(loan)
	re.Len(ru.tokenSlots, 1)

	// t=21m (past 20m metricsCleanupTimeout): slot series are dropped even
	// with no consumption record to expire.
	gm.setSlots(rg, now.Add(21*time.Minute))
	re.Nil(gm.activeSlotCountGauge)
	_, ok = gaugeValueChecked(re, slotMetric, ks, groupName)
	re.False(ok)
	_, ok = gaugeValueChecked(re, loanMetric, ks, groupName)
	re.False(ok)
	re.Zero(keyspaceSeriesChecked(re, ks)["server_slot_events_total"])

	// Subsequent ticks keep slot series absent.
	gm.setSlots(rg, now.Add(22*time.Minute))
	re.Nil(gm.activeSlotCountGauge)
	_, ok = gaugeValueChecked(re, slotMetric, ks, groupName)
	re.False(ok)

	// t=25m: same client reconnects after wall-clock expiry -> refreshes slot
	// without a synthetic created or expired event.
	t25 := now.Add(25 * time.Minute)
	ru.tokenSlots[1].lastReqTime = time.Now().Add(-(slotExpireTimeout + time.Minute))
	ru.request(t25, 10, 1000, 1)
	gm.setSlots(rg, t25)
	v, ok = gaugeValueChecked(re, slotMetric, ks, groupName)
	re.True(ok)
	re.Equal(1.0, v)
	re.Zero(testutil.ToFloat64(gm.slotCreatedCounter))
	re.Zero(testutil.ToFloat64(gm.slotExpiredCounter))

	// t=36m: another client arrives after wall-clock expiry -> expires client 1 and creates slot 2.
	t36 := t25.Add(11 * time.Minute)
	ru.tokenSlots[1].lastReqTime = time.Now().Add(-(slotExpireTimeout + time.Minute))
	ru.request(t36, 10, 1000, 2)
	gm.setSlots(rg, t36)
	v, ok = gaugeValueChecked(re, slotMetric, ks, groupName)
	re.True(ok)
	re.Equal(1.0, v)
	re.Equal(1.0, testutil.ToFloat64(gm.slotCreatedCounter))
	re.Equal(1.0, testutil.ToFloat64(gm.slotExpiredCounter))
}

func TestSlotEventExtendsLifetime(t *testing.T) {
	re := require.New(t)
	const ks, group = "slot-event-ks", "slot-event-group"
	t.Cleanup(func() { deleteDefaultLabelValuesForTest(ks, group) })
	rg := &ResourceGroup{
		Name: group,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: NewRequestUnitSettings(group, &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200},
		}),
	}
	gm := newGaugeMetrics(ks, group)
	now := time.Now()
	use := func() {
		rg.RequestRU(time.Now(), 10, 1000, 1, nil, nil)
		rg.RequestRU(time.Now(), 0, 1000, 1, nil, nil)
	}
	use()
	gm.setSlots(rg, now)
	use()
	gm.setSlots(rg, now.Add(19*time.Minute))
	gm.setSlots(rg, now.Add(21*time.Minute))
	re.NotNil(gm.activeSlotCountGauge)
	gm.setSlots(rg, now.Add(40*time.Minute))
	re.Nil(gm.activeSlotCountGauge)
}

func deleteCounterMetricLabelValues(keyspaceName, groupName, ruLabelType string) {
	deleteTypeCounterMetricLabelValues(keyspaceName, groupName, ruLabelType)
	deleteSharedCounterMetricLabelValues(keyspaceName, groupName)
}

func deleteDefaultLabelValuesForTest(keyspaceName, groupName string) {
	deleteCounterMetricLabelValues(keyspaceName, groupName, defaultTypeLabel)
	deleteBaseGaugeMetricLabelValues(keyspaceName, groupName)
	deleteSlotMetricLabelValues(keyspaceName, groupName)
	deleteMaxPerSecTrackerLabelValues(keyspaceName, groupName)
	grantedTokensHistogram.DeleteLabelValues(groupName, keyspaceName)
	trickleDurationHistogram.DeleteLabelValues(groupName, keyspaceName)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, throttleKindLabel, serviceLimitCauseLabel)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, throttleKindLabel, groupCauseLabel)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, trickleKindLabel, serviceLimitCauseLabel)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, trickleKindLabel, groupCauseLabel)
}

func findHistogramMetric(re *require.Assertions, metricName string, labels map[string]string) *dto.Histogram {
	metrics, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	for _, mf := range metrics {
		if mf.GetName() != metricName {
			continue
		}
		for _, metric := range mf.GetMetric() {
			if matchMetricLabels(metric.GetLabel(), labels) {
				return metric.GetHistogram()
			}
		}
	}
	re.FailNow(fmt.Sprintf("metric %s with labels %v not found", metricName, labels))
	return nil
}

func hasMetric(metricName string, labels map[string]string) bool {
	metrics, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return false
	}
	for _, mf := range metrics {
		if mf.GetName() != metricName {
			continue
		}
		for _, metric := range mf.GetMetric() {
			if matchMetricLabels(metric.GetLabel(), labels) {
				return true
			}
		}
	}
	return false
}

func matchMetricLabels(actual []*dto.LabelPair, expected map[string]string) bool {
	if len(actual) != len(expected) {
		return false
	}
	for _, label := range actual {
		if expected[label.GetName()] != label.GetValue() {
			return false
		}
	}
	return true
}

func TestServiceLimitGrantAttribution(t *testing.T) {
	core, entries := observer.New(zap.DebugLevel)
	logger, props, err := log.InitLogger(&log.Config{Level: "debug"}, zap.WrapCore(func(zapcore.Core) zapcore.Core { return core }))
	require.NoError(t, err)
	t.Cleanup(log.ReplaceGlobals(logger, props))
	for _, tc := range []struct {
		name                                                         string
		limit, high, demand                                          float64
		fillRate                                                     uint64
		burst                                                        int64
		balance, available, ask, grant, reserved                     float64
		groupLimited, serviceLimited, groupTrickled, serviceTrickled bool
	}{
		{"default-service-throttled", 100, 0, 200, UnlimitedRate, UnlimitedBurstLimit, 0, 500, 300, 100, 0, false, true, false, true},
		{"default-service-zero", 100, 100, 200, UnlimitedRate, UnlimitedBurstLimit, 0, 500, 10, 0, 0, false, true, false, true},
		{"default-service-trickle-only", 1000, 0, 50, UnlimitedRate, UnlimitedBurstLimit, 0, 5000, 300, 300, 0, false, false, false, true},
		{"priority-partial", 100, 60, 100, 100, 200, 0, 500, 80, 40, 0, false, true, true, true},
		{"priority-zero", 100, 100, 100, 100, 200, 0, 500, 80, 0, 0, false, true, true, true},
		{"priority-zero-with-tokens", 100, 100, 100, 100, 200, 200, 500, 10, 0, 0, false, true, false, true},
		{"priority-partial-trickle-only", 100, 60, 100, 100, 200, 0, 500, 30, 30, 0, false, false, true, true},
		{"unchanged", 100, 0, 100, 100, 100, 0, 500, 300, 100, 0, true, false, true, true},
		{"nonbinding", 150, 0, 250, 100, 300, 0, 750, 300, 200, 0, true, false, true, true},
		{"balance-capped", 150, 0, 250, 100, 300, 300, 750, 500, 350, 0, false, true, true, true},
		{"loan-reduced", 100, 0, 250, 100, 300, 0, 500, 300, 100, 0, true, true, true, true},
		{"rate-controlled-loan-reduced", 100, 0, 250, 100, 0, 0, 500, 300, 100, 0, true, true, true, true},
		{"unlimited", 1000, 0, 50, 100, -1, 0, 5000, 300, 200, 0, false, true, false, true},
		{"moderated", 1000, 0, 50, 100, -2, 0, 5000, 300, 200, 0, false, true, true, true},
		{"direct", 1000, 0, 50, 100, 300, 100, 20, 80, 20, 60, false, true, false, true},
		{"combined", 100, 60, 100, 100, 200, 0, 20, 80, 20, 20, false, true, true, true},
		{"unthrottled", 1000000, 0, 50, 100, -1, 100, 100, 10, 10, 0, false, false, false, false},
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
			sl := k.getServiceLimiter()
			sl.AvailableTokens, sl.LastUpdate = tc.available, now
			ru := rg.RUSettings.RU
			ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, tc.balance
			result, obs := rg.RequestRU(now, tc.ask, 1000, 1, k.getGroupRUTracker(tc.name), sl)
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
			for _, check := range []struct {
				action          string
				logged, service bool
			}{
				{"limited", tc.groupLimited || tc.serviceLimited, tc.serviceLimited},
				{"trickled", obs.trickleTimeMs > 0, obs.serviceTrickled},
			} {
				logs := entries.FilterMessage("resource group token request is " + check.action).FilterField(zap.String("resource-group", tc.name)).All()
				if !check.logged {
					re.Empty(logs)
					continue
				}
				re.Len(logs, 1)
				cause := groupCauseLabel
				if check.service {
					cause = serviceLimitCauseLabel
				}
				re.Equal(cause, logs[0].ContextMap()["cause"])
				re.Equal(uint32(1), logs[0].ContextMap()["keyspace-id"])
			}
		})
	}
}

func TestBurstOverrideAttributionUsesTargetSlot(t *testing.T) {
	for _, client := range []uint64{1, 2} {
		now := time.Now()
		ru := NewRequestUnitSettings("multi", &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 300}}).RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 120
		ru.overrideBurstLimit = 150
		ru.grt = newGroupRUTracker()
		ru.tokenSlots[1] = newTokenSlot(1, now)
		ru.tokenSlots[2] = newTokenSlot(2, now)
		ru.tokenSlots[1].curTokenCapacity = 120
		grant, _, attr := ru.request(now, 300, 1000, client)
		require.True(t, attr.groupLimited)
		require.Equal(t, client == 1, attr.serviceLimited)
		require.Equal(t, map[uint64]float64{1: 175, 2: 100}[client], grant.GetTokens())
	}

	// Capping bucket Tokens during refill must not blame service_limit when the
	// requesting slot remains at its minimum loan grant in both cases.
	for _, overrideBurst := range []int64{-1, 150} {
		now := time.Now()
		rg := &ResourceGroup{
			Name: "min-loan-slot",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: NewRequestUnitSettings("min-loan-slot", &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 300},
			}),
		}
		sl := newServiceLimiter(1, 150, nil)
		sl.AvailableTokens, sl.LastUpdate = 750, now
		rg.RequestRU(now, 99900, 1000, 1, nil, nil)
		for range 12 {
			rg.RequestRU(now, 1000, 1000, 2, nil, nil)
		}
		rg.RUSettings.RU.overrideBurstLimit = overrideBurst
		result, obs := rg.RequestRU(now.Add(5*time.Second), 1000, 1000, 2, nil, sl)
		require.Equal(t, 25.0, result.GetGrantedTokens().GetTokens())
		require.Equal(t, int64(1000), result.GetTrickleTimeMs())
		require.True(t, obs.groupLimited)
		require.False(t, obs.serviceLimited)
		require.True(t, obs.groupTrickled)
		require.True(t, obs.serviceTrickled)
	}

	// Lowering burst when it does not change the actual grant or trickle must not
	// be blamed on the service limit.
	for _, tc := range []struct {
		name               string
		burst, override    int64
		initialized        bool
		tokens, ask        float64
		wantGrant          float64
		wantGroupLimited   bool
		wantServiceLimited bool
	}{
		{"burst-halved-without-effect", 100, 50, true, 0, 300, 100, true, false},
		{"loan-reduced-nonbinding-ask", 300, 100, true, 0, 80, 80, false, false},
		{"limited-balance-capped", 300, 150, true, 300, 500, 350, false, true},
		{"init-zero-burst-cap", 200, 0, false, 0, 1000, 200, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			ru := NewRequestUnitSettings(tc.name, &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: tc.burst},
			}).RU
			if tc.initialized {
				ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, tc.tokens
			}
			ru.overrideBurstLimit = tc.override
			grant, _, attr := ru.request(now, tc.ask, 1000, 1)
			require.Equal(t, tc.wantGrant, grant.GetTokens())
			require.Equal(t, tc.wantGroupLimited, attr.groupLimited)
			require.Equal(t, tc.wantServiceLimited, attr.serviceLimited)
		})
	}
}

func TestOverrideGaugeRebind(t *testing.T) {
	re := require.New(t)
	const ks, group = "toggle-ks", "toggle-group"
	m := newMetrics()
	t.Cleanup(m.resetAll)
	gm := m.getGaugeMetrics(1, ks, group)
	rg := &ResourceGroup{Name: group, Mode: rmpb.GroupMode_RUMode, RUSettings: NewRequestUnitSettings(group, &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 300}})}
	reg := prometheus.NewRegistry()
	reg.MustRegister(overrideSettings)
	check := func(fill float64, burst int64, want map[string]float64) {
		rg.RUSettings.RU.overrideFillRate, rg.RUSettings.RU.overrideBurstLimit = fill, burst
		gm.setGroup(rg)
		families, err := reg.Gather()
		re.NoError(err)
		got := map[string]float64{}
		for _, family := range families {
			for _, metric := range family.GetMetric() {
				for _, kind := range []string{fillRateLabel, burstLimitLabel} {
					if matchMetricLabels(metric.GetLabel(), map[string]string{keyspaceNameLabel: ks, newResourceGroupNameLabel: group, typeLabel: kind}) {
						got[kind] = metric.GetGauge().GetValue()
					}
				}
			}
		}
		re.Equal(want, got)
	}
	check(-1, -1, map[string]float64{})
	check(25, 25, map[string]float64{fillRateLabel: 25, burstLimitLabel: 25})
	check(-1, 25, map[string]float64{burstLimitLabel: 25})
	check(50, -1, map[string]float64{fillRateLabel: 50})
	check(0, 50, map[string]float64{fillRateLabel: 0, burstLimitLabel: 50})
	check(-1, -1, map[string]float64{})
}

func TestMultiClientNonBindingOverridesDoNotBlameServiceLimit(t *testing.T) {
	t.Run("fractional-demands-lowered-nonbinding-burst", func(t *testing.T) {
		re := require.New(t)
		now := time.Now()
		for range 1000 {
			ru := NewRequestUnitSettings("frac", &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 300},
			}).RU
			ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 0
			ru.overrideBurstLimit = 150
			ru.grt = newGroupRUTracker()
			for i, ema := range []float64{65.1, 32.2, 59.9, 0} {
				id := uint64(i + 1)
				ru.tokenSlots[id] = newTokenSlot(id, now)
				rt := ru.grt.getOrCreateRUTracker(id)
				rt.initialized, rt.lastEMA, rt.lastSampleTime = true, ema, now
			}
			_, _, attr := ru.request(now, 1000, 1000, 3)
			re.True(attr.groupLimited)
			re.False(attr.serviceLimited)
		}
	})

	t.Run("fifty-clients-equal-and-lowered-nonbinding-burst", func(t *testing.T) {
		for _, overrideBurst := range []int64{20000, 19000} {
			re := require.New(t)
			const clients = 50
			now := time.Now()
			rg := &ResourceGroup{
				Name: "g",
				Mode: rmpb.GroupMode_RUMode,
				RUSettings: NewRequestUnitSettings("g", &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{FillRate: 10000, BurstLimit: 20000},
				}),
			}
			ru := rg.RUSettings.RU
			ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 0
			rg.overrideFillRateAndBurstLimit(-1, overrideBurst)
			grt := newGroupRUTracker()
			for c := uint64(1); c <= clients; c++ {
				rt := grt.getOrCreateRUTracker(c)
				rt.initialized, rt.lastEMA, rt.lastSampleTime = true, float64(c)*33.3, now
			}
			limited := 0
			for step := range 4 * clients {
				now = now.Add(100 * time.Millisecond)
				c := uint64(step%clients + 1)
				_, obs := rg.RequestRU(now, float64(c)*333.3, 5000, c, grt, nil)
				re.False(obs.serviceLimited, "overrideBurst=%d step=%d", overrideBurst, step)
				if obs.groupLimited {
					limited++
				}
			}
			re.Positive(limited)
		}
	})

	t.Run("cold-zero-override-preserves-configured-fill", func(t *testing.T) {
		re := require.New(t)
		now := time.Now()
		ru := NewRequestUnitSettings("cold-zero", &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 0},
		}).RU
		ru.overrideFillRate = 0
		ru.overrideBurstLimit = 0
		grant, trickle, attr := ru.request(now, 300, 1000, 1)
		re.Zero(grant.GetTokens())
		re.Equal(int64(1000), trickle)
		re.True(attr.groupLimited, "configured 100/0 only grants 200 < 300")
		re.True(attr.serviceLimited)
		re.True(attr.groupTrickled)
		re.True(attr.serviceTrickled)
	})

	t.Run("cold-default-fill-rate-with-zero-fill-override", func(t *testing.T) {
		re := require.New(t)
		now := time.Now()
		ru := NewRequestUnitSettings("cold-default-fill", &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 0, BurstLimit: 5000},
		}).RU
		ru.overrideFillRate = 0
		grant, trickle, attr := ru.request(now, 300, 1000, 1)
		re.Zero(grant.GetTokens())
		re.Equal(int64(1000), trickle)
		re.False(attr.groupLimited, "un-overridden init defaults FillRate=0 to defaultRefillRate")
		re.True(attr.serviceLimited)
		re.False(attr.groupTrickled)
		re.True(attr.serviceTrickled)
	})

	t.Run("replay-has-no-tracker-or-log-side-effects", func(t *testing.T) {
		re := require.New(t)
		core, logs := observer.New(zap.InfoLevel)
		logger, props, err := log.InitLogger(&log.Config{Level: "info"}, zap.WrapCore(func(zapcore.Core) zapcore.Core { return core }))
		re.NoError(err)
		t.Cleanup(log.ReplaceGlobals(logger, props))

		now := time.Now()
		ru := NewRequestUnitSettings("zero-fill-two-slots", &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: -3},
		}).RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 0
		ru.overrideFillRate = 0
		ru.overrideBurstLimit = 0
		ru.grt = newGroupRUTracker()
		ru.grt.getOrCreateRUTracker(1)
		ru.tokenSlots[1] = newTokenSlot(1, now)
		ru.tokenSlots[2] = newTokenSlot(2, now)
		beforeCount := len(ru.grt.ruTrackers)
		logs.TakeAll()

		_, _, attr := ru.request(now, 300, 1000, 1)
		re.True(attr.serviceLimited)
		re.Len(ru.grt.ruTrackers, beforeCount, "replay must not create trackers in live grt")
		re.Empty(logs.FilterMessage("create ru tracker").All())
		re.Empty(logs.FilterMessage("invalid burst limit, fallback to limited mode").All())
	})

	t.Run("multi-slot-reserved-tokens-preserved-in-snapshot", func(t *testing.T) {
		re := require.New(t)
		now := time.Now()
		ru := NewRequestUnitSettings("reserved", &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 300},
		}).RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 0
		ru.reservedServiceTokens = 200
		ru.overrideBurstLimit = 100
		ru.grt = newGroupRUTracker()
		for i, ema := range []float64{80, 20} {
			id := uint64(i + 1)
			ru.tokenSlots[id] = newTokenSlot(id, now)
			rt := ru.grt.getOrCreateRUTracker(id)
			rt.initialized, rt.lastEMA, rt.lastSampleTime = true, ema, now
		}
		grant, _, attr := ru.request(now.Add(time.Second), 250, 1000, 1)
		re.Less(grant.GetTokens(), 250.0)
		// Without the 100 burst cap, Tokens + reservedServiceTokens (200) + refill (100) = 300
		// feeds slot 1 (80% share = 240 tokens) + loan >= 250, so group alone would not limit.
		re.False(attr.groupLimited)
		re.True(attr.serviceLimited)
	})

	t.Run("higher-burst-override-reducing-loan-coefficient", func(t *testing.T) {
		re := require.New(t)
		t0 := time.Now()
		k := newKeyspaceResourceGroupManager(1, nil)
		rg := &ResourceGroup{
			Name:     "higher-burst",
			Priority: 1,
			Mode:     rmpb.GroupMode_RUMode,
			RUSettings: NewRequestUnitSettings("higher-burst", &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 1},
			}),
		}
		k.groups[rg.Name] = rg
		grt := k.getOrCreateGroupRUTracker(rg.Name)
		rg.RequestRU(t0, 100000, 1000, 1, grt, nil)

		t2 := t0.Add(2 * time.Second)
		k.setServiceLimitFromStorage(100)
		sl := k.getServiceLimiter()
		sl.AvailableTokens, sl.LastUpdate = 10000, t2
		rt1 := grt.getOrCreateRUTracker(1)
		rt1.initialized, rt1.lastEMA, rt1.lastSampleTime = true, 100, t2
		rg.RequestRU(t2, 200, 1000, 1, grt, sl)
		k.conciliateFillRates()
		re.Equal(float64(100), rg.RUSettings.RU.overrideFillRate)
		re.Equal(int64(100), rg.RUSettings.RU.overrideBurstLimit)

		t3 := t0.Add(3 * time.Second)
		sl.AvailableTokens, sl.LastUpdate = 10000, t3
		res, obs := rg.RequestRU(t3, 120, 1000, 2, grt, sl)
		re.Equal(100.0, res.GetGrantedTokens().GetTokens())
		re.False(obs.groupLimited)
		re.True(obs.serviceLimited)
	})

	t.Run("higher-fill-override-reducing-loan-coefficient", func(t *testing.T) {
		re := require.New(t)
		t0 := time.Now()
		ru := NewRequestUnitSettings("higher-fill", &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 150},
		}).RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &t0, 0
		ru.overrideFillRate = 150
		ru.overrideBurstLimit = 150
		grant, _, attr := ru.request(t0.Add(10*time.Millisecond), 180, 1000, 1)
		re.InDelta(151.5, grant.GetTokens(), 1e-9)
		re.False(attr.groupLimited)
		re.True(attr.serviceLimited)
	})

	t.Run("unlimited-fill-finite-burst-lowered-override-trickle", func(t *testing.T) {
		re := require.New(t)
		now := time.Now()
		ru := NewRequestUnitSettings("unlimited-fill-finite-burst", &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{FillRate: UnlimitedRate, BurstLimit: 300},
		}).RU
		ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 0
		ru.overrideFillRate = 100
		ru.overrideBurstLimit = 100
		grant, trickle, attr := ru.request(now, 50, 1000, 1)
		re.Equal(50.0, grant.GetTokens())
		re.Equal(int64(1000), trickle)
		re.False(attr.groupLimited)
		re.False(attr.serviceLimited)
		re.False(attr.groupTrickled, "configured UnlimitedRate clears trickle on positive grant")
		re.True(attr.serviceTrickled)
	})
}

func TestFullGrantIsNotCountedAsThrottled(t *testing.T) {
	for _, tc := range []struct {
		name          string
		burst         int64
		overrideBurst int64
	}{
		{"configured-limit", 300, -1},
		{"service-limit-on-unlimited-group", UnlimitedBurstLimit, 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			now := time.Now()
			for i := range 2000 {
				ru := NewRequestUnitSettings(tc.name, &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: tc.burst},
				}).RU
				// Existing tokens cover part of the request and a loan covers the rest.
				ru.Initialized, ru.LastUpdate, ru.Tokens = true, &now, 100/float64(i+3)
				ru.overrideBurstLimit = tc.overrideBurst
				ask := 40 + float64(i)*0.017
				grant, _, attr := ru.request(now, ask, 1000, 1)
				re.Equal(ask, grant.GetTokens())
				re.False(attr.groupLimited)
				re.False(attr.serviceLimited)
			}
		})
	}

	t.Run("direct-service-clip-preserves-exact-reserve", func(t *testing.T) {
		re := require.New(t)
		now := time.Now()
		rg := &ResourceGroup{
			Name: "clip-reserve",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: NewRequestUnitSettings("clip-reserve", &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 300},
			}),
		}
		rg.RUSettings.RU.Initialized, rg.RUSettings.RU.LastUpdate, rg.RUSettings.RU.Tokens = true, &now, 100.0/178.0
		sl := newServiceLimiter(1, 100, nil)
		sl.AvailableTokens, sl.LastUpdate = 20, now
		res, obs := rg.RequestRU(now, 42.975, 1000, 1, nil, sl)
		re.Equal(20.0, res.GetGrantedTokens().GetTokens())
		re.Equal(42.975-20.0, rg.RUSettings.RU.reservedServiceTokens)
		re.True(obs.serviceLimited)
		re.False(obs.groupLimited)
	})
}

func (rg *ResourceGroup) RequestRU(
	now time.Time,
	requiredToken float64,
	targetPeriodMs, clientUniqueID uint64,
	grt *groupRUTracker, sl *serviceLimiter,
) (*rmpb.GrantedRUTokenBucket, requestMetricsObservation) {
	return rg.requestRUWithAttribution(now, requiredToken, targetPeriodMs, clientUniqueID, grt, sl, true)
}
