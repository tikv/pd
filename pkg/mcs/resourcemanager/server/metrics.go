// Copyright 2023 TiKV Project Authors.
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
	"math"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
)

const (
	namespace                 = "resource_manager"
	serverSubsystem           = "server"
	ruSubsystem               = "resource_unit"
	resourceSubsystem         = "resource"
	resourceGroupNameLabel    = "name"
	typeLabel                 = "type"
	readTypeLabel             = "read"
	writeTypeLabel            = "write"
	backgroundTypeLabel       = "background"
	tiflashTypeLabel          = "ap"
	defaultTypeLabel          = "tp"
	newResourceGroupNameLabel = "resource_group"
	keyspaceNameLabel         = "keyspace_name"
	fillRateLabel             = "fill_rate"
	burstLimitLabel           = "burst_limit"
	slotEventLabel            = "event"
	slotCreatedEventLabel     = "created"
	slotDeletedEventLabel     = "deleted"
	slotExpiredEventLabel     = "expired"
	kindLabel                 = "kind"
	causeLabel                = "cause"
	throttleKindLabel         = "throttling"
	trickleKindLabel          = "trickle"
	serviceLimitCauseLabel    = "service_limit"
	groupCauseLabel           = "group_fill_rate_or_burst"

	// Labels for the config.
	ruPerSecLabel   = "ru_per_sec"
	ruCapacityLabel = "ru_capacity"
	priorityLabel   = "priority"
)

var (
	// RU cost metrics.
	// `sum` is added to the name to maintain compatibility with the previous use of histogram.
	readRequestUnitCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "read_request_unit_sum",
			Help:      "Counter of the read request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	writeRequestUnitCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "write_request_unit_sum",
			Help:      "Counter of the write request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	activeRequestUnitCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "active_request_unit_sum",
			Help:      "Counter of the active request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})

	// RUv2 metrics (experimental v2 RU calculation, recording only).
	requestUnitV2Cost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "request_unit_v2_sum",
			Help:      "Counter of the total experimental v2 request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	tikvRequestUnitV2Cost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "tikv_request_unit_v2_sum",
			Help:      "Counter of the TiKV-side experimental v2 request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	tidbRequestUnitV2Cost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "tidb_request_unit_v2_sum",
			Help:      "Counter of the TiDB-side experimental v2 request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	tiflashRequestUnitV2Cost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "tiflash_request_unit_v2_sum",
			Help:      "Counter of the TiFlash-side experimental v2 request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})

	ruPeakPerSec = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "peak_per_second_rolling_60s",
			Help:      "Maximum net foreground RRU+WRU of a natural second in the 60-second window ending about 30 seconds ago, summed over the clients that reported it, in RU/s. RU is attributed to the second the client settles it; TiFlash, background task, SQL CPU RU and RUv2 are excluded.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})

	readRequestUnitMaxPerSecCost = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "read_request_unit_max_per_sec",
			Help:      "Gauge of the max read request unit per second for all resource groups.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})
	writeRequestUnitMaxPerSecCost = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "write_request_unit_max_per_sec",
			Help:      "Gauge of the max write request unit per second for all resource groups.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})

	sqlLayerRequestUnitCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "sql_layer_request_unit_sum",
			Help:      "The number of the sql layer request unit cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, keyspaceNameLabel})

	// Resource cost metrics.
	readByteCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: resourceSubsystem,
			Name:      "read_byte_sum",
			Help:      "Counter of the read byte cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	writeByteCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: resourceSubsystem,
			Name:      "write_byte_sum",
			Help:      "Counter of the write byte cost for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	crossAZTrafficCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: resourceSubsystem,
			Name:      "cross_az_traffic_byte_sum",
			Help:      "Counter of the cross AZ traffic byte cost for all resource groups.",
		}, []string{newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	kvCPUCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: resourceSubsystem,
			Name:      "kv_cpu_time_ms_sum",
			Help:      "Counter of the KV CPU time cost in milliseconds for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	sqlCPUCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: resourceSubsystem,
			Name:      "sql_cpu_time_ms_sum",
			Help:      "Counter of the SQL CPU time cost in milliseconds for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})
	requestCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: resourceSubsystem,
			Name:      "request_count",
			Help:      "The number of read/write requests for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})

	availableRUCounter = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "available_ru",
			Help:      "Counter of the available RU for all resource groups.",
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, keyspaceNameLabel})

	resourceGroupConfigGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "group_config",
			Help:      "Config of the resource group.",
		}, []string{newResourceGroupNameLabel, typeLabel, keyspaceNameLabel})

	sampledRequestUnitPerSec = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "sampled_request_unit_per_sec",
			Help:      "Gauge of the sampled RU/s for all resource groups.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})

	overrideSettings = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "override_settings",
			Help:      "Gauge of the override settings for all resource groups.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel, typeLabel})

	serviceLimit = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "service_limit",
			Help:      "Gauge of the total RU limit of specific keyspace.",
		}, []string{keyspaceNameLabel})

	pushRUMetricsDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: ruSubsystem,
			Name:      "push_ru_metrics_duration_seconds",
			Help:      "The duration of pushing RU metrics to Prometheus.",
			Buckets:   prometheus.DefBuckets,
		})

	grantedTokensHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "granted_tokens",
			Help:      "Histogram of tokens granted per request.",
			Buckets:   []float64{0, 10, 50, 100, 500, 1000, 5000, 10000, 50000, 100000, 500000},
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})
	activeSlotCountGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "active_slot_count",
			Help:      "Number of active token slots per resource group.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})
	slotEventsCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "slot_events_total",
			Help:      "Counter of slot lifecycle events (created, deleted, expired).",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel, slotEventLabel})
	tokenLoanGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "token_loan",
			Help:      "Current total token loan amount across active slots per resource group.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})
	trickleDurationHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "trickle_duration_ms",
			Help:      "Histogram of trickle duration in milliseconds per request.",
			Buckets:   []float64{0, 100, 500, 1000, 2000, 3000, 4000, 5000, 10000},
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel})
	// The cause names the limit in effect when the request was served. It does
	// not say whether the request would have been constrained without that limit:
	// an override can equal the group's own settings, and the balance can still
	// carry the effect of an earlier override. One request can have both causes.
	requestCauseCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "request_cause_total",
			Help: "Counter of positive RU token requests granted less than requested (throttling) or with a trickle duration (trickle), by the limit in effect. " +
				"service_limit: the keyspace service limiter cut or paced the grant, or the group ran on a service-limit override. " +
				"group_fill_rate_or_burst: the group ran on its own settings.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel, kindLabel, causeLabel})
)

type metrics struct {
	ruTimeline *ruTimeline
	// record update time of each resource group
	consumptionRecordMap map[consumptionRecordKey]time.Time
	// max per sec trackers for each keyspace and resource group.
	maxPerSecTrackerMap map[trackerKey]*maxPerSecCostTracker
	// cached counter metrics for each keyspace, resource group and RU type.
	counterMetricsMap map[metricsKey]*counterMetrics
	// cached gauge metrics for each keyspace, resource group and RU type.
	gaugeMetricsMap map[metricsKey]*gaugeMetrics
	// Service-limit labels registered by this manager.
	serviceLimitNameSet map[string]struct{}
	// allocationEnabled is written only by the flusher and read by token requests.
	allocationEnabled atomic.Bool
	// Per-label token allocation series, owned exclusively by the flusher.
	allocationMetricsMap map[groupMetricsKey]*allocationMetrics
	// Keyspaces whose groups all updated their slot series in the current tick.
	slotsFlushed map[uint32]struct{}
}

type consumptionRecordKey struct {
	keyspaceID uint32
	groupName  string
	ruType     string
}

type metricsKey struct {
	keyspaceID uint32
	groupName  string
	ruType     string
}

type trackerKey struct {
	keyspaceID uint32
	groupName  string
}

type groupMetricsKey struct {
	keyspaceName string
	groupName    string
}

func init() {
	prometheus.MustRegister(readRequestUnitCost)
	prometheus.MustRegister(writeRequestUnitCost)
	prometheus.MustRegister(activeRequestUnitCost)
	prometheus.MustRegister(requestUnitV2Cost)
	prometheus.MustRegister(tikvRequestUnitV2Cost)
	prometheus.MustRegister(tidbRequestUnitV2Cost)
	prometheus.MustRegister(tiflashRequestUnitV2Cost)
	prometheus.MustRegister(sqlLayerRequestUnitCost)
	prometheus.MustRegister(readByteCost)
	prometheus.MustRegister(writeByteCost)
	prometheus.MustRegister(crossAZTrafficCost)
	prometheus.MustRegister(kvCPUCost)
	prometheus.MustRegister(sqlCPUCost)
	prometheus.MustRegister(requestCount)
	prometheus.MustRegister(availableRUCounter)
	prometheus.MustRegister(ruPeakPerSec)
	prometheus.MustRegister(readRequestUnitMaxPerSecCost)
	prometheus.MustRegister(writeRequestUnitMaxPerSecCost)
	prometheus.MustRegister(resourceGroupConfigGauge)
	prometheus.MustRegister(sampledRequestUnitPerSec)
	prometheus.MustRegister(overrideSettings)
	prometheus.MustRegister(serviceLimit)
	prometheus.MustRegister(pushRUMetricsDuration)
	prometheus.MustRegister(grantedTokensHistogram, trickleDurationHistogram, requestCauseCounter,
		activeSlotCountGauge, tokenLoanGauge, slotEventsCounter)
}

func newMetrics() *metrics {
	return &metrics{
		ruTimeline:           newRUTimeline(),
		consumptionRecordMap: make(map[consumptionRecordKey]time.Time),
		maxPerSecTrackerMap:  make(map[trackerKey]*maxPerSecCostTracker),
		counterMetricsMap:    make(map[metricsKey]*counterMetrics),
		gaugeMetricsMap:      make(map[metricsKey]*gaugeMetrics),
		serviceLimitNameSet:  make(map[string]struct{}),
		allocationMetricsMap: make(map[groupMetricsKey]*allocationMetrics),
		slotsFlushed:         make(map[uint32]struct{}),
	}
}

// insertConsumptionRecord inserts the consumption record.
func (m *metrics) insertConsumptionRecord(keyspaceID uint32, groupName string, ruType string, now time.Time) {
	key := consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  groupName,
		ruType:     ruType,
	}
	m.consumptionRecordMap[key] = now
}

func (m *metrics) deleteConsumptionRecord(record consumptionRecordKey) {
	delete(m.consumptionRecordMap, record)
}

func (m *metrics) getMaxPerSecTracker(keyspaceID uint32, keyspaceName, groupName string) *maxPerSecCostTracker {
	tracker := m.maxPerSecTrackerMap[trackerKey{keyspaceID, groupName}]
	if tracker == nil {
		tracker = newMaxPerSecCostTracker(keyspaceName, groupName, defaultCollectIntervalSec)
		m.maxPerSecTrackerMap[trackerKey{keyspaceID, groupName}] = tracker
	}
	return tracker
}

func (m *metrics) deleteMaxPerSecTracker(keyspaceID uint32, groupName string) {
	delete(m.maxPerSecTrackerMap, trackerKey{keyspaceID, groupName})
}

func (m *metrics) getCounterMetrics(keyspaceID uint32, keyspaceName, groupName, ruType string) *counterMetrics {
	key := metricsKey{keyspaceID, groupName, ruType}
	if m.counterMetricsMap[key] == nil {
		m.counterMetricsMap[key] = newCounterMetrics(keyspaceName, groupName, ruType)
	}
	return m.counterMetricsMap[key]
}

func (m *metrics) getGaugeMetrics(keyspaceID uint32, keyspaceName, groupName string) *gaugeMetrics {
	key := metricsKey{keyspaceID, groupName, ""}
	if m.gaugeMetricsMap[key] == nil {
		m.gaugeMetricsMap[key] = newGaugeMetrics(keyspaceName, groupName)
	}
	return m.gaugeMetricsMap[key]
}

func (m *metrics) recordConsumption(
	consumptionInfo *consumptionItem,
	controllerConfig *ControllerConfig,
	now time.Time,
) {
	keyspaceID := consumptionInfo.keyspaceID
	keyspaceName := consumptionInfo.keyspaceName
	groupName := consumptionInfo.resourceGroupName
	ruLabelType := defaultTypeLabel
	if consumptionInfo.isBackground {
		ruLabelType = backgroundTypeLabel
	}
	if consumptionInfo.isTiFlash {
		ruLabelType = tiflashTypeLabel
	}
	consumption := consumptionInfo.Consumption
	if consumption == nil {
		return
	}
	m.ruTimeline.record(consumptionInfo, now)
	m.getMaxPerSecTracker(keyspaceID, keyspaceName, groupName).collect(consumption)
	m.getCounterMetrics(keyspaceID, keyspaceName, groupName, ruLabelType).add(consumption, controllerConfig, keyspaceID)
	m.insertConsumptionRecord(keyspaceID, groupName, ruLabelType, now)
}

func (m *metrics) groupMetricsReferences() map[groupMetricsKey]int {
	refs := make(map[groupMetricsKey]int)
	for key, metric := range m.counterMetricsMap {
		refs[groupMetricsKey{metric.keyspaceName, key.groupName}]++
	}
	for key, metric := range m.gaugeMetricsMap {
		refs[groupMetricsKey{metric.keyspaceName, key.groupName}]++
	}
	for key, tracker := range m.maxPerSecTrackerMap {
		refs[groupMetricsKey{tracker.keyspaceName, key.groupName}]++
	}
	return refs
}

func (m *metrics) cleanupStaleRecord(r consumptionRecordKey, clearGroupMetrics bool, groupRefs map[groupMetricsKey]int) {
	removeGroupReference := func(keyspaceName string) {
		key := groupMetricsKey{keyspaceName, r.groupName}
		groupRefs[key]--
		if groupRefs[key] == 0 {
			deleteGroupLabelValues(keyspaceName, r.groupName)
		}
	}
	m.deleteConsumptionRecord(r)
	if metric := m.counterMetricsMap[metricsKey(r)]; metric != nil {
		deleteRUTypeLabelValues(metric.keyspaceName, r.groupName, r.ruType)
		delete(m.counterMetricsMap, metricsKey(r))
		removeGroupReference(metric.keyspaceName)
	}
	if clearGroupMetrics {
		key := metricsKey{r.keyspaceID, r.groupName, ""}
		if metric := m.gaugeMetricsMap[key]; metric != nil {
			delete(m.gaugeMetricsMap, key)
			removeGroupReference(metric.keyspaceName)
		}
		if tracker := m.maxPerSecTrackerMap[trackerKey{r.keyspaceID, r.groupName}]; tracker != nil {
			m.deleteMaxPerSecTracker(r.keyspaceID, r.groupName)
			removeGroupReference(tracker.keyspaceName)
		}
	}
}

// resetAll removes this manager's metric series without consulting storage.
func (m *metrics) resetAll() {
	m.resetAllocationMetrics()
	m.ruTimeline.reset()
	for key, metric := range m.counterMetricsMap {
		deleteLabelValues(metric.keyspaceName, key.groupName, key.ruType)
	}
	for key, metric := range m.gaugeMetricsMap {
		deleteGroupLabelValues(metric.keyspaceName, key.groupName)
	}
	for key, tracker := range m.maxPerSecTrackerMap {
		readRequestUnitMaxPerSecCost.DeleteLabelValues(key.groupName, tracker.keyspaceName)
		writeRequestUnitMaxPerSecCost.DeleteLabelValues(key.groupName, tracker.keyspaceName)
	}
	for keyspaceName := range m.serviceLimitNameSet {
		serviceLimit.DeleteLabelValues(keyspaceName)
	}
	m.consumptionRecordMap = make(map[consumptionRecordKey]time.Time)
	m.counterMetricsMap = make(map[metricsKey]*counterMetrics)
	m.gaugeMetricsMap = make(map[metricsKey]*gaugeMetrics)
	m.maxPerSecTrackerMap = make(map[trackerKey]*maxPerSecCostTracker)
	m.serviceLimitNameSet = make(map[string]struct{})
}

type counterMetrics struct {
	keyspaceName               string
	RRUMetrics                 prometheus.Counter
	WRUMetrics                 prometheus.Counter
	ActiveRUMetrics            prometheus.Counter
	TotalRUV2Metrics           prometheus.Counter
	TiKVRUV2Metrics            prometheus.Counter
	TiDBRUV2Metrics            prometheus.Counter
	TiFlashRUV2Metrics         prometheus.Counter
	SQLLayerRUMetrics          prometheus.Counter
	ReadByteMetrics            prometheus.Counter
	WriteByteMetrics           prometheus.Counter
	ReadCrossAZTrafficMetrics  prometheus.Counter
	WriteCrossAZTrafficMetrics prometheus.Counter
	KvCPUMetrics               prometheus.Counter
	SQLCPUMetrics              prometheus.Counter
	ReadRequestCountMetrics    prometheus.Counter
	WriteRequestCountMetrics   prometheus.Counter
}

func newCounterMetrics(keyspaceName, groupName, ruLabelType string) *counterMetrics {
	return &counterMetrics{
		keyspaceName:               keyspaceName,
		RRUMetrics:                 readRequestUnitCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		WRUMetrics:                 writeRequestUnitCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		ActiveRUMetrics:            activeRequestUnitCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		TotalRUV2Metrics:           requestUnitV2Cost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		TiKVRUV2Metrics:            tikvRequestUnitV2Cost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		TiDBRUV2Metrics:            tidbRequestUnitV2Cost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		TiFlashRUV2Metrics:         tiflashRequestUnitV2Cost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		SQLLayerRUMetrics:          sqlLayerRequestUnitCost.WithLabelValues(groupName, groupName, keyspaceName),
		ReadByteMetrics:            readByteCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		WriteByteMetrics:           writeByteCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		ReadCrossAZTrafficMetrics:  crossAZTrafficCost.WithLabelValues(groupName, "read", keyspaceName),
		WriteCrossAZTrafficMetrics: crossAZTrafficCost.WithLabelValues(groupName, "write", keyspaceName),
		KvCPUMetrics:               kvCPUCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		SQLCPUMetrics:              sqlCPUCost.WithLabelValues(groupName, groupName, ruLabelType, keyspaceName),
		ReadRequestCountMetrics:    requestCount.WithLabelValues(groupName, groupName, readTypeLabel, keyspaceName),
		WriteRequestCountMetrics:   requestCount.WithLabelValues(groupName, groupName, writeTypeLabel, keyspaceName),
	}
}

func calculateSQLRU(consumption *rmpb.Consumption, controllerConfig *ControllerConfig) float64 {
	if consumption.TotalCpuTimeMs <= 0 || consumption.SqlLayerCpuTimeMs <= 0 {
		return 0
	}
	if controllerConfig == nil {
		return 0
	}
	return consumption.SqlLayerCpuTimeMs * controllerConfig.RequestUnit.CPUMsCost
}

func calculateActiveRU(consumption *rmpb.Consumption, controllerConfig *ControllerConfig, keyspaceID uint32) float64 {
	if controllerConfig.getKeyspaceRUVersion(keyspaceID) == RUVersionV2 {
		return consumption.TikvRUV2 + consumption.TidbRUV2 + consumption.TiflashRUV2
	}
	return consumption.RRU + consumption.WRU + calculateSQLRU(consumption, controllerConfig)
}

func (m *counterMetrics) add(consumption *rmpb.Consumption, controllerConfig *ControllerConfig, keyspaceID uint32) {
	if consumption == nil {
		return
	}
	// RU info.
	if consumption.RRU > 0 {
		m.RRUMetrics.Add(consumption.RRU)
	}
	if consumption.WRU > 0 {
		m.WRUMetrics.Add(consumption.WRU)
	}
	if activeRU := calculateActiveRU(consumption, controllerConfig, keyspaceID); activeRU > 0 {
		m.ActiveRUMetrics.Add(activeRU)
	}
	// RUv2 info (experimental).
	if consumption.TikvRUV2 > 0 {
		m.TiKVRUV2Metrics.Add(consumption.TikvRUV2)
	}
	if consumption.TidbRUV2 > 0 {
		m.TiDBRUV2Metrics.Add(consumption.TidbRUV2)
	}
	if consumption.TiflashRUV2 > 0 {
		m.TiFlashRUV2Metrics.Add(consumption.TiflashRUV2)
	}
	if ruv2 := consumption.TikvRUV2 + consumption.TidbRUV2 + consumption.TiflashRUV2; ruv2 > 0 {
		m.TotalRUV2Metrics.Add(ruv2)
	}
	// Byte info.
	if consumption.ReadBytes > 0 {
		m.ReadByteMetrics.Add(consumption.ReadBytes)
	}
	if consumption.WriteBytes > 0 {
		m.WriteByteMetrics.Add(consumption.WriteBytes)
	}
	// CPU time info.
	if consumption.TotalCpuTimeMs > 0 {
		if sqlRU := calculateSQLRU(consumption, controllerConfig); sqlRU > 0 {
			m.SQLLayerRUMetrics.Add(sqlRU)
			m.SQLCPUMetrics.Add(consumption.SqlLayerCpuTimeMs)
		}
		// A well-behaved client keeps TotalCpuTimeMs >= SqlLayerCpuTimeMs, but the
		// values are reported by the client and not validated here. Guard against a
		// negative KV CPU time so a malformed report cannot panic prometheus.Counter.Add.
		if kvCPUTimeMs := consumption.TotalCpuTimeMs - consumption.SqlLayerCpuTimeMs; kvCPUTimeMs > 0 {
			m.KvCPUMetrics.Add(kvCPUTimeMs)
		}
	}
	// RPC count info.
	if consumption.KvReadRpcCount > 0 {
		m.ReadRequestCountMetrics.Add(consumption.KvReadRpcCount)
	}
	if consumption.KvWriteRpcCount > 0 {
		m.WriteRequestCountMetrics.Add(consumption.KvWriteRpcCount)
	}
	if consumption.ReadCrossAzTrafficBytes > 0 {
		m.ReadCrossAZTrafficMetrics.Add(float64(consumption.ReadCrossAzTrafficBytes))
	}
	if consumption.WriteCrossAzTrafficBytes > 0 {
		m.WriteCrossAZTrafficMetrics.Add(float64(consumption.WriteCrossAzTrafficBytes))
	}
}

type gaugeMetrics struct {
	keyspaceName                       string
	availableRUCounter                 prometheus.Gauge
	priorityResourceGroupConfigGauge   prometheus.Gauge
	ruPerSecResourceGroupConfigGauge   prometheus.Gauge
	ruCapacityResourceGroupConfigGauge prometheus.Gauge
	sampledRequestUnitPerSecGauge      prometheus.Gauge
	overrideFillRateGauge              prometheus.Gauge
	overrideBurstLimitGauge            prometheus.Gauge
}

func newGaugeMetrics(keyspaceName, groupName string) *gaugeMetrics {
	return &gaugeMetrics{
		keyspaceName:                       keyspaceName,
		availableRUCounter:                 availableRUCounter.WithLabelValues(groupName, groupName, keyspaceName),
		priorityResourceGroupConfigGauge:   resourceGroupConfigGauge.WithLabelValues(groupName, priorityLabel, keyspaceName),
		ruPerSecResourceGroupConfigGauge:   resourceGroupConfigGauge.WithLabelValues(groupName, ruPerSecLabel, keyspaceName),
		ruCapacityResourceGroupConfigGauge: resourceGroupConfigGauge.WithLabelValues(groupName, ruCapacityLabel, keyspaceName),
		sampledRequestUnitPerSecGauge:      sampledRequestUnitPerSec.WithLabelValues(groupName, keyspaceName),
		overrideFillRateGauge:              overrideSettings.WithLabelValues(groupName, keyspaceName, fillRateLabel),
		overrideBurstLimitGauge:            overrideSettings.WithLabelValues(groupName, keyspaceName, burstLimitLabel),
	}
}

func (m *gaugeMetrics) setGroup(group *ResourceGroup, _ string) {
	// skip basic metrics for the default group.
	if group.Name != DefaultResourceGroupName {
		ru := math.Max(group.getRUToken(), 0)
		m.availableRUCounter.Set(ru)
		m.priorityResourceGroupConfigGauge.Set(group.getPriority())
		m.ruPerSecResourceGroupConfigGauge.Set(group.getFillRate(true))
		m.ruCapacityResourceGroupConfigGauge.Set(float64(group.getBurstLimit(true)))
	}

	// Set the override fill rate and burst limit and delete the metrics if the override is not set.
	overrideFillRate := group.getOverrideFillRate()
	if overrideFillRate == -1 {
		overrideSettings.DeleteLabelValues(group.Name, m.keyspaceName, fillRateLabel)
	} else {
		m.overrideFillRateGauge = overrideSettings.WithLabelValues(group.Name, m.keyspaceName, fillRateLabel)
		m.overrideFillRateGauge.Set(overrideFillRate)
	}
	overrideBurstLimit := group.getOverrideBurstLimit()
	if overrideBurstLimit == -1 {
		overrideSettings.DeleteLabelValues(group.Name, m.keyspaceName, burstLimitLabel)
	} else {
		m.overrideBurstLimitGauge = overrideSettings.WithLabelValues(group.Name, m.keyspaceName, burstLimitLabel)
		m.overrideBurstLimitGauge.Set(float64(overrideBurstLimit))
	}
}

func (m *gaugeMetrics) setSampledRUPerSec(ruPerSec float64) {
	m.sampledRequestUnitPerSecGauge.Set(ruPerSec)
}

func setOrRemoveServiceLimitMetrics(keyspaceName string, limit float64) {
	if limit > 0 {
		serviceLimit.WithLabelValues(keyspaceName).Set(limit)
	} else {
		serviceLimit.DeleteLabelValues(keyspaceName)
	}
}

// setServiceLimitMetric retains the label for cleanup even when no group reports consumption.
func (m *metrics) setServiceLimitMetric(keyspaceName string, limit float64) {
	m.serviceLimitNameSet[keyspaceName] = struct{}{}
	setOrRemoveServiceLimitMetrics(keyspaceName, limit)
}

func deleteLabelValues(keyspaceName, groupName, ruLabelType string) {
	deleteRUTypeLabelValues(keyspaceName, groupName, ruLabelType)
	deleteGroupLabelValues(keyspaceName, groupName)
}

func deleteRUTypeLabelValues(keyspaceName, groupName, ruLabelType string) {
	readRequestUnitCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	writeRequestUnitCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	activeRequestUnitCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	requestUnitV2Cost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	tikvRequestUnitV2Cost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	tidbRequestUnitV2Cost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	tiflashRequestUnitV2Cost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	readByteCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	writeByteCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	kvCPUCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
	sqlCPUCost.DeleteLabelValues(groupName, groupName, ruLabelType, keyspaceName)
}

func deleteGroupLabelValues(keyspaceName, groupName string) {
	sqlLayerRequestUnitCost.DeleteLabelValues(groupName, groupName, keyspaceName)
	crossAZTrafficCost.DeleteLabelValues(groupName, "read", keyspaceName)
	crossAZTrafficCost.DeleteLabelValues(groupName, "write", keyspaceName)
	requestCount.DeleteLabelValues(groupName, groupName, readTypeLabel, keyspaceName)
	requestCount.DeleteLabelValues(groupName, groupName, writeTypeLabel, keyspaceName)
	availableRUCounter.DeleteLabelValues(groupName, groupName, keyspaceName)
	readRequestUnitMaxPerSecCost.DeleteLabelValues(groupName, keyspaceName)
	writeRequestUnitMaxPerSecCost.DeleteLabelValues(groupName, keyspaceName)
	sampledRequestUnitPerSec.DeleteLabelValues(groupName, keyspaceName)
	overrideSettings.DeleteLabelValues(groupName, keyspaceName, fillRateLabel)
	overrideSettings.DeleteLabelValues(groupName, keyspaceName, burstLimitLabel)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, priorityLabel, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, ruPerSecLabel, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, ruCapacityLabel, keyspaceName)
}

type maxPerSecCostTracker struct {
	keyspaceName  string
	groupName     string
	maxPerSecRRU  float64
	maxPerSecWRU  float64
	rruSum        float64
	wruSum        float64
	lastRRUSum    float64
	lastWRUSum    float64
	flushPeriod   int
	cnt           int
	rruMaxMetrics prometheus.Gauge
	wruMaxMetrics prometheus.Gauge
}

func newMaxPerSecCostTracker(keyspaceName, groupName string, flushPeriod int) *maxPerSecCostTracker {
	return &maxPerSecCostTracker{
		keyspaceName:  keyspaceName,
		groupName:     groupName,
		flushPeriod:   flushPeriod,
		rruMaxMetrics: readRequestUnitMaxPerSecCost.WithLabelValues(groupName, keyspaceName),
		wruMaxMetrics: writeRequestUnitMaxPerSecCost.WithLabelValues(groupName, keyspaceName),
	}
}

func (t *maxPerSecCostTracker) collect(consume *rmpb.Consumption) {
	t.rruSum += consume.RRU
	t.wruSum += consume.WRU
}

func (t *maxPerSecCostTracker) flushMetrics() {
	if t.lastRRUSum == 0 && t.lastWRUSum == 0 {
		t.lastRRUSum = t.rruSum
		t.lastWRUSum = t.wruSum
		return
	}
	deltaRRU := t.rruSum - t.lastRRUSum
	deltaWRU := t.wruSum - t.lastWRUSum
	t.lastRRUSum = t.rruSum
	t.lastWRUSum = t.wruSum
	if deltaRRU > t.maxPerSecRRU {
		t.maxPerSecRRU = deltaRRU
	}
	if deltaWRU > t.maxPerSecWRU {
		t.maxPerSecWRU = deltaWRU
	}
	t.cnt++
	// flush to metrics in every flushPeriod.
	if t.cnt%t.flushPeriod == 0 {
		t.rruMaxMetrics.Set(t.maxPerSecRRU)
		t.wruMaxMetrics.Set(t.maxPerSecWRU)
		t.maxPerSecRRU = 0
		t.maxPerSecWRU = 0
	}
}

type requestMetricsObservation struct {
	grantedTokens   float64
	trickleTimeMs   int64
	serviceLimited  bool
	groupLimited    bool
	serviceTrickled bool
	groupTrickled   bool
}

var requestCauses = [...]struct{ kind, cause string }{
	{throttleKindLabel, serviceLimitCauseLabel},
	{throttleKindLabel, groupCauseLabel},
	{trickleKindLabel, serviceLimitCauseLabel},
	{trickleKindLabel, groupCauseLabel},
}

var slotEvents = [...]string{slotCreatedEventLabel, slotDeletedEventLabel, slotExpiredEventLabel}

// allocationMetrics caches one group's token allocation series by label values.
// Request and slot series have separate lifetimes, independent of RU consumption,
// and cached handles avoid locking the metric vectors on steady-state updates.
type allocationMetrics struct {
	requestKeyspaceID uint32
	lastObserved      time.Time
	granted, trickle  prometheus.Observer
	causes            [len(requestCauses)]prometheus.Counter

	slotKeyspaceID                 uint32
	lastSlotScan, lastSlotActivity time.Time
	activeSlots, loan              prometheus.Gauge
	events                         [len(slotEvents)]prometheus.Counter
}

func (m *metrics) getAllocationMetrics(key groupMetricsKey) *allocationMetrics {
	if m.allocationMetricsMap == nil {
		m.allocationMetricsMap = make(map[groupMetricsKey]*allocationMetrics)
	}
	a := m.allocationMetricsMap[key]
	if a == nil {
		a = &allocationMetrics{}
		m.allocationMetricsMap[key] = a
	}
	return a
}

func (m *metrics) observeRequest(keyspaceID uint32, keyspaceName, groupName string, obs requestMetricsObservation, now time.Time) {
	key := groupMetricsKey{keyspaceName, groupName}
	a := m.getAllocationMetrics(key)
	a.requestKeyspaceID = keyspaceID
	if a.granted == nil {
		a.granted = grantedTokensHistogram.WithLabelValues(key.groupName, key.keyspaceName)
		a.trickle = trickleDurationHistogram.WithLabelValues(key.groupName, key.keyspaceName)
	}
	a.lastObserved = now
	a.granted.Observe(obs.grantedTokens)
	a.trickle.Observe(float64(obs.trickleTimeMs))
	for i, hit := range [...]bool{obs.serviceLimited, obs.groupLimited, obs.serviceTrickled, obs.groupTrickled} {
		if !hit {
			continue
		}
		if a.causes[i] == nil {
			label := requestCauses[i]
			a.causes[i] = requestCauseCounter.WithLabelValues(key.groupName, key.keyspaceName, label.kind, label.cause)
		}
		a.causes[i].Inc()
	}
}

func (m *metrics) setSlots(keyspaceID uint32, keyspaceName string, group *ResourceGroup, now time.Time) {
	snapshot := group.getSlotMetrics(now)
	key := groupMetricsKey{keyspaceName, group.Name}
	a := m.allocationMetricsMap[key]
	if snapshot.HasEvents || snapshot.SlotCount > 0 {
		a = m.getAllocationMetrics(key)
		a.slotKeyspaceID = keyspaceID
		if a.activeSlots == nil {
			a.activeSlots = activeSlotCountGauge.WithLabelValues(key.groupName, key.keyspaceName)
			a.loan = tokenLoanGauge.WithLabelValues(key.groupName, key.keyspaceName)
			for i, event := range slotEvents {
				a.events[i] = slotEventsCounter.WithLabelValues(key.groupName, key.keyspaceName, event)
			}
		}
	} else if a == nil || a.activeSlots == nil || a.slotKeyspaceID != keyspaceID {
		return
	}
	a.lastSlotScan = now
	a.activeSlots.Set(float64(snapshot.SlotCount))
	a.loan.Set(snapshot.TokenLoan)
	if snapshot.LastActivity.After(a.lastSlotActivity) {
		a.lastSlotActivity = snapshot.LastActivity
	}
	if snapshot.HasEvents {
		created, deleted, expired := group.drainSlotEvents()
		for i, n := range [...]uint64{created, deleted, expired} {
			a.events[i].Add(float64(n))
		}
		if now.After(a.lastSlotActivity) {
			a.lastSlotActivity = now
		}
	}
}

func (a *allocationMetrics) dropRequests(key groupMetricsKey) {
	if a.granted == nil {
		return
	}
	grantedTokensHistogram.DeleteLabelValues(key.groupName, key.keyspaceName)
	trickleDurationHistogram.DeleteLabelValues(key.groupName, key.keyspaceName)
	a.granted, a.trickle = nil, nil
	for i, c := range a.causes {
		if c != nil {
			label := requestCauses[i]
			requestCauseCounter.DeleteLabelValues(key.groupName, key.keyspaceName, label.kind, label.cause)
			a.causes[i] = nil
		}
	}
}

func (a *allocationMetrics) dropSlots(key groupMetricsKey) {
	if a.activeSlots == nil {
		return
	}
	activeSlotCountGauge.DeleteLabelValues(key.groupName, key.keyspaceName)
	tokenLoanGauge.DeleteLabelValues(key.groupName, key.keyspaceName)
	a.activeSlots, a.loan = nil, nil
	a.lastSlotActivity = time.Time{}
	for i, event := range slotEvents {
		slotEventsCounter.DeleteLabelValues(key.groupName, key.keyspaceName, event)
		a.events[i] = nil
	}
}

func (m *metrics) resetAllocationMetrics() {
	m.allocationEnabled.Store(false)
	for key, a := range m.allocationMetricsMap {
		a.dropRequests(key)
		a.dropSlots(key)
	}
	clear(m.allocationMetricsMap)
	clear(m.slotsFlushed)
}
