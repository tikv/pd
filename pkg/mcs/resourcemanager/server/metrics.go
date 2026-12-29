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
	throttleKindLabel         = "throttling"
	trickleKindLabel          = "trickle"
	serviceLimitCauseLabel    = "service_limit"
	groupCauseLabel           = "group_fill_rate_or_burst"

	// Labels for the config.
	ruPerSecLabel   = "ru_per_sec"
	ruCapacityLabel = "ru_capacity"
	priorityLabel   = "priority"

	maxPendingConsumptionEntries = 4096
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
	requestCauseCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: serverSubsystem,
			Name:      "request_cause_total",
			Help:      "Counter of throttling and trickle contributing causes per resource group.",
		}, []string{newResourceGroupNameLabel, keyspaceNameLabel, kindLabel, "cause"})
)

// Only backgroundMetricsFlush accesses these caches, under Manager.flushMu.
type metrics struct {
	ruTimeline *ruTimeline
	// allocationMetricsEnabled tracks whether the six token allocation and slot
	// server metrics families are currently enabled in the flusher.
	allocationMetricsEnabled bool
	// record update time of each resource group metrics.
	consumptionRecordMap map[consumptionRecordKey]time.Time
	// max per sec trackers for each keyspace and resource group.
	maxPerSecTrackerMap map[trackerKey]*maxPerSecCostTracker
	// cached counter metrics for each keyspace, resource group and RU type.
	counterMetricsMap map[metricsKey]*counterMetrics
	// cached gauge metrics for each keyspace and resource group.
	gaugeMetricsMap map[metricsKey]*gaugeMetrics
	// cached request metrics for each keyspace and resource group.
	requestMetricsMap map[trackerKey]*requestMetrics
	// cached service limit metric labels for each keyspace.
	serviceLimitMetricsMap map[uint32]string
	// pendingConsumption buffers Prometheus RU/resource counter deltas when
	// keyspace ownership validation hits a transient storage error. Replayed
	// once ownership is confirmed; dropped on displacement, expiry, or reset.
	pendingConsumption map[uint32]map[consumptionRecordKey]*pendingConsumptionDelta
	pendingCount       int
}

type pendingConsumptionDelta struct {
	rru                      float64
	wru                      float64
	activeRU                 float64
	tikvRUV2                 float64
	tidbRUV2                 float64
	tiflashRUV2              float64
	totalRUV2                float64
	sqlRU                    float64
	readBytes                float64
	writeBytes               float64
	readCrossAZTrafficBytes  float64
	writeCrossAZTrafficBytes float64
	kvCPUTimeMs              float64
	sqlCPUTimeMs             float64
	kvReadRPCCount           float64
	kvWriteRPCCount          float64
	lastUpdated              time.Time
}

// ruTypeLabels lists every RU type a consumption record can carry.
var ruTypeLabels = [...]string{defaultTypeLabel, backgroundTypeLabel, tiflashTypeLabel}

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
	prometheus.MustRegister(grantedTokensHistogram)
	prometheus.MustRegister(activeSlotCountGauge)
	prometheus.MustRegister(slotEventsCounter)
	prometheus.MustRegister(tokenLoanGauge)
	prometheus.MustRegister(trickleDurationHistogram)
	prometheus.MustRegister(requestCauseCounter)
}

func newMetrics() *metrics {
	return &metrics{
		ruTimeline:             newRUTimeline(),
		consumptionRecordMap:   make(map[consumptionRecordKey]time.Time),
		maxPerSecTrackerMap:    make(map[trackerKey]*maxPerSecCostTracker),
		counterMetricsMap:      make(map[metricsKey]*counterMetrics),
		gaugeMetricsMap:        make(map[metricsKey]*gaugeMetrics),
		requestMetricsMap:      make(map[trackerKey]*requestMetrics),
		serviceLimitMetricsMap: make(map[uint32]string),
		pendingConsumption:     make(map[uint32]map[consumptionRecordKey]*pendingConsumptionDelta),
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

func (m *metrics) getMaxPerSecTracker(keyspaceID uint32, keyspaceName, groupName string) *maxPerSecCostTracker {
	tracker := m.maxPerSecTrackerMap[trackerKey{keyspaceID, groupName}]
	if tracker == nil {
		tracker = newMaxPerSecCostTracker(keyspaceName, groupName, defaultCollectIntervalSec)
		m.maxPerSecTrackerMap[trackerKey{keyspaceID, groupName}] = tracker
	}
	return tracker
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

func (m *metrics) getRequestMetrics(keyspaceID uint32, keyspaceName, groupName string) *requestMetrics {
	key := trackerKey{keyspaceID, groupName}
	if m.requestMetricsMap[key] == nil {
		m.requestMetricsMap[key] = newRequestMetrics(keyspaceName, groupName)
	}
	return m.requestMetricsMap[key]
}

func consumptionRULabelType(item *consumptionItem) string {
	if item.isTiFlash {
		return tiflashTypeLabel
	}
	if item.isBackground {
		return backgroundTypeLabel
	}
	return defaultTypeLabel
}

func (m *metrics) bufferPendingConsumption(
	consumptionInfo *consumptionItem,
	controllerConfig *ControllerConfig,
	now time.Time,
) {
	if consumptionInfo == nil || consumptionInfo.Consumption == nil {
		return
	}
	id := consumptionInfo.keyspaceID
	c := consumptionInfo.Consumption
	var inc pendingConsumptionDelta
	var hasDelta bool
	if c.RRU > 0 {
		inc.rru = c.RRU
		hasDelta = true
	}
	if c.WRU > 0 {
		inc.wru = c.WRU
		hasDelta = true
	}
	if activeRU := calculateActiveRU(c, controllerConfig, id); activeRU > 0 {
		inc.activeRU = activeRU
		hasDelta = true
	}
	if c.TikvRUV2 > 0 {
		inc.tikvRUV2 = c.TikvRUV2
		hasDelta = true
	}
	if c.TidbRUV2 > 0 {
		inc.tidbRUV2 = c.TidbRUV2
		hasDelta = true
	}
	if c.TiflashRUV2 > 0 {
		inc.tiflashRUV2 = c.TiflashRUV2
		hasDelta = true
	}
	if ruv2 := c.TikvRUV2 + c.TidbRUV2 + c.TiflashRUV2; ruv2 > 0 {
		inc.totalRUV2 = ruv2
		hasDelta = true
	}
	if c.ReadBytes > 0 {
		inc.readBytes = c.ReadBytes
		hasDelta = true
	}
	if c.WriteBytes > 0 {
		inc.writeBytes = c.WriteBytes
		hasDelta = true
	}
	if c.TotalCpuTimeMs > 0 {
		if sqlRU := calculateSQLRU(c, controllerConfig); sqlRU > 0 {
			inc.sqlRU = sqlRU
			inc.sqlCPUTimeMs = c.SqlLayerCpuTimeMs
			hasDelta = true
		}
		if kvCPUTimeMs := c.TotalCpuTimeMs - c.SqlLayerCpuTimeMs; kvCPUTimeMs > 0 {
			inc.kvCPUTimeMs = kvCPUTimeMs
			hasDelta = true
		}
	}
	if c.KvReadRpcCount > 0 {
		inc.kvReadRPCCount = c.KvReadRpcCount
		hasDelta = true
	}
	if c.KvWriteRpcCount > 0 {
		inc.kvWriteRPCCount = c.KvWriteRpcCount
		hasDelta = true
	}
	if c.ReadCrossAzTrafficBytes > 0 {
		inc.readCrossAZTrafficBytes = float64(c.ReadCrossAzTrafficBytes)
		hasDelta = true
	}
	if c.WriteCrossAzTrafficBytes > 0 {
		inc.writeCrossAZTrafficBytes = float64(c.WriteCrossAzTrafficBytes)
		hasDelta = true
	}
	if !hasDelta {
		return
	}
	key := consumptionRecordKey{
		keyspaceID: id,
		groupName:  consumptionInfo.resourceGroupName,
		ruType:     consumptionRULabelType(consumptionInfo),
	}
	byKey := m.pendingConsumption[id]
	delta := byKey[key]
	if delta == nil {
		if m.pendingCount >= maxPendingConsumptionEntries {
			return
		}
		if byKey == nil {
			byKey = make(map[consumptionRecordKey]*pendingConsumptionDelta)
			m.pendingConsumption[id] = byKey
		}
		delta = &pendingConsumptionDelta{}
		byKey[key] = delta
		m.pendingCount++
	}
	delta.rru += inc.rru
	delta.wru += inc.wru
	delta.activeRU += inc.activeRU
	delta.tikvRUV2 += inc.tikvRUV2
	delta.tidbRUV2 += inc.tidbRUV2
	delta.tiflashRUV2 += inc.tiflashRUV2
	delta.totalRUV2 += inc.totalRUV2
	delta.readBytes += inc.readBytes
	delta.writeBytes += inc.writeBytes
	delta.sqlRU += inc.sqlRU
	delta.sqlCPUTimeMs += inc.sqlCPUTimeMs
	delta.kvCPUTimeMs += inc.kvCPUTimeMs
	delta.kvReadRPCCount += inc.kvReadRPCCount
	delta.kvWriteRPCCount += inc.kvWriteRPCCount
	delta.readCrossAZTrafficBytes += inc.readCrossAZTrafficBytes
	delta.writeCrossAZTrafficBytes += inc.writeCrossAZTrafficBytes
	if now.After(delta.lastUpdated) {
		delta.lastUpdated = now
	}
}

func (m *metrics) dropPendingKeyspace(keyspaceID uint32) {
	if byKey := m.pendingConsumption[keyspaceID]; len(byKey) > 0 {
		m.pendingCount -= len(byKey)
		delete(m.pendingConsumption, keyspaceID)
	}
}

func (m *metrics) pendingKeyspaceIDs() []uint32 {
	if len(m.pendingConsumption) == 0 {
		return nil
	}
	ids := make([]uint32, 0, len(m.pendingConsumption))
	for id := range m.pendingConsumption {
		ids = append(ids, id)
	}
	return ids
}

func (m *metrics) flushPendingKeyspace(keyspaceID uint32, keyspaceName string) {
	if len(m.pendingConsumption) == 0 {
		return
	}
	byKey := m.pendingConsumption[keyspaceID]
	if len(byKey) == 0 {
		return
	}
	delete(m.pendingConsumption, keyspaceID)
	m.pendingCount -= len(byKey)
	for key, delta := range byKey {
		m.getMaxPerSecTracker(key.keyspaceID, keyspaceName, key.groupName).collectRU(delta.rru, delta.wru)
		m.getCounterMetrics(key.keyspaceID, keyspaceName, key.groupName, key.ruType).addPending(delta)
		if prev, ok := m.consumptionRecordMap[key]; !ok || delta.lastUpdated.After(prev) {
			m.consumptionRecordMap[key] = delta.lastUpdated
		}
	}
}

func (m *metrics) recordConsumption(
	consumptionInfo *consumptionItem,
	controllerConfig *ControllerConfig,
	now time.Time,
) {
	keyspaceID := consumptionInfo.keyspaceID
	keyspaceName := consumptionInfo.keyspaceName
	groupName := consumptionInfo.resourceGroupName
	ruLabelType := consumptionRULabelType(consumptionInfo)
	consumption := consumptionInfo.Consumption
	if consumption == nil {
		return
	}
	m.ruTimeline.record(consumptionInfo, now)
	m.getMaxPerSecTracker(keyspaceID, keyspaceName, groupName).collect(consumption)
	m.getCounterMetrics(keyspaceID, keyspaceName, groupName, ruLabelType).add(consumption, controllerConfig, keyspaceID)
	m.insertConsumptionRecord(keyspaceID, groupName, ruLabelType, now)
}

// resetAll removes only this manager's series, without consulting storage.
func (m *metrics) resetAll() {
	m.ruTimeline.reset()
	m.dropMatchingMetrics(func(uint32) bool { return true })
	// Release emptied map storage after a leadership term.
	*m = *newMetrics()
}

// dropKeyspaceMetrics runs once on name takeover, before any new children
// are bound. Ordinary per-group expiry never scans the other keyspaces.
func (m *metrics) dropKeyspaceMetrics(id uint32) {
	m.ruTimeline.dropKeyspace(id)
	m.dropMatchingMetrics(func(other uint32) bool { return id == other })
}

func (m *metrics) dropMatchingMetrics(matches func(uint32) bool) {
	for key := range m.consumptionRecordMap {
		if matches(key.keyspaceID) {
			delete(m.consumptionRecordMap, key)
		}
	}
	for key, cm := range m.counterMetricsMap {
		if matches(key.keyspaceID) {
			deleteTypeCounterMetricLabelValues(cm.keyspaceName, key.groupName, key.ruType)
			deleteSharedCounterMetricLabelValues(cm.keyspaceName, key.groupName)
			delete(m.counterMetricsMap, key)
		}
	}
	for key := range m.maxPerSecTrackerMap {
		if matches(key.keyspaceID) {
			m.cleanupDeletedGroup(key)
		}
	}
	// Partial initialization and request-only groups need no tracker.
	for key := range m.gaugeMetricsMap {
		if matches(key.keyspaceID) {
			m.cleanupDeletedGroup(trackerKey{key.keyspaceID, key.groupName})
		}
	}
	for key := range m.requestMetricsMap {
		if matches(key.keyspaceID) {
			m.cleanupDeletedGroup(key)
		}
	}
	for id, name := range m.serviceLimitMetricsMap {
		if matches(id) {
			serviceLimit.DeleteLabelValues(name)
			delete(m.serviceLimitMetricsMap, id)
		}
	}
	for id, byKey := range m.pendingConsumption {
		if matches(id) {
			m.pendingCount -= len(byKey)
			delete(m.pendingConsumption, id)
		}
	}
}

func (m *metrics) hasCounterMetrics(keyspaceID uint32, groupName string) bool {
	for _, ruType := range ruTypeLabels {
		if _, ok := m.counterMetricsMap[metricsKey{keyspaceID, groupName, ruType}]; ok {
			return true
		}
	}
	return false
}

func (m *metrics) dropCounterMetrics(key metricsKey) {
	cm := m.counterMetricsMap[key]
	if cm == nil {
		return
	}
	delete(m.counterMetricsMap, key)
	deleteTypeCounterMetricLabelValues(cm.keyspaceName, key.groupName, key.ruType)
	if !m.hasCounterMetrics(key.keyspaceID, key.groupName) {
		deleteSharedCounterMetricLabelValues(cm.keyspaceName, key.groupName)
	}
}

func (m *metrics) dropRequestMetrics(key trackerKey) {
	if rm := m.requestMetricsMap[key]; rm != nil {
		rm.deleteLabelValues()
		delete(m.requestMetricsMap, key)
	}
}

// dropAllocationMetrics removes only the six opt-in token allocation and slot
// series owned by this manager, leaving baseline metrics and records intact.
func (m *metrics) dropAllocationMetrics() {
	for key := range m.requestMetricsMap {
		m.dropRequestMetrics(key)
	}
	for _, gm := range m.gaugeMetricsMap {
		gm.dropSlotSeries()
	}
}

func (m *metrics) cleanupStaleMetrics(now time.Time) {
	for id, byKey := range m.pendingConsumption {
		for key, delta := range byKey {
			if now.Sub(delta.lastUpdated) > metricsCleanupTimeout {
				delete(byKey, key)
				m.pendingCount--
			}
		}
		if len(byKey) == 0 {
			delete(m.pendingConsumption, id)
		}
	}
	for key, rm := range m.requestMetricsMap {
		if now.Sub(rm.lastObserved) > metricsCleanupTimeout {
			m.dropRequestMetrics(key)
		}
	}
	for record, last := range m.consumptionRecordMap {
		if now.Sub(last) <= metricsCleanupTimeout {
			continue
		}
		delete(m.consumptionRecordMap, record)
		m.dropCounterMetrics(metricsKey(record))
		groupKey := trackerKey{record.keyspaceID, record.groupName}
		if !m.hasConsumptionRecord(record.keyspaceID, record.groupName) {
			m.cleanupExpiredConsumptionGroup(groupKey, now)
		}
	}
}

// A periodic flush creates a tracker before binding gauges, even for groups
// that have never requested tokens or reported consumption. Request-only groups
// also have no consumption record.
func (m *metrics) getUnrecordedGroups() []trackerKey {
	seen := make(map[trackerKey]struct{}, len(m.maxPerSecTrackerMap))
	var keys []trackerKey
	add := func(key trackerKey) {
		if _, ok := seen[key]; ok || m.hasConsumptionRecord(key.keyspaceID, key.groupName) {
			return
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	for key := range m.maxPerSecTrackerMap {
		add(key)
	}
	for key := range m.requestMetricsMap {
		add(key)
	}
	return keys
}

func (m *metrics) cleanupExpiredConsumptionGroup(key trackerKey, now time.Time) {
	gaugeKey := metricsKey{key.keyspaceID, key.groupName, ""}
	if gm := m.gaugeMetricsMap[gaugeKey]; gm != nil && gm.hasFreshSlotSeries(now) {
		return
	}
	m.dropGroupGaugesAndTracker(key)
}

// dropGroupGaugesAndTracker always removes the tracker and gauge entry together;
// flushResourceGroupMetrics always creates the tracker before the gauge entry,
// so getUnrecordedGroups only needs to scan maxPerSecTrackerMap and requestMetricsMap.
func (m *metrics) dropGroupGaugesAndTracker(key trackerKey) {
	if tracker := m.maxPerSecTrackerMap[key]; tracker != nil {
		deleteMaxPerSecTrackerLabelValues(tracker.keyspaceName, key.groupName)
		delete(m.maxPerSecTrackerMap, key)
	}
	gaugeKey := metricsKey{key.keyspaceID, key.groupName, ""}
	if gm := m.gaugeMetricsMap[gaugeKey]; gm != nil {
		gm.dropSlotSeries()
		deleteBaseGaugeMetricLabelValues(gm.keyspaceName, key.groupName)
		delete(m.gaugeMetricsMap, gaugeKey)
	}
}

func (m *metrics) cleanupDeletedGroup(key trackerKey) {
	m.dropGroupGaugesAndTracker(key)
	m.dropRequestMetrics(key)
}

func (m *metrics) hasConsumptionRecord(keyspaceID uint32, groupName string) bool {
	for _, ruType := range ruTypeLabels {
		if _, ok := m.consumptionRecordMap[consumptionRecordKey{keyspaceID, groupName, ruType}]; ok {
			return true
		}
	}
	return false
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

func (m *counterMetrics) addPending(delta *pendingConsumptionDelta) {
	if delta == nil {
		return
	}
	if delta.rru > 0 {
		m.RRUMetrics.Add(delta.rru)
	}
	if delta.wru > 0 {
		m.WRUMetrics.Add(delta.wru)
	}
	if delta.activeRU > 0 {
		m.ActiveRUMetrics.Add(delta.activeRU)
	}
	if delta.tikvRUV2 > 0 {
		m.TiKVRUV2Metrics.Add(delta.tikvRUV2)
	}
	if delta.tidbRUV2 > 0 {
		m.TiDBRUV2Metrics.Add(delta.tidbRUV2)
	}
	if delta.tiflashRUV2 > 0 {
		m.TiFlashRUV2Metrics.Add(delta.tiflashRUV2)
	}
	if delta.totalRUV2 > 0 {
		m.TotalRUV2Metrics.Add(delta.totalRUV2)
	}
	if delta.readBytes > 0 {
		m.ReadByteMetrics.Add(delta.readBytes)
	}
	if delta.writeBytes > 0 {
		m.WriteByteMetrics.Add(delta.writeBytes)
	}
	if delta.sqlRU > 0 {
		m.SQLLayerRUMetrics.Add(delta.sqlRU)
	}
	if delta.sqlCPUTimeMs > 0 {
		m.SQLCPUMetrics.Add(delta.sqlCPUTimeMs)
	}
	if delta.kvCPUTimeMs > 0 {
		m.KvCPUMetrics.Add(delta.kvCPUTimeMs)
	}
	if delta.kvReadRPCCount > 0 {
		m.ReadRequestCountMetrics.Add(delta.kvReadRPCCount)
	}
	if delta.kvWriteRPCCount > 0 {
		m.WriteRequestCountMetrics.Add(delta.kvWriteRPCCount)
	}
	if delta.readCrossAZTrafficBytes > 0 {
		m.ReadCrossAZTrafficMetrics.Add(delta.readCrossAZTrafficBytes)
	}
	if delta.writeCrossAZTrafficBytes > 0 {
		m.WriteCrossAZTrafficMetrics.Add(delta.writeCrossAZTrafficBytes)
	}
}

type requestMetrics struct {
	keyspaceName                string
	groupName                   string
	lastObserved                time.Time
	grantedTokensObserver       prometheus.Observer
	trickleDurationObserver     prometheus.Observer
	serviceLimitThrottleCounter prometheus.Counter
	groupThrottleCounter        prometheus.Counter
	serviceLimitTrickleCounter  prometheus.Counter
	groupTrickleCounter         prometheus.Counter
}

type requestMetricsObservation struct {
	grantedTokens   float64
	trickleTimeMs   int64
	serviceLimited  bool
	groupLimited    bool
	serviceTrickled bool
	groupTrickled   bool
}

func newRequestMetrics(keyspaceName, groupName string) *requestMetrics {
	return &requestMetrics{
		keyspaceName:            keyspaceName,
		groupName:               groupName,
		grantedTokensObserver:   grantedTokensHistogram.WithLabelValues(groupName, keyspaceName),
		trickleDurationObserver: trickleDurationHistogram.WithLabelValues(groupName, keyspaceName),
	}
}

func (m *requestMetrics) observe(observation requestMetricsObservation) {
	m.grantedTokensObserver.Observe(observation.grantedTokens)
	m.trickleDurationObserver.Observe(float64(observation.trickleTimeMs))
	if observation.serviceLimited {
		if m.serviceLimitThrottleCounter == nil {
			m.serviceLimitThrottleCounter = requestCauseCounter.WithLabelValues(m.groupName, m.keyspaceName, throttleKindLabel, serviceLimitCauseLabel)
		}
		m.serviceLimitThrottleCounter.Inc()
	}
	if observation.groupLimited {
		if m.groupThrottleCounter == nil {
			m.groupThrottleCounter = requestCauseCounter.WithLabelValues(m.groupName, m.keyspaceName, throttleKindLabel, groupCauseLabel)
		}
		m.groupThrottleCounter.Inc()
	}
	if observation.serviceTrickled {
		if m.serviceLimitTrickleCounter == nil {
			m.serviceLimitTrickleCounter = requestCauseCounter.WithLabelValues(m.groupName, m.keyspaceName, trickleKindLabel, serviceLimitCauseLabel)
		}
		m.serviceLimitTrickleCounter.Inc()
	}
	if observation.groupTrickled {
		if m.groupTrickleCounter == nil {
			m.groupTrickleCounter = requestCauseCounter.WithLabelValues(m.groupName, m.keyspaceName, trickleKindLabel, groupCauseLabel)
		}
		m.groupTrickleCounter.Inc()
	}
}

func (m *requestMetrics) deleteLabelValues() {
	grantedTokensHistogram.DeleteLabelValues(m.groupName, m.keyspaceName)
	trickleDurationHistogram.DeleteLabelValues(m.groupName, m.keyspaceName)
	if m.serviceLimitThrottleCounter != nil {
		requestCauseCounter.DeleteLabelValues(m.groupName, m.keyspaceName, throttleKindLabel, serviceLimitCauseLabel)
	}
	if m.groupThrottleCounter != nil {
		requestCauseCounter.DeleteLabelValues(m.groupName, m.keyspaceName, throttleKindLabel, groupCauseLabel)
	}
	if m.serviceLimitTrickleCounter != nil {
		requestCauseCounter.DeleteLabelValues(m.groupName, m.keyspaceName, trickleKindLabel, serviceLimitCauseLabel)
	}
	if m.groupTrickleCounter != nil {
		requestCauseCounter.DeleteLabelValues(m.groupName, m.keyspaceName, trickleKindLabel, groupCauseLabel)
	}
}

type gaugeMetrics struct {
	keyspaceName                       string
	groupName                          string
	availableRUCounter                 prometheus.Gauge
	priorityResourceGroupConfigGauge   prometheus.Gauge
	ruPerSecResourceGroupConfigGauge   prometheus.Gauge
	ruCapacityResourceGroupConfigGauge prometheus.Gauge
	sampledRequestUnitPerSecGauge      prometheus.Gauge
	overrideFillRateGauge              prometheus.Gauge
	overrideBurstLimitGauge            prometheus.Gauge
	activeSlotCountGauge               prometheus.Gauge
	tokenLoanGauge                     prometheus.Gauge
	slotCreatedCounter                 prometheus.Counter
	slotDeletedCounter                 prometheus.Counter
	slotExpiredCounter                 prometheus.Counter
	lastSlotActivity                   time.Time
}

func newGaugeMetrics(keyspaceName, groupName string) *gaugeMetrics {
	return &gaugeMetrics{
		keyspaceName:                       keyspaceName,
		groupName:                          groupName,
		availableRUCounter:                 availableRUCounter.WithLabelValues(groupName, groupName, keyspaceName),
		priorityResourceGroupConfigGauge:   resourceGroupConfigGauge.WithLabelValues(groupName, priorityLabel, keyspaceName),
		ruPerSecResourceGroupConfigGauge:   resourceGroupConfigGauge.WithLabelValues(groupName, ruPerSecLabel, keyspaceName),
		ruCapacityResourceGroupConfigGauge: resourceGroupConfigGauge.WithLabelValues(groupName, ruCapacityLabel, keyspaceName),
		sampledRequestUnitPerSecGauge:      sampledRequestUnitPerSec.WithLabelValues(groupName, keyspaceName),
	}
}

// createSlotSeries is idempotent. Only the flusher calls it.
func (m *gaugeMetrics) createSlotSeries() {
	if m.activeSlotCountGauge != nil {
		return
	}
	m.activeSlotCountGauge = activeSlotCountGauge.WithLabelValues(m.groupName, m.keyspaceName)
	m.tokenLoanGauge = tokenLoanGauge.WithLabelValues(m.groupName, m.keyspaceName)
	m.slotCreatedCounter = slotEventsCounter.WithLabelValues(m.groupName, m.keyspaceName, slotCreatedEventLabel)
	m.slotDeletedCounter = slotEventsCounter.WithLabelValues(m.groupName, m.keyspaceName, slotDeletedEventLabel)
	m.slotExpiredCounter = slotEventsCounter.WithLabelValues(m.groupName, m.keyspaceName, slotExpiredEventLabel)
}

func (m *gaugeMetrics) hasFreshSlotSeries(now time.Time) bool {
	return m.activeSlotCountGauge != nil && !m.lastSlotActivity.IsZero() && now.Sub(m.lastSlotActivity) <= metricsCleanupTimeout
}

func (m *gaugeMetrics) dropSlotSeries() {
	if m.activeSlotCountGauge == nil {
		return
	}
	deleteSlotMetricLabelValues(m.keyspaceName, m.groupName)
	m.activeSlotCountGauge = nil
	m.tokenLoanGauge = nil
	m.slotCreatedCounter = nil
	m.slotDeletedCounter = nil
	m.slotExpiredCounter = nil
	m.lastSlotActivity = time.Time{}
}

func (m *gaugeMetrics) setGroup(group *ResourceGroup) {
	// skip basic metrics for the default group.
	if group.Name != DefaultResourceGroupName {
		ru := math.Max(group.getRUToken(), 0)
		m.availableRUCounter.Set(ru)
		m.priorityResourceGroupConfigGauge.Set(group.getPriority())
		m.ruPerSecResourceGroupConfigGauge.Set(group.getFillRate(true))
		m.ruCapacityResourceGroupConfigGauge.Set(float64(group.getBurstLimit(true)))
	}

	m.setOverride(&m.overrideFillRateGauge, fillRateLabel, group.getOverrideFillRate())
	m.setOverride(&m.overrideBurstLimitGauge, burstLimitLabel, float64(group.getOverrideBurstLimit()))
}

// setSlots updates the opt-in slot series when enabled. Stale slots are hidden
// without mutating allocator state (expired events are still counted on the
// next allocation request), and bound zero handles expire after
// metricsCleanupTimeout of slot inactivity even without consumption records.
func (m *gaugeMetrics) setSlots(group *ResourceGroup, now time.Time) {
	slotMetrics := group.GetSlotMetrics(now)
	switch {
	case slotMetrics.Active:
		m.createSlotSeries()
		if !slotMetrics.LastActivity.IsZero() && slotMetrics.LastActivity.After(m.lastSlotActivity) {
			m.lastSlotActivity = slotMetrics.LastActivity
		}
	case m.activeSlotCountGauge == nil:
		return
	case m.lastSlotActivity.IsZero():
		m.lastSlotActivity = now
	case now.Sub(m.lastSlotActivity) > metricsCleanupTimeout:
		m.dropSlotSeries()
		return
	}
	m.activeSlotCountGauge.Set(float64(slotMetrics.SlotCount))
	m.tokenLoanGauge.Set(slotMetrics.TokenLoan)
	if created, deleted, expired := group.DrainSlotEvents(); created+deleted+expired > 0 {
		m.slotCreatedCounter.Add(float64(created))
		m.slotDeletedCounter.Add(float64(deleted))
		m.slotExpiredCounter.Add(float64(expired))
		if now.After(m.lastSlotActivity) {
			m.lastSlotActivity = now
		}
	}
	if slotMetrics.Active && m.lastSlotActivity.IsZero() {
		m.lastSlotActivity = now
	}
}

// Deleting a child detaches the cached handle. Bind a fresh one on reactivation.
func (m *gaugeMetrics) setOverride(gauge *prometheus.Gauge, label string, value float64) {
	if value < 0 {
		if *gauge != nil {
			overrideSettings.DeleteLabelValues(m.groupName, m.keyspaceName, label)
			*gauge = nil
		}
		return
	}
	if *gauge == nil {
		*gauge = overrideSettings.WithLabelValues(m.groupName, m.keyspaceName, label)
	}
	(*gauge).Set(value)
}

func (m *gaugeMetrics) setSampledRUPerSec(ruPerSec float64) {
	m.sampledRequestUnitPerSecGauge.Set(ruPerSec)
}

func (m *metrics) setOrRemoveServiceLimitMetrics(keyspaceID uint32, keyspaceName string, limit float64) {
	if limit <= 0 {
		if name, ok := m.serviceLimitMetricsMap[keyspaceID]; ok {
			serviceLimit.DeleteLabelValues(name)
			delete(m.serviceLimitMetricsMap, keyspaceID)
		}
		return
	}
	m.serviceLimitMetricsMap[keyspaceID] = keyspaceName
	serviceLimit.WithLabelValues(keyspaceName).Set(limit)
}

func deleteTypeCounterMetricLabelValues(keyspaceName, groupName, ruLabelType string) {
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

func deleteSharedCounterMetricLabelValues(keyspaceName, groupName string) {
	sqlLayerRequestUnitCost.DeleteLabelValues(groupName, groupName, keyspaceName)
	crossAZTrafficCost.DeleteLabelValues(groupName, readTypeLabel, keyspaceName)
	crossAZTrafficCost.DeleteLabelValues(groupName, writeTypeLabel, keyspaceName)
	requestCount.DeleteLabelValues(groupName, groupName, readTypeLabel, keyspaceName)
	requestCount.DeleteLabelValues(groupName, groupName, writeTypeLabel, keyspaceName)
}

func deleteBaseGaugeMetricLabelValues(keyspaceName, groupName string) {
	availableRUCounter.DeleteLabelValues(groupName, groupName, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, priorityLabel, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, ruPerSecLabel, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, ruCapacityLabel, keyspaceName)
	sampledRequestUnitPerSec.DeleteLabelValues(groupName, keyspaceName)
	overrideSettings.DeleteLabelValues(groupName, keyspaceName, fillRateLabel)
	overrideSettings.DeleteLabelValues(groupName, keyspaceName, burstLimitLabel)
}

func deleteSlotMetricLabelValues(keyspaceName, groupName string) {
	activeSlotCountGauge.DeleteLabelValues(groupName, keyspaceName)
	tokenLoanGauge.DeleteLabelValues(groupName, keyspaceName)
	slotEventsCounter.DeleteLabelValues(groupName, keyspaceName, slotCreatedEventLabel)
	slotEventsCounter.DeleteLabelValues(groupName, keyspaceName, slotDeletedEventLabel)
	slotEventsCounter.DeleteLabelValues(groupName, keyspaceName, slotExpiredEventLabel)
}

func deleteMaxPerSecTrackerLabelValues(keyspaceName, groupName string) {
	readRequestUnitMaxPerSecCost.DeleteLabelValues(groupName, keyspaceName)
	writeRequestUnitMaxPerSecCost.DeleteLabelValues(groupName, keyspaceName)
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
	t.collectRU(consume.RRU, consume.WRU)
}

func (t *maxPerSecCostTracker) collectRU(rru, wru float64) {
	t.rruSum += rru
	t.wruSum += wru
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
