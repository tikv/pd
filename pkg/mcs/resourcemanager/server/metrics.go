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
	"context"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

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
			Help:      "Current total token loan amount per resource group.",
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

// metrics has two locks, taken in the order flushMu, seriesMu, mu.
type metrics struct {
	// seriesMu guards seriesRefs and the caches, and serializes creating and
	// deleting the series they own. Series that only the flusher uses, such as
	// slots, overrides and the RU peak, can also change outside of it. Creating
	// or deleting a series waits while its vector is being scraped, so a token
	// RPC takes seriesMu only when its group has no request metrics yet. It is
	// never held across a resource group lock or a storage call, so Init can
	// take it while a previous flusher is stuck.
	seriesMu sync.Mutex
	// mu guards activeTerm, requestMetricsMap and consumptionRecordMap for
	// token RPCs. It is never held across a series operation. Changing
	// activeTerm or requestMetricsMap also requires seriesMu.
	mu         sync.RWMutex
	ruTimeline *ruTimeline
	// record update time of each resource group metrics.
	consumptionRecordMap map[consumptionRecordKey]time.Time
	// max per sec trackers for each keyspace and resource group.
	maxPerSecTrackerMap map[trackerKey]*maxPerSecCostTracker
	// cached counter metrics for each keyspace, resource group and RU type.
	counterMetricsMap map[metricsKey]*counterMetrics
	// cached gauge metrics for each keyspace, resource group and RU type.
	gaugeMetricsMap map[metricsKey]*gaugeMetrics
	// cached request metrics for each keyspace and resource group.
	requestMetricsMap map[requestMetricsKey]*requestMetrics
	// cached service limit metric labels for each keyspace.
	serviceLimitMetricsMap map[uint32]string
	// seriesRefs counts the cached metrics that share the same label values.
	seriesRefs map[seriesKey]int
	// activeTerm identifies the term that owns the series, and is 0 between
	// terms. Token RPCs publish outside the metrics flusher and can outlive
	// their term, so they carry the one they started in.
	activeTerm, lastTerm uint64
}

type seriesKind uint8

const (
	counterTypeSeries seriesKind = iota
	counterSharedSeries
	gaugeSeries
	maxPerSecSeries
	requestSeries
	serviceLimitSeries
)

type seriesKey struct {
	kind                            seriesKind
	keyspaceName, groupName, ruType string
}

// ruTypeLabels lists every RU type a consumption record can carry.
var ruTypeLabels = [...]string{defaultTypeLabel, backgroundTypeLabel, tiflashTypeLabel}

func (m *metrics) retainSeriesLocked(key seriesKey) {
	m.seriesRefs[key]++
}

// releaseSeriesLocked reports whether the last reference was released.
func (m *metrics) releaseSeriesLocked(key seriesKey) bool {
	if m.seriesRefs[key] > 1 {
		m.seriesRefs[key]--
		return false
	}
	delete(m.seriesRefs, key)
	return true
}

type consumptionRecordKey struct {
	keyspaceID uint32
	groupName  string
	ruType     string
}

type staleConsumptionRecord struct {
	key        consumptionRecordKey
	lastUpdate time.Time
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

type requestMetricsKey struct {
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
		requestMetricsMap:      make(map[requestMetricsKey]*requestMetrics),
		serviceLimitMetricsMap: make(map[uint32]string),
		seriesRefs:             make(map[seriesKey]int),
		activeTerm:             1,
		lastTerm:               1,
	}
}

func (m *metrics) currentTerm() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.activeTerm
}

// insertConsumptionRecord inserts the consumption record.
func (m *metrics) insertConsumptionRecord(keyspaceID uint32, groupName string, ruType string, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.insertConsumptionRecordLocked(keyspaceID, groupName, ruType, now)
}

func (m *metrics) insertConsumptionRecordLocked(keyspaceID uint32, groupName string, ruType string, now time.Time) {
	key := consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  groupName,
		ruType:     ruType,
	}
	m.consumptionRecordMap[key] = now
}

func (m *metrics) getMaxPerSecTracker(keyspaceID uint32, keyspaceName, groupName string) *maxPerSecCostTracker {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	key := trackerKey{keyspaceID, groupName}
	tracker := m.maxPerSecTrackerMap[key]
	if tracker == nil {
		if m.seriesRefs[seriesKey{maxPerSecSeries, keyspaceName, groupName, ""}] > 0 {
			// The name moved to this keyspace before the retired one rebound.
			// Detach and reset the shared gauges so an idle successor starts at zero.
			deleteMaxPerSecTrackerLabelValues(keyspaceName, groupName)
		}
		tracker = newMaxPerSecCostTracker(keyspaceName, groupName, defaultCollectIntervalSec)
		m.maxPerSecTrackerMap[key] = tracker
		m.retainSeriesLocked(tracker.series())
	} else if !tracker.matchLabels(keyspaceName, groupName) {
		if m.releaseSeriesLocked(tracker.series()) {
			tracker.deleteLabelValues()
		}
		if m.seriesRefs[seriesKey{maxPerSecSeries, keyspaceName, groupName, ""}] > 0 {
			deleteMaxPerSecTrackerLabelValues(keyspaceName, groupName)
		}
		tracker.setLabels(keyspaceName, groupName)
		m.retainSeriesLocked(tracker.series())
	}
	return tracker
}

func (m *metrics) getCounterMetrics(keyspaceID uint32, keyspaceName, groupName, ruType string) *counterMetrics {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	key := metricsKey{keyspaceID, groupName, ruType}
	cm := m.counterMetricsMap[key]
	if !cm.matchLabels(keyspaceName, groupName, ruType) {
		m.dropCounterMetricsLocked(key)
		cm = newCounterMetrics(keyspaceName, groupName, ruType)
		m.counterMetricsMap[key] = cm
		m.retainSeriesLocked(cm.typeSeries())
		m.retainSeriesLocked(cm.sharedSeries())
	}
	return cm
}

func (m *metrics) getGaugeMetrics(keyspaceID uint32, keyspaceName, groupName string) *gaugeMetrics {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	key := metricsKey{keyspaceID, groupName, ""}
	gm := m.gaugeMetricsMap[key]
	if !gm.matchLabels(keyspaceName, groupName) {
		m.dropGaugeMetricsLocked(key)
		if m.seriesRefs[seriesKey{gaugeSeries, keyspaceName, groupName, ""}] > 0 {
			// The name moved to this keyspace and the retired one has not been
			// relabeled yet. Start without its values, because an idle group
			// does not write every gauge.
			deleteGaugeMetricLabelValues(keyspaceName, groupName)
		}
		gm = newGaugeMetrics(keyspaceName, groupName)
		m.gaugeMetricsMap[key] = gm
		m.retainSeriesLocked(gm.series())
	}
	return gm
}

func (m *metrics) getRequestMetrics(term uint64, keyspaceID uint32, keyspaceName, groupName string, now time.Time) *requestMetrics {
	return m.getRequestMetricsResolved(term, keyspaceID, groupName, now, keyspaceName, false, 0, nil, nil)
}

func (m *metrics) getRequestMetricsResolved(
	term uint64,
	keyspaceID uint32,
	groupName string,
	now time.Time,
	keyspaceName string,
	displaced bool,
	rev uint64,
	resolve func(uint32) (string, bool, uint64),
	currentRev func() uint64,
) *requestMetrics {
	key := requestMetricsKey{keyspaceID: keyspaceID, groupName: groupName}
	for {
		if currentRev != nil && currentRev() != rev {
			keyspaceName, displaced, rev = resolve(keyspaceID)
			continue
		}
		allowFallbackReuse := !displaced
		if rm, ok := m.getCachedRequestMetrics(term, key, keyspaceName, now, allowFallbackReuse); ok {
			return rm
		}
		m.seriesMu.Lock()
		// The term and the cache entry cannot change while seriesMu is held.
		if currentRev != nil && currentRev() != rev {
			m.seriesMu.Unlock()
			keyspaceName, displaced, rev = resolve(keyspaceID)
			continue
		}
		if rm, ok := m.getCachedRequestMetrics(term, key, keyspaceName, now, allowFallbackReuse); ok {
			m.seriesMu.Unlock()
			return rm
		}
		m.dropRequestMetricsLocked(key)
		rm := newRequestMetrics(keyspaceName, groupName)
		rm.lastRecordUnix.Store(now.UnixNano())
		m.retainSeriesLocked(rm.series())
		m.mu.Lock()
		m.requestMetricsMap[key] = rm
		m.insertConsumptionRecordLocked(keyspaceID, groupName, defaultTypeLabel, now)
		m.mu.Unlock()
		m.seriesMu.Unlock()
		return rm
	}
}

// getCachedRequestMetrics never waits for a scrape. It reports false when the
// caller has to create the metrics, and returns nil for an ended term.
func (m *metrics) getCachedRequestMetrics(term uint64, key requestMetricsKey, keyspaceName string, now time.Time, allowFallbackReuse bool) (*requestMetrics, bool) {
	m.mu.RLock()
	active, rm := m.activeTerm, m.requestMetricsMap[key]
	m.mu.RUnlock()
	if term == 0 || term != active {
		return nil, true
	}
	if !rm.matchesRequest(keyspaceName, key.groupName, allowFallbackReuse) {
		return nil, false
	}
	if !rm.shouldTouchRecord(now) {
		return rm, true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Cleanup or a new term can remove the entry between the two locks.
	if m.requestMetricsMap[key] != rm {
		return nil, term != m.activeTerm
	}
	if rm.shouldTouchRecord(now) {
		rm.lastRecordUnix.Store(now.UnixNano())
		m.insertConsumptionRecordLocked(key.keyspaceID, key.groupName, defaultTypeLabel, now)
	}
	return rm, true
}

// The drop helpers remove one cache entry and the series only it still used.
func (m *metrics) dropCounterMetricsLocked(key metricsKey) {
	cm := m.counterMetricsMap[key]
	if cm == nil {
		return
	}
	delete(m.counterMetricsMap, key)
	if m.releaseSeriesLocked(cm.typeSeries()) {
		cm.deleteTypeLabelValues()
	}
	if m.releaseSeriesLocked(cm.sharedSeries()) {
		deleteSharedCounterMetricLabelValues(cm.keyspaceName, cm.groupName)
	}
}

func (m *metrics) dropGaugeMetricsLocked(key metricsKey) {
	gm := m.gaugeMetricsMap[key]
	if gm == nil {
		return
	}
	delete(m.gaugeMetricsMap, key)
	if m.releaseSeriesLocked(gm.series()) {
		gm.deleteLabelValues()
	}
}

func (m *metrics) dropRequestMetricsLocked(key requestMetricsKey) {
	m.mu.Lock()
	rm := m.requestMetricsMap[key]
	delete(m.requestMetricsMap, key)
	m.mu.Unlock()
	m.releaseRequestMetricsLocked(rm)
}

// releaseRequestMetricsLocked runs after rm has left requestMetricsMap.
func (m *metrics) releaseRequestMetricsLocked(rm *requestMetrics) {
	if rm != nil && m.releaseSeriesLocked(rm.series()) {
		rm.deleteLabelValues()
	}
}

func (m *metrics) dropMaxPerSecTrackerLocked(key trackerKey) {
	tracker := m.maxPerSecTrackerMap[key]
	if tracker == nil {
		return
	}
	delete(m.maxPerSecTrackerMap, key)
	if m.releaseSeriesLocked(tracker.series()) {
		tracker.deleteLabelValues()
	}
}

func (m *metrics) getStaleConsumptionRecords(now time.Time) []staleConsumptionRecord {
	m.mu.RLock()
	defer m.mu.RUnlock()
	records := make([]staleConsumptionRecord, 0)
	for r, lastTime := range m.consumptionRecordMap {
		if now.Sub(lastTime) > metricsCleanupTimeout {
			records = append(records, staleConsumptionRecord{
				key:        r,
				lastUpdate: lastTime,
			})
		}
	}
	return records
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

// resetAll removes this manager's metric series without consulting storage.
func (m *metrics) resetAll() {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.mu.RLock()
	term := m.activeTerm
	m.mu.RUnlock()
	m.resetRequestMetricsLocked(term)
	m.resetFlushedLocked()
}

// beginTerm starts a term for token RPCs after removing the request series of
// the previous one. Init calls it before the manager serves, so no grant of
// the new term is lost while the previous flusher is still running.
func (m *metrics) beginTerm(ctx context.Context) (uint64, error) {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.resetRequestMetricsLocked(0)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.lastTerm++
	m.mu.Lock()
	m.activeTerm = m.lastTerm
	m.mu.Unlock()
	return m.lastTerm, nil
}

// endRequestTerm revokes term and deletes its request series without waiting
// for flushMu. It is idempotent and leaves a newer term untouched.
func (m *metrics) endRequestTerm(term uint64) {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	if m.activeTerm == term {
		m.resetRequestMetricsLocked(0)
	}
}

// endTerm removes the series of a finished flusher. The request series are
// kept if a later term already owns them.
func (m *metrics) endTerm(term uint64) {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	if m.activeTerm == term {
		m.resetRequestMetricsLocked(0)
	}
	m.resetFlushedLocked()
}

// resetFlushed removes everything a flusher publishes. Only the goroutine that
// holds flushMu may call it, because the RU timeline has no lock.
func (m *metrics) resetFlushed() {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.resetFlushedLocked()
}

func (m *metrics) resetRequestMetricsLocked(term uint64) {
	m.mu.Lock()
	old := m.requestMetricsMap
	m.requestMetricsMap = make(map[requestMetricsKey]*requestMetrics)
	m.activeTerm = term
	m.mu.Unlock()
	for _, rm := range old {
		m.releaseRequestMetricsLocked(rm)
	}
}

func (m *metrics) resetFlushedLocked() {
	m.ruTimeline.reset()
	for _, metric := range m.counterMetricsMap {
		metric.deleteLabelValues()
	}
	for _, metric := range m.gaugeMetricsMap {
		metric.deleteLabelValues()
	}
	for _, tracker := range m.maxPerSecTrackerMap {
		tracker.deleteLabelValues()
	}
	for _, keyspaceName := range m.serviceLimitMetricsMap {
		serviceLimit.DeleteLabelValues(keyspaceName)
	}
	m.counterMetricsMap = make(map[metricsKey]*counterMetrics)
	m.gaugeMetricsMap = make(map[metricsKey]*gaugeMetrics)
	m.maxPerSecTrackerMap = make(map[trackerKey]*maxPerSecCostTracker)
	m.serviceLimitMetricsMap = make(map[uint32]string)
	maps.DeleteFunc(m.seriesRefs, func(key seriesKey, _ int) bool { return key.kind != requestSeries })
	// The next term can already have request metrics; keep their records so
	// that they still expire.
	m.mu.Lock()
	defer m.mu.Unlock()
	m.consumptionRecordMap = make(map[consumptionRecordKey]time.Time, len(m.requestMetricsMap))
	for key, rm := range m.requestMetricsMap {
		m.insertConsumptionRecordLocked(key.keyspaceID, key.groupName, defaultTypeLabel, time.Unix(0, rm.lastRecordUnix.Load()))
	}
}

func (m *metrics) cleanupAllMetrics(r consumptionRecordKey) {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.mu.Lock()
	rm, last := m.detachConsumptionRecordLocked(r)
	m.mu.Unlock()
	m.dropDetachedRecordMetricsLocked(r, rm, last)
}

func (m *metrics) cleanupStaleMetrics(r staleConsumptionRecord) bool {
	return m.cleanupStaleMetricsForTerm(0, r)
}

func (m *metrics) cleanupStaleMetricsForTerm(term uint64, r staleConsumptionRecord) bool {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.mu.Lock()
	if term != 0 && m.activeTerm != term {
		m.mu.Unlock()
		return false
	}
	lastUpdate, ok := m.consumptionRecordMap[r.key]
	if !ok || !lastUpdate.Equal(r.lastUpdate) {
		m.mu.Unlock()
		return false
	}
	rm, last := m.detachConsumptionRecordLocked(r.key)
	m.mu.Unlock()
	m.dropDetachedRecordMetricsLocked(r.key, rm, last)
	return true
}

// detachConsumptionRecordLocked removes the consumption record and, when
// applicable, its requestMetrics cache entry together under mu so a token RPC
// either refreshes the record first or creates new metrics afterwards.
func (m *metrics) detachConsumptionRecordLocked(r consumptionRecordKey) (*requestMetrics, bool) {
	delete(m.consumptionRecordMap, r)
	last := !m.hasConsumptionRecordLocked(r.keyspaceID, r.groupName)
	var rm *requestMetrics
	if r.ruType == defaultTypeLabel || last {
		key := requestMetricsKey{r.keyspaceID, r.groupName}
		rm = m.requestMetricsMap[key]
		delete(m.requestMetricsMap, key)
	}
	return rm, last
}

func (m *metrics) dropDetachedRecordMetricsLocked(r consumptionRecordKey, rm *requestMetrics, last bool) {
	m.releaseRequestMetricsLocked(rm)
	m.dropCounterMetricsLocked(metricsKey(r))
	if last {
		for _, ruType := range ruTypeLabels {
			m.dropCounterMetricsLocked(metricsKey{r.keyspaceID, r.groupName, ruType})
		}
		m.dropLiveMetricsLocked(trackerKey{r.keyspaceID, r.groupName})
	}
}

// getUnrecordedGroups returns the groups whose series exist only because they
// were flushed while alive. Every flushed group has a max-per-sec tracker, so
// maxPerSecTrackerMap is a superset of gaugeMetricsMap.
func (m *metrics) getUnrecordedGroups() []trackerKey {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []trackerKey
	for key := range m.maxPerSecTrackerMap {
		if !m.hasConsumptionRecordLocked(key.keyspaceID, key.groupName) {
			keys = append(keys, key)
		}
	}
	return keys
}

func (m *metrics) cleanupDeletedGroup(key trackerKey) {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	m.mu.RLock()
	hasRecord := m.hasConsumptionRecordLocked(key.keyspaceID, key.groupName)
	m.mu.RUnlock()
	if hasRecord {
		return
	}
	m.dropLiveMetricsLocked(key)
}

// dropLiveMetricsLocked removes the series that every live group has.
func (m *metrics) dropLiveMetricsLocked(key trackerKey) {
	m.dropGaugeMetricsLocked(metricsKey{key.keyspaceID, key.groupName, ""})
	m.dropMaxPerSecTrackerLocked(key)
}

func (m *metrics) hasConsumptionRecordLocked(keyspaceID uint32, groupName string) bool {
	for _, ruType := range ruTypeLabels {
		if _, ok := m.consumptionRecordMap[consumptionRecordKey{keyspaceID, groupName, ruType}]; ok {
			return true
		}
	}
	return false
}

type counterMetrics struct {
	keyspaceName               string
	groupName                  string
	ruLabelType                string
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
		groupName:                  groupName,
		ruLabelType:                ruLabelType,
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

func (m *counterMetrics) matchLabels(keyspaceName, groupName, ruLabelType string) bool {
	return m != nil && m.keyspaceName == keyspaceName && m.groupName == groupName && m.ruLabelType == ruLabelType
}

func (m *counterMetrics) deleteLabelValues() {
	if m == nil {
		return
	}
	deleteCounterMetricLabelValues(m.keyspaceName, m.groupName, m.ruLabelType)
}

func (m *counterMetrics) deleteTypeLabelValues() {
	if m == nil {
		return
	}
	deleteTypeCounterMetricLabelValues(m.keyspaceName, m.groupName, m.ruLabelType)
}

func (m *counterMetrics) typeSeries() seriesKey {
	return seriesKey{counterTypeSeries, m.keyspaceName, m.groupName, m.ruLabelType}
}

func (m *counterMetrics) sharedSeries() seriesKey {
	return seriesKey{counterSharedSeries, m.keyspaceName, m.groupName, ""}
}

func (m *gaugeMetrics) series() seriesKey {
	return seriesKey{gaugeSeries, m.keyspaceName, m.groupName, ""}
}

func (m *requestMetrics) series() seriesKey {
	return seriesKey{requestSeries, m.keyspaceName, m.groupName, ""}
}

func (t *maxPerSecCostTracker) series() seriesKey {
	return seriesKey{maxPerSecSeries, t.keyspaceName, t.groupName, ""}
}

// newPushRUGatherer gathers the RU counters for the push endpoint, which only
// ever received resolved keyspace names. Fallback names stay on the scrape path.
func newPushRUGatherer() prometheus.Gatherer {
	registry := prometheus.NewRegistry()
	registry.MustRegister(readRequestUnitCost, writeRequestUnitCost, sqlLayerRequestUnitCost)
	return prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
		families, err := registry.Gather()
		for _, family := range families {
			family.Metric = slices.DeleteFunc(family.GetMetric(), func(metric *dto.Metric) bool {
				return slices.ContainsFunc(metric.GetLabel(), func(label *dto.LabelPair) bool {
					return label.GetName() == keyspaceNameLabel && isFallbackKeyspaceName(label.GetValue())
				})
			})
		}
		return slices.DeleteFunc(families, func(family *dto.MetricFamily) bool { return len(family.GetMetric()) == 0 }), err
	})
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

type requestMetrics struct {
	keyspaceName                string
	groupName                   string
	grantedTokensObserver       prometheus.Observer
	trickleDurationObserver     prometheus.Observer
	serviceLimitThrottleCounter prometheus.Counter
	groupThrottleCounter        prometheus.Counter
	serviceLimitTrickleCounter  prometheus.Counter
	groupTrickleCounter         prometheus.Counter
	lastRecordUnix              atomic.Int64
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
		keyspaceName:                keyspaceName,
		groupName:                   groupName,
		grantedTokensObserver:       grantedTokensHistogram.WithLabelValues(groupName, keyspaceName),
		trickleDurationObserver:     trickleDurationHistogram.WithLabelValues(groupName, keyspaceName),
		serviceLimitThrottleCounter: requestCauseCounter.WithLabelValues(groupName, keyspaceName, throttleKindLabel, serviceLimitCauseLabel),
		groupThrottleCounter:        requestCauseCounter.WithLabelValues(groupName, keyspaceName, throttleKindLabel, groupCauseLabel),
		serviceLimitTrickleCounter:  requestCauseCounter.WithLabelValues(groupName, keyspaceName, trickleKindLabel, serviceLimitCauseLabel),
		groupTrickleCounter:         requestCauseCounter.WithLabelValues(groupName, keyspaceName, trickleKindLabel, groupCauseLabel),
	}
}

func (m *requestMetrics) matchLabels(keyspaceName, groupName string) bool {
	return m != nil && m.keyspaceName == keyspaceName && m.groupName == groupName
}

func (m *requestMetrics) shouldReuseFor(keyspaceName, groupName string) bool {
	if m.matchLabels(keyspaceName, groupName) {
		return true
	}
	return m != nil && m.groupName == groupName && isFallbackKeyspaceName(keyspaceName) && !isFallbackKeyspaceName(m.keyspaceName)
}

func (m *requestMetrics) matchesRequest(keyspaceName, groupName string, allowFallbackReuse bool) bool {
	if !allowFallbackReuse {
		return m.matchLabels(keyspaceName, groupName)
	}
	return m.shouldReuseFor(keyspaceName, groupName)
}

func (m *requestMetrics) deleteLabelValues() {
	if m == nil {
		return
	}
	deleteRequestMetricLabelValues(m.keyspaceName, m.groupName)
}

func (m *requestMetrics) shouldTouchRecord(now time.Time) bool {
	last := m.lastRecordUnix.Load()
	return now.Sub(time.Unix(0, last)) >= metricsCleanupInterval
}

func (m *requestMetrics) observe(observation requestMetricsObservation) {
	if m == nil {
		return
	}
	m.grantedTokensObserver.Observe(observation.grantedTokens)
	m.trickleDurationObserver.Observe(float64(observation.trickleTimeMs))
	if observation.serviceLimited {
		m.serviceLimitThrottleCounter.Inc()
	}
	if observation.groupLimited {
		m.groupThrottleCounter.Inc()
	}
	if observation.serviceTrickled {
		m.serviceLimitTrickleCounter.Inc()
	}
	if observation.groupTrickled {
		m.groupTrickleCounter.Inc()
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
		overrideFillRateGauge:              overrideSettings.WithLabelValues(groupName, keyspaceName, fillRateLabel),
		overrideBurstLimitGauge:            overrideSettings.WithLabelValues(groupName, keyspaceName, burstLimitLabel),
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

func (m *gaugeMetrics) matchLabels(keyspaceName, groupName string) bool {
	return m != nil && m.keyspaceName == keyspaceName && m.groupName == groupName
}

func (m *gaugeMetrics) deleteLabelValues() {
	if m == nil {
		return
	}
	deleteGaugeMetricLabelValues(m.keyspaceName, m.groupName)
}

func (m *gaugeMetrics) setGroup(group *ResourceGroup, keyspaceName string) {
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
		overrideSettings.DeleteLabelValues(group.Name, keyspaceName, fillRateLabel)
	} else {
		m.overrideFillRateGauge.Set(overrideFillRate)
	}
	overrideBurstLimit := group.getOverrideBurstLimit()
	if overrideBurstLimit == -1 {
		overrideSettings.DeleteLabelValues(group.Name, keyspaceName, burstLimitLabel)
	} else {
		m.overrideBurstLimitGauge.Set(float64(overrideBurstLimit))
	}

	slotMetrics := group.GetSlotMetrics()
	if !slotMetrics.Used && m.activeSlotCountGauge == nil {
		// Most groups, such as the default group of an idle keyspace, never have
		// a slot. Once a group had one, it keeps reporting zeros while it is
		// alive, and so does a new group that takes over the cached entry of a
		// deleted one.
		return
	}
	m.createSlotSeries()
	m.activeSlotCountGauge.Set(float64(slotMetrics.SlotCount))
	m.tokenLoanGauge.Set(slotMetrics.TokenLoan)
	if created, deleted, expired := group.DrainSlotEvents(); created+deleted+expired > 0 {
		m.slotCreatedCounter.Add(float64(created))
		m.slotDeletedCounter.Add(float64(deleted))
		m.slotExpiredCounter.Add(float64(expired))
	}
}

func (m *gaugeMetrics) setSampledRUPerSec(ruPerSec float64) {
	m.sampledRequestUnitPerSecGauge.Set(ruPerSec)
}

func (m *metrics) setOrRemoveServiceLimitMetrics(keyspaceID uint32, keyspaceName string, limit float64) {
	m.seriesMu.Lock()
	defer m.seriesMu.Unlock()
	oldName, tracked := m.serviceLimitMetricsMap[keyspaceID]
	if tracked && (limit <= 0 || oldName != keyspaceName) {
		delete(m.serviceLimitMetricsMap, keyspaceID)
		if m.releaseSeriesLocked(seriesKey{kind: serviceLimitSeries, keyspaceName: oldName}) {
			serviceLimit.DeleteLabelValues(oldName)
		}
		tracked = false
	}
	if limit <= 0 {
		return
	}
	serviceLimit.WithLabelValues(keyspaceName).Set(limit)
	if !tracked {
		m.serviceLimitMetricsMap[keyspaceID] = keyspaceName
		m.retainSeriesLocked(seriesKey{kind: serviceLimitSeries, keyspaceName: keyspaceName})
	}
}

func deleteLabelValues(keyspaceName, groupName, ruLabelType string) {
	deleteCounterMetricLabelValues(keyspaceName, groupName, ruLabelType)
	deleteGaugeMetricLabelValues(keyspaceName, groupName)
	deleteMaxPerSecTrackerLabelValues(keyspaceName, groupName)
	deleteRequestMetricLabelValues(keyspaceName, groupName)
}

func deleteGroupLabelValues(keyspaceName, groupName string) {
	deleteSharedCounterMetricLabelValues(keyspaceName, groupName)
	deleteGaugeMetricLabelValues(keyspaceName, groupName)
	deleteRequestMetricLabelValues(keyspaceName, groupName)
}

func deleteCounterMetricLabelValues(keyspaceName, groupName, ruLabelType string) {
	deleteTypeCounterMetricLabelValues(keyspaceName, groupName, ruLabelType)
	deleteSharedCounterMetricLabelValues(keyspaceName, groupName)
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

func deleteGaugeMetricLabelValues(keyspaceName, groupName string) {
	availableRUCounter.DeleteLabelValues(groupName, groupName, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, priorityLabel, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, ruPerSecLabel, keyspaceName)
	resourceGroupConfigGauge.DeleteLabelValues(groupName, ruCapacityLabel, keyspaceName)
	sampledRequestUnitPerSec.DeleteLabelValues(groupName, keyspaceName)
	overrideSettings.DeleteLabelValues(groupName, keyspaceName, fillRateLabel)
	overrideSettings.DeleteLabelValues(groupName, keyspaceName, burstLimitLabel)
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

func deleteRequestMetricLabelValues(keyspaceName, groupName string) {
	grantedTokensHistogram.DeleteLabelValues(groupName, keyspaceName)
	trickleDurationHistogram.DeleteLabelValues(groupName, keyspaceName)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, throttleKindLabel, serviceLimitCauseLabel)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, throttleKindLabel, groupCauseLabel)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, trickleKindLabel, serviceLimitCauseLabel)
	requestCauseCounter.DeleteLabelValues(groupName, keyspaceName, trickleKindLabel, groupCauseLabel)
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

func (t *maxPerSecCostTracker) matchLabels(keyspaceName, groupName string) bool {
	return t != nil && t.keyspaceName == keyspaceName && t.groupName == groupName
}

func (t *maxPerSecCostTracker) deleteLabelValues() {
	if t == nil {
		return
	}
	deleteMaxPerSecTrackerLabelValues(t.keyspaceName, t.groupName)
}

func (t *maxPerSecCostTracker) setLabels(keyspaceName, groupName string) {
	t.keyspaceName = keyspaceName
	t.groupName = groupName
	t.rruMaxMetrics = readRequestUnitMaxPerSecCost.WithLabelValues(groupName, keyspaceName)
	t.wruMaxMetrics = writeRequestUnitMaxPerSecCost.WithLabelValues(groupName, keyspaceName)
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
