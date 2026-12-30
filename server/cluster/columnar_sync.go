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

package cluster

import (
	"strconv"
	"sync"

	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/metering"
)

var _ metering.Collector = (*columnarSyncCollector)(nil)

const (
	columnarSyncCollectorCategory = "columnar-sync"
	columnarSyncMeteringVersion   = "1"
	columnarSyncBytesField        = "column_write_bytes"
	// columnarSyncLargeDelta is the delta, not the cumulative total, that is
	// logged and still recorded. 1 TB.
	columnarSyncLargeDelta = uint64(1_000_000_000_000)
)

// keyspaceNamer resolves a keyspace id without holding the collector lock.
// Classification uses the state first. GetEnabledKeyspaceNameByID hides a
// disabled keyspace, a missing keyspace, and a storage failure behind one error.
type keyspaceNamer interface {
	GetKeyspaceStateByID(keyspaceID uint32) (keyspacepb.KeyspaceState, error)
	GetKeyspaceNameByID(keyspaceID uint32) (string, error)
}

func keyspaceNamerFrom(manager *keyspace.Manager) keyspaceNamer {
	if manager == nil {
		return nil
	}
	return manager
}

// columnarSyncWatermarkKey is one store's cumulative total for one keyspace.
// A store keeps a single generation, so the start time is not part of the key.
type columnarSyncWatermarkKey struct {
	storeID    uint64
	keyspaceID uint32
}

// columnarSyncCollector turns per-store cumulative totals into per-minute deltas.
// Aggregate takes pending and leaves the watermark. A new PD leader term resets
// the watermark and generation, and keeps pending so this member's writer can
// still flush deltas accepted before leadership changed.
type columnarSyncCollector struct {
	// mu guards pending, watermark, and tracked.
	mu sync.Mutex
	// keyspaces resolves names outside mu. Nil means there is no keyspace manager.
	keyspaces keyspaceNamer
	// pending holds deltas not yet written, summed by keyspace across stores.
	pending map[uint32]uint64
	// watermark is the cumulative total already seen for one store and keyspace.
	watermark map[columnarSyncWatermarkKey]uint64
	// tracked is the StoreStats.start_time of the generation this PD leader
	// term bills for a store. start_time is second-granular and fixed for one
	// CSE process. A missing store has not been seen. Only a larger start_time
	// is treated as a new process.
	tracked map[uint64]uint32
	// warnNoName logs the missing keyspace manager once.
	warnNoName sync.Once
}

func newColumnarSyncCollector(keyspaces keyspaceNamer) *columnarSyncCollector {
	return &columnarSyncCollector{
		keyspaces: keyspaces,
		pending:   make(map[uint32]uint64),
		watermark: make(map[columnarSyncWatermarkKey]uint64),
		tracked:   make(map[uint64]uint32),
	}
}

// Category implements metering.Collector.
func (*columnarSyncCollector) Category() string { return columnarSyncCollectorCategory }

// Collect implements metering.Collector. Heartbeats call Accept instead.
// The writer interface requires this method, and this collector has nothing
// to take from a periodic scan.
func (*columnarSyncCollector) Collect(any) {}

// ensureColumnarSyncCollector registers the collector the first time this
// process becomes leader. A later campaign keeps the registered value, resets
// the watermark, and leaves pending in place. RegisterCollector replaces the
// collector for a category, so constructing a new one here would drop deltas
// that have not been flushed.
func ensureColumnarSyncCollector(writer *metering.Writer, keyspaces keyspaceNamer) {
	if writer == nil {
		log.Info("no metering writer provided, the columnar sync collector will not be registered")
		return
	}
	if collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector); ok {
		log.Info("reuse the registered columnar sync collector")
		collector.beginTerm()
		return
	}
	log.Info("register the columnar sync collector")
	writer.RegisterCollector(newColumnarSyncCollector(keyspaces))
}

// HandleColumnarSyncReport records one store heartbeat's cumulative totals.
// A nil report is a heartbeat with nothing to send. A zero start time, or a
// report whose stats are all nil, is counted and ignored. An empty stats list
// with a non-zero start time records a zero baseline, so the first conversion
// is billed in full. The caller still returns a successful heartbeat. No
// writer, or no collector on this process, also leaves the watermark unchanged.
//
// startTime is StoreStats.start_time, the CSE process boot time in seconds.
// Billing is at-most-once only inside one PD leader term. After failover, a
// delayed heartbeat from the previous term can arrive first and become the
// new baseline. The next newer total then bills the gap again. Strict
// at-most-once across failover is not provided.
func HandleColumnarSyncReport(writer *metering.Writer, storeID uint64, startTime uint32, report *pdpb.ColumnarSyncReport) {
	if report == nil {
		return
	}
	if startTime == 0 {
		columnarSyncRejectedTotal.WithLabelValues("invalid").Inc()
		return
	}
	merged, duplicated := mergeColumnarSyncStats(report.GetStats())
	if len(report.GetStats()) > 0 && len(merged) == 0 {
		columnarSyncRejectedTotal.WithLabelValues("invalid").Inc()
		return
	}
	if writer == nil {
		return
	}
	collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	if !ok || collector == nil {
		return
	}
	collector.accept(storeID, startTime, merged, duplicated)
}

// mergeColumnarSyncStats keeps the larger value when one report repeats a keyspace.
// The returned count is the number of extra occurrences, not the number of keyspaces.
func mergeColumnarSyncStats(stats []*pdpb.ColumnarSyncStat) (map[uint32]uint64, int) {
	merged := make(map[uint32]uint64, len(stats))
	duplicated := 0
	for _, stat := range stats {
		if stat == nil {
			continue
		}
		keyspaceID := stat.GetKeyspaceId()
		bytes := stat.GetColumnWriteBytes()
		if prev, ok := merged[keyspaceID]; ok {
			duplicated++
			if bytes > prev {
				merged[keyspaceID] = bytes
			}
			continue
		}
		merged[keyspaceID] = bytes
	}
	return merged, duplicated
}

// accept records one store heartbeat's cumulative totals for this PD leader term.
// stats maps a keyspace ID to that process total.
func (c *columnarSyncCollector) accept(storeID uint64, startTime uint32, stats map[uint32]uint64, duplicated int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if duplicated > 0 {
		columnarSyncDuplicateKeyspaceTotal.Add(float64(duplicated))
	}
	prevStart, tracked := c.tracked[storeID]
	if !tracked {
		// This PD leader term has not seen the store. Keep the totals as a
		// baseline and do not bill them. After failover this first report may
		// be a delayed heartbeat from before the leadership change. Baselining
		// on that older total lets the next newer report bill the gap again.
		for keyspaceID, bytes := range stats {
			c.watermark[columnarSyncWatermarkKey{storeID, keyspaceID}] = bytes
		}
		c.tracked[storeID] = startTime
		return
	}
	if startTime < prevStart {
		// A delayed report from an older process, or a CSE clock step backward.
		// start_time stays fixed for the life of the process, so a rollback
		// does not recover when wall time catches up. Reports from this store
		// are dropped until this PD leader term ends.
		log.Warn("ignore columnar sync report from an older store generation",
			zap.Uint64("store-id", storeID),
			zap.Uint32("start-time", startTime),
			zap.Uint32("tracked-start-time", prevStart))
		columnarSyncOlderGenerationTotal.WithLabelValues(strconv.FormatUint(storeID, 10)).Inc()
		return
	}
	if startTime > prevStart {
		// The CSE process restarted with a later start_time. Drop the old
		// generation and bill each new total.
		c.deleteStoreLocked(storeID)
		for keyspaceID, bytes := range stats {
			c.addDeltaLocked(storeID, startTime, keyspaceID, bytes)
		}
		c.tracked[storeID] = startTime
		return
	}
	// start_time is unchanged. A restart in the same second looks like the
	// same process: the new counter is billed only after it passes the old
	// watermark, so the bytes below that watermark are missed.
	for keyspaceID, bytes := range stats {
		key := columnarSyncWatermarkKey{storeID, keyspaceID}
		prev, ok := c.watermark[key]
		if !ok {
			// The keyspace was absent from the baseline because its total was
			// zero then. The whole total is unbilled.
			c.addDeltaLocked(storeID, startTime, keyspaceID, bytes)
			continue
		}
		if bytes <= prev {
			// A replay or an older heartbeat. The watermark already covers it.
			continue
		}
		c.addDeltaLocked(storeID, startTime, keyspaceID, bytes-prev)
	}
}

func (c *columnarSyncCollector) addDeltaLocked(storeID uint64, startTime, keyspaceID uint32, delta uint64) {
	if delta >= columnarSyncLargeDelta {
		log.Warn("columnar sync delta reach at least 1TB",
			zap.Uint64("store-id", storeID),
			zap.Uint32("start-time", startTime),
			zap.Uint32("keyspace-id", keyspaceID),
			zap.Uint64("delta-bytes", delta))
	}
	if delta > 0 {
		c.pending[keyspaceID] += delta
	}
	c.watermark[columnarSyncWatermarkKey{storeID, keyspaceID}] += delta
}

func (c *columnarSyncCollector) deleteStoreLocked(storeID uint64) {
	for key := range c.watermark {
		if key.storeID == storeID {
			delete(c.watermark, key)
		}
	}
}

// forgetColumnarSyncStore drops one store's watermark when its record is
// deleted. Pending deltas already calculated stay. A later heartbeat for the
// same ID starts a new baseline.
func forgetColumnarSyncStore(writer *metering.Writer, storeID uint64) {
	if writer == nil {
		return
	}
	collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	if !ok || collector == nil {
		return
	}
	collector.forgetStore(storeID)
}

func (c *columnarSyncCollector) forgetStore(storeID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteStoreLocked(storeID)
	delete(c.tracked, storeID)
}

// beginTerm starts a new PD leader term. The watermark and generation are
// cleared so the first report only baselines. Pending stays: those deltas
// were already accepted, and this member's writer still flushes them.
func (c *columnarSyncCollector) beginTerm() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watermark = make(map[columnarSyncWatermarkKey]uint64)
	c.tracked = make(map[uint64]uint32)
}

// Aggregate implements metering.Collector. It takes the pending map, resolves
// names outside the lock, and puts unresolved bytes back with +=.
// The watermark stays.
func (c *columnarSyncCollector) Aggregate() []map[string]any {
	c.mu.Lock()
	pending := c.pending
	c.pending = make(map[uint32]uint64)
	c.mu.Unlock()

	if len(pending) == 0 {
		return nil
	}
	if c.keyspaces == nil {
		c.warnNoName.Do(func() {
			log.Warn("columnar sync collector has no keyspace manager, bytes stay pending")
		})
		c.putBack(pending)
		return nil
	}

	records := make([]map[string]any, 0, len(pending))
	putBack := make(map[uint32]uint64)
	for keyspaceID, bytes := range pending {
		record, retry := c.classifyKeyspace(keyspaceID, bytes)
		if retry {
			putBack[keyspaceID] += bytes
			continue
		}
		if record != nil {
			records = append(records, record)
		}
	}
	c.putBack(putBack)
	return records
}

func (c *columnarSyncCollector) putBack(bytesByKeyspace map[uint32]uint64) {
	if len(bytesByKeyspace) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for keyspaceID, bytes := range bytesByKeyspace {
		if bytes == 0 {
			continue
		}
		c.pending[keyspaceID] += bytes
	}
}

// classifyKeyspace returns a metering record, or asks the caller to put the bytes back.
// A false retry with a nil record means the bytes are dropped on purpose.
// The watermark is not moved here; Accept already advanced it.
func (c *columnarSyncCollector) classifyKeyspace(keyspaceID uint32, bytes uint64) (map[string]any, bool) {
	// NullKeyspaceID is the keyspace-agnostic sentinel. It is not a billable
	// keyspace. Default keyspace 0 is billed from its real state: ENABLED in
	// classic mode, and not found in NextGen when it was never created.
	if keyspaceID == constant.NullKeyspaceID {
		columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found").Inc()
		return nil, false
	}
	state, err := c.keyspaces.GetKeyspaceStateByID(keyspaceID)
	if err != nil {
		if errors.ErrorEqual(err, errs.ErrKeyspaceNotFound) {
			columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found").Inc()
			return nil, false
		}
		// Any other error means we should retry later.
		return nil, true
	}
	switch state {
	case keyspacepb.KeyspaceState_ENABLED:
		name, nameErr := c.keyspaces.GetKeyspaceNameByID(keyspaceID)
		if nameErr != nil || name == "" {
			return nil, true
		}
		return map[string]any{
			metering.DataVersionField:    columnarSyncMeteringVersion,
			metering.DataClusterIDField:  name,
			metering.DataSourceNameField: metering.SourceNamePD,
			columnarSyncBytesField:       metering.NewBytesValue(bytes),
		}, false
	case keyspacepb.KeyspaceState_DISABLED:
		columnarSyncRejectedTotal.WithLabelValues("keyspace_disabled").Inc()
		return nil, false
	default:
		// ARCHIVED and TOMBSTONE are deleted keyspaces. Any other state is
		// not billed until it is enabled.
		log.Debug("drop columnar sync bytes for a keyspace that is not enabled",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.Stringer("state", state),
			zap.Uint64("bytes", bytes))
		columnarSyncRejectedTotal.WithLabelValues("keyspace_inactive").Inc()
		return nil, false
	}
}

func (c *columnarSyncCollector) pendingBytes(keyspaceID uint32) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pending[keyspaceID]
}

func (c *columnarSyncCollector) watermarkBytes(storeID uint64, keyspaceID uint32) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	bytes, ok := c.watermark[columnarSyncWatermarkKey{storeID, keyspaceID}]
	return bytes, ok
}
