// Copyright 2016 TiKV Project Authors.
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

package tso

import (
	"context"
	"fmt"
	"runtime/trace"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/server/config"
)

const (
	// updateTimestampGuard is the min timestamp interval.
	updateTimestampGuard = time.Millisecond
	// maxLogical is the max upper limit for logical time.
	// When a TSO's logical time reaches this limit,
	// the physical time will be forced to increase.
	maxLogical = int64(1 << 18)
	// jetLagWarningThreshold is the warning threshold of jetLag in `timestampOracle.UpdateTimestamp`.
	// In case of small `updatePhysicalInterval`, the `3 * updatePhysicalInterval` would also is small,
	// and trigger unnecessary warnings about clock offset.
	// It's an empirical value.
	jetLagWarningThreshold = 150 * time.Millisecond
)

// tsoObject is used to store the current TSO in memory with a RWMutex lock.
type tsoObject struct {
	syncutil.RWMutex
	physical time.Time
	logical  int64
	// saved is the last timestamp window stored in etcd for this clock.
	// It is protected by the same lock as physical and logical.
	saved time.Time
}

// timestampOracle is used to maintain the logic of TSO.
type timestampOracle struct {
	keyspaceGroupID uint32
	member          member.Election
	storage         endpoint.TSOStorage
	// TODO: remove saveInterval
	saveInterval           time.Duration
	updatePhysicalInterval time.Duration
	maxResetTSGap          func() time.Duration
	// tso info stored in the memory
	tsoMux *tsoObject
	// Published together with the initialized clock under tsoMux.
	state atomic.Pointer[timestampState]

	// pre-initialized metrics
	metrics *tsoMetrics
}

func (t *timestampOracle) getStorageTimeout() time.Duration {
	timeout := t.saveInterval
	if timeout < config.DefaultTSOSaveInterval {
		return config.DefaultTSOSaveInterval - time.Second
	}
	return timeout - time.Second
}

func (t *timestampOracle) saveTimestamp(ts time.Time, state *timestampState) error {
	ctx, cancel := context.WithTimeout(context.Background(), t.getStorageTimeout())
	defer cancel()
	return t.storage.SaveTimestamp(ctx, t.keyspaceGroupID, ts, t.member.GetLeadership(), state.term.revision)
}

// setTSOCondition is the condition for updating physical time.
// if it returns false, the physical time will not be updated.
type setTSOCondition func(t *timestampOracle) bool

// mustInitialized is used to check whether the TSO in memory has been initialized before updating physical time.
func mustInitialized() setTSOCondition {
	return func(t *timestampOracle) bool {
		return !t.tsoMux.physical.Equal(typeutil.ZeroTime)
	}
}

// mustOverflowed is used to check whether the TSO in memory has been overflowed before updating physical time.
func mustOverflowed() setTSOCondition {
	return func(t *timestampOracle) bool {
		return overflowedLogical(t.tsoMux.logical)
	}
}

// setTSOPhysical sets the TSO's physical part with the given time.
// The caller holds tsoMux while publishing the window and the physical time.
// It returns true if the TSO's logical part is overflowed, the caller should wait for the next physical tick.
// It must satisfy all the following conditions before updating physical time.
// If not met, it will skip updating physical time and return whether the logical part is overflowed.
func (t *timestampOracle) setTSOPhysical(next time.Time, conditions ...setTSOCondition) bool {
	// check all conditions before updating physical time, if any condition is not met,
	// skip updating physical time and return whether the logical part is overflowed.
	for _, condition := range conditions {
		if !condition(t) {
			return overflowedLogical(t.tsoMux.logical)
		}
	}
	// make sure the ts won't fall back
	if typeutil.SubTSOPhysicalByWallClock(next, t.tsoMux.physical) > 0 {
		t.tsoMux.physical = next
		t.tsoMux.logical = 0
		t.metrics.saveEvent.Inc()
	}
	return overflowedLogical(t.tsoMux.logical)
}

func (t *timestampOracle) getTSO() (time.Time, int64) {
	t.tsoMux.RLock()
	defer t.tsoMux.RUnlock()
	if t.tsoMux.physical.Equal(typeutil.ZeroTime) {
		return typeutil.ZeroTime, 0
	}
	return t.tsoMux.physical, t.tsoMux.logical
}

// generateTSO will add the TSO's logical part with the given count and returns the new TSO result.
func (t *timestampOracle) generateTSO(ctx context.Context, count int64) (physical int64, logical int64) {
	defer trace.StartRegion(ctx, "timestampOracle.generateTSO").End()
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	if t.tsoMux.physical.Equal(typeutil.ZeroTime) {
		return 0, 0
	}
	physical = t.tsoMux.physical.UnixNano() / int64(time.Millisecond)
	failpoint.InjectCall("beforeGenerateTSO", physical, &t.tsoMux.logical, count)
	t.tsoMux.logical += count
	logical = t.tsoMux.logical
	return physical, logical
}

// recordSavedTime runs under tsoMux. Saves can finish out of order if a
// user reset advances the window while a previous save is returning.
func (t *timestampOracle) recordSavedTime(save time.Time) {
	last := t.tsoMux.saved
	if last.IsZero() || typeutil.SubRealTimeByWallClock(save, last) > 0 {
		t.tsoMux.saved = save
	}
}

func (t *timestampOracle) syncTimestamp(state *timestampState) error {
	log.Info("start to sync timestamp", logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0))
	t.metrics.syncEvent.Inc()

	failpoint.Inject("delaySyncTimestamp", func() {
		time.Sleep(time.Second)
	})

	last, err := t.storage.LoadTimestamp(t.keyspaceGroupID)
	if err != nil {
		return err
	}
	// We could skip the synchronization if the following conditions are met:
	//   1. The timestamp in memory has been initialized.
	//   2. The last saved timestamp in etcd is not zero.
	//   3. The last saved timestamp in memory is not zero.
	//   4. The last saved timestamp in etcd is equal to the last saved timestamp in memory.
	//   5. With PTP enabled, the clock still belongs to the same election term.
	//
	// The first check ensures the clock is initialized. The remaining checks
	// ensure the saved window can be reused. Even when the first request of
	// a group reuses the clock, publish a fresh identity so in-flight updates
	// from the previous initialization cannot change it.
	t.tsoMux.Lock()
	lastSavedTime, prev := t.tsoMux.saved, t.state.Load()
	if prev != nil && prev.term == state.term && !last.IsZero() && !lastSavedTime.IsZero() &&
		typeutil.SubRealTimeByWallClock(last, lastSavedTime) == 0 {
		t.state.Store(state)
		t.tsoMux.Unlock()
		log.Info("skip sync timestamp",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("last", last), zap.Time("last-saved", lastSavedTime))
		t.metrics.skipSyncEvent.Inc()
		return nil
	}
	t.tsoMux.Unlock()

	next := time.Now()
	failpoint.Inject("fallBackSync", func() {
		next = next.Add(time.Hour)
	})
	failpoint.Inject("systemTimeSlow", func() {
		next = next.Add(-time.Hour)
	})
	// If the current system time minus the saved etcd timestamp is less than `UpdateTimestampGuard`,
	// the timestamp allocation will start from the saved etcd timestamp temporarily.
	if typeutil.SubRealTimeByWallClock(next, last) < updateTimestampGuard {
		log.Warn("system time may be incorrect",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("last", last), zap.Time("last-saved", lastSavedTime),
			zap.Time("next", next),
			errs.ZapError(errs.ErrIncorrectSystemTime))
		next = last.Add(updateTimestampGuard)
	}
	failpoint.Inject("failedToSaveTimestamp", func() {
		failpoint.Return(errs.ErrEtcdTxnInternal)
	})
	save := next.Add(t.saveInterval)
	start := time.Now()
	if err = t.saveTimestamp(save, state); err != nil {
		t.metrics.errSaveSyncTSEvent.Inc()
		return err
	}
	t.metrics.syncSaveDuration.Observe(time.Since(start).Seconds())

	t.metrics.syncOKEvent.Inc()
	// "last" is the etcd value, "last-saved" is the in-memory window, "save" is the
	// newly persisted window, and "next" is the physical time loaded into memory
	log.Info("sync and save timestamp",
		logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
		zap.Time("last", last), zap.Time("last-saved", lastSavedTime),
		zap.Time("save", save), zap.Time("next", next),
		zap.String("member-name", t.member.Name()))
	// Publish one coherent initialization, including the term that saved it.
	t.tsoMux.Lock()
	t.recordSavedTime(save)
	t.setTSOPhysical(next)
	t.state.Store(state)
	t.tsoMux.Unlock()
	return nil
}

// resetUserTimestamp update the TSO in memory with specified TSO by an atomically way.
// When ignoreSmaller is true, a smaller tso resetting error will be ignored and do nothing.
// The TSO in memory can only be set to one which is smaller than current TSO + `maxResetTSGap`.
func (t *timestampOracle) resetUserTimestamp(tso uint64, ignoreSmaller, skipUpperBoundCheck bool) error {
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	if !t.member.IsServing() {
		t.metrics.errLeaseResetTSEvent.Inc()
		return errs.ErrResetUserTimestamp.FastGenByArgs(errs.NotLeaderErr)
	}
	var (
		nextPhysical, nextLogical = tsoutil.ParseTS(tso)
		logicalDifference         = int64(nextLogical) - t.tsoMux.logical
		physicalDifference        = typeutil.SubTSOPhysicalByWallClock(nextPhysical, t.tsoMux.physical)
	)
	// check if the TSO is initialized.
	state := t.state.Load()
	if state == nil {
		return errs.ErrResetUserTimestamp.FastGenByArgs("timestamp in memory has not been initialized")
	}
	// do not update if next physical time is less/before than prev
	if physicalDifference < 0 {
		t.metrics.errResetSmallPhysicalTSEvent.Inc()
		if ignoreSmaller {
			return nil
		}
		return errs.ErrResetUserTimestamp.FastGenByArgs("the specified ts is smaller than now")
	}
	// do not update if next logical time is less/before/equal than prev
	if physicalDifference == 0 && logicalDifference <= 0 {
		t.metrics.errResetSmallLogicalTSEvent.Inc()
		if ignoreSmaller {
			return nil
		}
		return errs.ErrResetUserTimestamp.FastGenByArgs("the specified counter is smaller than now")
	}
	// do not update if physical time is too greater than prev
	if !skipUpperBoundCheck && physicalDifference >= t.maxResetTSGap().Milliseconds() {
		t.metrics.errResetLargeTSEvent.Inc()
		return errs.ErrResetUserTimestamp.FastGenByArgs("the specified ts is too larger than now")
	}
	// save into etcd only if nextPhysical is close to lastSavedTime
	if typeutil.SubRealTimeByWallClock(t.tsoMux.saved, nextPhysical) <= updateTimestampGuard {
		save := nextPhysical.Add(t.saveInterval)
		start := time.Now()
		if err := t.saveTimestamp(save, state); err != nil {
			t.metrics.errSaveResetTSEvent.Inc()
			return err
		}
		t.recordSavedTime(save)
		t.metrics.resetSaveDuration.Observe(time.Since(start).Seconds())
		log.Info("persisted tso window to etcd (user-reset)",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("save", save), zap.Time("next", nextPhysical),
			zap.String("member-name", t.member.Name()),
		)
	}
	// save into memory only if nextPhysical or nextLogical is greater.
	t.tsoMux.physical = nextPhysical
	t.tsoMux.logical = int64(nextLogical)
	t.metrics.resetTSOOKEvent.Inc()
	return nil
}

type updatePurpose int

const (
	intervalUpdate updatePurpose = iota
	overflowUpdate
)

// updateTimestamp is used to update the timestamp.
// updatePurpose indicates the purpose of this update:
//   - intervalUpdate: update timestamp due to the periodic interval.
//   - overflowUpdate: update timestamp due to the logical overflow.
//
// This function will do two things:
//  1. When the logical time is going to be used up, increase the current physical time.
//  2. When the time window is not big enough, which means the saved etcd time minus the next physical time
//     will be less than or equal to `UpdateTimestampGuard`, then the time window needs to be updated and
//     we also need to save the next physical time plus `TSOSaveInterval` into etcd.
//
// Here is some constraints that this function must satisfy:
// 1. The saved time is monotonically increasing.
// 2. The physical time is monotonically increasing.
// 3. The physical time is always less than the saved timestamp.
//
// The first returns a boolean indicates whether the logical time is overflowed, and the second returns an error if any error occurs.
// When met logical overflow, the caller should wait for the next physical tick to retry allocating TSO, which may cause more clock offset issues and etcd load,
// so we want to avoid it as much as possible by updating physical time in advance.
//
// NOTICE: this function should be called after the TSO in memory has been initialized
// and should not be called when the TSO in memory has been reset anymore.
func (t *timestampOracle) updateTimestamp(purpose updatePurpose) (bool, error) {
	t.tsoMux.RLock()
	prevPhysical, prevLogical := t.tsoMux.physical, t.tsoMux.logical
	state, saved := t.state.Load(), t.tsoMux.saved
	t.tsoMux.RUnlock()
	if prevPhysical.Equal(typeutil.ZeroTime) {
		return false, errs.ErrUpdateTimestamp.FastGenByArgs("timestamp in memory has not been initialized")
	}

	failpoint.Inject("failedToUpdateTimestamp", func() {
		failpoint.Return(false, errs.ErrEtcdTxnInternal)
	})
	now := time.Now()
	failpoint.Inject("fallBackUpdate", func() {
		now = now.Add(time.Hour)
	})
	failpoint.Inject("systemTimeSlow", func() {
		now = now.Add(-time.Hour)
	})
	jetLag := typeutil.SubRealTimeByWallClock(now, prevPhysical)

	t.metrics.tsoPhysicalGauge.Set(float64(prevPhysical.UnixNano() / int64(time.Millisecond)))
	t.metrics.tsoPhysicalGapGauge.Set(float64(jetLag.Milliseconds()))

	if jetLag > 3*t.updatePhysicalInterval && jetLag > jetLagWarningThreshold {
		log.Warn("clock offset",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Duration("jet-lag", jetLag),
			zap.Time("prev-physical", prevPhysical),
			zap.Time("now", now),
			zap.Duration("update-physical-interval", t.updatePhysicalInterval))
		t.metrics.slowSaveEvent.Inc()
	}

	if jetLag < 0 {
		t.metrics.systemTimeSlowEvent.Inc()
	}

	var next time.Time
	// If the system time is greater, it will be synchronized with the system time.
	if jetLag > updateTimestampGuard {
		next = now
	} else if prevLogical > maxLogical/2 {
		// The reason choosing maxLogical/2 here is that it's big enough for common cases.
		// Because there is enough timestamp can be allocated before next update.
		log.Warn("the logical time may be not enough",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Int64("prev-logical", prevLogical))
		next = prevPhysical.Add(time.Millisecond)
	} else {
		// It will still use the previous physical time to alloc the timestamp.
		t.metrics.skipSaveEvent.Inc()
		return false, nil
	}

	// It is not safe to increase the physical time to `next`.
	// The time window needs to be updated and saved to etcd.
	var save time.Time
	if typeutil.SubRealTimeByWallClock(saved, next) <= updateTimestampGuard {
		// Only IntervalUpdate is allowed to save timestamp into etcd.
		// It would be dangerous to save timestamp into etcd when handling overflowUpdate.
		// We don't want to update the physical time too frequently because of logical overflow, which may cause more clock offset issues and etcd load.
		if purpose != intervalUpdate {
			t.metrics.notAllowedSaveTimestampEvent.Inc()
			return true, nil
		}
		save = next.Add(t.saveInterval)
		start := time.Now()
		if err := t.saveTimestamp(save, state); err != nil {
			log.Warn("save timestamp failed",
				logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
				zap.Error(err))
			t.metrics.errSaveUpdateTSEvent.Inc()
			return false, err
		}
		t.metrics.updateSaveDuration.Observe(time.Since(start).Seconds())
		log.Debug("persisted tso window to etcd (update)",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("save", save), zap.Time("next", next),
			zap.String("member-name", t.member.Name()),
		)
	}
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	// Never advance a different initialization with an old physical tick.
	if current := t.state.Load(); current != state {
		// A same-term reinitialization can reuse the old window before its
		// extension commits. Remember that durable bound, without advancing
		// the new clock or publishing the previous allocation identity.
		if current != nil && current.term == state.term && !save.IsZero() && t.tsoMux.saved.Equal(saved) {
			t.recordSavedTime(save)
		}
		return false, nil
	}
	if !save.IsZero() {
		t.recordSavedTime(save)
	}
	// If it's an IntervalUpdate, we don't need to check logical overflow, just update physical time directly.
	// Otherwise, the caller met logical overflow, so it will allocate physical time to alloc more timestamp in concurrent.
	// So we need to check logical overflow before updating physical time to avoid allocating too much physical time due to logical overflow.
	conditions := []setTSOCondition{mustInitialized()}
	if purpose != intervalUpdate {
		conditions = append(conditions, mustOverflowed())
	}
	return t.setTSOPhysical(next, conditions...), nil
}

var maxRetryCount = 10

func (t *timestampOracle) getTS(ctx context.Context, count uint32) (pdpb.Timestamp, error) {
	defer trace.StartRegion(ctx, "timestampOracle.getTS").End()
	var resp pdpb.Timestamp
	if err := tsoutil.ValidateTSOCount(uint64(count)); err != nil {
		return resp, err
	}
	for i := range maxRetryCount {
		currentPhysical, _ := t.getTSO()
		if currentPhysical.Equal(typeutil.ZeroTime) {
			// If it's leader, maybe SyncTimestamp hasn't completed yet
			if t.member.IsServing() {
				time.Sleep(200 * time.Millisecond)
				continue
			}
			t.metrics.notLeaderAnymoreEvent.Inc()
			return pdpb.Timestamp{}, errs.ErrGenerateTimestamp.FastGenByArgs("timestamp in memory isn't initialized")
		}
		// Get a new TSO result with the given count
		resp.Physical, resp.Logical = t.generateTSO(ctx, int64(count))
		if resp.GetPhysical() == 0 {
			return pdpb.Timestamp{}, errs.ErrGenerateTimestamp.FastGenByArgs("timestamp in memory has been reset")
		}
		if overflowedLogical(resp.GetLogical()) {
			failpoint.InjectCall("onLogicalOverflow", count)
			log.Warn("logical part outside of max logical interval, please check ntp time, or adjust config item `tso-update-physical-interval`",
				logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
				zap.Reflect("response", resp),
				zap.Int("retry-count", i), errs.ZapError(errs.ErrLogicOverflow))
			t.metrics.logicalOverflowEvent.Inc()
			if overflowed, err := t.updateTimestamp(overflowUpdate); err != nil {
				log.Warn("update timestamp failed",
					logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
					zap.Bool("overflowed", overflowed),
					zap.Error(err))
				time.Sleep(t.updatePhysicalInterval)
			} else if overflowed {
				time.Sleep(t.updatePhysicalInterval)
			}
			continue
		}
		// In case lease expired after the first check.
		if !t.member.IsServing() {
			return pdpb.Timestamp{}, errs.ErrGenerateTimestamp.FastGenByArgs(fmt.Sprintf("requested %s anymore", errs.NotLeaderErr))
		}
		return resp, nil
	}
	t.metrics.exceededMaxRetryEvent.Inc()
	return resp, errs.ErrGenerateTimestamp.FastGenByArgs("generate tso maximum number of retries exceeded")
}

func (t *timestampOracle) resetTimestamp() {
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	t.state.Store(nil)
	log.Info("reset the timestamp in memory", logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0))
	t.tsoMux.physical = typeutil.ZeroTime
	t.tsoMux.logical = 0
	t.tsoMux.saved = typeutil.ZeroTime
}

func overflowedLogical(logical int64) bool {
	return logical >= maxLogical
}
