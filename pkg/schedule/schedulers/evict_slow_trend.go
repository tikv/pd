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

package schedulers

import (
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/unrolled/render"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	alterEpsilon          = 1e-9
	minReCheckDurationGap = 120 // default gap for re-check the slow node, unit: s
	// We use 1800 seconds as the default gap for recovery, which is 30 minutes.
	// This is based on the SLA level reflected by AWS EBS. And we can adjust it later if needed.
	defaultRecoverySec = 1800 // default gap for recovery, unit: s.
)

type slowCandidate struct {
	storeID   uint64
	captureTS time.Time
	recoverTS time.Time
}

type evictSlowTrendSchedulerParam struct {
	// Duration gap for recovering the candidate, unit: s.
	RecoverySec uint64 `json:"recovery-duration"`
	// Only evict one store for now
	EvictedStores []uint64 `json:"evict-by-trend-stores"`
}

type evictSlowTrendSchedulerConfig struct {
	syncutil.RWMutex
	schedulerConfig
	evictSlowTrendSchedulerParam

	cluster *core.BasicCluster
	evictionConfigState
	// Candidate for eviction in current tick.
	evictCandidate slowCandidate
	// Last chosen candidate for eviction.
	lastEvictCandidate slowCandidate
}

func (conf *evictSlowTrendSchedulerConfig) evictionFields() map[string]any {
	return map[string]any{
		"evict-by-trend-stores": conf.EvictedStores,
	}
}

func initEvictSlowTrendSchedulerConfig() *evictSlowTrendSchedulerConfig {
	return &evictSlowTrendSchedulerConfig{
		schedulerConfig:    &baseSchedulerConfig{},
		evictCandidate:     slowCandidate{},
		lastEvictCandidate: slowCandidate{},
		evictSlowTrendSchedulerParam: evictSlowTrendSchedulerParam{
			RecoverySec:   defaultRecoverySec,
			EvictedStores: make([]uint64, 0),
		},
	}
}

func (conf *evictSlowTrendSchedulerConfig) clone() *evictSlowTrendSchedulerParam {
	conf.RLock()
	defer conf.RUnlock()
	if conf.handlerOnly {
		stored := evictSlowTrendSchedulerParam{RecoverySec: defaultRecoverySec, EvictedStores: []uint64{}}
		if err := conf.load(&stored); err == nil {
			return &stored
		}
	}
	return &evictSlowTrendSchedulerParam{
		RecoverySec: conf.RecoverySec,
	}
}

func (conf *evictSlowTrendSchedulerConfig) getStores() []uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.EvictedStores
}

func (conf *evictSlowTrendSchedulerConfig) getKeyRangesByID(id uint64) []keyutil.KeyRange {
	if conf.evictedStore() != id {
		return nil
	}
	return []keyutil.KeyRange{keyutil.NewKeyRange("", "")}
}

func (*evictSlowTrendSchedulerConfig) getBatch() int {
	return EvictLeaderBatchSize
}

func (conf *evictSlowTrendSchedulerConfig) hasEvictedStores() bool {
	conf.RLock()
	defer conf.RUnlock()
	return len(conf.EvictedStores) > 0
}

func (conf *evictSlowTrendSchedulerConfig) evictedStore() uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.evictedStoreLocked()
}

func (conf *evictSlowTrendSchedulerConfig) evictedStoreLocked() uint64 {
	if len(conf.EvictedStores) == 0 {
		return 0
	}
	// If a candidate passes all checks and proved to be slow, it will be
	// recorded in `conf.EvictStores`, and `conf.lastEvictCandidate` will record
	// the captured timestamp of this store.
	return conf.EvictedStores[0]
}

func (conf *evictSlowTrendSchedulerConfig) candidate() uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.evictCandidate.storeID
}

func (conf *evictSlowTrendSchedulerConfig) captureTS() time.Time {
	conf.RLock()
	defer conf.RUnlock()
	return conf.evictCandidate.captureTS
}

func (conf *evictSlowTrendSchedulerConfig) candidateCapturedSecs() uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return DurationSinceAsSecs(conf.evictCandidate.captureTS)
}

func (conf *evictSlowTrendSchedulerConfig) lastCapturedCandidate() slowCandidate {
	conf.RLock()
	defer conf.RUnlock()
	return conf.lastEvictCandidate
}

func (conf *evictSlowTrendSchedulerConfig) resetRecoveryTimerLocked(storeID uint64, now time.Time) {
	conf.lastEvictCandidate = slowCandidate{storeID: storeID, captureTS: now, recoverTS: now}
}

// readyForRecovery checks whether the last captured candidate is ready for recovery.
func (conf *evictSlowTrendSchedulerConfig) readyForRecovery() bool {
	conf.RLock()
	defer conf.RUnlock()
	recoverySec := conf.RecoverySec
	failpoint.Inject("transientRecoveryGap", func() {
		recoverySec = 0
	})
	return DurationSinceAsSecs(conf.lastEvictCandidate.captureTS) >= recoverySec
}

func (conf *evictSlowTrendSchedulerConfig) captureCandidate(id uint64) {
	conf.Lock()
	defer conf.Unlock()
	conf.evictCandidate = slowCandidate{
		storeID:   id,
		captureTS: time.Now(),
		recoverTS: time.Now(),
	}
	if conf.lastEvictCandidate == (slowCandidate{}) {
		conf.lastEvictCandidate = conf.evictCandidate
	}
}

func (conf *evictSlowTrendSchedulerConfig) popCandidate(updLast bool) uint64 {
	conf.Lock()
	defer conf.Unlock()
	return conf.popCandidateLocked(updLast)
}

func (conf *evictSlowTrendSchedulerConfig) popCandidateLocked(updLast bool) uint64 {
	id := conf.evictCandidate.storeID
	if updLast {
		conf.lastEvictCandidate = conf.evictCandidate
	}
	conf.evictCandidate = slowCandidate{}
	return id
}

func (conf *evictSlowTrendSchedulerConfig) markCandidateRecoveredLocked() {
	if conf.lastEvictCandidate != (slowCandidate{}) {
		conf.lastEvictCandidate.recoverTS = time.Now()
	}
}

func (conf *evictSlowTrendSchedulerConfig) persistEvictedStoresLocked(ids []uint64) error {
	old := slices.Clone(conf.EvictedStores)
	conf.EvictedStores = ids
	if err := conf.save(); err != nil {
		conf.EvictedStores = old
		return err
	}
	return nil
}

type evictSlowTrendHandler struct {
	rd     *render.Render
	config *evictSlowTrendSchedulerConfig
}

func newEvictSlowTrendHandler(config *evictSlowTrendSchedulerConfig) http.Handler {
	h := &evictSlowTrendHandler{
		config: config,
		rd:     render.New(render.Options{IndentJSON: true}),
	}
	router := mux.NewRouter()
	router.HandleFunc("/config", h.updateConfig).Methods(http.MethodPost)
	router.HandleFunc("/list", h.listConfig).Methods(http.MethodGet)
	return router
}

func (handler *evictSlowTrendHandler) updateConfig(w http.ResponseWriter, r *http.Request) {
	var input map[string]any
	if err := apiutil.ReadJSONRespondError(handler.rd, w, r.Body, &input); err != nil {
		return
	}
	recoveryDurationGapFloat, ok := input["recovery-duration"].(float64)
	if !ok {
		handler.rd.JSON(w, http.StatusBadRequest, errors.New("invalid argument for 'recovery-duration'").Error())
		return
	}
	handler.config.Lock()
	defer handler.config.Unlock()
	prevRecoverySec := handler.config.RecoverySec
	recoverySec := uint64(recoveryDurationGapFloat)
	if err := handler.config.patchConfig(map[string]any{"recovery-duration": recoverySec}); err != nil {
		handler.rd.JSON(w, http.StatusInternalServerError, err.Error())
		return
	}
	handler.config.RecoverySec = recoverySec
	log.Info("evict-slow-trend-scheduler update 'recovery-duration' - unit: s", zap.Uint64("prev", prevRecoverySec), zap.Uint64("cur", recoverySec))
	handler.rd.JSON(w, http.StatusOK, "Config updated.")
}

func (handler *evictSlowTrendHandler) listConfig(w http.ResponseWriter, _ *http.Request) {
	conf := handler.config.clone()
	handler.rd.JSON(w, http.StatusOK, conf)
}

type evictSlowTrendScheduler struct {
	*BaseScheduler
	conf    *evictSlowTrendSchedulerConfig
	handler http.Handler
}

// GetNextInterval implements the Scheduler interface.
func (s *evictSlowTrendScheduler) GetNextInterval(interval time.Duration) time.Duration {
	// Keep checking for candidates frequently, but back off if an active eviction produced no operators.
	if !s.conf.hasEvictedStores() {
		interval = s.GetMinInterval()
	}
	return s.BaseScheduler.GetNextInterval(interval)
}

// ServeHTTP implements the http.Handler interface.
func (s *evictSlowTrendScheduler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// EncodeConfig implements the Scheduler interface.
func (s *evictSlowTrendScheduler) EncodeConfig() ([]byte, error) {
	return EncodeConfig(s.conf)
}

// ReloadConfig implements the Scheduler interface.
func (s *evictSlowTrendScheduler) ReloadConfig() error {
	return s.reloadConfigWithLoader(func(conf any) (bool, error) {
		return true, s.conf.load(conf)
	})
}

func (s *evictSlowTrendScheduler) reloadWatchedConfig(data []byte, revision endpoint.SchedulerConfigRevision) error {
	return s.reloadConfigWithLoader(func(conf any) (bool, error) {
		return s.conf.loadWatched(data, revision, conf)
	})
}

func (s *evictSlowTrendScheduler) reloadConfigWithLoader(load func(any) (bool, error)) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.closing {
		return nil
	}
	newCfg := initEvictSlowTrendSchedulerConfig()
	applyEvictions, err := load(newCfg)
	if err != nil {
		return err
	}

	s.conf.RecoverySec = newCfg.RecoverySec
	if !applyEvictions {
		return nil
	}
	prevEvicted := s.conf.evictedStoreLocked()
	if cluster := s.conf.cluster; cluster != nil {
		newCfg.EvictedStores = reloadEvictedStores(s.conf.EvictedStores, newCfg.EvictedStores,
			func(id uint64) { releaseSlowTrendStore(cluster, id) }, cluster.SlowTrendEvicted)
		if len(newCfg.EvictedStores) > 0 {
			setSlowTrendEvictionStatus(cluster, newCfg.EvictedStores[0], 1)
		}
	}
	s.conf.EvictedStores = newCfg.EvictedStores
	if nextEvicted := s.conf.evictedStoreLocked(); nextEvicted != prevEvicted {
		if nextEvicted != 0 {
			s.conf.resetRecoveryTimerLocked(nextEvicted, time.Now())
		} else {
			s.conf.lastEvictCandidate = slowCandidate{}
		}
	}
	return nil
}

// PrepareConfig implements the Scheduler interface.
func (s *evictSlowTrendScheduler) PrepareConfig(cluster sche.SchedulerCluster) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	s.conf.cluster = cluster.GetBasicCluster()
	if err := restoreEvictedStores(cluster, &s.conf.EvictedStores, cluster.SlowTrendEvicted, s.conf.save); err != nil {
		return err
	}
	ids := s.conf.EvictedStores
	if len(ids) > 0 {
		setSlowTrendEvictionStatus(cluster, ids[0], 1)
		s.conf.resetRecoveryTimerLocked(ids[0], time.Now())
	}
	return nil
}

// CleanConfig implements the Scheduler interface.
func (s *evictSlowTrendScheduler) CleanConfig(cluster sche.SchedulerCluster) {
	s.conf.Lock()
	defer s.conf.Unlock()
	if !s.conf.startCleanup() {
		return
	}
	for _, id := range s.conf.EvictedStores {
		cluster.SlowTrendRecovered(id)
		storeSlowTrendEvictedStatusGauge.DeletePartialMatch(prometheus.Labels{"store": strconv.FormatUint(id, 10)})
	}
	s.conf.EvictedStores = nil
	s.conf.lastEvictCandidate = slowCandidate{}
}

func (s *evictSlowTrendScheduler) prepareEvictLeader(cluster sche.SchedulerCluster, storeID uint64) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.closing {
		return errSchedulerShuttingDown
	}
	if len(s.conf.EvictedStores) != 0 {
		return nil // ReloadConfig already set the evicted stores.
	}
	s.conf.popCandidateLocked(true)
	if err := cluster.SlowTrendEvicted(storeID); err != nil {
		return err
	}
	if err := s.conf.persistEvictedStoresLocked([]uint64{storeID}); err != nil {
		log.Info("evict-slow-trend-scheduler persist config failed", zap.Uint64("store-id", storeID))
		cluster.SlowTrendRecovered(storeID)
		return err
	}
	return nil
}

func (s *evictSlowTrendScheduler) cleanupEvictLeader(cluster sche.SchedulerCluster, storeID uint64) {
	s.conf.Lock()
	defer s.conf.Unlock()
	ids := s.conf.EvictedStores
	if len(ids) == 0 || ids[0] != storeID {
		return
	}
	next := ids[1:]
	if err := s.conf.persistEvictedStoresLocked(next); err != nil {
		log.Info("evict-slow-trend-scheduler persist config failed", zap.Uint64("store-id", storeID), zap.Error(err))
		return
	}
	if len(next) > 0 {
		setSlowTrendEvictionStatus(cluster, next[0], 1)
		s.conf.resetRecoveryTimerLocked(next[0], time.Now())
	} else {
		s.conf.markCandidateRecoveredLocked()
	}
	releaseSlowTrendStore(cluster, storeID)
}

func releaseSlowTrendStore(cluster sche.BasicCluster, storeID uint64) {
	cluster.SlowTrendRecovered(storeID)
	storeIDStr := strconv.FormatUint(storeID, 10)
	// The store's address may have changed since we reported its eviction.
	storeSlowTrendEvictedStatusGauge.DeletePartialMatch(prometheus.Labels{"store": storeIDStr})
	setSlowTrendEvictionStatus(cluster, storeID, 0)
}

func (s *evictSlowTrendScheduler) scheduleEvictLeader(cluster sche.SchedulerCluster) []*operator.Operator {
	s.conf.RLock()
	evicted := setSlowTrendEvictionStatus(cluster, s.conf.evictedStoreLocked(), 1)
	s.conf.RUnlock()
	if !evicted {
		return nil
	}
	if s.OpController.OperatorCount(operator.OpLeader) >= evictLeaderScheduleLimit(cluster) {
		operator.IncOperatorLimitCounter(s.GetType(), operator.OpLeader)
		return nil
	}
	return scheduleEvictLeaderBatch(s.GetName(), cluster, s.conf, maxScheduleRetries)
}

func setSlowTrendEvictionStatus(cluster core.StoreSetInformer, storeID uint64, status float64) bool {
	store := cluster.GetStore(storeID)
	if store == nil || store.IsRemoved() {
		return false
	}
	address, storeIDStr := store.GetAddress(), strconv.FormatUint(storeID, 10)
	storeSlowTrendEvictedStatusGauge.WithLabelValues(address, storeIDStr).Set(status)
	// Burial may have cleared the metrics after we read the live snapshot.
	if current := cluster.GetStore(storeID); current == nil || current.IsRemoved() {
		storeSlowTrendEvictedStatusGauge.DeleteLabelValues(address, storeIDStr)
		return false
	}
	return true
}

// IsScheduleAllowed implements the Scheduler interface.
func (*evictSlowTrendScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool {
	return true
}

// Schedule implements the Scheduler interface.
func (s *evictSlowTrendScheduler) Schedule(cluster sche.SchedulerCluster, _ bool) ([]*operator.Operator, []plan.Plan) {
	schedulerCounter.WithLabelValues(s.GetName(), "schedule").Inc()

	var ops []*operator.Operator

	if evictedStoreID := s.conf.evictedStore(); evictedStoreID != 0 {
		store := cluster.GetStore(evictedStoreID)
		if store == nil || store.IsRemoved() {
			// Previous slow store had been removed, remove the scheduler and check
			// slow node next time.
			log.Info("store evicted by slow trend has been removed", zap.Uint64("store-id", evictedStoreID))
			storeSlowTrendActionStatusGauge.WithLabelValues("evict", "stop_removed").Inc()
		} else if checkStoreCanRecover(cluster, store) && s.conf.readyForRecovery() {
			log.Info("store evicted by slow trend has been recovered", zap.Uint64("store-id", store.GetID()))
			storeSlowTrendActionStatusGauge.WithLabelValues("evict", "stop_recovered").Inc()
		} else {
			storeSlowTrendActionStatusGauge.WithLabelValues("evict", "continue").Inc()
			return s.scheduleEvictLeader(cluster), nil
		}
		s.cleanupEvictLeader(cluster, evictedStoreID)
		return ops, nil
	}

	candFreshCaptured := false
	if s.conf.candidate() == 0 {
		candidate := chooseEvictCandidate(cluster, s.conf.lastCapturedCandidate())
		if candidate != nil {
			storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "captured").Inc()
			s.conf.captureCandidate(candidate.GetID())
			candFreshCaptured = true
		}
	} else {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "continue").Inc()
	}

	slowStoreID := s.conf.candidate()
	if slowStoreID == 0 {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "none").Inc()
		return ops, nil
	}

	slowStore := cluster.GetStore(slowStoreID)
	if slowStore == nil || slowStore.IsRemoved() {
		s.conf.popCandidate(false)
		log.Info("slow store candidate by trend has been removed", zap.Uint64("store-id", slowStoreID))
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "canceled_removed").Inc()
		return ops, nil
	}
	if !candFreshCaptured && checkStoreFasterThanOthers(cluster, slowStore) {
		s.conf.popCandidate(false)
		log.Info("slow store candidate by trend has been cancel", zap.Uint64("store-id", slowStoreID))
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "canceled_too_faster").Inc()
		return ops, nil
	}
	if slowStoreRecordTS := s.conf.captureTS(); !checkStoresAreUpdated(cluster, slowStoreID, slowStoreRecordTS) {
		log.Info("slow store candidate waiting for other stores to update heartbeats", zap.Uint64("store-id", slowStoreID))
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "wait").Inc()
		return ops, nil
	}

	candCapturedSecs := s.conf.candidateCapturedSecs()
	log.Info("detected slow store by trend, start to evict leaders",
		zap.Uint64("store-id", slowStoreID),
		zap.Uint64("candidate-captured-secs", candCapturedSecs))
	storeSlowTrendMiscGauge.WithLabelValues("candidate", "captured_secs").Set(float64(candCapturedSecs))
	if err := s.prepareEvictLeader(cluster, slowStoreID); err != nil {
		log.Info("prepare for evicting leader by slow trend failed", zap.Error(err), zap.Uint64("store-id", slowStoreID))
		storeSlowTrendActionStatusGauge.WithLabelValues("evict", "prepare_err").Inc()
		return ops, nil
	}
	storeSlowTrendActionStatusGauge.WithLabelValues("evict", "start").Inc()
	return s.scheduleEvictLeader(cluster), nil
}

func newEvictSlowTrendScheduler(opController *operator.Controller, conf *evictSlowTrendSchedulerConfig) Scheduler {
	handler := newEvictSlowTrendHandler(conf)
	sche := &evictSlowTrendScheduler{
		BaseScheduler: NewBaseScheduler(opController, types.EvictSlowTrendScheduler, conf),
		conf:          conf,
		handler:       handler,
	}
	return sche
}

func chooseEvictCandidate(cluster sche.SchedulerCluster, lastEvictCandidate slowCandidate) (slowStore *core.StoreInfo) {
	isRaftKV2 := cluster.GetStoreConfig().IsRaftKV2()
	failpoint.Inject("mockRaftKV2", func() {
		isRaftKV2 = true
	})
	stores := cluster.GetStores()
	if len(stores) < 3 {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "none_too_few").Inc()
		return
	}

	var candidates []*core.StoreInfo
	var affectedStoreCount int
	for _, store := range stores {
		if store.IsRemoved() {
			continue
		}
		if !store.IsPreparing() && !store.IsServing() {
			continue
		}
		if slowTrend := store.GetSlowTrend(); slowTrend != nil {
			if slowTrend.ResultRate < -alterEpsilon {
				affectedStoreCount += 1
			}
			// For the cases of disk io jitters.
			// Normally, if there exists jitters on disk io or network io, the slow store must have a descending
			// trend on QPS and ascending trend on duration. So, the slowTrend must match the following pattern.
			if slowTrend.CauseRate > alterEpsilon && slowTrend.ResultRate < -alterEpsilon {
				candidates = append(candidates, store)
				storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "add").Inc()
				log.Info("evict-slow-trend-scheduler pre-captured candidate",
					zap.Uint64("store-id", store.GetID()),
					zap.Float64("cause-rate", slowTrend.CauseRate),
					zap.Float64("result-rate", slowTrend.ResultRate),
					zap.Float64("cause-value", slowTrend.CauseValue),
					zap.Float64("result-value", slowTrend.ResultValue))
			} else if isRaftKV2 && slowTrend.CauseRate > alterEpsilon {
				// Meanwhile, if the store was previously experiencing slowness in the `Duration` dimension, it should
				// re-check whether this node is still encountering network I/O-related jitters. And If this node matches
				// the last identified candidate, it indicates that the node is still being affected by delays in network I/O,
				// and consequently, it should be re-designated as slow once more.
				// Prerequisite: `raft-kv2` engine has the ability to percept the slow trend on network io jitters.
				// TODO: maybe make it compatible to `raft-kv` later.
				if lastEvictCandidate.storeID == store.GetID() && DurationSinceAsSecs(lastEvictCandidate.recoverTS) <= minReCheckDurationGap {
					candidates = append(candidates, store)
					storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "add").Inc()
					log.Info("evict-slow-trend-scheduler pre-captured candidate in raft-kv2 cluster",
						zap.Uint64("store-id", store.GetID()),
						zap.Float64("cause-rate", slowTrend.CauseRate),
						zap.Float64("result-rate", slowTrend.ResultRate),
						zap.Float64("cause-value", slowTrend.CauseValue),
						zap.Float64("result-value", slowTrend.ResultValue))
				}
			}
		}
	}
	if len(candidates) == 0 {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "none_no_fit").Inc()
		return
	}
	// TODO: Calculate to judge if one store is way slower than the others
	if len(candidates) > 1 {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "none_too_many").Inc()
		return
	}

	store := candidates[0]

	affectedStoreThreshold := int(float64(len(stores)) * cluster.GetSchedulerConfig().GetSlowStoreEvictingAffectedStoreRatioThreshold())
	if affectedStoreCount < affectedStoreThreshold {
		log.Info("evict-slow-trend-scheduler failed to confirm candidate: it only affect a few stores", zap.Uint64("store-id", store.GetID()))
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "none_affect_a_few").Inc()
		return
	}

	if !checkStoreSlowerThanOthers(cluster, store) {
		log.Info("evict-slow-trend-scheduler failed to confirm candidate: it's not slower than others", zap.Uint64("store-id", store.GetID()))
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "none_not_slower").Inc()
		return
	}

	storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "add").Inc()
	log.Info("evict-slow-trend-scheduler captured candidate", zap.Uint64("store-id", store.GetID()))
	return store
}

func checkStoresAreUpdated(cluster sche.SchedulerCluster, slowStoreID uint64, slowStoreRecordTS time.Time) bool {
	stores := cluster.GetStores()
	if len(stores) <= 1 {
		return false
	}
	expected := (len(stores) + 1) / 2
	updatedStores := 0
	for _, store := range stores {
		if store.IsRemoved() {
			updatedStores += 1
			continue
		}
		if !store.IsPreparing() && !store.IsServing() {
			updatedStores += 1
			continue
		}
		if store.GetID() == slowStoreID {
			updatedStores += 1
			continue
		}
		if slowStoreRecordTS.Compare(store.GetLastHeartbeatTS()) <= 0 {
			updatedStores += 1
		}
	}
	storeSlowTrendMiscGauge.WithLabelValues("store", "check_updated_count").Set(float64(updatedStores))
	storeSlowTrendMiscGauge.WithLabelValues("store", "check_updated_expected").Set(float64(expected))
	return updatedStores >= expected
}

func checkStoreSlowerThanOthers(cluster sche.SchedulerCluster, target *core.StoreInfo) bool {
	stores := cluster.GetStores()
	expected := (len(stores)*2 + 1) / 3
	targetSlowTrend := target.GetSlowTrend()
	if targetSlowTrend == nil {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "check_slower_no_data").Inc()
		return false
	}
	slowerThanStoresNum := 0
	for _, store := range stores {
		if store.IsRemoved() {
			continue
		}
		if !store.IsPreparing() && !store.IsServing() {
			continue
		}
		if store.GetID() == target.GetID() {
			continue
		}
		slowTrend := store.GetSlowTrend()
		// Use `SlowTrend.ResultValue` at first, but not good, `CauseValue` is better
		// Greater `CauseValue` means slower
		if slowTrend != nil && (targetSlowTrend.CauseValue-slowTrend.CauseValue) > alterEpsilon && slowTrend.CauseValue > alterEpsilon {
			slowerThanStoresNum += 1
		}
	}
	storeSlowTrendMiscGauge.WithLabelValues("store", "check_slower_count").Set(float64(slowerThanStoresNum))
	storeSlowTrendMiscGauge.WithLabelValues("store", "check_slower_expected").Set(float64(expected))
	return slowerThanStoresNum >= expected
}

func checkStoreCanRecover(cluster sche.SchedulerCluster, target *core.StoreInfo) bool {
	/*
		//
		// This might not be necessary,
		//   and it also have tiny chances to cause `stuck in evicted`
		//   status when this store restarted,
		//   the `become fast` might be ignore on tikv side
		//   because of the detecting windows are not fully filled yet.
		// Hence, we disabled this event capturing by now but keep the code here for further checking.
		//

		// Wait for the evicted store's `become fast` event
		slowTrend := target.GetSlowTrend()
		if slowTrend == nil || slowTrend.CauseRate >= 0 && slowTrend.ResultRate <= 0 {
			storeSlowTrendActionStatusGauge.WithLabelValues("recover.reject:no-event").Inc()
			return false
		} else {
			storeSlowTrendActionStatusGauge.WithLabelValues("recover.judging:got-event").Inc()
		}
	*/
	return checkStoreFasterThanOthers(cluster, target)
}

func checkStoreFasterThanOthers(cluster sche.SchedulerCluster, target *core.StoreInfo) bool {
	stores := cluster.GetStores()
	expected := (len(stores) + 1) / 2
	targetSlowTrend := target.GetSlowTrend()
	if targetSlowTrend == nil {
		storeSlowTrendActionStatusGauge.WithLabelValues("candidate", "check_faster_no_data").Inc()
		return false
	}
	fasterThanStores := 0
	for _, store := range stores {
		if store.IsRemoved() {
			continue
		}
		if !store.IsPreparing() && !store.IsServing() {
			continue
		}
		if store.GetID() == target.GetID() {
			continue
		}
		slowTrend := store.GetSlowTrend()
		// Greater `CauseValue` means slower
		if slowTrend != nil && targetSlowTrend.CauseValue <= slowTrend.CauseValue*1.1 &&
			slowTrend.CauseValue > alterEpsilon && targetSlowTrend.CauseValue > alterEpsilon {
			fasterThanStores += 1
		}
	}
	storeSlowTrendMiscGauge.WithLabelValues("store", "check_faster_count").Set(float64(fasterThanStores))
	storeSlowTrendMiscGauge.WithLabelValues("store", "check_faster_expected").Set(float64(expected))
	return fasterThanStores >= expected
}

// DurationSinceAsSecs returns the duration gap since the given startTS, unit: s.
func DurationSinceAsSecs(startTS time.Time) uint64 {
	return uint64(time.Since(startTS).Seconds())
}
