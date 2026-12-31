// Copyright 2025 TiKV Project Authors.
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

	"github.com/gorilla/mux"
	"github.com/unrolled/render"
	"go.uber.org/zap"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

type evictStoppingStoreSchedulerConfig struct {
	baseDefaultSchedulerConfig

	cluster *core.BasicCluster
	evictionConfigState
	// EvictedStores stores the stopping stores that are being evicted
	EvictedStores []uint64 `json:"evicted-stores"`
	// Batch is used to generate multiple operators by one scheduling
	Batch int `json:"batch"`
}

func (conf *evictStoppingStoreSchedulerConfig) evictionFields() map[string]any {
	return map[string]any{
		"evicted-stores": conf.EvictedStores,
	}
}

func initEvictStoppingStoreSchedulerConfig() *evictStoppingStoreSchedulerConfig {
	return &evictStoppingStoreSchedulerConfig{
		baseDefaultSchedulerConfig: newBaseDefaultSchedulerConfig(),
		EvictedStores:              make([]uint64, 0),
		Batch:                      EvictLeaderBatchSize,
	}
}

func (conf *evictStoppingStoreSchedulerConfig) persistLocked(updateFn func()) error {
	oldEvictedStores := slices.Clone(conf.EvictedStores)
	updateFn()
	if err := conf.save(); err != nil {
		conf.EvictedStores = oldEvictedStores
		return err
	}
	return nil
}

func (conf *evictStoppingStoreSchedulerConfig) getStores() []uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.EvictedStores
}

func (*evictStoppingStoreSchedulerConfig) getKeyRangesByID(uint64) []keyutil.KeyRange {
	return []keyutil.KeyRange{keyutil.NewKeyRange("", "")}
}

func (conf *evictStoppingStoreSchedulerConfig) getBatch() int {
	conf.RLock()
	defer conf.RUnlock()
	return conf.Batch
}

func (conf *evictStoppingStoreSchedulerConfig) evictStore() uint64 {
	conf.RLock()
	defer conf.RUnlock()
	if len(conf.EvictedStores) == 0 {
		return 0
	}
	return conf.EvictedStores[0]
}

type evictStoppingStoreHandler struct {
	rd     *render.Render
	config *evictStoppingStoreSchedulerConfig
}

func newEvictStoppingStoreHandler(config *evictStoppingStoreSchedulerConfig) http.Handler {
	h := &evictStoppingStoreHandler{
		config: config,
		rd:     render.New(render.Options{IndentJSON: true}),
	}
	router := mux.NewRouter()
	router.HandleFunc("/config", h.updateConfig).Methods(http.MethodPost)
	router.HandleFunc("/list", h.listConfig).Methods(http.MethodGet)
	return router
}

func (handler *evictStoppingStoreHandler) updateConfig(w http.ResponseWriter, r *http.Request) {
	var input map[string]any
	if err := apiutil.ReadJSONRespondError(handler.rd, w, r.Body, &input); err != nil {
		return
	}

	batchFloat, inputBatch := input["batch"].(float64)
	if input["batch"] != nil && !inputBatch {
		handler.rd.JSON(w, http.StatusBadRequest, perrors.New("invalid argument for 'batch'").Error())
		return
	}
	if inputBatch {
		if batchFloat < 1 || batchFloat > 10 {
			handler.rd.JSON(w, http.StatusBadRequest, "batch is invalid, it should be in [1, 10]")
			return
		}
	}

	handler.config.Lock()
	defer handler.config.Unlock()

	if inputBatch {
		batch := int(batchFloat)
		if err := handler.config.patchConfig(map[string]any{"batch": batch}); err != nil {
			handler.rd.JSON(w, http.StatusInternalServerError, err.Error())
			return
		}
		handler.config.Batch = batch
	}
	log.Info("evict-stopping-store-scheduler update config",
		zap.Float64("cur-batch", batchFloat),
	)

	handler.rd.JSON(w, http.StatusOK, "Config updated.")
}

func (handler *evictStoppingStoreHandler) listConfig(w http.ResponseWriter, _ *http.Request) {
	handler.config.RLock()
	defer handler.config.RUnlock()
	source := handler.config
	if source.handlerOnly {
		stored := initEvictStoppingStoreSchedulerConfig()
		if err := source.load(stored); err == nil {
			source = stored
		}
	}
	conf := &evictStoppingStoreSchedulerConfig{
		Batch:         source.Batch,
		EvictedStores: source.EvictedStores,
	}
	handler.rd.JSON(w, http.StatusOK, conf)
}

type evictStoppingStoreScheduler struct {
	*BaseScheduler
	conf    *evictStoppingStoreSchedulerConfig
	handler http.Handler
}

// ServeHTTP implements the http.Handler interface.
func (s *evictStoppingStoreScheduler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// EncodeConfig implements the Scheduler interface.
func (s *evictStoppingStoreScheduler) EncodeConfig() ([]byte, error) {
	return EncodeConfig(s.conf)
}

// ReloadConfig implements the Scheduler interface.
func (s *evictStoppingStoreScheduler) ReloadConfig() error {
	return s.reloadConfigWithLoader(func(conf any) (bool, error) {
		return true, s.conf.load(conf)
	})
}

func (s *evictStoppingStoreScheduler) reloadWatchedConfig(data []byte, revision endpoint.SchedulerConfigRevision) error {
	return s.reloadConfigWithLoader(func(conf any) (bool, error) {
		return s.conf.loadWatched(data, revision, conf)
	})
}

func (s *evictStoppingStoreScheduler) reloadConfigWithLoader(load func(any) (bool, error)) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.closing {
		return nil
	}

	newCfg := &evictStoppingStoreSchedulerConfig{}
	applyEvictions, err := load(newCfg)
	if err != nil {
		return err
	}
	if newCfg.Batch == 0 {
		newCfg.Batch = EvictLeaderBatchSize
	}
	s.conf.Batch = newCfg.Batch
	if !applyEvictions {
		return nil
	}
	if cluster := s.conf.cluster; cluster != nil {
		newCfg.EvictedStores = reloadEvictedStores(s.conf.EvictedStores, newCfg.EvictedStores,
			func(id uint64) { releaseStoppingStore(cluster, id) },
			func(id uint64) error { return markStoppingStore(cluster, id) })
	}
	s.conf.EvictedStores = newCfg.EvictedStores
	return nil
}

// PrepareConfig implements the Scheduler interface.
func (s *evictStoppingStoreScheduler) PrepareConfig(cluster sche.SchedulerCluster) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.Batch == 0 {
		s.conf.Batch = EvictLeaderBatchSize
	}

	return restoreEvictedStores(cluster, &s.conf.EvictedStores,
		func(id uint64) error { return markStoppingStore(cluster, id) }, s.conf.save)
}

// CleanConfig implements the Scheduler interface.
func (s *evictStoppingStoreScheduler) CleanConfig(cluster sche.SchedulerCluster) {
	s.conf.Lock()
	defer s.conf.Unlock()
	if !s.conf.startCleanup() {
		return
	}
	for _, id := range s.conf.EvictedStores {
		cluster.StoppingStoreRecovered(id)
		evictedStoppingStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(id, 10))
	}
	s.conf.EvictedStores = nil
}

func (s *evictStoppingStoreScheduler) prepareEvictLeader(cluster sche.SchedulerCluster, storeID uint64) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.closing {
		return errSchedulerShuttingDown
	}
	if len(s.conf.EvictedStores) != 0 {
		return nil // ReloadConfig already set the evicted stores.
	}
	if err := cluster.StoppingStoreEvicted(storeID); err != nil {
		log.Info("failed to evict stopping store", zap.Uint64("store-id", storeID), zap.Error(err))
		return err
	}

	if err := s.conf.persistLocked(func() {
		s.conf.EvictedStores = []uint64{storeID}
	}); err != nil {
		log.Info("failed to persist evicted stopping store", zap.Uint64("store-id", storeID), zap.Error(err))
		cluster.StoppingStoreRecovered(storeID)
		return err
	}
	setEvictedStoppingStoreStatus(cluster, storeID, 1)
	return nil
}

func markStoppingStore(cluster sche.BasicCluster, id uint64) error {
	if err := cluster.StoppingStoreEvicted(id); err != nil {
		return err
	}
	setEvictedStoppingStoreStatus(cluster, id, 1)
	return nil
}

func setEvictedStoppingStoreStatus(cluster core.StoreSetInformer, storeID uint64, status float64) {
	storeIDStr := strconv.FormatUint(storeID, 10)
	if store := cluster.GetStore(storeID); store == nil || store.IsRemoved() {
		evictedStoppingStoreStatusGauge.DeleteLabelValues(storeIDStr)
		return
	}
	evictedStoppingStoreStatusGauge.WithLabelValues(storeIDStr).Set(status)
	// Burial may have cleared the metrics after we read the live snapshot.
	if store := cluster.GetStore(storeID); store == nil || store.IsRemoved() {
		evictedStoppingStoreStatusGauge.DeleteLabelValues(storeIDStr)
	}
}

func (s *evictStoppingStoreScheduler) cleanupEvictLeader(cluster sche.SchedulerCluster, storeID uint64) {
	s.conf.Lock()
	defer s.conf.Unlock()
	ids := s.conf.EvictedStores
	if len(ids) == 0 || ids[0] != storeID {
		return
	}
	if err := s.conf.persistLocked(func() {
		s.conf.EvictedStores = ids[1:]
	}); err != nil {
		log.Warn("evict-stopping-store-scheduler persist config failed", zap.Uint64("store-id", storeID), zap.Error(err))
		return
	}
	releaseStoppingStore(cluster, storeID)
}

func releaseStoppingStore(cluster sche.BasicCluster, storeID uint64) {
	cluster.StoppingStoreRecovered(storeID)
	setEvictedStoppingStoreStatus(cluster, storeID, 0)
}

func (s *evictStoppingStoreScheduler) schedulerEvictLeader(cluster sche.SchedulerCluster) []*operator.Operator {
	if s.conf.evictStore() == 0 {
		return nil
	}
	if s.OpController.OperatorCount(operator.OpLeader) >= evictLeaderScheduleLimit(cluster) {
		operator.IncOperatorLimitCounter(s.GetType(), operator.OpLeader)
		return nil
	}
	return scheduleEvictLeaderBatch(s.GetName(), cluster, s.conf, maxScheduleRetries)
}

// IsScheduleAllowed implements the Scheduler interface.
func (*evictStoppingStoreScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool {
	return true
}

// Schedule implements the Scheduler interface.
func (s *evictStoppingStoreScheduler) Schedule(cluster sche.SchedulerCluster, _ bool) ([]*operator.Operator, []plan.Plan) {
	evictStoppingStoreCounter.Inc()
	s.scheduleStoppingStore(cluster)
	return s.schedulerEvictLeader(cluster), nil
}

func (s *evictStoppingStoreScheduler) scheduleStoppingStore(cluster sche.SchedulerCluster) {
	if storeID := s.conf.evictStore(); storeID != 0 {
		store := cluster.GetStore(storeID)
		if store == nil || store.IsRemoved() {
			// Previous stopping store had been removed, remove the scheduler and check next time.
			log.Info("stopping store has been removed", zap.Uint64("store-id", storeID))
			s.cleanupEvictLeader(cluster, storeID)
			return
		}

		// Wait for a heartbeat before recovering a store restored from metadata.
		if store.HasStoreStats() && !store.IsStopping() {
			log.Info("stopping store has been recovered", zap.Uint64("store-id", store.GetID()))
			s.cleanupEvictLeader(cluster, storeID)
			return
		}
		return
	}

	var stoppingStore *core.StoreInfo

	for _, store := range cluster.GetStores() {
		if store.IsRemoved() {
			continue
		}

		if (store.IsPreparing() || store.IsServing()) && store.IsStopping() {
			// Do nothing if there is more than one stopping store.
			if stoppingStore != nil {
				return
			}
			stoppingStore = store
		}
	}

	if stoppingStore == nil {
		return
	}

	// If there is only one stopping store, evict leaders from that store.
	stoppingStoreID := stoppingStore.GetID()
	log.Info("detected stopping store, start to evict leaders", zap.Uint64("store-id", stoppingStoreID))
	err := s.prepareEvictLeader(cluster, stoppingStoreID)
	if err != nil {
		log.Info("prepare for evicting leader failed", zap.Error(err), zap.Uint64("store-id", stoppingStoreID))
	}
}

// newEvictStoppingStoreScheduler creates a scheduler that detects and evicts stopping stores.
func newEvictStoppingStoreScheduler(opController *operator.Controller, conf *evictStoppingStoreSchedulerConfig) Scheduler {
	handler := newEvictStoppingStoreHandler(conf)
	return &evictStoppingStoreScheduler{
		BaseScheduler: NewBaseScheduler(opController, types.EvictStoppingStoreScheduler, conf),
		conf:          conf,
		handler:       handler,
	}
}
