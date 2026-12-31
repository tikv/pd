// Copyright 2017 TiKV Project Authors.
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
	"maps"
	"net/http"
	"strconv"

	"github.com/gorilla/mux"
	"github.com/unrolled/render"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

type grantLeaderSchedulerConfig struct {
	syncutil.RWMutex
	schedulerConfig

	StoreIDWithRanges map[uint64][]keyutil.KeyRange `json:"store-id-ranges"`
	cluster           *core.BasicCluster
	removeSchedulerCb func(name string) error
	evictionConfigState
}

func (conf *grantLeaderSchedulerConfig) applyStore(id uint64, ranges []keyutil.KeyRange) error {
	conf.Lock()
	defer conf.Unlock()
	if conf.closing {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}

	previousRanges, exists := conf.StoreIDWithRanges[id]
	if !exists {
		if err := conf.cluster.PauseLeaderTransfer(id, constant.Out); err != nil {
			return err
		}
	}

	if ranges == nil {
		ranges = previousRanges
		if !exists {
			ranges = []keyutil.KeyRange{keyutil.NewKeyRange("", "")}
		}
	}
	conf.StoreIDWithRanges[id] = ranges
	if err := conf.save(); err != nil {
		if exists {
			conf.StoreIDWithRanges[id] = previousRanges
		} else {
			delete(conf.StoreIDWithRanges, id)
			conf.cluster.ResumeLeaderTransfer(id, constant.Out)
		}
		return err
	}
	return nil
}

func (conf *grantLeaderSchedulerConfig) clone() *grantLeaderSchedulerConfig {
	conf.RLock()
	defer conf.RUnlock()
	newStoreIDWithRanges := make(map[uint64][]keyutil.KeyRange)
	maps.Copy(newStoreIDWithRanges, conf.StoreIDWithRanges)
	return &grantLeaderSchedulerConfig{
		StoreIDWithRanges: newStoreIDWithRanges,
	}
}

func (conf *grantLeaderSchedulerConfig) removeStore(id uint64) ([]keyutil.KeyRange, bool, error) {
	conf.Lock()
	defer conf.Unlock()
	if conf.closing {
		return nil, false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	ranges, exists := conf.StoreIDWithRanges[id]
	if !exists {
		return nil, false, errs.ErrScheduleConfigNotExist.FastGenByArgs()
	}
	delete(conf.StoreIDWithRanges, id)
	if err := conf.save(); err != nil {
		conf.StoreIDWithRanges[id] = ranges
		return nil, false, err
	}
	conf.cluster.ResumeLeaderTransfer(id, constant.Out)
	return ranges, len(conf.StoreIDWithRanges) == 0, nil
}

func (conf *grantLeaderSchedulerConfig) resetStore(id uint64, keyRange []keyutil.KeyRange) {
	conf.Lock()
	defer conf.Unlock()
	if _, exists := conf.StoreIDWithRanges[id]; conf.closing || exists {
		return
	}
	if err := conf.cluster.PauseLeaderTransfer(id, constant.Out); err != nil {
		log.Error("pause leader transfer failed", zap.Uint64("store-id", id), errs.ZapError(err))
		return
	}
	conf.StoreIDWithRanges[id] = keyRange
}

func (conf *grantLeaderSchedulerConfig) getStoreIDWithRanges() map[uint64][]keyutil.KeyRange {
	conf.RLock()
	defer conf.RUnlock()
	storeIDWithRanges := make(map[uint64][]keyutil.KeyRange)
	maps.Copy(storeIDWithRanges, conf.StoreIDWithRanges)
	return storeIDWithRanges
}

// grantLeaderScheduler transfers all leaders to peers in the store.
type grantLeaderScheduler struct {
	*BaseScheduler
	conf    *grantLeaderSchedulerConfig
	handler http.Handler
}

// newGrantLeaderScheduler creates an admin scheduler that transfers all leaders
// to a store.
func newGrantLeaderScheduler(opController *operator.Controller, conf *grantLeaderSchedulerConfig) Scheduler {
	base := NewBaseScheduler(opController, types.GrantLeaderScheduler, conf)
	handler := newGrantLeaderHandler(conf)
	return &grantLeaderScheduler{
		BaseScheduler: base,
		conf:          conf,
		handler:       handler,
	}
}

// ServeHTTP implements the http.Handler interface.
func (s *grantLeaderScheduler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// EncodeConfig implements the Scheduler interface.
func (s *grantLeaderScheduler) EncodeConfig() ([]byte, error) {
	s.conf.RLock()
	defer s.conf.RUnlock()
	return EncodeConfig(s.conf)
}

// ReloadConfig implements the Scheduler interface.
func (s *grantLeaderScheduler) ReloadConfig() error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.closing {
		return nil
	}
	newCfg := &grantLeaderSchedulerConfig{}
	if err := s.conf.load(newCfg); err != nil {
		return err
	}
	pauseAndResumeLeaderTransfer(s.conf.cluster, constant.Out, s.conf.StoreIDWithRanges, newCfg.StoreIDWithRanges)
	s.conf.StoreIDWithRanges = newCfg.StoreIDWithRanges
	return nil
}

// PrepareConfig implements the Scheduler interface.
func (s *grantLeaderScheduler) PrepareConfig(cluster sche.SchedulerCluster) error {
	s.conf.Lock()
	defer s.conf.Unlock()
	if s.conf.closing {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	var res error
	for id := range s.conf.StoreIDWithRanges {
		if err := cluster.PauseLeaderTransfer(id, constant.Out); err != nil {
			res = err
		}
	}
	return res
}

// CleanConfig implements the Scheduler interface.
func (s *grantLeaderScheduler) CleanConfig(cluster sche.SchedulerCluster) {
	s.conf.Lock()
	defer s.conf.Unlock()
	if !s.conf.startCleanup() {
		return
	}
	for id := range s.conf.StoreIDWithRanges {
		cluster.ResumeLeaderTransfer(id, constant.Out)
	}
}

// IsScheduleAllowed implements the Scheduler interface.
func (s *grantLeaderScheduler) IsScheduleAllowed(cluster sche.SchedulerCluster) bool {
	allowed := s.OpController.OperatorCount(operator.OpLeader) < cluster.GetSchedulerConfig().GetLeaderScheduleLimit()
	if !allowed {
		operator.IncOperatorLimitCounter(s.GetType(), operator.OpLeader)
	}
	return allowed
}

// Schedule implements the Scheduler interface.
func (s *grantLeaderScheduler) Schedule(cluster sche.SchedulerCluster, _ bool) ([]*operator.Operator, []plan.Plan) {
	grantLeaderCounter.Inc()
	storeIDWithRanges := s.conf.getStoreIDWithRanges()
	ops := make([]*operator.Operator, 0, len(storeIDWithRanges))
	pendingFilter := filter.NewRegionPendingFilter()
	downFilter := filter.NewRegionDownFilter()
	for id, ranges := range storeIDWithRanges {
		region := filter.SelectOneRegion(cluster.RandFollowerRegions(id, ranges), nil, pendingFilter, downFilter)
		if region == nil {
			grantLeaderNoFollowerCounter.Inc()
			continue
		}

		op, err := operator.CreateForceTransferLeaderOperator(s.GetName(), cluster, region, id, operator.OpLeader)
		if err != nil {
			log.Debug("fail to create grant leader operator", errs.ZapError(err))
			continue
		}
		op.Counters = append(op.Counters, grantLeaderNewOperatorCounter)
		op.SetPriorityLevel(constant.High)
		ops = append(ops, op)
	}

	return ops, nil
}

type grantLeaderHandler struct {
	rd     *render.Render
	config *grantLeaderSchedulerConfig
}

func (handler *grantLeaderHandler) updateConfig(w http.ResponseWriter, r *http.Request) {
	var input map[string]any
	if err := apiutil.ReadJSONRespondError(handler.rd, w, r.Body, &input); err != nil {
		return
	}
	idFloat, ok := input["store_id"].(float64)
	if !ok {
		handler.rd.JSON(w, http.StatusBadRequest, errs.ErrSchedulerConfig.FastGenByArgs("id").Error())
		return
	}

	var ranges []keyutil.KeyRange
	if rawRanges, hasRanges := input["ranges"]; hasRanges && rawRanges != nil {
		rangeArgs, ok := decodeStringSlice(rawRanges)
		if !ok {
			handler.rd.JSON(w, http.StatusBadRequest, "expected an array of strings for 'ranges'")
			return
		}
		if len(rangeArgs)%2 != 0 {
			handler.rd.JSON(w, http.StatusBadRequest, "expected start and end key pairs for 'ranges'")
			return
		}
		if len(rangeArgs) > 0 {
			var err error
			ranges, err = getKeyRanges(rangeArgs)
			if err != nil {
				handler.rd.JSON(w, http.StatusBadRequest, err.Error())
				return
			}
		}
	}

	if err := handler.config.applyStore(uint64(idFloat), ranges); err != nil {
		status := http.StatusInternalServerError
		if errors.ErrorEqual(err, errs.ErrSchedulerNotFound.FastGenByArgs()) {
			status = http.StatusNotFound
		}
		handler.rd.JSON(w, status, err.Error())
		return
	}
	handler.rd.JSON(w, http.StatusOK, "The scheduler has been applied to the store.")
}

func (handler *grantLeaderHandler) listConfig(w http.ResponseWriter, _ *http.Request) {
	conf := handler.config.clone()
	handler.rd.JSON(w, http.StatusOK, conf)
}

func (handler *grantLeaderHandler) deleteConfig(w http.ResponseWriter, r *http.Request) {
	idStr := mux.Vars(r)["store_id"]
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		handler.rd.JSON(w, http.StatusBadRequest, err.Error())
		return
	}

	keyRanges, last, err := handler.config.removeStore(id)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.ErrorEqual(err, errs.ErrSchedulerNotFound.FastGenByArgs()) || errors.ErrorEqual(err, errs.ErrScheduleConfigNotExist.FastGenByArgs()) {
			status = http.StatusNotFound
		}
		handler.rd.JSON(w, status, err.Error())
		return
	}

	var resp any
	if last {
		if err := handler.config.removeSchedulerCb(types.GrantLeaderScheduler.String()); err != nil {
			if errors.ErrorEqual(err, errs.ErrSchedulerNotFound.FastGenByArgs()) {
				handler.rd.JSON(w, http.StatusNotFound, err.Error())
			} else {
				handler.config.resetStore(id, keyRanges)
				handler.rd.JSON(w, http.StatusInternalServerError, err.Error())
			}
			return
		}
		resp = lastStoreDeleteInfo
	}
	handler.rd.JSON(w, http.StatusOK, resp)
}

func newGrantLeaderHandler(config *grantLeaderSchedulerConfig) http.Handler {
	h := &grantLeaderHandler{
		config: config,
		rd:     render.New(render.Options{IndentJSON: true}),
	}
	router := mux.NewRouter()
	router.HandleFunc("/config", h.updateConfig).Methods(http.MethodPost)
	router.HandleFunc("/list", h.listConfig).Methods(http.MethodGet)
	router.HandleFunc("/delete/{store_id}", h.deleteConfig).Methods(http.MethodDelete)
	return router
}
