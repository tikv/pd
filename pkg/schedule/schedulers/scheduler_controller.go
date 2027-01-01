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
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const maxScheduleRetries = 10

var (
	denySchedulersByLabelerCounter = labeler.LabelerEventCounter.WithLabelValues("schedulers", "deny")
)

// Controller is used to manage all schedulers.
type Controller struct {
	syncutil.RWMutex
	wg      sync.WaitGroup
	ctx     context.Context
	cluster sche.SchedulerCluster
	storage endpoint.ConfigStorage
	// schedulers are used to manage all schedulers, which will only be initialized
	// and used in the non-microservice env now.
	schedulers map[string]*ScheduleController
	// schedulerHandlers is used to manage the HTTP handlers of schedulers,
	// which will only be initialized and used in the microservice env now.
	schedulerHandlers map[string]http.Handler
	opController      *operator.Controller
	watchedSource     interface {
		LoadStoreMeta(uint64, *metapb.Store) (bool, error)
		LoadSchedulerConfigWithPresence(string) (string, bool, error)
	}
}

// NewController creates a scheduler controller.
func NewController(ctx context.Context, cluster sche.SchedulerCluster, storage endpoint.ConfigStorage, opController *operator.Controller) *Controller {
	return &Controller{
		ctx:               ctx,
		cluster:           cluster,
		storage:           storage,
		schedulers:        make(map[string]*ScheduleController),
		schedulerHandlers: make(map[string]http.Handler),
		opController:      opController,
	}
}

// Wait waits on all schedulers to exit.
func (c *Controller) Wait() {
	c.Lock()
	defer c.Unlock()
	c.wg.Wait()
}

// WaitForRemovals waits for pending scheduler removals to finish. Call it
// after stopping the loop that starts asynchronous removals.
func (c *Controller) WaitForRemovals() {
	c.RLock()
	var removals []<-chan struct{}
	for _, s := range c.schedulers {
		if s.removalDone != nil {
			removals = append(removals, s.removalDone)
		}
	}
	c.RUnlock()
	// The removal tasks need the controller lock to unregister their schedulers.
	for _, done := range removals {
		<-done
	}
}

// GetScheduler returns a schedule controller by name.
func (c *Controller) GetScheduler(name string) *ScheduleController {
	c.RLock()
	defer c.RUnlock()
	return c.schedulers[name]
}

// GetEvictLeaderStoreIDs returns the evict-leader store IDs, including while
// a running instance is being removed and may still be blocking transfers.
func (c *Controller) GetEvictLeaderStoreIDs() []uint64 {
	name := types.EvictLeaderScheduler.String()
	c.RLock()
	var scheduler http.Handler
	if len(c.schedulerHandlers) != 0 {
		scheduler = c.schedulerHandlers[name]
	} else if running := c.schedulers[name]; running != nil {
		scheduler = running.Scheduler
	}
	c.RUnlock()
	if evict, ok := scheduler.(interface{ EvictStoreIDs() []uint64 }); ok {
		return evict.EvictStoreIDs()
	}
	return nil
}

// GetSchedulerNames returns all names of schedulers.
func (c *Controller) GetSchedulerNames() []string {
	c.RLock()
	defer c.RUnlock()
	names := make([]string, 0, len(c.schedulers))
	for name := range c.schedulers {
		names = append(names, name)
	}
	return names
}

// GetSchedulerHandlers returns all handlers of schedulers.
func (c *Controller) GetSchedulerHandlers() map[string]http.Handler {
	c.RLock()
	defer c.RUnlock()
	handlers := make(map[string]http.Handler, len(c.schedulers)+len(c.schedulerHandlers))
	for name, scheduler := range c.schedulers {
		if scheduler.removalDone != nil {
			continue
		}
		handlers[name] = scheduler.Scheduler
	}
	maps.Copy(handlers, c.schedulerHandlers)
	return handlers
}

// CollectSchedulerMetrics collects metrics of all schedulers.
func (c *Controller) CollectSchedulerMetrics() {
	c.RLock()
	for _, s := range c.schedulers {
		var allowScheduler float64
		// If the scheduler is not allowed to schedule, it will disappear in Grafana panel.
		// See issue #1341.
		if !s.IsPaused() && !c.cluster.IsSchedulingHalted() {
			allowScheduler = 1
		}
		schedulerStatusGauge.WithLabelValues(s.GetName(), "allow").Set(allowScheduler)
	}
	c.RUnlock()
	ruleMgr := c.cluster.GetRuleManager()
	if ruleMgr != nil {
		ruleCnt := ruleMgr.GetRulesCount()
		groupCnt := ruleMgr.GetGroupsCount()
		ruleStatusGauge.WithLabelValues("rule_count").Set(float64(ruleCnt))
		ruleStatusGauge.WithLabelValues("group_count").Set(float64(groupCnt))
	}

	labelerMgr := c.cluster.GetRegionLabeler()
	if labelerMgr == nil {
		return
	}
	ruleCnt, keyRangeCnt := labelerMgr.GetRuleAndKeyRangeCounts()
	regionLabelStatusGauge.WithLabelValues("rule_count").Set(float64(ruleCnt))
	regionLabelStatusGauge.WithLabelValues("range_count").Set(float64(keyRangeCnt))
}

// ResetSchedulerMetrics resets metrics of all schedulers.
func ResetSchedulerMetrics() {
	schedulerStatusGauge.Reset()
	ruleStatusGauge.Reset()
	regionLabelStatusGauge.Reset()
	opInfluenceStatus.Reset()
	hotSchedulerResultCounter.Reset()
	balanceWitnessCounter.Reset()
	balanceDirectionCounter.Reset()
	hotDirectionCounter.Reset()
	evictedSlowStoreStatusGauge.Reset()
	evictedStoppingStoreStatusGauge.Reset()
	slowStoreTriggerLimitGauge.Reset()
	storeSlowTrendEvictedStatusGauge.Reset()
	balanceRangeGauge.Reset()
}

// AddSchedulerHandler adds the HTTP handler for a scheduler.
func (c *Controller) AddSchedulerHandler(scheduler Scheduler, args ...string) error {
	return c.createScheduler(scheduler, false, args)
}

// RemoveSchedulerHandler removes the HTTP handler for a scheduler.
func (c *Controller) RemoveSchedulerHandler(name string) error {
	c.Lock()
	defer c.Unlock()
	if c.cluster == nil {
		return errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulerHandlers[name]
	if !ok {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}

	conf := c.cluster.GetSchedulerConfig()
	conf.RemoveSchedulerCfg(s.(Scheduler).GetType())
	if err := conf.Persist(c.storage); err != nil {
		log.Error("the option can not persist scheduler config", errs.ZapError(err))
		return err
	}

	// nolint:errcheck
	// SetDisable will not work now, because the config is removed. We can't
	// remove the config in the future, if we want to use `Disable` of independent
	// config.
	_ = s.(Scheduler).SetDisable(true)
	if err := c.storage.RemoveSchedulerConfig(name); err != nil {
		log.Error("can not remove the scheduler config", errs.ZapError(err))
		return err
	}

	s.(Scheduler).CleanConfig(c.cluster)
	delete(c.schedulerHandlers, name)
	return nil
}

// AddScheduler adds a scheduler.
func (c *Controller) AddScheduler(scheduler Scheduler, args ...string) error {
	return c.createScheduler(scheduler, true, args)
}

func (c *Controller) createScheduler(scheduler Scheduler, run bool, args []string) error {
	c.Lock()
	defer c.Unlock()
	if err := c.prepareAndRegister(scheduler, run, false); err != nil {
		return err
	}
	c.cluster.GetSchedulerConfig().AddSchedulerCfg(scheduler.GetType(), args)
	return nil
}

// SetWatchedSchedulerSource sets the read-only PD source used when a scheduling
// service's local config or store metadata has not arrived yet. It must be
// called before starting the coordinator.
func (c *Controller) SetWatchedSchedulerSource(source *endpoint.StorageEndpoint) {
	c.watchedSource = source
}

// SetWatchedSchedulerConfig serializes a watch update with scheduler restore
// so that restore cannot save an older snapshot over the update.
func (c *Controller) SetWatchedSchedulerConfig(name string, data []byte) error {
	c.Lock()
	defer c.Unlock()
	if data == nil {
		return c.storage.RemoveSchedulerConfig(name)
	}
	return c.storage.SaveSchedulerConfig(name, data)
}

// HasWatchedSchedulerConfig reports whether PD owns the scheduler declarations.
func (c *Controller) HasWatchedSchedulerConfig() bool {
	return c.watchedSource != nil
}

// RestoreScheduler starts a declared scheduler using independent config when
// available. The returned flag reports whether the declaration must be kept
// even if restoration fails.
func (c *Controller) RestoreScheduler(name string, tp types.CheckerSchedulerType, run, hasIndependent bool, args []string) (bool, error) {
	c.Lock()
	defer c.Unlock()
	if c.schedulerExists(name, run) {
		return true, errs.ErrSchedulerExisted.FastGenByArgs()
	}
	data, err := c.storage.LoadSchedulerConfig(name)
	if err != nil {
		return true, err
	}
	restore := hasIndependent || data != ""
	if !restore && c.watchedSource != nil {
		if tp == types.EvictLeaderScheduler {
			// The declaration and independent config are watched separately.
			// PD saves the independent config first, so a local miss alone
			// cannot justify starting from stale creation Args.
			data, restore, err = c.watchedSource.LoadSchedulerConfigWithPresence(name)
		} else {
			// An empty watched config must still remain distinguishable from
			// a missing key.
			var names []string
			names, _, err = c.storage.LoadAllSchedulerConfigs()
			restore = slices.Contains(names, name)
		}
		if err != nil {
			return true, err
		}
	}
	var decoder ConfigDecoder
	if restore {
		decoder = ConfigJSONDecoderForRestore([]byte(data))
	} else {
		decoder = ConfigSliceDecoder(tp, args)
	}
	remove := c.RemoveSchedulerHandler
	if run {
		remove = c.RemoveScheduler
	}
	scheduler, err := CreateScheduler(tp, c.opController, c.storage, decoder, remove)
	if restore && canFallbackFromMalformedConfig(tp, err) {
		log.Warn("using scheduler args after invalid independent config", zap.String("scheduler-name", name), errs.ZapError(err))
		scheduler, err = CreateScheduler(tp, c.opController, c.storage, ConfigSliceDecoder(tp, args), remove)
	}
	if err != nil {
		return restore, err
	}
	return restore, c.prepareAndRegister(scheduler, run, restore)
}

func canFallbackFromMalformedConfig(tp types.CheckerSchedulerType, err error) bool {
	switch tp {
	case types.EvictLeaderScheduler, types.GrantLeaderScheduler, types.EvictSlowStoreScheduler,
		types.EvictSlowTrendScheduler, types.EvictStoppingStoreScheduler:
		return false
	}
	return errors.Is(err, errs.ErrJSONUnmarshal) ||
		(tp == types.BalanceHotRegionScheduler && errors.Is(err, errs.ErrSchedulerConfig))
}

func (c *Controller) schedulerExists(name string, run bool) bool {
	if run {
		return c.schedulers[name] != nil
	}
	return c.schedulerHandlers[name] != nil
}

func (c *Controller) storeRemoved(id uint64) (bool, error) {
	if store := c.cluster.GetStore(id); store != nil {
		return store.IsRemoved(), nil
	}
	if c.watchedSource == nil {
		return true, nil // PD has already loaded the store metadata.
	}
	meta := &metapb.Store{}
	found, err := c.watchedSource.LoadStoreMeta(id, meta)
	return !found || meta.GetNodeState() == metapb.NodeState_Removed, err
}

func (c *Controller) prepareAndRegister(scheduler Scheduler, run, restore bool) error {
	name := scheduler.GetName()
	if c.schedulerExists(name, run) {
		return errs.ErrSchedulerExisted.FastGenByArgs()
	}
	preparation := &schedulerPreparation{SchedulerCluster: c.cluster}
	var err error
	switch s := scheduler.(type) {
	case *evictSlowStoreScheduler:
		err = s.prepareForAdd(preparation, c.storeRemoved)
	case *evictLeaderScheduler:
		if restore {
			err = s.conf.pruneRemovedStores(c.storeRemoved)
		}
		if err == nil {
			err = s.PrepareConfig(preparation)
		}
	default:
		err = scheduler.PrepareConfig(preparation)
	}
	if err != nil {
		failpoint.InjectCall("beforeRollbackSchedulerPreparation")
		preparation.rollback()
		if len(preparation.missingStores) > 0 {
			return &schedulerMissingStoresError{error: err, stores: preparation.missingStores}
		}
		return err
	}
	if s, ok := scheduler.(interface{ enableForAdd() }); ok {
		s.enableForAdd()
	}
	if err := SaveSchedulerConfig(c.storage, scheduler); err != nil {
		preparation.rollback()
		return err
	}
	if preparation.commit != nil {
		preparation.commit()
	}
	if run {
		s := NewScheduleController(c.ctx, c.cluster, c.opController, scheduler)
		c.wg.Add(1)
		go c.runScheduler(s)
		c.schedulers[name] = s
	} else {
		c.schedulerHandlers[name] = scheduler
	}
	return nil
}

// schedulerPreparation records store changes made during PrepareConfig, in
// contrast to CleanConfig which tears down a registered scheduler.
type schedulerPreparation struct {
	sche.SchedulerCluster
	undo          []func()
	commit        func()
	missingStores []uint64
}

type schedulerMissingStoresError struct {
	error
	stores []uint64
}

func (e *schedulerMissingStoresError) Unwrap() error {
	return e.error
}

// MissingSchedulerStores returns the store IDs whose absence blocked preparation.
func MissingSchedulerStores(err error) []uint64 {
	if missing, ok := errors.AsType[*schedulerMissingStoresError](err); ok {
		return missing.stores
	}
	return nil
}

func (p *schedulerPreparation) recordStoreError(id uint64, err error) error {
	if errors.Is(err, errs.ErrStoreNotFound) {
		p.missingStores = append(p.missingStores, id)
	}
	return err
}

func (p *schedulerPreparation) rollback() {
	for _, undo := range slices.Backward(p.undo) {
		undo()
	}
}

// PauseLeaderTransfer records a successful pause for rollback.
func (p *schedulerPreparation) PauseLeaderTransfer(id uint64, direction constant.Direction) error {
	if err := p.SchedulerCluster.PauseLeaderTransfer(id, direction); err != nil {
		return p.recordStoreError(id, err)
	}
	p.undo = append(p.undo, func() { p.ResumeLeaderTransfer(id, direction) })
	return nil
}

// SlowStoreEvicted records a successful slow-store mark for rollback.
func (p *schedulerPreparation) SlowStoreEvicted(id uint64) error {
	if err := p.SchedulerCluster.SlowStoreEvicted(id); err != nil {
		return p.recordStoreError(id, err)
	}
	p.undo = append(p.undo, func() { p.SlowStoreRecovered(id) })
	return nil
}

// SlowTrendEvicted records a successful slow-trend mark for rollback.
func (p *schedulerPreparation) SlowTrendEvicted(id uint64) error {
	if err := p.SchedulerCluster.SlowTrendEvicted(id); err != nil {
		return p.recordStoreError(id, err)
	}
	p.undo = append(p.undo, func() { p.SlowTrendRecovered(id) })
	return nil
}

// StoppingStoreEvicted records a successful stopping-store mark for rollback.
func (p *schedulerPreparation) StoppingStoreEvicted(id uint64) error {
	if err := p.SchedulerCluster.StoppingStoreEvicted(id); err != nil {
		return p.recordStoreError(id, err)
	}
	p.undo = append(p.undo, func() { p.StoppingStoreRecovered(id) })
	return nil
}

// RemoveScheduler removes a scheduler by name.
func (c *Controller) RemoveScheduler(name string) error {
	done, err := c.beginSchedulerRemoval(name, nil, nil)
	if err != nil {
		return err
	}
	<-done
	return nil
}

// StartRemoveScheduler starts removing the given instance without waiting for it
// to exit. Once the instance is unregistered, it signals the reconciliation
// notifier without blocking. Use the same buffered notifier for repeated
// requests and leave it open.
func (c *Controller) StartRemoveScheduler(scheduler *ScheduleController, notifier chan<- struct{}) error {
	_, err := c.beginSchedulerRemoval(scheduler.GetName(), scheduler, notifier)
	return err
}

func (c *Controller) beginSchedulerRemoval(name string, expected *ScheduleController, notifier chan<- struct{}) (<-chan struct{}, error) {
	c.Lock()
	defer c.Unlock()
	if c.cluster == nil {
		return nil, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok || (expected != nil && s != expected) {
		return nil, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	if done := s.removalDone; done != nil {
		if notifier != nil {
			s.removalNotifier = notifier
		}
		return done, nil
	}

	conf := c.cluster.GetSchedulerConfig()
	conf.RemoveSchedulerCfg(s.GetType())
	if err := conf.Persist(c.storage); err != nil {
		log.Error("the option can not persist scheduler config", errs.ZapError(err))
		return nil, err
	}

	// nolint:errcheck
	// SetDisable will not work now, because the config is removed. We can't
	// remove the config in the future, if we want to use `Disable` of independent
	// config.
	_ = s.SetDisable(true)
	if err := c.storage.RemoveSchedulerConfig(name); err != nil {
		log.Error("can not remove the scheduler config", errs.ZapError(err))
		return nil, err
	}

	// Stop only after config deletion succeeds. Keep the name reserved until
	// the loop and CleanConfig finish, without blocking unrelated scheduler APIs.
	s.removalDone = make(chan struct{})
	s.removalNotifier = notifier
	s.Stop()
	go c.finishRemoveScheduler(name, s)
	return s.removalDone, nil
}

func (c *Controller) finishRemoveScheduler(name string, s *ScheduleController) {
	<-s.done
	c.Lock()
	defer c.Unlock()

	schedulerStatusGauge.DeleteLabelValues(name, "allow")
	delete(c.schedulers, name)
	// A config update may already have tried to re-add this name. Reconcile
	// again now that the name is free; a pending signal is enough.
	select {
	case s.removalNotifier <- struct{}{}:
	default:
	}
	close(s.removalDone)
}

// PauseOrResumeScheduler pauses or resumes a scheduler by name.
func (c *Controller) PauseOrResumeScheduler(name string, t int64) error {
	c.Lock()
	defer c.Unlock()
	if c.cluster == nil {
		return errs.ErrNotBootstrapped.FastGenByArgs()
	}
	var s []*ScheduleController
	if name != "all" {
		sc, ok := c.schedulers[name]
		if !ok || sc.removalDone != nil {
			return errs.ErrSchedulerNotFound.FastGenByArgs()
		}
		s = append(s, sc)
	} else {
		for _, sc := range c.schedulers {
			if sc.removalDone != nil {
				continue
			}
			s = append(s, sc)
		}
	}
	var err error
	for _, sc := range s {
		var delayAt, delayUntil int64
		if t > 0 {
			delayAt = time.Now().Unix()
			delayUntil = delayAt + t
		}
		sc.SetDelay(delayAt, delayUntil)
	}
	return err
}

// ReloadSchedulerConfig reloads a scheduler's config if it exists.
func (c *Controller) ReloadSchedulerConfig(name string) error {
	c.RLock()
	if c.cluster == nil {
		c.RUnlock()
		return errs.ErrNotBootstrapped.FastGenByArgs()
	}
	c.RUnlock()
	if exist, _ := c.IsSchedulerExisted(name); !exist {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	scheduler := c.GetScheduler(name)
	if scheduler == nil {
		// Scheduler exists in handlers but not in schedulers map, which means it's a handler-only scheduler
		// Handler-only schedulers don't have config reloading capability
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return scheduler.ReloadConfig()
}

// IsSchedulerAllowed returns whether a scheduler is allowed to schedule, a scheduler is not allowed to schedule if it is paused or blocked by unsafe recovery.
func (c *Controller) IsSchedulerAllowed(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.AllowSchedule(false), nil
}

// IsSchedulerPaused returns whether a scheduler is paused.
func (c *Controller) IsSchedulerPaused(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.IsPaused(), nil
}

// IsSchedulerDisabled returns whether a scheduler is disabled.
func (c *Controller) IsSchedulerDisabled(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return c.cluster.GetSchedulerConfig().IsSchedulerDisabled(s.GetType()), nil
}

// IsSchedulerExisted returns whether a scheduler is existed.
func (c *Controller) IsSchedulerExisted(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	_, existScheduler := c.schedulers[name]
	_, existHandler := c.schedulerHandlers[name]
	if !existScheduler && !existHandler {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return true, nil
}

func (c *Controller) runScheduler(s *ScheduleController) {
	defer logutil.LogPanic()
	defer c.wg.Done()
	defer close(s.done)
	// TODO(#11562): In MCS, let only the watcher write scheduler config.
	// CleanConfig should release runtime state without modifying watched config.
	defer s.cleanOnExit()

	ticker := time.NewTicker(s.GetInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			// A tick and cancellation may be ready at the same time.
			if s.Ctx().Err() != nil {
				return
			}
			diagnosable := s.IsDiagnosticAllowed()
			if !s.AllowSchedule(diagnosable) {
				continue
			}
			if op := s.Schedule(diagnosable); len(op) > 0 {
				added := c.opController.AddWaitingOperator(op...)
				log.Debug("add operator", zap.Int("added", added), zap.Int("total", len(op)), zap.String("scheduler", s.GetName()))
			}
			// Note: we reset the ticker here to support updating configuration dynamically.
			ticker.Reset(s.GetInterval())
		case <-s.Ctx().Done():
			log.Info("scheduler has been stopped",
				zap.String("scheduler-name", s.GetName()),
				errs.ZapError(s.Ctx().Err()))
			return
		}
	}
}

// GetPausedSchedulerDelayAt returns paused timestamp of a paused scheduler
func (c *Controller) GetPausedSchedulerDelayAt(name string) (int64, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return -1, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return -1, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.GetDelayAt(), nil
}

// GetPausedSchedulerDelayUntil returns the delay time until the scheduler is paused.
func (c *Controller) GetPausedSchedulerDelayUntil(name string) (int64, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return -1, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return -1, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.GetDelayUntil(), nil
}

// CheckTransferWitnessLeader determines if transfer leader is required, then sends to the scheduler if needed
func (c *Controller) CheckTransferWitnessLeader(region *core.RegionInfo) {
	if core.NeedTransferWitnessLeader(region) {
		c.RLock()
		s, ok := c.schedulers[types.TransferWitnessLeaderScheduler.String()]
		c.RUnlock()
		if ok {
			regionC := RecvRegionInfo(s.Scheduler)
			if regionC == nil {
				log.Warn("invalid scheduler type for transfer witness leader", zap.String("scheduler", s.GetName()))
				return
			}
			select {
			case regionC <- region:
			default:
				log.Warn("drop transfer witness leader due to recv region channel full", zap.Uint64("region-id", region.GetID()))
			}
		}
	}
}

// GetAllSchedulerConfigs returns all scheduler configs.
func (c *Controller) GetAllSchedulerConfigs() (sches, configs []string, err error) {
	return c.storage.LoadAllSchedulerConfigs()
}

// ScheduleController is used to manage a scheduler.
type ScheduleController struct {
	Scheduler
	cluster            sche.SchedulerCluster
	opController       *operator.Controller
	nextInterval       time.Duration
	ctx                context.Context
	cancel             context.CancelFunc
	done               chan struct{}   // Closed by runScheduler after CleanConfig returns.
	removalDone        chan struct{}   // Guarded by the owning Controller's lock; closed after unregistration.
	removalNotifier    chan<- struct{} // Guarded by the owning Controller's lock.
	lifecycleMu        syncutil.Mutex  // Serializes reload with exit cleanup.
	delayAt            atomic.Int64
	delayUntil         atomic.Int64
	diagnosticRecorder *DiagnosticRecorder
}

// NewScheduleController creates a new ScheduleController.
func NewScheduleController(ctx context.Context, cluster sche.SchedulerCluster, opController *operator.Controller, s Scheduler) *ScheduleController {
	ctx, cancel := context.WithCancel(ctx)
	return &ScheduleController{
		Scheduler:          s,
		cluster:            cluster,
		opController:       opController,
		nextInterval:       s.GetMinInterval(),
		ctx:                ctx,
		cancel:             cancel,
		done:               make(chan struct{}),
		diagnosticRecorder: NewDiagnosticRecorder(s.GetType(), cluster.GetSchedulerConfig()),
	}
}

// Ctx returns the context of ScheduleController
func (s *ScheduleController) Ctx() context.Context {
	return s.ctx
}

// Stop cancels the ScheduleController without waiting for its loop to exit.
func (s *ScheduleController) Stop() {
	s.cancel()
}

// ReloadConfig applies config only if the scheduler has not started shutting down.
func (s *ScheduleController) ReloadConfig() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.ctx.Err() != nil {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.Scheduler.ReloadConfig()
}

func (s *ScheduleController) cleanOnExit() {
	s.Stop()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.CleanConfig(s.cluster)
}

// Schedule tries to create some operators.
func (s *ScheduleController) Schedule(diagnosable bool) []*operator.Operator {
	_, isEvictLeaderScheduler := s.Scheduler.(*evictLeaderScheduler)
	isAutoEvictScheduler := false
	switch s.GetType() {
	case types.EvictSlowStoreScheduler, types.EvictStoppingStoreScheduler, types.EvictSlowTrendScheduler:
		isAutoEvictScheduler = true
	}
retry:
	for i := range maxScheduleRetries {
		// no need to retry if schedule should stop to speed exit
		select {
		case <-s.ctx.Done():
			return nil
		default:
		}
		cacheCluster := newCacheCluster(s.cluster)
		// we need only process diagnostic once in the retry loop
		diagnosable = diagnosable && i == 0
		ops, plans := s.Scheduler.Schedule(cacheCluster, diagnosable)
		if diagnosable {
			s.diagnosticRecorder.SetResultFromPlans(ops, plans)
		}
		if len(ops) > 0 {
			// If we have schedule, reset interval to the minimal interval.
			s.nextInterval = s.GetMinInterval()
		}
		for i := 0; i < len(ops); i++ {
			region := s.cluster.GetRegion(ops[i].RegionID())
			if region == nil {
				if !isAutoEvictScheduler {
					continue retry
				}
				ops = slices.Delete(ops, i, i+1)
				i--
				continue
			}
			labelMgr := s.cluster.GetRegionLabeler()
			if labelMgr == nil {
				continue
			}

			// If the evict-leader-scheduler is disabled, it will obstruct the restart operation of tikv by the operator.
			// Refer: https://docs.pingcap.com/tidb-in-kubernetes/stable/restart-a-tidb-cluster#perform-a-graceful-restart-to-a-single-tikv-pod
			if labelMgr.ScheduleDisabled(region) && !isEvictLeaderScheduler {
				denySchedulersByLabelerCounter.Inc()
				ops = slices.Delete(ops, i, i+1)
				i--
			}
		}
		if len(ops) == 0 {
			if isAutoEvictScheduler {
				// These schedulers already processed their store state in this tick.
				break retry
			}
			continue
		}
		return ops
	}
	s.nextInterval = s.GetNextInterval(s.nextInterval)
	return nil
}

// DiagnoseDryRun returns the operators and plans of a scheduler.
func (s *ScheduleController) DiagnoseDryRun() ([]*operator.Operator, []plan.Plan) {
	cacheCluster := newCacheCluster(s.cluster)
	return s.Scheduler.Schedule(cacheCluster, true)
}

// GetInterval returns the interval of scheduling for a scheduler.
func (s *ScheduleController) GetInterval() time.Duration {
	return s.nextInterval
}

// SetInterval sets the interval of scheduling for a scheduler. for test purpose.
func (s *ScheduleController) SetInterval(interval time.Duration) {
	s.nextInterval = interval
}

// AllowSchedule returns if a scheduler is allowed to
func (s *ScheduleController) AllowSchedule(diagnosable bool) bool {
	if !s.IsScheduleAllowed(s.cluster) {
		if diagnosable {
			s.diagnosticRecorder.SetResultFromStatus(Pending)
		}
		return false
	}
	if s.cluster.IsSchedulingHalted() {
		if diagnosable {
			s.diagnosticRecorder.SetResultFromStatus(Halted)
		}
		return false
	}
	if s.IsPaused() {
		if diagnosable {
			s.diagnosticRecorder.SetResultFromStatus(Paused)
		}
		return false
	}
	return true
}

// IsPaused returns if a scheduler is paused.
func (s *ScheduleController) IsPaused() bool {
	delayUntil := s.delayUntil.Load()
	return time.Now().Unix() < delayUntil
}

// GetDelayAt returns paused timestamp of a paused scheduler
func (s *ScheduleController) GetDelayAt() int64 {
	if s.IsPaused() {
		return s.delayAt.Load()
	}
	return 0
}

// GetDelayUntil returns resume timestamp of a paused scheduler
func (s *ScheduleController) GetDelayUntil() int64 {
	if s.IsPaused() {
		return s.delayUntil.Load()
	}
	return 0
}

// SetDelay sets the delay of a scheduler.
func (s *ScheduleController) SetDelay(delayAt, delayUntil int64) {
	s.delayAt.Store(delayAt)
	s.delayUntil.Store(delayUntil)
}

// GetDiagnosticRecorder returns the diagnostic recorder of a scheduler.
func (s *ScheduleController) GetDiagnosticRecorder() *DiagnosticRecorder {
	return s.diagnosticRecorder
}

// IsDiagnosticAllowed returns if a scheduler is allowed to do diagnostic.
func (s *ScheduleController) IsDiagnosticAllowed() bool {
	return s.diagnosticRecorder.IsAllowed()
}

// cacheCluster include cache info to improve the performance.
type cacheCluster struct {
	sche.SchedulerCluster
	stores []*core.StoreInfo
}

// cacheClusterWithKeyspaceBoundaries preserves the optional metadata lookup.
type cacheClusterWithKeyspaceBoundaries struct {
	cacheCluster
	keyspace.BoundaryFinder
}

// GetStores returns store infos from cache
func (c *cacheCluster) GetStores() []*core.StoreInfo {
	return c.stores
}

// newCacheCluster constructor for cache
func newCacheCluster(c sche.SchedulerCluster) sche.SchedulerCluster {
	cached := cacheCluster{
		SchedulerCluster: c,
		stores:           c.GetStores(),
	}
	if finder, ok := c.(keyspace.BoundaryFinder); ok {
		return &cacheClusterWithKeyspaceBoundaries{cacheCluster: cached, BoundaryFinder: finder}
	}
	return &cached
}
