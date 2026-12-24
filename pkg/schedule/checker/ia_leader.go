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

package checker

import (
	"context"
	"sync"
	"time"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/logutil"
)

const (
	iaLeaderQuietPeriod = time.Minute
	iaObservationTTL    = time.Hour
	iaHotQueryTimeout   = 50 * time.Millisecond
	iaMaxHotQueries     = 128
)

var iaSpecialUseFilter = filter.NewSpecialUseFilter("return-ia-leader")

type iaElection struct {
	term, from, home, version, confVer uint64
}

type iaObservation struct {
	election iaElection
	since    time.Time
}

type iaLeaderChecker struct {
	isRangeScheduling func(*core.RegionInfo) bool
	jobs              sync.WaitGroup
	mu                sync.Mutex
	observations      *cache.TTLUint64
	checking          map[uint64]struct{}
}

func newIALeaderChecker(ctx context.Context) *iaLeaderChecker {
	return &iaLeaderChecker{
		observations: cache.NewIDTTL(ctx, time.Minute, iaObservationTTL),
		checking:     make(map[uint64]struct{}),
	}
}

// SetRangeSchedulingCheck connects the running schedulers to IA returns before patrol starts.
func (c *Controller) SetRangeSchedulingCheck(check func(*core.RegionInfo) bool) {
	c.iaLeader.isRangeScheduling = check
}

// Track leadership stability independently of temporary heat and eviction.
// Never wait for hot statistics on a patrol worker. If the cache is busy,
// later patrols can pick up any skipped Regions without a new quiet period.
func (s *iaLeaderChecker) tryReturn(c *Controller, r *core.RegionInfo, now time.Time) {
	id, epoch := r.GetID(), r.GetRegionEpoch()
	home, from := r.PreferredIALeaderStore(), r.GetLeader().GetStoreId()
	if home == 0 || from == 0 || home == from || c.conf.GetLeaderScheduleLimit() == 0 {
		return
	}
	election := iaElection{r.GetTerm(), from, home, epoch.GetVersion(), epoch.GetConfVer()}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, busy := s.checking[id]; busy {
		return
	}
	// A slow patrol must still see the previous observation on its next visit.
	ttl := max(iaObservationTTL, 2*c.GetPatrolRegionsDuration())
	prev, _ := s.observations.Get(id)
	obs, _ := prev.(iaObservation)
	if obs.election != election {
		s.observations.PutWithTTL(id, iaObservation{election: election, since: now}, ttl)
		return
	}
	if now.Sub(obs.since) < iaLeaderQuietPeriod || len(s.checking) >= iaMaxHotQueries {
		return
	}
	s.checking[id] = struct{}{}
	s.jobs.Go(func() {
		defer logutil.LogPanic()
		defer func() {
			s.mu.Lock()
			delete(s.checking, id)
			s.mu.Unlock()
		}()
		if election.sendHint(c, r) {
			s.observations.PutWithTTL(id, iaObservation{election: election, since: now}, ttl)
		}
	})
}

func (e iaElection) sendHint(c *Controller, r *core.RegionInfo) bool {
	if !filter.IsRegionHealthy(r) || core.IsInJointState(r.GetPeers()...) {
		iaLeaderRegionStateCounter.Inc()
		return false
	}
	if !e.canTransfer(c.ctx, c, r) {
		return false
	}
	ctx, cancel := context.WithTimeout(c.ctx, iaHotQueryTimeout)
	defer cancel()
	hot, available := c.cluster.RegionHotStatus(ctx, r)
	if !available || ctx.Err() != nil {
		iaLeaderHotUnavailableCounter.Inc()
		return false
	}
	if hot {
		iaLeaderHotCounter.Inc()
		return false
	}
	// A rule commit does not replace RegionInfo. Fence the fit across the
	// last policy and store checks, including toggling placement rules.
	var manager *placement.RuleManager
	var revision uint64
	if c.conf.IsPlacementRulesEnabled() {
		manager = c.cluster.GetRuleManager()
		if manager == nil {
			iaLeaderPlacementCounter.Inc()
			return false
		}
		revision = manager.GetRevision()
	}
	if !e.placementAllowed(c, r, manager) {
		iaLeaderPlacementCounter.Inc()
		return false
	}
	if !e.canTransfer(ctx, c, r) {
		return false
	}
	if c.conf.IsPlacementRulesEnabled() != (manager != nil) ||
		(manager != nil && manager.GetRevision() != revision) {
		iaLeaderPlacementCounter.Inc()
		return false
	}
	if !c.opController.TryTransferLeaderOnce(r, e.home) {
		iaLeaderWriterBusyCounter.Inc()
		return false
	}
	iaLeaderDispatchedCounter.Inc()
	return true
}

// Skip the hot lookup and placement fit for blocked Regions. Check again
// before handoff because policy, stores and operators can change while we wait.
func (e iaElection) canTransfer(ctx context.Context, c *Controller, r *core.RegionInfo) bool {
	if !c.conf.IsIAStickyLeaderEnabled() || c.conf.GetLeaderScheduleLimit() == 0 || c.cluster.IsSchedulingHalted() ||
		c.cluster.GetRegionLabeler().ScheduleDisabled(r) || !filter.NewAffinityFilter(c.cluster).Select(r).IsOK() ||
		(c.iaLeader.isRangeScheduling != nil && c.iaLeader.isRangeScheduling(r)) {
		iaLeaderPolicyCounter.Inc()
		return false
	}
	if !e.storesReady(c, r) {
		iaLeaderStoreStateCounter.Inc()
		return false
	}
	if c.cluster.GetRegion(r.GetID()) != r || ctx.Err() != nil || c.opController.GetOperator(r.GetID()) != nil {
		iaLeaderStaleCounter.Inc()
		return false
	}
	return true
}

func (e iaElection) storesReady(c *Controller, r *core.RegionInfo) bool {
	state := filter.StoreStateFilter{ActionScope: "return-ia-leader", TransferLeader: true, SkipTransferLeaderInLimit: true}
	for _, peer := range r.GetPeers() {
		store := c.cluster.GetStore(peer.GetStoreId())
		// Store removal can precede a down-peer report.
		if store == nil || !store.IsUp() || store.IsDisconnected() {
			return false
		}
		if store.GetID() == e.from && (!state.Source(c.conf, store).IsOK() || !iaSpecialUseFilter.Source(c.conf, store).IsOK()) {
			return false
		}
		if store.GetID() == e.home && (store.IsStopping() || !state.Target(c.conf, store).IsOK() ||
			!iaSpecialUseFilter.Target(c.conf, store).IsOK()) {
			return false
		}
	}
	return true
}

func (e iaElection) placementAllowed(c *Controller, r *core.RegionInfo, manager *placement.RuleManager) bool {
	if manager == nil {
		return filter.IsRegionReplicated(c.cluster, r)
	}
	fit := manager.FitRegion(c.cluster, r)
	if !fit.IsSatisfied() {
		return false
	}
	// A role change can reassign multiple rules, including the followers'
	// isolation domains. Voter-only layouts need no second fit.
	for _, rule := range fit.GetRules() {
		if rule.Role == placement.Leader || rule.Role == placement.Follower || rule.IsWitness {
			proposed := r.Clone(core.WithLeader(r.GetStorePeer(e.home)))
			next := manager.FitRegionWithRules(c.cluster, proposed, fit.GetRules())
			return c.affinityChecker.checkRegionPlacement(proposed, next) == affinityPlacementReady
		}
	}
	return true
}
