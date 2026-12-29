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
	"time"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
)

const (
	iaLeaderQuietPeriod = time.Minute
	iaObservationTTL    = time.Hour
	iaHotQueryTimeout   = 50 * time.Millisecond
	iaLeaderTimeout     = 2 * time.Second
	iaLeaderReturn      = "return-ia-leader"
)

var iaSpecialUseFilter = filter.NewSpecialUseFilter(iaLeaderReturn)

type iaElection struct {
	term, from, home, version, confVer uint64
}

type iaObservation struct {
	election iaElection
	since    time.Time
}

type iaLeaderChecker struct {
	isRangeScheduling func(*core.RegionInfo) bool
	observations      *cache.TTLUint64
}

func newIALeaderChecker(ctx context.Context) *iaLeaderChecker {
	return &iaLeaderChecker{
		observations: cache.NewIDTTL(ctx, time.Minute, iaObservationTTL),
	}
}

// SetRangeSchedulingCheck connects the running schedulers to IA returns before patrol starts.
func (c *Controller) SetRangeSchedulingCheck(check func(*core.RegionInfo) bool) {
	c.iaLeader.isRangeScheduling = check
}

func newIAElection(r *core.RegionInfo) (iaElection, bool) {
	home, from := r.PreferredIALeaderStore(), r.GetLeader().GetStoreId()
	if home == 0 || from == 0 || home == from {
		return iaElection{}, false
	}
	epoch := r.GetRegionEpoch()
	return iaElection{r.GetTerm(), from, home, epoch.GetVersion(), epoch.GetConfVer()}, true
}

func (e iaElection) record(c *Controller, id uint64, now time.Time) {
	// A slow patrol must still see the previous observation on its next visit.
	ttl := max(iaObservationTTL, 2*c.GetPatrolRegionsDuration())
	c.iaLeader.observations.PutWithTTL(id, iaObservation{election: e, since: now}, ttl)
}

// Track leadership stability independently of temporary heat and eviction.
func (e iaElection) stable(c *Controller, id uint64, now time.Time) bool {
	prev, _ := c.iaLeader.observations.Get(id)
	obs, _ := prev.(iaObservation)
	if obs.election != e {
		e.record(c, id, now)
		return false
	}
	return now.Sub(obs.since) >= iaLeaderQuietPeriod
}

func (e iaElection) buildOperator(c *Controller, r *core.RegionInfo) *operator.Operator {
	if !filter.IsRegionHealthy(r) || core.IsInJointState(r.GetPeers()...) {
		iaLeaderRegionStateCounter.Inc()
		return nil
	}
	if !e.canTransfer(c, r) {
		return nil
	}
	ctx, cancel := context.WithTimeout(c.ctx, iaHotQueryTimeout)
	defer cancel()
	hot, available := c.cluster.RegionHotStatus(ctx, r)
	if !available || ctx.Err() != nil {
		iaLeaderHotUnavailableCounter.Inc()
		return nil
	}
	if hot {
		iaLeaderHotCounter.Inc()
		return nil
	}
	// A rule commit does not replace RegionInfo. Fence the fit across the
	// last policy and store checks, including toggling placement rules.
	var manager *placement.RuleManager
	var revision uint64
	if c.conf.IsPlacementRulesEnabled() {
		manager = c.cluster.GetRuleManager()
		if manager == nil {
			iaLeaderPlacementCounter.Inc()
			return nil
		}
		revision = manager.GetRevision()
	}
	if !e.placementAllowed(c, r, manager) {
		iaLeaderPlacementCounter.Inc()
		// Only a rejected fit under stable rules restarts the quiet period.
		if manager != nil && manager.GetRevision() == revision && c.conf.IsPlacementRulesEnabled() {
			e.record(c, r.GetID(), time.Now())
		}
		return nil
	}
	// The full fit above has already checked both leader and follower rules.
	op, err := operator.NewBuilder(iaLeaderReturn, c.cluster, r, operator.SkipPlacementRulesCheck).
		SetLeader(e.home).Build(operator.OpIA)
	if !e.canTransfer(c, r) {
		return nil
	}
	if c.conf.IsPlacementRulesEnabled() != (manager != nil) ||
		(manager != nil && manager.GetRevision() != revision) {
		iaLeaderPlacementCounter.Inc()
		return nil
	}
	if err != nil {
		iaLeaderRejectedCounter.Inc()
		return nil
	}
	op.SetPriorityLevel(constant.Low)
	op.SetStoreHealthCheck(true)
	op.LimitTimeout(iaLeaderTimeout)
	return op
}

// Skip the hot lookup and placement fit for blocked Regions. Check again
// before admission because policy, stores and operators can change while we wait.
func (e iaElection) canTransfer(c *Controller, r *core.RegionInfo) bool {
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
	if c.cluster.GetRegion(r.GetID()) != r || c.ctx.Err() != nil || c.opController.GetOperator(r.GetID()) != nil {
		iaLeaderStaleCounter.Inc()
		return false
	}
	return true
}

func (e iaElection) storesReady(c *Controller, r *core.RegionInfo) bool {
	state := filter.StoreStateFilter{ActionScope: iaLeaderReturn, TransferLeader: true, OperatorLevel: constant.Low}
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
		if rule.Role != placement.Leader && rule.Role != placement.Follower && !rule.IsWitness {
			continue
		}
		proposed := r.Clone(core.WithLeader(r.GetStorePeer(e.home)))
		next := manager.FitRegionWithRules(c.cluster, proposed, fit.GetRules())
		if !next.IsSatisfied() || !rulesSatisfyIsolation(next.RuleFits) {
			return false
		}
		// Both fits use the same rule order. A better peer layout elsewhere
		// is irrelevant if changing the leader preserves each rule's isolation.
		for i, rf := range next.RuleFits {
			if rf.IsolationScore < fit.RuleFits[i].IsolationScore {
				return false
			}
		}
		return true
	}
	return rulesSatisfyIsolation(fit.RuleFits)
}
