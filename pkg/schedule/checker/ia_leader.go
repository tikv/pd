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
	"sync/atomic"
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
	iaHotQueryTimeout   = 50 * time.Millisecond
	iaReturnTimeout     = 2 * time.Second
)

type iaElection struct {
	term, from, home, version, confVer uint64
}

type iaObservation struct {
	election   iaElection
	since      time.Time
	retryRound uint64
}

type iaReturnState struct {
	lastReturn      time.Time
	round           uint64
	nextRoundPatrol uint64
}

type iaLeaderChecker struct {
	patrol       atomic.Uint64
	observations *cache.TTLUint64
	admission    sync.Mutex
	byStore      map[uint64]iaReturnState
	resumeAt     time.Time
}

func newIALeaderChecker(ctx context.Context) *iaLeaderChecker {
	return &iaLeaderChecker{
		observations: cache.NewIDTTL(ctx, time.Minute, time.Hour),
		byStore:      make(map[uint64]iaReturnState),
	}
}

// Track leadership stability independently of temporary heat and eviction.
// A failed transfer can be tried again only after another observation period.
func (s *iaLeaderChecker) tryReturn(c *Controller, r *core.RegionInfo, now time.Time) {
	id, epoch := r.GetID(), r.GetRegionEpoch()
	home, from := r.PreferredIALeaderStore(), r.GetLeader().GetStoreId()
	if home == 0 || from == 0 || home == from {
		return
	}
	election := iaElection{r.GetTerm(), from, home, epoch.GetVersion(), epoch.GetConfVer()}
	prev, _ := s.observations.Get(id)
	obs, _ := prev.(iaObservation)
	if obs.election != election {
		obs = iaObservation{election: election}
	}
	if obs.since.IsZero() {
		obs.since = now
		s.observations.Put(id, obs)
		return
	}
	// Serialize voluntary admissions across patrol workers. Busy workers
	// skip this opportunity rather than waiting behind a hot-cache query.
	if now.Sub(obs.since) < iaLeaderQuietPeriod || !s.admission.TryLock() {
		return
	}
	defer s.admission.Unlock()
	state := s.byStore[home]
	if now.Before(s.resumeAt) || now.Sub(state.lastReturn) < time.Second/32 ||
		!canAdmitIAReturn(c) || !filter.IsRegionHealthy(r) || core.IsInJointState(r.GetPeers()...) {
		return
	}
	// Serve each Region once per destination round. When a retry could
	// take a free slot, give unserved Regions one full patrol to use it
	// first. A successful admission restarts that wait.
	if obs.retryRound > state.round {
		patrol := s.patrol.Load()
		if state.nextRoundPatrol == 0 {
			state.nextRoundPatrol = patrol + 2 // Finish this partial patrol, then a full one.
			s.byStore[home] = state
		}
		if patrol < state.nextRoundPatrol {
			return
		}
		state.round++
	}
	ctx, cancel := context.WithTimeout(c.ctx, iaHotQueryTimeout)
	defer cancel()
	hot, available := c.cluster.RegionHotStatus(ctx, r)
	if !available || ctx.Err() != nil {
		// Avoid a timeout per Region when a hot-cache worker is stalled.
		s.resumeAt = now.Add(time.Second)
		return
	}
	// Re-read volatile state after the only asynchronous check. Patrol
	// and GetRegion share the same immutable Region snapshot.
	if hot || !canAdmitIAReturn(c) || c.cluster.GetRegion(id) != r ||
		!c.conf.IsIAStickyLeaderEnabled() || c.cluster.IsSchedulingHalted() ||
		c.cluster.GetRegionLabeler().ScheduleDisabled(r) || !filter.NewAffinityFilter(c.cluster).Select(r).IsOK() ||
		!election.allowed(c, r) {
		return
	}
	step := operator.TransferLeader{FromStore: from, ToStore: home, SendOnce: true}
	op := operator.NewOperator("return-ia-leader", "return to the preferred IA voter", id, epoch, operator.OpLeader, r.GetApproximateSize(), step)
	op.SetPriorityLevel(constant.Low)
	op.LimitTimeout(iaReturnTimeout)
	if c.opController.AddOperator(op) {
		s.observations.Put(id, iaObservation{election: election, retryRound: state.round + 1})
		s.byStore[home] = iaReturnState{lastReturn: now, round: state.round}
		if c.conf.GetLeaderScheduleLimit() == 1 {
			// With only one slot, leave a scheduling window after this attempt.
			s.resumeAt = now.Add(2 * iaReturnTimeout)
		}
	}
}

// Reserve the last shared slot for other schedulers whenever possible.
func canAdmitIAReturn(c *Controller) bool {
	limit := c.conf.GetLeaderScheduleLimit()
	if limit > 1 {
		limit--
	}
	return c.opController.OperatorCount(operator.OpLeader) < limit
}

func (e iaElection) allowed(c *Controller, r *core.RegionInfo) bool {
	state := filter.StoreStateFilter{ActionScope: "return-ia-leader", TransferLeader: true, OperatorLevel: constant.Low}
	for _, peer := range r.GetPeers() {
		store := c.cluster.GetStore(peer.GetStoreId())
		// Store removal can precede a down-peer report.
		if store == nil || !store.IsUp() || store.IsDisconnected() {
			return false
		}
		if store.GetID() == e.from && !state.Source(c.conf, store).IsOK() ||
			store.GetID() == e.home && !state.Target(c.conf, store).IsOK() {
			return false
		}
	}
	if !c.conf.IsPlacementRulesEnabled() {
		return filter.IsRegionReplicated(c.cluster, r)
	}
	manager := c.cluster.GetRuleManager()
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
