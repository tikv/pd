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
	"testing"
	"testing/synctest"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/statistics/utils"
)

func newIAReturnTest(t *testing.T) (*mockcluster.Cluster, *Controller, *pdpb.RegionHeartbeatRequest, *hbstream.HeartbeatStreams) {
	t.Helper()
	conf := newAffinityTestOptions()
	cfg := conf.GetScheduleConfig().Clone()
	cfg.EnableIAStickyLeader = true
	cfg.MergeScheduleLimit = 0
	conf.SetScheduleConfig(cfg)
	tc := mockcluster.NewCluster(t.Context(), conf)
	peers := []*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}}
	for _, p := range peers {
		tc.AddLeaderStore(p.StoreId, 10)
	}
	keys := affinityTestRange("a", "b")
	hb := &pdpb.RegionHeartbeatRequest{
		Region: &metapb.Region{Id: 2, StartKey: keys.StartKey, EndKey: keys.EndKey,
			RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1}, Peers: peers},
		Term: 8, Leader: peers[0], ApproximateIaKvSize: 1,
	}
	ri := core.RegionFromHeartbeat(hb, 0)
	require.Equal(t, uint64(2), ri.PreferredIALeaderStore())
	tc.PutRegion(ri)
	stream := hbstream.NewTestHeartbeatStreams(t.Context(), tc, false)
	oc := operator.NewController(t.Context(), tc.BasicCluster, conf, stream)
	return tc, NewController(t.Context(), tc, conf, oc), hb, stream
}

// Observe a stable election without aging the mock stores' heartbeats.
func observeIA(c *Controller, r *core.RegionInfo) {
	c.iaLeader.tryReturn(c, r, time.Now().Add(-iaLeaderQuietPeriod))
}

func checkIA(c *Controller, r *core.RegionInfo) {
	c.tryAddOperators(r)
	synctest.Wait()
}

func iaEventCount(name string) float64 {
	return promtestutil.ToFloat64(checkerCounter.WithLabelValues(iaLeaderCheckerName, name))
}

func TestIAReturnSendsOnceAndYieldsToRepair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		hb.ApproximateSize = 1 << 30
		r := core.RegionFromHeartbeat(hb, 0)
		tc.PutRegion(r)
		tc.AddLeaderStore(4, 1)
		tc.SetStoreLimit(2, storelimit.TransferLeaderIn, 1)
		tc.ResetStoreLimit(2, storelimit.TransferLeaderIn, 1.0/60)
		oc := c.opController
		observeIA(c, r)
		checkIA(c, r)
		require.Nil(t, oc.GetOperator(r.GetID()))
		require.Zero(t, oc.OperatorCount(operator.OpLeader))
		require.True(t, tc.GetStore(2).IsAvailable(storelimit.TransferLeaderIn, constant.Low))
		require.Equal(t, 1, stream.MsgLength())
		cmd := stream.PopMsg().(*pdpb.RegionHeartbeatResponse).GetTransferLeader()
		require.Equal(t, uint64(2), cmd.GetPeer().GetStoreId())
		require.Empty(t, cmd.GetPeers())

		// TiKV leaves the leader in place. Neither dispatch path should resend.
		tc.SetStoreOffline(3)
		oc.Dispatch(r, operator.DispatchFromHeartBeat, nil)
		oc.Dispatch(r, operator.DispatchFromNotifierQueue, nil)
		oc.PushOperators(nil)
		require.Zero(t, stream.MsgLength())
		require.Nil(t, oc.GetOperator(r.GetID()))
		require.Zero(t, oc.OperatorCount(operator.OpLeader))
		c.tryAddOperators(r)
		repair := oc.GetOperator(r.GetID())
		require.NotNil(t, repair)
		require.Equal(t, "replace-rule-offline-peer", repair.Desc())
	})
}

func TestIAControllerRejectsStaleHints(t *testing.T) {
	tc, c, hb, stream := newIAReturnTest(t)
	r := tc.GetRegion(hb.Region.Id)
	oc := c.opController
	require.False(t, oc.TryTransferLeaderOnce(r.Clone(), 2))
	require.False(t, oc.TryTransferLeaderOnce(r, 4))
	require.Zero(t, stream.MsgLength())
	op, err := operator.CreateTransferLeaderOperator("evict-leader", tc, r, 3, nil, operator.OpLeader)
	require.NoError(t, err)
	require.True(t, oc.AddOperator(op))
	require.False(t, oc.TryTransferLeaderOnce(r, 2))
	require.Equal(t, 1, stream.MsgLength())
	require.Equal(t, uint64(3), stream.PopMsg().(*pdpb.RegionHeartbeatResponse).GetTransferLeader().GetPeer().GetStoreId())
}

type iaAfterFit struct {
	*mockcluster.Cluster
	checks int
	resume chan struct{}
}

func (b *iaAfterFit) IsSchedulingHalted() bool {
	b.checks++
	if b.checks == 2 {
		<-b.resume
	}
	return false
}

func TestIAReturnRespectsPlacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		tc.AddLabelsStore(1, 10, map[string]string{"role": "primary"})
		// Commit a rule after the first fit, during the final policy check.
		blocked := &iaAfterFit{Cluster: tc, resume: make(chan struct{})}
		c.cluster = blocked
		observeIA(c, r)
		placementBefore := iaEventCount("placement")
		c.iaLeader.tryReturn(c, r, time.Now())
		synctest.Wait()
		require.Equal(t, 2, blocked.checks)
		rules := tc.GetRuleManager()
		require.NoError(t, rules.SetRules([]*placement.Rule{
			{GroupID: placement.DefaultGroupID, ID: "primary", Index: 1, Override: true, Role: placement.Leader, Count: 1,
				LabelConstraints: []placement.LabelConstraint{{Key: "role", Op: placement.In, Values: []string{"primary"}}}},
			{GroupID: placement.DefaultGroupID, ID: "followers", Index: 2, Role: placement.Follower, Count: 2},
		}))
		close(blocked.resume)
		synctest.Wait()
		require.Equal(t, placementBefore+1, iaEventCount("placement"))
		c.cluster = tc
		checkIA(c, r)
		require.Equal(t, placementBefore+2, iaEventCount("placement"))
		require.Zero(t, stream.MsgLength())
		require.Empty(t, c.opController.GetOperators())

		// A preferred leader that violates a new rule must still be repaired.
		misplaced := r.Clone(core.WithLeader(r.GetStorePeer(2)))
		repair := c.CheckRegion(misplaced)
		require.Len(t, repair, 1)
		require.Equal(t, "fix-leader-role", repair[0].Desc())
		require.Equal(t, uint64(1), repair[0].Step(0).(operator.TransferLeader).ToStore)

		tc.AddLabelsStore(2, 10, map[string]string{"role": "primary"})
		checkIA(c, r)
		require.Equal(t, 1, stream.MsgLength())
	})
}

func TestIAReturnPreservesFollowerIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		tc.AddLabelsStore(1, 30, map[string]string{"zone": "A"})
		tc.AddLabelsStore(2, 100, map[string]string{"zone": "B"})
		tc.AddLabelsStore(3, 10, map[string]string{"zone": "A"})
		require.NoError(t, tc.GetRuleManager().SetRules([]*placement.Rule{
			{GroupID: placement.DefaultGroupID, ID: "leader", Index: 1, Override: true, Role: placement.Leader, Count: 1},
			{GroupID: placement.DefaultGroupID, ID: "followers", Index: 2, Role: placement.Follower, Count: 2,
				LocationLabels: []string{"zone"}, IsolationLevel: "zone"},
		}))
		// Promoting Store 2 would leave both followers in A.
		observeIA(c, r)
		checkIA(c, r)
		require.Zero(t, stream.MsgLength())
		tc.AddLabelsStore(3, 10, map[string]string{"zone": "C"})
		checkIA(c, r)
		require.Equal(t, 1, stream.MsgLength())
	})
}

func TestIAReturnWaitsForHealthyReplicas(t *testing.T) {
	for _, mode := range []string{"placement", "replica-count"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tc, c, hb, stream := newIAReturnTest(t)
				tc.SetEnablePlacementRules(mode == "placement")
				cfg := tc.GetScheduleConfig().Clone()
				cfg.ReplicaScheduleLimit = 0
				tc.SetScheduleConfig(cfg)
				r := tc.GetRegion(hb.Region.Id)
				short := r.Clone(core.WithRemoveStorePeer(3))
				tc.PutRegion(short)
				observeIA(c, short)
				checkIA(c, short)
				pending := r.Clone(core.WithPendingPeers([]*metapb.Peer{r.GetStorePeer(2)}))
				tc.PutRegion(pending)
				before := iaEventCount("region-state")
				observeIA(c, pending)
				checkIA(c, pending)
				require.Equal(t, before+1, iaEventCount("region-state"))
				tc.PutRegion(r)
				// The heartbeat has not reported the third peer down yet.
				tc.SetStoreDown(3)
				checkIA(c, r)
				tc.SetStoreOffline(3)
				checkIA(c, r)
				require.Zero(t, stream.MsgLength())
				tc.SetStoreUp(3)
				checkIA(c, r)
				require.Equal(t, 1, stream.MsgLength())
			})
		})
	}
}

func TestIAStableLeaderChecksCurrentEligibility(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		observeIA(c, r)
		hb.Term++
		r = core.RegionFromHeartbeat(hb, 0)
		tc.PutRegion(r)
		now := time.Now()
		check := func(after time.Duration) { c.iaLeader.tryReturn(c, r, now.Add(after)); synctest.Wait() }
		check(0)
		check(time.Minute - time.Nanosecond)
		require.Zero(t, stream.MsgLength())
		require.NoError(t, tc.PauseLeaderTransfer(1, constant.Out))
		check(time.Minute)
		tc.ResumeLeaderTransfer(1, constant.Out)
		require.NoError(t, tc.SlowStoreEvicted(2))
		check(time.Minute)
		tc.SlowStoreRecovered(2)
		require.NoError(t, tc.PauseLeaderTransfer(2, constant.In))
		check(time.Minute)
		require.Zero(t, stream.MsgLength())
		tc.ResumeLeaderTransfer(2, constant.In)
		require.NoError(t, tc.PauseLeaderTransfer(1, constant.In))
		check(time.Minute)
		require.Equal(t, 1, stream.MsgLength())
		require.Empty(t, c.opController.GetOperators())
		check(time.Minute)
		check(2*time.Minute - time.Nanosecond)
		require.Equal(t, 1, stream.MsgLength())
		check(2 * time.Minute)
		require.Equal(t, 2, stream.MsgLength())
	})
}

func blockIAHotCache(t *testing.T, tc *mockcluster.Cluster) func() {
	release := make(chan struct{})
	require.True(t, tc.CheckReadAsync(func(*statistics.HotPeerCache) {
		select {
		case <-release:
		case <-t.Context().Done():
		}
	}))
	return func() { close(release) }
}

func TestIAHotCacheWaitIsBounded(t *testing.T) {
	for _, test := range []struct{ mode, event string }{
		{"timeout", "hot-unavailable"}, {"eviction", "store-state"},
		{"new-term", "stale"}, {"operator", "stale"}, {"halt", "policy"},
	} {
		t.Run(test.mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tc, c, hb, stream := newIAReturnTest(t)
				r := tc.GetRegion(hb.Region.Id)
				observeIA(c, r)
				release := blockIAHotCache(t, tc)
				before := iaEventCount(test.event)
				// Even a stalled hot cache must not block the patrol worker.
				checkIA(c, r)
				require.Empty(t, c.opController.GetOperators())
				switch test.mode {
				case "timeout":
					time.Sleep(iaHotQueryTimeout)
					synctest.Wait()
				case "halt":
					tc.SetHaltScheduling(true, "test")
				case "operator":
					op, err := operator.CreateTransferLeaderOperator("evict-leader", tc, r, 3, nil, operator.OpLeader)
					require.NoError(t, err)
					require.True(t, c.opController.AddOperator(op))
					require.Equal(t, uint64(3), stream.PopMsg().(*pdpb.RegionHeartbeatResponse).GetTransferLeader().GetPeer().GetStoreId())
				case "eviction":
					require.NoError(t, tc.SlowStoreEvicted(2))
				case "new-term":
					hb.Term++
					tc.PutRegion(core.RegionFromHeartbeat(hb, 0))
				}
				release()
				synctest.Wait()
				require.Equal(t, before+1, iaEventCount(test.event))
				require.Zero(t, stream.MsgLength())
			})
		})
	}
}

func TestIAReturnUsesCurrentHeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		tc.SetHotRegionCacheHitsThreshold(3)
		observeIA(c, r)
		loads := make([]float64, utils.RegionStatCount)
		loads[utils.RegionReadBytes] = 100 << 20
		for range 4 {
			require.True(t, tc.CheckReadPeerAsync(r, r.GetLeader(), loads, utils.StoreHeartBeatReportInterval))
		}
		require.True(t, tc.IsRegionHot(r))
		before := iaEventCount("hot")
		checkIA(c, r)
		require.Equal(t, before+1, iaEventCount("hot"))
		require.Zero(t, stream.MsgLength())
		// Cooling doesn't restart the stable leader timer.
		clear(loads)
		for range 4 {
			require.True(t, tc.CheckReadPeerAsync(r, r.GetLeader(), loads, utils.StoreHeartBeatReportInterval))
		}
		require.False(t, tc.IsRegionHot(r))
		checkIA(c, r)
		require.Equal(t, 1, stream.MsgLength())
	})
}

// CSE #7408 reports one IA byte immediately after election, before the
// first size sample. Both heartbeat paths must preserve the same home.
func TestIAReturnAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, mcs := range []bool{false, true} {
			tc, c, hb, stream := newIAReturnTest(t)
			r := tc.GetRegion(hb.Region.Id)
			observeIA(c, r)
			checkIA(c, r)
			require.Equal(t, 1, stream.MsgLength())
			target := stream.PopMsg().(*pdpb.RegionHeartbeatResponse).GetTransferLeader().GetPeer()
			var req core.RegionHeartbeatRequest = &pdpb.RegionHeartbeatRequest{
				Region: hb.Region, Leader: target, Term: hb.Term + 1, ApproximateIaKvSize: 1, ApproximateKvSize: 1,
			}
			if mcs {
				req = &schedulingpb.RegionHeartbeatRequest{Region: hb.Region, Leader: target, Term: hb.Term + 1, ApproximateIaKvSize: 1}
			}
			atHome := core.RegionFromHeartbeat(req, 0)
			atHome.Inherit(r, false)
			require.Equal(t, target.GetStoreId(), atHome.PreferredIALeaderStore())
			tc.PutRegion(atHome)
			c.opController.Dispatch(atHome, operator.DispatchFromHeartBeat, nil)
			require.Empty(t, c.opController.GetOperators())
			observeIA(c, atHome)
			checkIA(c, atHome)
			require.Zero(t, stream.MsgLength())
		}
	})
}

func TestIAReturnSurvivesSlowPatrol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		const round = 4096 * time.Second // 1024 batches at a 4s patrol interval.
		c.setPatrolRegionsDuration(round)
		checkIA(c, r)
		require.Zero(t, stream.MsgLength())
		// Both the first observation and the cooldown after a hint must
		// survive until the next visit if TiKV leaves the leader in place.
		for i := 1; i <= 2; i++ {
			time.Sleep(round)
			for _, peer := range hb.Region.Peers {
				tc.SetStoreUp(peer.GetStoreId())
			}
			checkIA(c, r)
			require.Equal(t, i, stream.MsgLength())
		}
	})
}

func TestIAHintBypassesOccupiedLeaderAndStoreBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		tc.SetLeaderScheduleLimit(1)
		tc.SetStoreLimit(2, storelimit.TransferLeaderIn, 0.00006)
		r := tc.GetRegion(hb.Region.Id)
		other := r.Clone(core.WithNewRegionID(4), core.WithStartKey(r.GetEndKey()), core.WithEndKey(nil))
		tc.PutRegion(other)
		oc := c.opController
		op, err := operator.CreateTransferLeaderOperator("test", tc, other, 2, nil, operator.OpLeader)
		require.NoError(t, err)
		require.True(t, oc.AddOperator(op))
		require.Equal(t, other.GetID(), stream.PopMsg().GetRegionId())
		require.Equal(t, uint64(1), oc.OperatorCount(operator.OpLeader))
		require.False(t, tc.GetStore(2).IsAvailable(storelimit.TransferLeaderIn, constant.Low))
		observeIA(c, r)
		checkIA(c, r)
		require.Equal(t, 1, stream.MsgLength())
		require.Equal(t, r.GetID(), stream.PopMsg().GetRegionId())
		require.Nil(t, oc.GetOperator(r.GetID()))
		require.Equal(t, uint64(1), oc.OperatorCount(operator.OpLeader))
		// Ordinary transfers still retry and keep their Region.
		oc.Dispatch(other, operator.DispatchFromHeartBeat, nil)
		require.Equal(t, other.GetID(), stream.PopMsg().GetRegionId())
	})
}

func TestIAReturnEligibility(t *testing.T) {
	for _, test := range []struct {
		reason string
		store  uint64
	}{
		{"schedule-deny", 0}, {"affinity", 0}, {"range", 0}, {"leader-limit", 0},
		{filter.SpecialUseReserved, 1}, {filter.SpecialUseHotRegion, 1},
		{filter.SpecialUseReserved, 2}, {filter.SpecialUseHotRegion, 2}, {"stopping", 2},
	} {
		t.Run(test.reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tc, c, hb, stream := newIAReturnTest(t)
				r := tc.GetRegion(hb.Region.Id)
				observeIA(c, r)
				var resume func()
				switch test.reason {
				case "schedule-deny":
					labels := tc.GetRegionLabeler()
					require.NoError(t, labels.SetLabelRule(&labeler.LabelRule{
						ID: "deny", Labels: []labeler.RegionLabel{{Key: "schedule", Value: "deny"}},
						RuleType: labeler.KeyRange, Data: []any{map[string]any{"start_key": "", "end_key": ""}},
					}))
					resume = func() { require.NoError(t, labels.DeleteLabelRule("deny")) }
				case "affinity":
					m := tc.GetAffinityManager()
					group := &affinity.Group{ID: "ia", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
					require.NoError(t, createAffinityGroupForTest(m, group, affinityTestRange("a", "b")))
					resume = func() { require.NoError(t, m.DeleteAffinityGroups([]string{group.ID}, true)) }
				case "range":
					active := true
					c.SetRangeSchedulingCheck(func(region *core.RegionInfo) bool { return active && region == r })
					resume = func() { active = false }
				case "leader-limit":
					tc.SetLeaderScheduleLimit(0)
					resume = func() { tc.SetLeaderScheduleLimit(1) }
				default:
					store := tc.GetStore(test.store)
					if test.reason == "stopping" {
						tc.PutStore(store.Clone(core.SetNewStoreStats(&pdpb.StoreStats{IsStopping: true})))
						require.False(t, tc.GetStore(test.store).EvictedAsStoppingStore())
					} else {
						tc.AddLabelsStore(test.store, 10, map[string]string{filter.SpecialUseKey: test.reason})
					}
					resume = func() { tc.PutStore(store) }
				}
				// A blocked Region must be rejected before waiting for hot statistics.
				release := blockIAHotCache(t, tc)
				before := iaEventCount("policy")
				checkIA(c, r)
				require.Empty(t, c.iaLeader.checking)
				require.Zero(t, stream.MsgLength())
				require.Empty(t, c.opController.GetOperators())
				if test.store == 0 && test.reason != "leader-limit" {
					require.Equal(t, before+1, iaEventCount("policy"))
				}
				release()
				resume()
				checkIA(c, r)
				require.Equal(t, 1, stream.MsgLength())
			})
		})
	}
}

type iaBlockedPlacement struct {
	*mockcluster.Cluster
	started, release chan struct{}
}

func (b *iaBlockedPlacement) GetRuleManager() *placement.RuleManager {
	close(b.started)
	<-b.release
	return b.Cluster.GetRuleManager()
}

func TestIAPatrolWaitsForPlacementOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, original, hb, stream := newIAReturnTest(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := NewController(ctx, tc, tc.GetCheckerConfig(), original.opController)
		// Block the IA placement lookup after the hot cache has replied.
		b := &iaBlockedPlacement{tc, make(chan struct{}), make(chan struct{})}
		c.cluster = b
		observeIA(c, tc.GetRegion(hb.Region.Id))
		done := make(chan struct{})
		go func() {
			c.PatrolRegions()
			close(done)
		}()
		<-b.started
		cancel()
		synctest.Wait()
		select {
		case <-done:
			close(b.release)
			t.Fatal("patrol exited while IA placement was still using the cluster")
		default:
		}
		close(b.release)
		<-done
		require.Zero(t, stream.MsgLength())
	})
}

type iaTestStream chan core.RegionHeartbeatResponse

func (s iaTestStream) Send(msg core.RegionHeartbeatResponse) error {
	s <- msg
	return nil
}

func TestIAHintYieldsToOrdinaryTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, _ := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		other := r.Clone(core.WithNewRegionID(4), core.WithStartKey(r.GetEndKey()), core.WithEndKey(nil))
		tc.PutRegion(other)
		stream := hbstream.NewTestHeartbeatStreams(t.Context(), tc, true)
		defer stream.Close()
		c.opController = operator.NewController(t.Context(), tc.BasicCluster, c.conf, stream)
		sink := make(iaTestStream)
		stream.BindStream(1, sink)
		synctest.Wait()

		// The first hint holds the only stream writer. A second hint must
		// neither block patrol nor get in front of a regular command.
		observeIA(c, r)
		observeIA(c, other)
		dispatched, busy := iaEventCount("dispatched"), iaEventCount("writer-busy")
		checkIA(c, r)
		checkIA(c, other)
		stream.SendMsg(other, &hbstream.Operation{TransferLeader: &pdpb.TransferLeader{Peer: other.GetStorePeer(2)}})
		first := <-sink
		second := <-sink
		require.Equal(t, dispatched+1, iaEventCount("dispatched"))
		require.Equal(t, busy+1, iaEventCount("writer-busy"))
		synctest.Wait()
		select {
		case <-sink:
			t.Fatal("busy writer retained an IA hint")
		default:
		}
		require.Equal(t, r.GetID(), first.GetRegionId())
		require.Equal(t, uint64(2), second.(*pdpb.RegionHeartbeatResponse).GetTransferLeader().GetPeer().GetStoreId())
		// Only a handed-off hint starts the cooldown. Check the target again.
		require.NoError(t, tc.PauseLeaderTransfer(3, constant.In))
		blocked := iaEventCount("store-state")
		checkIA(c, other)
		require.Equal(t, blocked+1, iaEventCount("store-state"))
		tc.ResumeLeaderTransfer(3, constant.In)
		checkIA(c, other)
		retry := <-sink
		require.Equal(t, dispatched+2, iaEventCount("dispatched"))
		require.Equal(t, uint64(3), retry.(*pdpb.RegionHeartbeatResponse).GetTransferLeader().GetPeer().GetStoreId())
	})
}

func TestIAHintConcurrentPatrol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		seed := tc.GetRegion(hb.Region.Id)
		ids := []uint64{6, 7, 8, 12, 16, 17, 18, 20}
		for i, id := range ids {
			r := seed.Clone(core.WithNewRegionID(id), core.WithStartKey([]byte{byte(i)}), core.WithEndKey([]byte{byte(i + 1)}))
			require.Equal(t, uint64(2), r.PreferredIALeaderStore())
			tc.PutRegion(r)
			observeIA(c, r)
			for range 4 {
				go c.tryAddOperators(r)
			}
		}
		synctest.Wait()
		require.Empty(t, c.opController.GetOperators())
		var sent []uint64
		for stream.MsgLength() > 0 {
			sent = append(sent, stream.PopMsg().GetRegionId())
		}
		require.ElementsMatch(t, ids, sent)
	})
}
