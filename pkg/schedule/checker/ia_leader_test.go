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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/affinity"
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
		Region: &metapb.Region{Id: 10, StartKey: keys.StartKey, EndKey: keys.EndKey,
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

func TestIAReturnSendsOnceAndYieldsToRepair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		hb.ApproximateSize = 1 << 30
		r := core.RegionFromHeartbeat(hb, 0)
		tc.PutRegion(r)
		tc.AddLeaderStore(4, 1)
		tc.SetStoreLimit(2, storelimit.TransferLeaderIn, 1)
		oc := c.opController
		observeIA(c, r)
		c.tryAddOperators(r)
		op := oc.GetOperator(r.GetID())
		require.NotNil(t, op)
		require.Equal(t, "return-ia-leader", op.Desc())
		require.Equal(t, constant.Low, op.GetPriorityLevel())
		require.Equal(t, 1, stream.MsgLength())
		cmd := stream.PopMsg().(*pdpb.RegionHeartbeatResponse).GetTransferLeader()
		require.Equal(t, uint64(2), cmd.GetPeer().GetStoreId())
		require.Empty(t, cmd.GetPeers())

		// TiKV leaves the leader in place. Neither dispatch path should resend.
		tc.SetStoreOffline(3)
		oc.Dispatch(r, operator.DispatchFromHeartBeat, nil)
		oc.Dispatch(r, operator.DispatchFromNotifierQueue, nil)
		time.Sleep(iaReturnTimeout)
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

func TestIAReturnRespectsPlacementAndScheduleDeny(t *testing.T) {
	tc, c, hb, stream := newIAReturnTest(t)
	r := tc.GetRegion(hb.Region.Id)
	tc.AddLabelsStore(1, 10, map[string]string{"role": "primary"})
	rules := tc.GetRuleManager()
	require.NoError(t, rules.SetRules([]*placement.Rule{
		{GroupID: placement.DefaultGroupID, ID: "primary", Index: 1, Override: true, Role: placement.Leader, Count: 1,
			LabelConstraints: []placement.LabelConstraint{{Key: "role", Op: placement.In, Values: []string{"primary"}}}},
		{GroupID: placement.DefaultGroupID, ID: "followers", Index: 2, Role: placement.Follower, Count: 2},
	}))
	observeIA(c, r)
	c.tryAddOperators(r)
	require.Empty(t, c.opController.GetOperators())

	// A preferred leader that violates a new rule must still be repaired.
	misplaced := r.Clone(core.WithLeader(r.GetStorePeer(2)))
	repair := c.CheckRegion(misplaced)
	require.Len(t, repair, 1)
	require.Equal(t, "fix-leader-role", repair[0].Desc())
	require.Equal(t, uint64(1), repair[0].Step(0).(operator.TransferLeader).ToStore)

	// Both voters can now lead. The schedule label still vetoes a return.
	tc.AddLabelsStore(2, 10, map[string]string{"role": "primary"})
	labels := tc.GetRegionLabeler()
	require.NoError(t, labels.SetLabelRule(&labeler.LabelRule{
		ID: "deny", Labels: []labeler.RegionLabel{{Key: "schedule", Value: "deny"}},
		RuleType: labeler.KeyRange, Data: []any{map[string]any{"start_key": "", "end_key": ""}},
	}))
	c.tryAddOperators(r)
	require.Zero(t, stream.MsgLength())
	require.Empty(t, c.opController.GetOperators())
	require.NoError(t, labels.DeleteLabelRule("deny"))
	c.tryAddOperators(r)
	require.Equal(t, 1, stream.MsgLength())
}

func TestIAReturnPreservesFollowerIsolation(t *testing.T) {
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
	c.tryAddOperators(r)
	require.Zero(t, stream.MsgLength())
	tc.AddLabelsStore(3, 10, map[string]string{"zone": "C"})
	c.tryAddOperators(r)
	require.Equal(t, 1, stream.MsgLength())
}

func TestIAReturnWaitsForHealthyReplicas(t *testing.T) {
	for _, mode := range []string{"placement", "replica-count"} {
		t.Run(mode, func(t *testing.T) {
			tc, c, hb, stream := newIAReturnTest(t)
			tc.SetEnablePlacementRules(mode == "placement")
			cfg := tc.GetScheduleConfig().Clone()
			cfg.ReplicaScheduleLimit = 0
			tc.SetScheduleConfig(cfg)
			r := tc.GetRegion(hb.Region.Id)
			short := r.Clone(core.WithRemoveStorePeer(3))
			tc.PutRegion(short)
			observeIA(c, short)
			c.tryAddOperators(short)
			tc.PutRegion(r)
			// The heartbeat has not reported the third peer down yet.
			tc.SetStoreDown(3)
			c.tryAddOperators(r)
			tc.SetStoreOffline(3)
			c.tryAddOperators(r)
			require.Zero(t, stream.MsgLength())
			tc.SetStoreUp(3)
			c.tryAddOperators(r)
			require.Equal(t, 1, stream.MsgLength())
		})
	}
}

func TestIAStableLeaderChecksCurrentEligibility(t *testing.T) {
	tc, c, hb, stream := newIAReturnTest(t)
	r := tc.GetRegion(hb.Region.Id)
	observeIA(c, r)
	hb.Term++
	r = core.RegionFromHeartbeat(hb, 0)
	tc.PutRegion(r)
	now := time.Now()
	check := func(after time.Duration) { c.iaLeader.tryReturn(c, r, now.Add(after)) }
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
	require.True(t, c.opController.RemoveOperator(c.opController.GetOperator(r.GetID())))
	check(time.Minute)
	check(2*time.Minute - time.Nanosecond)
	require.Equal(t, 1, stream.MsgLength())
	check(2 * time.Minute)
	require.Equal(t, 1, stream.MsgLength())
	// The rest of this patrol and one full patrol find no other candidate.
	c.iaLeader.patrol.Add(2)
	check(2 * time.Minute)
	require.Equal(t, 2, stream.MsgLength())
}

func TestIAReturnRespectsActiveAffinityGroup(t *testing.T) {
	tc, c, hb, stream := newIAReturnTest(t)
	r := tc.GetRegion(hb.Region.Id)
	observeIA(c, r)
	group := &affinity.Group{ID: "ia", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
	require.NoError(t, createAffinityGroupForTest(tc.GetAffinityManager(), group, affinityTestRange("a", "b")))
	state, aligned := tc.GetAffinityManager().GetAndCacheRegionAffinityGroupState(r)
	require.True(t, aligned)
	require.False(t, state.RegularSchedulingAllowed)
	c.tryAddOperators(r)
	require.Zero(t, stream.MsgLength())
}

func TestIAHotCacheWaitIsBounded(t *testing.T) {
	for _, mode := range []string{"timeout", "eviction", "new-term"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tc, c, hb, stream := newIAReturnTest(t)
				r := tc.GetRegion(hb.Region.Id)
				observeIA(c, r)
				release := make(chan struct{})
				require.True(t, tc.CheckReadAsync(func(*statistics.HotPeerCache) {
					select {
					case <-release:
					case <-t.Context().Done():
					}
				}))
				done := make(chan struct{})
				go func() { c.tryAddOperators(r); close(done) }()
				synctest.Wait()
				require.Empty(t, c.opController.GetOperators())
				switch mode {
				case "timeout":
					time.Sleep(iaHotQueryTimeout)
					synctest.Wait()
					select {
					case <-done:
					default:
						t.Fatal("patrol blocked on hot statistics")
					}
				case "eviction":
					require.NoError(t, tc.SlowStoreEvicted(2))
				case "new-term":
					hb.Term++
					tc.PutRegion(core.RegionFromHeartbeat(hb, 0))
				}
				close(release)
				synctest.Wait()
				require.Empty(t, c.opController.GetOperators())
				require.Zero(t, stream.MsgLength())
			})
		})
	}
}

func TestIAReturnUsesCurrentHeat(t *testing.T) {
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
	c.tryAddOperators(r)
	require.Zero(t, stream.MsgLength())
	// Cooling doesn't restart the stable leader timer.
	clear(loads)
	for range 4 {
		require.True(t, tc.CheckReadPeerAsync(r, r.GetLeader(), loads, utils.StoreHeartBeatReportInterval))
	}
	require.False(t, tc.IsRegionHot(r))
	c.tryAddOperators(r)
	require.Equal(t, 1, stream.MsgLength())
}

// CSE #7408 reports one IA byte immediately after election, before the
// first size sample. Both heartbeat paths must preserve the same home.
func TestIAReturnAfterRestart(t *testing.T) {
	for _, mcs := range []bool{false, true} {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		observeIA(c, r)
		c.tryAddOperators(r)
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
		c.tryAddOperators(atHome)
		require.Zero(t, stream.MsgLength())
	}
}

func TestIAReturnLeavesCapacityForEviction(t *testing.T) {
	for _, limit := range []uint64{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			tc, c, hb, stream := newIAReturnTest(t)
			cfg := tc.GetScheduleConfig().Clone()
			cfg.LeaderScheduleLimit = limit
			tc.SetScheduleConfig(cfg)
			oc := c.opController
			r := tc.GetRegion(hb.Region.Id)
			other := r.Clone(core.WithNewRegionID(11), core.WithStartKey(r.GetEndKey()), core.WithEndKey(nil))
			tc.PutRegion(other)
			require.Equal(t, uint64(3), other.PreferredIALeaderStore())
			observeIA(c, r)
			observeIA(c, other)
			c.tryAddOperators(r)
			c.tryAddOperators(other)
			require.Equal(t, 1, stream.MsgLength())
			if limit == 1 {
				time.Sleep(iaReturnTimeout)
				oc.PushOperators(nil)
				c.tryAddOperators(other)
			}
			// Evict-leader checks this count before constructing its operator.
			require.Less(t, oc.OperatorCount(operator.OpLeader), limit)
			require.Nil(t, oc.GetOperator(other.GetID()))
			urgent, err := operator.CreateTransferLeaderOperator("evict-leader", tc, other, 3, nil, operator.OpLeader)
			require.NoError(t, err)
			urgent.SetPriorityLevel(constant.Urgent)
			require.True(t, oc.AddOperator(urgent))
			oc.Dispatch(other, operator.DispatchFromHeartBeat, nil)
			require.Equal(t, 3, stream.MsgLength()) // Ordinary transfers still retry.
		})
	}
}

func TestIAFullQueueDropsAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		r := tc.GetRegion(hb.Region.Id)
		observeIA(c, r)
		// Fill the queue with best-effort messages, without assuming its capacity.
		for {
			n := stream.MsgLength()
			stream.SendMsg(r, &hbstream.Operation{ChangeSplit: &pdpb.ChangeSplit{}})
			if stream.MsgLength() == n {
				break
			}
		}
		c.tryAddOperators(r)
		require.NotNil(t, c.opController.GetOperator(r.GetID()))
		require.NoError(t, stream.Drain(stream.MsgLength()))
		c.opController.Dispatch(r, operator.DispatchFromHeartBeat, nil)
		time.Sleep(iaReturnTimeout)
		c.opController.PushOperators(nil)
		c.tryAddOperators(r)
		require.Empty(t, c.opController.GetOperators())
		require.Zero(t, stream.MsgLength())
	})
}

func TestIAReturnServesAllRegionsBeforeRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc, c, hb, stream := newIAReturnTest(t)
		tc.SetStoreLimit(2, storelimit.TransferLeaderIn, storelimit.Unlimited)
		const cycle = 10240 * time.Millisecond
		cfg := tc.GetScheduleConfig().Clone()
		cfg.PatrolRegionInterval.Duration = cycle
		cfg.PatrolRegionWorkerCount = 1
		tc.SetScheduleConfig(cfg)
		c = NewController(t.Context(), tc, tc.GetCheckerConfig(), c.opController)
		seed := tc.GetRegion(hb.Region.Id)
		ids := []uint64{20, 21, 23, 24, 26, 33, 36, 39}
		for i, id := range ids {
			r := seed.Clone(core.WithNewRegionID(id), core.WithStartKey([]byte{byte(i)}), core.WithEndKey([]byte{byte(i + 1)}))
			require.Equal(t, uint64(2), r.PreferredIALeaderStore())
			tc.PutRegion(r)
			observeIA(c, r)
		}
		tc.PutRegion(seed.Clone(core.WithStartKey([]byte{byte(len(ids))}), core.WithEndKey(nil), core.WithLeader(seed.GetStorePeer(2))))
		go c.PatrolRegions()
		synctest.Wait()
		// Leave all leaders unchanged. By the last Region's first attempt
		// the first Region has already observed another stable minute.
		patrol := func() {
			for store := uint64(1); store <= 3; store++ {
				tc.SetStoreUp(store)
			}
			time.Sleep(cycle / 2)
			c.opController.PushOperators(nil)
			time.Sleep(cycle / 2)
			synctest.Wait()
		}
		for _, id := range ids {
			patrol()
			require.Equal(t, 1, stream.MsgLength())
			require.Equal(t, id, stream.PopMsg().GetRegionId())
		}
		// No new work appears. Retries must resume without a leader change.
		patrol()
		patrol()
		require.Zero(t, stream.MsgLength())
		patrol()
		require.Equal(t, 1, stream.MsgLength())
		require.Equal(t, ids[0], stream.PopMsg().GetRegionId())
	})
}
