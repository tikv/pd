// Copyright 2018 TiKV Project Authors.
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

package filter

import (
	"strconv"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/plan"
)

func TestDistinctScoreFilter(t *testing.T) {
	re := require.New(t)
	labels := []string{"zone", "rack", "host"}
	allStores := []*core.StoreInfo{
		core.NewStoreInfoWithLabel(1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"}),
		core.NewStoreInfoWithLabel(2, map[string]string{"zone": "z1", "rack": "r1", "host": "h2"}),
		core.NewStoreInfoWithLabel(3, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"}),
		core.NewStoreInfoWithLabel(4, map[string]string{"zone": "z2", "rack": "r1", "host": "h1"}),
		core.NewStoreInfoWithLabel(5, map[string]string{"zone": "z2", "rack": "r2", "host": "h1"}),
		core.NewStoreInfoWithLabel(6, map[string]string{"zone": "z3", "rack": "r1", "host": "h1"}),
	}

	testCases := []struct {
		stores       []uint64
		source       uint64
		target       uint64
		safeGuardRes plan.StatusCode
		improverRes  plan.StatusCode
	}{
		{[]uint64{1, 2, 3}, 1, 4, plan.StatusOK, plan.StatusOK},
		{[]uint64{1, 3, 4}, 1, 2, plan.StatusOK, plan.StatusStoreNotMatchIsolation},
		{[]uint64{1, 4, 6}, 4, 2, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation},
	}
	for _, testCase := range testCases {
		var stores []*core.StoreInfo
		for _, id := range testCase.stores {
			stores = append(stores, allStores[id-1])
		}
		ls := NewLocationSafeguard("", labels, stores, allStores[testCase.source-1])
		li := NewLocationImprover("", labels, stores, allStores[testCase.source-1])
		re.Equal(testCase.safeGuardRes, ls.Target(mockconfig.NewTestOptions(), allStores[testCase.target-1]).StatusCode)
		re.Equal(testCase.improverRes, li.Target(mockconfig.NewTestOptions(), allStores[testCase.target-1]).StatusCode)
	}
}

func TestLabelConstraintsFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	store := core.NewStoreInfoWithLabel(1, map[string]string{"id": "1"})

	testCases := []struct {
		key    string
		op     string
		values []string
		res    plan.StatusCode
	}{
		{"id", "in", []string{"1"}, plan.StatusOK},
		{"id", "in", []string{"2"}, plan.StatusStoreNotMatchRule},
		{"id", "in", []string{"1", "2"}, plan.StatusOK},
		{"id", "notIn", []string{"2", "3"}, plan.StatusOK},
		{"id", "notIn", []string{"1", "2"}, plan.StatusStoreNotMatchRule},
		{"id", "exists", []string{}, plan.StatusOK},
		{"_id", "exists", []string{}, plan.StatusStoreNotMatchRule},
		{"id", "notExists", []string{}, plan.StatusStoreNotMatchRule},
		{"_id", "notExists", []string{}, plan.StatusOK},
	}
	for _, testCase := range testCases {
		filter := NewLabelConstraintFilter("", []placement.LabelConstraint{{Key: testCase.key, Op: placement.LabelConstraintOp(testCase.op), Values: testCase.values}})
		re.Equal(testCase.res, filter.Source(testCluster.GetSharedConfig(), store).StatusCode)
	}
}

func TestRuleFitFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone"})
	testCluster.SetEnablePlacementRules(true)
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 3, Id: 3},
		{StoreId: 5, Id: 5},
		{StoreId: 7, Id: 7, IsWitness: true},
	}}, &metapb.Peer{StoreId: 1, Id: 1})

	testCases := []struct {
		storeID     uint64
		regionCount int
		labels      map[string]string
		sourceRes   plan.StatusCode
		targetRes   plan.StatusCode
	}{
		{1, 1, map[string]string{"zone": "z1"}, plan.StatusOK, plan.StatusOK},
		{2, 1, map[string]string{"zone": "z1"}, plan.StatusOK, plan.StatusOK},
		// store 3 and store 1 is the peers of this region, so it will allow transferring leader to store 3.
		{3, 1, map[string]string{"zone": "z2"}, plan.StatusOK, plan.StatusOK},
		// the labels of store 4 and store 3 are same, so the isolation score will decrease.
		{4, 1, map[string]string{"zone": "z2"}, plan.StatusOK, plan.StatusStoreNotMatchRule},
		// store 5 and store 1 is the peers of this region, so it will allow transferring leader to store 3.
		{5, 1, map[string]string{"zone": "z3"}, plan.StatusOK, plan.StatusOK},
		{6, 1, map[string]string{"zone": "z4"}, plan.StatusOK, plan.StatusOK},
		// store 7 and store 1 is the peers of this region, but it's a witness, so it won't allow transferring leader to store 7.
		{7, 1, map[string]string{"zone": "z2"}, plan.StatusOK, plan.StatusStoreNotMatchRule},
	}
	// Init cluster
	for _, testCase := range testCases {
		testCluster.AddLabelsStore(testCase.storeID, testCase.regionCount, testCase.labels)
	}
	for _, testCase := range testCases {
		filter := newRuleFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1)
		re.Equal(testCase.sourceRes, filter.Source(testCluster.GetSharedConfig(), testCluster.GetStore(testCase.storeID)).StatusCode)
		re.Equal(testCase.targetRes, filter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(testCase.storeID)).StatusCode)
		leaderFilter := newRuleLeaderFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1, true)
		re.Equal(testCase.targetRes, leaderFilter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(testCase.storeID)).StatusCode)
	}

	// store-6 is not exist in the peers, so it will not allow transferring leader to store 6.
	leaderFilter := newRuleLeaderFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1, false)
	re.False(leaderFilter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(6)).IsOK())
}

func TestRuleFitFilterWithPlacementRule(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetEnablePlacementRules(true)
	ruleManager, basic := testCluster.RuleManager, testCluster.GetBasicCluster()
	setRules := func(rules ...*placement.Rule) {
		t.Helper()
		for i, rule := range rules {
			ordered := *rule
			ordered.ID, ordered.Index = strconv.Itoa(i), i
			rules[i] = &ordered
		}
		re.NoError(ruleManager.SetGroupBundle(placement.GroupBundle{ID: placement.DefaultGroupID, Rules: rules}))
	}
	rule := func(role placement.PeerRoleType, count int, key string, values ...string) *placement.Rule {
		return &placement.Rule{Role: role, Count: count,
			LabelConstraints: []placement.LabelConstraint{{Key: key, Op: placement.In, Values: values}}}
	}
	stores := []struct {
		storeID     uint64
		regionCount int
		labels      map[string]string
	}{
		{1, 1, map[string]string{"dc": "dc1", "zone": "z1", "host": "h1"}},
		{2, 1, map[string]string{"dc": "dc1", "zone": "z2", "host": "h2"}},
		{3, 1, map[string]string{"dc": "dc1", "zone": "z3", "host": "h3"}},
		{4, 1, map[string]string{"dc": "dc1", "zone": "z4", "host": "h4"}},
		{5, 1, map[string]string{"dc": "dc2", "zone": "z5", "host": "h5"}},
		{6, 1, map[string]string{"dc": "dc2", "zone": "z6", "host": "h6"}},
		{7, 1, map[string]string{"dc": "dc2", "zone": "z5", "host": "h7", "rack": "2"}},
	}
	for _, store := range stores {
		testCluster.AddLabelsStore(store.storeID, store.regionCount, store.labels)
	}
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3},
		{StoreId: 5, Id: 4},
		{StoreId: 6, Id: 5},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	baseRegion := region.Clone(core.WithRemoveStorePeer(5), core.WithRemoveStorePeer(6))
	fourPeers := testCluster.MockRegionInfo(2, 1, []uint64{2, 3, 4}, nil, nil)
	store, fit := testCluster.GetStore, ruleManager.FitRegionWithoutCache
	checkTarget := func(region *core.RegionInfo, target uint64, move bool, want plan.StatusCode) {
		t.Helper()
		safeguard := NewPlacementLeaderSafeguard("", opt, basic, ruleManager, region, store(region.GetLeader().GetStoreId()), move)
		re.Equal(want, safeguard.Target(opt, store(target)).StatusCode)
	}
	const reject plan.StatusCode = plan.StatusStoreNotMatchRule
	leader := &placement.Rule{Role: placement.Leader, Count: 1}
	follower := &placement.Rule{Role: placement.Follower, Count: 1}

	dcVoters := rule(placement.Voter, 2, "dc", "dc2")
	dcVoters.LocationLabels, dcVoters.IsolationLevel = []string{"dc", "zone", "host"}, "dc"
	setRules(rule(placement.Leader, 1, "dc", "dc1"), rule(placement.Voter, 2, "dc", "dc1"), dcVoters)
	re.False(fit(basic, region).RuleFits[2].IsIsolationSatisfied())
	checkTarget(region, 6, true, reject)
	checkTarget(region, 2, false, plan.StatusOK)

	setRules(&placement.Rule{Role: placement.Voter, Count: 4, LocationLabels: []string{"dc", "zone"}, IsolationLevel: "zone"})
	moveRegion := region.Clone(core.WithRemoveStorePeer(6))
	re.True(fit(basic, moveRegion).RuleFits[0].IsIsolationSatisfied())
	checkTarget(moveRegion, 6, true, plan.StatusOK)
	checkTarget(moveRegion, 7, true, reject)

	setRules(&placement.Rule{Role: placement.Voter, Count: 2, LocationLabels: []string{"zone", "rack"}, IsolationLevel: "rack"})
	rackStatus := func(source, target uint64) plan.StatusCode {
		region := testCluster.MockRegionInfo(3, 6, []uint64{source}, nil, nil)
		return NewPlacementSafeguard("", opt, basic, ruleManager, region, store(source), nil).Target(opt, store(target)).StatusCode
	}
	re.Equal(plan.StatusOK, rackStatus(5, 7))
	re.Equal(reject, rackStatus(7, 5))

	setRules(rule(placement.Voter, 1, "host", "h3"), leader, &placement.Rule{Role: placement.Voter, Count: 1})
	ordered := baseRegion.Clone(core.WithLeader(baseRegion.GetStorePeer(2)))
	for _, move := range []bool{false, true} {
		checkTarget(ordered, 1, move, plan.StatusOK)
		checkTarget(ordered, 3, move, reject)
	}
	checkTarget(ordered, 4, false, reject)
	checkTarget(ordered, 4, true, plan.StatusOK)

	orphan := fourPeers.GetStorePeer(4)
	promoted := fourPeers.Clone(core.WithLeader(orphan))
	voterOn2Or4 := rule(placement.Voter, 1, "host", "h2", "h4")
	followerOn3 := rule(placement.Follower, 1, "host", "h3")
	for _, rules := range [][]*placement.Rule{
		{rule(placement.Voter, 1, "host", "h1"), voterOn2Or4, followerOn3},
		{rule(placement.Voter, 3, "host", "h1", "h2", "h3")},
	} {
		setRules(rules...)
		re.Equal([]*metapb.Peer{orphan}, fit(basic, promoted).OrphanPeers)
		checkTarget(fourPeers, 4, false, reject)
	}
	checkTarget(promoted, 2, false, plan.StatusOK)
	setRules(rule(placement.Leader, 1, "host", "h7"), rule(placement.Voter, 2, "host", "h7"))
	for _, region := range []*core.RegionInfo{fourPeers, promoted} {
		re.ElementsMatch(region.GetPeers(), fit(basic, region).OrphanPeers)
	}
	checkTarget(fourPeers, 4, false, plan.StatusOK)

	setRules(rule(placement.Leader, 1, "host", "h1", "h4"), voterOn2Or4, followerOn3)
	re.Equal([]*metapb.Peer{orphan}, fit(basic, fourPeers).OrphanPeers)
	re.Equal([]*metapb.Peer{orphan}, fit(basic, promoted).RuleFits[0].Peers)
	checkTarget(fourPeers, 4, false, plan.StatusOK)
	healthy := store(4)
	for _, unhealthy := range []core.StoreCreateOption{
		core.SetStoreState(metapb.StoreState_Offline, false),
		core.SetLastHeartbeatTS(time.Now().Add(-time.Minute)),
	} {
		testCluster.PutStore(healthy.Clone(unhealthy))
		checkTarget(fourPeers, 4, false, reject)
	}
	testCluster.PutStore(healthy)
	checkTarget(fourPeers.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: orphan}})), 4, false, reject)
	checkTarget(fourPeers.Clone(core.WithPendingPeers([]*metapb.Peer{orphan})), 4, false, reject)

	source := store(1)
	testCluster.SetStoreOffline(1)
	re.True(store(1).IsRemoving())
	re.False(store(1).IsDisconnected())
	setRules(leader, &placement.Rule{Role: placement.Follower, Count: 2})
	re.True(fit(basic, baseRegion.Clone(core.WithLeader(baseRegion.GetStorePeer(2)))).IsSatisfied())
	checkTarget(baseRegion, 2, false, plan.StatusOK)
	setRules(leader, rule(placement.Follower, 1, "host", "h1", "h2"), rule(placement.Follower, 1, "host", "h2", "h3"))
	before, after := fit(basic, baseRegion), fit(basic, baseRegion.Clone(core.WithLeader(baseRegion.GetStorePeer(3))))
	re.True(before.IsSatisfied())
	re.True(after.IsSatisfied())
	for i, id := range []uint64{3, 1, 2} {
		re.Equal([]*metapb.Peer{baseRegion.GetStorePeer(uint64(i + 1))}, before.RuleFits[i].Peers)
		re.Equal([]*metapb.Peer{baseRegion.GetStorePeer(id)}, after.RuleFits[i].Peers)
	}
	checkTarget(baseRegion, 3, false, plan.StatusOK)
	testCluster.PutStore(source)

	testCluster.SetEnableWitness(true)
	testCluster.SetPlacementRulesCacheEnabled(true)
	testCluster.UpdateWitnessCount(3, 2)
	setRules(leader, follower, &placement.Rule{Role: placement.Follower, Count: 1, IsWitness: true})
	witness := baseRegion.Clone(core.WithWitness(baseRegion.GetStorePeer(3).GetId()), core.SetRegionConfVer(1))
	testCluster.PutRegion(witness)
	cached := ruleManager.FitRegion(basic, witness)
	re.True(cached.IsSatisfied())
	ruleManager.SetRegionFitCache(basic, witness, cached)
	for range 12 {
		cached = ruleManager.FitRegion(basic, witness)
	}
	re.Equal(2, cached.RuleFits[2].WitnessScore)
	testCluster.UpdateWitnessCount(3, 9)
	re.Same(cached, ruleManager.FitRegion(basic, witness))
	re.Equal(9, fit(basic, witness).RuleFits[2].WitnessScore)
	safeguard := NewPlacementLeaderSafeguardWithFit("", opt, basic, ruleManager, witness, store(1), cached, false)
	re.Equal(plan.StatusOK, safeguard.Target(opt, store(2)).StatusCode)
}

func TestSendStateFilter(t *testing.T) {
	re := require.New(t)
	store := core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.SetStoreLimit(storelimit.NewSlidingWindows()))
	region := core.NewTestRegionInfo(1, 1, []byte(""), []byte(""))
	snapshotFilter := NewSnapshotSendFilter([]*core.StoreInfo{store}, constant.Medium)
	re.NotNil(SelectOneRegion([]*core.RegionInfo{region}, nil, snapshotFilter))
	re.True(store.GetStoreLimit().Take(1000, storelimit.SendSnapshot, constant.Medium))
	re.True(store.GetStoreLimit().Take(1000, storelimit.SendSnapshot, constant.Medium))
	snapshotFilter = NewSnapshotSendFilter([]*core.StoreInfo{store}, constant.Medium)
	re.Nil(SelectOneRegion([]*core.RegionInfo{region}, nil, snapshotFilter))
}

func TestStoreStateFilter(t *testing.T) {
	re := require.New(t)
	filters := []Filter{
		&StoreStateFilter{TransferLeader: true},
		&StoreStateFilter{MoveRegion: true},
		&StoreStateFilter{TransferLeader: true, MoveRegion: true},
		&StoreStateFilter{MoveRegion: true, AllowTemporaryStates: true},
		&StoreStateFilter{TransferLeader: true, AllowTemporaryStates: true},
		&StoreStateFilter{TransferLeader: true, OperatorLevel: constant.Urgent},
	}
	opt := mockconfig.NewTestOptions()
	store := core.NewStoreInfoWithLabel(1, map[string]string{})

	type testCase struct {
		filterIdx int
		sourceRes plan.StatusCode
		targetRes plan.StatusCode
	}

	check := func(store *core.StoreInfo, testCases []testCase) {
		for _, testCase := range testCases {
			re.Equal(testCase.sourceRes, filters[testCase.filterIdx].Source(opt, store).StatusCode)
			re.Equal(testCase.targetRes, filters[testCase.filterIdx].Target(opt, store).StatusCode)
		}
	}

	store = store.Clone(core.SetLastHeartbeatTS(time.Now()))
	testCases := []testCase{
		{2, plan.StatusOK, plan.StatusOK},
	}
	check(store, testCases)

	limiter := storelimit.NewStoreRateLimit(0.000001)
	limitedStore := store.Clone(core.SetStoreLimit(limiter))
	// Selection observes the budget without reserving it.
	for range 2 {
		check(limitedStore, []testCase{{0, plan.StatusOK, plan.StatusOK}})
	}
	re.True(limiter.Take(storelimit.RegionInfluence[storelimit.TransferLeaderIn], storelimit.TransferLeaderIn, constant.Medium))
	check(limitedStore, []testCase{
		{0, plan.StatusOK, plan.StatusStoreTransferLeaderInLimitThrottled},
		{1, plan.StatusOK, plan.StatusOK},
		{2, plan.StatusOK, plan.StatusStoreTransferLeaderInLimitThrottled},
		{4, plan.StatusOK, plan.StatusOK},
		{5, plan.StatusOK, plan.StatusStoreTransferLeaderInLimitThrottled},
	})
	re.Equal("store-state-exceed-transfer-leader-in-limit-filter", filters[0].Type().String())

	// Disconnected
	store = store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-5 * time.Minute)))
	testCases = []testCase{
		{0, plan.StatusStoreDisconnected, plan.StatusStoreDisconnected},
		{1, plan.StatusOK, plan.StatusStoreDisconnected},
		{2, plan.StatusStoreDisconnected, plan.StatusStoreDisconnected},
		{3, plan.StatusOK, plan.StatusOK},
	}
	check(store, testCases)

	// Busy
	store = store.Clone(core.SetLastHeartbeatTS(time.Now())).
		Clone(core.SetStoreStats(&pdpb.StoreStats{IsBusy: true}))
	testCases = []testCase{
		{0, plan.StatusOK, plan.StatusStoreBusy},
		{1, plan.StatusStoreBusy, plan.StatusStoreBusy},
		{2, plan.StatusStoreBusy, plan.StatusStoreBusy},
		{3, plan.StatusOK, plan.StatusOK},
	}
	check(store, testCases)

	// Removed
	store = store.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	testCases = []testCase{
		{0, plan.StatusStoreRemoved, plan.StatusStoreRemoved},
		{1, plan.StatusStoreBusy, plan.StatusStoreRemoved},
		{2, plan.StatusStoreRemoved, plan.StatusStoreRemoved},
		{3, plan.StatusOK, plan.StatusStoreRemoved},
	}
	check(store, testCases)
}

func TestHotRegionEvictedTargetFilter(t *testing.T) {
	re := require.New(t)
	filter := NewHotRegionEvictedTargetFilter("")
	opt := mockconfig.NewTestOptions()

	testCases := []struct {
		name      string
		store     *core.StoreInfo
		targetRes plan.StatusCode
	}{
		{name: "normal", store: core.NewStoreInfoWithLabel(1, map[string]string{}), targetRes: plan.StatusOK},
		{name: "slow-store", store: core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.SlowStoreEvicted()), targetRes: plan.StatusStoreRejectLeader},
		{name: "stopping-store", store: core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.StoppingStoreEvicted()), targetRes: plan.StatusStoreRejectLeader},
		{name: "slow-trend", store: core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.SlowTrendEvicted()), targetRes: plan.StatusStoreRejectLeader},
	}

	for _, testCase := range testCases {
		re.Equal(plan.StatusOK, filter.Source(opt, testCase.store).StatusCode, testCase.name)
		re.Equal(testCase.targetRes, filter.Target(opt, testCase.store).StatusCode, testCase.name)
	}
}

func TestStoreStateFilterReason(t *testing.T) {
	re := require.New(t)
	filters := []Filter{
		&StoreStateFilter{TransferLeader: true},
		&StoreStateFilter{MoveRegion: true},
		&StoreStateFilter{TransferLeader: true, MoveRegion: true},
		&StoreStateFilter{MoveRegion: true, AllowTemporaryStates: true},
	}
	opt := mockconfig.NewTestOptions()
	store := core.NewStoreInfoWithLabel(1, map[string]string{})

	type testCase struct {
		filterIdx    int
		sourceReason string
		targetReason string
	}

	check := func(store *core.StoreInfo, testCases []testCase) {
		for _, testCase := range testCases {
			filters[testCase.filterIdx].Source(opt, store)
			re.Equal(testCase.sourceReason, filters[testCase.filterIdx].(*StoreStateFilter).Reason.String())
			filters[testCase.filterIdx].Target(opt, store)
			re.Equal(testCase.targetReason, filters[testCase.filterIdx].(*StoreStateFilter).Reason.String())
		}
	}

	// No reason caught
	store = store.Clone(core.SetLastHeartbeatTS(time.Now()))
	testCases := []testCase{
		{2, "store-state-ok-filter", "store-state-ok-filter"},
	}
	check(store, testCases)

	// Disconnected
	store = store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-5 * time.Minute)))
	testCases = []testCase{
		{0, "store-state-disconnect-filter", "store-state-disconnect-filter"},
		{1, "store-state-ok-filter", "store-state-disconnect-filter"},
		{2, "store-state-disconnect-filter", "store-state-disconnect-filter"},
		{3, "store-state-ok-filter", "store-state-ok-filter"},
	}
	check(store, testCases)

	// Busy
	store = store.Clone(core.SetLastHeartbeatTS(time.Now())).
		Clone(core.SetStoreStats(&pdpb.StoreStats{IsBusy: true}))
	testCases = []testCase{
		{0, "store-state-ok-filter", "store-state-busy-filter"},
		{1, "store-state-busy-filter", "store-state-busy-filter"},
		{2, "store-state-busy-filter", "store-state-busy-filter"},
		{3, "store-state-ok-filter", "store-state-ok-filter"},
	}
	check(store, testCases)
}

func TestIsolationFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone", "rack", "host"})
	allStores := []struct {
		storeID     uint64
		regionCount int
		labels      map[string]string
	}{
		{1, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"}},
		{2, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"}},
		{3, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h2"}},
		{4, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"}},
		{5, 1, map[string]string{"zone": "z1", "rack": "r3", "host": "h1"}},
		{6, 1, map[string]string{"zone": "z2", "rack": "r1", "host": "h1"}},
		{7, 1, map[string]string{"zone": "z3", "rack": "r3", "host": "h1"}},
	}
	for _, store := range allStores {
		testCluster.AddLabelsStore(store.storeID, store.regionCount, store.labels)
	}

	testCases := []struct {
		region         *core.RegionInfo
		isolationLevel string
		sourceRes      []plan.StatusCode
		targetRes      []plan.StatusCode
	}{
		{
			core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 6},
			}}, &metapb.Peer{StoreId: 1, Id: 1}),
			"zone",
			[]plan.StatusCode{plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK},
			[]plan.StatusCode{plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusOK},
		},
		{
			core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 4},
				{Id: 3, StoreId: 7},
			}}, &metapb.Peer{StoreId: 1, Id: 1}),
			"rack",
			[]plan.StatusCode{plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK},
			[]plan.StatusCode{plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusOK, plan.StatusOK, plan.StatusStoreNotMatchIsolation},
		},
		{
			core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 4},
				{Id: 3, StoreId: 6},
			}}, &metapb.Peer{StoreId: 1, Id: 1}),
			"host",
			[]plan.StatusCode{plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK},
			[]plan.StatusCode{plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusOK, plan.StatusStoreNotMatchIsolation, plan.StatusOK, plan.StatusStoreNotMatchIsolation, plan.StatusOK},
		},
	}

	for _, testCase := range testCases {
		filter := NewIsolationFilter("", testCase.isolationLevel, testCluster.GetLocationLabels(), testCluster.GetRegionStores(testCase.region))
		for idx, store := range allStores {
			re.Equal(testCase.sourceRes[idx], filter.Source(testCluster.GetSharedConfig(), testCluster.GetStore(store.storeID)).StatusCode)
			re.Equal(testCase.targetRes[idx], filter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(store.storeID)).StatusCode)
		}
	}
}

func TestIsolationFilterCaseInsensitive(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone", "host"})
	testCluster.AddLabelsStore(1, 1, map[string]string{"zone": "Z1", "host": "h1"})
	testCluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "host": "h2"})
	testCluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2", "host": "H1"})
	testCluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2", "host": "h2"})
	testCluster.AddLabelsStore(5, 1, map[string]string{"zone": "Z2", "host": "h1"})

	regionStores := []*core.StoreInfo{testCluster.GetStore(1)}
	conf := testCluster.GetSharedConfig()
	zoneFilter := NewIsolationFilter("", "zone", testCluster.GetLocationLabels(), regionStores)
	re.False(zoneFilter.Target(conf, testCluster.GetStore(2)).IsOK())
	re.True(zoneFilter.Target(conf, testCluster.GetStore(3)).IsOK())

	regionStores = []*core.StoreInfo{testCluster.GetStore(3)}
	hostFilter := NewIsolationFilter("", "host", testCluster.GetLocationLabels(), regionStores)
	re.False(hostFilter.Target(conf, testCluster.GetStore(5)).IsOK())
	re.True(hostFilter.Target(conf, testCluster.GetStore(4)).IsOK())
}

func TestPlacementGuard(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone"})
	testCluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	testCluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1"})
	testCluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2"})
	testCluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2"})
	testCluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3"})
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 3, Id: 3},
		{StoreId: 5, Id: 5},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	store := testCluster.GetStore(1)

	re.IsType(NewLocationSafeguard("", []string{"zone"}, testCluster.GetRegionStores(region), store),
		NewPlacementSafeguard("", testCluster.GetSharedConfig(), testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, store, nil))
	testCluster.SetEnablePlacementRules(true)
	re.IsType(newRuleFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1),
		NewPlacementSafeguard("", testCluster.GetSharedConfig(), testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, store, nil))
}

func TestSpecialUseFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)

	testCases := []struct {
		label     map[string]string
		allowUse  []string
		sourceRes plan.StatusCode
		targetRes plan.StatusCode
	}{
		{nil, []string{""}, plan.StatusOK, plan.StatusOK},
		{map[string]string{SpecialUseKey: SpecialUseHotRegion}, []string{""}, plan.StatusStoreNotMatchRule, plan.StatusStoreNotMatchRule},
		{map[string]string{SpecialUseKey: SpecialUseReserved}, []string{""}, plan.StatusStoreNotMatchRule, plan.StatusStoreNotMatchRule},
		{map[string]string{SpecialUseKey: SpecialUseReserved}, []string{SpecialUseReserved}, plan.StatusOK, plan.StatusOK},
		{map[string]string{core.EngineKey: core.EngineTiFlash}, []string{""}, plan.StatusOK, plan.StatusOK},
		{map[string]string{core.EngineKey: core.EngineTiKV}, []string{""}, plan.StatusOK, plan.StatusOK},
	}
	for _, testCase := range testCases {
		store := core.NewStoreInfoWithLabel(1, testCase.label)
		store = store.Clone(core.SetStoreStats(&pdpb.StoreStats{StoreId: 1, Capacity: 100 * units.GiB, Available: 100 * units.GiB}))
		filter := NewSpecialUseFilter("", testCase.allowUse...)
		re.Equal(testCase.sourceRes, filter.Source(testCluster.GetSharedConfig(), store).StatusCode)
		re.Equal(testCase.targetRes, filter.Target(testCluster.GetSharedConfig(), store).StatusCode)
	}
}

func TestSpecialEngine(t *testing.T) {
	re := require.New(t)
	tiflash := core.NewStoreInfoWithLabel(1, map[string]string{core.EngineKey: core.EngineTiFlash})
	tikv := core.NewStoreInfoWithLabel(2, map[string]string{core.EngineKey: core.EngineTiKV})
	re.True(SpecialEngines.MatchStore(tiflash))
	re.False(SpecialEngines.MatchStore(tikv))
	re.True(NotSpecialEngines.MatchStore(tikv))
	re.False(NotSpecialEngines.MatchStore(tiflash))
}

func BenchmarkCloneRegionTest(b *testing.B) {
	epoch := &metapb.RegionEpoch{
		ConfVer: 1,
		Version: 1,
	}
	region := core.NewRegionInfo(
		&metapb.Region{
			Id:       4,
			StartKey: []byte("x"),
			EndKey:   []byte(""),
			Peers: []*metapb.Peer{
				{Id: 108, StoreId: 4},
			},
			RegionEpoch: epoch,
		},
		&metapb.Peer{Id: 108, StoreId: 4},
		core.SetApproximateSize(50),
		core.SetApproximateKeys(20),
	)

	for b.Loop() {
		_ = createRegionForRuleFit(region.GetStartKey(), region.GetEndKey(), region.GetPeers(), region.GetLeader())
	}
}
