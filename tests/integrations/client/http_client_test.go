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

package client_test

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pdClient "github.com/tikv/pd/client"
	pd "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/pkg/retry"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

type httpClientTestSuite struct {
	suite.Suite
	// 1. Using `NewClient` will create a `DefaultPDServiceDiscovery` internal.
	// 2. Using `NewClientWithServiceDiscovery` will need a `PDServiceDiscovery` to be passed in.
	withServiceDiscovery   bool
	ctx                    context.Context
	cancelFunc             context.CancelFunc
	cluster                *tests.TestCluster
	endpoints              []string
	client                 pd.Client
	serviceDiscoveryClient pdClient.Client
}

func TestHTTPClientTestSuite(t *testing.T) {
	suite.Run(t, &httpClientTestSuite{
		withServiceDiscovery: false,
	})
}

func TestHTTPClientTestSuiteWithServiceDiscovery(t *testing.T) {
	suite.Run(t, &httpClientTestSuite{
		withServiceDiscovery: true,
	})
}

func (suite *httpClientTestSuite) SetupSuite() {
	re := suite.Require()
	// Initialize client metrics before background discovery can observe them.
	metrics.InitAndRegisterMetrics(nil)
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	suite.ctx, suite.cancelFunc = context.WithCancel(context.Background())

	cluster, err := tests.NewTestCluster(suite.ctx, 2, func(conf *config.Config, _ string) {
		conf.Schedule.AffinityScheduleLimit = 4
	})
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	leader := cluster.WaitLeader()
	re.NotEmpty(leader)
	leaderServer := cluster.GetLeaderServer()

	err = leaderServer.BootstrapCluster()
	// Add 2 more stores to the cluster.
	for i := 2; i <= 4; i++ {
		tests.MustPutStore(re, cluster, &metapb.Store{
			Id:            uint64(i),
			State:         metapb.StoreState_Up,
			NodeState:     metapb.NodeState_Serving,
			LastHeartbeat: time.Now().UnixNano(),
		})
	}
	re.NoError(err)
	for _, region := range []*core.RegionInfo{
		core.NewTestRegionInfo(10, 1, []byte("a1"), []byte("a2")),
		core.NewTestRegionInfo(11, 1, []byte("a2"), []byte("a3")),
		core.NewTestRegionInfo(12, 1, []byte("a3"), []byte("a4")),
	} {
		err := leaderServer.GetRaftCluster().HandleRegionHeartbeat(region)
		re.NoError(err)
	}
	var (
		testServers = cluster.GetServers()
		endpoints   = make([]string, 0, len(testServers))
	)
	for _, s := range testServers {
		addr := s.GetConfig().AdvertiseClientUrls
		url, err := url.Parse(addr)
		re.NoError(err)
		endpoints = append(endpoints, url.Host)
	}
	suite.endpoints = endpoints
	suite.cluster = cluster

	if suite.withServiceDiscovery {
		// Run test with specific service discovery.
		cli := setupCli(suite.ctx, re, suite.endpoints)
		suite.serviceDiscoveryClient = cli
		sd := cli.GetServiceDiscovery()
		suite.client = pd.NewClientWithServiceDiscovery("pd-http-client-it-grpc", sd)
	} else {
		// Run test with default service discovery.
		suite.client = pd.NewClient("pd-http-client-it-http", suite.endpoints)
	}
}

func (suite *httpClientTestSuite) TearDownSuite() {
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	suite.cancelFunc()
	suite.client.Close()
	if suite.serviceDiscoveryClient != nil {
		suite.serviceDiscoveryClient.Close()
	}
	suite.cluster.Destroy()
}

func (suite *httpClientTestSuite) TestMeta() {
	re := suite.Require()
	client, ctx := suite.client, suite.ctx
	replicateConfig, err := client.GetReplicateConfig(ctx)
	re.NoError(err)
	re.Equal(3.0, replicateConfig["max-replicas"])
	byID, err := client.GetRegionByID(ctx, 10)
	re.NoError(err)
	byKey, err := client.GetRegionByKey(ctx, []byte("a2"))
	re.NoError(err)
	keys := []string{"a1", "a2", "a3"}
	for i, region := range []*pd.RegionInfo{byID, byKey} {
		re.Equal(int64(10+i), region.ID)
		re.Equal(core.HexRegionKeyStr([]byte(keys[i])), region.StartKey)
		re.Equal(core.HexRegionKeyStr([]byte(keys[i+1])), region.EndKey)
	}
	keyRange := pd.NewKeyRange([]byte("a1"), []byte("a3"))
	regions, err := client.GetRegions(ctx)
	re.NoError(err)
	byStore, err := client.GetRegionsByStoreID(ctx, 1)
	re.NoError(err)
	empty, err := client.GetEmptyRegions(ctx)
	re.NoError(err)
	for _, response := range []*pd.RegionsInfo{regions, byStore, empty} {
		re.Equal(int64(3), response.Count)
		re.Len(response.Regions, 3)
	}
	for _, tc := range []struct {
		start, end string
		limit      int
		count      int
	}{
		{start: "a1", end: "a3", limit: -1, count: 2},
		{start: "a", end: "a1", limit: 100},
		{start: "a1", end: "a3", limit: 100, count: 2},
		{start: "a2", end: "b", limit: 100, count: 2},
		{limit: 100, count: 3},
	} {
		got, err := client.GetRegionsByKeyRange(ctx, pd.NewKeyRange([]byte(tc.start), []byte(tc.end)), tc.limit)
		re.NoError(err, "%+v", tc)
		re.Equal(int64(tc.count), got.Count, "%+v", tc)
		re.Len(got.Regions, tc.count, "%+v", tc)
	}
	state, err := client.GetRegionsReplicatedStateByKeyRange(ctx, keyRange)
	re.NoError(err)
	re.Equal("INPROGRESS", state)
	stats, err := client.GetRegionStatusByKeyRange(ctx, keyRange, false)
	re.NoError(err)
	re.Positive(stats.Count)
	re.NotEmpty(stats.StoreLeaderCount)
	stats, err = client.GetRegionStatusByKeyRange(ctx, keyRange, true)
	re.NoError(err)
	re.Positive(stats.Count)
	re.Empty(stats.StoreLeaderCount)
	for _, getHot := range []func(context.Context) (*pd.StoreHotPeersInfos, error){client.GetHotReadRegions, client.GetHotWriteRegions} {
		got, err := getHot(ctx)
		re.NoError(err)
		re.Len(got.AsPeer, 4)
		re.Len(got.AsLeader, 4)
	}
	distribution, err := client.GetRegionDistributionByKeyRange(ctx, keyRange, "tikv")
	re.NoError(err)
	re.Len(distribution.RegionDistributions, 4)
	sort.Slice(distribution.RegionDistributions, func(i, j int) bool {
		return distribution.RegionDistributions[i].StoreID < distribution.RegionDistributions[j].StoreID
	})
	re.Equal(2, distribution.RegionDistributions[0].RegionLeaderCount)
	re.Equal(2, distribution.RegionDistributions[0].RegionPeerCount)
	history, err := client.GetHistoryHotRegions(ctx, &pd.HistoryHotRegionsRequest{EndTime: time.Now().AddDate(0, 0, 1).UnixMilli()})
	re.NoError(err)
	re.Empty(history.HistoryHotRegion)
	stores, err := client.GetStores(ctx)
	re.NoError(err)
	re.Equal(4, stores.Count)
	re.Len(stores.Stores, 4)
	storeID := uint64(stores.Stores[0].Store.ID)
	store, err := client.GetStore(ctx, storeID)
	re.NoError(err)
	re.EqualValues(storeID, store.Store.ID)
	version, err := client.GetClusterVersion(ctx)
	re.NoError(err)
	re.Equal("1.0.0", version)
	re.NoError(client.DeleteStore(ctx, 2))
	store, err = client.GetStore(ctx, 2)
	re.NoError(err)
	re.Equal(int64(metapb.StoreState_Offline), store.Store.State)
}

func (suite *httpClientTestSuite) TestGetMinResolvedTSByStoresIDs() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	testMinResolvedTS := tsoutil.TimeToTS(time.Now())
	raftCluster := suite.cluster.GetLeaderServer().GetRaftCluster()
	err := raftCluster.SetMinResolvedTS(1, testMinResolvedTS)
	re.NoError(err)
	// Make sure the min resolved TS is updated.
	testutil.Eventually(re, func() bool {
		minResolvedTS, _ := raftCluster.CheckAndUpdateMinResolvedTS()
		return minResolvedTS == testMinResolvedTS
	})
	// Wait for the cluster-level min resolved TS to be initialized.
	minResolvedTS, storeMinResolvedTSMap, err := client.GetMinResolvedTSByStoresIDs(ctx, nil)
	re.NoError(err)
	re.Equal(testMinResolvedTS, minResolvedTS)
	re.Empty(storeMinResolvedTSMap)
	// Get the store-level min resolved TS.
	minResolvedTS, storeMinResolvedTSMap, err = client.GetMinResolvedTSByStoresIDs(ctx, []uint64{1})
	re.NoError(err)
	re.Equal(testMinResolvedTS, minResolvedTS)
	re.Len(storeMinResolvedTSMap, 1)
	re.Equal(minResolvedTS, storeMinResolvedTSMap[1])
	// Get the store-level min resolved TS with an invalid store ID.
	minResolvedTS, storeMinResolvedTSMap, err = client.GetMinResolvedTSByStoresIDs(ctx, []uint64{1, 2})
	re.NoError(err)
	re.Equal(testMinResolvedTS, minResolvedTS)
	re.Len(storeMinResolvedTSMap, 2)
	re.Equal(minResolvedTS, storeMinResolvedTSMap[1])
	re.Equal(uint64(math.MaxUint64), storeMinResolvedTSMap[2])
}

func (suite *httpClientTestSuite) TestRule() {
	re := suite.Require()
	client, ctx := suite.client, suite.ctx
	const group = placement.DefaultGroupID
	bundles, err := client.GetAllPlacementRuleBundles(ctx)
	re.NoError(err)
	re.Len(bundles, 1)
	re.Equal(group, bundles[0].ID)
	defaultRule := &pd.Rule{GroupID: group, ID: placement.DefaultRuleID, Role: pd.Voter, Count: 3, StartKey: []byte{}, EndKey: []byte{}}
	re.Equal(bundles[0], suite.checkRuleResult(defaultRule, 1, true))

	testRule := &pd.Rule{GroupID: group, ID: "test", Role: pd.Voter, Count: 3, StartKey: []byte{}, EndKey: []byte{}}
	testBundle := []*pd.GroupBundle{{ID: group, Rules: []*pd.Rule{testRule}}}
	for _, tc := range []struct {
		name   string
		mutate func() error
		count  int
		exists bool
	}{
		{name: "set rule", mutate: func() error { return client.SetPlacementRule(ctx, testRule) }, count: 2, exists: true},
		{name: "delete rule", mutate: func() error { return client.DeletePlacementRule(ctx, group, testRule.ID) }, count: 1},
		{name: "batch add", mutate: func() error {
			return client.SetPlacementRuleInBatch(ctx, []*pd.RuleOp{{Rule: testRule, Action: pd.RuleOpAdd}})
		}, count: 2, exists: true},
		{name: "batch delete", mutate: func() error {
			return client.SetPlacementRuleInBatch(ctx, []*pd.RuleOp{{Rule: testRule, Action: pd.RuleOpDel}})
		}, count: 1},
		{name: "set bundles", mutate: func() error { return client.SetPlacementRuleBundles(ctx, testBundle, true) }, count: 1, exists: true},
	} {
		re.NoError(tc.mutate(), tc.name)
		suite.checkRuleResult(testRule, tc.count, tc.exists)
	}

	groups, err := client.GetAllPlacementRuleGroups(ctx)
	re.NoError(err)
	re.Len(groups, 1)
	re.Equal(group, groups[0].ID)
	got, err := client.GetPlacementRuleGroupByID(ctx, group)
	re.NoError(err)
	re.Equal(groups[0], got)
	testGroup := &pd.RuleGroup{ID: "test-group", Index: 1, Override: true}
	re.NoError(client.SetPlacementRuleGroup(ctx, testGroup))
	got, err = client.GetPlacementRuleGroupByID(ctx, testGroup.ID)
	re.NoError(err)
	re.Equal(testGroup, got)
	re.NoError(client.DeletePlacementRuleGroupByID(ctx, testGroup.ID))
	got, err = client.GetPlacementRuleGroupByID(ctx, testGroup.ID)
	re.ErrorContains(err, http.StatusText(http.StatusNotFound))
	re.Empty(got)

	testRule.Count, testRule.StartKey = 5, []byte("a1")
	re.NoError(client.SetPlacementRule(ctx, testRule))
	suite.checkRuleResult(testRule, 1, true)

	// Rule validation and reads should use the current leader's store labels after a transfer.
	suite.transferLeader(ctx, re)
	readonly := &pd.Rule{
		GroupID: "test-transfer-leader", ID: "readonly", Role: pd.Voter, Count: 3,
		StartKey: []byte{}, EndKey: []byte{},
		LabelConstraints: []pd.LabelConstraint{{Key: "$mode", Op: pd.In, Values: []string{"readonly"}}},
	}
	readonlyBundle := []*pd.GroupBundle{{ID: readonly.GroupID, Rules: []*pd.Rule{readonly}}}
	err = client.SetPlacementRuleBundles(ctx, readonlyBundle, true)
	re.ErrorContains(err, "invalid rule content, rule 'readonly' from rule group 'test-transfer-leader' can not match any store")
	storeID := suite.setStoreLabels(ctx, re, map[string]string{"$mode": "readonly"})
	re.NoError(client.SetPlacementRuleBundles(ctx, readonlyBundle, true))
	suite.checkRuleResult(readonly, 1, true)
	suite.transferLeader(ctx, re)
	suite.checkRuleResult(readonly, 1, true)
	re.NoError(client.DeleteStoreLabel(ctx, storeID, "$mode"))
	store, err := client.GetStore(ctx, uint64(storeID))
	re.NoError(err)
	re.Empty(store.Store.Labels)
}

func (suite *httpClientTestSuite) checkRuleResult(rule *pd.Rule, count int, exist bool) *pd.GroupBundle {
	re := suite.Require()
	client, ctx := suite.client, suite.ctx
	checkRule := func(got *pd.Rule) {
		re.NotNil(got)
		copyRule := *got
		copyRule.StartKeyHex, copyRule.EndKeyHex = rule.StartKeyHex, rule.EndKeyHex
		re.Equal(rule, &copyRule)
	}
	got, err := client.GetPlacementRule(ctx, rule.GroupID, rule.ID)
	if exist {
		re.NoError(err)
		checkRule(got)
	} else {
		re.ErrorContains(err, http.StatusText(http.StatusNotFound))
	}
	rules, err := client.GetPlacementRulesByGroup(ctx, rule.GroupID)
	re.NoError(err)
	bundle, err := client.GetPlacementRuleBundleByGroup(ctx, rule.GroupID)
	re.NoError(err)
	for _, result := range [][]*pd.Rule{rules, bundle.Rules} {
		re.Len(result, count)
		index := slices.IndexFunc(result, func(got *pd.Rule) bool { return got.ID == rule.ID })
		if exist {
			re.NotEqual(-1, index, "rule %s/%s", rule.GroupID, rule.ID)
			checkRule(result[index])
		} else {
			re.Equal(-1, index, "rule %s/%s", rule.GroupID, rule.ID)
		}
	}
	return bundle
}

func (suite *httpClientTestSuite) TestRegionLabel() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	labelRules, err := client.GetAllRegionLabelRules(ctx)
	re.NoError(err)
	re.Len(labelRules, 1)

	// In NextGen, the bootstrap keyspace is SYSTEM with ID 16777214, not DEFAULT with ID 0
	expectedKeyspaceID := "keyspaces/0"
	if kerneltype.IsNextGen() {
		expectedKeyspaceID = "keyspaces/16777214"
	}
	re.Equal(expectedKeyspaceID, labelRules[0].ID)
	// Set a new region label rule.
	labelRule := &pd.LabelRule{
		ID:       "rule1",
		Labels:   []pd.RegionLabel{{Key: "k1", Value: "v1"}},
		RuleType: "key-range",
		Data:     labeler.MakeKeyRanges("1234", "5678"),
	}
	err = client.SetRegionLabelRule(ctx, labelRule)
	re.NoError(err)
	labelRules, err = client.GetAllRegionLabelRules(ctx)
	re.NoError(err)
	re.Len(labelRules, 2)
	sort.Slice(labelRules, func(i, j int) bool {
		return labelRules[i].ID < labelRules[j].ID
	})
	re.Equal(labelRule.ID, labelRules[1].ID)
	re.Equal(labelRule.Labels, labelRules[1].Labels)
	re.Equal(labelRule.RuleType, labelRules[1].RuleType)
	// Patch the region label rule.
	labelRule = &pd.LabelRule{
		ID:       "rule2",
		Labels:   []pd.RegionLabel{{Key: "k2", Value: "v2"}},
		RuleType: "key-range",
		Data:     labeler.MakeKeyRanges("ab12", "cd12"),
	}
	patch := &pd.LabelRulePatch{
		SetRules:    []*pd.LabelRule{labelRule},
		DeleteRules: []string{"rule1"},
	}
	err = client.PatchRegionLabelRules(ctx, patch)
	re.NoError(err)
	allLabelRules, err := client.GetAllRegionLabelRules(ctx)
	re.NoError(err)
	re.Len(labelRules, 2)
	sort.Slice(allLabelRules, func(i, j int) bool {
		return allLabelRules[i].ID < allLabelRules[j].ID
	})
	re.Equal(labelRule.ID, allLabelRules[1].ID)
	re.Equal(labelRule.Labels, allLabelRules[1].Labels)
	re.Equal(labelRule.RuleType, allLabelRules[1].RuleType)
	labelRules, err = client.GetRegionLabelRulesByIDs(ctx, []string{"rule2"})
	re.NoError(err)
	re.Len(labelRules, 1)
	re.Equal(labelRule, labelRules[0])
	labelRules, err = client.GetRegionLabelRulesByIDs(ctx, []string{expectedKeyspaceID, "rule2"})
	re.NoError(err)
	sort.Slice(labelRules, func(i, j int) bool {
		return labelRules[i].ID < labelRules[j].ID
	})
	re.Equal(allLabelRules, labelRules)
}

func (suite *httpClientTestSuite) TestAccelerateSchedule() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	raftCluster := suite.cluster.GetLeaderServer().GetRaftCluster()
	pendingProcessedRegions := raftCluster.GetPendingProcessedRegions()
	re.Empty(pendingProcessedRegions)
	err := client.AccelerateSchedule(ctx, pd.NewKeyRange([]byte("a1"), []byte("a2")))
	re.NoError(err)
	pendingProcessedRegions = raftCluster.GetPendingProcessedRegions()
	re.Len(pendingProcessedRegions, 1)
	for _, id := range pendingProcessedRegions {
		raftCluster.RemovePendingProcessedRegion(id)
	}
	pendingProcessedRegions = raftCluster.GetPendingProcessedRegions()
	re.Empty(pendingProcessedRegions)
	err = client.AccelerateScheduleInBatch(ctx, []*pd.KeyRange{
		pd.NewKeyRange([]byte("a1"), []byte("a2")),
		pd.NewKeyRange([]byte("a2"), []byte("a3")),
	})
	re.NoError(err)
	pendingProcessedRegions = raftCluster.GetPendingProcessedRegions()
	re.Len(pendingProcessedRegions, 2)
}

func (suite *httpClientTestSuite) TestConfig() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	config, err := client.GetConfig(ctx)
	re.NoError(err)
	re.Equal(float64(4), config["schedule"].(map[string]any)["leader-schedule-limit"])

	newConfig := map[string]any{
		"schedule.leader-schedule-limit": float64(8),
	}
	err = client.SetConfig(ctx, newConfig)
	re.NoError(err)

	config, err = client.GetConfig(ctx)
	re.NoError(err)
	re.Equal(float64(8), config["schedule"].(map[string]any)["leader-schedule-limit"])

	// Test the config with TTL.
	newConfig = map[string]any{
		"schedule.leader-schedule-limit": float64(16),
	}
	err = client.SetConfig(ctx, newConfig, 5)
	re.NoError(err)
	resp, err := suite.cluster.GetEtcdClient().Get(ctx, sc.TTLConfigPrefix+"/schedule.leader-schedule-limit")
	re.NoError(err)
	re.Equal([]byte("16"), resp.Kvs[0].Value)
	// delete the config with TTL.
	err = client.SetConfig(ctx, newConfig, 0)
	re.NoError(err)
	resp, err = suite.cluster.GetEtcdClient().Get(ctx, sc.TTLConfigPrefix+"/schedule.leader-schedule-limit")
	re.NoError(err)
	re.Empty(resp.Kvs)

	// Test the config with TTL for storing float64 as uint64.
	newConfig = map[string]any{
		"schedule.max-pending-peer-count": uint64(math.MaxInt32),
	}
	err = client.SetConfig(ctx, newConfig, 4)
	re.NoError(err)
	c := suite.cluster.GetLeaderServer().GetRaftCluster().GetOpts().GetMaxPendingPeerCount()
	re.Equal(uint64(math.MaxInt32), c)

	err = client.SetConfig(ctx, newConfig, 0)
	re.NoError(err)
	resp, err = suite.cluster.GetEtcdClient().Get(ctx, sc.TTLConfigPrefix+"/schedule.max-pending-peer-count")
	re.NoError(err)
	re.Empty(resp.Kvs)
}

func (suite *httpClientTestSuite) TestTTLConfigPersist() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	configKey := "schedule.max-pending-peer-count"

	testCases := []struct {
		inputValue        any
		expectedEtcdValue string
	}{
		{
			inputValue:        uint64(10000000),
			expectedEtcdValue: "10000000",
		},
		{
			inputValue:        int(20000000),
			expectedEtcdValue: "20000000",
		},
		{
			inputValue:        float64(2147483647),
			expectedEtcdValue: "2147483647",
		},
		{
			inputValue:        float64(1234567890.0),
			expectedEtcdValue: "1234567890",
		},
		{
			inputValue:        float64(0.0),
			expectedEtcdValue: "0",
		},
		{
			inputValue:        float64(987.65),
			expectedEtcdValue: "987.65",
		},
		{
			inputValue:        int(-1),
			expectedEtcdValue: "-1",
		},
		{
			inputValue:        int32(-2147483647),
			expectedEtcdValue: "-2147483647",
		},
	}

	for _, tc := range testCases {
		newConfig := map[string]any{
			configKey: tc.inputValue,
		}
		err := client.SetConfig(ctx, newConfig, 10000)
		re.NoError(err)
		resp, err := suite.cluster.GetEtcdClient().Get(ctx, sc.TTLConfigPrefix+"/"+configKey)
		re.NoError(err)
		re.Len(resp.Kvs, 1)
		re.Equal([]byte(tc.expectedEtcdValue), resp.Kvs[0].Value)
		err = client.SetConfig(ctx, newConfig, 0)
		re.NoError(err)
	}
}

func (suite *httpClientTestSuite) TestScheduleConfig() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	config, err := client.GetScheduleConfig(ctx)
	re.NoError(err)
	re.Equal(float64(4), config["hot-region-schedule-limit"])
	re.Equal(float64(2048), config["region-schedule-limit"])
	config["hot-region-schedule-limit"] = float64(8)
	err = client.SetScheduleConfig(ctx, config)
	re.NoError(err)
	config, err = client.GetScheduleConfig(ctx)
	re.NoError(err)
	re.Equal(float64(8), config["hot-region-schedule-limit"])
	re.Equal(float64(2048), config["region-schedule-limit"])
}

func (suite *httpClientTestSuite) TestSchedulers() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	schedulers, err := client.GetSchedulers(ctx)
	re.NoError(err)
	const schedulerName = "evict-leader-scheduler"
	re.NotContains(schedulers, schedulerName)

	err = client.CreateScheduler(ctx, schedulerName, 1)
	re.NoError(err)
	checkScheduler := func() {
		schedulers, err = client.GetSchedulers(ctx)
		re.NoError(err)
		re.Contains(schedulers, schedulerName)
		config, err := client.GetSchedulerConfig(ctx, schedulerName)
		re.NoError(err)
		re.Contains(config, "store-id-ranges")
		re.Contains(config, "batch")
	}
	checkScheduler()
	err = client.SetSchedulerDelay(ctx, schedulerName, 100)
	re.NoError(err)
	err = client.SetSchedulerDelay(ctx, "not-exist", 100)
	re.ErrorContains(err, "500 Internal Server Error") // TODO: should return friendly error message

	re.NoError(client.DeleteScheduler(ctx, schedulerName))
	schedulers, err = client.GetSchedulers(ctx)
	re.NoError(err)
	re.NotContains(schedulers, schedulerName)

	input := map[string]any{
		"store_id": 1,
	}
	re.NoError(client.CreateSchedulerWithInput(ctx, schedulerName, input))
	checkScheduler()
	re.NoError(client.DeleteScheduler(ctx, schedulerName))
	const schedulerName2 = "balance-range-scheduler"
	input = map[string]any{
		"engine":    "tikv",
		"rule":      "leader-scatter",
		"start-key": "100",
		"end-key":   "200",
		"alias":     "test",
	}
	re.NoError(client.CreateSchedulerWithInput(ctx, schedulerName2, input))
	checkFn := func() map[string]any {
		config, err := client.GetSchedulerConfig(ctx, schedulerName2)
		re.NoError(err)
		jobs, ok := config.([]any)
		re.True(ok, config)
		res := make([]map[string]any, 0, len(jobs))
		for _, job := range jobs {
			jobMap, ok := job.(map[string]any)
			re.True(ok, config)
			res = append(res, jobMap)
		}
		return res[0]
	}
	job := checkFn()
	jobID := uint64(job["job-id"].(float64))
	re.Equal(uint64(0), jobID)
	_, ok := job["start"].(*time.Time)
	re.False(ok, job)

	// cancel one job
	re.NoError(client.CancelSchedulerJob(ctx, schedulerName2, jobID))
	job = checkFn()
	status, ok := job["status"]
	re.True(ok)
	re.Equal("cancelled", status)
}

func (suite *httpClientTestSuite) setStoreLabels(ctx context.Context, re *require.Assertions, storeLabels map[string]string) int64 {
	client := suite.client
	resp, err := client.GetStores(ctx)
	re.NoError(err)
	re.NotEmpty(resp.Stores)
	firstStore := resp.Stores[0]
	re.Empty(firstStore.Store.Labels, nil)

	err = client.SetStoreLabels(ctx, firstStore.Store.ID, storeLabels)
	re.NoError(err)

	getResp, err := client.GetStore(ctx, uint64(firstStore.Store.ID))
	re.NoError(err)

	labelsMap := make(map[string]string)
	for _, label := range getResp.Store.Labels {
		re.NotNil(label)
		labelsMap[label.Key] = label.Value
	}

	for key, value := range storeLabels {
		re.Equal(value, labelsMap[key])
	}

	return firstStore.Store.ID
}

func (suite *httpClientTestSuite) TestStoreLabels() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	storeID := suite.setStoreLabels(ctx, re, map[string]string{
		"zone": "zone1",
	})

	re.NoError(client.DeleteStoreLabel(ctx, storeID, "zone"))
	store, err := client.GetStore(ctx, uint64(storeID))
	re.NoError(err)
	re.Empty(store.Store.Labels)
}

func (suite *httpClientTestSuite) TestSetStoreLabelsRejectEngineKey() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	resp, err := client.GetStores(ctx)
	re.NoError(err)
	re.NotEmpty(resp.Stores)
	firstStore := resp.Stores[0]

	// Setting EngineKey should be rejected
	err = client.SetStoreLabels(ctx, firstStore.Store.ID, map[string]string{
		core.EngineKey: "tiflash",
	})
	re.Error(err)
	re.Contains(err.Error(), "reserved")

	err = client.DeleteStoreLabel(ctx, firstStore.Store.ID, core.EngineKey)
	re.Error(err)
	re.Contains(err.Error(), "can't modify label key")
}

func (suite *httpClientTestSuite) transferLeader(ctx context.Context, re *require.Assertions) {
	client := suite.client
	members, err := client.GetMembers(ctx)
	re.NoError(err)
	re.Len(members.Members, 2)

	leader, err := client.GetLeader(ctx)
	re.NoError(err)

	// Transfer leader to another pd
	for _, member := range members.Members {
		if member.GetName() != leader.GetName() {
			err = client.TransferLeader(ctx, member.GetName())
			re.NoError(err)
			break
		}
	}

	newLeader := suite.cluster.WaitLeader()
	re.NotEmpty(newLeader)
	re.NoError(err)
	re.NotEqual(leader.GetName(), newLeader)
	// Force to update the members info.
	testutil.Eventually(re, func() bool {
		leader, err = client.GetLeader(ctx)
		re.NoError(err)
		return newLeader == leader.GetName()
	})
	members, err = client.GetMembers(ctx)
	re.NoError(err)
	re.Len(members.Members, 2)
	re.Equal(leader.GetName(), members.Leader.GetName())
}
func (suite *httpClientTestSuite) TestTransferLeader() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	suite.transferLeader(ctx, re)
}

func (suite *httpClientTestSuite) TestVersion() {
	re := suite.Require()
	ver, err := suite.client.GetPDVersion(suite.ctx)
	re.NoError(err)
	re.Equal(versioninfo.PDReleaseVersion, ver)
}

func (suite *httpClientTestSuite) TestStatus() {
	re := suite.Require()
	status, err := suite.client.GetStatus(suite.ctx)
	re.NoError(err)
	re.Equal(versioninfo.PDReleaseVersion, status.Version)
	re.Equal(versioninfo.PDGitHash, status.GitHash)
	re.Equal(versioninfo.PDBuildTS, status.BuildTS)
	re.GreaterOrEqual(time.Now().Unix(), status.StartTimestamp)
	re.Equal(versioninfo.PDKernelType, status.KernelType)
}

func (suite *httpClientTestSuite) TestAdmin() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	err := client.SetSnapshotRecoveringMark(ctx)
	re.NoError(err)
	err = client.ResetTS(ctx, 123, true)
	re.NoError(err)
	err = client.ResetBaseAllocID(ctx, 456)
	re.NoError(err)
	err = client.DeleteSnapshotRecoveringMark(ctx)
	re.NoError(err)

	// Test PiTR restore mode mark APIs
	err = client.SetPitrRestoreModeMark(ctx)
	re.NoError(err)
	err = client.DeletePitrRestoreModeMark(ctx)
	re.NoError(err)
}

func (suite *httpClientTestSuite) TestWithBackoffer() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	// Should return with 404 error without backoffer.
	rule, err := client.GetPlacementRule(ctx, "non-exist-group", "non-exist-rule")
	re.ErrorContains(err, http.StatusText(http.StatusNotFound))
	re.Nil(rule)
	// Should return with 404 error even with an infinite backoffer.
	rule, err = client.
		WithBackoffer(retry.InitialBackoffer(100*time.Millisecond, time.Second, 0)).
		GetPlacementRule(ctx, "non-exist-group", "non-exist-rule")
	re.ErrorContains(err, http.StatusText(http.StatusNotFound))
	re.Nil(rule)
}

func (suite *httpClientTestSuite) TestRedirectWithMetrics() {
	re := suite.Require()

	cli := setupCli(suite.ctx, re, suite.endpoints)
	defer cli.Close()
	sd := cli.GetServiceDiscovery()

	metricCnt := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "check",
		}, []string{"name", ""})
	// 1. Test all followers failed, need to send all followers.
	httpClient := pd.NewHTTPClientWithRequestChecker(func(req *http.Request) error {
		if req.URL.Path == pd.Schedulers {
			return errors.New("mock error")
		}
		return nil
	})
	c := pd.NewClientWithServiceDiscovery("pd-http-client-it", sd, pd.WithHTTPClient(httpClient), pd.WithMetrics(metricCnt, nil))
	err := c.CreateScheduler(context.Background(), "test", 0)
	re.ErrorContains(err, "mock error")
	var out dto.Metric
	failureCnt, err := metricCnt.GetMetricWithLabelValues([]string{"CreateScheduler", "network error"}...)
	re.NoError(err)
	err = failureCnt.Write(&out)
	re.NoError(err)
	re.Equal(float64(2), out.GetCounter().GetValue())
	c.Close()

	leader := sd.GetServingURL()
	httpClient = pd.NewHTTPClientWithRequestChecker(func(req *http.Request) error {
		// mock leader success.
		if !strings.Contains(leader, req.Host) {
			return errors.New("mock error")
		}
		return nil
	})
	c = pd.NewClientWithServiceDiscovery("pd-http-client-it", sd, pd.WithHTTPClient(httpClient), pd.WithMetrics(metricCnt, nil))
	err = c.CreateScheduler(context.Background(), "test", 0)
	re.NoError(err)
	successCnt, err := metricCnt.GetMetricWithLabelValues([]string{"CreateScheduler", ""}...)
	re.NoError(err)
	err = successCnt.Write(&out)
	re.NoError(err)
	re.Equal(float64(1), out.GetCounter().GetValue())
	c.Close()

	httpClient = pd.NewHTTPClientWithRequestChecker(func(req *http.Request) error {
		// mock leader success.
		if strings.Contains(leader, req.Host) {
			return errors.New("mock error")
		}
		return nil
	})
	c = pd.NewClientWithServiceDiscovery("pd-http-client-it", sd, pd.WithHTTPClient(httpClient), pd.WithMetrics(metricCnt, nil))
	err = c.CreateScheduler(context.Background(), "test", 0)
	re.NoError(err)
	successCnt, err = metricCnt.GetMetricWithLabelValues([]string{"CreateScheduler", ""}...)
	re.NoError(err)
	err = successCnt.Write(&out)
	re.NoError(err)
	re.Equal(float64(2), out.GetCounter().GetValue())
	failureCnt, err = metricCnt.GetMetricWithLabelValues([]string{"CreateScheduler", "network error"}...)
	re.NoError(err)
	err = failureCnt.Write(&out)
	re.NoError(err)
	re.Equal(float64(3), out.GetCounter().GetValue())
	c.Close()
}

func (suite *httpClientTestSuite) TestUpdateKeyspaceGCManagementType() {
	re := suite.Require()
	ctx := suite.ctx
	name := keyspace.GetBootstrapKeyspaceName()
	mode, opposite := keyspace.UnifiedGC, keyspace.KeyspaceLevelGC
	if kerneltype.IsNextGen() {
		mode, opposite = opposite, mode
	}
	// The typed helper and generic patch both accept idempotent mode updates.
	err := suite.client.UpdateKeyspaceGCManagementType(ctx, name, &pd.KeyspaceGCManagementTypeConfig{Config: pd.KeyspaceGCManagementType{GCManagementType: mode}})
	re.NoError(err)
	meta, err := suite.client.UpdateKeyspaceConfig(ctx, name, &pd.UpdateKeyspaceConfigParams{Config: map[string]*string{keyspace.GCManagementType: &mode}})
	re.NoError(err)
	re.Equal(mode, meta.Config[keyspace.GCManagementType])
	err = suite.client.UpdateKeyspaceGCManagementType(ctx, name, &pd.KeyspaceGCManagementTypeConfig{})
	re.EqualError(err, "gc_management_type must not be empty")
	for _, value := range []string{opposite, "test-type"} {
		err = suite.client.UpdateKeyspaceGCManagementType(ctx, name, &pd.KeyspaceGCManagementTypeConfig{Config: pd.KeyspaceGCManagementType{GCManagementType: value}})
		re.ErrorContains(err, "400 Bad Request")
	}
	legacy, empty := "v2", ""
	for _, patch := range []map[string]*string{
		{"safe_point_version": &legacy},
		{"safe_point_version": nil},
		{keyspace.GCManagementType: &opposite},
		{keyspace.GCManagementType: &empty},
	} {
		_, err = suite.client.UpdateKeyspaceConfig(ctx, name, &pd.UpdateKeyspaceConfigParams{Config: patch})
		re.ErrorContains(err, "400 Bad Request")
	}
	loaded, err := suite.client.GetKeyspaceMetaByName(ctx, name)
	re.NoError(err)
	re.Equal(mode, loaded.Config[keyspace.GCManagementType])
}

func (suite *httpClientTestSuite) TestUpdateKeyspaceConfig() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	var keyspaceName string
	if kerneltype.IsNextGen() {
		keyspaceName = constant.SystemKeyspaceName
	} else {
		keyspaceName = constant.DefaultKeyspaceName
	}

	configKey := "http_client_test_update_keyspace_config"
	initialValue := "v1"
	updatedMeta, err := client.UpdateKeyspaceConfig(ctx, keyspaceName, &pd.UpdateKeyspaceConfigParams{
		Config: map[string]*string{
			configKey: &initialValue,
		},
		Preconditions: map[string]*string{
			configKey: nil,
		},
	})
	re.NoError(err)
	re.NotNil(updatedMeta)
	re.Equal(keyspaceName, updatedMeta.GetName())
	re.Equal(initialValue, updatedMeta.GetConfig()[configKey])

	keyspaceMetaRes, err := client.GetKeyspaceMetaByName(ctx, keyspaceName)
	re.NoError(err)
	val, ok := keyspaceMetaRes.Config[configKey]
	re.True(ok)
	re.Equal(initialValue, val)

	wrongExpected := "wrong"
	nextValue := "v2"
	_, err = client.UpdateKeyspaceConfig(ctx, keyspaceName, &pd.UpdateKeyspaceConfigParams{
		Config: map[string]*string{
			configKey: &nextValue,
		},
		Preconditions: map[string]*string{
			configKey: &wrongExpected,
		},
	})
	re.Error(err)
	re.Contains(err.Error(), "409 Conflict")
	re.Contains(err.Error(), "precondition failed")

	updatedMeta, err = client.UpdateKeyspaceConfig(ctx, keyspaceName, &pd.UpdateKeyspaceConfigParams{
		Config: map[string]*string{
			configKey: nil,
		},
		Preconditions: map[string]*string{
			configKey: &initialValue,
		},
	})
	re.NoError(err)
	re.NotNil(updatedMeta)
	_, ok = updatedMeta.Config[configKey]
	re.False(ok)

	keyspaceMetaRes, err = client.GetKeyspaceMetaByName(ctx, keyspaceName)
	re.NoError(err)
	_, ok = keyspaceMetaRes.Config[configKey]
	re.False(ok)
}

func (suite *httpClientTestSuite) TestGetKeyspaceMetaByID() {
	re := suite.Require()
	client := suite.client
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	// Fetch the bootstrap keyspace by name first to get its ID.
	// In NextGen, it's SYSTEM keyspace; in Classic, it's DEFAULT keyspace.
	var bootstrapKeyspaceName string
	if kerneltype.IsNextGen() {
		bootstrapKeyspaceName = constant.SystemKeyspaceName
	} else {
		bootstrapKeyspaceName = constant.DefaultKeyspaceName
	}

	metaByName, err := client.GetKeyspaceMetaByName(ctx, bootstrapKeyspaceName)
	re.NoError(err)
	re.NotNil(metaByName)

	// Fetch the same keyspace by ID and compare.
	metaByID, err := client.GetKeyspaceMetaByID(ctx, metaByName.GetId())
	re.NoError(err)
	re.NotNil(metaByID)
	re.Equal(metaByName, metaByID)

	// Query a non-existing ID should return error.
	_, err = client.GetKeyspaceMetaByID(ctx, math.MaxUint32)
	re.Error(err)
}

func (suite *httpClientTestSuite) TestGetHealthStatus() {
	re := suite.Require()
	healths, err := suite.client.GetHealthStatus(suite.ctx)
	re.NoError(err)
	re.Len(healths, 2)
	sort.Slice(healths, func(i, j int) bool {
		return healths[i].Name < healths[j].Name
	})
	re.Equal("pd1", healths[0].Name)
	re.Equal("pd2", healths[1].Name)
	re.True(healths[0].Health && healths[1].Health)
}

func (suite *httpClientTestSuite) TestRetryOnLeaderChange() {
	as := assert.New(suite.T())
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	var wg sync.WaitGroup
	wg.Go(func() {
		bo := retry.InitialBackoffer(100*time.Millisecond, time.Second, 0)
		client := suite.client.WithBackoffer(bo)
		for {
			healths, err := client.GetHealthStatus(ctx)
			if err != nil && strings.Contains(err.Error(), "context canceled") {
				return
			}
			if err != nil {
				suite.T().Errorf("get health status: %v", err)
				return
			}
			if !as.Len(healths, 2) {
				return
			}
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	})

	leader := suite.cluster.GetLeaderServer()
	re.NotNil(leader)
	for range 3 {
		err := leader.ResignLeader()
		re.NoError(err)
		re.NotEmpty(suite.cluster.WaitLeader())
		leader = suite.cluster.GetLeaderServer()
		re.NotNil(leader)
	}

	// Cancel the context to stop the goroutine.
	cancel()
	wg.Wait()
}

func (suite *httpClientTestSuite) TestGetGCSafePoint() {
	re := suite.Require()
	client, ctx := suite.client, suite.ctx
	manager := suite.cluster.GetLeaderServer().GetServer().GetGCStateManager()
	const keyspaceID = constant.NullKeyspaceID
	now := time.Now().Truncate(time.Second)
	barriers := map[string]uint64{"AAA": 10, "BBB": 20, "CCC": 30}
	for id, safePoint := range barriers {
		_, _, err := manager.CompatibleUpdateServiceGCSafePoint(ctx, keyspaceID, id, safePoint, 10, now)
		re.NoError(err)
	}
	_, err := manager.AdvanceTxnSafePoint(ctx, keyspaceID, 1, now)
	re.NoError(err)
	_, _, err = manager.AdvanceGCSafePoint(ctx, keyspaceID, 1)
	re.NoError(err)

	checkList := func(want map[string]uint64) {
		list, err := client.GetGCSafePoint(ctx)
		re.NoError(err)
		re.Equal(uint64(1), list.GCSafePoint)
		re.Equal(uint64(1), list.MinServiceGcSafepoint)
		re.Len(list.ServiceGCSafepoints, len(want))
		got := make(map[string]uint64, len(want))
		for _, service := range list.ServiceGCSafepoints {
			got[service.ServiceID] = service.SafePoint
		}
		re.Equal(want, got)
	}
	const deletedMessage = "Delete service GC safepoint successfully."
	barriers["gc_worker"] = 1
	checkList(barriers)
	delete(barriers, "gc_worker")
	for id := range barriers {
		msg, err := client.DeleteGCSafePoint(ctx, id)
		re.NoError(err)
		re.Equal(deletedMessage, msg)
	}
	// The legacy API continues reporting a synthetic gc_worker after a delete.
	worker := map[string]uint64{"gc_worker": 1}
	checkList(worker)
	_, err = client.DeleteGCSafePoint(ctx, "gc_worker")
	re.NoError(err)
	checkList(worker)
	msg, err := client.DeleteGCSafePoint(ctx, "non_exist")
	re.NoError(err)
	re.Equal(deletedMessage, msg)

	suite.Run("force-delete-observation", func() {
		re := suite.Require()
		const serviceID = "http-force-delete-observed"
		now := time.Now()
		ts := uint64(now.Add(-80*time.Hour).UnixMilli()) << 18
		_, err := manager.SetGCBarrier(ctx, keyspaceID, serviceID, ts, time.Duration(math.MaxInt64), now)
		re.NoError(err)
		_, err = manager.AdvanceTxnSafePoint(ctx, keyspaceID, ts, now)
		re.NoError(err)
		count := func() int {
			families, err := prometheus.DefaultGatherer.Gather()
			re.NoError(err)
			n := 0
			for _, family := range families {
				if family.GetName() != "pd_gc_barrier_timestamp_seconds" {
					continue
				}
				for _, metric := range family.GetMetric() {
					if slices.ContainsFunc(metric.GetLabel(), func(label *dto.LabelPair) bool {
						return label.GetName() == "barrier_id" && label.GetValue() == serviceID
					}) {
						n++
					}
				}
			}
			return n
		}
		re.Equal(1, count(), "successful advancement publishes the nonexpiring barrier")
		msg, err := client.DeleteGCSafePoint(ctx, serviceID)
		re.NoError(err)
		re.Equal(deletedMessage, msg)
		re.Zero(count(), "successful HTTP deletion must remove the sample without another advancement")
	})
}

func (suite *httpClientTestSuite) TestGetSiblingsRegions() {
	re := suite.Require()

	rg, err := suite.client.GetRegionByID(suite.ctx, 11)
	re.NoError(err)
	re.NotNil(rg)
	rgs, err := suite.client.GetRegionSiblingsByID(suite.ctx, 11)
	re.NoError(err)
	re.Equal(int64(2), rgs.Count)
	re.Equal(int64(10), rgs.Regions[0].ID)
	re.Equal(int64(12), rgs.Regions[1].ID)

	rightStartKey := rgs.Regions[rgs.Count-1].GetStartKey()
	re.Zero(strings.Compare(rightStartKey, rg.EndKey))

	// Create a merge operator to test the siblings regions.
	leaderServer := suite.cluster.GetLeaderServer()
	oc := leaderServer.GetRaftCluster().GetOperatorController()
	err = suite.client.SetConfig(suite.ctx, map[string]any{
		"max-replicas": 1,
	})
	re.NoError(err)
	defer func() {
		// clean operators
		oc.RemoveOperators()
		oc.CleanAllOpRecords()
		re.Empty(oc.GetOperators())
		// reset to default value to avoid affecting other tests.
		err = suite.client.SetConfig(suite.ctx, map[string]any{
			"max-replicas": 3,
		})
		re.NoError(err)
	}()
	input := map[string]any{
		"name":             "merge-region",
		"source_region_id": 10,
		"target_region_id": 11,
	}
	err = suite.client.CreateOperators(suite.ctx, input)
	re.NoError(err)
	ops := oc.GetOperators()
	re.Len(ops, 2)
	re.NotZero(ops[0].Kind() & operator.OpAdmin)
	re.NotZero(ops[1].Kind() & operator.OpAdmin)
}

func (suite *httpClientTestSuite) TestAffinityGroups() {
	re := suite.Require()
	client, ctx := suite.client, suite.ctx
	for id := uint64(1); id <= 3; id++ {
		tests.MustHandleStoreHeartbeat(re, suite.cluster, &pdpb.StoreHeartbeatRequest{
			Header: &pdpb.RequestHeader{ClusterId: keypath.ClusterID()},
			Stats: &pdpb.StoreStats{
				StoreId:   id,
				Capacity:  10 * units.GiB,
				UsedSize:  units.GiB,
				Available: 9 * units.GiB,
			},
		})
	}
	keyRange := func(start, end string) pd.AffinityGroupKeyRange {
		return pd.AffinityGroupKeyRange{StartKey: testutil.TxnKeyspaceKey([]byte(start)), EndKey: testutil.TxnKeyspaceKey([]byte(end))}
	}
	const first, second = "test-group-1", "test-group-2"
	inputs := map[string][]pd.AffinityGroupKeyRange{
		first:  {keyRange("test_key_1", "test_key_2")},
		second: {keyRange("test_key_3", "test_key_4")},
	}
	checkRangeCount := func(group *pd.AffinityGroupState, id string, count int) {
		re.NotNil(group, id)
		re.Equal(id, group.ID)
		re.Equal(count, group.RangeCount)
	}
	created, err := client.CreateAffinityGroups(ctx, inputs)
	re.NoError(err)
	re.Len(created, 2)
	for _, id := range []string{first, second} {
		checkRangeCount(created[id], id, 1)
	}
	group, err := client.GetAffinityGroup(ctx, first)
	re.NoError(err)
	checkRangeCount(group, first, 1)
	all, err := client.GetAllAffinityGroups(ctx)
	re.NoError(err)
	re.Contains(all, first)
	re.Contains(all, second)

	added := map[string][]pd.AffinityGroupKeyRange{first: {keyRange("test_key_5", "test_key_6")}}
	modified, err := client.AddAffinityGroupKeyRanges(ctx, added)
	re.NoError(err)
	checkRangeCount(modified[first], first, 2)
	group, err = client.UpdateAffinityGroupPeers(ctx, first, 1, []uint64{1, 2, 3})
	re.NoError(err)
	re.NotNil(group)
	re.Equal(uint64(1), group.LeaderStoreID)
	re.Equal([]uint64{1, 2, 3}, group.VoterStoreIDs)
	modified, err = client.RemoveAffinityGroupKeyRanges(ctx, added)
	re.NoError(err)
	checkRangeCount(modified[first], first, 1)

	// Both groups still have a key range when force-deleting them.
	re.NoError(client.DeleteAffinityGroup(ctx, first, true))
	_, err = client.GetAffinityGroup(ctx, first)
	re.Error(err)
	re.NoError(client.BatchDeleteAffinityGroups(ctx, []string{second}, true))
	_, err = client.GetAffinityGroup(ctx, second)
	re.Error(err)
}
