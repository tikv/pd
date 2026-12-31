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

package scheduling

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mcs/scheduling/server"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/apis/v1"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/schedule/handler"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/tests"
)

type apiTestSuite struct {
	suite.Suite
	env *tests.SchedulingTestEnvironment
}

func TestAPI(t *testing.T) {
	suite.Run(t, new(apiTestSuite))
}

func (suite *apiTestSuite) SetupSuite() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker", `return(true)`))
	suite.env = tests.NewSchedulingTestEnvironment(suite.T())
}

func (suite *apiTestSuite) TearDownSuite() {
	suite.env.Cleanup()
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker"))
}

func (suite *apiTestSuite) TestGetCheckerByName() {
	suite.env.RunTestInMicroserviceEnv(suite.checkGetCheckerByName)
}

func (suite *apiTestSuite) checkGetCheckerByName(cluster *tests.TestCluster) {
	re := suite.Require()
	s := cluster.GetSchedulingPrimaryServer()
	urlPrefix := s.GetAddr() + "/scheduling/api/v1/checkers/"
	co := s.GetCoordinator()
	for _, name := range []string{"learner", "replica", "rule", "split", "merge", "joint-state"} {
		checkPaused := func(want bool) {
			var resp map[string]any
			re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, urlPrefix+name, &resp))
			re.Equal(want, resp["paused"])
		}
		checkPaused(false)
		re.NoError(co.PauseOrResumeChecker(name, 30))
		checkPaused(true)
		re.NoError(co.PauseOrResumeChecker(name, 1))
		testutil.Eventually(re, func() bool {
			paused, err := co.IsCheckerPaused(name)
			return err == nil && !paused
		})
		checkPaused(false)
	}
}

func (suite *apiTestSuite) TestAPIForward() {
	suite.env.RunTestInMicroserviceEnv(suite.checkAPIForward)
}

func (suite *apiTestSuite) checkAPIForward(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer().GetServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1/"
	testutil.Eventually(re, func() bool {
		return leader.IsServiceIndependent(constant.SchedulingServiceName)
	})

	const (
		balanceLeader = "balance-leader-scheduler"
		balanceHot    = "balance-hot-region-scheduler"
		notOK         = -1
	)
	var schedulers []string
	forwarded := testutil.WithHeader(re, apiutil.XForwardedToMicroserviceHeader, "true")
	local := testutil.WithoutHeader(re, apiutil.XForwardedToMicroserviceHeader)
	testutil.Eventually(re, func() bool {
		re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, urlPrefix+"schedulers", &schedulers, forwarded))
		return slices.Contains(schedulers, balanceLeader)
	})

	type endpointCase struct {
		method   string
		path     string
		body     string
		local    bool
		status   int
		response any
		check    func()
	}
	run := func(cases []endpointCase) {
		for _, tc := range cases {
			suite.T().Logf("%s %s", tc.method, tc.path)
			checkRoute := forwarded
			if tc.local {
				checkRoute = local
			}
			checks := []func([]byte, int, http.Header){checkRoute}
			switch {
			case tc.status == notOK:
				checks = append(checks, testutil.StatusNotOK(re))
			case tc.status != 0:
				checks = append(checks, testutil.Status(re, tc.status))
			}
			if tc.response != nil {
				checks = append(checks, testutil.StatusOK(re), testutil.ExtractJSON(re, tc.response))
			}
			url := urlPrefix + tc.path
			switch tc.method {
			case http.MethodGet:
				re.NoError(testutil.CheckGetJSON(tests.TestDialClient, url, []byte(tc.body), checks...))
			case http.MethodPost:
				re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, []byte(tc.body), checks...))
			case http.MethodDelete:
				re.NoError(testutil.CheckDelete(tests.TestDialClient, url, checks...))
			default:
				re.FailNow("unsupported HTTP method", "%s %s", tc.method, url)
			}
			if tc.check != nil {
				tc.check()
			}
		}
	}

	var operators []string
	var checker, schedulerConfig map[string]any
	const (
		pause  = `{"delay":30}`
		resume = `{"delay":0}`
	)
	accelerate := fmt.Sprintf(`{"start_key":"%x","end_key":"%x"}`, "a1", "a3")
	run([]endpointCase{
		{method: http.MethodGet, path: "operators", response: &operators, check: func() { re.Empty(operators) }},
		{method: http.MethodPost, path: "operators", status: notOK},
		{method: http.MethodGet, path: "operators/2", status: notOK},
		{method: http.MethodDelete, path: "operators/2", status: notOK},
		{method: http.MethodGet, path: "operators/records", status: notOK},
		{method: http.MethodGet, path: "checker/merge", response: &checker, check: func() {
			re.False(checker["paused"].(bool))
		}},
		{method: http.MethodPost, path: "checker/merge", body: pause, status: http.StatusOK},
		{method: http.MethodPost, path: "checker/merge", body: resume, status: http.StatusOK},
		{method: http.MethodPost, path: "schedulers/" + balanceLeader, body: pause},
		{method: http.MethodPost, path: "schedulers/" + balanceLeader, body: resume},
		{method: http.MethodGet, path: "schedulers/diagnostic/" + balanceLeader, response: new(map[string]any)},
		{method: http.MethodGet, path: "scheduler-config", response: &schedulerConfig, check: func() {
			re.Contains(schedulerConfig, balanceLeader)
			re.Contains(schedulerConfig, balanceHot)
		}},
		{method: http.MethodGet, path: "scheduler-config/" + balanceLeader + "/list", response: new(map[string]any)},
		{method: http.MethodGet, path: "scheduler-config/" + balanceHot + "/list", response: new(map[string]any)},
		{method: http.MethodPost, path: "schedulers", local: true},
		{method: http.MethodDelete, path: "schedulers/" + balanceLeader, local: true},
		{method: http.MethodPost, path: "schedulers", body: `{"name":"balance-leader-scheduler"}`, local: true},
		{method: http.MethodGet, path: "hotspot/regions/write", response: new(statistics.StoreHotPeersInfos)},
		{method: http.MethodGet, path: "hotspot/regions/read", response: new(statistics.StoreHotPeersInfos)},
		{method: http.MethodGet, path: "hotspot/stores", response: new(handler.HotStoreStats)},
		{method: http.MethodGet, path: "hotspot/buckets", response: new(handler.HotBucketsResponse)},
		{method: http.MethodGet, path: "hotspot/regions/history", response: new(storage.HistoryHotRegions)},
		{method: http.MethodGet, path: "config/region-label/rules", response: new([]*labeler.LabelRule)},
		{method: http.MethodGet, path: "config/region-label/rules/ids", body: `["rule1", "rule3"]`, response: new([]*labeler.LabelRule)},
		{method: http.MethodGet, path: "config/region-label/rule/rule1", status: notOK},
		{method: http.MethodGet, path: "region/id/1", local: true},
		{method: http.MethodGet, path: "region/id/1/label/key"},
		{method: http.MethodGet, path: "region/id/1/labels"},
		{method: http.MethodPost, path: "regions/accelerate-schedule", body: accelerate, status: http.StatusOK},
		{method: http.MethodPost, path: "regions/accelerate-schedule/batch", status: http.StatusOK,
			body: fmt.Sprintf(`[%s,{"start_key":"%x","end_key":"%x"}]`, accelerate, "a4", "a6")},
		{method: http.MethodPost, path: "regions/scatter", body: fmt.Sprintf(`{"start_key":"%x","end_key":"%x"}`, "b1", "b3")},
		{method: http.MethodPost, path: "regions/split", status: http.StatusOK,
			body: fmt.Sprintf(`{"retry_limit":3,"split_keys":["%x","%x","%x"]}`, "bbb", "ccc", "ddd")},
		{method: http.MethodPost, path: "regions/split", body: `{"split_keys":"not-an-array"}`, status: http.StatusBadRequest},
		{method: http.MethodPost, path: "regions/split", body: `{"split_keys":[1]}`, status: http.StatusBadRequest},
		{method: http.MethodGet, path: fmt.Sprintf("regions/replicated?startKey=%x&endKey=%x", "a1", "a2"), status: http.StatusOK},
	})

	tests.MustPutRegion(re, cluster, 2, 1, []byte("a"), []byte("b"), core.SetApproximateSize(60))
	rulesArgs, err := json.Marshal([]*placement.Rule{{
		GroupID:        placement.DefaultGroupID,
		ID:             placement.DefaultRuleID,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{},
	}})
	re.NoError(err)
	ruleBody := string(rulesArgs)
	run([]endpointCase{
		{method: http.MethodGet, path: "config/rules", response: new([]*placement.Rule)},
		{method: http.MethodPost, path: "config/rules", body: ruleBody, local: true},
		{method: http.MethodPost, path: "config/rules/batch", body: ruleBody, local: true},
		{method: http.MethodGet, path: "config/rules/group/pd", response: new([]*placement.Rule)},
		{method: http.MethodGet, path: "config/rules/region/2", response: new([]*placement.Rule)},
		{method: http.MethodGet, path: "config/rules/region/2/detail", response: new(placement.RegionFit)},
		{method: http.MethodGet, path: "config/rules/key/0000000000000001", response: new([]*placement.Rule)},
		{method: http.MethodGet, path: "config/rule/pd/2"},
		{method: http.MethodDelete, path: "config/rule/pd/2", local: true},
		{method: http.MethodPost, path: "config/rule", body: ruleBody, local: true},
		{method: http.MethodGet, path: "config/rule_group/pd"},
		{method: http.MethodDelete, path: "config/rule_group/pd", local: true},
		{method: http.MethodPost, path: "config/rule_group", body: ruleBody, local: true},
		{method: http.MethodGet, path: "config/rule_groups"},
		{method: http.MethodGet, path: "config/placement-rule"},
		{method: http.MethodPost, path: "config/placement-rule", body: ruleBody, local: true},
		{method: http.MethodGet, path: "config/placement-rule/pd"},
		{method: http.MethodDelete, path: "config/placement-rule/pd", local: true},
		{method: http.MethodPost, path: "config/placement-rule/pd", body: ruleBody, local: true},
		{method: http.MethodGet, path: "config/placement-rule/pd"},
	})

	req, err := http.NewRequest(http.MethodGet, urlPrefix+"config/placement-rule/pd", http.NoBody)
	re.NoError(err)
	req.Header.Set(apiutil.XForbiddenForwardToMicroserviceHeader, "true")
	resp, err := tests.TestDialClient.Do(req)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	re.Empty(resp.Header.Get(apiutil.XForwardedToMicroserviceHeader))
}

func (suite *apiTestSuite) TestConfig() {
	suite.env.RunTestInMicroserviceEnv(suite.checkConfig)
}

func (suite *apiTestSuite) checkConfig(cluster *tests.TestCluster) {
	re := suite.Require()
	s := cluster.GetSchedulingPrimaryServer()
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))
	addr := s.GetAddr()
	urlPrefix := fmt.Sprintf("%s/scheduling/api/v1/config", addr)

	var cfg config.Config
	err := testutil.ReadGetJSON(re, tests.TestDialClient, urlPrefix, &cfg)
	re.NoError(err)
	re.Equal(cfg.GetListenAddr(), s.GetConfig().GetListenAddr())
	re.Equal(cfg.Schedule.LeaderScheduleLimit, s.GetConfig().Schedule.LeaderScheduleLimit)
	re.Equal(cfg.Schedule.EnableCrossTableMerge, s.GetConfig().Schedule.EnableCrossTableMerge)
	re.Equal(cfg.Replication.MaxReplicas, s.GetConfig().Replication.MaxReplicas)
	re.Equal(cfg.Replication.LocationLabels, s.GetConfig().Replication.LocationLabels)
}

func (suite *apiTestSuite) TestConfigForward() {
	suite.env.RunTestInMicroserviceEnv(suite.checkConfigForward)
}

func (suite *apiTestSuite) checkConfigForward(cluster *tests.TestCluster) {
	re := suite.Require()
	opts := cluster.GetSchedulingPrimaryServer().GetPersistConfig()
	url := cluster.GetLeaderServer().GetAddr() + "/pd/api/v1/config"
	readConfig := func() config.Config {
		var cfg config.Config
		re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, &cfg))
		return cfg
	}
	testutil.Eventually(re, func() bool {
		cfg := readConfig()
		re.Equal(opts.GetLeaderScheduleLimit(), cfg.Schedule.LeaderScheduleLimit)
		return cfg.Replication.MaxReplicas == opts.GetReplicationConfig().MaxReplicas
	})

	// PD's update must be visible in both the HTTP response and the scheduling service.
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, []byte(`{"max-replicas":4}`), testutil.StatusOK(re)))
	testutil.Eventually(re, func() bool {
		return readConfig().Replication.MaxReplicas == 4 && opts.GetReplicationConfig().MaxReplicas == 4
	})

	// Changing the scheduling service alone distinguishes forwarding from a local read.
	schedule := opts.GetScheduleConfig().Clone()
	schedule.LeaderScheduleLimit = 100
	opts.SetScheduleConfig(schedule)
	re.EqualValues(100, opts.GetLeaderScheduleLimit())
	re.EqualValues(100, readConfig().Schedule.LeaderScheduleLimit)
	replication := opts.GetReplicationConfig().Clone()
	replication.MaxReplicas = 5
	opts.SetReplicationConfig(replication)
	re.EqualValues(5, opts.GetReplicationConfig().MaxReplicas)
	re.EqualValues(5, readConfig().Replication.MaxReplicas)
}

func (suite *apiTestSuite) TestAdminRegionCache() {
	suite.env.RunTestInMicroserviceEnv(func(cluster *tests.TestCluster) {
		suite.checkAdminRegionCache(cluster, false)
	})
}

func (suite *apiTestSuite) TestAdminRegionCacheForward() {
	suite.env.RunTestInMicroserviceEnv(func(cluster *tests.TestCluster) {
		suite.checkAdminRegionCache(cluster, true)
	})
}

func (suite *apiTestSuite) checkAdminRegionCache(cluster *tests.TestCluster, forwarded bool) {
	re := suite.Require()
	for _, region := range []struct {
		id         uint64
		start, end string
	}{{10, "", "b"}, {20, "b", "c"}, {30, "c", ""}} {
		info := core.NewTestRegionInfo(region.id, 1, []byte(region.start), []byte(region.end),
			core.SetRegionConfVer(100), core.SetRegionVersion(100))
		tests.MustPutRegionInfo(re, cluster, info)
	}

	leader := cluster.GetLeaderServer()
	scheduling := cluster.GetSchedulingPrimaryServer()
	checkCount := func(want int) {
		re.Equal(want, scheduling.GetCluster().GetRegionCount(nil, nil))
		if forwarded {
			re.Equal(want, leader.GetRaftCluster().GetRegionCount(nil, nil))
		}
	}
	allURL := scheduling.GetAddr() + "/scheduling/api/v1/admin/cache/regions"
	oneURL := allURL + "/30"
	if forwarded {
		allURL = leader.GetAddr() + "/pd/api/v1/admin/cache/regions"
		oneURL = leader.GetAddr() + "/pd/api/v1/admin/cache/region/30"
	}
	checkCount(3)
	re.NoError(testutil.CheckDelete(tests.TestDialClient, oneURL, testutil.StatusOK(re)))
	checkCount(2)
	re.NoError(testutil.CheckDelete(tests.TestDialClient, allURL, testutil.StatusOK(re)))
	checkCount(0)
}

func (suite *apiTestSuite) TestFollowerForward() {
	suite.env.RunTest(suite.checkFollowerForward)
	suite.TearDownSuite()
	suite.SetupSuite()
}

func (suite *apiTestSuite) checkFollowerForward(cluster *tests.TestCluster) {
	re := suite.Require()
	leaderAddr := cluster.GetLeaderServer().GetAddr()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	follower, err := cluster.Join(ctx)
	re.NoError(err)
	re.NoError(follower.Run())
	re.NotEmpty(cluster.WaitLeader())

	followerAddr := follower.GetAddr()
	if cluster.GetLeaderServer().GetAddr() != leaderAddr {
		followerAddr = leaderAddr
	}

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", followerAddr)
	rules := []*placement.Rule{}
	if sche := cluster.GetSchedulingPrimaryServer(); sche != nil {
		// follower will forward to scheduling server directly
		re.NotEqual(cluster.GetLeaderServer().GetAddr(), followerAddr)
		err = testutil.ReadGetJSON(re, tests.TestDialClient, fmt.Sprintf("%s/%s", urlPrefix, "config/rules"), &rules,
			testutil.WithHeader(re, apiutil.XForwardedToMicroserviceHeader, "true"),
		)
		re.NoError(err)
	} else {
		// follower will forward to leader server
		re.NotEqual(cluster.GetLeaderServer().GetAddr(), followerAddr)
		err = testutil.ReadGetJSON(re, tests.TestDialClient, fmt.Sprintf("%s/%s", urlPrefix, "config/rules"), &rules,
			testutil.WithoutHeader(re, apiutil.XForwardedToMicroserviceHeader),
		)
		re.NoError(err)
	}

	// follower will forward to leader server
	re.NotEqual(cluster.GetLeaderServer().GetAddr(), followerAddr)
	results := make(map[string]any)
	err = testutil.ReadGetJSON(re, tests.TestDialClient, fmt.Sprintf("%s/%s", urlPrefix, "config"), &results,
		testutil.WithoutHeader(re, apiutil.XForwardedToMicroserviceHeader),
	)
	re.NoError(err)
}

func (suite *apiTestSuite) TestMetrics() {
	suite.env.RunTestInMicroserviceEnv(suite.checkMetrics)
}

func (suite *apiTestSuite) checkMetrics(cluster *tests.TestCluster) {
	re := suite.Require()
	s := cluster.GetSchedulingPrimaryServer()
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))
	resp, err := tests.TestDialClient.Get(s.GetConfig().GetAdvertiseListenAddr() + "/metrics")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	respBytes, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Contains(string(respBytes), "pd_server_info")
}

func (suite *apiTestSuite) TestStatus() {
	suite.env.RunTestInMicroserviceEnv(suite.checkStatus)
}

func (suite *apiTestSuite) checkStatus(cluster *tests.TestCluster) {
	re := suite.Require()
	s := cluster.GetSchedulingPrimaryServer()
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))
	resp, err := tests.TestDialClient.Get(s.GetConfig().GetAdvertiseListenAddr() + "/status")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	respBytes, err := io.ReadAll(resp.Body)
	re.NoError(err)
	var status versioninfo.Status
	re.NoError(json.Unmarshal(respBytes, &status))
	re.Equal(versioninfo.PDBuildTS, status.BuildTS)
	re.Equal(versioninfo.PDGitHash, status.GitHash)
	re.Equal(versioninfo.PDReleaseVersion, status.Version)
	re.Equal(versioninfo.PDKernelType, status.KernelType)
}

func (suite *apiTestSuite) TestStores() {
	suite.env.RunTestInMicroserviceEnv(suite.checkStores)
}

func (suite *apiTestSuite) checkStores(cluster *tests.TestCluster) {
	re := suite.Require()
	// prevent the offline store from changing to tombstone
	tests.MustPutRegion(re, cluster, 3, 6, []byte("a"), []byte("b"))
	stores := []struct {
		id        uint64
		state     metapb.StoreState
		nodeState metapb.NodeState
		stateName string
	}{
		{1, metapb.StoreState_Up, metapb.NodeState_Serving, "Up"},
		{4, metapb.StoreState_Up, metapb.NodeState_Serving, ""},
		{6, metapb.StoreState_Offline, metapb.NodeState_Removing, "Offline"},
		{7, metapb.StoreState_Tombstone, metapb.NodeState_Removed, "Tombstone"},
	}
	address := func(id uint64) string { return fmt.Sprintf("mock://tikv-%d:%d", id, id) }
	const doNotBury = "github.com/tikv/pd/server/cluster/doNotBuryStore"
	re.NoError(failpoint.Enable(doNotBury, `return(true)`))
	defer func() { re.NoError(failpoint.Disable(doNotBury)) }()
	for _, store := range stores {
		tests.MustPutStore(re, cluster, &metapb.Store{
			Id:        store.id,
			Address:   address(store.id),
			State:     store.state,
			NodeState: store.nodeState,
			Version:   "2.0.0",
		})
	}

	pdURL := cluster.GetLeaderServer().GetAddr() + "/pd/api/v1/stores"
	schedulingURL := cluster.GetSchedulingPrimaryServer().GetAddr() + "/scheduling/api/v1/stores"
	for _, url := range []string{pdURL, schedulingURL} {
		var resp map[string]any
		re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, &resp))
		re.Equal(3, int(resp["count"].(float64)))
		re.Len(resp["stores"].([]any), 3)
	}

	for _, store := range stores {
		if store.stateName == "" {
			continue
		}
		var resp map[string]any
		url := fmt.Sprintf("%s/%d", schedulingURL, store.id)
		re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, &resp))
		stats := resp["store"].(map[string]any)
		re.Equal(address(store.id), stats["address"])
		re.Equal(store.stateName, stats["state_name"])
	}
	re.NoError(testutil.CheckGetJSON(tests.TestDialClient, schedulingURL+"/233", nil,
		testutil.Status(re, http.StatusNotFound), testutil.StringContain(re, "not found")))
}

func (suite *apiTestSuite) TestRegions() {
	suite.env.RunTestInMicroserviceEnv(suite.checkRegions)
}

func (suite *apiTestSuite) checkRegions(cluster *tests.TestCluster) {
	re := suite.Require()
	tests.MustPutRegion(re, cluster, 1, 1, []byte("a"), []byte("b"))
	tests.MustPutRegion(re, cluster, 2, 2, []byte("c"), []byte("d"))
	tests.MustPutRegion(re, cluster, 3, 1, []byte("e"), []byte("f"))
	pdURL := cluster.GetLeaderServer().GetAddr() + "/pd/api/v1/regions"
	schedulingURL := cluster.GetSchedulingPrimaryServer().GetAddr() + "/scheduling/api/v1/regions"
	for _, url := range []string{pdURL, schedulingURL} {
		var resp map[string]any
		re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, &resp))
		re.Equal(3, int(resp["count"].(float64)))
		re.Len(resp["regions"].([]any), 3)
	}
	var region, count map[string]any
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, schedulingURL+"/1", &region))
	re.Equal(fmt.Sprintf("%x", "a"), region["start_key"])
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, schedulingURL+"/count", &count))
	re.Equal(3., count["count"])
	re.NoError(testutil.CheckGetJSON(tests.TestDialClient, schedulingURL+"/0", nil, testutil.Status(re, http.StatusBadRequest)))
	re.NoError(testutil.CheckGetJSON(tests.TestDialClient, schedulingURL+"/233", nil,
		testutil.Status(re, http.StatusNotFound), testutil.StringContain(re, "not found")))
}

func (suite *apiTestSuite) TestHealth() {
	suite.env.RunTestInMicroserviceEnv(suite.checkHealth)
}

func (suite *apiTestSuite) checkHealth(cluster *tests.TestCluster) {
	re := suite.Require()

	s := cluster.GetSchedulingPrimaryServer()
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	})
	resp, err := tests.TestDialClient.Get(s.GetConfig().GetAdvertiseListenAddr() + "/health")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
}

// schedulingForwardingTestSuite is a test suite for testing the forwarding behavior of Scheduling APIs.
type schedulingForwardingTestSuite struct {
	suite.Suite
	ctx         context.Context
	cancel      context.CancelFunc
	cluster     *tests.TestCluster
	scheCluster *tests.TestSchedulingCluster
	primary     *server.Server
	follower    *server.Server
}

func TestSchedulingForwarding(t *testing.T) {
	suite.Run(t, new(schedulingForwardingTestSuite))
}

func (suite *schedulingForwardingTestSuite) SetupTest() {
	var err error
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker", `return(true)`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs", `return(true)`))

	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 1)
	re.NoError(err)
	err = suite.cluster.RunInitialServers()
	re.NoError(err)
	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leader := suite.cluster.GetLeaderServer()
	re.NoError(leader.BootstrapCluster())

	suite.scheCluster, err = tests.NewTestSchedulingCluster(suite.ctx, 2, suite.cluster)
	re.NoError(err)

	suite.primary = suite.scheCluster.WaitForPrimaryServing(re)
	re.NotNil(suite.primary)
	for _, srv := range suite.scheCluster.GetServers() {
		if srv.GetAddr() != suite.primary.GetAddr() {
			suite.follower = srv
			break
		}
	}
	re.NotNil(suite.follower, "follower should not be nil")
	re.False(suite.follower.IsServing(), "follower should not be serving")
}

func (suite *schedulingForwardingTestSuite) TearDownTest() {
	suite.cancel()
	suite.scheCluster.Destroy()
	suite.cluster.Destroy()
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs"))
}

// TestForwardingAndLocalBehavior tests the API behaviors.
func (suite *schedulingForwardingTestSuite) TestForwardingAndLocalBehavior() {
	re := suite.Require()
	followerAddr := suite.follower.GetAdvertiseListenAddr()
	followerURL := func(path string) string {
		return fmt.Sprintf("%s%s%s", followerAddr, apis.APIPathPrefix, path)
	}
	leader := suite.cluster.GetLeaderServer()
	urlPrefix := fmt.Sprintf("%s/pd/api/v1", leader.GetAddr())

	// Case 1: PUT /admin/log will be handled locally
	logURL := followerURL("/admin/log")
	level := "debug"
	logPayload, err := json.Marshal(level)
	re.NoError(err)
	req, err := http.NewRequest(http.MethodPut, logURL, bytes.NewBuffer(logPayload))
	re.NoError(err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := tests.TestDialClient.Do(req)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)

	// Case 2: GET /config will be handled locally
	var followerCfg config.Config
	err = testutil.ReadGetJSON(re, tests.TestDialClient, followerURL("/config"), &followerCfg,
		testutil.StatusOK(re))
	re.NoError(err)
	re.Equal(suite.follower.GetConfig().GetListenAddr(), followerCfg.GetListenAddr())
	re.Equal(suite.follower.GetConfig().Name, followerCfg.Name)
	re.Equal(suite.follower.GetConfig().LeaderLease, followerCfg.LeaderLease)
	re.NotEqual(suite.primary.GetConfig().GetListenAddr(), followerCfg.GetListenAddr())
	re.Equal(level, followerCfg.Log.Level)

	// Case 3: Test sync config from pd server.
	configURL := urlPrefix + "/config"
	reqData, err := json.Marshal(map[string]any{
		"max-replicas": 4,
	})
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, configURL, reqData, testutil.StatusOK(re))
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		var followerCfg config.Config
		err = testutil.ReadGetJSON(re, tests.TestDialClient, followerURL("/config"), &followerCfg)
		re.NoError(err)
		fmt.Println(followerCfg.Replication.MaxReplicas)
		return followerCfg.Replication.MaxReplicas == 4.
	})

	// Case 4: GET /schedulers will be handled by primary
	schedulersURL := followerURL("/schedulers")
	var schedulers []string
	err = testutil.ReadGetJSON(re, tests.TestDialClient, schedulersURL, &schedulers,
		testutil.StatusOK(re))
	re.NoError(err)
}
