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

package router

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/core"
	rs "github.com/tikv/pd/pkg/mcs/router/server"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type serverTestSuite struct {
	suite.Suite
	ctx              context.Context
	cancel           context.CancelFunc
	cluster          *tests.TestCluster
	backendEndpoints string

	tsoCleanup    context.CancelFunc
	routerCleanup context.CancelFunc
	routerServer  *rs.Server
}

func TestServerTestSuite(t *testing.T) {
	suite.Run(t, new(serverTestSuite))
}

func TestServerTearDownAfterPartialSetup(t *testing.T) {
	for _, hasFailpoint := range []bool{false, true} {
		t.Run(fmt.Sprintf("failpoint-%t", hasFailpoint), func(t *testing.T) {
			s := &serverTestSuite{}
			s.SetT(t)
			s.ctx, s.cancel = context.WithCancel(t.Context())
			defer s.cancel()
			if hasFailpoint {
				s.Require().NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/router/server/speedUpMemberLoop", "return(true)"))
			}
			s.Require().NotPanics(s.TearDownTest)
			s.Require().ErrorIs(s.ctx.Err(), context.Canceled)
		})
	}
}

func (suite *serverTestSuite) setupCluster() {
	var err error
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 3)
	re.NoError(err)

	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leader := suite.cluster.GetServer(leaderName)
	suite.backendEndpoints = leader.GetAddr()
	re.NoError(leader.BootstrapCluster())
	// make pd client can work
	_, suite.tsoCleanup = tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())

	regions := tests.InitRegions(10)
	for _, region := range regions {
		re.NoError(suite.cluster.HandleRegionHeartbeat(region))
	}

	for i := range 2 {
		store := &metapb.Store{
			Id:            uint64(i + 1),
			Address:       fmt.Sprintf("mock://tikv-%d:100", i),
			State:         metapb.StoreState_Up,
			Version:       versioninfo.MinSupportedVersion(versioninfo.Version2_0).String(),
			LastHeartbeat: time.Now().UnixNano(),
		}

		tests.MustPutStore(re, suite.cluster, store)
	}
}

func (suite *serverTestSuite) tearDownCluster() {
	if suite.cancel != nil {
		suite.cancel()
	}
	if suite.tsoCleanup != nil {
		suite.tsoCleanup()
	}
	if suite.cluster != nil {
		suite.cluster.Destroy()
	}
}

func (suite *serverTestSuite) SetupTest() {
	// Leader changes can discard unflushed regions, so each test owns its cluster.
	suite.setupCluster()
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/router/server/speedUpMemberLoop", `return(true)`))
	var err error
	suite.routerServer, suite.routerCleanup, err = tests.StartSingleRouterServerWithoutCheck(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
	re.NoError(err)
	// check sync work well
	testutil.Eventually(re, func() bool {
		return suite.routerServer.IsReady() && suite.routerServer.GetBasicCluster().GetTotalRegionCount() == 10
	})
}

func (suite *serverTestSuite) TearDownTest() {
	defer suite.tearDownCluster()
	if suite.routerCleanup != nil {
		suite.routerCleanup()
		suite.routerCleanup = nil
	}
	if err := failpoint.Disable("github.com/tikv/pd/pkg/mcs/router/server/speedUpMemberLoop"); errors.Cause(err) != failpoint.ErrNotExist {
		suite.Require().NoError(err)
	}
	if suite.routerServer != nil {
		testutil.Eventually(suite.Require(), func() bool {
			return !suite.routerServer.IsReady()
		})
	}
}

func (suite *serverTestSuite) newPDClient() pd.Client {
	cli, err := pd.NewClientWithContext(suite.ctx, caller.TestComponent,
		[]string{suite.backendEndpoints}, pd.SecurityOption{}, opt.WithEnableFollowerHandle(true))
	suite.Require().NoError(err)
	return cli
}

func (suite *serverTestSuite) TestStoreAPI() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/customTimeout", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/customTimeout"))
	}()

	store1 := uint64(1)
	// make sure pd server can't support store grpc request
	cli := suite.newPDClient()
	defer cli.Close()
	_, err := cli.GetStore(suite.ctx, store1)
	re.Error(err)

	storeOp := opt.WithAllowRouterServiceHandleStoreRequest()
	// wait the router service watch the store info
	testutil.Eventually(re, func() bool {
		store, err := cli.GetStore(suite.ctx, store1, storeOp)
		if err != nil {
			return false
		}
		re.Equal(store1, store.GetId())
		return true
	})
	ctx, cancel := context.WithTimeout(suite.ctx, 3*time.Second)
	defer func() {
		cancel()
	}()
	for {
		select {
		case <-ctx.Done():
			_, err = cli.GetStore(suite.ctx, store1)
			re.Error(err)
			return
		default:
			stores, err := cli.GetAllStores(suite.ctx, storeOp)
			re.NoError(err)
			re.Len(stores, 2)
		}
	}
}

func (suite *serverTestSuite) TestRegionAPI() {
	re := suite.Require()
	const failPDRegionQuery = "github.com/tikv/pd/server/queryRegionMetError"
	re.NoError(failpoint.Enable(failPDRegionQuery, "return(true)"))
	defer func() { re.NoError(failpoint.Disable(failPDRegionQuery)) }()

	suite.Run("Requests", func() {
		re := suite.Require()
		cli := suite.newPDClient()
		defer cli.Close()
		_, err := cli.GetRegionByID(suite.ctx, 1)
		re.Error(err)

		suite.checkRegionAPI(cli)
		re.NoError(cli.UpdateOption(opt.EnableRouterClient, false))
		suite.checkRegionAPI(cli)
	})
	suite.Run("RouterServiceDown", func() {
		re := suite.Require()
		cli := suite.newPDClient()
		defer cli.Close()
		suite.waitForRegion(cli, 1)
		suite.routerCleanup()
		suite.routerCleanup = nil
		testutil.Eventually(re, func() bool {
			return !suite.routerServer.IsReady()
		})

		_, err := cli.GetRegionByID(suite.ctx, 1, opt.WithAllowRouterServiceHandle())
		re.Error(err)
	})
}

func (suite *serverTestSuite) waitForRegion(cli pd.Client, regionID uint64) *router.Region {
	re := suite.Require()
	var region *router.Region
	testutil.Eventually(re, func() bool {
		var err error
		region, err = cli.GetRegionByID(suite.ctx, regionID, opt.WithAllowRouterServiceHandle())
		if err != nil {
			return false
		}
		re.Equal(regionID, region.Meta.Id)
		return true
	})
	return region
}

func (suite *serverTestSuite) checkRegionAPI(cli pd.Client) {
	re := suite.Require()
	allowEnableRouterServiceOpt := opt.WithAllowRouterServiceHandle()
	regionID := uint64(1)
	r1 := suite.waitForRegion(cli, regionID)
	r0, err := cli.GetRegionByID(suite.ctx, 0, allowEnableRouterServiceOpt)
	re.NoError(err)
	re.Nil(r0)

	// get region by key
	r2, err := cli.GetRegion(suite.ctx, r1.Meta.GetStartKey(), allowEnableRouterServiceOpt)
	re.NoError(err)
	re.Equal(regionID, r2.Meta.Id)

	// get prev region by key
	r3, err := cli.GetPrevRegion(suite.ctx, r1.Meta.GetEndKey(), allowEnableRouterServiceOpt)
	re.NoError(err)
	re.Equal(regionID, r3.Meta.Id)
	// batch scan regions
	regionsResp, err := cli.BatchScanRegions(suite.ctx, []router.KeyRange{{StartKey: []byte(""), EndKey: []byte("")}}, 0, allowEnableRouterServiceOpt)
	re.NoError(err)
	re.GreaterOrEqual(len(regionsResp), 10)
}

func (suite *serverTestSuite) checkRegionSync(region *core.RegionInfo) *core.RegionInfo {
	re := suite.Require()
	next := region.Clone(core.WithIncVersion())
	re.NoError(suite.cluster.HandleRegionHeartbeat(next))
	testutil.Eventually(re, func() bool {
		synced := suite.routerServer.GetBasicCluster().GetRegion(next.GetID())
		return synced != nil && synced.GetRegionEpoch().GetVersion() == next.GetRegionEpoch().GetVersion()
	})
	return next
}

func (suite *serverTestSuite) TestBasicSync() {
	re := suite.Require()
	region := suite.routerServer.GetBasicCluster().GetRegion(1)
	re.Equal(uint64(1), region.GetRegionEpoch().GetVersion())
	region = suite.checkRegionSync(region)

	// Resign the PD leader to exercise reconnection to the next leader.
	testutil.Eventually(re, func() bool {
		return suite.cluster.ResignLeader() == nil
	})
	suite.cluster.WaitLeader()
	region = suite.checkRegionSync(region)

	const syncError = "github.com/tikv/pd/pkg/mcs/router/server/syncMetError"
	re.NoError(failpoint.Enable(syncError, `1*return(true)`))
	defer func() { re.NoError(failpoint.Disable(syncError)) }()
	suite.checkRegionSync(region)

	// test for http api and metrics
	transport := http.DefaultTransport.(*http.Transport).Clone()
	httpClient := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	url := suite.routerServer.GetAddr() + "/status"
	resp, err := httpClient.Get(url)
	re.NoError(err)
	re.NoError(resp.Body.Close())
	re.Equal(http.StatusOK, resp.StatusCode)

	url = suite.routerServer.GetAddr() + "/metrics"
	resp, err = httpClient.Get(url)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode)
	defer func() { re.NoError(resp.Body.Close()) }()
	body, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Contains(string(body), "grpc_server_handled_total")
}

func (suite *serverTestSuite) TestSyncAfterFirstPDMemberStops() {
	re := suite.Require()
	// The router probes the PD members in member list order to find the leader.
	// Make the first member the leader, so that after it stops, the router can
	// reach the new leader only if the probe of the stopped member ends.
	members, err := suite.routerServer.GetClient().MemberList(suite.ctx)
	re.NoError(err)
	first := members.Members[0]
	firstServer := suite.cluster.GetServer(first.Name)
	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	region := suite.routerServer.GetBasicCluster().GetRegion(1)
	if leaderName != first.Name {
		leader := suite.cluster.GetServer(leaderName)
		testutil.Eventually(re, func() bool {
			return leader.MoveEtcdLeader(leader.GetServerID(), first.ID) == nil
		})
		re.Equal(first.Name, suite.cluster.WaitLeaderChange(leaderName))
	}
	region = suite.checkRegionSync(region)
	// The router etcd client starts with suite.backendEndpoints as its only
	// endpoint. Stopping that member before the client learns the others would
	// fail the member list instead of the probe under test.
	testutil.Eventually(re, func() bool {
		return len(suite.routerServer.GetClient().Endpoints()) > 1
	})

	re.NoError(firstServer.Stop())
	re.NotEmpty(suite.cluster.WaitLeaderChange(first.Name))
	// Only the PD leader serves region sync, so the change reaches the router
	// only after its scan gets past the stopped member to the new leader.
	suite.checkRegionSync(region)
}
