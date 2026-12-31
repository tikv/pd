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

package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/constants"
	clierrs "github.com/tikv/pd/client/errs"
	pdHttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	cb "github.com/tikv/pd/client/pkg/circuitbreaker"
	"github.com/tikv/pd/client/pkg/retry"
	sd "github.com/tikv/pd/client/servicediscovery"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
	"github.com/tikv/pd/tests/integrations/mcs/utils"
)

const (
	tsoRequestConcurrencyNumber = 5
	tsoRequestRound             = 30
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestClientLeaderChange(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()

	endpoints := runServer(re, cluster)
	endpointsWithWrongURL := slices.Clone(endpoints)
	// inject wrong http scheme
	for i := range endpointsWithWrongURL {
		endpointsWithWrongURL[i] = "https://" + strings.TrimPrefix(endpointsWithWrongURL[i], "http://")
	}
	cli := setupCli(ctx, re, endpointsWithWrongURL)
	defer cli.Close()
	innerCli, ok := cli.(interface{ GetServiceDiscovery() sd.ServiceDiscovery })
	re.True(ok)

	var ts1, ts2 uint64
	testutil.Eventually(re, func() bool {
		p1, l1, err := cli.GetTS(context.TODO())
		if err == nil {
			ts1 = tsoutil.ComposeTS(p1, l1)
			return true
		}
		t.Log(err)
		return false
	})
	re.True(cluster.CheckTSOUnique(ts1))

	leader := cluster.GetLeader()
	waitLeader(re, innerCli.GetServiceDiscovery(), cluster.GetServer(leader))

	err = cluster.GetServer(leader).Stop()
	re.NoError(err)
	leader = cluster.WaitLeader()
	re.NotEmpty(leader)

	waitLeader(re, innerCli.GetServiceDiscovery(), cluster.GetServer(leader))

	// Check TS won't fall back after leader changed.
	testutil.Eventually(re, func() bool {
		p2, l2, err := cli.GetTS(context.TODO())
		if err == nil {
			ts2 = tsoutil.ComposeTS(p2, l2)
			return true
		}
		t.Log(err)
		return false
	})
	re.True(cluster.CheckTSOUnique(ts2))
	re.Less(ts1, ts2)

	// Check URL list.
	cli.Close()
	urls := innerCli.GetServiceDiscovery().GetServiceURLs()
	sort.Strings(urls)
	sort.Strings(endpoints)
	re.Equal(endpoints, urls)
}

func TestLeaderTransferAndMoveCluster(t *testing.T) {
	as := assert.New(t)
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	}()
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()

	endpoints := runServer(re, cluster)
	cli := setupCli(ctx, re, endpoints)
	defer cli.Close()

	var lastTS uint64
	testutil.Eventually(re, func() bool {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			lastTS = tsoutil.ComposeTS(physical, logical)
			return true
		}
		t.Log(err)
		return false
	})
	re.True(cluster.CheckTSOUnique(lastTS))

	// Start a goroutine the make sure TS won't fall back.
	quit := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-quit:
				return
			default:
			}

			physical, logical, err := cli.GetTS(context.TODO())
			if err == nil {
				ts := tsoutil.ComposeTS(physical, logical)
				if !as.True(cluster.CheckTSOUnique(ts)) || !as.Less(lastTS, ts) {
					return
				}
				lastTS = ts
			}
			time.Sleep(time.Millisecond)
		}
	})
	defer func() {
		close(quit)
		wg.Wait()
	}()

	// Transfer leader.
	for range 3 {
		oldLeaderName := cluster.WaitLeader()
		err := cluster.GetServer(oldLeaderName).ResignLeaderWithRetry()
		re.NoError(err)
		newLeaderName := cluster.WaitLeaderChange(oldLeaderName)
		re.NotEmpty(newLeaderName)
	}

	// ABC->ABCDEF
	oldServers := maps.Clone(cluster.GetServers())
	oldLeaderName := cluster.WaitLeader()
	var survivor *tests.TestServer
	for range 3 {
		// etcd requires five seconds of healthy peer connections before adding a voter.
		time.Sleep(5 * time.Second)
		servers := maps.Clone(cluster.GetServers())
		newPD, err := cluster.Join(ctx)
		re.NoError(err)
		// Bootstrap can read any peer's local membership, so wait for every
		// running peer to apply the addition before starting the new member.
		testutil.Eventually(re, func() bool {
			for _, srv := range servers {
				members := srv.GetServer().GetMember().Etcd().Server.Cluster().Members()
				if len(members) != len(servers)+1 {
					return false
				}
			}
			return true
		})
		re.NoError(newPD.Run())
		if survivor == nil {
			// Use the first surviving peer's local client for later removals.
			// Its connections have passed the health window by the last join.
			survivor = newPD
		}
		oldLeaderName = cluster.WaitLeader()
	}

	// ABCDEF->DEF
	oldNames := make([]string, 0)
	member := survivor.GetServer().GetMember()
	for _, s := range oldServers {
		oldNames = append(oldNames, s.GetServer().GetMemberInfo().GetName())
		removedID := s.GetServer().GetMember().ID()
		_, err = etcdutil.RemoveEtcdMember(member.Client(), removedID)
		re.NoError(err)
		err = s.Stop()
		re.NoError(err)
		cluster.DeleteServer(s.GetServer().GetMemberInfo().GetName())
		testutil.Eventually(re, func() bool {
			leader := member.GetEtcdLeader()
			return leader != 0 && leader != removedID
		})
	}
	newLeaderName := cluster.WaitLeader()
	re.NotEmpty(newLeaderName)
	re.NotEqual(oldLeaderName, newLeaderName)
	re.NotContains(oldNames, newLeaderName)
}

func TestGetTSAfterTransferLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 2)
	re.NoError(err)
	defer cluster.Destroy()
	endpoints := runServer(re, cluster)
	leader := cluster.WaitLeader()
	re.NotEmpty(leader)

	cli := setupCli(ctx, re, endpoints, opt.WithCustomTimeoutOption(10*time.Second))
	defer cli.Close()

	var leaderSwitched atomic.Bool
	cli.GetServiceDiscovery().AddLeaderSwitchedCallback(func(string) error {
		leaderSwitched.Store(true)
		return nil
	})
	err = cluster.GetServer(leader).ResignLeaderWithRetry()
	re.NoError(err)
	newLeader := cluster.WaitLeaderChange(leader)
	re.NotEmpty(newLeader)
	leader = cluster.WaitLeader()
	re.NotEmpty(leader)
	err = cli.GetServiceDiscovery().CheckMemberChanged()
	re.NoError(err)

	testutil.Eventually(re, leaderSwitched.Load)
	// The leader stream must be updated after the leader switch is sensed by the client.
	_, _, err = cli.GetTS(context.TODO())
	re.NoError(err)
}

func TestTSOFollowerProxy(t *testing.T) {
	as := assert.New(t)
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()

	endpoints := runServer(re, cluster)
	cli1 := setupCli(ctx, re, endpoints)
	defer cli1.Close()
	cli2 := setupCli(ctx, re, endpoints)
	defer cli2.Close()
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/speedUpTsoDispatcherUpdateInterval", "return(true)"))
	err = cli2.UpdateOption(opt.EnableTSOFollowerProxy, true)
	re.NoError(err)

	var wg sync.WaitGroup
	wg.Add(tsoRequestConcurrencyNumber)
	for range tsoRequestConcurrencyNumber {
		go func() {
			defer wg.Done()
			var lastTS uint64
			for range tsoRequestRound {
				physical, logical, err := cli2.GetTS(context.Background())
				if !as.NoError(err) {
					return
				}
				ts := tsoutil.ComposeTS(physical, logical)
				if !as.Less(lastTS, ts) {
					return
				}
				lastTS = ts
				// After requesting with the follower proxy, request with the leader directly.
				physical, logical, err = cli1.GetTS(context.Background())
				if !as.NoError(err) {
					return
				}
				ts = tsoutil.ComposeTS(physical, logical)
				if !as.Less(lastTS, ts) {
					return
				}
				lastTS = ts
			}
		}()
	}
	wg.Wait()

	followerServer := cluster.GetServer(cluster.GetFollower())
	re.NoError(followerServer.Stop())
	ch := make(chan struct{})
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/server/delayStartServer", func() {
		// Server is not in `Running` state, so the follower proxy should return
		// error while create stream.
		ch <- struct{}{}
	}))
	wg.Go(func() {
		as.NoError(followerServer.Run())
	})
	re.Eventually(func() bool {
		_, _, err := cli2.GetTS(context.Background())
		if err == nil {
			return false
		}
		return strings.Contains(err.Error(), "server not started")
	}, 3*time.Second, 10*time.Millisecond)
	<-ch
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/delayStartServer"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/speedUpTsoDispatcherUpdateInterval"))
	wg.Wait()

	// Disable the follower proxy and check if the stream is updated.
	err = cli2.UpdateOption(opt.EnableTSOFollowerProxy, false)
	re.NoError(err)

	wg.Add(tsoRequestConcurrencyNumber)
	for range tsoRequestConcurrencyNumber {
		go func() {
			defer wg.Done()
			var lastTS uint64
			for range tsoRequestRound {
				physical, logical, err := cli2.GetTS(context.Background())
				if err != nil {
					// It can only be the context canceled error caused by the stale stream cleanup.
					if !as.ErrorContains(err, "context canceled") {
						return
					}
					continue
				}
				if !as.NoError(err) {
					return
				}
				ts := tsoutil.ComposeTS(physical, logical)
				if !as.Less(lastTS, ts) {
					return
				}
				lastTS = ts
				// After requesting with the follower proxy, request with the leader directly.
				physical, logical, err = cli1.GetTS(context.Background())
				if !as.NoError(err) {
					return
				}
				ts = tsoutil.ComposeTS(physical, logical)
				if !as.Less(lastTS, ts) {
					return
				}
				lastTS = ts
			}
			// Ensure at least one request is successful.
			as.NotEmpty(lastTS)
		}()
	}
	wg.Wait()
}

func TestTSOFollowerProxyWithTSOService(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode", `return(true)`))
	ctx := t.Context()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	err = cluster.RunInitialServers()
	re.NoError(err)
	leaderName := cluster.WaitLeader()
	pdLeaderServer := cluster.GetServer(leaderName)
	re.NoError(pdLeaderServer.BootstrapCluster())
	backendEndpoints := pdLeaderServer.GetAddr()
	tsoCluster, err := tests.NewTestTSOCluster(ctx, 2, backendEndpoints)
	re.NoError(err)
	defer tsoCluster.Destroy()
	tsoCluster.WaitForDefaultPrimaryServing(re)
	cli := utils.SetupClientWithKeyspaceID(ctx, re, constants.DefaultKeyspaceID, strings.Split(backendEndpoints, ","))
	re.NotNil(cli)
	defer cli.Close()
	// TSO service does not support the follower proxy, so enabling it should fail.
	err = cli.UpdateOption(opt.EnableTSOFollowerProxy, true)
	re.Error(err)
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode"))
}

// TestUnavailableTimeAfterLeaderIsReady is used to test https://github.com/tikv/pd/issues/5207
func TestUnavailableTimeAfterLeaderIsReady(t *testing.T) {
	as := assert.New(t)
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()

	endpoints := runServer(re, cluster)
	cli := setupCli(ctx, re, endpoints)
	defer cli.Close()

	var wg sync.WaitGroup
	var maxUnavailableTime, leaderReadyTime time.Time
	getTsoFunc := func() {
		defer wg.Done()
		var lastTS uint64
		for range tsoRequestRound {
			physical, logical, err := cli.GetTS(context.Background())
			ts := tsoutil.ComposeTS(physical, logical)
			if err != nil {
				maxUnavailableTime = time.Now()
				continue
			}
			if !as.Less(lastTS, ts) {
				return
			}
			lastTS = ts
		}
	}

	// test resign pd leader or stop pd leader
	wg.Add(1 + 1)
	go getTsoFunc()
	go func() {
		defer wg.Done()
		leader := cluster.GetLeaderServer()
		err := leader.Stop()
		if !as.NoError(err) || !as.NotEmpty(cluster.WaitLeader()) {
			return
		}
		leaderReadyTime = time.Now()
		err = tests.RunServers([]*tests.TestServer{leader})
		as.NoError(err)
	}()
	wg.Wait()
	re.Less(maxUnavailableTime.UnixMilli(), leaderReadyTime.Add(1*time.Second).UnixMilli())

	// test kill pd leader pod or network of leader is unreachable
	wg.Add(1 + 1)
	maxUnavailableTime, leaderReadyTime = time.Time{}, time.Time{}
	go getTsoFunc()
	go func() {
		defer wg.Done()
		leader := cluster.GetLeaderServer()
		if !as.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/unreachableNetwork", "return(true)")) {
			return
		}
		err := leader.Stop()
		if !as.NoError(err) || !as.NotEmpty(cluster.WaitLeader()) {
			return
		}
		if !as.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/unreachableNetwork")) {
			return
		}
		leaderReadyTime = time.Now()
	}()
	wg.Wait()
	re.Less(maxUnavailableTime.UnixMilli(), leaderReadyTime.Add(1*time.Second).UnixMilli())
}

type followerForwardAndHandleTestSuite struct {
	suite.Suite
	ctx   context.Context
	clean context.CancelFunc

	cluster   *tests.TestCluster
	endpoints []string
	regionID  uint64
}

func TestFollowerForwardAndHandleTestSuite(t *testing.T) {
	suite.Run(t, new(followerForwardAndHandleTestSuite))
}

func (suite *followerForwardAndHandleTestSuite) SetupSuite() {
	re := suite.Require()
	suite.ctx, suite.clean = context.WithCancel(context.Background())
	sd.MemberHealthCheckInterval = 100 * time.Millisecond
	cluster, err := tests.NewTestCluster(suite.ctx, 3)
	re.NoError(err)
	suite.cluster = cluster
	suite.endpoints = runServer(re, cluster)
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGRPCClient(suite.ctx, re, leader.GetAddr())
	defer conn.Close()
	suite.regionID = regionIDAllocator.alloc()
	testutil.Eventually(re, func() bool {
		stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
		if err != nil {
			return false
		}
		defer func() {
			_ = stream.CloseSend()
		}()
		region := &metapb.Region{
			Id: suite.regionID,
			RegionEpoch: &metapb.RegionEpoch{
				ConfVer: 1,
				Version: 1,
			},
			Peers: peers,
		}
		req := &pdpb.RegionHeartbeatRequest{
			Header: newHeader(),
			Region: region,
			Leader: peers[0],
		}
		err = stream.Send(req)
		re.NoError(err)
		_, err = stream.Recv()
		return err == nil
	})
}

func (suite *followerForwardAndHandleTestSuite) TearDownSuite() {
	suite.clean()
	suite.cluster.Destroy()
}

func (suite *followerForwardAndHandleTestSuite) TestGetRegionByFollowerForwarding() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	cli := setupCli(ctx, re, suite.endpoints, opt.WithForwardingOption(true), opt.WithEnableRouterClient(false))
	defer cli.Close()
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/unreachableNetwork1", "return(true)"))
	waitServiceClientAvailability(re, cli.GetServiceDiscovery(), "", false)
	r, err := cli.GetRegion(context.Background(), []byte("a"))
	re.NoError(err)
	re.NotNil(r)

	re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/unreachableNetwork1"))
	waitServiceClientAvailability(re, cli.GetServiceDiscovery(), "", true)
	r, err = cli.GetRegion(context.Background(), []byte("a"))
	re.NoError(err)
	re.NotNil(r)
}

// case 1: unreachable -> normal
func (suite *followerForwardAndHandleTestSuite) TestGetTsoByFollowerForwarding1() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/unreachableNetwork", "return(true)"))
	cli := setupCli(ctx, re, suite.endpoints, opt.WithForwardingOption(true), opt.WithEnableRouterClient(false))
	defer cli.Close()

	var lastTS uint64
	testutil.Eventually(re, func() bool {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			lastTS = tsoutil.ComposeTS(physical, logical)
			return true
		}
		suite.T().Log(err)
		return false
	})

	lastTS = checkTS(re, cli, lastTS)
	waitForTSOLeaderStreamRecovery(re)
	checkTS(re, cli, lastTS)

	re.NoError(failpoint.Enable("github.com/tikv/pd/client/responseNil", "return(true)"))
	regions, err := cli.BatchScanRegions(ctx, []router.KeyRange{{StartKey: []byte(""), EndKey: []byte("")}}, 100)
	re.NoError(err)
	re.Empty(regions)
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/responseNil"))
	regions, err = cli.BatchScanRegions(ctx, []router.KeyRange{{StartKey: []byte(""), EndKey: []byte("")}}, 100)
	re.NoError(err)
	re.Len(regions, 1)
}

// case 2: unreachable -> leader transfer -> normal
func (suite *followerForwardAndHandleTestSuite) TestGetTsoByFollowerForwarding2() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/unreachableNetwork", "return(true)"))
	cli := setupCli(ctx, re, suite.endpoints, opt.WithForwardingOption(true))
	defer cli.Close()

	var lastTS uint64
	testutil.Eventually(re, func() bool {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			lastTS = tsoutil.ComposeTS(physical, logical)
			return true
		}
		suite.T().Log(err)
		return false
	})

	lastTS = checkTS(re, cli, lastTS)
	oldLeaderName := suite.cluster.WaitLeader()
	re.NoError(suite.cluster.GetServer(oldLeaderName).ResignLeaderWithRetry())
	re.NotEmpty(suite.cluster.WaitLeaderChange(oldLeaderName))
	lastTS = checkTS(re, cli, lastTS)

	waitForTSOLeaderStreamRecovery(re)
	checkTS(re, cli, lastTS)
}

// case 3: network partition between client and follower A -> transfer leader to follower A -> normal
func (suite *followerForwardAndHandleTestSuite) TestGetTsoAndRegionByFollowerForwarding() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	cluster := suite.cluster
	leader := cluster.GetLeaderServer()

	follower := cluster.GetServer(cluster.GetFollower())
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/pkg/utils/grpcutil/unreachableNetwork2", fmt.Sprintf("return(\"%s\")", follower.GetAddr())))

	cli := setupCli(ctx, re, suite.endpoints, opt.WithForwardingOption(true), opt.WithEnableRouterClient(false))
	defer cli.Close()
	var lastTS uint64
	testutil.Eventually(re, func() bool {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			lastTS = tsoutil.ComposeTS(physical, logical)
			return true
		}
		suite.T().Log(err)
		return false
	})
	lastTS = checkTS(re, cli, lastTS)
	r, err := cli.GetRegion(context.Background(), []byte("a"))
	re.NoError(err)
	re.NotNil(r)
	err = leader.GetServer().GetMember().ResignEtcdLeader(leader.GetServer().Context(),
		leader.GetServer().Name(), follower.GetServer().Name())
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	testutil.Eventually(re, func() bool {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			lastTS = tsoutil.ComposeTS(physical, logical)
			return true
		}
		suite.T().Log(err)
		return false
	})
	lastTS = checkTS(re, cli, lastTS)
	testutil.Eventually(re, func() bool {
		r, err = cli.GetRegion(context.Background(), []byte("a"))
		if err == nil && r != nil {
			return true
		}
		return false
	})

	re.NoError(failpoint.Disable("github.com/tikv/pd/client/pkg/utils/grpcutil/unreachableNetwork2"))
	testutil.Eventually(re, func() bool {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			lastTS = tsoutil.ComposeTS(physical, logical)
			return true
		}
		suite.T().Log(err)
		return false
	})
	lastTS = checkTS(re, cli, lastTS)
	testutil.Eventually(re, func() bool {
		r, err = cli.GetRegion(context.Background(), []byte("a"))
		if err == nil && r != nil {
			return true
		}
		return false
	})
}

func (suite *followerForwardAndHandleTestSuite) TestGetRegionFromLeaderWhenNetworkErr() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	cluster := suite.cluster
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()

	follower := cluster.GetServer(cluster.GetFollower())
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/pkg/utils/grpcutil/unreachableNetwork2", fmt.Sprintf("return(\"%s\")", follower.GetAddr())))

	// TODO: enable router client after fixing the issue that router client
	cli := setupCli(ctx, re, suite.endpoints, opt.WithEnableRouterClient(false))
	defer cli.Close()

	err := cluster.GetLeaderServer().GetServer().GetMember().ResignEtcdLeader(ctx, leader.GetServer().Name(), follower.GetServer().Name())
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())

	// here is just for trigger the leader change.
	_, err = cli.GetRegion(context.Background(), []byte("a"))
	re.Error(err)

	testutil.Eventually(re, func() bool {
		return cli.GetLeaderURL() == follower.GetAddr()
	})
	r, err := cli.GetRegion(context.Background(), []byte("a"))
	re.Error(err)
	re.Nil(r)

	re.NoError(failpoint.Disable("github.com/tikv/pd/client/pkg/utils/grpcutil/unreachableNetwork2"))
	err = cli.GetServiceDiscovery().CheckMemberChanged()
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		r, err = cli.GetRegion(context.Background(), []byte("a"))
		if err == nil && r != nil {
			return true
		}
		return false
	})
}

func (suite *followerForwardAndHandleTestSuite) TestGetRegionFromFollower() {
	re := suite.Require()
	ctx := suite.T().Context()
	cli := setupCli(ctx, re, suite.endpoints, opt.WithEnableRouterClient(false))
	defer cli.Close()
	re.NoError(cli.UpdateOption(opt.EnableFollowerHandle, true))

	cluster := suite.cluster
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()
	follower := cluster.GetServer(cluster.GetFollower())
	testutil.Eventually(re, func() bool {
		for _, server := range cluster.GetServers() {
			if !server.IsLeader() && !server.GetServer().DirectlyGetRaftCluster().GetRegionSyncer().IsRunning() {
				return false
			}
		}
		return true
	})

	const unreachable = "github.com/tikv/pd/client/servicediscovery/unreachableNetwork1"
	const fastCheck = "github.com/tikv/pd/client/servicediscovery/fastCheckAvailable"
	for _, tc := range []struct {
		name        string
		unreachable string
		extraFault  string
	}{
		{name: "healthy"},
		{name: "leader unavailable", unreachable: leader.GetAddr()},
		{name: "follower unavailable", unreachable: follower.GetAddr()},
		{name: "leader unavailable after recovery", unreachable: leader.GetAddr(), extraFault: fastCheck},
	} {
		suite.Run(tc.name, func() {
			t := suite.T()
			re := suite.Require()
			if tc.unreachable != "" {
				re.NoError(failpoint.Enable(unreachable, fmt.Sprintf("return(%q)", tc.unreachable)))
				t.Cleanup(func() { re.NoError(failpoint.Disable(unreachable)) })
			}
			if tc.extraFault != "" {
				re.NoError(failpoint.Enable(tc.extraFault, "return(true)"))
				t.Cleanup(func() { re.NoError(failpoint.Disable(tc.extraFault)) })
			}
			if tc.unreachable != "" {
				waitServiceClientAvailability(re, cli.GetServiceDiscovery(), tc.unreachable, false)
			}
			for range 10 {
				region, err := cli.GetRegion(ctx, []byte("a"), opt.WithAllowFollowerHandle())
				re.NoError(err)
				re.NotNil(region)
				re.Equal(suite.regionID, region.Meta.GetId())
			}
		})
		if tc.unreachable != "" {
			waitServiceClientAvailability(re, cli.GetServiceDiscovery(), tc.unreachable, true)
		}
	}
}

func (suite *followerForwardAndHandleTestSuite) TestGetTSFuture() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/shortDispatcherChannel", "return(true)"))

	cli := setupCli(ctx, re, suite.endpoints)

	ctxs := make([]context.Context, 20)
	cancels := make([]context.CancelFunc, 20)
	for i := range 20 {
		ctxs[i], cancels[i] = context.WithCancel(ctx)
	}
	start := time.Now()
	wg1 := sync.WaitGroup{}
	wg2 := sync.WaitGroup{}
	wg3 := sync.WaitGroup{}
	wg1.Go(func() {
		<-time.After(time.Second)
		for i := range 20 {
			cancels[i]()
		}
	})
	wg2.Go(func() {
		cli.Close()
	})
	wg3.Go(func() {
		for i := range 20 {
			cli.GetTSAsync(ctxs[i])
		}
	})
	wg1.Wait()
	wg2.Wait()
	wg3.Wait()
	re.Less(time.Since(start), time.Second*2)
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/shortDispatcherChannel"))
}

func checkTS(re *require.Assertions, cli pd.Client, lastTS uint64) uint64 {
	for range tsoRequestRound {
		physical, logical, err := cli.GetTS(context.TODO())
		if err == nil {
			ts := tsoutil.ComposeTS(physical, logical)
			re.Less(lastTS, ts)
			lastTS = ts
		}
		time.Sleep(time.Millisecond)
	}
	return lastTS
}

func runServer(re *require.Assertions, cluster *tests.TestCluster) []string {
	err := cluster.RunInitialServers()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	leaderServer := cluster.GetLeaderServer()
	re.NoError(leaderServer.BootstrapCluster())

	testServers := cluster.GetServers()
	endpoints := make([]string, 0, len(testServers))
	for _, s := range testServers {
		endpoints = append(endpoints, s.GetConfig().AdvertiseClientUrls)
	}
	return endpoints
}

func setupCli(ctx context.Context, re *require.Assertions, endpoints []string, opts ...opt.ClientOption) pd.Client {
	cli, err := pd.NewClientWithContext(ctx, caller.TestComponent,
		endpoints, pd.SecurityOption{}, opts...)
	re.NoError(err)
	return cli
}

func waitLeader(re *require.Assertions, cli sd.ServiceDiscovery, leader *tests.TestServer) {
	testutil.Eventually(re, func() bool {
		cli.ScheduleCheckMemberChanged()
		return cli.GetServingURL() == leader.GetConfig().ClientUrls && leader.GetAddr() == cli.GetServingURL()
	})
}

func TestConfigTTLAfterTransferLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()
	err = cluster.RunInitialServers()
	re.NoError(err)
	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leader := cluster.GetServer(leaderName)
	re.NoError(leader.BootstrapCluster())
	// Keep the temporary values alive through configuration writes and leader transfer.
	addr := fmt.Sprintf("%s/pd/api/v1/config?ttlSecond=300", leader.GetAddr())
	postData, err := json.Marshal(map[string]any{
		"schedule.max-snapshot-count":             999,
		"schedule.enable-location-replacement":    false,
		"schedule.max-merge-region-size":          999,
		"schedule.max-merge-region-keys":          999,
		"schedule.scheduler-max-waiting-operator": 999,
		"schedule.leader-schedule-limit":          999,
		"schedule.region-schedule-limit":          999,
		"schedule.hot-region-schedule-limit":      999,
		"schedule.replica-schedule-limit":         999,
		"schedule.merge-schedule-limit":           999,
	})
	re.NoError(err)
	resp, err := leader.GetHTTPClient().Post(addr, "application/json", bytes.NewBuffer(postData))
	re.NoError(err)
	defer func() {
		re.NoError(resp.Body.Close())
	}()
	re.Equal(http.StatusOK, resp.StatusCode)
	testutil.Eventually(re, func() bool {
		options := leader.GetPersistOptions()
		return options != nil &&
			options.GetMaxSnapshotCount() == 999 &&
			!options.IsLocationReplacementEnabled()
	})
	re.NoError(cluster.GetServer(leaderName).ResignLeaderWithRetry())
	newLeaderName := cluster.WaitLeaderChange(leaderName)
	re.NotEmpty(newLeaderName)
	leader = cluster.GetServer(newLeaderName)
	re.NotNil(leader)
	testutil.Eventually(re, func() bool {
		options := leader.GetPersistOptions()
		if options == nil {
			return false
		}
		return options.GetMaxSnapshotCount() == 999 &&
			!options.IsLocationReplacementEnabled() &&
			options.GetMaxMergeRegionSize() == 999 &&
			options.GetMaxMergeRegionKeys() == 999 &&
			options.GetSchedulerMaxWaitingOperator() == 999 &&
			options.GetLeaderScheduleLimit() == 999 &&
			options.GetRegionScheduleLimit() == 999 &&
			options.GetHotRegionScheduleLimit() == 999 &&
			options.GetReplicaScheduleLimit() == 999 &&
			options.GetMergeScheduleLimit() == 999
	})
}

type idAllocator struct {
	allocator *mockid.IDAllocator
}

func (i *idAllocator) alloc() uint64 {
	// This error will be always nil.
	id, _, _ := i.allocator.Alloc(1)
	return id
}

var (
	regionIDAllocator = &idAllocator{allocator: &mockid.IDAllocator{}}
	// Note: IDs below are entirely arbitrary. They are only for checking
	// whether GetRegion/GetStore works.
	// If we alloc ID in client in the future, these IDs must be updated.
	stores = []*metapb.Store{
		{Id: 1,
			Address: "mock://tikv-1:1",
		},
		{Id: 2,
			Address: "mock://tikv-2:2",
		},
		{Id: 3,
			Address: "mock://tikv-3:3",
		},
		{Id: 4,
			Address: "mock://tikv-4:4",
		},
	}

	peers = []*metapb.Peer{
		{Id: regionIDAllocator.alloc(),
			StoreId: stores[0].GetId(),
		},
		{Id: regionIDAllocator.alloc(),
			StoreId: stores[1].GetId(),
		},
		{Id: regionIDAllocator.alloc(),
			StoreId: stores[2].GetId(),
		},
	}
)

type clientTestSuiteImpl struct {
	suite.Suite
	ctx             context.Context
	clean           context.CancelFunc
	cluster         *tests.TestCluster
	srv             *server.Server
	grpcSvr         *server.GrpcServer
	client          pd.Client
	grpcPDClient    pdpb.PDClient
	conn            *grpc.ClientConn
	regionHeartbeat pdpb.PD_RegionHeartbeatClient
	reportBucket    pdpb.PD_ReportBucketsClient
}

func (suite *clientTestSuiteImpl) setup() {
	var err error
	re := suite.Require()
	suite.ctx, suite.clean = context.WithCancel(context.Background())

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	suite.cluster, err = tests.NewTestCluster(suite.ctx, 1)
	re.NoError(err)
	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	suite.srv = suite.cluster.GetLeaderServer().GetServer()
	suite.grpcPDClient, suite.conn = testutil.MustNewGRPCClient(suite.ctx, re, suite.srv.GetAddr())
	suite.grpcSvr = &server.GrpcServer{Server: suite.srv}

	tests.MustWaitLeader(re, []*server.Server{suite.srv})
	bootstrapServer(re, newHeader(), suite.grpcPDClient)

	suite.client = setupCli(suite.ctx, re, suite.srv.GetEndpoints())

	suite.regionHeartbeat, err = suite.grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	suite.reportBucket, err = suite.grpcPDClient.ReportBuckets(suite.ctx)
	re.NoError(err)
	cluster := suite.srv.GetRaftCluster()
	re.NotNil(cluster)
	now := time.Now().UnixNano()
	for _, store := range stores {
		_, err = suite.grpcSvr.PutStore(context.Background(), &pdpb.PutStoreRequest{
			Header: newHeader(),
			Store: &metapb.Store{
				Id:            store.Id,
				Address:       store.Address,
				LastHeartbeat: now,
			},
		})
		re.NoError(err)

		_, err = suite.grpcSvr.StoreHeartbeat(context.Background(), &pdpb.StoreHeartbeatRequest{
			Header: newHeader(),
			Stats: &pdpb.StoreStats{
				StoreId:   store.GetId(),
				Capacity:  uint64(10 * units.GiB),
				UsedSize:  uint64(9 * units.GiB),
				Available: uint64(1 * units.GiB),
			},
		})
		re.NoError(err)
	}
	cluster.GetOpts().(*config.PersistOptions).SetRegionBucketEnabled(true)
}

func (suite *clientTestSuiteImpl) tearDown() {
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	suite.client.Close()
	_ = suite.regionHeartbeat.CloseSend()
	_ = suite.reportBucket.CloseSend()
	if suite.conn != nil {
		_ = suite.conn.Close()
	}
	suite.clean()
	suite.cluster.Destroy()
}
func newHeader() *pdpb.RequestHeader {
	return &pdpb.RequestHeader{
		ClusterId: keypath.ClusterID(),
	}
}

func bootstrapServer(re *require.Assertions, header *pdpb.RequestHeader, client pdpb.PDClient) {
	regionID := regionIDAllocator.alloc()
	region := &metapb.Region{
		Id: regionID,
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
		Peers: peers[:1],
	}
	req := &pdpb.BootstrapRequest{
		Header: header,
		Store:  stores[0],
		Region: region,
	}
	resp, err := client.Bootstrap(context.Background(), req)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
}

type clientStatelessTestSuite struct {
	clientTestSuiteImpl
}

func TestClientStatelessTestSuite(t *testing.T) {
	suite.Run(t, new(clientStatelessTestSuite))
}

func (suite *clientStatelessTestSuite) SetupSuite() {
	suite.setup()
}

func (suite *clientStatelessTestSuite) TearDownSuite() {
	suite.tearDown()
}

func (suite *clientStatelessTestSuite) SetupTest() {
	suite.grpcSvr.DirectlyGetRaftCluster().ResetRegionCache()
}

func (suite *clientStatelessTestSuite) TestGetStore() {
	re := suite.Require()
	ctx := suite.T().Context()
	cluster := suite.srv.GetRaftCluster()
	re.NotNil(cluster)
	// Stores 0 through 2 back region heartbeats in the other suite tests.
	store := stores[3]
	id := store.GetId()
	getStore := func() *metapb.Store {
		actual, err := suite.client.GetStore(ctx, id)
		re.NoError(err)
		return actual
	}
	getAllStores := func(opts ...opt.GetStoreOption) []*metapb.Store {
		actual, err := suite.client.GetAllStores(ctx, opts...)
		re.NoError(err)
		return actual
	}
	findStore := func(actual []*metapb.Store) *metapb.Store {
		i := slices.IndexFunc(actual, func(candidate *metapb.Store) bool { return candidate.GetId() == id })
		re.NotEqual(-1, i)
		return actual[i]
	}

	before := cluster.GetStore(id).GetNodeState()
	up := getStore()
	re.NotNil(up)
	re.Contains([]metapb.NodeState{metapb.NodeState_Preparing, metapb.NodeState_Serving}, up.GetNodeState())
	re.Contains([]metapb.NodeState{before, cluster.GetStore(id).GetNodeState()}, up.GetNodeState())
	expected := typeutil.DeepClone(store, core.StoreFactory)
	expected.LastHeartbeat = up.GetLastHeartbeat()
	expected.NodeState = up.GetNodeState()
	re.Equal(expected, up)
	re.Len(getAllStores(), len(stores))

	re.NoError(cluster.RemoveStore(id, false))
	expected.State = metapb.StoreState_Offline
	expected.NodeState = metapb.NodeState_Removing
	re.Equal(expected, getStore())
	re.Equal(expected, findStore(getAllStores()))

	re.NoError(cluster.RemoveStore(id, true))
	// The background job may have buried the store before the RPC.
	if actual := getStore(); actual != nil {
		re.Equal(metapb.NodeState_Removing, actual.GetNodeState())
		re.True(actual.GetPhysicallyDestroyed())
	}
	destroyed := findStore(getAllStores())
	re.NotEqual(metapb.StoreState_Up, destroyed.GetState())
	re.True(destroyed.GetPhysicallyDestroyed())

	re.NoError(cluster.BuryStore(id, false))
	withoutTombstones := getAllStores(opt.WithExcludeTombstone())
	re.Len(withoutTombstones, len(stores)-1)
	for _, actual := range withoutTombstones {
		re.NotEqual(id, actual.GetId())
	}
}

func (suite *clientStatelessTestSuite) TestScatterRegion() {
	re := suite.Require()
	regionID := regionIDAllocator.alloc()
	testutil.Eventually(re, func() bool {
		err := suite.regionHeartbeat.Send(&pdpb.RegionHeartbeatRequest{
			Header: newHeader(),
			Region: &metapb.Region{
				Id: regionID,
				RegionEpoch: &metapb.RegionEpoch{
					ConfVer: 1,
					Version: 1,
				},
				Peers:    peers,
				StartKey: []byte("fff"),
				EndKey:   []byte("ggg"),
			},
			Leader: peers[0],
		})
		if err != nil {
			return false
		}
		scatterResp, err := suite.client.ScatterRegions(context.Background(), []uint64{regionID}, opt.WithGroup("test"), opt.WithRetry(1))
		if err != nil {
			return false
		}
		if scatterResp.FinishedPercentage != uint64(100) {
			re.Contains(scatterResp.FailedRegionsId, regionID)
			return false
		}
		re.Empty(scatterResp.FailedRegionsId)
		resp, err := suite.client.GetOperator(context.Background(), regionID)
		if err != nil {
			return false
		}
		if resp.GetRegionId() != regionID || string(resp.GetDesc()) != "scatter-region" {
			return false
		}
		return resp.GetStatus() == pdpb.OperatorStatus_RUNNING || resp.GetStatus() == pdpb.OperatorStatus_SUCCESS
	})

	// Test interface `ScatterRegion`.
	// TODO: Deprecate interface `ScatterRegion`.
	// create a new region as scatter operation from previous test might be running
	regionID = regionIDAllocator.alloc()
	testutil.Eventually(re, func() bool {
		err := suite.regionHeartbeat.Send(&pdpb.RegionHeartbeatRequest{
			Header: newHeader(),
			Region: &metapb.Region{
				Id: regionID,
				RegionEpoch: &metapb.RegionEpoch{
					ConfVer: 1,
					Version: 1,
				},
				Peers:    peers,
				StartKey: []byte("ggg"),
				EndKey:   []byte("hhh"),
			},
			Leader: peers[0],
		})
		if err != nil {
			return false
		}
		err = suite.client.ScatterRegion(context.Background(), regionID)
		if err != nil {
			return false
		}
		resp, err := suite.client.GetOperator(context.Background(), regionID)
		if err != nil {
			return false
		}
		if resp.GetRegionId() != regionID || string(resp.GetDesc()) != "scatter-region" {
			return false
		}
		return resp.GetStatus() == pdpb.OperatorStatus_RUNNING || resp.GetStatus() == pdpb.OperatorStatus_SUCCESS
	})
}

func TestClientRPCs(t *testing.T) {
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 1)
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	endpoints := runServer(re, cluster)
	etcd := cluster.GetLeaderServer().GetEtcdClient()

	t.Run("custom timeout", func(t *testing.T) {
		re := require.New(t)
		cli := setupCli(t.Context(), re, endpoints, opt.WithCustomTimeoutOption(time.Second))
		t.Cleanup(cli.Close)
		const fault = "github.com/tikv/pd/server/customTimeout"
		re.NoError(failpoint.Enable(fault, "return(true)"))
		t.Cleanup(func() { re.NoError(failpoint.Disable(fault)) })

		start := time.Now()
		_, err := cli.GetAllStores(t.Context())
		re.Error(err)
		elapsed := time.Since(start)
		re.GreaterOrEqual(elapsed, time.Second)
		re.Less(elapsed, 2*time.Second)
	})
	t.Run("close with pending TSO", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		cli := setupCli(ctx, re, endpoints)
		ts := cli.GetTSAsync(ctx)
		cli.Close()
		physical, logical, err := ts.Wait()
		if err == nil {
			re.Positive(physical)
			re.GreaterOrEqual(logical, int64(0))
		} else {
			re.True(errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled, "unexpected error: %v", err)
			re.Zero(physical)
			re.Zero(logical)
		}
		physical, logical, err = cli.GetTSAsync(ctx).Wait()
		re.ErrorIs(err, context.Canceled)
		re.Zero(physical)
		re.Zero(logical)
	})
	t.Run("metadata put and get", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		cli := setupCli(ctx, re, endpoints)
		t.Cleanup(cli.Close)
		key := []byte("/tidb/br-stream/meta_storage_test")
		first, err := cli.Put(ctx, key, []byte("1"))
		re.NoError(err)
		re.Empty(first.GetPrevKv())
		old, err := cli.Get(ctx, key)
		re.NoError(err)
		re.Len(old.GetKvs(), 1)
		re.Equal([]byte("1"), old.GetKvs()[0].GetValue())
		re.Positive(old.GetHeader().GetRevision())
		second, err := cli.Put(ctx, key, []byte("2"), opt.WithPrevKV())
		re.NoError(err)
		re.Equal([]byte("1"), second.GetPrevKv().GetValue())
		current, err := cli.Get(ctx, key)
		re.NoError(err)
		re.Len(current.GetKvs(), 1)
		re.Equal([]byte("2"), current.GetKvs()[0].GetValue())
		_, err = etcd.Delete(ctx, string(key))
		re.NoError(err)
		empty, err := cli.Get(ctx, key)
		re.NoError(err)
		re.Empty(empty.GetKvs())
	})
	t.Run("metadata watch", func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cli := setupCli(ctx, re, endpoints)
		t.Cleanup(cli.Close)
		key := "resource_group/meta_storage_watch"
		seed, err := etcd.Put(ctx, key+"/seed", "seed")
		re.NoError(err)
		snapshot, err := cli.Get(ctx, []byte(key+"/"), opt.WithPrefix())
		re.NoError(err)
		re.Len(snapshot.GetKvs(), 1)
		re.GreaterOrEqual(snapshot.GetHeader().GetRevision(), seed.Header.Revision)
		_, err = etcd.Put(ctx, key+"/a", "1")
		re.NoError(err)
		prefix, err := cli.Watch(ctx, []byte(key+"/"), opt.WithPrefix(), opt.WithPrevKV(), opt.WithRev(snapshot.GetHeader().GetRevision()+1))
		re.NoError(err)
		exact, err := cli.Watch(ctx, []byte(key+"/a"), opt.WithRev(snapshot.GetHeader().GetRevision()+1))
		re.NoError(err)
		_, err = etcd.Put(ctx, key+"/a", "2")
		re.NoError(err)
		_, err = etcd.Delete(ctx, key+"/a")
		re.NoError(err)
		_, err = etcd.Put(ctx, key+"/b", "marker")
		re.NoError(err)

		type event struct {
			key   string
			kind  meta_storagepb.Event_EventType
			value string
			prev  string
		}
		collect := func(watch <-chan *metastorage.WatchResponse, count int) []event {
			events := make([]event, 0, count)
			for len(events) < count {
				select {
				case resp, ok := <-watch:
					re.True(ok, "watch closed after %d events", len(events))
					for _, e := range resp.Events {
						events = append(events, event{
							string(e.GetKv().GetKey()), e.GetType(), string(e.GetKv().GetValue()), string(e.GetPrevKv().GetValue()),
						})
					}
				case <-ctx.Done():
					re.FailNow("watch timed out", "received %d of %d events", len(events), count)
				}
			}
			return events
		}
		re.Equal([]event{
			{key + "/a", meta_storagepb.Event_PUT, "1", ""},
			{key + "/a", meta_storagepb.Event_PUT, "2", ""},
			{key + "/a", meta_storagepb.Event_DELETE, "", ""},
		}, collect(exact, 3))
		re.Equal([]event{
			{key + "/a", meta_storagepb.Event_PUT, "1", ""},
			{key + "/a", meta_storagepb.Event_PUT, "2", "1"},
			{key + "/a", meta_storagepb.Event_DELETE, "", "2"},
			{key + "/b", meta_storagepb.Event_PUT, "marker", ""},
		}, collect(prefix, 4))
	})
	t.Run("region backoff", func(t *testing.T) { testGetRegionWithBackoff(t, endpoints) })
	t.Run("region circuit breaker", func(t *testing.T) { testRegionCircuitBreaker(t, endpoints) })
}

func (suite *clientStatelessTestSuite) TestMemberUpdateBackOff() {
	re := suite.Require()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()

	endpoints := runServer(re, cluster)
	cli := setupCli(ctx, re, endpoints)
	defer cli.Close()
	innerCli, ok := cli.(interface{ GetServiceDiscovery() sd.ServiceDiscovery })
	re.True(ok)

	leader := cluster.GetLeader()
	waitLeader(re, innerCli.GetServiceDiscovery(), cluster.GetServer(leader))
	memberID := cluster.GetServer(leader).GetLeader().GetMemberId()

	re.NoError(failpoint.Enable("github.com/tikv/pd/server/leaderLoopCheckAgain", fmt.Sprintf("return(\"%d\")", memberID)))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/exitCampaignLeader", fmt.Sprintf("return(\"%d\")", memberID)))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/timeoutWaitPDLeader", `return(true)`))
	// make sure back off executed.
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/pkg/retry/backOffExecute", `return(true)`))
	leader2 := waitLeaderChange(re, cluster, leader, innerCli.GetServiceDiscovery())
	re.True(retry.TestBackOffExecute())

	re.NotEqual(leader, leader2)

	re.NoError(failpoint.Disable("github.com/tikv/pd/server/leaderLoopCheckAgain"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/exitCampaignLeader"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/timeoutWaitPDLeader"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/pkg/retry/backOffExecute"))
}

func waitLeaderChange(re *require.Assertions, cluster *tests.TestCluster, old string, cli sd.ServiceDiscovery) string {
	var leader string
	testutil.Eventually(re, func() bool {
		cli.ScheduleCheckMemberChanged()
		leader = cluster.GetLeader()
		if leader == old || leader == "" {
			return false
		}
		return true
	})
	return leader
}

func (suite *clientStatelessTestSuite) TestBatchScanRegions() {
	re := suite.Require()
	ctx := suite.T().Context()
	cluster := suite.srv.GetRaftCluster()
	regions := make([]*metapb.Region, 10)
	for i := range regions {
		req := createHeartbeatRequest([]byte{byte(i)}, []byte{byte(i + 1)})
		regions[i] = req.GetRegion()
		re.NoError(suite.regionHeartbeat.Send(req))
	}
	keyRange := func(start, end byte) router.KeyRange {
		return router.KeyRange{StartKey: []byte{start}, EndKey: []byte{end}}
	}
	unbounded := func(start byte) router.KeyRange {
		return router.KeyRange{StartKey: []byte{start}}
	}
	testutil.Eventually(re, func() bool {
		found, err := suite.client.BatchScanRegions(ctx, []router.KeyRange{unbounded(0)}, len(regions))
		return err == nil && len(found) == len(regions)
	})
	digit := suite.srv.GetPDServerConfig().FlowRoundByDigit
	divisor := cluster.GetRegion(regions[0].GetId()).GetFlowRoundDivisor()
	re.NotEqual(digit, divisor)
	re.Equal(core.GetFlowRoundDivisorByDigit(digit), divisor)

	re.NoError(cluster.HandleRegionHeartbeat(core.NewRegionInfo(regions[3], nil)))
	re.NoError(cluster.HandleRegionHeartbeat(core.NewRegionInfo(regions[4], peers[0],
		core.WithDownPeers([]*pdpb.PeerStats{{Peer: peers[1]}}))))
	re.NoError(cluster.HandleRegionHeartbeat(core.NewRegionInfo(regions[5], peers[0],
		core.WithPendingPeers(peers[1:]))))
	buckets := &metapb.Buckets{RegionId: regions[6].GetId(), Version: 2}
	re.NoError(cluster.HandleRegionHeartbeat(core.NewRegionInfo(regions[6], peers[0], core.SetBuckets(buckets))))

	disjoint := []router.KeyRange{keyRange(0, 1), keyRange(2, 3), keyRange(4, 5), keyRange(6, 7), keyRange(8, 9)}
	strict := opt.WithOutputMustContainAllKeyRange()
	for _, tc := range []struct {
		name   string
		ranges []router.KeyRange
		limit  int
		want   []*metapb.Region
		opts   []opt.GetRegionOption
	}{
		{"unbounded", []router.KeyRange{unbounded(0)}, 10, regions, nil},
		{"unbounded with buckets", []router.KeyRange{unbounded(0)}, 10, regions, []opt.GetRegionOption{opt.WithBuckets()}},
		{"unbounded with limit", []router.KeyRange{unbounded(1)}, 5, regions[1:6], nil},
		{"empty result", []router.KeyRange{unbounded(100)}, 1, nil, nil},
		{"bounded without limit", []router.KeyRange{keyRange(1, 6)}, 0, regions[1:6], []opt.GetRegionOption{strict}},
		{"bounded with limit", []router.KeyRange{keyRange(1, 6)}, 2, regions[1:3], nil},
		{"disjoint", disjoint, 10, []*metapb.Region{regions[0], regions[2], regions[4], regions[6], regions[8]}, []opt.GetRegionOption{strict}},
		{"disjoint with limit", disjoint, 3, []*metapb.Region{regions[0], regions[2], regions[4]}, []opt.GetRegionOption{strict}},
		{"ranges in the same region", []router.KeyRange{
			{StartKey: []byte{0}, EndKey: []byte{0, 1}},
			{StartKey: []byte{0, 2}, EndKey: []byte{0, 3}},
			{StartKey: []byte{0, 7}, EndKey: []byte{3}},
			keyRange(4, 5),
		}, 10, []*metapb.Region{regions[0], regions[1], regions[2], regions[4]}, nil},
		{"allow uncovered end", []router.KeyRange{{StartKey: []byte{9}, EndKey: []byte{10, 1}}}, 10, regions[9:], nil},
	} {
		suite.Run(tc.name, func() {
			re := suite.Require()
			found, err := suite.client.BatchScanRegions(ctx, tc.ranges, tc.limit, tc.opts...)
			re.NoError(err)
			re.Len(found, len(tc.want))
			for i, meta := range tc.want {
				expected := &router.Region{Meta: meta, Leader: peers[0]}
				switch meta.GetId() {
				case regions[3].GetId():
					expected.Leader = &metapb.Peer{}
				case regions[4].GetId():
					expected.DownPeers = peers[1:2]
				case regions[5].GetId():
					expected.PendingPeers = peers[1:]
				case regions[6].GetId():
					if tc.name == "unbounded with buckets" {
						expected.Buckets = buckets
					}
				}
				re.Equal(expected, found[i])
			}
		})
	}

	_, err := suite.client.BatchScanRegions(ctx, []router.KeyRange{keyRange(1, 0)}, 10, strict)
	re.ErrorContains(err, "invalid key range, start key > end key")
	_, err = suite.client.BatchScanRegions(ctx, []router.KeyRange{keyRange(0, 2), keyRange(1, 3)}, 10)
	re.ErrorContains(err, "invalid key range, ranges overlapped")
	_, err = suite.client.BatchScanRegions(ctx, []router.KeyRange{{StartKey: []byte{9}, EndKey: []byte{10, 1}}}, 10, strict)
	re.ErrorContains(err, "found a hole region in the last")

	re.NoError(suite.regionHeartbeat.Send(createHeartbeatRequest([]byte{100}, []byte{101})))
	testutil.Eventually(re, func() bool {
		_, err := suite.client.BatchScanRegions(ctx, []router.KeyRange{keyRange(9, 101)}, 10, strict)
		return err != nil && strings.Contains(err.Error(), "found a hole region between")
	})
}

func testGetRegionWithBackoff(t *testing.T, endpoints []string) {
	re := require.New(t)
	ctx := t.Context()
	// The rate limit injection is on the unary region RPC.
	cli := setupCli(ctx, re, endpoints, opt.WithEnableRouterClient(false))
	t.Cleanup(cli.Close)
	before, err := cli.GetRegion(ctx, []byte("key"))
	re.NoError(err)
	re.NotNil(before)

	const fault = "github.com/tikv/pd/server/rateLimit"
	t.Run("limited", func(t *testing.T) {
		re := require.New(t)
		re.NoError(failpoint.Enable(fault, "return(true)"))
		t.Cleanup(func() { re.NoError(failpoint.Disable(fault)) })
		const total = 3 * time.Second
		bo := retry.InitialBackoffer(100*time.Millisecond, 500*time.Millisecond, total)
		bo.SetRetryableChecker(func(err error) bool { return status.Code(err) == codes.ResourceExhausted }, true)
		start := time.Now()
		_, err := cli.GetRegion(retry.WithBackoffer(t.Context(), bo), []byte("key"))
		re.Error(err)
		re.Equal(codes.ResourceExhausted, status.Code(err))
		re.Greater(time.Since(start), total)
	})
	after, err := cli.GetRegion(ctx, []byte("key"))
	re.NoError(err)
	re.Equal(before.Meta, after.Meta)
}

func testRegionCircuitBreaker(t *testing.T, endpoints []string) {
	const fault = "github.com/tikv/pd/client/pkg/utils/grpcutil/triggerCircuitBreaker"
	for _, tc := range []struct {
		name            string
		waitForHalfOpen bool
		disableBreaker  bool
	}{
		{name: "recover after cooldown", waitForHalfOpen: true},
		{name: "disable while open", disableBreaker: true},
		{name: "disable while half-open", waitForHalfOpen: true, disableBreaker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cli := setupCli(t.Context(), re, endpoints, opt.WithEnableRouterClient(false))
			t.Cleanup(cli.Close)
			breaker := cb.NewCircuitBreaker("region_meta", cb.Settings{
				ErrorRateThresholdPct: 60,
				MinQPSForOpen:         10,
				ErrorRateWindow:       time.Millisecond,
				CoolDownInterval:      time.Second,
				HalfOpenSuccessCount:  20,
			})
			ctx := cb.WithCircuitBreaker(t.Context(), breaker)
			get := func() error {
				region, err := cli.GetRegion(ctx, []byte("a"))
				if err == nil {
					re.NotNil(region)
				}
				return err
			}
			for range 10 {
				re.NoError(get())
			}
			re.NoError(failpoint.Enable(fault, "return(true)"))
			t.Cleanup(func() { re.NoError(failpoint.Disable(fault)) })
			for range 100 {
				re.Error(get())
			}
			re.ErrorIs(get(), clierrs.ErrCircuitBreakerOpen)

			if tc.waitForHalfOpen {
				re.NoError(failpoint.Disable(fault))
				re.ErrorIs(get(), clierrs.ErrCircuitBreakerOpen)
				var err error
				testutil.Eventually(re, func() bool {
					err = get()
					return !errors.Is(err, clierrs.ErrCircuitBreakerOpen)
				})
				re.NoError(err)
				if tc.disableBreaker {
					re.NoError(failpoint.Enable(fault, "return(true)"))
				}
			}
			if tc.disableBreaker {
				breaker.ChangeSettings(func(config *cb.Settings) { *config = cb.AlwaysClosedSettings })
			}
			for range 20 {
				re.NoError(get())
			}
		})
	}
}

type clientStatefulTestSuite struct {
	clientTestSuiteImpl
}

func TestClientStatefulTestSuite(t *testing.T) {
	suite.Run(t, new(clientStatefulTestSuite))
}

func (s *clientStatefulTestSuite) SetupTest() {
	s.setup()
}

func (s *clientStatefulTestSuite) TearDownTest() {
	s.tearDown()
}

func (s *clientStatefulTestSuite) TestGCClientRPCs() {
	re := s.Require()
	ctx := s.T().Context()
	client := s.client

	keyed, err := tests.CreateKeyspaceWithHistoricalGCMode(ctx, s.srv, &keyspace.CreateKeyspaceRequest{
		Name:       "keyspace-gc",
		Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	unified, err := tests.CreateKeyspaceWithHistoricalGCMode(ctx, s.srv, &keyspace.CreateKeyspaceRequest{
		Name:       "unified-gc",
		Config:     map[string]string{keyspace.GCManagementType: keyspace.UnifiedGC},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)

	keyedClient := utils.SetupClientWithKeyspaceID(ctx, re, keyed.GetId(), s.srv.GetEndpoints())
	defer keyedClient.Close()
	// The legacy SDK methods use different RPCs for the default and keyed clients.
	for _, tc := range []struct {
		client   pd.Client
		keyspace uint32
		point    uint64
	}{
		{client, constants.NullKeyspaceID, 3},
		{keyedClient, keyed.GetId(), 4},
	} {
		minimum, err := tc.client.UpdateServiceGCSafePoint(ctx, "backup", math.MaxInt64, tc.point) //nolint:staticcheck
		re.NoError(err)
		re.Zero(minimum)
		minimum, err = tc.client.UpdateServiceGCSafePoint(ctx, "gc_worker", math.MaxInt64, 5) //nolint:staticcheck
		re.NoError(err)
		re.Equal(tc.point, minimum)
		point, err := tc.client.UpdateGCSafePoint(ctx, tc.point) //nolint:staticcheck
		re.NoError(err)
		re.Equal(tc.point, point)
		decreased, err := tc.client.UpdateGCSafePoint(ctx, tc.point-1) //nolint:staticcheck
		re.NoError(err)
		re.Equal(tc.point, decreased)
		state, err := client.GetGCStatesClient(tc.keyspace).GetGCState(ctx)
		re.NoError(err)
		re.Equal(tc.point, state.GCSafePoint)
		re.Equal(tc.point, state.TxnSafePoint)
		_, err = tc.client.UpdateServiceGCSafePoint(ctx, "backup", -1, tc.point) //nolint:staticcheck
		re.NoError(err)
	}

	local := client.GetGCStatesClient(keyed.GetId())
	controller := client.GetGCInternalController(keyed.GetId())
	const lifetime = 10 * time.Minute
	barrier, err := local.SetGCBarrier(ctx, "local", 10, lifetime)
	re.NoError(err)
	re.Equal("local", barrier.BarrierID)
	re.Equal(uint64(10), barrier.BarrierTS)
	re.GreaterOrEqual(barrier.TTL, lifetime)

	advance, err := controller.AdvanceTxnSafePoint(ctx, 12)
	re.NoError(err)
	re.Equal(uint64(4), advance.OldTxnSafePoint)
	re.Equal(uint64(12), advance.Target)
	re.Equal(uint64(10), advance.NewTxnSafePoint)
	re.Contains(advance.BlockerDescription, "local")
	gcAdvance, err := controller.AdvanceGCSafePoint(ctx, 8)
	re.NoError(err)
	re.Equal(gc.AdvanceGCSafePointResult{OldGCSafePoint: 4, Target: 8, NewGCSafePoint: 8}, gcAdvance)
	_, err = controller.AdvanceGCSafePoint(ctx, 11)
	re.ErrorContains(err, "ErrGCSafePointExceedsTxnSafePoint")
	_, err = controller.AdvanceTxnSafePoint(ctx, 9)
	re.ErrorContains(err, "ErrDecreasingTxnSafePoint")
	_, err = local.SetGCBarrier(ctx, "stale", 9, lifetime)
	re.ErrorContains(err, "ErrGCBarrierTSBehindTxnSafePoint")
	_, err = local.SetGlobalGCBarrier(ctx, "stale-global", 9, lifetime)
	re.ErrorContains(err, "ErrGlobalGCBarrierTSUnsafe")

	// Set through a keyed client and read through both keyed and unified scopes.
	global, err := local.SetGlobalGCBarrier(ctx, "global", 0, gc.TTLNeverExpire)
	re.NoError(err)
	re.Equal("global", global.BarrierID)
	re.Positive(global.BarrierTS)
	re.Equal(gc.TTLNeverExpire, global.TTL)

	explicitTS := global.BarrierTS + 10
	explicitGlobal, err := local.SetGlobalGCBarrier(ctx, "global-explicit", explicitTS, lifetime)
	re.NoError(err)
	re.Equal("global-explicit", explicitGlobal.BarrierID)
	re.Equal(explicitTS, explicitGlobal.BarrierTS)
	re.NotEqual(gc.TTLNeverExpire, explicitGlobal.TTL)
	re.Greater(explicitGlobal.TTL, lifetime-time.Minute)
	re.LessOrEqual(explicitGlobal.TTL, lifetime+time.Minute)

	keyedWithGlobal, err := local.GetGCState(ctx, gc.ExcludeGCBarriers(false), gc.ExcludeGlobalGCBarriers(false))
	re.NoError(err)
	re.True(keyedWithGlobal.IsKeyspaceLevelGC)
	re.Equal(uint64(8), keyedWithGlobal.GCSafePoint)
	re.Equal(uint64(10), keyedWithGlobal.TxnSafePoint)
	keyedLocalBarriers, err := keyedWithGlobal.GetGCBarriers()
	re.NoError(err)
	re.Len(keyedLocalBarriers, 1)
	re.Equal(barrier.BarrierID, keyedLocalBarriers[0].BarrierID)
	keyedGlobalBarriers, err := keyedWithGlobal.GetGlobalGCBarriers()
	re.NoError(err)
	re.Len(keyedGlobalBarriers, 2)

	deletedExplicit, err := local.DeleteGlobalGCBarrier(ctx, explicitGlobal.BarrierID)
	re.NoError(err)
	re.Equal(explicitGlobal.BarrierID, deletedExplicit.BarrierID)
	re.Equal(explicitTS, deletedExplicit.BarrierTS)
	null := client.GetGCStatesClient(constants.NullKeyspaceID)
	state, err := null.GetGCState(ctx, gc.ExcludeGlobalGCBarriers(false))
	re.NoError(err)
	re.Equal(uint64(3), state.GCSafePoint)
	globalBarriers, err := state.GetGlobalGCBarriers()
	re.NoError(err)
	re.Len(globalBarriers, 1)
	re.EqualExportedValues(*global, *globalBarriers[0])

	all, err := null.GetAllKeyspacesGCStates(ctx)
	re.NoError(err)
	re.False(all.HasGlobalGCBarriers())
	re.Contains(all.GCStates, keyed.GetId())
	re.False(all.GCStates[keyed.GetId()].HasGCBarriers())
	all, err = null.GetAllKeyspacesGCStates(ctx, gc.ExcludeGCBarriers(false), gc.ExcludeGlobalGCBarriers(false))
	re.NoError(err)
	re.Contains(all.GCStates, unified.GetId())
	re.False(all.GCStates[unified.GetId()].IsKeyspaceLevelGC)
	re.Contains(all.GCStates, keyed.GetId())
	keyedState := all.GCStates[keyed.GetId()]
	re.True(keyedState.IsKeyspaceLevelGC)
	re.Equal(uint64(8), keyedState.GCSafePoint)
	re.Equal(uint64(10), keyedState.TxnSafePoint)
	barriers, err := keyedState.GetGCBarriers()
	re.NoError(err)
	re.Len(barriers, 1)
	re.Equal(barrier.BarrierID, barriers[0].BarrierID)
	re.Equal(barrier.BarrierTS, barriers[0].BarrierTS)
	re.Positive(barriers[0].TTL)
	globalBarriers, err = all.GetGlobalGCBarriers()
	re.NoError(err)
	re.Len(globalBarriers, 1)
	re.EqualExportedValues(*global, *globalBarriers[0])

	deleted, err := local.DeleteGCBarrier(ctx, barrier.BarrierID)
	re.NoError(err)
	re.Equal(barrier.BarrierID, deleted.BarrierID)
	re.Equal(barrier.BarrierTS, deleted.BarrierTS)
	advance, err = controller.AdvanceTxnSafePoint(ctx, 12)
	re.NoError(err)
	re.Equal(uint64(12), advance.NewTxnSafePoint)
	re.Empty(advance.BlockerDescription)

	// The global barrier caps the unified safe point until its deletion.
	unifiedController := client.GetGCInternalController(constants.NullKeyspaceID)
	advance, err = unifiedController.AdvanceTxnSafePoint(ctx, global.BarrierTS+1)
	re.NoError(err)
	re.Equal(global.BarrierTS, advance.NewTxnSafePoint)
	re.Contains(advance.BlockerDescription, global.BarrierID)
	deletedGlobal, err := null.DeleteGlobalGCBarrier(ctx, global.BarrierID)
	re.NoError(err)
	re.EqualExportedValues(*global, *deletedGlobal)
	advance, err = unifiedController.AdvanceTxnSafePoint(ctx, global.BarrierTS+1)
	re.NoError(err)
	re.Equal(global.BarrierTS+1, advance.NewTxnSafePoint)
	re.Empty(advance.BlockerDescription)
}

func TestDecodeHttpKeyRange(t *testing.T) {
	re := require.New(t)
	input := make(map[string]any)
	startStrs := make([]string, 0)
	endStrs := make([]string, 0)
	for _, kr := range []*pdHttp.KeyRange{
		pdHttp.NewKeyRange([]byte("100"), []byte("200")),
		pdHttp.NewKeyRange([]byte("300"), []byte("400")),
	} {
		startStr, endStr := kr.EscapeAsUTF8Str()
		startStrs = append(startStrs, startStr)
		endStrs = append(endStrs, endStr)
	}
	input["start-key"] = strings.Join(startStrs, ",")
	input["end-key"] = strings.Join(endStrs, ",")
	ret, err := keyutil.DecodeHTTPKeyRanges(input)
	re.NoError(err)
	re.Equal([]string{"100", "200", "300", "400"}, ret)
}
func TestCreateClientWithKeyspaceCheck(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
	})
	re.NoError(err)
	defer tc.Destroy()
	err = tc.RunInitialServers()
	re.NoError(err)
	leaderName := tc.WaitLeader()
	pdLeaderServer := tc.GetServer(leaderName)
	re.NoError(pdLeaderServer.BootstrapCluster())

	// Case 1 :There is no region split for the system keyspace yet, so the client creation should fail.
	pdAddr := pdLeaderServer.GetAddr()
	apiCtx := pd.NewAPIContextV2(constant.SystemKeyspaceName)
	cli, err := pd.NewClientWithAPIContext(ctx, apiCtx,
		caller.TestComponent,
		[]string{pdAddr}, pd.SecurityOption{}, opt.WithMaxErrorRetry(1))
	re.Error(err)
	re.ErrorContains(err, errs.ErrKeyspaceNotFound.Error())
	re.Nil(cli)

	// Case 2: After manually inserting region splits for the system keyspace, the client creation should succeed.
	// System keyspace is created automatically in the next gen, so we need to skip that step.
	id := constant.SystemKeyspaceID
	if !kerneltype.IsNextGen() {
		req := &keyspace.CreateKeyspaceRequest{
			Name:       constant.SystemKeyspaceName,
			CreateTime: time.Now().Unix(),
		}
		meta, err := pdLeaderServer.GetKeyspaceManager().CreateKeyspace(req)
		re.NoError(err)
		id = meta.GetId()
	}

	regionBound := keyspace.MakeRegionBound(id)
	heartbeatRequests := []*pdpb.RegionHeartbeatRequest{
		createHeartbeatRequest(regionBound.RawLeftBound, regionBound.RawRightBound),
		createHeartbeatRequest(regionBound.RawRightBound, regionBound.TxnLeftBound),
		createHeartbeatRequest(regionBound.TxnLeftBound, regionBound.TxnRightBound),
		createHeartbeatRequest(regionBound.TxnRightBound, []byte{}),
	}
	raftCluster := pdLeaderServer.GetRaftCluster()
	re.NotNil(raftCluster)
	for _, req := range heartbeatRequests {
		regionInfo := core.RegionFromHeartbeat(req, 1)
		err := raftCluster.HandleRegionHeartbeat(regionInfo)
		re.NoError(err)
	}
	re.Len(raftCluster.GetRegions(), 4)

	cli, err = pd.NewClientWithAPIContext(ctx, apiCtx,
		caller.TestComponent,
		[]string{pdAddr}, pd.SecurityOption{}, opt.WithMaxErrorRetry(1))
	re.NoError(err)
	re.NotNil(cli)
	cli.Close()
}

func createHeartbeatRequest(startKey []byte, endKey []byte) *pdpb.RegionHeartbeatRequest {
	regionID := regionIDAllocator.alloc()
	region := &metapb.Region{
		Id:          regionID,
		StartKey:    startKey,
		EndKey:      endKey,
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
		Peers:       peers,
	}
	return &pdpb.RegionHeartbeatRequest{
		Header: newHeader(),
		Region: region,
		Leader: peers[0],
	}
}

func waitServiceClientAvailability(re *require.Assertions, discovery sd.ServiceDiscovery, addr string, available bool) {
	testutil.Eventually(re, func() bool {
		clients := discovery.GetAllServiceClients()
		if len(clients) == 0 {
			return false
		}
		found := false
		for _, client := range clients {
			if addr != "" && client.GetURL() != addr {
				continue
			}
			found = true
			if client.Available() != available {
				return false
			}
		}
		return found
	})
}

func waitForTSOLeaderStreamRecovery(re *require.Assertions) {
	recovered := make(chan struct{})
	notify := sync.OnceFunc(func() { close(recovered) })
	const backgroundHook = "github.com/tikv/pd/client/clients/tso/notifyAfterBackgroundStoreTSOLeaderStream"
	re.NoError(failpoint.EnableCall(backgroundHook, notify))
	defer func() { re.NoError(failpoint.Disable(backgroundHook)) }()
	const recoveryHook = "github.com/tikv/pd/client/clients/tso/afterTSOLeaderStreamRecovery"
	re.NoError(failpoint.EnableCall(recoveryHook, notify))
	defer func() { re.NoError(failpoint.Disable(recoveryHook)) }()
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/unreachableNetwork"))
	select {
	case <-recovered:
	case <-time.After(20 * time.Second):
		re.FailNow("TSO client did not recover its direct leader stream")
	}
}
