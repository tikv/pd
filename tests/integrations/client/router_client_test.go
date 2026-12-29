// Copyright 2025 TiKV Project Authors.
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
	"fmt"
	"math/rand/v2"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestRouterClientEnabledSuite(t *testing.T) {
	suite.Run(t, &routerClientSuite{routerClientEnabled: true})
}

func TestRouterClientDisabledSuite(t *testing.T) {
	suite.Run(t, &routerClientSuite{routerClientEnabled: false})
}

type routerClientSuite struct {
	suite.Suite
	ctx             context.Context
	clean           context.CancelFunc
	cluster         *tests.TestCluster
	client          pd.Client
	grpcPDClient    pdpb.PDClient
	conn            *grpc.ClientConn
	regionHeartbeat pdpb.PD_RegionHeartbeatClient
	reportBucket    pdpb.PD_ReportBucketsClient

	routerClientEnabled bool
}

func (suite *routerClientSuite) SetupSuite() {
	var err error
	re := suite.Require()
	suite.ctx, suite.clean = context.WithCancel(context.Background())
	suite.cluster, err = tests.NewTestCluster(suite.ctx, 3)
	re.NoError(err)
	endpoints := runServer(re, suite.cluster)
	re.Len(endpoints, 3)

	re.NotEmpty(suite.cluster.WaitLeader())
	leader := suite.cluster.GetLeaderServer()
	suite.grpcPDClient, suite.conn = testutil.MustNewGRPCClient(suite.ctx, re, leader.GetAddr())
	suite.client = setupCli(suite.ctx, re, endpoints,
		opt.WithEnableRouterClient(suite.routerClientEnabled),
		opt.WithEnableFollowerHandle(true))

	suite.regionHeartbeat, err = suite.grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	suite.reportBucket, err = suite.grpcPDClient.ReportBuckets(suite.ctx)
	re.NoError(err)
	cluster := suite.cluster.GetLeaderServer().GetRaftCluster()
	re.NotNil(cluster)
	cluster.GetOpts().(*config.PersistOptions).SetRegionBucketEnabled(true)
}

func newTestBuckets(regionID uint64, keys ...[]byte) *metapb.Buckets {
	return &metapb.Buckets{
		RegionId:   regionID,
		Version:    1,
		Keys:       keys,
		PeriodInMs: 2000,
		Stats: &metapb.BucketStats{
			ReadBytes:  []uint64{1},
			ReadKeys:   []uint64{1},
			ReadQps:    []uint64{1},
			WriteBytes: []uint64{1},
			WriteKeys:  []uint64{1},
			WriteQps:   []uint64{1},
		},
	}
}

// TearDownSuite cleans up the test cluster and client.
func (suite *routerClientSuite) TearDownSuite() {
	suite.client.Close()
	_ = suite.regionHeartbeat.CloseSend()
	_ = suite.reportBucket.CloseSend()
	if suite.conn != nil {
		_ = suite.conn.Close()
	}
	suite.clean()
	suite.cluster.Destroy()
}

func (suite *routerClientSuite) TestGetRegion() {
	re := suite.Require()
	regionID := regionIDAllocator.alloc()
	region := &metapb.Region{
		Id: regionID,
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
	err := suite.regionHeartbeat.Send(req)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		r, err := suite.client.GetRegion(context.Background(), []byte("a"))
		re.NoError(err)
		if r == nil {
			return false
		}
		return reflect.DeepEqual(region, r.Meta) &&
			reflect.DeepEqual(peers[0], r.Leader) &&
			r.Buckets == nil
	})
	r, err := suite.client.GetRegion(context.Background(), nil)
	re.NoError(err)
	re.NotNil(r)
	re.Equal(regionID, r.Meta.GetId())
	breq := &pdpb.ReportBucketsRequest{
		Header:  newHeader(),
		Buckets: newTestBuckets(regionID, []byte("a"), []byte("z")),
	}
	re.NoError(suite.reportBucket.Send(breq))
	testutil.Eventually(re, func() bool {
		r, err := suite.client.GetRegion(context.Background(), []byte("a"), opt.WithBuckets())
		re.NoError(err)
		if r == nil {
			return false
		}
		return r.Buckets != nil
	})
	suite.cluster.GetLeaderServer().GetRaftCluster().GetOpts().(*config.PersistOptions).SetRegionBucketEnabled(false)

	testutil.Eventually(re, func() bool {
		r, err := suite.client.GetRegion(context.Background(), []byte("a"), opt.WithBuckets())
		re.NoError(err)
		if r == nil {
			return false
		}
		return r.Buckets == nil
	})
	suite.cluster.GetLeaderServer().GetRaftCluster().GetOpts().(*config.PersistOptions).SetRegionBucketEnabled(true)

	re.NoError(failpoint.Enable("github.com/tikv/pd/server/grpcClientClosed", `return(true)`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/useForwardRequest", `return(true)`))
	re.NoError(suite.reportBucket.Send(breq))
	re.Error(suite.reportBucket.RecvMsg(breq))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/grpcClientClosed"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/useForwardRequest"))
}

func (suite *routerClientSuite) TestGetPrevRegion() {
	re := suite.Require()
	regionLen := 10
	regions := make([]*metapb.Region, 0, regionLen)
	for i := range regionLen {
		regionID := regionIDAllocator.alloc()
		r := &metapb.Region{
			Id: regionID,
			RegionEpoch: &metapb.RegionEpoch{
				ConfVer: 1,
				Version: 1,
			},
			StartKey: []byte{byte(i)},
			EndKey:   []byte{byte(i + 1)},
			Peers:    peers,
		}
		regions = append(regions, r)
		req := &pdpb.RegionHeartbeatRequest{
			Header: newHeader(),
			Region: r,
			Leader: peers[0],
		}
		err := suite.regionHeartbeat.Send(req)
		re.NoError(err)
	}
	for i := range 20 {
		testutil.Eventually(re, func() bool {
			r, err := suite.client.GetPrevRegion(context.Background(), []byte{byte(i)})
			re.NoError(err)
			if i > 0 && i < regionLen {
				// In this case, the region must not be nil.
				if r == nil {
					return false
				}
				return reflect.DeepEqual(peers[0], r.Leader) &&
					reflect.DeepEqual(regions[i-1], r.Meta)
			}
			return r == nil
		})
	}
}

func (suite *routerClientSuite) TestGetRegionByID() {
	re := suite.Require()
	regionID := regionIDAllocator.alloc()
	region := &metapb.Region{
		Id: regionID,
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
	err := suite.regionHeartbeat.Send(req)
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		r, err := suite.client.GetRegionByID(context.Background(), regionID)
		re.NoError(err)
		if r == nil {
			return false
		}
		return reflect.DeepEqual(region, r.Meta) &&
			reflect.DeepEqual(peers[0], r.Leader)
	})

	r, err := suite.client.GetRegionByID(context.Background(), 0)
	re.NoError(err)
	re.Nil(r)

	// test WithCallerComponent
	testutil.Eventually(re, func() bool {
		r, err := suite.client.
			WithCallerComponent(caller.GetComponent(0)).
			GetRegionByID(context.Background(), regionID)
		re.NoError(err)
		if r == nil {
			return false
		}
		return reflect.DeepEqual(region, r.Meta) &&
			reflect.DeepEqual(peers[0], r.Leader)
	})
}

func (suite *routerClientSuite) TestGetRegionConcurrently() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	wg := sync.WaitGroup{}
	suite.dispatchConcurrentRequests(ctx, re, &wg)
	wg.Wait()
}

func (suite *routerClientSuite) dispatchConcurrentRequests(ctx context.Context, re *require.Assertions, wg *sync.WaitGroup) {
	as := assert.New(suite.T())
	regions := make([]*metapb.Region, 0, 2)
	for i := range 2 {
		regionID := regionIDAllocator.alloc()
		region := &metapb.Region{
			Id: regionID,
			RegionEpoch: &metapb.RegionEpoch{
				ConfVer: 1,
				Version: 1,
			},
			StartKey: []byte{byte(i)},
			EndKey:   []byte{byte(i + 1)},
			Peers:    peers,
		}
		re.NoError(suite.regionHeartbeat.Send(&pdpb.RegionHeartbeatRequest{
			Header: newHeader(),
			Region: region,
			Leader: peers[0],
		}))
		regions = append(regions, region)
	}

	const concurrency = 1000

	for range concurrency {
		wg.Go(func() {
			seed := rand.IntN(100)
			var options []opt.GetRegionOption
			if seed%2 == 0 {
				options = append(options, opt.WithAllowFollowerHandle())
			}
			// Randomly sleep to avoid the concurrent requests to be dispatched at the same time.
			time.Sleep(time.Duration(seed) * time.Millisecond)
			region := regions[0]
			testutil.EventuallyWithAssert(as, func() bool {
				var got *router.Region
				var err error
				switch seed % 3 {
				case 0:
					got, err = suite.client.GetRegion(ctx, region.GetStartKey(), options...)
				case 1:
					got, err = suite.client.GetPrevRegion(ctx, regions[1].GetStartKey(), options...)
				case 2:
					got, err = suite.client.GetRegionByID(ctx, region.GetId(), options...)
				}
				if err != nil {
					if strings.Contains(err.Error(), "region not found") {
						return false
					}
					as.Contains(err.Error(), context.Canceled.Error())
				}
				return got != nil && reflect.DeepEqual(region, got.Meta) &&
					reflect.DeepEqual(peers[0], got.Leader) && got.Buckets == nil
			})
		})
	}
}

func (suite *routerClientSuite) TestDynamicallyEnableRouterClient() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	wg := sync.WaitGroup{}
	for _, enabled := range []bool{!suite.routerClientEnabled, suite.routerClientEnabled} {
		suite.dispatchConcurrentRequests(ctx, re, &wg)
		wg.Wait()
		err := suite.client.UpdateOption(opt.EnableRouterClient, enabled)
		re.NoError(err)
	}
}

func (suite *routerClientSuite) TestConcurrentlyEnableRouterClient() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	wg := sync.WaitGroup{}
	// Concurrently enable and disable the router client.
	for _, enabled := range []bool{!suite.routerClientEnabled, suite.routerClientEnabled} {
		suite.dispatchConcurrentRequests(ctx, re, &wg)
		// Switch the router client option immediately right after the concurrent requests dispatch.
		err := suite.client.UpdateOption(opt.EnableRouterClient, enabled)
		re.NoError(err)
		select {
		case <-time.After(time.Second):
			// Let the bullet fly for a while.
		case <-ctx.Done():
		}
	}
	wg.Wait()
}

func (suite *routerClientSuite) TestConcurrentlyEnableFollowerHandle() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()

	// Wait for the region syncer on the follower to be running.
	testutil.Eventually(re, func() bool {
		running := true
		for _, s := range suite.cluster.GetServers() {
			if s.IsLeader() {
				continue
			}
			running = running && s.GetServer().DirectlyGetRaftCluster().GetRegionSyncer().IsRunning()
		}
		return running
	})

	wg := sync.WaitGroup{}
	// Concurrently enable and disable the follower handle.
	for _, enabled := range []bool{false, true} {
		suite.dispatchConcurrentRequests(ctx, re, &wg)
		// Switch the follower handle option immediately right after the concurrent requests dispatch.
		err := suite.client.UpdateOption(opt.EnableFollowerHandle, enabled)
		re.NoError(err)
		select {
		case <-time.After(time.Second):
			// Let the bullet fly for a while.
		case <-ctx.Done():
		}
	}
}

func (suite *routerClientSuite) TestQueryRegionFollowerFallbackMatchesUnarySemantics() {
	if !suite.routerClientEnabled {
		suite.T().Skip("QueryRegion is disabled")
	}
	re := suite.Require()
	leader := suite.cluster.GetLeaderServer()
	follower := suite.cluster.GetServer(suite.cluster.GetFollower())
	re.NotNil(follower)
	leaderURL, err := url.Parse(leader.GetAddr())
	re.NoError(err)
	followerURL, err := url.Parse(follower.GetAddr())
	re.NoError(err)

	req := createHeartbeatRequest([]byte("follower-fallback-a"), []byte("follower-fallback-b"))
	region := req.GetRegion()
	next := createHeartbeatRequest(region.GetEndKey(), []byte("follower-fallback-c"))
	re.NoError(suite.regionHeartbeat.Send(req))
	re.NoError(suite.regionHeartbeat.Send(next))
	testutil.Eventually(re, func() bool {
		return leader.GetRaftCluster().GetRegion(region.GetId()) != nil &&
			leader.GetRaftCluster().GetRegion(next.GetRegion().GetId()) != nil
	})
	buckets := newTestBuckets(region.GetId(), region.GetStartKey(), region.GetEndKey())
	reportBucket, err := suite.grpcPDClient.ReportBuckets(suite.ctx)
	re.NoError(err)
	suite.T().Cleanup(func() { re.NoError(reportBucket.CloseSend()) })
	re.NoError(reportBucket.Send(&pdpb.ReportBucketsRequest{Header: newHeader(), Buckets: buckets}))
	testutil.Eventually(re, func() bool {
		got := leader.GetRaftCluster().GetRegion(region.GetId())
		return got != nil && reflect.DeepEqual(buckets, got.GetBuckets())
	})
	// A running follower returns a successful sparse response when its cache misses.
	testutil.Eventually(re, func() bool {
		cluster := follower.GetServer().DirectlyGetRaftCluster()
		return cluster.GetRegionSyncer().IsRunning() &&
			cluster.GetRegion(region.GetId()) != nil && cluster.GetRegion(next.GetRegion().GetId()) != nil
	})
	for name, expr := range map[string]string{
		"github.com/tikv/pd/client/clients/router/forceUseFollower": fmt.Sprintf("return(%q)", follower.GetAddr()),
		"github.com/tikv/pd/server/queryRegionFollowerCacheMiss":    "return(true)",
	} {
		re.NoError(failpoint.Enable(name, expr))
		suite.T().Cleanup(func() { re.NoError(failpoint.Disable(name)) })
	}

	endpoints := leader.GetServer().GetEndpoints()
	as := assert.New(suite.T())
	queries := []struct {
		name string
		get  func(pd.Client, ...opt.GetRegionOption) (*router.Region, error)
	}{
		{"key", func(cli pd.Client, opts ...opt.GetRegionOption) (*router.Region, error) {
			return cli.GetRegion(suite.ctx, region.GetStartKey(), opts...)
		}},
		{"previous key", func(cli pd.Client, opts ...opt.GetRegionOption) (*router.Region, error) {
			return cli.GetPrevRegion(suite.ctx, region.GetEndKey(), opts...)
		}},
		{"ID", func(cli pd.Client, opts ...opt.GetRegionOption) (*router.Region, error) {
			return cli.GetRegionByID(suite.ctx, region.GetId(), opts...)
		}},
	}
	queryRegion := func(enabled bool, get func(pd.Client, ...opt.GetRegionOption) (*router.Region, error), opts ...opt.GetRegionOption) (*router.Region, error) {
		// A unary region miss puts the follower on cooldown for this client.
		// Use a fresh client so every query can exercise follower fallback.
		recorder := &regionRPCRecorder{
			leaderTarget: leaderURL.Host, followerTarget: followerURL.Host, followerOnly: !enabled,
			fault: func(isLeader bool, method string, request, response any) error {
				switch resp := response.(type) {
				case *pdpb.QueryRegionResponse:
					as.True(enabled)
					if !isLeader {
						as.Nil(resp.GetHeader().GetError())
						as.Nil(resp.GetRegionsById()[region.GetId()].GetRegion())
					}
				case *pdpb.GetRegionResponse:
					as.False(enabled)
					if !isLeader {
						replaceRegionResponse(method, request, resp, false, true, nil)
					}
				}
				return nil
			},
		}
		cli := setupCli(suite.ctx, re, endpoints,
			opt.WithEnableRouterClient(enabled), opt.WithEnableFollowerHandle(true), opt.WithForwardingOption(false),
			opt.WithGRPCDialOptions(grpc.WithUnaryInterceptor(recorder.unary), grpc.WithStreamInterceptor(recorder.stream)))
		defer cli.Close()
		if !enabled {
			testutil.Eventually(re, func() bool {
				clients := cli.GetServiceDiscovery().GetAllServiceClients()
				if len(clients) != 3 {
					return false
				}
				for _, candidate := range clients {
					if candidate.Available() != (candidate.GetURL() == follower.GetAddr()) {
						return false
					}
				}
				return true
			})
		}
		got, err := get(cli, opts...)
		re.Equal([]bool{false, true}, recorder.attempts(), "router enabled=%t", enabled)
		return got, err
	}
	unaryHits := make([]*router.Region, len(queries))
	missingID := regionIDAllocator.alloc()
	for _, enabled := range []bool{false, true} {
		for i, query := range queries {
			got, err := queryRegion(enabled, query.get, opt.WithAllowFollowerHandle(), opt.WithBuckets())
			re.NoError(err, query.name)
			re.NotNil(got, query.name)
			re.Equal(region, got.Meta, query.name)
			re.Equal(buckets, got.Buckets, query.name)
			if enabled {
				re.Equal(unaryHits[i], got, query.name)
			} else {
				unaryHits[i] = got
			}
		}
		missing, err := queryRegion(enabled, func(cli pd.Client, opts ...opt.GetRegionOption) (*router.Region, error) {
			return cli.GetRegionByID(suite.ctx, missingID, opts...)
		}, opt.WithAllowFollowerHandle())
		re.NoError(err)
		re.Nil(missing)
	}
}

func TestRouterClientHeaderError(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()

	err = cluster.RunInitialServers()
	re.NoError(err)

	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	srv := cluster.GetLeaderServer().GetServer()

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("router=%t", enabled), func(t *testing.T) {
			re := require.New(t)
			client := setupCli(ctx, re, srv.GetEndpoints(), opt.WithEnableRouterClient(enabled))
			defer client.Close()

			r, err := client.GetRegion(ctx, []byte("a"))
			re.ErrorContains(err, pdpb.ErrorType_NOT_BOOTSTRAPPED.String())
			re.Nil(r)
			r, err = client.GetPrevRegion(ctx, []byte("a"))
			re.ErrorContains(err, pdpb.ErrorType_NOT_BOOTSTRAPPED.String())
			re.Nil(r)
			r, err = client.GetRegionByID(ctx, 0)
			re.ErrorContains(err, pdpb.ErrorType_NOT_BOOTSTRAPPED.String())
			re.Nil(r)
		})
	}
}
