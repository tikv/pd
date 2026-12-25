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

package resourcemanager_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	bs "github.com/tikv/pd/pkg/basicserver"
	rmserver "github.com/tikv/pd/pkg/mcs/resourcemanager/server"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/tests"
)

func TestResourceManagerCampaignCancelsInitializationOnLeaseExpiry(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	re.NoError(cluster.RunInitialServers())
	leader := cluster.WaitLeader()
	re.NotEmpty(leader)

	cfg := rmserver.NewConfig()
	cfg.BackendEndpoints = cluster.GetServer(leader).GetAddr()
	cfg.ListenAddr = tempurl.Alloc()
	cfg, err = rmserver.GenerateConfig(cfg)
	re.NoError(err)
	s := rmserver.CreateServer(ctx, cfg)

	const keepAliveFailure = "github.com/tikv/pd/pkg/election/keepAliveFailed"
	re.NoError(failpoint.Enable(keepAliveFailure, fmt.Sprintf(`return("%s primary election@%s")`, constant.ResourceManagerServiceName, cfg.GetAdvertiseListenAddr())))
	t.Cleanup(func() { re.NoError(failpoint.Disable(keepAliveFailure)) })

	started := make(chan context.Context, 1)
	release := make(chan struct{})
	var ranCanceledCallback atomic.Bool
	firstCampaign := true
	s.AddServiceReadyCallback(func(campaignCtx context.Context) error {
		if firstCampaign {
			firstCampaign = false
			started <- campaignCtx
			<-campaignCtx.Done()
			// Hold cleanup open after cancellation to check that campaigning stays serialized.
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil
	}, func(campaignCtx context.Context) error {
		if campaignCtx.Err() != nil {
			ranCanceledCallback.Store(true)
		}
		return nil
	})
	re.NoError(s.Run())
	t.Cleanup(s.Close)

	var campaignCtx context.Context
	select {
	case campaignCtx = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("resource manager did not start its primary callback")
	}
	leadership := s.GetParticipant().GetLeadership()
	lease := leadership.GetLease()
	re.NotNil(lease)
	re.Eventually(func() bool {
		return lease.IsExpired() || campaignCtx.Err() != nil
	}, 10*time.Second, constant.LeaderTickInterval)
	select {
	case <-campaignCtx.Done():
		re.True(lease.IsExpired(), "campaign context was canceled before the local lease expired")
	case <-time.After(2 * time.Second):
		t.Fatal("campaign context stayed live after the local lease expired")
	}
	re.Never(func() bool {
		return leadership.GetLease() != lease || len(s.GetServingUrls()) != 0
	}, 5*constant.LeaderTickInterval, constant.LeaderTickInterval,
		"resource manager advanced the election while the canceled callback was still running")

	re.NoError(failpoint.Disable(keepAliveFailure))
	close(release)
	tests.WaitForPrimaryServing(re, map[string]bs.Server{s.GetAddr(): s})
	re.NotSame(lease, leadership.GetLease())
	re.False(ranCanceledCallback.Load(), "the expired campaign invoked another primary callback")
}

func TestResourceManagerServer(t *testing.T) {
	re := require.New(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cluster, err := tests.NewTestCluster(ctx, 1)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)

	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leader := cluster.GetServer(leaderName)

	s, cleanup := tests.StartSingleResourceManagerTestServer(ctx, re, leader.GetAddr(), tempurl.Alloc())
	addr := s.GetAddr()
	defer cleanup()
	tests.WaitForPrimaryServing(re, map[string]bs.Server{addr: s})

	// Test registered GRPC Service
	cc, err := grpcutil.GetClientConn(ctx, addr, nil)
	re.NoError(err)
	defer cc.Close()

	c := rmpb.NewResourceManagerClient(cc)
	_, err = c.GetResourceGroup(context.Background(), &rmpb.GetResourceGroupRequest{
		ResourceGroupName: "pingcap",
	})
	re.ErrorContains(err, "resource group does not exist")

	// Test registered REST HTTP Handler
	url := addr + "/resource-manager/api/v1/config"
	{
		resp, err := tests.TestDialClient.Get(url + "/groups")
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(http.StatusOK, resp.StatusCode)
		respString, err := io.ReadAll(resp.Body)
		re.NoError(err)
		re.JSONEq(`[{"name":"default","mode":1,"r_u_settings":{"r_u":{"settings":{"fill_rate":2147483647,"burst_limit":-1},"state":{"initialized":false}}},"priority":8}]`, string(respString))
	}
	{
		group := &rmpb.ResourceGroup{
			Name: "pingcap",
			Mode: 1,
		}
		createJSON, err := json.Marshal(group)
		re.NoError(err)
		resp, err := tests.TestDialClient.Post(url+"/group", "application/json", strings.NewReader(string(createJSON)))
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(http.StatusOK, resp.StatusCode)
	}
	{
		resp, err := tests.TestDialClient.Get(url + "/group/pingcap")
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(http.StatusOK, resp.StatusCode)
		respString, err := io.ReadAll(resp.Body)
		re.NoError(err)
		re.JSONEq("{\"name\":\"pingcap\",\"mode\":1,\"r_u_settings\":{\"r_u\":{\"state\":{\"initialized\":false}}},\"priority\":0}", string(respString))
	}

	// Test metrics handler
	{
		resp, err := tests.TestDialClient.Get(addr + "/metrics")
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(http.StatusOK, resp.StatusCode)
		respBytes, err := io.ReadAll(resp.Body)
		re.NoError(err)
		re.Contains(string(respBytes), "pd_server_info")
	}

	// Test status handler
	{
		resp, err := tests.TestDialClient.Get(addr + "/status")
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(http.StatusOK, resp.StatusCode)
		respBytes, err := io.ReadAll(resp.Body)
		re.NoError(err)
		var s versioninfo.Status
		re.NoError(json.Unmarshal(respBytes, &s))
		re.Equal(versioninfo.PDBuildTS, s.BuildTS)
		re.Equal(versioninfo.PDGitHash, s.GitHash)
		re.Equal(versioninfo.PDReleaseVersion, s.Version)
	}

	// Test health handler
	{
		resp, err := tests.TestDialClient.Get(addr + "/health")
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(http.StatusOK, resp.StatusCode)
	}
}
