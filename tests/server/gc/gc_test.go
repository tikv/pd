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

package gc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	gcmanager "github.com/tikv/pd/pkg/gc"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/ratelimit"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/api"
	"github.com/tikv/pd/server/apiv2"
	apiv2handlers "github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

// In tests in this file, we only verify that the parameters and results are properly passed. The detailed behavior
// of these APIs are covered elsewhere.

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const (
	postGetGCStateCallFailpoint       = "github.com/tikv/pd/server/postGetGCStateCall"
	getGCStateBeforeSlowPathFailpoint = "github.com/tikv/pd/pkg/gc/getGCStateBeforeSlowPath"
	skipCampaignLeaderCheckFailpoint  = "github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"
	watchGCStatesRegisteredFailpoint  = "github.com/tikv/pd/pkg/gc/watchGCStatesRegistered"
)

func TestGCMigrationStartupRetry(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("only NextGen PD reads the GC migration cutoff")
	}
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	re.NoError(cluster.RunInitialServers())
	leader := cluster.WaitLeader()
	re.NotEmpty(leader)
	leaderServer := cluster.GetServer(leader)
	re.NoError(leaderServer.BootstrapCluster())
	manager := leaderServer.GetServer().GetGCStateManager()
	_, err = manager.AdvanceTxnSafePoint(ctx, constant.NullKeyspaceID, 120, time.Now())
	re.NoError(err)
	_, _, err = manager.AdvanceGCSafePoint(ctx, constant.NullKeyspaceID, 100)
	re.NoError(err)
	client := leaderServer.GetEtcdClient()
	follower := cluster.GetServer(cluster.GetFollower())
	re.NotNil(follower)
	cfg := follower.GetConfig().Clone()
	re.NoError(follower.Stop())

	key := keypath.GCMigrationCutoffPath()
	_, err = client.Put(ctx, key, "invalid")
	re.NoError(err)
	failed, err := tests.NewTestServer(ctx, cfg.Clone(), nil)
	re.NoError(err)
	re.ErrorContains(failed.Run(), "invalid GC migration cutoff")

	// The live quorum can repair the cutoff while this member is down.
	_, err = client.Delete(ctx, key)
	re.NoError(err)
	_, err = client.Put(ctx, key, "1")
	re.NoError(err)
	retry, err := tests.NewTestServer(ctx, cfg, nil)
	re.NoError(err)
	re.NoError(retry.Run())
	t.Cleanup(func() { re.NoError(retry.Stop()) })
	re.Equal(follower.GetServerID(), retry.GetServerID())

	// Unified GC reads are served locally even on a follower with a cutoff.
	re.False(retry.IsLeader())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, retry.GetAddr()+"/pd/api/v1/gc/safepoint", http.NoBody)
	re.NoError(err)
	req.Header.Set(apiutil.PDAllowFollowerHandleHeader, "true")
	resp, err := tests.TestDialClient.Do(req)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	var points api.ListServiceGCSafepoint
	re.NoError(json.NewDecoder(resp.Body).Decode(&points))
	re.EqualValues(100, points.GCSafePoint)
	re.EqualValues(120, points.MinServiceGcSafepoint)
}

func TestGCMigrationWriteRPCsAfterLeaderLoss(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("only NextGen PD reads the GC migration cutoff")
	}
	re := require.New(t)
	ctx := t.Context()
	cluster := newWatchGCStatesCluster(t, 1, true)
	original := cluster.GetLeaderServer()
	_, err := original.GetEtcdClient().Put(ctx, keypath.GCMigrationCutoffPath(), "1")
	re.NoError(err)
	cfg := original.GetConfig().Clone()
	re.NoError(original.Stop())
	upgraded, err := tests.NewTestServer(ctx, cfg, nil)
	re.NoError(err)
	re.NoError(upgraded.Run())
	t.Cleanup(func() { re.NoError(upgraded.Stop()) })
	re.True(upgraded.WaitLeader())

	// An HTTP read that already passed the redirector must not borrow a
	// replacement generation to start a lazy migration.
	handler, _, err := apiv2.NewV2Handler(ctx, upgraded.GetServer())
	re.NoError(err)
	url := fmt.Sprintf("/pd/api/v2/gc/safepoint/%d", keyspace.GetBootstrapKeyspaceID())
	request := httptest.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	response := httptest.NewRecorder()
	point := enableBlockingFailpoint(re, "github.com/tikv/pd/server/apiv2/handlers/beforeLoadGCSafePoint")
	defer point.releaseAndDisable(re)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(response, request)
	}()
	point.wait(re, "before reading the safe point from the HTTP handler")
	manager := upgraded.GetServer().GetGCStateManager()
	term, ok := upgraded.GetServer().GetMember().GetLeadership().CaptureTerm()
	re.True(ok)
	stop := manager.OnNodeBecomesLeader(term)
	defer stop()
	point.releaseAndDisable(re)
	<-done
	re.Equal(http.StatusServiceUnavailable, response.Code)
	re.Contains(response.Body.String(), "not leader")

	// The RPC role check still succeeds while the GC manager's generation has
	// already retired. Its fencing error must reach clients as Unavailable.
	stop()
	re.True(upgraded.IsLeader())
	client := newWatchGCStatesClient(t, upgraded.GetAddr())
	header := testutil.NewRequestHeader(upgraded.GetClusterID())
	scope := makeKeyspaceScope(constant.NullKeyspaceID)
	_, err = client.AdvanceGCSafePoint(ctx, &pdpb.AdvanceGCSafePointRequest{Header: header, KeyspaceScope: scope, Target: 10})
	re.Equal(codes.Unavailable, status.Code(err))
	_, err = client.AdvanceTxnSafePoint(ctx, &pdpb.AdvanceTxnSafePointRequest{Header: header, KeyspaceScope: scope, Target: 10})
	re.Equal(codes.Unavailable, status.Code(err))
	_, err = client.SetGCBarrier(ctx, &pdpb.SetGCBarrierRequest{Header: header, KeyspaceScope: scope, BarrierId: "cdc", BarrierTs: 10, TtlSeconds: 60})
	re.Equal(codes.Unavailable, status.Code(err))
}

func makeKeyspaceScope(keyspaceID uint32) *pdpb.KeyspaceScope {
	return &pdpb.KeyspaceScope{
		Keyspace: &pdpb.KeyspaceScope_KeyspaceId{KeyspaceId: keyspaceID},
	}
}

func newGCStateLeaderTransitionCluster(t *testing.T, opts ...tests.ConfigOption) (*tests.TestCluster, *pdpb.GetGCStateRequest, func()) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())

	// These tests need two PDs so the request can target a concrete old leader
	// while another node takes over leadership.
	opts = append([]tests.ConfigOption{func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
	}}, opts...)
	cluster, err := tests.NewTestCluster(ctx, 2, opts...)
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	re.NoError(failpoint.Enable(skipCampaignLeaderCheckFailpoint, "return(true)"))

	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	re.NoError(leaderServer.BootstrapCluster())

	req := &pdpb.GetGCStateRequest{
		Header:        testutil.NewRequestHeader(leaderServer.GetClusterID()),
		KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID),
	}
	cleanup := func() {
		re.NoError(failpoint.Disable(skipCampaignLeaderCheckFailpoint))
		cancel()
		cluster.Destroy()
	}
	return cluster, req, cleanup
}

func getGCStateFromAddr(ctx context.Context, re *require.Assertions, addr string, req *pdpb.GetGCStateRequest) (*pdpb.GetGCStateResponse, error) {
	grpcPDClient, conn := testutil.MustNewGRPCClient(ctx, re, addr)
	defer conn.Close()
	return grpcPDClient.GetGCState(ctx, req)
}

func TestStarterNativeBRBarrierOnLeaderChange(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("Starter upgrades use NextGen PD")
	}
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()
	oldLeader := cluster.GetLeaderServer()
	store := oldLeader.GetServer().GetStorage()
	const id = keypath.NativeBRServiceSafePointID
	source := keypath.ServiceGCSafePointPath(id)
	expires := time.Now().Add(12 * time.Hour).Unix()
	re.NoError(store.Save(source, fmt.Sprintf(`{"service_id":"native_br","safe_point":100,"expired_at":%d}`, expires)))
	re.NoError(oldLeader.ResignLeaderWithRetry())
	re.NotEmpty(cluster.WaitLeaderChange(oldLeader.GetConfig().Name))

	ctx := t.Context()
	client, conn := testutil.MustNewGRPCClient(t.Context(), re, cluster.GetLeaderServer().GetAddr())
	defer conn.Close()
	advance, err := client.AdvanceTxnSafePoint(ctx, &pdpb.AdvanceTxnSafePointRequest{
		Header: req.Header, KeyspaceScope: makeKeyspaceScope(keyspace.GetBootstrapKeyspaceID()), Target: 150,
	})
	re.NoError(err)
	re.Nil(advance.GetHeader().GetError())
	re.Equal(uint64(100), advance.GetNewTxnSafePoint())
	set, err := client.SetGlobalGCBarrier(ctx, &pdpb.SetGlobalGCBarrierRequest{
		Header: req.Header, BarrierId: "another-backup", TtlSeconds: 60,
	})
	re.NoError(err)
	re.Nil(set.GetHeader().GetError())
	re.Equal(uint64(100), set.GetNewBarrierInfo().GetBarrierTs())
}

type blockingFailpoint struct {
	name        string
	reached     chan struct{}
	release     chan struct{}
	reachedOnce sync.Once
	releaseOnce sync.Once
	disableOnce sync.Once
}

func enableBlockingFailpoint(re *require.Assertions, name string) *blockingFailpoint {
	point := &blockingFailpoint{
		name:    name,
		reached: make(chan struct{}),
		release: make(chan struct{}),
	}
	re.NoError(failpoint.EnableCall(name, func() {
		point.reachedOnce.Do(func() {
			close(point.reached)
		})
		<-point.release
	}))
	return point
}

func (p *blockingFailpoint) wait(re *require.Assertions, description string) {
	// Always use a bounded wait: if a future refactor moves/removes the target
	// failpoint, the test should fail quickly instead of hanging until the
	// request context times out.
	select {
	case <-p.reached:
	case <-time.After(5 * time.Second):
		re.FailNow("request did not reach the failpoint", description)
	}
}

func (p *blockingFailpoint) releaseAndDisable(re *require.Assertions) {
	// Tests may release explicitly and still run deferred cleanup. Make both
	// operations idempotent so failure paths do not panic on double close or
	// double disable.
	p.releaseOnce.Do(func() {
		close(p.release)
	})
	p.disableOnce.Do(func() {
		re.NoError(failpoint.Disable(p.name))
	})
}

type watchGCStatesRegistrationPoint struct {
	registered   chan struct{}
	registerOnce sync.Once
	disableOnce  sync.Once
}

func enableWatchGCStatesRegistrationPoint(t *testing.T) *watchGCStatesRegistrationPoint {
	t.Helper()
	re := require.New(t)
	point := &watchGCStatesRegistrationPoint{registered: make(chan struct{})}
	re.NoError(failpoint.EnableCall(watchGCStatesRegisteredFailpoint, func() {
		point.registerOnce.Do(func() {
			close(point.registered)
		})
	}))
	t.Cleanup(func() {
		point.disable(re)
	})
	return point
}

func (p *watchGCStatesRegistrationPoint) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.registered:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "WatchGCStates was not registered")
	}
}

func (p *watchGCStatesRegistrationPoint) disable(re *require.Assertions) {
	p.disableOnce.Do(func() {
		re.NoError(failpoint.Disable(watchGCStatesRegisteredFailpoint))
	})
}

func withGCStateWarmup(conf *config.Config, _ string) {
	conf.PDServerCfg.GCStateCacheWarmupConcurrency = 1
}

func requireNextGenWatchGCStates(t *testing.T) {
	t.Helper()
	if !kerneltype.IsNextGen() {
		t.Skip("WatchGCStates requires NextGen")
	}
}

func newWatchGCStatesCluster(t *testing.T, serverCount int, bootstrap bool, opts ...tests.ConfigOption) *tests.TestCluster {
	t.Helper()
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	opts = append([]tests.ConfigOption{func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
	}}, opts...)
	cluster, err := tests.NewTestCluster(ctx, serverCount, opts...)
	re.NoError(err)
	t.Cleanup(func() {
		cancel()
		cluster.Destroy()
	})
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	if bootstrap {
		re.NoError(cluster.GetLeaderServer().BootstrapCluster())
	}
	return cluster
}

func newWatchGCStatesClient(t *testing.T, addr string) pdpb.PDClient {
	t.Helper()
	re := require.New(t)
	client, conn := testutil.MustNewGRPCClient(t.Context(), re, addr)
	t.Cleanup(func() {
		re.NoError(conn.Close())
	})
	return client
}

func openWatchGCStates(
	t *testing.T,
	client pdpb.PDClient,
	header *pdpb.RequestHeader,
	skipLoadingInitial bool,
) (pdpb.PD_WatchGCStatesClient, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	stream, err := client.WatchGCStates(ctx, &pdpb.WatchGCStatesRequest{
		Header:             header,
		SkipLoadingInitial: skipLoadingInitial,
	})
	require.NoError(t, err)
	return stream, cancel
}

func recvWatchGCStateForKeyspace(t *testing.T, stream pdpb.PD_WatchGCStatesClient, keyspaceID uint32) *pdpb.GCState {
	t.Helper()
	for {
		response, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, response.GetHeader())
		for _, change := range response.GetChanges() {
			if state := change.GetUpsert(); state != nil && state.GetKeyspaceScope().GetKeyspaceId() == keyspaceID {
				return state
			}
		}
	}
}

func advanceWatchGCStatesTxnSafePoint(
	t *testing.T,
	client pdpb.PDClient,
	header *pdpb.RequestHeader,
	keyspaceID uint32,
	target uint64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	response, err := client.AdvanceTxnSafePoint(ctx, &pdpb.AdvanceTxnSafePointRequest{
		Header:        header,
		KeyspaceScope: makeKeyspaceScope(keyspaceID),
		Target:        target,
	})
	require.NoError(t, err)
	require.NotNil(t, response.GetHeader())
	require.Nil(t, response.GetHeader().GetError())
	require.Equal(t, target, response.GetNewTxnSafePoint())
}

type failingWatchGCStatesServer struct {
	ctx     context.Context
	sendErr error
}

func (s *failingWatchGCStatesServer) Send(*pdpb.WatchGCStatesResponse) error {
	return s.sendErr
}

func (*failingWatchGCStatesServer) SetHeader(metadata.MD) error  { return nil }
func (*failingWatchGCStatesServer) SendHeader(metadata.MD) error { return nil }
func (*failingWatchGCStatesServer) SetTrailer(metadata.MD)       {}

func (s *failingWatchGCStatesServer) Context() context.Context {
	return s.ctx
}

func (*failingWatchGCStatesServer) SendMsg(any) error { return nil }
func (*failingWatchGCStatesServer) RecvMsg(any) error { return nil }

func prometheusMetricValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if len(metric.GetLabel()) != len(labels) {
				continue
			}
			matches := true
			for _, pair := range metric.GetLabel() {
				if labels[pair.GetName()] != pair.GetValue() {
					matches = false
					break
				}
			}
			if !matches {
				continue
			}
			if gauge := metric.GetGauge(); gauge != nil {
				return gauge.GetValue()
			}
			if counter := metric.GetCounter(); counter != nil {
				return counter.GetValue()
			}
			require.FailNow(t, "metric has unsupported type", name)
		}
	}
	require.FailNow(t, "metric not found", name)
	return 0
}

//nolint:staticcheck // Exercises the deprecated service safe point RPCs.
func TestLegacyServiceSafePointBarrierTTL(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := newWatchGCStatesCluster(t, 1, true)
	leader := cluster.GetLeaderServer()
	client := newWatchGCStatesClient(t, leader.GetAddr())
	header := testutil.NewRequestHeader(leader.GetClusterID())
	ks, err := tests.CreateKeyspaceWithHistoricalGCMode(ctx, leader.GetServer(), &keyspace.CreateKeyspaceRequest{
		Name:       "independent",
		Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	global, err := client.SetGlobalGCBarrier(ctx, &pdpb.SetGlobalGCBarrierRequest{
		Header: header, BarrierId: "global", TtlSeconds: 600,
	})
	re.NoError(err)
	re.Nil(global.GetHeader().GetError())
	globalTS := global.GetNewBarrierInfo().GetBarrierTs()
	re.NotZero(globalTS)

	// After a TSO leader change, its physical time can be ahead of the PD host clock.
	futureTS := tsoutil.ComposeTS(time.Now().Add(time.Hour).UnixMilli(), 0)
	testutil.Eventually(re, func() bool {
		return leader.GetServer().GetHandler().ResetTS(futureTS, false, false, constant.DefaultKeyspaceGroupID) == nil
	})

	for _, tc := range []struct {
		name       string
		keyspaceID uint32
	}{
		{"v1", constant.NullKeyspaceID},
		{"v2", ks.GetId()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			update := func(serviceID string, ts uint64, ttl int64) uint64 {
				t.Helper()
				if tc.keyspaceID == constant.NullKeyspaceID {
					resp, err := client.UpdateServiceGCSafePoint(ctx, &pdpb.UpdateServiceGCSafePointRequest{
						Header: header, ServiceId: []byte(serviceID), SafePoint: ts, TTL: ttl,
					})
					re.NoError(err)
					re.Nil(resp.GetHeader().GetError())
					return resp.GetMinSafePoint()
				}
				resp, err := client.UpdateServiceSafePointV2(ctx, &pdpb.UpdateServiceSafePointV2Request{
					Header: header, Keyspace: &pdpb.UpdateServiceSafePointV2Request_KeyspaceId{KeyspaceId: tc.keyspaceID},
					ServiceId: []byte(serviceID), SafePoint: ts, Ttl: ttl,
				})
				re.NoError(err)
				re.Nil(resp.GetHeader().GetError())
				return resp.GetMinSafePoint()
			}

			// Legacy GC must honor both kinds of native barriers even when TSO is past their deadlines.
			local, err := client.SetGCBarrier(ctx, &pdpb.SetGCBarrierRequest{
				Header: header, KeyspaceScope: makeKeyspaceScope(tc.keyspaceID),
				BarrierId: "local", BarrierTs: globalTS - 1, TtlSeconds: 600,
			})
			re.NoError(err)
			re.Nil(local.GetHeader().GetError())
			re.Equal(globalTS-1, update("gc_worker", globalTS+1, math.MaxInt64))
			update("local", 0, 0)
			re.Equal(globalTS, update("gc_worker", globalTS+1, math.MaxInt64))

			// A legacy create or renewal must store the deadline a native GC worker expects.
			for _, ttl := range []int64{600, 1200} {
				duration := time.Duration(ttl) * time.Second
				earliestExpiry := time.Now().Add(duration)
				update("cdc", globalTS, ttl)
				state, err := leader.GetServer().GetGCStateManager().GetGCState(ctx, tc.keyspaceID, false)
				re.NoError(err)
				re.Len(state.GCBarriers, 1)
				barrier := state.GCBarriers[0]
				re.Equal("cdc", barrier.BarrierID)
				re.NotNil(barrier.ExpirationTime)
				// Deadlines round up to the next whole second.
				re.WithinRange(*barrier.ExpirationTime, earliestExpiry, time.Now().Add(duration+time.Second))
			}
		})
	}
}

//nolint:staticcheck // Exercises the deprecated native_br service safe point RPCs.
func TestLegacyNativeBRGlobalBarrier(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	leader := newWatchGCStatesCluster(t, 1, true).GetLeaderServer()
	client := newWatchGCStatesClient(t, leader.GetAddr())
	header := testutil.NewRequestHeader(leader.GetClusterID())
	const id = keypath.NativeBRServiceSafePointID
	global, err := client.SetGlobalGCBarrier(ctx, &pdpb.SetGlobalGCBarrierRequest{
		Header: header, BarrierId: id, TtlSeconds: 60,
	})
	re.NoError(err)
	re.Nil(global.GetHeader().GetError())
	ts := global.GetNewBarrierInfo().GetBarrierTs()
	re.Greater(ts, uint64(1))

	// An old native_br retries its initial request with the minimum timestamp PD returns.
	req := &pdpb.UpdateServiceGCSafePointRequest{Header: header, ServiceId: []byte(id), SafePoint: ts - 1, TTL: 600}
	rejected, err := client.UpdateServiceGCSafePoint(ctx, req)
	re.NoError(err)
	re.Nil(rejected.GetHeader().GetError())
	re.Equal(ts, rejected.GetMinSafePoint())
	req.SafePoint = rejected.GetMinSafePoint()
	renewed, err := client.UpdateServiceGCSafePoint(ctx, req)
	re.NoError(err)
	re.Nil(renewed.GetHeader().GetError())
	re.Equal(ts, renewed.GetMinSafePoint())

	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, constant.ValidKeyspaceIDMask + 1} {
		_, err := client.UpdateServiceSafePointV2(ctx, &pdpb.UpdateServiceSafePointV2Request{
			Header: header, Keyspace: &pdpb.UpdateServiceSafePointV2Request_KeyspaceId{KeyspaceId: keyspaceID},
			ServiceId: []byte(id), Ttl: 0,
		})
		re.ErrorContainsf(err, "UpdateServiceSafePointV2", "keyspace %d", keyspaceID)
	}

	state, err := client.GetGCState(ctx, &pdpb.GetGCStateRequest{
		Header: header, KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID), IncludeGlobalGcBarriers: true,
	})
	re.NoError(err)
	re.Nil(state.GetHeader().GetError())
	barriers := state.GetGlobalGcBarriers().GetBarriers()
	re.Len(barriers, 1)
	re.Equal(id, barriers[0].GetBarrierId())
	re.Equal(ts, barriers[0].GetBarrierTs())
	re.Greater(barriers[0].GetTtlSeconds(), int64(60))
	re.LessOrEqual(barriers[0].GetTtlSeconds(), req.GetTTL())
}

func TestGCOperations(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())

	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	re.NoError(leaderServer.BootstrapCluster())

	ks1, err := tests.CreateKeyspaceWithHistoricalGCMode(ctx, leaderServer.GetServer(), &keyspace.CreateKeyspaceRequest{
		Name:       "ks1",
		Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)

	grpcPDClient, conn := testutil.MustNewGRPCClient(t.Context(), re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	header := testutil.NewRequestHeader(clusterID)

	// This hook is reached only after a successful combined state and global
	// barrier read. It proves that the default RPC remains on its no-global-read
	// path while a request that explicitly opts in executes the combined read.
	var combinedReadCount atomic.Int64
	combinedReadFailpoint := "github.com/tikv/pd/pkg/gc/" +
		"getGCStateWithGlobalGCBarriersAfterRead"
	re.NoError(failpoint.EnableCall(combinedReadFailpoint, func() {
		combinedReadCount.Add(1)
	}))
	defer func() {
		re.NoError(failpoint.Disable(combinedReadFailpoint))
	}()

	defaultResp, err := grpcPDClient.GetGCState(ctx, &pdpb.GetGCStateRequest{
		Header:        header,
		KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID),
	})
	re.NoError(err)
	re.Nil(defaultResp.GetGlobalGcBarriers())
	re.Zero(combinedReadCount.Load())

	optedInResp, err := grpcPDClient.GetGCState(ctx, &pdpb.GetGCStateRequest{
		Header:                  header,
		KeyspaceScope:           makeKeyspaceScope(constant.NullKeyspaceID),
		IncludeGlobalGcBarriers: true,
	})
	re.NoError(err)
	re.NotNil(optedInResp.GetGlobalGcBarriers())
	re.Empty(optedInResp.GetGlobalGcBarriers().GetBarriers())
	re.Equal(int64(1), combinedReadCount.Load())

	testInKeyspace := func(keyspaceID uint32) {
		{
			// Successful advancement of txn safe point
			req := &pdpb.AdvanceTxnSafePointRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				Target:        10,
			}
			resp, err := grpcPDClient.AdvanceTxnSafePoint(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal(uint64(10), resp.GetNewTxnSafePoint())
			re.Equal(uint64(0), resp.GetOldTxnSafePoint())
			re.Empty(resp.GetBlockerDescription())

			// Unsuccessful advancement of txn safe point (no backward)
			req.Target = 9
			resp, err = grpcPDClient.AdvanceTxnSafePoint(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.NotNil(resp.Header.Error)
			re.Contains(resp.Header.Error.Message, "ErrDecreasingTxnSafePoint")
		}

		{
			// Successful advancement of GC safe point
			req := &pdpb.AdvanceGCSafePointRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				Target:        8,
			}
			resp, err := grpcPDClient.AdvanceGCSafePoint(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal(uint64(8), resp.GetNewGcSafePoint())
			re.Equal(uint64(0), resp.GetOldGcSafePoint())

			// Unsuccessful advancement of GC safe point (exceeding txn safe point)
			req.Target = 11
			resp, err = grpcPDClient.AdvanceGCSafePoint(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.NotNil(resp.Header.Error)
			re.Contains(resp.Header.Error.Message, "ErrGCSafePointExceedsTxnSafePoint")
		}

		{
			// Successfully sets a GC barrier
			req := &pdpb.SetGCBarrierRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				BarrierId:     "b1",
				BarrierTs:     15,
				TtlSeconds:    3600,
			}
			resp, err := grpcPDClient.SetGCBarrier(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal("b1", resp.GetNewBarrierInfo().GetBarrierId())
			re.Equal(uint64(15), resp.GetNewBarrierInfo().GetBarrierTs())
			re.Greater(resp.GetNewBarrierInfo().GetTtlSeconds(), int64(3599))
			re.Less(resp.GetNewBarrierInfo().GetTtlSeconds(), int64(3601))

			// Successfully sets a GC barrier with infinite ttl.
			req = &pdpb.SetGCBarrierRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				BarrierId:     "b2",
				BarrierTs:     14,
				TtlSeconds:    math.MaxInt64,
			}
			resp, err = grpcPDClient.SetGCBarrier(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal("b2", resp.GetNewBarrierInfo().GetBarrierId())
			re.Equal(uint64(14), resp.GetNewBarrierInfo().GetBarrierTs())
			re.Equal(math.MaxInt64, int(resp.GetNewBarrierInfo().GetTtlSeconds()))

			// Failed to set a GC barrier (below txn safe point)
			req = &pdpb.SetGCBarrierRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				BarrierId:     "b3",
				BarrierTs:     9,
				TtlSeconds:    3600,
			}
			resp, err = grpcPDClient.SetGCBarrier(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.NotNil(resp.Header.Error)
			re.Contains(resp.Header.Error.Message, "ErrGCBarrierTSBehindTxnSafePoint")
		}

		{
			// Delete a GC barrier
			req := &pdpb.DeleteGCBarrierRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				BarrierId:     "b2",
			}
			resp, err := grpcPDClient.DeleteGCBarrier(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal("b2", resp.GetDeletedBarrierInfo().GetBarrierId())
			re.Equal(uint64(14), resp.GetDeletedBarrierInfo().GetBarrierTs())
			re.Equal(math.MaxInt64, int(resp.GetDeletedBarrierInfo().GetTtlSeconds()))
		}

		{
			// Advance txn safe point reports the reason of being blocked
			req := &pdpb.AdvanceTxnSafePointRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				Target:        20,
			}
			resp, err := grpcPDClient.AdvanceTxnSafePoint(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal(uint64(15), resp.GetNewTxnSafePoint())
			re.Equal(uint64(10), resp.GetOldTxnSafePoint())
			re.Contains(resp.GetBlockerDescription(), "b1")
		}

		{
			// Get GC states
			req := &pdpb.GetGCStateRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
			}
			resp, err := grpcPDClient.GetGCState(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Equal(keyspaceID, resp.GetGcState().GetKeyspaceScope().GetKeyspaceId())
			re.Equal(keyspaceID != constant.NullKeyspaceID, resp.GetGcState().GetIsKeyspaceLevelGc())
			re.Equal(uint64(15), resp.GetGcState().GetTxnSafePoint())
			re.Equal(uint64(8), resp.GetGcState().GetGcSafePoint())
			re.Len(resp.GetGcState().GetGcBarriers(), 1)
			re.Equal("b1", resp.GetGcState().GetGcBarriers()[0].GetBarrierId())
			re.Equal(uint64(15), resp.GetGcState().GetGcBarriers()[0].GetBarrierTs())
			re.Greater(resp.GetGcState().GetGcBarriers()[0].GetTtlSeconds(), int64(3500))
			re.Less(resp.GetGcState().GetGcBarriers()[0].GetTtlSeconds(), int64(3601))

			req.ExcludeGcBarriers = true
			resp, err = grpcPDClient.GetGCState(ctx, req)
			re.NoError(err)
			re.NotNil(resp.Header)
			re.Nil(resp.Header.Error)
			re.Empty(resp.GetGcState().GetGcBarriers())
		}
	}

	testInKeyspace(constant.NullKeyspaceID)
	testInKeyspace(ks1.GetId())

	req := &pdpb.GetAllKeyspacesGCStatesRequest{
		Header: header,
	}
	resp, err := grpcPDClient.GetAllKeyspacesGCStates(ctx, req)
	re.NoError(err)
	re.NotNil(resp.Header)
	re.Nil(resp.Header.Error)
	// The default keyspace will be included, so it has 3.
	re.Len(resp.GetGcStates(), 3)
	receivedKeyspaceIDs := make([]uint32, 0, 3)
	for _, gcState := range resp.GetGcStates() {
		receivedKeyspaceIDs = append(receivedKeyspaceIDs, gcState.GetKeyspaceScope().GetKeyspaceId())
	}
	slices.Sort(receivedKeyspaceIDs)

	// Expected keyspace IDs differ between NextGen and Classic
	var expectedKeyspaceIDs []uint32
	if kerneltype.IsNextGen() {
		expectedKeyspaceIDs = []uint32{ks1.GetId(), constant.SystemKeyspaceID, constant.NullKeyspaceID}
	} else {
		expectedKeyspaceIDs = []uint32{0, ks1.GetId(), constant.NullKeyspaceID}
	}
	re.Equal(expectedKeyspaceIDs, receivedKeyspaceIDs)

	// As the same test logic was run on the two keyspaces, they should have the same result.
	for _, gcState := range resp.GetGcStates() {
		// Ignore the default keyspace which is not used in this test.
		defaultKeyspaceID := uint32(0)
		if kerneltype.IsNextGen() {
			defaultKeyspaceID = constant.SystemKeyspaceID
		}
		if gcState.GetKeyspaceScope().GetKeyspaceId() == defaultKeyspaceID {
			continue
		}
		re.Equal(gcState.GetKeyspaceScope().GetKeyspaceId() != constant.NullKeyspaceID, gcState.GetIsKeyspaceLevelGc())
		re.Equal(uint64(15), gcState.GetTxnSafePoint())
		re.Equal(uint64(8), gcState.GetGcSafePoint())
		re.Len(gcState.GetGcBarriers(), 1)
		re.Equal("b1", gcState.GetGcBarriers()[0].GetBarrierId())
		re.Equal(uint64(15), gcState.GetGcBarriers()[0].GetBarrierTs())
		re.Greater(gcState.GetGcBarriers()[0].GetTtlSeconds(), int64(3500))
		re.Less(gcState.GetGcBarriers()[0].GetTtlSeconds(), int64(3601))
	}

	req.ExcludeGcBarriers = true
	resp, err = grpcPDClient.GetAllKeyspacesGCStates(ctx, req)
	re.NoError(err)
	re.NotNil(resp.Header)
	re.Nil(resp.Header.Error)
	for _, gcState := range resp.GetGcStates() {
		re.Empty(gcState.GetGcBarriers())
	}

	// Global GC Barrier API
	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, ks1.GetId()} {
		// Cleanup before test
		req1 := &pdpb.GetGCStateRequest{
			Header:        header,
			KeyspaceScope: makeKeyspaceScope(keyspaceID),
		}
		resp1, err := grpcPDClient.GetGCState(ctx, req1)
		re.NoError(err)
		for _, state := range resp1.GcState.GcBarriers {
			req := &pdpb.DeleteGCBarrierRequest{
				Header:        header,
				KeyspaceScope: makeKeyspaceScope(keyspaceID),
				BarrierId:     state.BarrierId,
			}
			_, err := grpcPDClient.DeleteGCBarrier(ctx, req)
			re.NoError(err)
		}
	}

	var globalTS uint64
	{
		// Successfully sets a global GC barrier
		req := &pdpb.SetGlobalGCBarrierRequest{
			Header:     header,
			BarrierId:  "b1",
			BarrierTs:  0,
			TtlSeconds: 3600,
		}
		resp, err := grpcPDClient.SetGlobalGCBarrier(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.Nil(resp.Header.Error)
		re.Equal("b1", resp.GetNewBarrierInfo().GetBarrierId())
		globalTS = resp.GetNewBarrierInfo().GetBarrierTs()
		re.NotZero(globalTS)
		re.Greater(resp.GetNewBarrierInfo().GetTtlSeconds(), int64(3599))
		re.Less(resp.GetNewBarrierInfo().GetTtlSeconds(), int64(3601))
	}

	{
		// Successfully sets a global GC barrier with infinite ttl.
		req := &pdpb.SetGlobalGCBarrierRequest{
			Header:     header,
			BarrierId:  "b2",
			BarrierTs:  globalTS + 4,
			TtlSeconds: math.MaxInt64,
		}
		resp, err := grpcPDClient.SetGlobalGCBarrier(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.Nil(resp.Header.Error)
		re.Equal("b2", resp.GetNewBarrierInfo().GetBarrierId())
		re.Equal(globalTS+4, resp.GetNewBarrierInfo().GetBarrierTs())
		re.Equal(math.MaxInt64, int(resp.GetNewBarrierInfo().GetTtlSeconds()))
	}

	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, ks1.GetId()} {
		resp, err := grpcPDClient.GetGCState(ctx, &pdpb.GetGCStateRequest{
			Header:                  header,
			KeyspaceScope:           makeKeyspaceScope(keyspaceID),
			ExcludeGcBarriers:       true,
			IncludeGlobalGcBarriers: true,
		})
		re.NoError(err)
		re.Len(resp.GetGlobalGcBarriers().GetBarriers(), 2)
		re.Empty(resp.GetGcState().GetGcBarriers())

		barriers := slices.Clone(resp.GetGlobalGcBarriers().GetBarriers())
		slices.SortFunc(barriers, func(a, b *pdpb.GlobalGCBarrierInfo) int {
			if a.GetBarrierId() < b.GetBarrierId() {
				return -1
			}
			if a.GetBarrierId() > b.GetBarrierId() {
				return 1
			}
			return 0
		})
		re.Equal("b1", barriers[0].GetBarrierId())
		re.Equal(globalTS, barriers[0].GetBarrierTs())
		re.GreaterOrEqual(barriers[0].GetTtlSeconds(), int64(3595))
		re.LessOrEqual(barriers[0].GetTtlSeconds(), int64(3600))
		re.Equal("b2", barriers[1].GetBarrierId())
		re.Equal(globalTS+4, barriers[1].GetBarrierTs())
		re.Equal(int64(math.MaxInt64), barriers[1].GetTtlSeconds())
	}

	localObserver, err := grpcPDClient.SetGCBarrier(ctx, &pdpb.SetGCBarrierRequest{
		Header:        header,
		KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID),
		BarrierId:     "local-observer",
		BarrierTs:     globalTS + 6,
		TtlSeconds:    math.MaxInt64,
	})
	re.NoError(err)
	re.Nil(localObserver.GetHeader().GetError())
	localAndGlobalResp, err := grpcPDClient.GetGCState(ctx, &pdpb.GetGCStateRequest{
		Header:                  header,
		KeyspaceScope:           makeKeyspaceScope(constant.NullKeyspaceID),
		IncludeGlobalGcBarriers: true,
	})
	re.NoError(err)
	re.Len(localAndGlobalResp.GetGlobalGcBarriers().GetBarriers(), 2)
	re.Len(localAndGlobalResp.GetGcState().GetGcBarriers(), 1)
	re.Equal("local-observer", localAndGlobalResp.GetGcState().GetGcBarriers()[0].GetBarrierId())

	_, err = leaderServer.GetServer().GetGCStateManager().SetGlobalGCBarrier(
		ctx,
		"expired",
		globalTS+5,
		time.Second,
		time.Now().Add(-2*time.Second),
	)
	re.NoError(err)
	expiredResp, err := grpcPDClient.GetGCState(ctx, &pdpb.GetGCStateRequest{
		Header:                  header,
		KeyspaceScope:           makeKeyspaceScope(constant.NullKeyspaceID),
		ExcludeGcBarriers:       true,
		IncludeGlobalGcBarriers: true,
	})
	re.NoError(err)
	barriersWithExpired := slices.Clone(expiredResp.GetGlobalGcBarriers().GetBarriers())
	slices.SortFunc(barriersWithExpired, func(a, b *pdpb.GlobalGCBarrierInfo) int {
		if a.GetBarrierId() < b.GetBarrierId() {
			return -1
		}
		if a.GetBarrierId() > b.GetBarrierId() {
			return 1
		}
		return 0
	})
	re.Len(barriersWithExpired, 3)
	re.Equal("b1", barriersWithExpired[0].GetBarrierId())
	re.Equal("b2", barriersWithExpired[1].GetBarrierId())
	re.Equal("expired", barriersWithExpired[2].GetBarrierId())
	re.Equal(globalTS+5, barriersWithExpired[2].GetBarrierTs())
	re.Zero(barriersWithExpired[2].GetTtlSeconds())

	{
		req := &pdpb.GetAllKeyspacesGCStatesRequest{
			Header:                  header,
			ExcludeGlobalGcBarriers: true,
		}
		resp, err := grpcPDClient.GetAllKeyspacesGCStates(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.Nil(resp.Header.Error)
		re.Empty(resp.GetGlobalGcBarriers())
	}

	{
		// Failed to set a global GC barrier (below the smallest active global barrier)
		req := &pdpb.SetGlobalGCBarrierRequest{
			Header:     header,
			BarrierId:  "b3",
			BarrierTs:  9,
			TtlSeconds: 3600,
		}
		resp, err := grpcPDClient.SetGlobalGCBarrier(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.NotNil(resp.Header.Error)
		re.Contains(resp.Header.Error.Message, "ErrGlobalGCBarrierTSUnsafe")
	}

	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, ks1.GetId()} {
		// Advance txn safe point reports the reason of being blocked
		req := &pdpb.AdvanceTxnSafePointRequest{
			Header:        header,
			KeyspaceScope: makeKeyspaceScope(keyspaceID),
			Target:        globalTS + 10,
		}
		resp, err := grpcPDClient.AdvanceTxnSafePoint(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.Nil(resp.Header.Error)
		re.Equal(globalTS, resp.GetNewTxnSafePoint())
		re.Equal(uint64(15), resp.GetOldTxnSafePoint())
		re.Contains(resp.GetBlockerDescription(), "b1")
	}

	{
		// Delete a global GC barrier
		req := &pdpb.DeleteGlobalGCBarrierRequest{
			Header:    header,
			BarrierId: "b1",
		}
		resp, err := grpcPDClient.DeleteGlobalGCBarrier(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.Nil(resp.Header.Error)
		re.Equal("b1", resp.GetDeletedBarrierInfo().GetBarrierId())
		re.Equal(globalTS, resp.GetDeletedBarrierInfo().GetBarrierTs())
		// The TTL value decreases over time
		re.Greater(resp.GetDeletedBarrierInfo().GetTtlSeconds(), int64(3595))
		re.LessOrEqual(resp.GetDeletedBarrierInfo().GetTtlSeconds(), int64(3600))
	}

	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, ks1.GetId()} {
		// Advance txn safe point reports the reason of being blocked
		req := &pdpb.AdvanceTxnSafePointRequest{
			Header:        header,
			KeyspaceScope: makeKeyspaceScope(keyspaceID),
			Target:        globalTS + 10,
		}
		resp, err := grpcPDClient.AdvanceTxnSafePoint(ctx, req)
		re.NoError(err)
		re.NotNil(resp.Header)
		re.Nil(resp.Header.Error)
		re.Equal(globalTS+4, resp.GetNewTxnSafePoint())
		re.Equal(globalTS, resp.GetOldTxnSafePoint())
		re.Contains(resp.GetBlockerDescription(), "b2")
	}
}

func TestGetGCStateGlobalBarriersReturnsReadSnapshot(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()

	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	req.IncludeGlobalGcBarriers = true
	manager := leaderServer.GetServer().GetGCStateManager()
	initial, err := manager.SetGlobalGCBarrier(
		context.Background(),
		"snapshot",
		0,
		time.Duration(math.MaxInt64),
		time.Now(),
	)
	re.NoError(err)

	point := enableBlockingFailpoint(re, postGetGCStateCallFailpoint)
	defer point.releaseAndDisable(re)

	type result struct {
		resp *pdpb.GetGCStateResponse
		err  error
	}
	resultCh := make(chan result, 1)
	go func() {
		resp, err := getGCStateFromAddr(context.Background(), re, leaderServer.GetAddr(), req)
		resultCh <- result{resp: resp, err: err}
	}()

	point.wait(re, "after the combined GetGCState read and before response conversion")
	_, err = manager.SetGlobalGCBarrier(
		context.Background(),
		"snapshot",
		initial.BarrierTS+1,
		time.Duration(math.MaxInt64),
		time.Now(),
	)
	re.NoError(err)

	point.releaseAndDisable(re)
	select {
	case res := <-resultCh:
		re.NoError(res.err)
		re.Len(res.resp.GetGlobalGcBarriers().GetBarriers(), 1)
		re.Equal(initial.BarrierTS, res.resp.GetGlobalGcBarriers().GetBarriers()[0].GetBarrierTs())
	case <-time.After(5 * time.Second):
		re.FailNow("GetGCState did not return after releasing the failpoint")
	}

	freshResp, err := getGCStateFromAddr(context.Background(), re, leaderServer.GetAddr(), req)
	re.NoError(err)
	re.Len(freshResp.GetGlobalGcBarriers().GetBarriers(), 1)
	re.Equal(initial.BarrierTS+1, freshResp.GetGlobalGcBarriers().GetBarriers()[0].GetBarrierTs())
}

func TestGetGCStateRejectsOldLeaderAfterTransfer(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	oldLeader := cluster.GetLeaderServer()
	successor := cluster.GetServer(cluster.GetFollower())
	manager := oldLeader.GetServer().GetGCStateManager()
	// The bootstrap keyspace uses unified GC on Classic and independent GC
	// on NextGen. The HTTP response always carries the requested keyspace ID.
	id := keyspace.GetBootstrapKeyspaceID()
	scope := constant.NullKeyspaceID
	if kerneltype.IsNextGen() {
		scope = id
	}
	_, err := manager.AdvanceTxnSafePoint(ctx, scope, 200, time.Now())
	re.NoError(err)
	_, _, err = manager.AdvanceGCSafePoint(ctx, scope, 100)
	re.NoError(err)

	// Let the campaign loop resign after transferring etcd leadership. Stop
	// it after lease revocation but before it tears down the old GC cache.
	member := oldLeader.GetServer().GetMember()
	lease := member.GetLeadership().GetLease()
	re.NotNil(lease)
	const hook = "github.com/tikv/pd/pkg/election/afterRevokeLease"
	revoked := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	re.NoError(failpoint.EnableCall(hook, func(closing *election.Lease) {
		if closing == lease {
			close(revoked)
			<-resume
		}
	}))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	defer release()
	re.NoError(member.ResignEtcdLeader(ctx, oldLeader.GetConfig().Name, successor.GetConfig().Name))
	select {
	case <-revoked:
	case <-ctx.Done():
		t.Fatal("old PD leader did not revoke its lease")
	}
	re.Eventually(successor.IsLeader, 15*time.Second, 10*time.Millisecond)
	re.False(oldLeader.IsLeader())
	re.NotNil(oldLeader.GetRaftCluster())
	_, actual, err := successor.GetServer().GetGCStateManager().AdvanceGCSafePoint(ctx, scope, 200)
	re.NoError(err)
	re.Equal(uint64(200), actual)

	url := fmt.Sprintf("%s/pd/api/v2/gc/safepoint/%d", oldLeader.GetAddr(), id)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	re.NoError(err)
	request.Header.Set(apiutil.PDAllowFollowerHandleHeader, "true")
	response, err := tests.TestDialClient.Do(request)
	re.NoError(err)
	defer response.Body.Close()
	re.Equal(http.StatusOK, response.StatusCode)
	var point apiv2handlers.GCSafePoint
	re.NoError(json.NewDecoder(response.Body).Decode(&point))
	re.Equal(id, point.KeyspaceID)
	re.Equal(actual, point.SafePoint)
	// The follower read did not publish into the old generation.
	cached, err := manager.GetGCState(ctx, scope, true)
	re.NoError(err)
	re.Equal(uint64(100), cached.GCSafePoint)

	release()
	re.Equal(successor.GetConfig().Name, cluster.WaitLeader())
	_, err = getGCStateFromAddr(ctx, re, oldLeader.GetAddr(), req)
	re.ErrorContains(err, "not leader")
}

func startClusterWithGCRequests(t *testing.T, cluster *tests.TestCluster) {
	t.Helper()
	re := require.New(t)
	// TestServer.Run holds its lock throughout startup. Obtain the gRPC
	// servers before starting either member so requests can race startup.
	servers := make([]*server.GrpcServer, 0, len(cluster.GetServers()))
	for _, node := range cluster.GetServers() {
		servers = append(servers, &server.GrpcServer{Server: node.GetServer()})
	}
	point := enableBlockingFailpoint(re, "github.com/tikv/pd/server/delayStartServer")
	started := make(chan error, 1)
	go func() { started <- cluster.RunInitialServers() }()
	defer func() {
		point.releaseAndDisable(re)
		re.NoError(<-started)
	}()
	select {
	case <-point.reached:
	case <-time.After(20 * time.Second):
		t.Fatal("PD did not reach the startup publication barrier")
	}
	// At least one member has initialized its manager but neither has yet
	// published it. The other member may still be assigning the field.
	for _, s := range servers {
		re.Zero(s.NewGCStateRequest())
		_, err := s.AdvanceTxnSafePoint(t.Context(), &pdpb.AdvanceTxnSafePointRequest{})
		re.ErrorIs(err, errs.ErrNotStarted)
	}
}

func pauseTxnSafePointAdvance(t *testing.T, ctx context.Context, client pdpb.PDClient, req *pdpb.AdvanceTxnSafePointRequest, hook string) func() error {
	t.Helper()
	re := require.New(t)
	point := enableBlockingFailpoint(re, hook)
	t.Cleanup(func() { point.releaseAndDisable(re) })
	written := make(chan error, 1)
	go func() {
		_, err := client.AdvanceTxnSafePoint(ctx, req)
		written <- err
	}()
	point.wait(re, hook)
	return func() error {
		point.releaseAndDisable(re)
		return <-written
	}
}

func TestGCWriteRequestAdmission(t *testing.T) {
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 2)
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	startClusterWithGCRequests(t, cluster)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	first := cluster.WaitLeader()
	re.NotEmpty(first)
	leader := cluster.GetServer(first)
	client := newWatchGCStatesClient(t, leader.GetAddr())
	req := &pdpb.AdvanceTxnSafePointRequest{
		Header:        testutil.NewRequestHeader(leader.GetClusterID() + 1),
		KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID), Target: 100,
	}
	_, err = client.AdvanceTxnSafePoint(ctx, req)
	re.Equal(codes.FailedPrecondition, status.Code(err))
	req.Header = testutil.NewRequestHeader(leader.GetClusterID())
	resp, err := client.AdvanceTxnSafePoint(ctx, req)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_NOT_BOOTSTRAPPED, resp.GetHeader().GetError().GetType())
	re.NoError(leader.BootstrapCluster())

	// The follower has no generation. The destination binds its own.
	proxy := newWatchGCStatesClient(t, cluster.GetServer(cluster.GetFollower()).GetAddr())
	resp, err = proxy.AdvanceTxnSafePoint(grpcutil.BuildForwardContext(ctx, leader.GetAddr()), req)
	re.NoError(err)
	re.Nil(resp.GetHeader().GetError())
	re.Equal(req.GetTarget(), resp.GetNewTxnSafePoint())

	// Pause after role validation but before entering the manager. Even the
	// same member must not lend its new term to this old local RPC.
	req.Target = 200
	resume := pauseTxnSafePointAdvance(t, ctx, client, req, "github.com/tikv/pd/server/beforeAdvanceTxnSafePointCall")
	re.NoError(leader.ResignLeaderWithRetry())
	second := cluster.WaitLeaderChange(first)
	re.NotEmpty(second)
	re.NoError(cluster.GetServer(second).ResignLeaderWithRetry())
	re.Equal(first, cluster.WaitLeaderChange(second))
	re.Equal(codes.Unavailable, status.Code(resume()))
	stored, err := leader.GetServer().GetStorage().GetGCStateProvider().LoadTxnSafePoint(ctx, constant.NullKeyspaceID)
	re.NoError(err)
	re.Equal(uint64(100), stored)
}

func TestAdvanceTxnSafePointRejectsOldLeaderAfterTransfer(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t, withGCStateWarmup)
	t.Cleanup(cleanup)
	oldLeader := cluster.GetLeaderServer()
	oldClient := newWatchGCStatesClient(t, oldLeader.GetAddr())
	advanceWatchGCStatesTxnSafePoint(t, oldClient, req.Header, constant.NullKeyspaceID, 100)
	advance, err := oldClient.AdvanceGCSafePoint(t.Context(), &pdpb.AdvanceGCSafePointRequest{
		Header: req.Header, KeyspaceScope: req.KeyspaceScope, Target: 90,
	})
	re.NoError(err)
	re.Nil(advance.GetHeader().GetError())
	re.Equal(uint64(90), advance.GetNewGcSafePoint())

	// Pause an admitted request before it samples the GC revision. A transfer
	// and a cache fill alone do not change that revision.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	resume := pauseTxnSafePointAdvance(t, ctx, oldClient, &pdpb.AdvanceTxnSafePointRequest{
		Header: req.Header, KeyspaceScope: req.KeyspaceScope, Target: 200,
	}, "github.com/tikv/pd/pkg/gc/txnSafePointKeyspaceLoaded")
	re.NoError(oldLeader.ResignLeaderWithRetry())
	newLeader := cluster.WaitLeaderChange(oldLeader.GetConfig().Name)
	re.NotEmpty(newLeader)
	leader := cluster.GetServer(newLeader)
	client := newWatchGCStatesClient(t, leader.GetAddr())
	wantTxn, wantGC := uint64(100), uint64(90)
	checkPair := func(state *pdpb.GCState) {
		t.Helper()
		re.Equal(wantTxn, state.GetTxnSafePoint())
		re.Equal(wantGC, state.GetGcSafePoint())
	}
	check := func(excludeLocal, includeGlobal bool) {
		t.Helper()
		state, err := client.GetGCState(ctx, &pdpb.GetGCStateRequest{
			Header: req.Header, KeyspaceScope: req.KeyspaceScope,
			ExcludeGcBarriers: excludeLocal, IncludeGlobalGcBarriers: includeGlobal,
		})
		re.NoError(err)
		re.Nil(state.GetHeader().GetError())
		checkPair(state.GetGcState())
	}
	check(true, false) // Populate the new leader's cache before the old write resumes.
	before, err := leader.GetEtcdClient().Get(ctx, keypath.GCStateRevisionPath())
	re.NoError(err)
	re.Len(before.Kvs, 1)
	re.Equal(codes.Unavailable, status.Code(resume()))
	after, err := leader.GetEtcdClient().Get(ctx, keypath.GCStateRevisionPath())
	re.NoError(err)
	re.Equal(before.Kvs, after.Kvs)
	check(false, false) // The failed advance did not change the stored pair.

	// Readers must observe the acknowledged value, even when it falls short
	// of the requested target because of a barrier.
	barrier, err := client.SetGCBarrier(ctx, &pdpb.SetGCBarrierRequest{
		Header: req.Header, KeyspaceScope: req.KeyspaceScope, BarrierId: "cdc", BarrierTs: 140, TtlSeconds: 60,
	})
	re.NoError(err)
	re.Nil(barrier.GetHeader().GetError())
	txn, err := client.AdvanceTxnSafePoint(ctx, &pdpb.AdvanceTxnSafePointRequest{
		Header: req.Header, KeyspaceScope: req.KeyspaceScope, Target: 200,
	})
	re.NoError(err)
	re.Nil(txn.GetHeader().GetError())
	re.Equal(uint64(140), txn.GetNewTxnSafePoint())
	advance, err = client.AdvanceGCSafePoint(ctx, &pdpb.AdvanceGCSafePointRequest{
		Header: req.Header, KeyspaceScope: req.KeyspaceScope, Target: 130,
	})
	re.NoError(err)
	re.Nil(advance.GetHeader().GetError())
	re.Equal(uint64(130), advance.GetNewGcSafePoint())
	wantTxn, wantGC = txn.GetNewTxnSafePoint(), advance.GetNewGcSafePoint()

	// Return to the member that cached (100, 90). Check the initial watch
	// snapshot before any foreground read can fill the new term's cache.
	re.NoError(leader.ResignLeaderWithRetry())
	re.Equal(oldLeader.GetConfig().Name, cluster.WaitLeaderChange(newLeader))
	client = oldClient
	if kerneltype.IsNextGen() {
		stream, cancelWatch := openWatchGCStates(t, client, req.Header, false)
		defer cancelWatch()
		checkPair(recvWatchGCStateForKeyspace(t, stream, constant.NullKeyspaceID))
	}
	for _, excludeLocal := range []bool{false, true} {
		for _, includeGlobal := range []bool{false, true} {
			check(excludeLocal, includeGlobal)
		}
		all, err := client.GetAllKeyspacesGCStates(ctx, &pdpb.GetAllKeyspacesGCStatesRequest{
			Header: req.Header, ExcludeGcBarriers: excludeLocal,
		})
		re.NoError(err)
		re.Nil(all.GetHeader().GetError())
		index := slices.IndexFunc(all.GetGcStates(), func(state *pdpb.GCState) bool {
			return state.GetKeyspaceScope().GetKeyspaceId() == constant.NullKeyspaceID
		})
		re.NotEqual(-1, index)
		checkPair(all.GetGcStates()[index])
	}
}

func TestGlobalBarrierReadLeavesCacheColdAfterLeaderTransfer(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()
	oldLeader := cluster.GetLeaderServer()
	oldClient := newWatchGCStatesClient(t, oldLeader.GetAddr())
	advanceWatchGCStatesTxnSafePoint(t, oldClient, req.Header, constant.NullKeyspaceID, 100)
	re.NoError(oldLeader.ResignLeaderWithRetry())
	newLeader := cluster.WaitLeaderChange(oldLeader.GetConfig().Name)
	re.NotEmpty(newLeader)
	leader := cluster.GetServer(newLeader)
	client := newWatchGCStatesClient(t, leader.GetAddr())

	// A global-only snapshot must not populate the cache. The first ordinary
	// read still needs to load and publish the pair, and the next is a hit.
	var loads atomic.Int32
	manager := leader.GetServer().GetGCStateManager()
	const hook = "github.com/tikv/pd/pkg/gc/onGCStateLoadPublished"
	re.NoError(failpoint.EnableCall(hook, func(m *gcmanager.GCStateManager, id uint32) {
		if m == manager && id == constant.NullKeyspaceID {
			loads.Add(1)
		}
	}))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	req.ExcludeGcBarriers = true
	for _, includeGlobal := range []bool{true, false, false} {
		req.IncludeGlobalGcBarriers = includeGlobal
		resp, err := client.GetGCState(t.Context(), req)
		re.NoError(err)
		re.Nil(resp.GetHeader().GetError())
		re.Equal(uint64(100), resp.GetGcState().GetTxnSafePoint())
		if includeGlobal {
			re.Zero(loads.Load())
		} else {
			re.Equal(int32(1), loads.Load())
		}
	}
}

func TestGetGCStateReturnsCachedStateIfLeaderLostBeforeReply(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()

	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	req.ExcludeGcBarriers = true

	// Warm the local cache so the blocked request has already obtained its
	// cached result before the leadership transfer happens.
	_, err := leaderServer.GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 10, time.Now())
	re.NoError(err)
	resp, err := getGCStateFromAddr(context.Background(), re, leaderServer.GetAddr(), req)
	re.NoError(err)
	re.Nil(resp.GetHeader().GetError())
	re.Equal(uint64(10), resp.GetGcState().GetTxnSafePoint())

	point := enableBlockingFailpoint(re, postGetGCStateCallFailpoint)
	defer point.releaseAndDisable(re)

	grpcPDClient, conn := testutil.MustNewGRPCClient(t.Context(), re, leaderServer.GetAddr())
	defer conn.Close()

	type result struct {
		resp *pdpb.GetGCStateResponse
		err  error
	}
	resultCh := make(chan result, 1)
	reqCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		resp, err := grpcPDClient.GetGCState(reqCtx, req)
		resultCh <- result{resp: resp, err: err}
	}()

	point.wait(re, "after GetGCState has returned and before the handler replies")
	oldLeader := leaderServer.GetConfig().Name
	re.NoError(leaderServer.ResignLeaderWithRetry())
	newLeader := cluster.WaitLeader()
	re.NotEmpty(newLeader)
	re.NotEqual(oldLeader, newLeader)

	// Even if another leader advances the persisted state while the request is
	// blocked, this already-read cache-hit request should still return the value
	// it obtained before the transfer.
	_, err = cluster.GetLeaderServer().GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 20, time.Now())
	re.NoError(err)

	point.releaseAndDisable(re)
	res := <-resultCh
	re.NoError(res.err)
	re.Nil(res.resp.GetHeader().GetError())
	re.Equal(uint64(10), res.resp.GetGcState().GetTxnSafePoint())

	freshResp, err := getGCStateFromAddr(context.Background(), re, cluster.GetLeaderServer().GetAddr(), req)
	re.NoError(err)
	re.Nil(freshResp.GetHeader().GetError())
	re.Equal(uint64(20), freshResp.GetGcState().GetTxnSafePoint())
}

func TestGetGCStateReturnsCachedStateAfterLeadershipRecovery(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()

	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	oldLeader := leaderServer.GetConfig().Name
	req.ExcludeGcBarriers = true

	_, err := leaderServer.GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 10, time.Now())
	re.NoError(err)
	resp, err := getGCStateFromAddr(context.Background(), re, leaderServer.GetAddr(), req)
	re.NoError(err)
	re.Nil(resp.GetHeader().GetError())
	re.Equal(uint64(10), resp.GetGcState().GetTxnSafePoint())

	// This test pins the current cache-hit behavior; it does not claim that this
	// is the ideal long-term contract. Once the request has already obtained the
	// cached GC state and is paused in the handler, leadership churn does not
	// change that already-read value. If GetGCState is intentionally tightened in
	// the future, update this test together with the corresponding semantics
	// documentation.
	point := enableBlockingFailpoint(re, postGetGCStateCallFailpoint)
	defer point.releaseAndDisable(re)

	grpcPDClient, conn := testutil.MustNewGRPCClient(t.Context(), re, leaderServer.GetAddr())
	defer conn.Close()

	type result struct {
		resp *pdpb.GetGCStateResponse
		err  error
	}
	resultCh := make(chan result, 1)
	reqCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		resp, err := grpcPDClient.GetGCState(reqCtx, req)
		resultCh <- result{resp: resp, err: err}
	}()

	point.wait(re, "after GetGCState has returned and before the handler replies")
	re.NoError(leaderServer.ResignLeaderWithRetry())
	newLeader := cluster.WaitLeader()
	re.NotEmpty(newLeader)
	re.NotEqual(oldLeader, newLeader)

	// Let the temporary new leader advance the persisted state. The blocked
	// request should still return its already-read cached value after the old
	// leader regains leadership, while a later fresh request should see this
	// newer value.
	_, err = cluster.GetLeaderServer().GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 20, time.Now())
	re.NoError(err)

	re.NoError(cluster.GetServer(newLeader).ResignLeaderWithRetry())
	re.Equal(oldLeader, cluster.WaitLeader())

	point.releaseAndDisable(re)
	res := <-resultCh
	re.NoError(res.err)
	re.Nil(res.resp.GetHeader().GetError())
	re.Equal(uint64(10), res.resp.GetGcState().GetTxnSafePoint())

	freshResp, err := getGCStateFromAddr(context.Background(), re, cluster.GetServer(oldLeader).GetAddr(), req)
	re.NoError(err)
	re.Nil(freshResp.GetHeader().GetError())
	re.Equal(uint64(20), freshResp.GetGcState().GetTxnSafePoint())
}

func TestGetGCStateSlowPathReadsLatestStateIfLeaderLostBeforeRead(t *testing.T) {
	re := require.New(t)
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()

	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	oldLeader := leaderServer.GetConfig().Name
	req.ExcludeGcBarriers = true

	// Force a fast-path cache miss even if NextGen startup warmup has already
	// populated null scope. The request still excludes barriers, and the hook
	// below pauses after the server-side role check before the slow-path read.
	const skipCacheFailpoint = "github.com/tikv/pd/pkg/gc/getGCStateSkipCache"
	re.NoError(failpoint.Enable(skipCacheFailpoint, "return(true)"))
	defer func() { re.NoError(failpoint.Disable(skipCacheFailpoint)) }()
	point := enableBlockingFailpoint(re, getGCStateBeforeSlowPathFailpoint)
	defer point.releaseAndDisable(re)

	grpcPDClient, conn := testutil.MustNewGRPCClient(t.Context(), re, leaderServer.GetAddr())
	defer conn.Close()

	type result struct {
		resp *pdpb.GetGCStateResponse
		err  error
	}
	resultCh := make(chan result, 1)
	reqCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		resp, err := grpcPDClient.GetGCState(reqCtx, req)
		resultCh <- result{resp: resp, err: err}
	}()

	point.wait(re, "before the no-cache slow path reads from storage")
	re.NoError(leaderServer.ResignLeaderWithRetry())
	newLeader := cluster.WaitLeader()
	re.NotEmpty(newLeader)
	re.NotEqual(oldLeader, newLeader)

	// The new leader advances the persisted state while the old leader's request
	// is blocked. Once released, the in-flight request should still succeed on
	// the old follower by reading the latest state from storage.
	_, err := cluster.GetLeaderServer().GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 20, time.Now())
	re.NoError(err)

	point.releaseAndDisable(re)
	res := <-resultCh
	re.NoError(res.err)
	re.Nil(res.resp.GetHeader().GetError())
	re.Equal(uint64(20), res.resp.GetGcState().GetTxnSafePoint())
}

func TestGCReadRequestContextAtAPIEntryPoints(t *testing.T) {
	leader := newWatchGCStatesCluster(t, 1, true).GetLeaderServer()
	svr := leader.GetServer()
	grpcServer := &server.GrpcServer{Server: svr}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	req := &pdpb.GetGCStateRequest{
		Header:        testutil.NewRequestHeader(leader.GetClusterID()),
		KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID),
	}
	resp, err := grpcServer.GetGCState(ctx, req)
	require.Nil(t, resp)
	require.Equal(t, codes.Canceled, status.Code(err))
	req.IncludeGlobalGcBarriers = true
	resp, err = grpcServer.GetGCState(expired, req)
	require.Nil(t, resp)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))

	check := func(ctx context.Context, code codes.Code) {
		t.Run(code.String(), func(t *testing.T) {
			//nolint:staticcheck
			legacy, err := grpcServer.GetGCSafePoint(ctx, &pdpb.GetGCSafePointRequest{Header: req.Header})
			require.Nil(t, legacy)
			require.Equal(t, code, status.Code(err))
			//nolint:staticcheck
			v2, err := grpcServer.GetGCSafePointV2(ctx, &pdpb.GetGCSafePointV2Request{Header: req.Header})
			require.Nil(t, v2)
			require.Equal(t, code, status.Code(err))
			//nolint:staticcheck
			allV2, err := grpcServer.GetAllGCSafePointV2(ctx, &pdpb.GetAllGCSafePointV2Request{Header: req.Header})
			require.Nil(t, allV2)
			require.Equal(t, code, status.Code(err))
			all, err := grpcServer.GetAllKeyspacesGCStates(ctx, &pdpb.GetAllKeyspacesGCStatesRequest{Header: req.Header})
			require.Nil(t, all)
			require.Equal(t, code, status.Code(err))
		})
	}
	check(ctx, codes.Canceled)
	check(expired, codes.DeadlineExceeded)

	v1, _, err := api.NewHandler(t.Context(), svr)
	require.NoError(t, err)
	v2, _, err := apiv2.NewV2Handler(t.Context(), svr)
	require.NoError(t, err)
	for _, tc := range []struct {
		path    string
		handler http.Handler
	}{
		{path: "/pd/api/v1/gc/safepoint", handler: v1},
		{path: fmt.Sprintf("/pd/api/v2/gc/safepoint/%d", constant.NullKeyspaceID), handler: v2},
	} {
		t.Run(tc.path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			tc.handler.ServeHTTP(recorder, httptest.NewRequestWithContext(ctx, http.MethodGet, tc.path, nil))
			require.Equal(t, http.StatusInternalServerError, recorder.Code)
			require.Contains(t, recorder.Body.String(), context.Canceled.Error())
		})
	}
}

//nolint:staticcheck // Exercise both versions of the legacy GC write API.
func TestGCWriteRequestContextAtAPIEntryPoints(t *testing.T) {
	leader := newWatchGCStatesCluster(t, 1, true).GetLeaderServer()
	svr := leader.GetServer()
	grpcServer := &server.GrpcServer{Server: svr}
	header := testutil.NewRequestHeader(leader.GetClusterID())
	scope := makeKeyspaceScope(constant.NullKeyspaceID)
	handler, _, err := api.NewHandler(t.Context(), svr)
	require.NoError(t, err)

	// A handler can return the correct status even if it dropped the context
	// before the manager call. Every write would also advance this revision.
	before, err := leader.GetEtcdClient().Get(t.Context(), keypath.GCStateRevisionPath())
	require.NoError(t, err)
	check := func(ctx context.Context, code codes.Code) {
		t.Run(code.String(), func(t *testing.T) {
			checkRPC := func(resp any, err error) {
				t.Helper()
				require.Nil(t, resp)
				require.Equal(t, code, status.Code(err))
			}
			checkRPC(grpcServer.AdvanceTxnSafePoint(ctx, &pdpb.AdvanceTxnSafePointRequest{Header: header, KeyspaceScope: scope, Target: 10}))
			checkRPC(grpcServer.AdvanceGCSafePoint(ctx, &pdpb.AdvanceGCSafePointRequest{Header: header, KeyspaceScope: scope}))
			checkRPC(grpcServer.SetGCBarrier(ctx, &pdpb.SetGCBarrierRequest{Header: header, KeyspaceScope: scope, BarrierId: "local", BarrierTs: 20, TtlSeconds: 60}))
			checkRPC(grpcServer.DeleteGCBarrier(ctx, &pdpb.DeleteGCBarrierRequest{Header: header, KeyspaceScope: scope, BarrierId: "local"}))
			checkRPC(grpcServer.SetGlobalGCBarrier(ctx, &pdpb.SetGlobalGCBarrierRequest{Header: header, BarrierId: "global", TtlSeconds: 60}))
			checkRPC(grpcServer.DeleteGlobalGCBarrier(ctx, &pdpb.DeleteGlobalGCBarrierRequest{Header: header, BarrierId: "global"}))
			checkRPC(grpcServer.UpdateGCSafePoint(ctx, &pdpb.UpdateGCSafePointRequest{Header: header}))
			checkRPC(grpcServer.UpdateGCSafePointV2(ctx, &pdpb.UpdateGCSafePointV2Request{
				Header: header, Keyspace: &pdpb.UpdateGCSafePointV2Request_KeyspaceId{KeyspaceId: constant.NullKeyspaceID},
			}))
			checkRPC(grpcServer.UpdateServiceGCSafePoint(ctx, &pdpb.UpdateServiceGCSafePointRequest{
				Header: header, ServiceId: []byte("backup"), SafePoint: 20, TTL: 60,
			}))
			checkRPC(grpcServer.UpdateServiceSafePointV2(ctx, &pdpb.UpdateServiceSafePointV2Request{
				Header: header, Keyspace: &pdpb.UpdateServiceSafePointV2Request_KeyspaceId{KeyspaceId: constant.NullKeyspaceID},
				ServiceId: []byte(keypath.GCWorkerServiceSafePointID), SafePoint: 10, Ttl: math.MaxInt64,
			}))

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(ctx, http.MethodDelete, "/pd/api/v1/gc/safepoint/backup", nil))
			require.Equal(t, http.StatusInternalServerError, recorder.Code)
			require.Contains(t, recorder.Body.String(), ctx.Err().Error())
			after, err := leader.GetEtcdClient().Get(t.Context(), keypath.GCStateRevisionPath())
			require.NoError(t, err)
			require.Equal(t, before.Kvs, after.Kvs)
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(ctx, codes.Canceled)
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	check(expired, codes.DeadlineExceeded)
}

func newGCServerWithInterceptor(t *testing.T, interceptor grpc.UnaryClientInterceptor) (*server.GrpcServer, *pdpb.RequestHeader) {
	t.Helper()
	const hook = "github.com/tikv/pd/pkg/utils/etcdutil/configureEtcdClient"
	require.NoError(t, failpoint.EnableCall(hook, func(cfg *clientv3.Config) {
		cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(interceptor))
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	leader := newWatchGCStatesCluster(t, 1, true).GetLeaderServer()
	return &server.GrpcServer{Server: leader.GetServer()}, testutil.NewRequestHeader(leader.GetClusterID())
}

func TestGCReadGRPCStorageTimeout(t *testing.T) {
	type timeoutKey struct{}
	grpcServer, header := newGCServerWithInterceptor(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		read, ok := req.(*etcdserverpb.RangeRequest)
		key, tagged := ctx.Value(timeoutKey{}).(string)
		if ok && tagged && string(read.Key) == key {
			return context.DeadlineExceeded
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})

	// An etcd timeout while the RPC is still live must keep each API's error mapping.
	// Unknown below is the status of the handler error. The gRPC transport can
	// translate the wrapped context deadline into DeadlineExceeded on the wire.
	ctx := context.WithValue(t.Context(), timeoutKey{}, keypath.GCSafePointPath(constant.NullKeyspaceID))
	//nolint:staticcheck
	legacy, err := grpcServer.GetGCSafePoint(ctx, &pdpb.GetGCSafePointRequest{Header: header})
	require.Nil(t, legacy)
	require.ErrorIs(t, err, errs.ErrEtcdKVGet)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, codes.Unknown, status.Code(err))
	//nolint:staticcheck
	v2, err := grpcServer.GetGCSafePointV2(ctx, &pdpb.GetGCSafePointV2Request{
		Header: header, Keyspace: &pdpb.GetGCSafePointV2Request_KeyspaceId{KeyspaceId: constant.NullKeyspaceID},
	})
	require.ErrorIs(t, err, errs.ErrEtcdKVGet)
	require.Equal(t, codes.Unknown, status.Code(err))
	require.Equal(t, pdpb.ErrorType_UNKNOWN, v2.GetHeader().GetError().GetType())
	require.Equal(t, err.Error(), v2.GetHeader().GetError().GetMessage())

	ctx = context.WithValue(t.Context(), timeoutKey{}, keypath.GlobalGCBarrierPrefix())
	all, err := grpcServer.GetAllKeyspacesGCStates(ctx, &pdpb.GetAllKeyspacesGCStatesRequest{Header: header})
	require.NoError(t, err)
	require.Equal(t, pdpb.ErrorType_UNKNOWN, all.GetHeader().GetError().GetType())
	require.Contains(t, all.GetHeader().GetError().GetMessage(), string(errs.ErrEtcdKVGet.RFCCode()))
	require.Contains(t, all.GetHeader().GetError().GetMessage(), context.DeadlineExceeded.Error())
	require.Empty(t, all.GetGcStates())
}

func TestGCWriteGRPCCommit(t *testing.T) {
	type commitKey struct{}
	grpcServer, header := newGCServerWithInterceptor(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		txn, ok := req.(*etcdserverpb.TxnRequest)
		onCommit, tagged := ctx.Value(commitKey{}).(func(context.Context, func() error) error)
		if ok && tagged && slices.ContainsFunc(txn.Success, func(op *etcdserverpb.RequestOp) bool {
			return string(op.GetRequestPut().GetKey()) == keypath.GCStateRevisionPath()
		}) {
			return onCommit(ctx, func() error { return invoke(ctx, method, req, reply, cc, opts...) })
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})
	req := &pdpb.AdvanceTxnSafePointRequest{Header: header, KeyspaceScope: makeKeyspaceScope(constant.NullKeyspaceID), Target: 10}

	t.Run("storage timeout", func(t *testing.T) {
		ctx := context.WithValue(t.Context(), commitKey{}, func(context.Context, func() error) error {
			return context.DeadlineExceeded
		})
		resp, err := grpcServer.AdvanceTxnSafePoint(ctx, req)
		require.NoError(t, err)
		require.Equal(t, pdpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())
		require.Contains(t, resp.GetHeader().GetError().GetMessage(), string(errs.ErrEtcdTxnInternal.RFCCode()))
		//nolint:staticcheck
		legacy, err := grpcServer.UpdateGCSafePoint(ctx, &pdpb.UpdateGCSafePointRequest{Header: header})
		require.Nil(t, legacy)
		require.ErrorIs(t, err, errs.ErrEtcdTxnInternal)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, codes.Unknown, status.Code(err))
		require.NoError(t, ctx.Err())
	})

	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled after commit=%t", committed), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var storageErr error
			ctx = context.WithValue(ctx, commitKey{}, func(storageCtx context.Context, commit func() error) error {
				if committed {
					if err := commit(); err != nil {
						return err
					}
				}
				cancel()
				storageErr = storageCtx.Err()
				if committed {
					return nil
				}
				return storageErr
			})
			resp, err := grpcServer.AdvanceTxnSafePoint(ctx, req)
			require.ErrorIs(t, storageErr, context.Canceled)
			require.Nil(t, resp)
			require.Equal(t, codes.Canceled, status.Code(err))
			ts, err := grpcServer.GetStorage().GetGCStateProvider().LoadTxnSafePoint(t.Context(), constant.NullKeyspaceID)
			require.NoError(t, err)
			if committed {
				require.Equal(t, req.GetTarget(), ts)
			} else {
				require.Zero(t, ts)
			}
		})
	}
}

func TestGetGCStateGRPCCancelsInFlightSnapshot(t *testing.T) {
	type onSnapshotTxnKey struct{}
	grpcServer, header := newGCServerWithInterceptor(t, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		txn, ok := req.(*etcdserverpb.TxnRequest)
		onTxn, tagged := ctx.Value(onSnapshotTxnKey{}).(func(context.Context))
		if ok && tagged && slices.ContainsFunc(txn.Success, func(op *etcdserverpb.RequestOp) bool {
			return string(op.GetRequestRange().GetKey()) == keypath.TxnSafePointPath(constant.NullKeyspaceID)
		}) {
			onTxn(ctx)
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})

	for _, tc := range []struct {
		name          string
		excludeLocal  bool
		includeGlobal bool
	}{
		{name: "local barriers"},
		{name: "global barriers only", excludeLocal: true, includeGlobal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var storageErr error
			// Cancel at the etcd client boundary, while the target snapshot is in flight.
			ctx = context.WithValue(ctx, onSnapshotTxnKey{}, func(storageCtx context.Context) {
				cancel()
				storageErr = storageCtx.Err()
			})
			resp, err := grpcServer.GetGCState(ctx, &pdpb.GetGCStateRequest{
				Header:                  header,
				KeyspaceScope:           makeKeyspaceScope(constant.NullKeyspaceID),
				ExcludeGcBarriers:       tc.excludeLocal,
				IncludeGlobalGcBarriers: tc.includeGlobal,
			})
			require.ErrorIs(t, storageErr, context.Canceled)
			require.Nil(t, resp)
			require.Equal(t, codes.Canceled, status.Code(err))
		})
	}
}

func TestGCReadApplicationErrorsRemainInHeader(t *testing.T) {
	cluster := newWatchGCStatesCluster(t, 1, true)
	leader := cluster.GetLeaderServer()
	client := newWatchGCStatesClient(t, leader.GetAddr())
	header := testutil.NewRequestHeader(leader.GetClusterID())
	const iteratorError = "github.com/tikv/pd/pkg/gc/iterateAllKeyspacesGCStatesError"
	require.NoError(t, failpoint.Enable(iteratorError, `return("storage read failed")`))
	defer func() { require.NoError(t, failpoint.Disable(iteratorError)) }()
	for _, testCase := range []struct {
		name string
		read func() (*pdpb.ResponseHeader, error)
	}{
		{
			name: "GetGCState",
			read: func() (*pdpb.ResponseHeader, error) {
				resp, err := client.GetGCState(t.Context(), &pdpb.GetGCStateRequest{
					Header: header, KeyspaceScope: makeKeyspaceScope(100000),
				})
				return resp.GetHeader(), err
			},
		},
		{
			name: "GetAllKeyspacesGCStates",
			read: func() (*pdpb.ResponseHeader, error) {
				resp, err := client.GetAllKeyspacesGCStates(t.Context(), &pdpb.GetAllKeyspacesGCStatesRequest{Header: header})
				return resp.GetHeader(), err
			},
		},
		{
			name: "GetAllGCSafePointV2",
			read: func() (*pdpb.ResponseHeader, error) {
				//nolint:staticcheck
				resp, err := client.GetAllGCSafePointV2(t.Context(), &pdpb.GetAllGCSafePointV2Request{Header: header})
				return resp.GetHeader(), err
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			header, err := testCase.read()
			require.NoError(t, err)
			require.NotNil(t, header.GetError())
			require.Equal(t, pdpb.ErrorType_UNKNOWN, header.GetError().GetType())
		})
	}
	t.Run("LoadGCSafePoint", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
			leader.GetAddr()+"/pd/api/v2/gc/safepoint/100000", http.NoBody)
		require.NoError(t, err)
		resp, err := tests.TestDialClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
		var message string
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&message))
		require.NotEmpty(t, message)
	})
}

func TestGetGCStateLeaderTransferRetiresInFlightLoad(t *testing.T) {
	for _, testCase := range []struct {
		name string
		read func(context.Context, pdpb.PDClient, *pdpb.GetGCStateRequest) (any, error)
	}{
		{
			name: "GetGCState",
			read: func(ctx context.Context, client pdpb.PDClient, req *pdpb.GetGCStateRequest) (any, error) {
				return client.GetGCState(ctx, req)
			},
		},
		{
			name: "GetAllKeyspacesGCStates",
			read: func(ctx context.Context, client pdpb.PDClient, req *pdpb.GetGCStateRequest) (any, error) {
				return client.GetAllKeyspacesGCStates(ctx, &pdpb.GetAllKeyspacesGCStatesRequest{
					Header:                  req.GetHeader(),
					ExcludeGcBarriers:       true,
					ExcludeGlobalGcBarriers: true,
				})
			},
		},
		{
			name: "GetAllGCSafePointV2",
			read: func(ctx context.Context, client pdpb.PDClient, req *pdpb.GetGCStateRequest) (any, error) {
				//nolint:staticcheck
				return client.GetAllGCSafePointV2(ctx, &pdpb.GetAllGCSafePointV2Request{Header: req.GetHeader()})
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			testGCReadLeaderTransferRetiresInFlightLoad(t, testCase.read)
		})
	}
}

func testGCReadLeaderTransferRetiresInFlightLoad(t *testing.T, readRPC func(context.Context, pdpb.PDClient, *pdpb.GetGCStateRequest) (any, error)) {
	t.Helper()
	re := require.New(t)
	// Observe cache stores so the test can detect publication by a retired load.
	const publishedFailpoint = "github.com/tikv/pd/pkg/gc/onGCStateLoadPublished"
	published := make(chan *gcmanager.GCStateManager, 16)
	re.NoError(failpoint.EnableCall(publishedFailpoint, func(manager *gcmanager.GCStateManager, id uint32) {
		if id == constant.NullKeyspaceID {
			published <- manager
		}
	}))
	defer func() { re.NoError(failpoint.Disable(publishedFailpoint)) }()
	cluster, req, cleanup := newGCStateLeaderTransitionCluster(t)
	defer cleanup()
	oldLeader := cluster.GetLeaderServer()
	oldManager := oldLeader.GetServer().GetGCStateManager()
	newLeader := cluster.GetServer(cluster.GetFollower())
	re.NotNil(newLeader)
	_, err := oldManager.AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 90, time.Now())
	re.NoError(err)
	_, _, err = oldManager.AdvanceGCSafePoint(t.Context(), constant.NullKeyspaceID, 70)
	re.NoError(err)
	// A rejected real write invalidates both cache paths. Merely forcing a
	// fast-path miss would still allow the batch loader to find a cached value.
	_, _, err = oldManager.AdvanceGCSafePoint(t.Context(), constant.NullKeyspaceID, 91)
	re.Error(err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	read := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	const readFailpoint = "github.com/tikv/pd/pkg/gc/afterGCStateLoadBatchRead"
	re.NoError(failpoint.EnableCall(readFailpoint, func(loadCtx context.Context, manager *gcmanager.GCStateManager, ids []uint32) {
		if manager != oldManager || !slices.Contains(ids, constant.NullKeyspaceID) {
			return
		}
		close(read)
		select {
		case <-loadCtx.Done():
			close(canceled)
		case <-release:
			return
		case <-ctx.Done():
			return
		}
		// Keep the successful, old storage result pending even after retirement,
		// so the test can check joined readers and advance the new leader first.
		select {
		case <-release:
		case <-ctx.Done():
		}
	}))
	defer func() { re.NoError(failpoint.Disable(readFailpoint)) }()
	defer unblock()
	joined := make(chan struct{}, 1)
	const joinedFailpoint = "github.com/tikv/pd/pkg/gc/onGCStateLoadJoined"
	re.NoError(failpoint.EnableCall(joinedFailpoint, func(id uint32) {
		if id == constant.NullKeyspaceID {
			joined <- struct{}{}
		}
	}))
	defer func() { re.NoError(failpoint.Disable(joinedFailpoint)) }()
	client, conn := testutil.MustNewGRPCClient(t.Context(), re, oldLeader.GetAddr())
	defer conn.Close()
	req.ExcludeGcBarriers = true
	type result struct {
		resp any
		err  error
	}
	wait := func(event <-chan struct{}, description string) {
		t.Helper()
		select {
		case <-event:
		case <-time.After(5 * time.Second):
			t.Fatal(description)
		}
	}
	assertRetired := func(done <-chan result) {
		t.Helper()
		select {
		case result := <-done:
			re.Equal(codes.Unavailable, status.Code(result.err))
			re.Nil(result.resp)
		case <-time.After(5 * time.Second):
			t.Fatal("old-generation reader did not exit after retirement")
		}
	}
	owner := make(chan result, 1)
	go func() {
		resp, err := readRPC(ctx, client, req)
		owner <- result{resp: resp, err: err}
	}()
	wait(read, "cold batch did not finish its storage read")
	waiter := make(chan result, 1)
	go func() {
		resp, err := client.GetGCState(ctx, req)
		waiter <- result{resp: resp, err: err}
	}()
	wait(joined, "foreground reader did not join the in-flight batch")
	type httpResult struct {
		code int
		body []byte
		err  error
	}
	readHTTP := func(addr string) httpResult {
		url := fmt.Sprintf("%s/pd/api/v2/gc/safepoint/%d", addr, constant.NullKeyspaceID)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
		if err != nil {
			return httpResult{err: err}
		}
		resp, err := tests.TestDialClient.Do(request)
		if err != nil {
			return httpResult{err: err}
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return httpResult{code: resp.StatusCode, body: body, err: err}
	}
	httpWaiter := make(chan httpResult, 1)
	go func() { httpWaiter <- readHTTP(oldLeader.GetAddr()) }()
	wait(joined, "HTTP reader did not join the in-flight batch")
	re.NoError(oldLeader.ResignLeaderWithRetry())
	wait(canceled, "RaftCluster.Stop did not cancel the old generation")
	assertRetired(waiter)
	select {
	case result := <-httpWaiter:
		re.NoError(result.err)
		re.Equal(http.StatusServiceUnavailable, result.code)
		var message string
		re.NoError(json.Unmarshal(result.body, &message))
		re.Contains(message, "not leader")
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP reader did not exit after retirement")
	}
	// Check the specific successor: the retired node is deliberately still
	// draining its old load and may not yet report the successor's leadership.
	re.Eventually(newLeader.IsLeader, 15*time.Second, 10*time.Millisecond)
	_, err = newLeader.GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 120, time.Now())
	re.NoError(err)
	_, _, err = newLeader.GetServer().GetGCStateManager().AdvanceGCSafePoint(t.Context(), constant.NullKeyspaceID, 100)
	re.NoError(err)
	unblock()
	assertRetired(owner)
	re.Equal(newLeader.GetConfig().Name, cluster.WaitLeader())
	// Stop must drain the old loader before we inspect the complete publication
	// history; a fresh value on another node alone would miss a stale old store.
	re.Nil(oldLeader.GetRaftCluster())
	for len(published) > 0 {
		re.NotSame(oldManager, <-published, "retired loader published its old safe-point pair")
	}
	fresh, err := getGCStateFromAddr(ctx, re, newLeader.GetAddr(), req)
	re.NoError(err)
	re.Nil(fresh.GetHeader().GetError())
	re.Equal(uint64(120), fresh.GetGcState().GetTxnSafePoint())
	re.Equal(uint64(100), fresh.GetGcState().GetGcSafePoint())
	httpFresh := readHTTP(newLeader.GetAddr())
	re.NoError(httpFresh.err)
	re.Equal(http.StatusOK, httpFresh.code)
	var safePoint apiv2handlers.GCSafePoint
	re.NoError(json.Unmarshal(httpFresh.body, &safePoint))
	re.Equal(constant.NullKeyspaceID, safePoint.KeyspaceID)
	re.Equal(uint64(100), safePoint.SafePoint)
}

func TestWatchGCStatesInitialAndSkipInitialRegistrationBoundary(t *testing.T) {
	requireNextGenWatchGCStates(t)
	re := require.New(t)
	cluster := newWatchGCStatesCluster(t, 1, true, withGCStateWarmup)
	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)

	ks, err := tests.CreateKeyspaceWithHistoricalGCMode(t.Context(), leaderServer.GetServer(), &keyspace.CreateKeyspaceRequest{
		Name:       "watch-gc-states",
		Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)

	client := newWatchGCStatesClient(t, leaderServer.GetAddr())
	header := testutil.NewRequestHeader(leaderServer.GetClusterID())
	initialStream, cancelInitial := openWatchGCStates(t, client, header, false)
	initial := recvWatchGCStateForKeyspace(t, initialStream, ks.GetId())
	re.True(initial.GetIsKeyspaceLevelGc())
	re.Zero(initial.GetTxnSafePoint())
	re.Zero(initial.GetGcSafePoint())
	re.Empty(initial.GetGcBarriers())

	advanceWatchGCStatesTxnSafePoint(t, client, header, ks.GetId(), 10)
	live := recvWatchGCStateForKeyspace(t, initialStream, ks.GetId())
	re.True(live.GetIsKeyspaceLevelGc())
	re.Equal(uint64(10), live.GetTxnSafePoint())
	re.Zero(live.GetGcSafePoint())
	re.Empty(live.GetGcBarriers())
	cancelInitial()

	registration := enableWatchGCStatesRegistrationPoint(t)
	skipInitialStream, _ := openWatchGCStates(t, client, header, true)
	registration.wait(t)
	registration.disable(re)

	advanceWatchGCStatesTxnSafePoint(t, client, header, ks.GetId(), 20)
	firstResponse, err := skipInitialStream.Recv()
	re.NoError(err)
	re.NotNil(firstResponse.GetHeader())
	re.Len(firstResponse.GetChanges(), 1)
	firstAfterRegistration := firstResponse.GetChanges()[0].GetUpsert()
	re.NotNil(firstAfterRegistration)
	re.Equal(ks.GetId(), firstAfterRegistration.GetKeyspaceScope().GetKeyspaceId())
	re.True(firstAfterRegistration.GetIsKeyspaceLevelGc())
	re.Equal(uint64(20), firstAfterRegistration.GetTxnSafePoint())
	re.Zero(firstAfterRegistration.GetGcSafePoint())
	re.Empty(firstAfterRegistration.GetGcBarriers())
}

func TestWatchGCStatesWithoutWarmup(t *testing.T) {
	requireNextGenWatchGCStates(t)
	re := require.New(t)
	leader := newWatchGCStatesCluster(t, 1, true).GetLeaderServer()
	client := newWatchGCStatesClient(t, leader.GetAddr())
	header := testutil.NewRequestHeader(leader.GetClusterID())

	initial, cancel := openWatchGCStates(t, client, header, false)
	defer cancel()
	_, err := initial.Recv()
	re.Equal(codes.Unimplemented, status.Code(err))
	re.ErrorContains(err, "set skip_loading_initial to true")

	registration := enableWatchGCStatesRegistrationPoint(t)
	incremental, _ := openWatchGCStates(t, client, header, true)
	registration.wait(t)
	registration.disable(re)
	advanceWatchGCStatesTxnSafePoint(t, client, header, constant.NullKeyspaceID, 10)
	state := recvWatchGCStateForKeyspace(t, incremental, constant.NullKeyspaceID)
	re.Equal(uint64(10), state.GetTxnSafePoint())
}

func TestWatchGCStatesUsesEnabledKeyspaceIndex(t *testing.T) {
	requireNextGenWatchGCStates(t)
	cluster := newWatchGCStatesCluster(t, 1, true, withGCStateWarmup)
	leader := cluster.GetLeaderServer()
	require.NotNil(t, leader)
	const legacyIterator = "github.com/tikv/pd/pkg/gc/iterateAllKeyspacesGCStatesError"
	require.NoError(t, failpoint.Enable(legacyIterator, `return("legacy keyspace iterator reached")`))
	defer func() { require.NoError(t, failpoint.Disable(legacyIterator)) }()

	client := newWatchGCStatesClient(t, leader.GetAddr())
	stream, _ := openWatchGCStates(t, client, testutil.NewRequestHeader(leader.GetClusterID()), false)
	state := recvWatchGCStateForKeyspace(t, stream, constant.NullKeyspaceID)
	require.False(t, state.GetIsKeyspaceLevelGc())
}

func TestWatchGCStatesUnavailableOnClassic(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("requires Classic PD")
	}
	leader := newWatchGCStatesCluster(t, 1, true, withGCStateWarmup).GetLeaderServer()
	client := newWatchGCStatesClient(t, leader.GetAddr())
	header := testutil.NewRequestHeader(leader.GetClusterID())
	for _, skipInitial := range []bool{false, true} {
		stream, cancel := openWatchGCStates(t, client, header, skipInitial)
		response, err := stream.Recv()
		cancel()
		require.Nil(t, response)
		require.Equal(t, codes.Unimplemented, status.Code(err))
	}
}

func TestWatchGCStatesRequestPreflight(t *testing.T) {
	requireNextGenWatchGCStates(t)
	tests := []struct {
		name     string
		setup    func(*testing.T) (string, *pdpb.RequestHeader)
		wantCode codes.Code
	}{
		{
			name: "wrong cluster ID",
			setup: func(t *testing.T) (string, *pdpb.RequestHeader) {
				cluster := newWatchGCStatesCluster(t, 1, true)
				leader := cluster.GetLeaderServer()
				return leader.GetAddr(), testutil.NewRequestHeader(leader.GetClusterID() + 1)
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "direct follower",
			setup: func(t *testing.T) (string, *pdpb.RequestHeader) {
				cluster := newWatchGCStatesCluster(t, 2, true)
				follower := cluster.GetServer(cluster.GetFollower())
				require.NotNil(t, follower)
				return follower.GetAddr(), testutil.NewRequestHeader(follower.GetClusterID())
			},
			wantCode: codes.Unavailable,
		},
		{
			name: "unbootstrapped leader",
			setup: func(t *testing.T) (string, *pdpb.RequestHeader) {
				cluster := newWatchGCStatesCluster(t, 1, false)
				leader := cluster.GetLeaderServer()
				return leader.GetAddr(), testutil.NewRequestHeader(leader.GetClusterID())
			},
			wantCode: codes.Unavailable,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			addr, header := test.setup(t)
			client := newWatchGCStatesClient(t, addr)
			stream, _ := openWatchGCStates(t, client, header, true)
			response, err := stream.Recv()
			require.Nil(t, response)
			require.Equal(t, test.wantCode, status.Code(err))
		})
	}
}

func TestWatchGCStatesSendFailureCleansUpPublicHandler(t *testing.T) {
	requireNextGenWatchGCStates(t)
	for _, route := range []string{"direct", "forwarded"} {
		t.Run(route, func(t *testing.T) {
			re := require.New(t)
			serverCount := 1
			if route == "forwarded" {
				serverCount = 2
			}
			cluster := newWatchGCStatesCluster(t, serverCount, true)
			leaderServer := cluster.GetLeaderServer()
			re.NotNil(leaderServer)
			pdServer := leaderServer.GetServer()
			if route == "forwarded" {
				pdServer = cluster.GetServer(cluster.GetFollower()).GetServer()
			}

			limiter := limitWatchGCStatesConcurrency(t, pdServer)

			activeBefore := prometheusMetricValue(t, "pd_gc_watcher_count", nil)
			clientCancelBefore := prometheusMetricValue(t, "pd_gc_watcher_termination_total", map[string]string{"reason": "client_cancel"})
			registration := enableWatchGCStatesRegistrationPoint(t)
			sendErr := errors.New("send failed")
			streamCtx, cancelStream := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancelStream()
			if route == "forwarded" {
				streamCtx = metadata.NewIncomingContext(streamCtx, metadata.Pairs(grpcutil.ForwardMetadataKey, leaderServer.GetAddr()))
			}
			stream := &failingWatchGCStatesServer{ctx: streamCtx, sendErr: sendErr}
			handlerDone := make(chan error, 1)
			go func() {
				handlerDone <- (&server.GrpcServer{Server: pdServer}).WatchGCStates(&pdpb.WatchGCStatesRequest{
					Header:             testutil.NewRequestHeader(leaderServer.GetClusterID()),
					SkipLoadingInitial: true,
				}, stream)
			}()

			registration.wait(t)
			registration.disable(re)
			re.Equal(activeBefore+1, prometheusMetricValue(t, "pd_gc_watcher_count", nil))
			limit, current := limiter.GetConcurrencyLimiterStatus("WatchGCStates")
			re.Equal(uint64(1), limit)
			re.Equal(uint64(1), current)

			_, err := leaderServer.GetServer().GetGCStateManager().AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 10, time.Now())
			re.NoError(err)
			select {
			case err := <-handlerDone:
				re.Same(sendErr, err)
			case <-time.After(5 * time.Second):
				re.FailNow("WatchGCStates handler did not return after the send failure")
			}

			testutil.Eventually(re, func() bool {
				return prometheusMetricValue(t, "pd_gc_watcher_count", nil) == activeBefore &&
					prometheusMetricValue(t, "pd_gc_watcher_termination_total", map[string]string{"reason": "client_cancel"}) == clientCancelBefore+1
			})
			_, current = limiter.GetConcurrencyLimiterStatus("WatchGCStates")
			re.Zero(current)
		})
	}
}

func TestWatchGCStatesHoldsRateLimitTokenForStreamLifetime(t *testing.T) {
	requireNextGenWatchGCStates(t)
	re := require.New(t)
	cluster := newWatchGCStatesCluster(t, 1, true)
	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)
	limiter := limitWatchGCStatesConcurrency(t, leaderServer.GetServer())

	client := newWatchGCStatesClient(t, leaderServer.GetAddr())
	header := testutil.NewRequestHeader(leaderServer.GetClusterID())
	firstRegistration := enableWatchGCStatesRegistrationPoint(t)
	_, cancelFirst := openWatchGCStates(t, client, header, true)
	firstRegistration.wait(t)
	firstRegistration.disable(re)
	limit, current := limiter.GetConcurrencyLimiterStatus("WatchGCStates")
	re.Equal(uint64(1), limit)
	re.Equal(uint64(1), current)

	secondStream, _ := openWatchGCStates(t, client, header, true)
	response, err := secondStream.Recv()
	re.Nil(response)
	re.Equal(codes.ResourceExhausted, status.Code(err))

	cancelFirst()
	testutil.Eventually(re, func() bool {
		_, current := limiter.GetConcurrencyLimiterStatus("WatchGCStates")
		return current == 0
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(10*time.Millisecond))

	thirdRegistration := enableWatchGCStatesRegistrationPoint(t)
	thirdStream, _ := openWatchGCStates(t, client, header, true)
	thirdRegistration.wait(t)
	thirdRegistration.disable(re)
	advanceWatchGCStatesTxnSafePoint(t, client, header, constant.NullKeyspaceID, 10)
	state := recvWatchGCStateForKeyspace(t, thirdStream, constant.NullKeyspaceID)
	re.Equal(uint64(10), state.GetTxnSafePoint())
}

func TestWatchGCStatesTerminatesOnLeaderTransferAndReinitializes(t *testing.T) {
	requireNextGenWatchGCStates(t)
	for _, forwarded := range []bool{false, true} {
		name := "direct"
		if forwarded {
			name = "forwarded"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			cluster, req, cleanup := newGCStateLeaderTransitionCluster(t, withGCStateWarmup)
			t.Cleanup(cleanup)

			oldLeader := cluster.GetLeader()
			re.NotEmpty(oldLeader)
			oldLeaderServer := cluster.GetServer(oldLeader)
			re.NotNil(oldLeaderServer)
			oldClient := newWatchGCStatesClient(t, oldLeaderServer.GetAddr())
			watchClient := oldClient
			if forwarded {
				watchClient = newWatchGCStatesClient(t, cluster.GetServer(cluster.GetFollower()).GetAddr())
			}
			host := ""
			if forwarded {
				host = oldLeaderServer.GetAddr()
			}
			oldStream, _ := openForwardedWatchGCStates(t, watchClient, req.GetHeader(), false, host)
			initial := recvWatchGCStateForKeyspace(t, oldStream, constant.NullKeyspaceID)
			re.False(initial.GetIsKeyspaceLevelGc())
			re.Zero(initial.GetTxnSafePoint())
			re.Zero(initial.GetGcSafePoint())
			re.Empty(initial.GetGcBarriers())

			re.NoError(oldLeaderServer.ResignLeaderWithRetry())
			newLeader := cluster.WaitLeader()
			re.NotEmpty(newLeader)
			re.NotEqual(oldLeader, newLeader)
			for {
				response, err := oldStream.Recv()
				if err != nil {
					re.Nil(response)
					re.Equal(codes.Unavailable, status.Code(err))
					break
				}
				re.NotNil(response)
			}

			newLeaderServer := cluster.GetServer(newLeader)
			re.NotNil(newLeaderServer)
			newClient := newWatchGCStatesClient(t, newLeaderServer.GetAddr())
			advanceWatchGCStatesTxnSafePoint(t, newClient, req.GetHeader(), constant.NullKeyspaceID, 10)
			watchClient = newClient
			if forwarded {
				// The former leader now proxies to the newly discovered leader.
				watchClient = oldClient
				stale, _ := openForwardedWatchGCStates(t, watchClient, req.GetHeader(), false, host)
				_, err := stale.Recv()
				re.Equal(codes.InvalidArgument, status.Code(err))
				host = newLeaderServer.GetAddr()
			}
			newStream, _ := openForwardedWatchGCStates(t, watchClient, req.GetHeader(), false, host)
			reinitialized := recvWatchGCStateForKeyspace(t, newStream, constant.NullKeyspaceID)
			re.False(reinitialized.GetIsKeyspaceLevelGc())
			re.Equal(uint64(10), reinitialized.GetTxnSafePoint())
			re.Zero(reinitialized.GetGcSafePoint())
			re.Empty(reinitialized.GetGcBarriers())
		})
	}
}

func limitWatchGCStatesConcurrency(t *testing.T, pdServer *server.Server) *ratelimit.Controller {
	t.Helper()
	options := pdServer.GetServiceMiddlewarePersistOptions()
	previousConfig := options.GetGRPCRateLimitConfig().Clone()
	enabledConfig := previousConfig.Clone()
	enabledConfig.EnableRateLimit = true
	options.SetGRPCRateLimitConfig(enabledConfig)
	limiter := pdServer.GetGRPCRateLimiter()
	limiter.Update("WatchGCStates", ratelimit.UpdateConcurrencyLimiter(1))
	t.Cleanup(func() {
		limiter.Update("WatchGCStates", ratelimit.UpdateConcurrencyLimiter(0))
		options.SetGRPCRateLimitConfig(previousConfig)
	})
	return limiter
}

type blockedWatchGCStatesServer struct {
	failingWatchGCStatesServer
	sendStarted chan struct{}
	sendExited  chan struct{}
}

func (s *blockedWatchGCStatesServer) Send(*pdpb.WatchGCStatesResponse) error {
	close(s.sendStarted)
	defer close(s.sendExited)
	<-s.ctx.Done()
	return s.ctx.Err()
}

func waitWatchGCStatesSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		require.FailNow(t, message)
	}
}

func TestWatchGCStatesBlockedSendCleansUpPublicHandler(t *testing.T) {
	requireNextGenWatchGCStates(t)
	const liveQueueCapacity = 1024
	for _, tc := range []struct {
		name      string
		reason    string
		code      codes.Code
		forwarded bool
	}{
		{"leader loss", "leader_lost", codes.Unavailable, false},
		{"slow consumer", "slow_consumer", codes.ResourceExhausted, false},
		{"stalled send", "slow_consumer", codes.ResourceExhausted, false},
		{"forwarded leader loss", "leader_lost", codes.Unavailable, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			if tc.name == "stalled send" {
				const timeoutPoint = "github.com/tikv/pd/server/watchGCStatesSendTimeout"
				re.NoError(failpoint.EnableCall(timeoutPoint, func(timeout *time.Duration) { *timeout = time.Second }))
				t.Cleanup(func() { re.NoError(failpoint.Disable(timeoutPoint)) })
			}
			serverCount := 1
			if tc.forwarded {
				serverCount = 2
			}
			cluster := newWatchGCStatesCluster(t, serverCount, true)
			leaderServer := cluster.GetLeaderServer()
			re.NotNil(leaderServer)
			pdServer := leaderServer.GetServer()
			manager := pdServer.GetGCStateManager()
			if tc.name == "slow consumer" {
				// Prepare the upper bound once so queue filling does not reload GC barriers.
				res, err := manager.AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 11+liveQueueCapacity, time.Now())
				re.NoError(err)
				re.Equal(uint64(11+liveQueueCapacity), res.NewTxnSafePoint)
			}
			advance := func(target uint64) {
				if tc.name == "slow consumer" {
					_, actual, err := manager.AdvanceGCSafePoint(t.Context(), constant.NullKeyspaceID, target)
					re.NoError(err)
					re.Equal(target, actual)
					return
				}
				res, err := manager.AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, target, time.Now())
				re.NoError(err)
				re.Equal(target, res.NewTxnSafePoint)
			}
			proxyAddr, forwardedHost := leaderServer.GetAddr(), ""
			if tc.forwarded {
				follower := cluster.GetServer(cluster.GetFollower())
				pdServer = follower.GetServer()
				proxyAddr, forwardedHost = follower.GetAddr(), leaderServer.GetAddr()
			}
			limiter := limitWatchGCStatesConcurrency(t, pdServer)
			activeBefore := prometheusMetricValue(t, "pd_gc_watcher_count", nil)
			labels := map[string]string{"reason": tc.reason}
			terminatedBefore := prometheusMetricValue(t, "pd_gc_watcher_termination_total", labels)
			registration := enableWatchGCStatesRegistrationPoint(t)
			streamCtx, cancelStream := context.WithTimeout(context.Background(), 30*time.Second)
			streamCtx = metadata.NewIncomingContext(streamCtx, metadata.Pairs(grpcutil.ForwardMetadataKey, forwardedHost))
			stream := &blockedWatchGCStatesServer{
				ctx:         streamCtx,
				sendStarted: make(chan struct{}), sendExited: make(chan struct{}),
			}
			handlerDone := make(chan struct{})
			var handlerErr error
			t.Cleanup(func() {
				cancelStream()
				waitWatchGCStatesSignal(t, handlerDone, "public handler did not clean up")
				select {
				case <-stream.sendStarted:
					waitWatchGCStatesSignal(t, stream.sendExited, "send did not clean up")
				default:
				}
			})
			go func() {
				defer close(handlerDone)
				handlerErr = (&server.GrpcServer{Server: pdServer}).WatchGCStates(&pdpb.WatchGCStatesRequest{
					Header: testutil.NewRequestHeader(leaderServer.GetClusterID()), SkipLoadingInitial: true,
				}, stream)
			}()
			registration.wait(t)
			registration.disable(re)
			re.Equal(activeBefore+1, prometheusMetricValue(t, "pd_gc_watcher_count", nil))
			_, current := limiter.GetConcurrencyLimiterStatus("WatchGCStates")
			re.Equal(uint64(1), current)
			advance(10)
			waitWatchGCStatesSignal(t, stream.sendStarted, "send did not start")
			if tc.reason == "leader_lost" {
				term, ok := leaderServer.GetServer().GetMember().GetLeadership().CaptureTerm()
				re.True(ok)
				stop := manager.OnNodeBecomesLeader(term)
				t.Cleanup(stop)
			} else if tc.name == "slow consumer" {
				// Fill the default live queue before the final update overflows it.
				for target := uint64(11); target < 11+liveQueueCapacity; target++ {
					advance(target)
				}
				select {
				case <-handlerDone:
					re.FailNow("public handler returned before the live queue overflowed")
				default:
				}
				advance(11 + liveQueueCapacity)
			}
			waitWatchGCStatesSignal(t, handlerDone, "public handler did not return while send was blocked")
			re.Equal(tc.code, status.Code(handlerErr))
			re.NoError(streamCtx.Err())
			select {
			case <-stream.sendExited:
				re.FailNow("send exited before transport teardown")
			default:
			}
			re.Equal(activeBefore, prometheusMetricValue(t, "pd_gc_watcher_count", nil))
			re.Equal(terminatedBefore+1, prometheusMetricValue(t, "pd_gc_watcher_termination_total", labels))
			_, current = limiter.GetConcurrencyLimiterStatus("WatchGCStates")
			re.Zero(current)

			// Admission while the old send is still blocked proves the public
			// handler released its token independently of transport progress.
			nextRegistration := enableWatchGCStatesRegistrationPoint(t)
			client := newWatchGCStatesClient(t, proxyAddr)
			nextStream, cancelNext := openForwardedWatchGCStates(t, client, testutil.NewRequestHeader(leaderServer.GetClusterID()), true, forwardedHost)
			nextRegistration.wait(t)
			nextRegistration.disable(re)
			_, current = limiter.GetConcurrencyLimiterStatus("WatchGCStates")
			re.Equal(uint64(1), current)
			cancelStream()
			waitWatchGCStatesSignal(t, stream.sendExited, "send did not exit after transport teardown")
			cancelNext()
			_, err := nextStream.Recv()
			re.Equal(codes.Canceled, status.Code(err))
			testutil.Eventually(re, func() bool {
				_, current := limiter.GetConcurrencyLimiterStatus("WatchGCStates")
				return current == 0 && prometheusMetricValue(t, "pd_gc_watcher_count", nil) == activeBefore
			})
			re.Equal(terminatedBefore+1, prometheusMetricValue(t, "pd_gc_watcher_termination_total", labels))
		})
	}
}

func openForwardedWatchGCStates(t *testing.T, client pdpb.PDClient, header *pdpb.RequestHeader, skipInitial bool, host string) (pdpb.PD_WatchGCStatesClient, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	stream, err := client.WatchGCStates(grpcutil.BuildForwardContext(ctx, host), &pdpb.WatchGCStatesRequest{
		Header: header, SkipLoadingInitial: skipInitial,
	})
	require.NoError(t, err)
	return stream, cancel
}

func TestWatchGCStatesForwarding(t *testing.T) {
	requireNextGenWatchGCStates(t)
	re := require.New(t)
	cluster := newWatchGCStatesCluster(t, 2, true, withGCStateWarmup)
	leader := cluster.GetLeaderServer()
	follower := cluster.GetServer(cluster.GetFollower())
	leaderClient := newWatchGCStatesClient(t, leader.GetAddr())
	followerClient := newWatchGCStatesClient(t, follower.GetAddr())
	header := testutil.NewRequestHeader(leader.GetClusterID())
	leaderLimiter := limitWatchGCStatesConcurrency(t, leader.GetServer())
	proxyLimiter := limitWatchGCStatesConcurrency(t, follower.GetServer())
	activeBefore := prometheusMetricValue(t, "pd_gc_watcher_count", nil)

	for i, skipInitial := range []bool{false, true} {
		initial := uint64(i*20 + 10)
		advanceWatchGCStatesTxnSafePoint(t, leaderClient, header, constant.NullKeyspaceID, initial)
		registration := enableWatchGCStatesRegistrationPoint(t)
		stream, cancel := openForwardedWatchGCStates(t, followerClient, header, skipInitial, leader.GetAddr())
		registration.wait(t)
		registration.disable(re)
		for _, limiter := range []*ratelimit.Controller{leaderLimiter, proxyLimiter} {
			_, current := limiter.GetConcurrencyLimiterStatus("WatchGCStates")
			re.Equal(uint64(1), current)
		}
		if !skipInitial {
			state := recvWatchGCStateForKeyspace(t, stream, constant.NullKeyspaceID)
			re.Equal(initial, state.GetTxnSafePoint())
		}
		for _, client := range []pdpb.PDClient{followerClient, leaderClient} {
			limited, _ := openForwardedWatchGCStates(t, client, header, true, leader.GetAddr())
			_, err := limited.Recv()
			re.Equal(codes.ResourceExhausted, status.Code(err))
		}
		advanceWatchGCStatesTxnSafePoint(t, leaderClient, header, constant.NullKeyspaceID, initial+1)
		// With skip_initial, the very first response must be the live update.
		state := recvWatchGCStateForKeyspace(t, stream, constant.NullKeyspaceID)
		re.Equal(initial+1, state.GetTxnSafePoint())
		cancel()
		_, err := stream.Recv()
		re.Equal(codes.Canceled, status.Code(err))
		testutil.Eventually(re, func() bool {
			_, upstream := leaderLimiter.GetConcurrencyLimiterStatus("WatchGCStates")
			_, proxy := proxyLimiter.GetConcurrencyLimiterStatus("WatchGCStates")
			return upstream == 0 && proxy == 0 && prometheusMetricValue(t, "pd_gc_watcher_count", nil) == activeBefore
		})
	}

	// A leader occupied by a direct watch must reject a forwarded watch too,
	// releasing the proxy's token after propagating RESOURCE_EXHAUSTED.
	direct, cancelDirect := openWatchGCStates(t, leaderClient, header, false)
	recvWatchGCStateForKeyspace(t, direct, constant.NullKeyspaceID)
	limited, _ := openForwardedWatchGCStates(t, followerClient, header, false, leader.GetAddr())
	_, err := limited.Recv()
	re.Equal(codes.ResourceExhausted, status.Code(err))
	cancelDirect()
	testutil.Eventually(re, func() bool {
		_, upstream := leaderLimiter.GetConcurrencyLimiterStatus("WatchGCStates")
		_, proxy := proxyLimiter.GetConcurrencyLimiterStatus("WatchGCStates")
		return upstream == 0 && proxy == 0
	})

	for _, host := range []string{"http://127.0.0.1:1", follower.GetAddr()} {
		stream, _ := openForwardedWatchGCStates(t, followerClient, header, false, host)
		_, err := stream.Recv()
		re.Equal(codes.InvalidArgument, status.Code(err))
		re.Contains(err.Error(), "not leader")
	}
	stream, _ := openForwardedWatchGCStates(t, followerClient, testutil.NewRequestHeader(leader.GetClusterID()+1), false, leader.GetAddr())
	_, err = stream.Recv()
	re.Equal(codes.FailedPrecondition, status.Code(err))
}
