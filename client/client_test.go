// Copyright 2016 TiKV Project Authors.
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

package pd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/routerpb"

	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	"github.com/tikv/pd/client/pkg/utils/tsoutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestTSLessEqual(t *testing.T) {
	re := require.New(t)
	re.True(tsoutil.TSLessEqual(9, 9, 9, 9))
	re.True(tsoutil.TSLessEqual(8, 9, 9, 8))
	re.False(tsoutil.TSLessEqual(9, 8, 8, 9))
	re.False(tsoutil.TSLessEqual(9, 8, 9, 6))
	re.True(tsoutil.TSLessEqual(9, 6, 9, 8))
}

const testClientURL = "tmp://test.url:5255"

func TestClientCtx(t *testing.T) {
	re := require.New(t)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.TODO(), time.Second*3)
	defer cancel()
	cli, err := NewClientWithContext(ctx, caller.TestComponent,
		[]string{testClientURL}, SecurityOption{})
	re.Error(err)
	defer cli.Close()
	re.Less(time.Since(start), time.Second*5)
}

func TestClientWithRetry(t *testing.T) {
	re := require.New(t)
	start := time.Now()
	cli, err := NewClientWithContext(context.TODO(), caller.TestComponent,
		[]string{testClientURL}, SecurityOption{}, opt.WithMaxErrorRetry(5))
	re.Error(err)
	defer cli.Close()
	re.Less(time.Since(start), time.Second*10)
}

func TestIsRetryableGetTSError(t *testing.T) {
	re := require.New(t)

	re.True(isRetryableGetTSError(fmt.Errorf("%s", errs.NotLeaderErr)))
	re.True(isRetryableGetTSError(fmt.Errorf("%s", errs.MismatchCalleeIDErr)))
	re.True(isRetryableGetTSError(perrors.WithStack(errs.ErrClientTSOStreamClosed)))
	re.False(isRetryableGetTSError(errors.New("other error")))
}

func TestRoundUpDurationToSeconds(t *testing.T) {
	re := require.New(t)
	re.Equal(int64(0), roundUpDurationToSeconds(0))
	re.Equal(int64(1), roundUpDurationToSeconds(time.Millisecond))
	re.Equal(int64(1), roundUpDurationToSeconds(time.Second))
	re.Equal(int64(3600), roundUpDurationToSeconds(time.Hour))
	re.Equal(int64(3601), roundUpDurationToSeconds(time.Hour+1))
	// time.Duration(9223372036854775807) -> 9223372036.854... secs -(round up)-> 9223372037
	re.Equal(int64(9223372037), roundUpDurationToSeconds(math.MaxInt64-1))
	re.Equal(int64(math.MaxInt64), roundUpDurationToSeconds(math.MaxInt64))
}

func TestSaturatingStdDurationFromSeconds(t *testing.T) {
	re := require.New(t)

	re.Equal(time.Second*2, saturatingStdDurationFromSeconds(2))
	re.Equal(time.Duration(0), saturatingStdDurationFromSeconds(-2))
	re.Equal(time.Hour, saturatingStdDurationFromSeconds(3600))
	re.Equal(time.Duration(math.MaxInt64), saturatingStdDurationFromSeconds(1<<34))
	re.Equal((1<<33)*time.Second, saturatingStdDurationFromSeconds(1<<33))
	re.Equal(9223372036*time.Second, saturatingStdDurationFromSeconds(9223372036))
	re.Equal(time.Duration(math.MaxInt64), saturatingStdDurationFromSeconds(9223372037))
	re.Equal(time.Duration(math.MaxInt64), saturatingStdDurationFromSeconds(math.MaxInt64))
}

func TestPBToGCStateWithGlobalGCBarriers(t *testing.T) {
	reqStartTime := time.Now()
	base := &pdpb.GCState{
		TxnSafePoint: 10,
		GcSafePoint:  9,
	}

	absent := pbToGCStateWithGlobalGCBarriers(
		base,
		nil,
		reqStartTime,
		true,
	)
	require.False(t, absent.HasGlobalGCBarriers())
	_, err := absent.GetGlobalGCBarriers()
	require.Error(t, err)

	empty := pbToGCStateWithGlobalGCBarriers(
		base,
		&pdpb.GlobalGCBarriersInfo{},
		reqStartTime,
		true,
	)
	require.True(t, empty.HasGlobalGCBarriers())
	barriers, err := empty.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Empty(t, barriers)

	nonEmpty := pbToGCStateWithGlobalGCBarriers(
		base,
		&pdpb.GlobalGCBarriersInfo{
			Barriers: []*pdpb.GlobalGCBarrierInfo{
				{
					BarrierId:  "backup",
					BarrierTs:  20,
					TtlSeconds: 60,
				},
			},
		},
		reqStartTime,
		true,
	)
	require.True(t, nonEmpty.HasGlobalGCBarriers())
	barriers, err = nonEmpty.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Equal(t, "backup", barriers[0].BarrierID)
	require.Equal(t, uint64(20), barriers[0].BarrierTS)
	require.Equal(t, time.Minute, barriers[0].TTL)
}

func TestIsKeyspaceUsingKeyspaceLevelGC(t *testing.T) {
	tests := []struct {
		name string
		meta *keyspacepb.KeyspaceMeta
		want bool
	}{
		{name: "nil metadata", meta: nil, want: false},
		{name: "nil config", meta: &keyspacepb.KeyspaceMeta{}, want: false},
		{name: "empty config", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{}}, want: false},
		{name: "native keyspace level GC", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "keyspace_level"}}, want: true},
		{name: "unified GC", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "unified"}}, want: false},
		{name: "unified GC overrides safe point version v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "unified", "safe_point_version": "v2"}}, want: false},
		{name: "empty mode suppresses legacy v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "", "safe_point_version": "v2"}}, want: false},
		{name: "unknown mode suppresses legacy v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "invalid", "safe_point_version": "v2"}}, want: false},
		{name: "native mode overrides legacy v1", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "keyspace_level", "safe_point_version": "v1"}}, want: true},
		{name: "invalid GC management type", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "111111"}}, want: false},
		{name: "safe point version v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"safe_point_version": "v2"}}, want: true},
		{name: "uppercase safe point version", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"safe_point_version": "V2"}}, want: false},
		{name: "padded safe point version", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"safe_point_version": " v2 "}}, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Given
			meta := test.meta

			// When
			got := IsKeyspaceUsingKeyspaceLevelGC(meta)

			// Then
			require.Equal(t, test.want, got)
		})
	}
}

type mockCompatibilityPDServer struct {
	pdpb.UnimplementedPDServer
	meta_storagepb.UnimplementedMetaStorageServer

	clusterID uint64
	member    *pdpb.Member
	url       string

	mu          sync.RWMutex
	members     []*pdpb.Member
	leader      *pdpb.Member
	serviceMode pdpb.ServiceMode

	region  *metapb.Region
	peer    *metapb.Peer
	buckets *metapb.Buckets

	queryRegionSupported atomic.Bool

	queryRegionHook func(stream pdpb.PD_QueryRegionServer, req *pdpb.QueryRegionRequest) (*pdpb.QueryRegionResponse, error)
	unaryErr        error

	getMembersCount       atomic.Uint64
	getRegionCount        atomic.Int32
	getPrevRegionCount    atomic.Int32
	getRegionByIDCount    atomic.Int32
	queryRegionOpenCount  atomic.Int32
	queryRegionActive     atomic.Int32
	queryRegionFrameCount atomic.Int32
	externalTS            *atomic.Uint64
}

func startMockCompatibilityPDCluster(t *testing.T, supportedFlags ...bool) ([]*mockCompatibilityPDServer, func(leaderIdx int)) {
	t.Helper()
	re := require.New(t)
	const clusterID = uint64(4242)
	sharedExternalTS := &atomic.Uint64{}

	servers := make([]*mockCompatibilityPDServer, 0, len(supportedFlags))
	grpcServers := make([]*grpc.Server, 0, len(supportedFlags))
	listeners := make([]net.Listener, 0, len(supportedFlags))
	members := make([]*pdpb.Member, 0, len(supportedFlags))

	for idx, supported := range supportedFlags {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		re.NoError(err)
		u := "http://" + listener.Addr().String()
		m := &pdpb.Member{
			Name:       fmt.Sprintf("pd-%d", idx+1),
			MemberId:   uint64(idx + 1),
			ClientUrls: []string{u},
		}
		srv := &mockCompatibilityPDServer{
			clusterID:   clusterID,
			serviceMode: pdpb.ServiceMode_PD_SVC_MODE,
			externalTS:  sharedExternalTS,
			member:      m,
			url:         u,
			region:      &metapb.Region{Id: 2, StartKey: []byte("a"), EndKey: []byte("z")},
			peer:        &metapb.Peer{Id: 3, StoreId: 4},
			buckets:     &metapb.Buckets{RegionId: 2, Version: 7, Keys: [][]byte{[]byte("a"), []byte("z")}},
		}
		srv.queryRegionSupported.Store(supported)
		servers = append(servers, srv)
		listeners = append(listeners, listener)
		members = append(members, m)
	}

	setLeader := func(leaderIdx int) {
		for _, srv := range servers {
			srv.mu.Lock()
			srv.members = members
			srv.leader = members[leaderIdx]
			srv.mu.Unlock()
		}
	}
	setLeader(0)

	for idx, srv := range servers {
		gs := grpc.NewServer()
		pdpb.RegisterPDServer(gs, srv)
		meta_storagepb.RegisterMetaStorageServer(gs, srv)
		healthpb.RegisterHealthServer(gs, health.NewServer())
		grpcServers = append(grpcServers, gs)
		listener := listeners[idx]
		go func() {
			_ = gs.Serve(listener)
		}()
	}
	t.Cleanup(func() {
		for _, gs := range grpcServers {
			gs.Stop()
		}
	})
	return servers, setLeader
}

func (s *mockCompatibilityPDServer) responseHeader() *pdpb.ResponseHeader {
	return &pdpb.ResponseHeader{ClusterId: s.clusterID}
}

func (s *mockCompatibilityPDServer) GetMembers(context.Context, *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	s.getMembersCount.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &pdpb.GetMembersResponse{
		Header:  s.responseHeader(),
		Members: s.members,
		Leader:  s.leader,
	}, nil
}

func (s *mockCompatibilityPDServer) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &pdpb.GetClusterInfoResponse{
		Header:       s.responseHeader(),
		ServiceModes: []pdpb.ServiceMode{s.serviceMode},
	}, nil
}

func (s *mockCompatibilityPDServer) Get(context.Context, *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{ClusterId: s.clusterID, Revision: 1},
	}, nil
}

func (s *mockCompatibilityPDServer) unaryRegionResponse(needBuckets bool) *pdpb.GetRegionResponse {
	resp := &pdpb.GetRegionResponse{
		Header: s.responseHeader(),
		Region: s.region,
		Leader: s.peer,
	}
	if needBuckets {
		resp.Buckets = s.buckets
	}
	return resp
}

func (s *mockCompatibilityPDServer) GetRegion(_ context.Context, req *pdpb.GetRegionRequest) (*pdpb.GetRegionResponse, error) {
	s.getRegionCount.Add(1)
	s.mu.RLock()
	err := s.unaryErr
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return s.unaryRegionResponse(req.GetNeedBuckets()), nil
}

func (s *mockCompatibilityPDServer) GetPrevRegion(_ context.Context, req *pdpb.GetRegionRequest) (*pdpb.GetRegionResponse, error) {
	s.getPrevRegionCount.Add(1)
	s.mu.RLock()
	err := s.unaryErr
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return s.unaryRegionResponse(req.GetNeedBuckets()), nil
}

func (s *mockCompatibilityPDServer) GetRegionByID(_ context.Context, req *pdpb.GetRegionByIDRequest) (*pdpb.GetRegionResponse, error) {
	s.getRegionByIDCount.Add(1)
	s.mu.RLock()
	err := s.unaryErr
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return s.unaryRegionResponse(req.GetNeedBuckets()), nil
}

func (s *mockCompatibilityPDServer) QueryRegion(stream pdpb.PD_QueryRegionServer) error {
	s.queryRegionOpenCount.Add(1)
	if !s.queryRegionSupported.Load() {
		return status.Error(codes.Unimplemented, "unknown method QueryRegion for service pdpb.PD")
	}
	s.queryRegionActive.Add(1)
	defer s.queryRegionActive.Add(-1)
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		s.queryRegionFrameCount.Add(1)
		s.mu.RLock()
		hook := s.queryRegionHook
		s.mu.RUnlock()
		if hook != nil {
			resp, hookErr := hook(stream, req)
			if hookErr != nil {
				return hookErr
			}
			if resp != nil {
				if err := stream.Send(resp); err != nil {
					return err
				}
				continue
			}
		}
		regionResp := &pdpb.RegionResponse{
			Region: s.region,
			Leader: s.peer,
		}
		if req.GetNeedBuckets() {
			regionResp.Buckets = s.buckets
		}
		resp := &pdpb.QueryRegionResponse{
			Header:       s.responseHeader(),
			KeyIdMap:     make([]uint64, len(req.GetKeys())),
			PrevKeyIdMap: make([]uint64, len(req.GetPrevKeys())),
			RegionsById:  map[uint64]*pdpb.RegionResponse{s.region.GetId(): regionResp},
		}
		for i := range resp.KeyIdMap {
			resp.KeyIdMap[i] = s.region.GetId()
		}
		for i := range resp.PrevKeyIdMap {
			resp.PrevKeyIdMap[i] = s.region.GetId()
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

type queryRegionFailMetrics struct {
	requestFailed uint64
	cmdFailed     uint64
	cmdFailedWait uint64
}

func snapshotQueryRegionFailMetrics(re *require.Assertions) queryRegionFailMetrics {
	count := func(obs prometheus.Observer) uint64 {
		m := &dto.Metric{}
		re.NoError(obs.(prometheus.Metric).Write(m))
		return m.GetHistogram().GetSampleCount()
	}
	return queryRegionFailMetrics{
		requestFailed: count(metrics.RequestFailedDurationQueryRegion),
		cmdFailed:     count(metrics.CmdFailedDurationQueryRegion),
		cmdFailedWait: count(metrics.CmdFailedDurationQueryRegionWait),
	}
}

func TestQueryRegionUnimplementedFallbackAndSteadyState(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	servers, _ := startMockCompatibilityPDCluster(t, false)
	srv := servers[0]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)
	re.Eventually(func() bool {
		return srv.queryRegionOpenCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)

	metricsBefore := snapshotQueryRegionFailMetrics(re)

	// 1. Discovery call hits Unimplemented on the stream and falls back cleanly to unary.
	r, err := cli.GetRegion(ctx, []byte("b"), opt.WithBuckets())
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.NotNil(r.Buckets)
	re.Equal(uint64(7), r.Buckets.GetVersion())
	re.Equal(int32(1), srv.getRegionCount.Load())

	openAfterDiscovery := srv.queryRegionOpenCount.Load()

	// 2. Concurrent steady-state lookups during cooldown bypass QueryRegion with zero
	// additional stream opens and zero QueryRegion failure metrics.
	const workers = 15
	const perWorker = 4
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker*3)
	for range workers {
		wg.Go(func() {
			for range perWorker {
				if res, callErr := cli.GetRegion(ctx, []byte("b"), opt.WithBuckets()); callErr != nil || res.Meta.GetId() != 2 || res.Buckets == nil {
					errCh <- fmt.Errorf("GetRegion failed: res=%+v err=%w", res, callErr)
				}
				if res, callErr := cli.GetPrevRegion(ctx, []byte("m")); callErr != nil || res.Meta.GetId() != 2 || res.Buckets != nil {
					errCh <- fmt.Errorf("GetPrevRegion failed: res=%+v err=%w", res, callErr)
				}
				if res, callErr := cli.GetRegionByID(ctx, 2, opt.WithBuckets()); callErr != nil || res.Meta.GetId() != 2 || res.Buckets == nil {
					errCh <- fmt.Errorf("GetRegionByID failed: res=%+v err=%w", res, callErr)
				}
			}
		})
	}
	wg.Wait()
	close(errCh)
	for callErr := range errCh {
		re.NoError(callErr)
	}

	re.Equal(openAfterDiscovery, srv.queryRegionOpenCount.Load())
	re.Equal(int32(1+workers*perWorker), srv.getRegionCount.Load())
	re.Equal(int32(workers*perWorker), srv.getPrevRegionCount.Load())
	re.Equal(int32(workers*perWorker), srv.getRegionByIDCount.Load())
	re.Equal(metricsBefore, snapshotQueryRegionFailMetrics(re))

	// 3. Waking connectionDaemon during cooldown (e.g. toggling EnableFollowerHandle)
	// must not reopen QueryRegion streams against the unsupported PD.
	re.NoError(cli.UpdateOption(opt.EnableFollowerHandle, true))
	re.NoError(cli.UpdateOption(opt.EnableFollowerHandle, false))
	time.Sleep(50 * time.Millisecond)
	re.Equal(openAfterDiscovery, srv.queryRegionOpenCount.Load())
}

func TestGetRegionAppliesOptionsOnceAcrossAllPaths(t *testing.T) {
	makeStatefulBucketsOpt := func(calls *atomic.Int32) opt.GetRegionOption {
		return func(op *opt.GetRegionOp) {
			if calls.Add(1) == 1 {
				op.NeedBuckets = true
			}
		}
	}

	t.Run("supported stream path", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, true)
		srv := servers[0]
		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		for _, call := range []func(opt.GetRegionOption) (*router.Region, error){
			func(o opt.GetRegionOption) (*router.Region, error) { return cli.GetRegion(ctx, []byte("b"), o) },
			func(o opt.GetRegionOption) (*router.Region, error) { return cli.GetPrevRegion(ctx, []byte("m"), o) },
			func(o opt.GetRegionOption) (*router.Region, error) { return cli.GetRegionByID(ctx, 2, o) },
		} {
			framesBefore := srv.queryRegionFrameCount.Load()
			var calls atomic.Int32
			r, callErr := call(makeStatefulBucketsOpt(&calls))
			re.NoError(callErr)
			re.Equal(int32(1), calls.Load())
			re.NotNil(r.Buckets)
			re.Equal(uint64(7), r.Buckets.GetVersion())
			re.Equal(framesBefore+1, srv.queryRegionFrameCount.Load())
		}
		re.Zero(srv.getRegionCount.Load())
		re.Zero(srv.getPrevRegionCount.Load())
		re.Zero(srv.getRegionByIDCount.Load())
	})

	t.Run("first-discovery unimplemented fallback and cooldown fast path", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			call       func(Client, context.Context, opt.GetRegionOption) (*router.Region, error)
			unaryCount func(*mockCompatibilityPDServer) int32
		}{
			{
				name: "GetRegion",
				call: func(c Client, ctx context.Context, o opt.GetRegionOption) (*router.Region, error) {
					return c.GetRegion(ctx, []byte("b"), o)
				},
				unaryCount: func(s *mockCompatibilityPDServer) int32 { return s.getRegionCount.Load() },
			},
			{
				name: "GetPrevRegion",
				call: func(c Client, ctx context.Context, o opt.GetRegionOption) (*router.Region, error) {
					return c.GetPrevRegion(ctx, []byte("m"), o)
				},
				unaryCount: func(s *mockCompatibilityPDServer) int32 { return s.getPrevRegionCount.Load() },
			},
			{
				name: "GetRegionByID",
				call: func(c Client, ctx context.Context, o opt.GetRegionOption) (*router.Region, error) {
					return c.GetRegionByID(ctx, 2, o)
				},
				unaryCount: func(s *mockCompatibilityPDServer) int32 { return s.getRegionByIDCount.Load() },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				servers, _ := startMockCompatibilityPDCluster(t, false)
				srv := servers[0]
				cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
				re.NoError(err)
				t.Cleanup(cli.Close)
				re.Eventually(func() bool {
					return srv.queryRegionOpenCount.Load() >= 1
				}, 2*time.Second, 10*time.Millisecond)

				var discoveryCalls atomic.Int32
				r, err := tc.call(cli, ctx, makeStatefulBucketsOpt(&discoveryCalls))
				re.NoError(err)
				re.Equal(int32(1), discoveryCalls.Load())
				re.NotNil(r.Buckets)
				re.Equal(uint64(7), r.Buckets.GetVersion())
				re.Equal(int32(1), tc.unaryCount(srv))
				openAfterDiscovery := srv.queryRegionOpenCount.Load()

				var fastPathCalls atomic.Int32
				r, err = tc.call(cli, ctx, makeStatefulBucketsOpt(&fastPathCalls))
				re.NoError(err)
				re.Equal(int32(1), fastPathCalls.Load())
				re.NotNil(r.Buckets)
				re.Equal(uint64(7), r.Buckets.GetVersion())
				re.Equal(openAfterDiscovery, srv.queryRegionOpenCount.Load())
				re.Equal(int32(2), tc.unaryCount(srv))
			})
		}
	})
}

func TestQueryRegionMixedVersionFollowers(t *testing.T) {
	t.Run("upgraded leader keeps streaming while unsupported follower enters cooldown", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		servers, _ := startMockCompatibilityPDCluster(t, true, true, false)
		leader, newFollower, oldFollower := servers[0], servers[1], servers[2]

		cli, err := NewClientWithContext(
			ctx,
			caller.TestComponent,
			[]string{leader.url, newFollower.url, oldFollower.url},
			SecurityOption{},
			opt.WithEnableFollowerHandle(true),
		)
		re.NoError(err)
		t.Cleanup(cli.Close)

		re.Eventually(func() bool {
			return leader.queryRegionActive.Load() == 1 &&
				newFollower.queryRegionActive.Load() == 1 &&
				oldFollower.queryRegionOpenCount.Load() >= 1
		}, 2*time.Second, 10*time.Millisecond)

		totalUnary := func() int32 {
			return leader.getRegionCount.Load() + newFollower.getRegionCount.Load() + oldFollower.getRegionCount.Load()
		}

		// Drive follower-eligible lookups until oldFollower is picked once and falls back.
		deadline := time.Now().Add(2 * time.Second)
		for totalUnary() < 1 {
			re.True(time.Now().Before(deadline), "timed out waiting for oldFollower fallback")
			r, callErr := cli.GetRegion(ctx, []byte("b"), opt.WithAllowFollowerHandle())
			re.NoError(callErr)
			re.Equal(uint64(2), r.Meta.GetId())
			if totalUnary() < 1 {
				time.Sleep(time.Millisecond)
			}
		}

		unaryAfterEvict := totalUnary()
		oldOpenAfterEvict := oldFollower.queryRegionOpenCount.Load()
		framesBefore := leader.queryRegionFrameCount.Load() + newFollower.queryRegionFrameCount.Load()

		for range 60 {
			r, callErr := cli.GetRegion(ctx, []byte("b"), opt.WithAllowFollowerHandle())
			re.NoError(callErr)
			re.Equal(uint64(2), r.Meta.GetId())
		}
		re.Equal(unaryAfterEvict, totalUnary())
		re.Equal(oldOpenAfterEvict, oldFollower.queryRegionOpenCount.Load())
		re.Greater(leader.queryRegionFrameCount.Load()+newFollower.queryRegionFrameCount.Load(), framesBefore)
	})

	t.Run("old leader falls back to unary for both leader and follower-eligible calls", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		servers, _ := startMockCompatibilityPDCluster(t, false, true)
		oldLeader, newFollower := servers[0], servers[1]

		cli, err := NewClientWithContext(
			ctx,
			caller.TestComponent,
			[]string{oldLeader.url, newFollower.url},
			SecurityOption{},
			opt.WithEnableFollowerHandle(true),
		)
		re.NoError(err)
		t.Cleanup(cli.Close)

		re.Eventually(func() bool {
			return oldLeader.queryRegionOpenCount.Load() >= 1 && newFollower.queryRegionActive.Load() == 1
		}, 2*time.Second, 10*time.Millisecond)

		r, err := cli.GetRegion(ctx, []byte("b"))
		re.NoError(err)
		re.Equal(uint64(2), r.Meta.GetId())

		openAfterFallback := oldLeader.queryRegionOpenCount.Load()
		framesAfterFallback := newFollower.queryRegionFrameCount.Load()
		for i := range 20 {
			var opts []opt.GetRegionOption
			if i%2 == 0 {
				opts = append(opts, opt.WithAllowFollowerHandle())
			}
			res, callErr := cli.GetRegion(ctx, []byte("b"), opts...)
			re.NoError(callErr)
			re.Equal(uint64(2), res.Meta.GetId())
		}
		re.Equal(openAfterFallback, oldLeader.queryRegionOpenCount.Load())
		re.Equal(framesAfterFallback, newFollower.queryRegionFrameCount.Load())
	})
}

func TestQueryRegionUpgradeAndRollbackRecovery(t *testing.T) {
	t.Run("rolling upgrade leader switch resumes immediately and rollback falls back cleanly", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		servers, setLeader := startMockCompatibilityPDCluster(t, false, true)
		oldPD, newPD := servers[0], servers[1]

		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{oldPD.url, newPD.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		switchLeader := func(idx int, wantURL string) {
			t.Helper()
			setLeader(idx)
			re.Eventually(func() bool {
				_ = cli.GetServiceDiscovery().CheckMemberChanged()
				return cli.GetLeaderURL() == wantURL
			}, 2*time.Second, 10*time.Millisecond)
		}

		// 1. Degrade on oldPD leader.
		r, err := cli.GetRegion(ctx, []byte("b"))
		re.NoError(err)
		re.Equal(uint64(2), r.Meta.GetId())
		re.Equal(int32(1), oldPD.getRegionCount.Load())

		// 2. Switch leader oldPD -> newPD: immediately resumes QueryRegion without waiting for TTL.
		switchLeader(1, newPD.url)
		re.Eventually(func() bool {
			res, callErr := cli.GetRegion(ctx, []byte("b"))
			return callErr == nil && res.Meta.GetId() == 2 && newPD.queryRegionFrameCount.Load() >= 1
		}, 2*time.Second, 10*time.Millisecond)

		// 3. Roll back to oldPD: fast-paths back to unary while oldPD is still in cooldown,
		// and releases newPD's non-leader stream rather than skipping GC.
		unaryBefore := oldPD.getRegionCount.Load()
		switchLeader(0, oldPD.url)
		re.Eventually(func() bool {
			return newPD.queryRegionActive.Load() == 0
		}, 2*time.Second, 10*time.Millisecond)
		r, err = cli.GetRegion(ctx, []byte("b"))
		re.NoError(err)
		re.Equal(uint64(2), r.Meta.GetId())
		re.Greater(oldPD.getRegionCount.Load(), unaryBefore)

		// 4. Switch back to newPD: immediately resumes streaming (newPD was never marked).
		framesBefore := newPD.queryRegionFrameCount.Load()
		switchLeader(1, newPD.url)
		re.Eventually(func() bool {
			res, callErr := cli.GetRegion(ctx, []byte("b"))
			return callErr == nil && res.Meta.GetId() == 2 && newPD.queryRegionFrameCount.Load() > framesBefore
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("in-place upgrade recovers automatically after cooldown expires", func(t *testing.T) {
		re := require.New(t)
		re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/router/fastUnsupportedCooldown", "return(true)"))
		t.Cleanup(func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/router/fastUnsupportedCooldown"))
		})

		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, false)
		srv := servers[0]

		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		// 1. Degrade on legacy server.
		r, err := cli.GetRegion(ctx, []byte("b"))
		re.NoError(err)
		re.Equal(uint64(2), r.Meta.GetId())
		re.Equal(int32(1), srv.getRegionCount.Load())

		// 2. Upgrade server in-place; once the 50ms cooldown expires, normal traffic resumes streaming.
		srv.queryRegionSupported.Store(true)
		re.Eventually(func() bool {
			res, callErr := cli.GetRegion(ctx, []byte("b"))
			return callErr == nil && res.Meta.GetId() == 2 && srv.queryRegionFrameCount.Load() >= 1
		}, 2*time.Second, 20*time.Millisecond)

		// 3. Steady state after recovery uses QueryRegion stream with zero unary RPCs.
		unaryAfterRecovery := srv.getRegionCount.Load()
		framesBefore := srv.queryRegionFrameCount.Load()
		for range 10 {
			res, callErr := cli.GetRegion(ctx, []byte("b"))
			re.NoError(callErr)
			re.Equal(uint64(2), res.Meta.GetId())
		}
		re.Equal(unaryAfterRecovery, srv.getRegionCount.Load())
		re.Greater(srv.queryRegionFrameCount.Load(), framesBefore)
	})
}

type legacyRegionCmdFailMetrics struct {
	getRegion     uint64
	getPrevRegion uint64
	getRegionByID uint64
}

func snapshotLegacyRegionCmdFailMetrics(re *require.Assertions) legacyRegionCmdFailMetrics {
	count := func(obs prometheus.Observer) uint64 {
		m := &dto.Metric{}
		re.NoError(obs.(prometheus.Metric).Write(m))
		return m.GetHistogram().GetSampleCount()
	}
	return legacyRegionCmdFailMetrics{
		getRegion:     count(metrics.CmdFailedDurationGetRegion),
		getPrevRegion: count(metrics.CmdFailedDurationGetPrevRegion),
		getRegionByID: count(metrics.CmdFailedDurationGetRegionByID),
	}
}

func TestQueryRegionRecordsLegacyCmdFailedMetrics(t *testing.T) {
	type regionCall struct {
		name  string
		call  func(context.Context, Client) (*router.Region, error)
		delta func(before, after legacyRegionCmdFailMetrics) legacyRegionCmdFailMetrics
	}
	calls := []regionCall{
		{
			name: "GetRegion",
			call: func(ctx context.Context, c Client) (*router.Region, error) {
				return c.GetRegion(ctx, []byte("b"))
			},
			delta: func(before, _ legacyRegionCmdFailMetrics) legacyRegionCmdFailMetrics {
				before.getRegion++
				return before
			},
		},
		{
			name: "GetPrevRegion",
			call: func(ctx context.Context, c Client) (*router.Region, error) {
				return c.GetPrevRegion(ctx, []byte("m"))
			},
			delta: func(before, _ legacyRegionCmdFailMetrics) legacyRegionCmdFailMetrics {
				before.getPrevRegion++
				return before
			},
		},
		{
			name: "GetRegionByID",
			call: func(ctx context.Context, c Client) (*router.Region, error) {
				return c.GetRegionByID(ctx, 2)
			},
			delta: func(before, _ legacyRegionCmdFailMetrics) legacyRegionCmdFailMetrics {
				before.getRegionByID++
				return before
			},
		},
	}

	t.Run("stream transport error", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, true)
		srv := servers[0]
		srv.mu.Lock()
		srv.queryRegionHook = func(pdpb.PD_QueryRegionServer, *pdpb.QueryRegionRequest) (*pdpb.QueryRegionResponse, error) {
			return nil, status.Error(codes.Unavailable, "stream unavailable")
		}
		srv.mu.Unlock()

		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		for _, tc := range calls {
			before := snapshotLegacyRegionCmdFailMetrics(re)
			_, callErr := tc.call(ctx, cli)
			re.Error(callErr, tc.name)
			after := snapshotLegacyRegionCmdFailMetrics(re)
			re.Equal(tc.delta(before, after), after, tc.name)
		}
		re.Zero(srv.getRegionCount.Load())
		re.Zero(srv.getPrevRegionCount.Load())
		re.Zero(srv.getRegionByIDCount.Load())
	})

	t.Run("stream response header error", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, true)
		srv := servers[0]
		srv.mu.Lock()
		srv.queryRegionHook = func(pdpb.PD_QueryRegionServer, *pdpb.QueryRegionRequest) (*pdpb.QueryRegionResponse, error) {
			return &pdpb.QueryRegionResponse{
				Header: &pdpb.ResponseHeader{
					ClusterId: srv.clusterID,
					Error: &pdpb.Error{
						Type:    pdpb.ErrorType_NOT_BOOTSTRAPPED,
						Message: "cluster is not bootstrapped",
					},
				},
			}, nil
		}
		srv.mu.Unlock()

		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		for _, tc := range calls {
			before := snapshotLegacyRegionCmdFailMetrics(re)
			_, callErr := tc.call(ctx, cli)
			re.Error(callErr, tc.name)
			after := snapshotLegacyRegionCmdFailMetrics(re)
			re.Equal(tc.delta(before, after), after, tc.name)
		}
	})

	t.Run("caller context deadline exceeded", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, true)
		srv := servers[0]
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		srv.mu.Lock()
		srv.queryRegionHook = func(stream pdpb.PD_QueryRegionServer, _ *pdpb.QueryRegionRequest) (*pdpb.QueryRegionResponse, error) {
			select {
			case <-release:
			case <-stream.Context().Done():
				return nil, stream.Context().Err()
			}
			return nil, nil
		}
		srv.mu.Unlock()

		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		for _, tc := range calls {
			before := snapshotLegacyRegionCmdFailMetrics(re)
			reqCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			_, callErr := tc.call(reqCtx, cli)
			cancel()
			re.ErrorIs(callErr, context.DeadlineExceeded, tc.name)
			after := snapshotLegacyRegionCmdFailMetrics(re)
			re.Equal(tc.delta(before, after), after, tc.name)
		}
	})

	t.Run("success and unimplemented fallback", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, true)
		srv := servers[0]

		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		// Successful QueryRegion calls must not increment failure metrics.
		for _, tc := range calls {
			before := snapshotLegacyRegionCmdFailMetrics(re)
			r, callErr := tc.call(ctx, cli)
			re.NoError(callErr, tc.name)
			re.Equal(uint64(2), r.Meta.GetId(), tc.name)
			re.Equal(before, snapshotLegacyRegionCmdFailMetrics(re), tc.name)
		}

		// Unimplemented fallback to unary: success records 0 failures, unary failure records exactly 1.
		srv.queryRegionSupported.Store(false)
		srv.mu.Lock()
		srv.queryRegionHook = func(pdpb.PD_QueryRegionServer, *pdpb.QueryRegionRequest) (*pdpb.QueryRegionResponse, error) {
			return nil, status.Error(codes.Unimplemented, "unknown method QueryRegion for service pdpb.PD")
		}
		srv.mu.Unlock()

		for _, tc := range calls {
			before := snapshotLegacyRegionCmdFailMetrics(re)
			r, callErr := tc.call(ctx, cli)
			re.NoError(callErr, tc.name)
			re.Equal(uint64(2), r.Meta.GetId(), tc.name)
			re.Equal(before, snapshotLegacyRegionCmdFailMetrics(re), tc.name)
		}

		srv.mu.Lock()
		srv.unaryErr = status.Error(codes.Internal, "unary failure")
		srv.mu.Unlock()

		for _, tc := range calls {
			before := snapshotLegacyRegionCmdFailMetrics(re)
			_, callErr := tc.call(ctx, cli)
			re.Error(callErr, tc.name)
			after := snapshotLegacyRegionCmdFailMetrics(re)
			re.Equal(tc.delta(before, after), after, tc.name)
		}
	})
}

func (s *mockCompatibilityPDServer) isLeader() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.leader != nil && s.leader.GetMemberId() == s.member.GetMemberId()
}

func (s *mockCompatibilityPDServer) GetExternalTimestamp(context.Context, *pdpb.GetExternalTimestampRequest) (*pdpb.GetExternalTimestampResponse, error) {
	if !s.isLeader() {
		return nil, status.Error(codes.Unavailable, errs.NotLeaderErr)
	}
	return &pdpb.GetExternalTimestampResponse{
		Header:    s.responseHeader(),
		Timestamp: s.externalTS.Load(),
	}, nil
}

func (s *mockCompatibilityPDServer) SetExternalTimestamp(_ context.Context, req *pdpb.SetExternalTimestampRequest) (*pdpb.SetExternalTimestampResponse, error) {
	if !s.isLeader() {
		return nil, status.Error(codes.Unavailable, errs.NotLeaderErr)
	}
	if req.GetTimestamp() <= s.externalTS.Load() {
		return &pdpb.SetExternalTimestampResponse{
			Header: &pdpb.ResponseHeader{
				ClusterId: s.clusterID,
				Error: &pdpb.Error{
					Type:    pdpb.ErrorType_INVALID_VALUE,
					Message: "the external timestamp should be larger than current external timestamp",
				},
			},
		}, nil
	}
	s.externalTS.Store(req.GetTimestamp())
	return &pdpb.SetExternalTimestampResponse{Header: s.responseHeader()}, nil
}

func TestExternalTimestampLeaderTransferRecovery(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	sampleCount := func(observer prometheus.Observer) uint64 {
		m := &dto.Metric{}
		re.NoError(observer.(prometheus.Metric).Write(m))
		return m.GetHistogram().GetSampleCount()
	}

	servers, setLeader := startMockCompatibilityPDCluster(t, false, false)
	// Keep TSO and router workers from scheduling unrelated member checks.
	for _, srv := range servers {
		srv.mu.Lock()
		srv.serviceMode = pdpb.ServiceMode_UNKNOWN_SVC_MODE
		srv.mu.Unlock()
	}
	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{servers[0].url, servers[1].url}, SecurityOption{}, opt.WithEnableRouterClient(false))
	re.NoError(err)
	t.Cleanup(cli.Close)
	discovery := cli.GetServiceDiscovery()
	getMembersCount := func() uint64 {
		return servers[0].getMembersCount.Load() + servers[1].getMembersCount.Load()
	}

	getCmdBefore := sampleCount(metrics.CmdDurationGetExternalTimestamp)
	getFailBefore := sampleCount(metrics.CmdFailedDurationGetExternalTimestamp)
	setCmdBefore := sampleCount(metrics.CmdDurationSetExternalTimestamp)
	setFailBefore := sampleCount(metrics.CmdFailedDurationSetExternalTimestamp)

	re.NoError(cli.SetExternalTimestamp(ctx, 100))
	ts, err := cli.GetExternalTimestamp(ctx)
	re.NoError(err)
	re.Equal(uint64(100), ts)
	re.Equal(setCmdBefore+1, sampleCount(metrics.CmdDurationSetExternalTimestamp))
	re.Equal(getCmdBefore+1, sampleCount(metrics.CmdDurationGetExternalTimestamp))
	re.Equal(setFailBefore, sampleCount(metrics.CmdFailedDurationSetExternalTimestamp))
	re.Equal(getFailBefore, sampleCount(metrics.CmdFailedDurationGetExternalTimestamp))

	// Application header errors record failed duration without scheduling member discovery.
	membersBefore := getMembersCount()
	err = cli.SetExternalTimestamp(ctx, 50)
	re.ErrorContains(err, "should be larger")
	re.Equal(setFailBefore+1, sampleCount(metrics.CmdFailedDurationSetExternalTimestamp))
	re.Never(func() bool {
		return getMembersCount() != membersBefore
	}, 100*time.Millisecond, 10*time.Millisecond, "INVALID_VALUE triggered member discovery")

	// Switch leader pd-1 -> pd-2: GetExternalTimestamp hits NotLeader and schedules member discovery.
	setLeader(1)
	_, err = cli.GetExternalTimestamp(ctx)
	re.Error(err)
	re.Equal(codes.Unavailable, status.Code(err))
	re.Equal(getFailBefore+1, sampleCount(metrics.CmdFailedDurationGetExternalTimestamp))
	// Wait for the scheduled check without sending more RPCs to the old leader.
	re.Eventually(func() bool {
		return discovery.GetServingURL() == servers[1].url
	}, 2*time.Second, 10*time.Millisecond)
	ts, err = cli.GetExternalTimestamp(ctx)
	re.NoError(err)
	re.Equal(uint64(100), ts)

	// Switch leader pd-2 -> pd-1: SetExternalTimestamp hits NotLeader and schedules member discovery.
	setLeader(0)
	err = cli.SetExternalTimestamp(ctx, 200)
	re.Error(err)
	re.Equal(codes.Unavailable, status.Code(err))
	re.Equal(setFailBefore+2, sampleCount(metrics.CmdFailedDurationSetExternalTimestamp))
	re.Eventually(func() bool {
		return discovery.GetServingURL() == servers[0].url
	}, 2*time.Second, 10*time.Millisecond)
	re.NoError(cli.SetExternalTimestamp(ctx, 200))

	ts, err = cli.GetExternalTimestamp(ctx)
	re.NoError(err)
	re.Equal(uint64(200), ts)
}

// routerFallbackPDServer records the metadata of the requests that may be sent to the router service.
type routerFallbackPDServer struct {
	*mockCompatibilityPDServer
	lastMD atomic.Pointer[metadata.MD]
}

func (s *routerFallbackPDServer) record(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.lastMD.Store(&md)
}

func (s *routerFallbackPDServer) GetRegion(ctx context.Context, req *pdpb.GetRegionRequest) (*pdpb.GetRegionResponse, error) {
	s.record(ctx)
	return s.mockCompatibilityPDServer.GetRegion(ctx, req)
}

func (s *routerFallbackPDServer) BatchScanRegions(ctx context.Context, _ *pdpb.BatchScanRegionsRequest) (*pdpb.BatchScanRegionsResponse, error) {
	s.record(ctx)
	return &pdpb.BatchScanRegionsResponse{Header: s.responseHeader()}, nil
}

func (s *routerFallbackPDServer) GetStore(ctx context.Context, _ *pdpb.GetStoreRequest) (*pdpb.GetStoreResponse, error) {
	s.record(ctx)
	return &pdpb.GetStoreResponse{Header: s.responseHeader(), Store: &metapb.Store{Id: 1}}, nil
}

func (s *routerFallbackPDServer) GetAllStores(ctx context.Context, _ *pdpb.GetAllStoresRequest) (*pdpb.GetAllStoresResponse, error) {
	s.record(ctx)
	return &pdpb.GetAllStoresResponse{Header: s.responseHeader()}, nil
}

// TestRouterServiceFallbackRespectsFollowerHandle verifies that, without any router service endpoint,
// a follower reached instead of the unreachable leader forwards the request unless follower handling is allowed.
func TestRouterServiceFallbackRespectsFollowerHandle(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	var (
		listeners [2]net.Listener
		members   [2]*pdpb.Member
	)
	for i := range members {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		re.NoError(err)
		listeners[i] = listener
		members[i] = &pdpb.Member{MemberId: uint64(i + 1), ClientUrls: []string{"http://" + listener.Addr().String()}}
	}
	leaderURL, followerURL := members[0].GetClientUrls()[0], members[1].GetClientUrls()[0]
	srv := &routerFallbackPDServer{mockCompatibilityPDServer: &mockCompatibilityPDServer{
		clusterID: 4242,
		members:   members[:],
		leader:    members[0],
		region:    &metapb.Region{Id: 2, StartKey: []byte("a"), EndKey: []byte("z")},
		peer:      &metapb.Peer{Id: 3, StoreId: 4},
	}}
	var grpcServers [2]*grpc.Server
	for i, listener := range listeners {
		grpcServer := grpc.NewServer()
		pdpb.RegisterPDServer(grpcServer, srv)
		meta_storagepb.RegisterMetaStorageServer(grpcServer, srv)
		healthpb.RegisterHealthServer(grpcServer, health.NewServer())
		go func() { _ = grpcServer.Serve(listener) }()
		t.Cleanup(grpcServer.Stop)
		grpcServers[i] = grpcServer
	}

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{leaderURL, followerURL}, SecurityOption{},
		opt.WithForwardingOption(true), opt.WithEnableRouterClient(false))
	re.NoError(err)
	t.Cleanup(cli.Close)
	// Make the leader unreachable, so the leader client falls back to the follower.
	grpcServers[0].Stop()
	re.Eventually(func() bool {
		return cli.GetServiceDiscovery().GetServiceClient().GetURL() == followerURL
	}, 5*time.Second, 10*time.Millisecond)

	batchScan := func(opts ...opt.GetRegionOption) func() error {
		return func() error {
			_, err := cli.BatchScanRegions(ctx, []router.KeyRange{{StartKey: []byte("a"), EndKey: []byte("z")}}, 1, opts...)
			return err
		}
	}
	for _, tc := range []struct {
		name                 string
		enableFollowerHandle bool
		request              func() error
		followerHandle       bool
	}{
		{name: "BatchScanRegions leader only", request: batchScan(opt.WithAllowPDLeaderOnly())},
		{name: "BatchScanRegions router", request: batchScan(opt.WithAllowRouterServiceHandle())},
		{name: "BatchScanRegions router, follower handle not requested", enableFollowerHandle: true,
			request: batchScan(opt.WithAllowRouterServiceHandle())},
		{name: "BatchScanRegions router and follower, follower handle disabled",
			request: batchScan(opt.WithAllowRouterServiceHandle(), opt.WithAllowFollowerHandle())},
		{name: "BatchScanRegions router and follower", enableFollowerHandle: true, followerHandle: true,
			request: batchScan(opt.WithAllowRouterServiceHandle(), opt.WithAllowFollowerHandle())},
		{name: "BatchScanRegions follower", enableFollowerHandle: true, followerHandle: true,
			request: batchScan(opt.WithAllowFollowerHandle())},
		{name: "GetRegion router", request: func() error {
			_, err := cli.GetRegion(ctx, []byte("b"), opt.WithAllowRouterServiceHandle())
			return err
		}},
		{name: "GetStore router", request: func() error {
			_, err := cli.GetStore(ctx, 1, opt.WithAllowRouterServiceHandleStoreRequest())
			return err
		}},
		{name: "GetAllStores router", request: func() error {
			_, err := cli.GetAllStores(ctx, opt.WithAllowRouterServiceHandleStoreRequest())
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			re.NoError(cli.UpdateOption(opt.EnableFollowerHandle, tc.enableFollowerHandle))
			srv.lastMD.Store(nil)
			re.NoError(tc.request())
			md := srv.lastMD.Load()
			re.NotNil(md)
			if tc.followerHandle {
				re.NotEmpty(md.Get(grpcutil.FollowerHandleMetadataKey))
				re.Empty(md.Get(grpcutil.ForwardMetadataKey))
			} else {
				re.Empty(md.Get(grpcutil.FollowerHandleMetadataKey))
				re.Equal([]string{leaderURL}, md.Get(grpcutil.ForwardMetadataKey))
			}
		})
	}
}

func TestRouterClientCallbackForwardingOnToggle(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	servers, setLeader := startMockCompatibilityPDCluster(t, true, true)
	srv0, srv1 := servers[0], servers[1]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv0.url, srv1.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	re.Eventually(func() bool {
		r, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && r.Meta.GetId() == 2 && srv0.queryRegionFrameCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)

	// Toggle EnableRouterClient repeatedly, waiting for each transition so
	// EnableRouterClientCh coalescing cannot mask actual destroy/recreate cycles,
	// and track destroyed instances with weak pointers to verify discovery callbacks
	// do not retain closed router clients.
	destroyed := make([]weak.Pointer[router.Cli], 0, 10)
	for range 10 {
		prev := cli.(*client).getRouterClient()
		re.NotNil(prev)
		destroyed = append(destroyed, weak.Make(prev))
		re.NoError(cli.UpdateOption(opt.EnableRouterClient, false))
		re.Eventually(func() bool {
			return cli.(*client).getRouterClient() == nil
		}, time.Second, 5*time.Millisecond)

		re.NoError(cli.UpdateOption(opt.EnableRouterClient, true))
		re.Eventually(func() bool {
			cur := cli.(*client).getRouterClient()
			return cur != nil && cur != prev
		}, time.Second, 5*time.Millisecond)
	}

	re.Eventually(func() bool {
		runtime.GC()
		for _, wp := range destroyed {
			if wp.Value() != nil {
				return false
			}
		}
		return true
	}, 2*time.Second, 10*time.Millisecond, "closed router.Cli instances must not be retained by discovery callbacks")

	// Recreate the router client behind a barrier so both startup passes
	// (initial iteration + post-publish ScheduleUpdateConnection) finish before
	// switching leaders.
	recreateRouterClientWithBarrier(t, cli)

	re.Eventually(func() bool {
		return srv0.queryRegionActive.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
	re.Zero(srv1.queryRegionOpenCount.Load())

	// Switch leader with no client traffic and verify innerClient callback
	// forwarding proactively opens a stream on the new leader and closes the old one.
	setLeader(1)
	re.Eventually(func() bool {
		return cli.GetServiceDiscovery().CheckMemberChanged() == nil &&
			cli.GetServiceDiscovery().GetServingURL() == srv1.url
	}, 2*time.Second, 10*time.Millisecond)
	re.Eventually(func() bool {
		return srv1.queryRegionOpenCount.Load() >= 1 &&
			srv1.queryRegionActive.Load() >= 1 &&
			srv0.queryRegionActive.Load() == 0
	}, 2*time.Second, 10*time.Millisecond)

	r, callErr := cli.GetRegion(ctx, []byte("b"))
	re.NoError(callErr)
	re.Equal(uint64(2), r.Meta.GetId())
	re.GreaterOrEqual(srv1.queryRegionFrameCount.Load(), int32(1))
}

func TestRouterClientPDMembersChangedForwarding(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	servers, setLeader := startMockCompatibilityPDCluster(t, true, true)
	srv0, srv1 := servers[0], servers[1]

	// Start as a single-node cluster so adding srv1 later changes only the PD
	// member list without switching leaders.
	srv0.mu.Lock()
	srv0.members = []*pdpb.Member{srv0.member}
	srv0.mu.Unlock()

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv0.url}, SecurityOption{},
		opt.WithEnableFollowerHandle(true))
	re.NoError(err)
	t.Cleanup(cli.Close)

	recreateRouterClientWithBarrier(t, cli)

	re.Eventually(func() bool {
		return srv0.queryRegionActive.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
	re.Zero(srv1.queryRegionOpenCount.Load())

	// Pre-seed srv1's gRPC conn to isolate callback forwarding from the
	// pre-existing serviceDiscovery.updateMember ordering where updateURLs
	// fires onMembersChanged before updateFollowers dials clientConns.
	_, err = cli.GetServiceDiscovery().GetOrCreateGRPCConn(srv1.url)
	re.NoError(err)

	// Add srv1 as a follower while keeping srv0 as leader (so switchLeader is a
	// no-op and only serviceDiscovery's member-change callback fires).
	setLeader(0)
	re.Eventually(func() bool {
		return cli.GetServiceDiscovery().CheckMemberChanged() == nil &&
			slices.Contains(cli.GetServiceDiscovery().GetServiceURLs(), srv1.url)
	}, 2*time.Second, 10*time.Millisecond)

	re.Eventually(func() bool {
		return srv1.queryRegionOpenCount.Load() >= 1 && srv1.queryRegionActive.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
}

type mockRouterServiceServer struct {
	routerpb.UnimplementedRouterServer
	openCount atomic.Int32
	active    atomic.Int32
}

func (s *mockRouterServiceServer) QueryRegion(stream routerpb.Router_QueryRegionServer) error {
	s.openCount.Add(1)
	s.active.Add(1)
	defer s.active.Add(-1)
	for {
		_, err := stream.Recv()
		if err != nil {
			return nil
		}
	}
}

type msRegistryPDServer struct {
	*mockCompatibilityPDServer
	msMu    sync.RWMutex
	msAddrs []string
}

func (s *msRegistryPDServer) Get(_ context.Context, _ *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
	s.msMu.RLock()
	addrs := append([]string(nil), s.msAddrs...)
	s.msMu.RUnlock()
	kvs := make([]*meta_storagepb.KeyValue, 0, len(addrs))
	for i, addr := range addrs {
		val, err := json.Marshal(metastorage.ServiceRegistryEntry{
			Name:        fmt.Sprintf("router-%d", i),
			ServiceAddr: addr,
		})
		if err != nil {
			return nil, err
		}
		kvs = append(kvs, &meta_storagepb.KeyValue{
			Key:   []byte(fmt.Sprintf("/ms/%d/router/registry/%s", s.clusterID, addr)),
			Value: val,
		})
	}
	return &meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{ClusterId: s.clusterID, Revision: 1},
		Kvs:    kvs,
	}, nil
}

// barrierMsDiscovery isolates msDiscovery callback wakeups during tests by
// returning an always-empty map until the recreated router client's startup
// connection passes have completed, selecting the map and counting calls under
// the same mutex so a startup pass cannot race with enabling real connections.
type barrierMsDiscovery struct {
	sd.ServiceDiscovery
	emptyConns sync.Map

	mu        sync.Mutex
	calls     int
	allowReal bool
}

func (b *barrierMsDiscovery) GetClientConns() *sync.Map {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if !b.allowReal {
		return &b.emptyConns
	}
	return b.ServiceDiscovery.GetClientConns()
}

func (b *barrierMsDiscovery) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

func (b *barrierMsDiscovery) enableRealConns() {
	b.mu.Lock()
	b.allowReal = true
	b.mu.Unlock()
}

// recreateRouterClientWithBarrier disables and quiesces the current router
// client, wraps inner.msDiscovery (preserving the callback registered by
// inner.init on the original msDiscovery), re-enables the router client, and
// waits for both startup passes (pass 1: initial connectionDaemon iteration,
// pass 2: post-publish ScheduleUpdateConnection) to finish.
func recreateRouterClientWithBarrier(t *testing.T, cli Client) (*barrierMsDiscovery, sd.ServiceDiscovery) {
	t.Helper()
	re := require.New(t)
	inner := cli.(*client).inner
	prev := cli.(*client).getRouterClient()
	re.NotNil(prev)

	re.NoError(cli.UpdateOption(opt.EnableRouterClient, false))
	re.Eventually(func() bool {
		return cli.(*client).getRouterClient() == nil
	}, time.Second, 5*time.Millisecond)
	prev.Close()

	// Drain any pending follower-handle notification so the recreated daemon
	// executes only its two deterministic startup passes.
	select {
	case <-inner.option.EnableFollowerHandleCh:
	default:
	}

	oldMs := inner.msDiscovery
	barrierMs := &barrierMsDiscovery{ServiceDiscovery: oldMs}
	inner.Lock()
	inner.msDiscovery = barrierMs
	inner.Unlock()

	re.NoError(cli.UpdateOption(opt.EnableRouterClient, true))
	re.Eventually(func() bool {
		cur := cli.(*client).getRouterClient()
		return cur != nil && cur != prev && barrierMs.callCount() >= 2
	}, 2*time.Second, 5*time.Millisecond)
	return barrierMs, oldMs
}

func TestRouterClientMsDiscoveryMembersChangedForwarding(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	msListener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	msSrv := &mockRouterServiceServer{}
	msGRPC := grpc.NewServer()
	routerpb.RegisterRouterServer(msGRPC, msSrv)
	healthpb.RegisterHealthServer(msGRPC, health.NewServer())
	go func() { _ = msGRPC.Serve(msListener) }()
	t.Cleanup(msGRPC.Stop)
	msURL := "http://" + msListener.Addr().String()

	pdListener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	pdURL := "http://" + pdListener.Addr().String()
	m := &pdpb.Member{Name: "pd-1", MemberId: 1, ClientUrls: []string{pdURL}}
	baseSrv := &mockCompatibilityPDServer{
		clusterID: 4242,
		member:    m,
		url:       pdURL,
		members:   []*pdpb.Member{m},
		leader:    m,
		region:    &metapb.Region{Id: 2, StartKey: []byte("a"), EndKey: []byte("z")},
		peer:      &metapb.Peer{Id: 3, StoreId: 4},
	}
	baseSrv.queryRegionSupported.Store(true)
	pdSrv := &msRegistryPDServer{mockCompatibilityPDServer: baseSrv}

	pdGRPC := grpc.NewServer()
	pdpb.RegisterPDServer(pdGRPC, pdSrv)
	meta_storagepb.RegisterMetaStorageServer(pdGRPC, pdSrv)
	healthpb.RegisterHealthServer(pdGRPC, health.NewServer())
	go func() { _ = pdGRPC.Serve(pdListener) }()
	t.Cleanup(pdGRPC.Stop)

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{pdURL}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	barrierMs, oldMs := recreateRouterClientWithBarrier(t, cli)
	re.Zero(msSrv.openCount.Load())

	// Pre-seed the gRPC conn on oldMs to isolate callback forwarding from the
	// pre-existing routerServiceDiscovery.updateMember ordering where updateURLs
	// fires onMembersChanged before updateNodes dials clientConns.
	cc, err := grpc.NewClient(msListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	re.NoError(err)
	// Ownership of cc is transferred to oldMs, whose Close() closes all clientConns.
	oldMs.GetClientConns().Store(msURL, cc)
	barrierMs.enableRealConns()

	pdSrv.msMu.Lock()
	pdSrv.msAddrs = []string{msURL}
	pdSrv.msMu.Unlock()
	re.NoError(oldMs.CheckMemberChanged())

	re.Eventually(func() bool {
		return msSrv.openCount.Load() >= 1 && msSrv.active.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
}
