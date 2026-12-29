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

package server

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/schedule/affinity"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

type captureHeartbeatStream struct {
	ch chan core.RegionHeartbeatResponse
}

func (s *captureHeartbeatStream) Send(resp core.RegionHeartbeatResponse) error {
	s.ch <- resp
	return nil
}

type splitScatterPDClient struct {
	pdpb.PDClient
	next uint64
}

func (c *splitScatterPDClient) AllocID(_ context.Context, req *pdpb.AllocIDRequest, _ ...grpc.CallOption) (*pdpb.AllocIDResponse, error) {
	count := req.GetCount()
	if count == 0 {
		count = 1
	}
	c.next += uint64(count)
	return &pdpb.AllocIDResponse{
		Header: &pdpb.ResponseHeader{},
		Id:     c.next - 1,
		Count:  count,
	}, nil
}

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func waitHeartbeatStreamBound(t *testing.T, hbStreams *hbstream.HeartbeatStreams, region *core.RegionInfo, stream *captureHeartbeatStream) {
	t.Helper()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(time.Second)
	for {
		hbStreams.SendMsg(region, &hbstream.Operation{})
		select {
		case <-stream.ch:
			for {
				select {
				case <-stream.ch:
				default:
					return
				}
			}
		case <-ticker.C:
		case <-timeout:
			require.FailNow(t, "expected heartbeat stream to be bound")
		}
	}
}

func TestAskBatchSplitRejectsAffinityAutoSplit(t *testing.T) {
	re := require.New(t)

	svc, cluster, stream := newTestSchedulingServiceForSplit(t, true)

	region := putAffinitySplitTestGroup(t, cluster)
	hbStreams := cluster.GetCoordinator().GetHeartbeatStreams()
	hbStreams.BindStream(1, stream)
	waitHeartbeatStreamBound(t, hbStreams, region, stream)

	resp, err := svc.AskBatchSplit(context.Background(), &schedulingpb.AskBatchSplitRequest{
		Region:     region.GetMeta(),
		SplitCount: 1,
		Reason:     pdpb.SplitReason_LOAD,
	})
	re.NoError(err)
	re.Equal(schedulingpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())
	re.Contains(resp.GetHeader().GetError().GetMessage(), "cannot split affinity region")
	re.Empty(resp.GetIds())

	select {
	case msg := <-stream.ch:
		heartbeatResp, ok := msg.(*schedulingpb.RegionHeartbeatResponse)
		re.True(ok)
		re.Equal(region.GetID(), heartbeatResp.GetRegionId())
		re.NotNil(heartbeatResp.GetChangeSplit())
		re.False(heartbeatResp.GetChangeSplit().GetAutoSplitEnabled())
	case <-time.After(time.Second):
		re.Fail("expected ChangeSplit heartbeat response")
	}

	// The group keeps its target after expiration, so the split is still rejected.
	cluster.GetAffinityManager().ExpireAffinityGroup("g1")
	resp, err = svc.AskBatchSplit(context.Background(), &schedulingpb.AskBatchSplitRequest{
		Region: region.GetMeta(), SplitCount: 1, Reason: pdpb.SplitReason_SIZE,
	})
	re.NoError(err)
	re.Contains(resp.GetHeader().GetError().GetMessage(), "cannot split affinity region")
}

func TestAskBatchSplitChecksAffinityBeforeChildHeartbeat(t *testing.T) {
	re := require.New(t)
	svc, cluster, _ := newTestSchedulingServiceForSplit(t, false)
	cluster.SwitchPDLeader(&splitScatterPDClient{next: 1000}, "http://pd-leader")
	parent := newAffinitySplitTestRegion()
	cluster.PutRegion(parent)
	manager := cluster.GetAffinityManager()
	groupRange := testutil.TxnKeyspaceRange([]byte("c"), []byte("x"))
	largeRange := testutil.TxnKeyspaceRange([]byte("za"), []byte("zz"))
	re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID: "g1", KeyRanges: []keyutil.KeyRange{groupRange, largeRange},
	}}))
	_, err := manager.UpdateAffinityGroupPeers("g1", 1, []uint64{1, 2, 3})
	re.NoError(err)

	retained := parent.Clone(core.WithIncVersion(), core.WithStartKey(groupRange.StartKey), core.WithEndKey(groupRange.EndKey))
	inside := retained.Clone(core.WithNewRegionID(101))
	outside := parent.Clone(core.WithNewRegionID(102), core.WithIncVersion(), core.WithEndKey(groupRange.StartKey))
	crossing := retained.Clone(core.WithNewRegionID(103), core.WithEndKey(parent.GetEndKey()))
	large := parent.Clone(core.WithNewRegionID(104), core.WithStartKey(largeRange.StartKey), core.WithEndKey(largeRange.EndKey),
		core.SetApproximateSize(2048))
	cluster.PutRegion(large)
	streams := cluster.GetCoordinator().GetHeartbeatStreams()
	for _, tc := range []struct {
		name   string
		child  *core.RegionInfo
		cached *core.RegionInfo
		reason pdpb.SplitReason
		denied bool
	}{
		{"size", inside, nil, pdpb.SplitReason_SIZE, true},
		{"load", inside, nil, pdpb.SplitReason_LOAD, true},
		{"admin", inside, nil, pdpb.SplitReason_ADMIN, false},
		{"outside", outside, nil, pdpb.SplitReason_SIZE, false},
		{"crosses group end", crossing, nil, pdpb.SplitReason_LOAD, false},
		{"retained ID size", retained, parent, pdpb.SplitReason_SIZE, true},
		{"retained ID load", retained, parent, pdpb.SplitReason_LOAD, true},
		{"retained ID admin", retained, parent, pdpb.SplitReason_ADMIN, false},
		{"large with newer confver", large.Clone(core.WithIncConfVer()), large, pdpb.SplitReason_SIZE, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			if tc.cached != nil {
				re.Same(tc.cached, cluster.GetRegion(tc.child.GetID()))
			} else {
				re.Nil(cluster.GetRegion(tc.child.GetID()))
			}
			resp, err := svc.AskBatchSplit(t.Context(), &schedulingpb.AskBatchSplitRequest{
				Region: tc.child.GetMeta(), SplitCount: 1, Reason: tc.reason,
			})
			re.NoError(err)
			if tc.denied {
				re.Equal(schedulingpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())
				re.Contains(resp.GetHeader().GetError().GetMessage(), "cannot split affinity region")
				re.Empty(resp.GetIds())
			} else {
				re.Nil(resp.GetHeader().GetError())
				re.Len(resp.GetIds(), 1)
			}
			re.Zero(streams.MsgLength())
			re.Zero(manager.GetAffinityGroupState("g1").RegionCount)
		})
	}
}

func TestRegionHeartbeatRecoversAffinitySplitAfterSchedulingResumes(t *testing.T) {
	re := require.New(t)
	svc, cluster, _ := newTestSchedulingServiceForSplit(t, false)
	region := putAffinitySplitTestGroup(t, cluster)
	streams := cluster.GetCoordinator().GetHeartbeatStreams()
	resp, err := svc.AskBatchSplit(t.Context(), &schedulingpb.AskBatchSplitRequest{
		Region: region.GetMeta(), SplitCount: 1, Reason: pdpb.SplitReason_SIZE,
	})
	re.NoError(err)
	re.Contains(resp.GetHeader().GetError().GetMessage(), "cannot split affinity region")
	denial, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
	re.True(ok)
	re.NotNil(denial.GetChangeSplit())
	re.False(denial.GetChangeSplit().GetAutoSplitEnabled())

	cluster.persistConfig.SetHaltScheduling(true, "test")
	re.NoError(cluster.GetAffinityManager().DeleteAffinityGroups([]string{"g1"}, true))
	re.NoError(cluster.HandleRegionHeartbeat(region.Clone()))
	re.Zero(streams.MsgLength(), "PD would drop a recovery during a halt")

	cluster.persistConfig.SetHaltScheduling(false, "test")
	re.NoError(cluster.HandleRegionHeartbeat(region.Clone()))
	recovery, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
	re.True(ok)
	re.Equal(region.GetID(), recovery.GetRegionId())
	re.NotNil(recovery.GetChangeSplit())
	re.True(recovery.GetChangeSplit().GetAutoSplitEnabled())
	re.NoError(cluster.HandleRegionHeartbeat(region.Clone()))
	re.Zero(streams.MsgLength(), "recovery is sent once")
}

func TestAskBatchSplitRecordsSplitScatterInSchedulingService(t *testing.T) {
	re := require.New(t)

	svc, cluster, _ := newTestSchedulingServiceForSplit(t, true)
	cluster.SwitchPDLeader(&splitScatterPDClient{next: 1000}, "http://pd-leader")

	region := newAffinitySplitTestRegion()
	cluster.PutRegion(region)
	resp, err := svc.AskBatchSplit(context.Background(), &schedulingpb.AskBatchSplitRequest{
		Region:     region.GetMeta(),
		SplitCount: 1,
		Reason:     pdpb.SplitReason_LOAD,
	})
	re.NoError(err)
	re.Empty(resp.GetHeader().GetError())
	re.Len(resp.GetIds(), 1)

	re.Equal(float64(2), splitScatterPendingMetricValue(t))
}

// TestSplitNotificationsAfterClusterStop covers requests that retained the cluster
// before primary cleanup cleared its heartbeat streams.
func TestSplitNotificationsAfterClusterStop(t *testing.T) {
	re := require.New(t)
	svc, cluster, _ := newTestSchedulingServiceForSplit(t, true)
	region := putAffinitySplitTestGroup(t, cluster)
	request := &schedulingpb.AskBatchSplitRequest{Region: region.GetMeta(), SplitCount: 1, Reason: pdpb.SplitReason_LOAD}
	_, err := svc.AskBatchSplit(t.Context(), request)
	re.NoError(err)
	cluster.stopCluster()
	resp, err := svc.AskBatchSplit(t.Context(), request)
	re.NoError(err)
	re.Contains(resp.GetHeader().GetError().GetMessage(), "cannot split affinity region")
	cfg := cluster.persistConfig.GetScheduleConfig().Clone()
	cfg.AffinityScheduleLimit = 0
	cluster.persistConfig.SetScheduleConfig(cfg)
	re.NoError(cluster.HandleRegionHeartbeat(region))
}

func newTestSchedulingServiceForSplit(
	t *testing.T,
	runHeartbeatStreams bool,
) (*Service, *Cluster, *captureHeartbeatStream) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	oldClusterID := keypath.ClusterID()
	keypath.SetClusterID(1)
	t.Cleanup(func() {
		keypath.SetClusterID(oldClusterID)
	})
	cfg, err := GenerateConfig(&config.Config{
		Name:                "test-scheduling",
		ListenAddr:          "http://127.0.0.1:0",
		AdvertiseListenAddr: "http://127.0.0.1:0",
		BackendEndpoints:    "http://127.0.0.1:2379",
	})
	re.NoError(err)
	cfg.Schedule.AffinityScheduleLimit = 4
	cfg.Schedule.MaxAffinityMergeRegionSize = 10

	basicCluster := core.NewBasicCluster()
	for i := uint64(1); i <= 3; i++ {
		basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{
			Id:      i,
			Address: fmt.Sprintf("mock://tikv-%d", i),
			State:   metapb.StoreState_Up,
		}, core.SetLastHeartbeatTS(time.Now())))
	}

	storage := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	var hbStreams *hbstream.HeartbeatStreams
	if runHeartbeatStreams {
		hbStreams = hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, basicCluster)
	} else {
		hbStreams = hbstream.NewTestHeartbeatStreams(ctx, basicCluster, false)
	}
	persistConfig := config.NewPersistConfig(
		cfg,
		cache.NewStringTTL(ctx, sc.DefaultGCInterval, sc.DefaultTTL),
	)
	cluster, err := NewCluster(
		ctx,
		persistConfig,
		storage,
		basicCluster,
		hbStreams,
		make(chan struct{}),
		http.DefaultClient,
		"",
	)
	re.NoError(err)

	server := &Server{}
	server.cluster.Store(cluster)
	stream := &captureHeartbeatStream{ch: make(chan core.RegionHeartbeatResponse, 16)}
	t.Cleanup(hbStreams.Close)
	return &Service{Server: server}, cluster, stream
}

func newAffinitySplitTestRegion() *core.RegionInfo {
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}
	return core.NewRegionInfo(&metapb.Region{
		Id:          100,
		StartKey:    testutil.TxnKeyspaceKey([]byte("b")),
		EndKey:      testutil.TxnKeyspaceKey([]byte("y")),
		Peers:       peers,
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
	}, peers[0],
		core.SetApproximateSize(5),
		core.SetApproximateKeys(5*sc.AffinityRegionSizeToKeysRatio()),
	)
}

// putAffinitySplitTestGroup puts the test Region into affinity group g1, which
// denies its automatic splits.
func putAffinitySplitTestGroup(t *testing.T, cluster *Cluster) *core.RegionInfo {
	t.Helper()
	re := require.New(t)
	region := newAffinitySplitTestRegion()
	cluster.PutRegion(region)
	manager := cluster.GetAffinityManager()
	re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID: "g1", KeyRanges: []keyutil.KeyRange{testutil.TxnKeyspaceRange([]byte("a"), []byte("z"))},
	}}))
	_, err := manager.UpdateAffinityGroupPeers("g1", 1, []uint64{1, 2, 3})
	re.NoError(err)
	return region
}

func splitScatterPendingMetricValue(t *testing.T) float64 {
	t.Helper()
	metricFamilies, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, metricFamily := range metricFamilies {
		if metricFamily.GetName() != "pd_checker_split_scatter_pending" {
			continue
		}
		var value float64
		for _, metric := range metricFamily.GetMetric() {
			value += metric.GetGauge().GetValue()
		}
		return value
	}
	require.FailNow(t, "split scatter pending metric not found")
	return 0
}
