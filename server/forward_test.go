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
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/gc"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/mcs/discovery"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/syncer"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/server/cluster"
	"github.com/tikv/pd/server/config"
)

func TestForwardSchedulingHeartbeatChangeSplit(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		changeSplit *pdpb.ChangeSplit
	}{
		{name: "disable auto split", changeSplit: &pdpb.ChangeSplit{AutoSplitEnabled: false}},
		{name: "enable auto split", changeSplit: &pdpb.ChangeSplit{AutoSplitEnabled: true}},
		{name: "no change split"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			rc := cluster.NewRaftCluster(t.Context(), nil, core.NewBasicCluster(), storage.NewStorageWithMemoryBackend(), nil, nil, nil, nil)
			re.NoError(rc.InitCluster(nil, config.NewPersistOptions(config.NewConfig()), nil, nil))
			response := &schedulingpb.RegionHeartbeatResponse{
				Header:      &schedulingpb.ResponseHeader{ClusterId: 1},
				RegionId:    2,
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 3, Version: 4},
				TargetPeer:  &metapb.Peer{Id: 5, StoreId: 6},
				ChangeSplit: testCase.changeSplit,
			}
			source := &testSchedulingHeartbeatClient{response: response}
			destination := &testPDHeartbeatServer{}
			errCh := make(chan error, 1)
			forwardRegionHeartbeatToScheduling(rc, source, &heartbeatServer{stream: destination}, errCh, nil)
			re.ErrorIs(<-errCh, io.EOF)
			re.Len(destination.responses, 1)
			forwarded := destination.responses[0]
			re.Equal(response.GetHeader().GetClusterId(), forwarded.GetHeader().GetClusterId())
			re.Equal(response.GetRegionId(), forwarded.GetRegionId())
			re.Equal(response.GetRegionEpoch(), forwarded.GetRegionEpoch())
			re.Equal(response.GetTargetPeer(), forwarded.GetTargetPeer())
			// In particular, an explicit false must not become an absent message.
			re.Equal(testCase.changeSplit, forwarded.GetChangeSplit())
		})
	}
}

func TestSchedulingForwardSameAddressReplacementAndIsolation(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	etcds, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)
	previousClusterID := keypath.ClusterID()
	t.Cleanup(func() { keypath.SetClusterID(previousClusterID) })
	const clusterID = 12345
	keypath.SetClusterID(clusterID)
	pdMember := member.NewMember(etcds[0], client, uint64(etcds[0].Server.ID()))
	pdMember.InitMemberInfo("", "", "pd-test")
	re.NoError(pdMember.Campaign(ctx, 60))
	t.Cleanup(pdMember.Resign)
	pdMember.PromoteSelf()
	// RegionHeartbeat requires Start, which fences metadata writes through etcd.
	cfg := config.NewConfig()
	store := storage.NewStorageWithEtcdBackend(client)
	re.NoError(store.SaveMeta(&metapb.Cluster{Id: clusterID}))
	proxy := &GrpcServer{Server: &Server{
		ctx: ctx, cfg: cfg, client: client, member: pdMember, storage: store,
		isKeyspaceGroupEnabled:          true,
		keyspaceGroupManager:            keyspace.NewKeyspaceGroupManager(ctx, store, nil),
		gcStateManager:                  gc.NewGCStateManager(store.GetGCStateProvider(), cfg.PDServerCfg, nil, nil, nil, 0),
		persistOptions:                  config.NewPersistOptions(cfg),
		serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
	}}
	t.Cleanup(proxy.keyspaceGroupManager.Close)
	proxy.cluster = cluster.NewRaftCluster(ctx, pdMember, core.NewBasicCluster(), store, syncer.NewRegionSyncer(proxy.Server), client, nil, nil)
	proxy.hbStreams = hbstream.NewHeartbeatStreams(ctx, "", proxy.cluster)
	t.Cleanup(proxy.hbStreams.Close)
	re.NoError(proxy.cluster.Start(proxy.Server, true))
	t.Cleanup(proxy.cluster.Stop)
	proxy.isRunning.Store(1)
	for _, id := range []uint64{1, 2} {
		proxy.cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: id, State: metapb.StoreState_Up}))
	}
	receiver := &testSchedulingHeartbeatServer{}
	serve := func(addr string, limit int) (net.Listener, string) {
		listener, err := net.Listen("tcp4", addr)
		re.NoError(err)
		transport := grpc.NewServer(grpc.MaxRecvMsgSize(max(limit, legacyGRPCMaxRecvMsgSize)))
		schedulingpb.RegisterSchedulingServer(transport, receiver)
		t.Cleanup(transport.Stop)
		go func() { _ = transport.Serve(listener) }()
		return listener, "http://" + listener.Addr().String()
	}
	publish := func(host string, limit int) {
		value, err := (&discovery.ServiceRegistryEntry{ServiceAddr: host, MaxRecvMsgSize: limit}).Serialize()
		re.NoError(err)
		_, err = client.Put(ctx, keypath.RegistryPath(constant.SchedulingServiceName, host), value)
		re.NoError(err)
	}
	legacy, host := serve("127.0.0.1:0", 0)
	proxy.SetServicePrimaryAddr(constant.SchedulingServiceName, host)
	t.Cleanup(func() { proxy.closeDelegateClient(host) })
	cached := func() any {
		value, _ := proxy.clientConns.Load(host)
		return value
	}
	openStream := func() (chan<- *pdpb.RegionHeartbeatRequest, func(), *atomic.Int32) {
		s := &testPDHeartbeatServer{ctx: ctx, requests: make(chan *pdpb.RegionHeartbeatRequest, 1)}
		done := make(chan error, 1)
		go func() { done <- proxy.RegionHeartbeat(s) }()
		closeStream := sync.OnceFunc(func() {
			close(s.requests)
			re.ErrorIs(<-done, io.EOF)
		})
		t.Cleanup(closeStream)
		return s.requests, closeStream, &s.recvCalls
	}
	retry := func(ch chan<- *pdpb.RegionHeartbeatRequest, request *pdpb.RegionHeartbeatRequest, received func() bool) {
		deadline := time.After(5 * time.Second)
		for !received() {
			select {
			case ch <- request:
			case <-deadline:
				t.Fatal("scheduling heartbeat did not arrive")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	request := func(id, term uint64, buckets *metapb.BucketMeta) *pdpb.RegionHeartbeatRequest {
		peer := &metapb.Peer{Id: id, StoreId: id}
		return &pdpb.RegionHeartbeatRequest{
			Header: &pdpb.RequestHeader{ClusterId: clusterID},
			Region: &metapb.Region{Id: id, StartKey: []byte{byte(id)}, EndKey: []byte{byte(id + 1)}, Peers: []*metapb.Peer{peer}},
			Leader: peer, Term: term, BucketMeta: buckets,
		}
	}
	buckets := &metapb.BucketMeta{Keys: [][]byte{make([]byte, legacyGRPCMaxRecvMsgSize+1)}}
	first := request(1, 1, buckets)
	legacyCh, closeLegacy, legacyRecvs := openStream()
	legacyCh <- first
	re.Eventually(func() bool { return proxy.cluster.GetRegion(1) != nil }, 5*time.Second, 10*time.Millisecond)
	// The next Recv confirms the first heartbeat has passed the forwarding decision.
	re.Eventually(func() bool { return legacyRecvs.Load() == 2 }, 5*time.Second, 10*time.Millisecond)
	re.Nil(cached())
	re.Nil(receiver.store1Request.Load())
	re.Zero(receiver.store1Streams.Load())
	publish(host, 0)
	retry(legacyCh, first, func() bool { return receiver.store1Request.Load() != nil })
	re.Nil(receiver.store1Request.Load().GetBucketMeta())
	oldConn := cached()
	re.NotNil(oldConn)
	closeLegacy()
	// Closing only the listener leaves the cached legacy transport alive.
	re.NoError(legacy.Close())
	const replacementLimit = 150<<20 + 512<<10
	_, replacementHost := serve(legacy.Addr().String(), replacementLimit)
	publish(replacementHost, replacementLimit)
	store1Ch, _, _ := openStream()
	store1Ch <- first
	re.Eventually(func() bool { return cached() == nil }, 5*time.Second, 10*time.Millisecond)
	retry(store1Ch, first, func() bool { return receiver.store1Request.Load().GetBucketMeta() != nil })
	re.Equal(buckets, receiver.store1Request.Load().GetBucketMeta())
	newConn := cached()
	re.NotSame(oldConn, newConn)
	proxy.closeDelegateClientConn(host, oldConn.(*grpc.ClientConn))
	re.Same(newConn, cached())
	store2Ch, _, _ := openStream()
	retry(store2Ch, request(2, 1, nil), func() bool { return receiver.store2Streams.Load() >= 2 })
	re.Same(newConn, cached())
	retry(store1Ch, request(1, 2, buckets), func() bool { return receiver.store1Request.Load().GetTerm() == 2 })
	re.Equal(buckets, receiver.store1Request.Load().GetBucketMeta())
	re.EqualValues(2, receiver.store1Streams.Load())
	re.Same(newConn, cached())
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	re.False(needRebuildSchedulingConn(ctx, io.EOF))
	re.False(needRebuildSchedulingConn(ctx, status.Error(codes.Canceled, "canceled")))
	re.False(needRebuildSchedulingConn(canceled, status.Error(codes.Unavailable, "unavailable")))
}

type testSchedulingHeartbeatServer struct {
	schedulingpb.UnimplementedSchedulingServer
	store1Request atomic.Pointer[schedulingpb.RegionHeartbeatRequest]
	store1Streams atomic.Int32
	store2Streams atomic.Int32
}

func (s *testSchedulingHeartbeatServer) RegionHeartbeat(stream schedulingpb.Scheduling_RegionHeartbeatServer) error {
	for first := true; ; first = false {
		request, err := stream.Recv()
		switch {
		case err != nil:
			return err
		case request.GetLeader().GetStoreId() == 2:
			s.store2Streams.Add(1)
			return status.Error(codes.Unknown, "invalid store ID 2, not found")
		case first:
			s.store1Streams.Add(1)
		}
		s.store1Request.Store(request)
	}
}

type testSchedulingHeartbeatClient struct {
	schedulingpb.Scheduling_RegionHeartbeatClient
	response *schedulingpb.RegionHeartbeatResponse
}

func (s *testSchedulingHeartbeatClient) Recv() (*schedulingpb.RegionHeartbeatResponse, error) {
	if s.response == nil {
		return nil, io.EOF
	}
	response := s.response
	s.response = nil
	return response, nil
}

type testPDHeartbeatServer struct {
	pdpb.PD_RegionHeartbeatServer
	ctx       context.Context
	requests  chan *pdpb.RegionHeartbeatRequest
	responses []*pdpb.RegionHeartbeatResponse
	recvCalls atomic.Int32
}

func (s *testPDHeartbeatServer) Context() context.Context { return s.ctx }
func (s *testPDHeartbeatServer) Recv() (*pdpb.RegionHeartbeatRequest, error) {
	s.recvCalls.Add(1)
	if request := <-s.requests; request != nil {
		return request, nil
	}
	return nil, io.EOF
}

func (s *testPDHeartbeatServer) Send(response *pdpb.RegionHeartbeatResponse) error {
	if s.requests == nil {
		s.responses = append(s.responses, response)
	}
	return nil
}
